use std::collections::HashMap;

use crate::codecs::Writer;
use crate::error::{Error, KafkaCode, Result};

use super::zreader::Reader;
use super::{API_KEY_API_VERSIONS, Request};

const CLIENT_SOFTWARE_NAME: &str = "kafkang";

/// Sanitizes a client software name/version to satisfy Kafka's broker validation
/// regex `^[a-zA-Z0-9](?:[a-zA-Z0-9\-.]*[a-zA-Z0-9])?$`.
pub(crate) fn sanitize_client_software(raw: &str) -> String {
    let mut s: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '.' {
                c
            } else {
                '-'
            }
        })
        .collect();
    while s.starts_with(|c: char| !c.is_ascii_alphanumeric()) {
        s.remove(0);
    }
    while s.ends_with(|c: char| !c.is_ascii_alphanumeric()) {
        s.pop();
    }
    if s.is_empty() {
        "unknown".to_owned()
    } else {
        s
    }
}

#[derive(Debug)]
pub struct ApiVersionsRequest {
    software_name: String,
    software_version: String,
}

impl Default for ApiVersionsRequest {
    fn default() -> Self {
        Self::new()
    }
}

impl ApiVersionsRequest {
    #[must_use]
    pub fn new() -> Self {
        Self {
            software_name: sanitize_client_software(CLIENT_SOFTWARE_NAME),
            software_version: sanitize_client_software(env!("CARGO_PKG_VERSION")),
        }
    }
}

impl Request for ApiVersionsRequest {
    const API_KEY: i16 = API_KEY_API_VERSIONS;
    const MIN_VERSION: i16 = 3;
    const MAX_VERSION: i16 = 4;
    const FIRST_FLEXIBLE: i16 = 3;

    type Response = ApiVersionsResponse;

    /// Per KIP-511, `ApiVersionsResponse` always uses ResponseHeader v0 (no header tags).
    fn response_header_flexible(_version: i16) -> bool {
        false
    }

    fn encode_body(&self, _version: i16, w: &mut Writer<'_>) -> Result<()> {
        w.string(&self.software_name)?;
        w.string(&self.software_version)?;
        w.tags();
        Ok(())
    }

    fn decode(&self, _version: i16, frame: Vec<u8>) -> Result<Self::Response> {
        // Response header is ALWAYS v0 (just correlation_id, no header tag buffer).
        let mut r = Reader::new(&frame, true);
        let correlation = r.response_header(false)?;
        let error_code = r.i16()?;

        // Per KIP-511, if the broker does not support the requested ApiVersions
        // version, it replies with UNSUPPORTED_VERSION (35) using the classic v0
        // body shape (non-compact array, no struct tags, no throttle_time_ms,
        // no trailing tag buffer).
        if error_code == KafkaCode::UnsupportedVersion.code() {
            r.set_flexible(false);
            let api_keys = r.array(|r| {
                Ok(ApiKeyVersionRange {
                    api_key: r.i16()?,
                    min_version: r.i16()?,
                    max_version: r.i16()?,
                })
            })?;
            return Ok(ApiVersionsResponse {
                correlation,
                error_code,
                api_keys,
                throttle_time_ms: 0,
            });
        }

        let api_keys = r.array(|r| {
            let api_key = r.i16()?;
            let min_version = r.i16()?;
            let max_version = r.i16()?;
            r.skip_tags()?;
            Ok(ApiKeyVersionRange {
                api_key,
                min_version,
                max_version,
            })
        })?;
        let throttle_time_ms = r.i32()?;
        // Skips SupportedFeatures (tag 0), FinalizedFeaturesEpoch (tag 1),
        // FinalizedFeatures (tag 2), ZkMigrationReady (tag 3), and any future tags.
        r.skip_tags()?;

        Ok(ApiVersionsResponse {
            correlation,
            error_code,
            api_keys,
            throttle_time_ms,
        })
    }
}

// --------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApiVersionRange {
    pub min_version: i16,
    pub max_version: i16,
}

impl ApiVersionRange {
    #[allow(dead_code, clippy::trivially_copy_pass_by_ref)]
    #[must_use]
    pub fn contains(&self, version: i16) -> bool {
        version >= self.min_version && version <= self.max_version
    }
}

#[derive(Debug, Default, Clone)]
pub struct BrokerApiVersions {
    ranges: HashMap<i16, ApiVersionRange>,
}

impl BrokerApiVersions {
    #[must_use]
    pub fn range(&self, api_key: i16) -> Option<ApiVersionRange> {
        self.ranges.get(&api_key).copied()
    }

    pub(crate) fn select_version(
        &self,
        api_key: i16,
        client_min: i16,
        client_max: i16,
    ) -> Result<i16> {
        let range = self.range(api_key).ok_or(Error::UnsupportedApiVersion {
            api_key,
            broker_min: -1,
            broker_max: -1,
        })?;
        let lo = client_min.max(range.min_version);
        let hi = client_max.min(range.max_version);
        if hi < lo {
            Err(Error::UnsupportedApiVersion {
                api_key,
                broker_min: range.min_version,
                broker_max: range.max_version,
            })
        } else {
            Ok(hi)
        }
    }

    pub(crate) fn insert(&mut self, api_key: i16, min_version: i16, max_version: i16) {
        self.ranges.insert(
            api_key,
            ApiVersionRange {
                min_version,
                max_version,
            },
        );
    }
}

// --------------------------------------------------------------------

#[allow(dead_code)]
#[derive(Default, Debug)]
pub struct ApiVersionsResponse {
    pub correlation: i32,
    pub error_code: i16,
    pub api_keys: Vec<ApiKeyVersionRange>,
    pub throttle_time_ms: i32,
}

#[derive(Default, Debug)]
pub struct ApiKeyVersionRange {
    pub api_key: i16,
    pub min_version: i16,
    pub max_version: i16,
}

impl ApiVersionsResponse {
    pub fn into_broker_api_versions(self) -> Result<BrokerApiVersions> {
        if let Some(err) = Error::from_protocol(self.error_code) {
            return Err(err);
        }

        let mut versions = BrokerApiVersions::default();
        for api in self.api_keys {
            versions.insert(api.api_key, api.min_version, api.max_version);
        }
        Ok(versions)
    }

    /// Extracts the advertised range for a specific `api_key` even when `error_code`
    /// is `UNSUPPORTED_VERSION` (KIP-511 v0 fallback response).
    #[must_use]
    pub fn api_range(&self, api_key: i16) -> Option<ApiVersionRange> {
        self.api_keys
            .iter()
            .find(|k| k.api_key == api_key)
            .map(|k| ApiVersionRange {
                min_version: k.min_version,
                max_version: k.max_version,
            })
    }
}

// --------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use crate::codecs::Writer;
    use crate::error::{Error, KafkaCode};
    use crate::protocol::{Request, encode_request};

    use super::{ApiVersionRange, ApiVersionsRequest, BrokerApiVersions, sanitize_client_software};

    #[test]
    fn test_sanitize_client_software_matches_kafka_regex() {
        assert_eq!(sanitize_client_software("0.5.0"), "0.5.0");
        assert_eq!(sanitize_client_software("0.5.0-alpha.1"), "0.5.0-alpha.1");
        assert_eq!(
            sanitize_client_software("0.5.0+build.123"),
            "0.5.0-build.123"
        );
        assert_eq!(sanitize_client_software("..foo_bar.."), "foo-bar");
        assert_eq!(sanitize_client_software("+++"), "unknown");
    }

    #[test]
    fn test_api_versions_request_v4_flexible_encoding() {
        let req = ApiVersionsRequest {
            software_name: "kafkang".to_owned(),
            software_version: "0.5.0".to_owned(),
        };
        let frame = encode_request(&req, 4, 7, "c").unwrap();
        assert_eq!(
            &frame[4..],
            &[
                0x00, 0x12, // api_key = 18
                0x00, 0x04, // api_version = 4
                0x00, 0x00, 0x00, 0x07, // correlation_id = 7
                0x00, 0x01, b'c', // classic NULLABLE_STRING "c"
                0x00, // RequestHeader v2 TAG_BUFFER
                0x08, b'k', b'a', b'f', b'k', b'a', b'n', b'g', // compact "kafkang"
                0x06, b'0', b'.', b'5', b'.', b'0', // compact "0.5.0"
                0x00, // body TAG_BUFFER
            ]
        );
    }

    #[test]
    fn test_api_versions_response_v4_parsing_skips_feature_tags() {
        let mut buf = Vec::new();
        {
            let mut w = Writer::new(&mut buf, true);
            w.i32(123); // ResponseHeader v0 correlation_id (NO header tags!)
            w.i16(0); // error_code
            w.array_len(2).unwrap();
            w.i16(3);
            w.i16(0);
            w.i16(13);
            w.tags();
            w.i16(18);
            w.i16(0);
            w.i16(4);
            w.tags();
            w.i32(50); // throttle_time_ms
            // 1 tagged field (e.g. FinalizedFeaturesEpoch tag=1, len=8)
            w.uvarint(1);
            w.uvarint(1);
            w.uvarint(8);
            w.i64(42);
        }

        let resp = ApiVersionsRequest::new().decode(4, buf).unwrap();
        assert_eq!(resp.correlation, 123);
        assert_eq!(resp.error_code, 0);
        assert_eq!(resp.api_keys.len(), 2);
        assert_eq!(resp.throttle_time_ms, 50);

        let versions = resp.into_broker_api_versions().unwrap();
        assert_eq!(
            versions.range(3),
            Some(ApiVersionRange {
                min_version: 0,
                max_version: 13
            })
        );
    }

    #[test]
    fn test_select_version_ranges() {
        let mut versions = BrokerApiVersions::default();
        versions.insert(3, 1, 5);

        assert_eq!(versions.select_version(3, 0, 4).unwrap(), 4);
        assert_eq!(versions.select_version(3, 2, 10).unwrap(), 5);
        assert!(matches!(
            versions.select_version(3, 6, 10),
            Err(Error::UnsupportedApiVersion {
                api_key: 3,
                broker_min: 1,
                broker_max: 5,
            })
        ));
        assert!(matches!(
            versions.select_version(999, 0, 1),
            Err(Error::UnsupportedApiVersion {
                api_key: 999,
                broker_min: -1,
                broker_max: -1,
            })
        ));
    }

    #[test]
    fn test_api_versions_response_v0_fallback_on_unsupported_version() {
        let mut buf = Vec::new();
        {
            let mut w = Writer::new(&mut buf, false);
            w.i32(7); // correlation_id
            w.i16(KafkaCode::UnsupportedVersion.code());
            w.i32(1); // classic array len = 1
            w.i16(18);
            w.i16(0);
            w.i16(3);
        }

        let resp = ApiVersionsRequest::new().decode(4, buf).unwrap();
        assert_eq!(resp.throttle_time_ms, 0);
        assert_eq!(
            resp.api_range(18),
            Some(ApiVersionRange {
                min_version: 0,
                max_version: 3
            })
        );
        let err = resp.into_broker_api_versions().unwrap_err();
        assert!(matches!(err, Error::Kafka(KafkaCode::UnsupportedVersion)));
    }
}
