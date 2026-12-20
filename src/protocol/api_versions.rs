use std::collections::HashMap;

use crate::codecs::Writer;
use crate::error::{Error, KafkaCode, Result};

use super::zreader::Reader;
use super::{API_KEY_API_VERSIONS, Request};

#[derive(Debug, Default)]
pub struct ApiVersionsRequest;

impl ApiVersionsRequest {
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl Request for ApiVersionsRequest {
    const API_KEY: i16 = API_KEY_API_VERSIONS;
    const MIN_VERSION: i16 = 2;
    const MAX_VERSION: i16 = 2;
    const FIRST_FLEXIBLE: i16 = 3;

    type Response = ApiVersionsResponse;

    fn response_header_flexible(_version: i16) -> bool {
        false
    }

    fn encode_body(&self, _version: i16, _w: &mut Writer<'_>) -> Result<()> {
        Ok(())
    }

    fn decode(&self, _version: i16, frame: Vec<u8>) -> Result<Self::Response> {
        let mut r = Reader::new(&frame, false);
        let correlation = r.response_header(false)?;
        let error_code = r.i16()?;
        let api_keys = r.array(|r| {
            Ok(ApiKeyVersionRange {
                api_key: r.i16()?,
                min_version: r.i16()?,
                max_version: r.i16()?,
            })
        })?;
        // Per KIP-35 / KIP-511, when a broker does not support the requested
        // ApiVersions version, it replies with UNSUPPORTED_VERSION (35) using
        // the v0 response shape (which omits `throttle_time_ms`).
        let throttle_time_ms = if error_code == KafkaCode::UnsupportedVersion.code() {
            match r.i32() {
                Ok(v) => v,
                Err(Error::UnexpectedEOF) => 0,
                Err(e) => return Err(e),
            }
        } else {
            r.i32()?
        };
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
}

// --------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use crate::codecs::Writer;
    use crate::error::{Error, KafkaCode};
    use crate::protocol::{Request, encode_request};

    use super::{ApiVersionRange, ApiVersionsRequest, BrokerApiVersions};

    #[test]
    fn test_api_versions_request_v2_golden_bytes() {
        let frame = encode_request(&ApiVersionsRequest::new(), 2, 7, "client-a").unwrap();
        let mut expected = Vec::new();
        // frame_len = 2 + 2 + 4 + 2 + 8 = 18
        expected.extend_from_slice(&18i32.to_be_bytes());
        expected.extend_from_slice(&18i16.to_be_bytes()); // api_key
        expected.extend_from_slice(&2i16.to_be_bytes()); // api_version
        expected.extend_from_slice(&7i32.to_be_bytes()); // correlation_id
        expected.extend_from_slice(&8i16.to_be_bytes());
        expected.extend_from_slice(b"client-a");
        assert_eq!(frame, expected);
    }

    #[test]
    fn test_api_versions_response_v2_parsing() {
        let correlation_id: i32 = 123;
        let mut buf = Vec::new();
        {
            let mut w = Writer::new(&mut buf, false);
            w.i32(correlation_id);
            w.i16(0); // error_code
            w.i32(2); // api_keys len
            w.i16(3);
            w.i16(0);
            w.i16(12);
            w.i16(18);
            w.i16(0);
            w.i16(3);
            w.i32(50); // throttle_time_ms
        }

        let resp = ApiVersionsRequest::new().decode(2, buf).unwrap();
        assert_eq!(resp.correlation, correlation_id);
        assert_eq!(resp.error_code, 0);
        assert_eq!(resp.api_keys.len(), 2);
        assert_eq!(resp.throttle_time_ms, 50);

        let versions = resp.into_broker_api_versions().unwrap();
        assert_eq!(
            versions.range(3),
            Some(ApiVersionRange {
                min_version: 0,
                max_version: 12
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
            w.i32(0); // empty api_keys, no throttle_time_ms
        }

        let resp = ApiVersionsRequest::new().decode(2, buf).unwrap();
        assert_eq!(resp.throttle_time_ms, 0);
        let err = resp.into_broker_api_versions().unwrap_err();
        assert!(matches!(err, Error::Kafka(KafkaCode::UnsupportedVersion)));
    }
}
