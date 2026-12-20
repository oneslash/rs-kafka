use std::time::Duration;

use crate::codecs::Writer;
use crate::error::{Error, KafkaCode, Result};

pub mod api_versions;
pub mod consumer;
pub mod fetch;
pub mod list_offset;
pub mod metadata;
pub mod produce;
pub mod records;
pub mod sasl_authenticate;
pub mod sasl_handshake;
pub(crate) mod zreader;

// ~ convenient re-exports for request/response types defined in the
// submodules
pub use self::api_versions::{ApiVersionsRequest, BrokerApiVersions};
pub use self::consumer::{
    GroupCoordinatorRequest, GroupCoordinatorResponse, OffsetCommitRequest, OffsetFetchRequest,
};
pub use self::fetch::FetchRequest;
pub use self::list_offset::ListOffsetsRequest;
pub use self::metadata::{MetadataRequest, MetadataResponse};
pub use self::produce::ProduceRequest;
pub use self::sasl_authenticate::SaslAuthenticateRequest;
pub use self::sasl_handshake::SaslHandshakeRequest;

// --------------------------------------------------------------------

const API_KEY_PRODUCE: i16 = 0;
const API_KEY_FETCH: i16 = 1;
const API_KEY_OFFSET: i16 = 2;
const API_KEY_METADATA: i16 = 3;
// 4-7 reserved for non-public kafka api services
const API_KEY_OFFSET_COMMIT: i16 = 8;
const API_KEY_OFFSET_FETCH: i16 = 9;
const API_KEY_GROUP_COORDINATOR: i16 = 10;
const API_KEY_SASL_HANDSHAKE: i16 = 17;
const API_KEY_API_VERSIONS: i16 = 18;
const API_KEY_SASL_AUTHENTICATE: i16 = 36;

// --------------------------------------------------------------------

/// Version-aware Kafka RPC request/response contract.
pub(crate) trait Request {
    const API_KEY: i16;
    const MIN_VERSION: i16;
    const MAX_VERSION: i16;
    const FIRST_FLEXIBLE: i16;

    type Response;

    /// Returns whether the response header for `version` uses ResponseHeader v1
    /// (with trailing `TAG_BUFFER`). `ApiVersions` overrides this to `false` per KIP-511.
    #[allow(dead_code)]
    fn response_header_flexible(version: i16) -> bool {
        version >= Self::FIRST_FLEXIBLE
    }

    /// Optional per-instance version cap (e.g. capping a topic-ID API at the last
    /// name-based version when any target topic has no cached `TopicId`).
    fn max_version(&self) -> i16 {
        Self::MAX_VERSION
    }

    fn encode_body(&self, version: i16, w: &mut Writer<'_>) -> Result<()>;

    fn decode(&self, version: i16, frame: Vec<u8>) -> Result<Self::Response>;
}

/// Encodes a complete length-prefixed Kafka request frame for the negotiated `version`.
pub(crate) fn encode_request<R: Request>(
    req: &R,
    version: i16,
    correlation_id: i32,
    client_id: &str,
) -> Result<Vec<u8>> {
    let flexible = version >= R::FIRST_FLEXIBLE;
    let mut buf = Vec::with_capacity(64);
    buf.extend_from_slice(&[0, 0, 0, 0]);
    let mut w = Writer::new(&mut buf, flexible);
    w.request_header(R::API_KEY, version, correlation_id, client_id)?;
    req.encode_body(version, &mut w)?;
    let size = i32::try_from(buf.len() - 4).map_err(|_| Error::CodecError)?;
    buf[..4].copy_from_slice(&size.to_be_bytes());
    Ok(buf)
}

// --------------------------------------------------------------------

pub(crate) fn validate_response_frame_size(size: i32) -> Result<usize> {
    if size < 0 {
        return Err(Error::CodecError);
    }

    usize::try_from(size).map_err(|_| Error::CodecError)
}

pub(crate) fn validate_response_correlation(response: &[u8], expected: i32) -> Result<()> {
    let correlation = response.get(..4).ok_or(Error::UnexpectedEOF)?;
    let actual = i32::from_be_bytes(
        correlation
            .try_into()
            .expect("a four-byte slice always converts to [u8; 4]"),
    );
    if actual != expected {
        return Err(Error::CorrelationIdMismatch { expected, actual });
    }
    Ok(())
}

// --------------------------------------------------------------------

impl KafkaCode {
    pub(crate) fn from_protocol(n: i16) -> Option<KafkaCode> {
        KafkaCode::from_code(n)
    }
}

// a (sub-) module private method for error
impl Error {
    fn from_protocol(n: i16) -> Option<Error> {
        KafkaCode::from_protocol(n).map(Error::Kafka)
    }
}

// --------------------------------------------------------------------

/// Safely converts a Duration into the number of milliseconds as a
/// i32 as often required in the kafka protocol.
pub fn to_millis_i32(d: Duration) -> Result<i32> {
    let m = d
        .as_secs()
        .saturating_mul(1_000)
        .saturating_add(u64::from(d.subsec_millis()));
    let max_millis = u64::try_from(i32::MAX).expect("i32::MAX is positive");
    if m > max_millis {
        Err(Error::InvalidDuration)
    } else {
        Ok(i32::try_from(m).expect("checked to fit in i32"))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::error::{Error, KafkaCode};

    use super::{to_millis_i32, validate_response_correlation, validate_response_frame_size};

    #[test]
    fn test_kafka_code_from_protocol() {
        macro_rules! assert_kafka_code {
            ($kcode:path, $n:expr) => {
                assert_eq!(KafkaCode::from_protocol($n), Some($kcode));
            };
        }

        assert!(KafkaCode::from_protocol(0).is_none());
        assert_kafka_code!(
            KafkaCode::OffsetOutOfRange,
            KafkaCode::OffsetOutOfRange.code()
        );
        assert_kafka_code!(
            KafkaCode::IllegalGeneration,
            KafkaCode::IllegalGeneration.code()
        );
        assert_kafka_code!(
            KafkaCode::UnsupportedVersion,
            KafkaCode::UnsupportedVersion.code()
        );
        assert_kafka_code!(
            KafkaCode::SaslAuthenticationFailed,
            KafkaCode::SaslAuthenticationFailed.code()
        );
        assert_kafka_code!(KafkaCode::Unknown, KafkaCode::Unknown.code());
        assert_eq!(
            KafkaCode::from_protocol(i16::MAX),
            Some(KafkaCode::Other(i16::MAX))
        );
        assert_eq!(
            KafkaCode::from_protocol(i16::MIN),
            Some(KafkaCode::Other(i16::MIN))
        );
        assert_eq!(KafkaCode::from_protocol(-100), Some(KafkaCode::Other(-100)));
        assert_eq!(
            KafkaCode::from_protocol(100),
            Some(KafkaCode::UnknownTopicId)
        );
    }

    #[test]
    fn test_to_millis_i32() {
        fn assert_invalid(d: Duration) {
            match to_millis_i32(d) {
                Err(Error::InvalidDuration) => {}
                other => panic!("Expected Err(InvalidDuration) but got {other:?}"),
            }
        }
        fn assert_valid(d: Duration, expected_millis: i32) {
            let r = to_millis_i32(d);
            match r {
                Ok(m) => assert_eq!(expected_millis, m),
                Err(e) => panic!("Expected Ok({expected_millis}) but got Err({e:?})"),
            }
        }
        assert_valid(Duration::from_millis(1_234), 1_234);
        assert_valid(Duration::new(540, 123_456_789), 540_123);
        assert_invalid(Duration::from_millis(u64::MAX));
        assert_invalid(Duration::from_millis(u64::from(u32::MAX)));
        assert_invalid(Duration::from_millis(i32::MAX as u64 + 1));
        assert_valid(Duration::from_millis(i32::MAX as u64 - 1), i32::MAX - 1);
    }

    #[test]
    fn test_validate_response_frame_size() {
        assert!(matches!(
            validate_response_frame_size(-1),
            Err(Error::CodecError)
        ));
        assert_eq!(validate_response_frame_size(0).unwrap(), 0);
        assert_eq!(
            validate_response_frame_size(i32::MAX).unwrap(),
            i32::MAX as usize
        );
    }

    #[test]
    fn test_validate_response_correlation() {
        assert!(validate_response_correlation(&42i32.to_be_bytes(), 42).is_ok());
        assert!(matches!(
            validate_response_correlation(&7i32.to_be_bytes(), 42),
            Err(Error::CorrelationIdMismatch {
                expected: 42,
                actual: 7
            })
        ));
        assert!(matches!(
            validate_response_correlation(&[0, 0, 0], 42),
            Err(Error::UnexpectedEOF)
        ));
    }
}
