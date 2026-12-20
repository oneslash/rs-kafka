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

    mod k4_golden_fixtures {
        use std::collections::HashMap;

        use crate::client::DEFAULT_MAX_DECOMPRESSED_BYTES;
        use crate::protocol::{
            API_KEY_API_VERSIONS, API_KEY_FETCH, API_KEY_GROUP_COORDINATOR, API_KEY_METADATA,
            API_KEY_OFFSET, API_KEY_OFFSET_COMMIT, API_KEY_OFFSET_FETCH, API_KEY_PRODUCE,
            API_KEY_SASL_AUTHENTICATE, API_KEY_SASL_HANDSHAKE, ApiVersionsRequest, FetchRequest,
            MetadataRequest, OffsetFetchRequest, Request,
        };

        const API_VERSIONS_K440: &[u8] =
            include_bytes!("../../test-data/k4/api_versions_v4_k440.bin");
        const API_VERSIONS_K412: &[u8] =
            include_bytes!("../../test-data/k4/api_versions_v4_k412.bin");
        const METADATA_V13_K440: &[u8] = include_bytes!("../../test-data/k4/metadata_v13_k440.bin");
        const FETCH_V12_K440: &[u8] = include_bytes!("../../test-data/k4/fetch_v12_k440.bin");
        const FETCH_V18_K440: &[u8] = include_bytes!("../../test-data/k4/fetch_v18_k440.bin");
        const OFFSET_FETCH_V10_K440: &[u8] =
            include_bytes!("../../test-data/k4/offset_fetch_v10_k440.bin");
        const OFFSET_FETCH_V9_K412: &[u8] =
            include_bytes!("../../test-data/k4/offset_fetch_v9_k412.bin");

        fn assert_every_prefix_errors<R: Request>(req: &R, version: i16, full: &[u8]) {
            for len in 0..full.len() {
                assert!(
                    req.decode(version, full[..len].to_vec()).is_err(),
                    "truncated prefix of len {len}/{} unexpectedly decoded for api_key={} v{version}",
                    full.len(),
                    R::API_KEY
                );
            }
        }

        #[test]
        fn decode_real_kafka_440_and_412_api_versions_v4() {
            let req = ApiVersionsRequest::new();

            let resp_440 = req.decode(4, API_VERSIONS_K440.to_vec()).unwrap();
            assert_eq!(resp_440.error_code, 0);
            let k440: HashMap<i16, (i16, i16)> = resp_440
                .api_keys
                .iter()
                .map(|a| (a.api_key, (a.min_version, a.max_version)))
                .collect();
            assert_eq!(k440[&API_KEY_PRODUCE].1, 13);
            assert_eq!(k440[&API_KEY_FETCH].1, 18);
            assert_eq!(k440[&API_KEY_OFFSET].1, 11);
            assert_eq!(k440[&API_KEY_METADATA].1, 13);
            assert_eq!(k440[&API_KEY_OFFSET_COMMIT].1, 10);
            assert_eq!(k440[&API_KEY_OFFSET_FETCH].1, 10);
            assert_eq!(k440[&API_KEY_GROUP_COORDINATOR].1, 6);
            assert_eq!(k440[&API_KEY_SASL_HANDSHAKE].1, 1);
            assert_eq!(k440[&API_KEY_API_VERSIONS].1, 5);
            assert_eq!(k440[&API_KEY_SASL_AUTHENTICATE].1, 2);

            let resp_412 = req.decode(4, API_VERSIONS_K412.to_vec()).unwrap();
            assert_eq!(resp_412.error_code, 0);
            let k412: HashMap<i16, (i16, i16)> = resp_412
                .api_keys
                .iter()
                .map(|a| (a.api_key, (a.min_version, a.max_version)))
                .collect();
            assert_eq!(k412[&API_KEY_OFFSET_COMMIT].1, 9);
            assert_eq!(k412[&API_KEY_OFFSET_FETCH].1, 9);
            assert_eq!(k412[&API_KEY_OFFSET].1, 10);
            assert_eq!(k412[&API_KEY_API_VERSIONS].1, 4);

            assert_every_prefix_errors(&req, 4, API_VERSIONS_K440);
            assert_every_prefix_errors(&req, 4, API_VERSIONS_K412);
        }

        #[test]
        fn decode_real_kafka_440_metadata_v13_fetch_v12_v18_and_offset_fetch_v10() {
            let topics = ["kafka-rust-test"];
            let md_req = MetadataRequest::new(&topics);
            let md = md_req.decode(13, METADATA_V13_K440.to_vec()).unwrap();
            assert_eq!(md.error, 0);
            assert_eq!(md.cluster_id.as_deref(), Some("4L6g3nShT-eMCtK--X86sw"));
            assert_eq!(md.brokers.len(), 1);
            assert_eq!(md.brokers[0].host, "127.0.0.1");
            assert_eq!(md.brokers[0].port, 9092);
            assert_eq!(md.topics.len(), 1);
            let t = &md.topics[0];
            assert_eq!(t.topic, "kafka-rust-test");
            assert!(!t.topic_id.is_zero());
            assert_eq!(t.partitions.len(), 2);
            let tid = t.topic_id;
            assert_every_prefix_errors(&md_req, 13, METADATA_V13_K440);

            // Fetch v12 (name-based)
            let mut fetch_v12_req = FetchRequest::new(
                500,
                1,
                1024 * 1024,
                "",
                true,
                DEFAULT_MAX_DECOMPRESSED_BYTES,
            );
            fetch_v12_req.add("kafka-rust-test", None, 0, 0, 65536);
            let fetch_v12 = fetch_v12_req.decode(12, FETCH_V12_K440.to_vec()).unwrap();
            assert_eq!(fetch_v12.topics().len(), 1);
            assert_eq!(fetch_v12.topics()[0].topic(), "kafka-rust-test");
            let msgs_v12 = fetch_v12.topics()[0].partitions()[0]
                .data()
                .unwrap()
                .messages();
            assert_eq!(msgs_v12.len(), 1);
            assert_eq!(msgs_v12[0].offset, 0);
            assert_eq!(msgs_v12[0].key, None);
            assert_eq!(msgs_v12[0].value, Some(b"a".as_slice()));
            assert_eq!(
                msgs_v12[0].timestamp_type,
                crate::utils::TimestampType::CreateTime
            );
            assert!(msgs_v12[0].timestamp > 0);
            assert!(msgs_v12[0].headers.is_empty());
            assert_every_prefix_errors(&fetch_v12_req, 12, FETCH_V12_K440);

            // Fetch v18 (TopicId-based)
            let mut fetch_v18_req = FetchRequest::new(
                500,
                1,
                1024 * 1024,
                "",
                true,
                DEFAULT_MAX_DECOMPRESSED_BYTES,
            );
            fetch_v18_req.add("kafka-rust-test", Some(tid), 0, 0, 65536);
            let fetch_v18 = fetch_v18_req.decode(18, FETCH_V18_K440.to_vec()).unwrap();
            assert_eq!(fetch_v18.topics().len(), 1);
            assert_eq!(fetch_v18.topics()[0].topic(), "kafka-rust-test");
            let msgs_v18 = fetch_v18.topics()[0].partitions()[0]
                .data()
                .unwrap()
                .messages();
            assert_eq!(msgs_v18.len(), 1);
            assert_eq!(msgs_v18[0].offset, 0);
            assert_eq!(msgs_v18[0].key, None);
            assert_eq!(msgs_v18[0].value, Some(b"a".as_slice()));
            assert_eq!(
                msgs_v18[0].timestamp_type,
                crate::utils::TimestampType::CreateTime
            );
            assert!(msgs_v18[0].timestamp > 0);
            assert!(msgs_v18[0].headers.is_empty());
            assert_every_prefix_errors(&fetch_v18_req, 18, FETCH_V18_K440);

            // OffsetFetch v10 (TopicId-based)
            let mut of_v10_req = OffsetFetchRequest::new("kafka-rust-tester");
            of_v10_req.add("kafka-rust-test", Some(tid), 0);
            of_v10_req.add("kafka-rust-test", Some(tid), 1);
            let of_v10 = of_v10_req
                .decode(10, OFFSET_FETCH_V10_K440.to_vec())
                .unwrap();
            assert!(of_v10.group_error().is_none());
            assert_eq!(of_v10.topic_partitions.len(), 1);
            assert_eq!(of_v10.topic_partitions[0].topic, "kafka-rust-test");
            let offsets_v10: HashMap<i32, i64> = of_v10.topic_partitions[0]
                .partitions
                .iter()
                .map(|p| (p.partition, p.offset))
                .collect();
            assert_eq!(offsets_v10.get(&0), Some(&500));
            assert_eq!(offsets_v10.get(&1), Some(&600));
            assert_every_prefix_errors(&of_v10_req, 10, OFFSET_FETCH_V10_K440);
        }

        #[test]
        fn decode_real_kafka_412_offset_fetch_v9() {
            let mut of_v9_req = OffsetFetchRequest::new("kafka-rust-tester");
            of_v9_req.add("kafka-rust-test", None, 0);
            of_v9_req.add("kafka-rust-test", None, 1);
            let of_v9 = of_v9_req.decode(9, OFFSET_FETCH_V9_K412.to_vec()).unwrap();
            assert!(of_v9.group_error().is_none());
            assert_eq!(of_v9.topic_partitions.len(), 1);
            assert_eq!(of_v9.topic_partitions[0].topic, "kafka-rust-test");
            let offsets_v9: HashMap<i32, i64> = of_v9.topic_partitions[0]
                .partitions
                .iter()
                .map(|p| (p.partition, p.offset))
                .collect();
            assert_eq!(offsets_v9.get(&0), Some(&309));
            assert_eq!(offsets_v9.get(&1), Some(&305));
            assert_every_prefix_errors(&of_v9_req, 9, OFFSET_FETCH_V9_K412);
        }
    }
}
