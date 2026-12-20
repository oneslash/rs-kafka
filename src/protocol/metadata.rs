use crate::codecs::Writer;
use crate::error::{KafkaCode, Result};
use crate::utils::TopicId;

use super::zreader::Reader;
use super::{API_KEY_METADATA, Request};

#[derive(Debug)]
pub struct MetadataRequest<'a, T> {
    pub topics: &'a [T],
    pub allow_auto_topic_creation: bool,
    pub include_topic_authorized_operations: bool,
}

impl<'a, T: AsRef<str>> MetadataRequest<'a, T> {
    pub fn new_with_auto_topic_creation(
        topics: &'a [T],
        allow_auto_topic_creation: bool,
    ) -> MetadataRequest<'a, T> {
        MetadataRequest {
            topics,
            allow_auto_topic_creation,
            include_topic_authorized_operations: false,
        }
    }
}

impl<T: AsRef<str>> Request for MetadataRequest<'_, T> {
    const API_KEY: i16 = API_KEY_METADATA;
    const MIN_VERSION: i16 = 12;
    const MAX_VERSION: i16 = 13;
    const FIRST_FLEXIBLE: i16 = 9;

    type Response = MetadataResponse;

    fn encode_body(&self, _version: i16, w: &mut Writer<'_>) -> Result<()> {
        // For metadata requests, a null topic array means "all topics".
        // In v10+, each MetadataRequestTopic encodes TopicId FIRST, then Name.
        if self.topics.is_empty() {
            w.nullable_array_len(None)?;
        } else {
            w.array(self.topics, |w, t| {
                w.uuid(TopicId::ZERO);
                w.nullable_string(Some(t.as_ref()))?;
                w.tags();
                Ok(())
            })?;
        }
        w.bool(self.allow_auto_topic_creation);
        // IncludeClusterAuthorizedOperations was removed in v11.
        w.bool(self.include_topic_authorized_operations);
        w.tags();
        Ok(())
    }

    fn decode(&self, version: i16, frame: Vec<u8>) -> Result<Self::Response> {
        let mut r = Reader::new(&frame, true);
        let correlation = r.response_header(true)?;
        let throttle_time_ms = r.i32()?;
        let brokers = r.array(|r| {
            let node_id = r.i32()?;
            let host = r.string()?.to_owned();
            let port = r.i32()?;
            let rack = r.nullable_string()?.map(ToOwned::to_owned);
            r.skip_tags()?;
            Ok(BrokerMetadata {
                node_id,
                host,
                port,
                rack,
            })
        })?;
        let cluster_id = r.nullable_string()?.map(ToOwned::to_owned);
        let controller_id = r.i32()?;
        let topics = r.array(|r| {
            let error = r.i16()?;
            let topic = r.nullable_string()?.unwrap_or_default().to_owned();
            let topic_id = r.uuid()?;
            let is_internal = r.bool()?;
            let partitions = r.array(|r| {
                let error = r.i16()?;
                let id = r.i32()?;
                let leader = r.i32()?;
                let leader_epoch = r.i32()?;
                let replicas = r.array(Reader::i32)?;
                let isr = r.array(Reader::i32)?;
                let offline_replicas = r.array(Reader::i32)?;
                r.skip_tags()?;
                Ok(PartitionMetadata {
                    error,
                    id,
                    leader,
                    leader_epoch,
                    replicas,
                    isr,
                    offline_replicas,
                })
            })?;
            let topic_authorized_operations = r.i32()?;
            r.skip_tags()?;
            Ok(TopicMetadata {
                error,
                topic,
                topic_id,
                is_internal,
                partitions,
                topic_authorized_operations,
            })
        })?;
        let error = if version >= 13 { r.i16()? } else { 0 };
        r.skip_tags()?;
        Ok(MetadataResponse {
            correlation,
            throttle_time_ms,
            brokers,
            cluster_id,
            controller_id,
            topics,
            error,
        })
    }

    fn is_unsupported_version(resp: &Self::Response) -> bool {
        resp.error == KafkaCode::UnsupportedVersion.code()
    }
}

// --------------------------------------------------------------------

#[allow(dead_code)]
#[derive(Default, Debug)]
pub struct MetadataResponse {
    pub correlation: i32,
    pub throttle_time_ms: i32,
    pub brokers: Vec<BrokerMetadata>,
    pub cluster_id: Option<String>,
    pub controller_id: i32,
    pub topics: Vec<TopicMetadata>,
    pub error: i16,
}

#[allow(dead_code)]
#[derive(Default, Debug)]
pub struct BrokerMetadata {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
}

#[allow(dead_code)]
#[derive(Default, Debug)]
pub struct TopicMetadata {
    pub error: i16,
    pub topic: String,
    pub topic_id: TopicId,
    pub is_internal: bool,
    pub partitions: Vec<PartitionMetadata>,
    pub topic_authorized_operations: i32,
}

#[allow(dead_code)]
#[derive(Default, Debug)]
pub struct PartitionMetadata {
    pub error: i16,
    pub id: i32,
    pub leader: i32,
    pub leader_epoch: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub offline_replicas: Vec<i32>,
}

#[cfg(test)]
mod tests {
    use crate::codecs::Writer;
    use crate::error::KafkaCode;
    use crate::protocol::{Request, encode_request};
    use crate::utils::TopicId;

    use super::MetadataRequest;

    #[test]
    fn test_metadata_request_v12_and_v13_encoding() {
        let topics = vec!["topic-a".to_string()];
        for allow_auto in [true, false] {
            let req = MetadataRequest::new_with_auto_topic_creation(&topics, allow_auto);
            let frame = encode_request(&req, 13, 77, "client-a").unwrap();

            let mut expected = Vec::new();
            {
                let mut w = Writer::new(&mut expected, true);
                w.request_header(3, 13, 77, "client-a").unwrap();
                w.array_len(1).unwrap();
                w.uuid(TopicId::ZERO); // TopicId FIRST
                w.nullable_string(Some("topic-a")).unwrap();
                w.tags();
                w.bool(allow_auto); // allow_auto_topic_creation
                w.bool(false); // include_topic_authorized_operations
                w.tags();
            }
            assert_eq!(&frame[4..], expected.as_slice());
        }
    }

    #[test]
    fn test_metadata_request_empty_topics_encodes_compact_null_array() {
        let topics: Vec<String> = vec![];
        let req = MetadataRequest::new_with_auto_topic_creation(&topics, false);
        let frame = encode_request(&req, 13, 77, "client-a").unwrap();
        let buf = &frame[4..];

        // RequestHeader v2: api_key(2) + ver(2) + corr(4) + classic str(2 + 8) + tag(1) = 19
        let header_len = 2 + 2 + 4 + 2 + "client-a".len() + 1;
        // compact null array is single byte 0x00
        assert_eq!(buf[header_len], 0x00);
        // allow_auto_topic_creation = false, include_topic_auth = false, tags = 0x00
        assert_eq!(&buf[header_len + 1..], &[0x00, 0x00, 0x00]);
    }

    #[test]
    fn test_decode_metadata_response_v12_and_v13_shapes() {
        let tid = TopicId::from_bytes([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]);
        let build = |version: i16, top_error: i16| {
            let mut buf = Vec::new();
            let mut w = Writer::new(&mut buf, true);
            w.i32(77); // correlation
            w.tags(); // ResponseHeader v1
            w.i32(10); // throttle_time_ms
            w.array_len(2).unwrap();
            // Broker 1 with rack
            w.i32(1);
            w.string("broker-1").unwrap();
            w.i32(9092);
            w.nullable_string(Some("rack-a")).unwrap();
            w.tags();
            // Broker 2 with null rack
            w.i32(2);
            w.string("broker-2").unwrap();
            w.i32(9092);
            w.nullable_string(None).unwrap();
            w.tags();
            w.nullable_string(Some("cluster-a")).unwrap();
            w.i32(1); // controller_id
            w.array_len(1).unwrap(); // topics
            w.i16(0); // topic error
            w.nullable_string(Some("topic-a")).unwrap();
            w.uuid(tid);
            w.bool(false); // is_internal
            w.array_len(1).unwrap(); // partitions
            w.i16(0); // p.error
            w.i32(0); // p.id
            w.i32(1); // leader
            w.i32(5); // leader_epoch
            w.array(&[1i32], |w, &id| {
                w.i32(id);
                Ok(())
            })
            .unwrap();
            w.array(&[1i32], |w, &id| {
                w.i32(id);
                Ok(())
            })
            .unwrap();
            w.array(&[] as &[i32], |_, _| Ok(())).unwrap();
            w.tags(); // partition tags
            w.i32(-2_147_483_648); // topic_authorized_operations
            w.tags(); // topic tags
            if version >= 13 {
                w.i16(top_error);
            }
            w.tags(); // response tags
            buf
        };

        let topics: Vec<String> = vec![];
        let r12 = MetadataRequest::new_with_auto_topic_creation(&topics, false)
            .decode(12, build(12, 0))
            .unwrap();
        assert_eq!(r12.correlation, 77);
        assert_eq!(r12.throttle_time_ms, 10);
        assert_eq!(r12.cluster_id.as_deref(), Some("cluster-a"));
        assert_eq!(r12.brokers[0].rack.as_deref(), Some("rack-a"));
        assert_eq!(r12.brokers[1].rack, None);
        assert_eq!(r12.topics[0].topic_id, tid);
        assert!(!r12.topics[0].is_internal);
        assert_eq!(r12.topics[0].partitions[0].leader_epoch, 5);
        assert_eq!(r12.error, 0);

        let r13 = MetadataRequest::new_with_auto_topic_creation(&topics, false)
            .decode(13, build(13, KafkaCode::RebootstrapRequired.code()))
            .unwrap();
        assert_eq!(r13.error, KafkaCode::RebootstrapRequired.code());
    }
}
