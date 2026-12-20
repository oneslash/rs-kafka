use crate::codecs::Writer;
use crate::error::Result;

use super::zreader::Reader;
use super::{API_KEY_METADATA, Request};

#[derive(Debug)]
pub struct MetadataRequest<'a, T> {
    pub topics: &'a [T],
    pub allow_auto_topic_creation: bool,
    pub include_cluster_authorized_operations: bool,
    pub include_topic_authorized_operations: bool,
}

impl<'a, T: AsRef<str>> MetadataRequest<'a, T> {
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn new(topics: &'a [T]) -> MetadataRequest<'a, T> {
        Self::new_with_auto_topic_creation(topics, !topics.is_empty())
    }

    pub fn new_with_auto_topic_creation(
        topics: &'a [T],
        allow_auto_topic_creation: bool,
    ) -> MetadataRequest<'a, T> {
        MetadataRequest {
            topics,
            allow_auto_topic_creation,
            include_cluster_authorized_operations: false,
            include_topic_authorized_operations: false,
        }
    }
}

impl<T: AsRef<str>> Request for MetadataRequest<'_, T> {
    const API_KEY: i16 = API_KEY_METADATA;
    const MIN_VERSION: i16 = 8;
    const MAX_VERSION: i16 = 8;
    const FIRST_FLEXIBLE: i16 = 9;

    type Response = MetadataResponse;

    fn encode_body(&self, _version: i16, w: &mut Writer<'_>) -> Result<()> {
        // For metadata requests, a null topic array means "all topics".
        if self.topics.is_empty() {
            w.nullable_array_len(None)?;
        } else {
            w.array(self.topics, |w, t| w.string(t.as_ref()))?;
        }
        w.bool(self.allow_auto_topic_creation);
        w.bool(self.include_cluster_authorized_operations);
        w.bool(self.include_topic_authorized_operations);
        Ok(())
    }

    fn decode(&self, _version: i16, frame: Vec<u8>) -> Result<Self::Response> {
        let mut r = Reader::new(&frame, false);
        let correlation = r.response_header(false)?;
        let throttle_time_ms = r.i32()?;
        let brokers = r.array(|r| {
            Ok(BrokerMetadata {
                node_id: r.i32()?,
                host: r.string()?.to_owned(),
                port: r.i32()?,
                rack: r.nullable_string()?.unwrap_or_default().to_owned(),
            })
        })?;
        let cluster_id = r.nullable_string()?.unwrap_or_default().to_owned();
        let controller_id = r.i32()?;
        let topics = r.array(|r| {
            let error = r.i16()?;
            let topic = r.string()?.to_owned();
            let is_internal = r.i8()?;
            let partitions = r.array(|r| {
                Ok(PartitionMetadata {
                    error: r.i16()?,
                    id: r.i32()?,
                    leader: r.i32()?,
                    leader_epoch: r.i32()?,
                    replicas: r.array(Reader::i32)?,
                    isr: r.array(Reader::i32)?,
                    offline_replicas: r.array(Reader::i32)?,
                })
            })?;
            let topic_authorized_operations = r.i32()?;
            Ok(TopicMetadata {
                error,
                topic,
                is_internal,
                partitions,
                topic_authorized_operations,
            })
        })?;
        let cluster_authorized_operations = r.i32()?;
        Ok(MetadataResponse {
            correlation,
            throttle_time_ms,
            brokers,
            cluster_id,
            controller_id,
            topics,
            cluster_authorized_operations,
        })
    }
}

// --------------------------------------------------------------------

#[allow(dead_code)]
#[derive(Default, Debug)]
pub struct MetadataResponse {
    pub correlation: i32,
    pub throttle_time_ms: i32,
    pub brokers: Vec<BrokerMetadata>,
    pub cluster_id: String,
    pub controller_id: i32,
    pub topics: Vec<TopicMetadata>,
    pub cluster_authorized_operations: i32,
}

#[allow(dead_code)]
#[derive(Default, Debug)]
pub struct BrokerMetadata {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
    pub rack: String,
}

#[allow(dead_code)]
#[derive(Default, Debug)]
pub struct TopicMetadata {
    pub error: i16,
    pub topic: String,
    pub is_internal: i8,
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
    use crate::protocol::{Request, encode_request};

    use super::MetadataRequest;

    #[test]
    fn test_metadata_request_uses_v8_header() {
        let topics = vec!["topic-a".to_string()];
        let req = MetadataRequest::new(&topics);
        let frame = encode_request(&req, 8, 77, "client-a").unwrap();

        // api_key=3, api_version=8
        assert_eq!(&frame[4..8], &[0, 3, 0, 8]);
    }

    #[test]
    fn test_metadata_request_empty_topics_encodes_null_array() {
        let topics: Vec<String> = vec![];
        let req = MetadataRequest::new(&topics);
        let frame = encode_request(&req, 8, 77, "client-a").unwrap();
        let buf = &frame[4..];

        // Header (i16 key + i16 version + i32 correlation + string client_id)
        let header_len = 2 + 2 + 4 + 2 + "client-a".len();
        // topics array length should be null (-1)
        assert_eq!(&buf[header_len..header_len + 4], &[0xff, 0xff, 0xff, 0xff]);
        // allow_auto_topic_creation is false for "all topics" queries
        assert_eq!(buf[header_len + 4], 0);
    }

    #[test]
    fn test_metadata_request_explicit_topics_enables_auto_topic_creation() {
        let topics = vec!["topic-a".to_string()];
        let req = MetadataRequest::new(&topics);
        let frame = encode_request(&req, 8, 77, "client-a").unwrap();

        // Last 3 bytes are allow_auto_topic_creation, include_cluster_auth, include_topic_auth.
        assert_eq!(frame[frame.len() - 3], 1);
    }

    #[test]
    fn test_decode_metadata_response_v8_shape() {
        let mut buf = Vec::new();
        {
            let mut w = Writer::new(&mut buf, false);
            w.i32(77); // correlation
            w.i32(10); // throttle_time_ms
            w.i32(1); // brokers
            w.i32(1); // node_id
            w.string("broker").unwrap();
            w.i32(9092);
            w.nullable_string(Some("rack-a")).unwrap();
            w.nullable_string(Some("cluster-a")).unwrap();
            w.i32(1); // controller_id
            w.i32(1); // topics
            w.i16(0); // error_code
            w.string("topic-a").unwrap();
            w.i8(0); // is_internal
            w.i32(1); // partitions
            w.i16(0); // p.error_code
            w.i32(0); // partition_index
            w.i32(1); // leader_id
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
            w.i32(0); // topic_authorized_operations
            w.i32(0); // cluster_authorized_operations
        }

        let topics: Vec<String> = vec![];
        let resp = MetadataRequest::new(&topics).decode(8, buf).unwrap();
        assert_eq!(resp.correlation, 77);
        assert_eq!(resp.throttle_time_ms, 10);
        assert_eq!(resp.cluster_id, "cluster-a");
        assert_eq!(resp.brokers[0].rack, "rack-a");
        assert_eq!(resp.topics[0].is_internal, 0);
        assert_eq!(resp.topics[0].partitions[0].leader_epoch, 5);
    }
}
