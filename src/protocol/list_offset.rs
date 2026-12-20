use crate::codecs::Writer;
use crate::error::{KafkaCode, Result};
use crate::utils::TimestampedPartitionOffset;

use super::zreader::Reader;
use super::{API_KEY_OFFSET, Request};

/// https://kafka.apache.org/protocol.html#The_Messages_ListOffsets
#[derive(Debug)]
pub struct ListOffsetsRequest<'a> {
    pub replica: i32,
    pub isolation_level: i8,
    pub topics: Vec<TopicListOffsetsRequest<'a>>,
    pub timeout_ms: i32,
}

#[derive(Debug)]
pub struct TopicListOffsetsRequest<'a> {
    pub topic: &'a str,
    pub partitions: Vec<PartitionListOffsetsRequest>,
}

#[derive(Default, Debug)]
pub struct PartitionListOffsetsRequest {
    pub partition: i32,
    pub current_leader_epoch: i32,
    pub time: i64,
}

impl<'a> ListOffsetsRequest<'a> {
    pub fn new(timeout_ms: i32) -> ListOffsetsRequest<'a> {
        ListOffsetsRequest {
            replica: -1,
            isolation_level: 0,
            topics: vec![],
            timeout_ms,
        }
    }

    pub fn add(&mut self, topic: &'a str, partition: i32, time: i64) {
        for tp in &mut self.topics {
            if tp.topic == topic {
                tp.add(partition, time);
                return;
            }
        }
        let mut tp = TopicListOffsetsRequest::new(topic);
        tp.add(partition, time);
        self.topics.push(tp);
    }
}

impl<'a> TopicListOffsetsRequest<'a> {
    fn new(topic: &'a str) -> TopicListOffsetsRequest<'a> {
        TopicListOffsetsRequest {
            topic,
            partitions: vec![],
        }
    }
    fn add(&mut self, partition: i32, time: i64) {
        self.partitions
            .push(PartitionListOffsetsRequest::new(partition, time));
    }
}

impl PartitionListOffsetsRequest {
    fn new(partition: i32, time: i64) -> PartitionListOffsetsRequest {
        PartitionListOffsetsRequest {
            partition,
            current_leader_epoch: -1,
            time,
        }
    }
}

impl Request for ListOffsetsRequest<'_> {
    const API_KEY: i16 = API_KEY_OFFSET;
    const MIN_VERSION: i16 = 6;
    const MAX_VERSION: i16 = 11;
    const FIRST_FLEXIBLE: i16 = 6;

    type Response = ListOffsetsResponse;

    fn encode_body(&self, version: i16, w: &mut Writer<'_>) -> Result<()> {
        w.i32(self.replica);
        w.i8(self.isolation_level);
        w.array(&self.topics, |w, tp| {
            w.string(tp.topic)?;
            w.array(&tp.partitions, |w, p| {
                w.i32(p.partition);
                w.i32(p.current_leader_epoch);
                w.i64(p.time);
                w.tags();
                Ok(())
            })?;
            w.tags();
            Ok(())
        })?;
        if version >= 10 {
            w.i32(self.timeout_ms);
        }
        w.tags();
        Ok(())
    }

    fn decode(&self, _version: i16, frame: Vec<u8>) -> Result<Self::Response> {
        let mut r = Reader::new(&frame, true);
        let correlation = r.response_header(true)?;
        let throttle_time_ms = r.i32()?;
        let topics = r.array(|r| {
            let topic = r.string()?.to_owned();
            let partitions = r.array(|r| {
                let partition = r.i32()?;
                let error_code = r.i16()?;
                let timestamp = r.i64()?;
                let offset = r.i64()?;
                let leader_epoch = r.i32()?;
                r.skip_tags()?;
                Ok(TimestampedPartitionOffsetListOffsetsResponse {
                    partition,
                    error_code,
                    timestamp,
                    offset,
                    leader_epoch,
                })
            })?;
            r.skip_tags()?;
            Ok(TopicListOffsetsResponse { topic, partitions })
        })?;
        r.skip_tags()?;
        Ok(ListOffsetsResponse {
            correlation,
            throttle_time_ms,
            topics,
        })
    }

    fn is_unsupported_version(resp: &Self::Response) -> bool {
        let code = KafkaCode::UnsupportedVersion.code();
        resp.topics
            .iter()
            .any(|t| t.partitions.iter().any(|p| p.error_code == code))
    }
}

// -------------------------------------

#[allow(dead_code)]
#[derive(Default, Debug)]
pub struct ListOffsetsResponse {
    pub correlation: i32,
    pub throttle_time_ms: i32,
    pub topics: Vec<TopicListOffsetsResponse>,
}

#[derive(Default, Debug)]
pub struct TopicListOffsetsResponse {
    pub topic: String,
    pub partitions: Vec<TimestampedPartitionOffsetListOffsetsResponse>,
}

#[allow(dead_code)]
#[derive(Default, Debug)]
pub struct TimestampedPartitionOffsetListOffsetsResponse {
    pub partition: i32,
    pub error_code: i16,
    pub timestamp: i64,
    pub offset: i64,
    pub leader_epoch: i32,
}

impl TimestampedPartitionOffsetListOffsetsResponse {
    pub fn to_offset(&self) -> std::result::Result<TimestampedPartitionOffset, KafkaCode> {
        match KafkaCode::from_code(self.error_code) {
            Some(code) => Err(code),
            None => Ok(TimestampedPartitionOffset {
                partition: self.partition,
                offset: self.offset,
                time: self.timestamp,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::codecs::Writer;
    use crate::protocol::{Request, encode_request};

    use super::ListOffsetsRequest;

    #[test]
    fn test_list_offsets_request_v9_vs_v10_encoding() {
        let mut req = ListOffsetsRequest::new(15_000);
        req.add("topic-a", 2, -1);

        let frame_v9 = encode_request(&req, 9, 11, "client-a").unwrap();
        let mut expected_v9 = Vec::new();
        {
            let mut w = Writer::new(&mut expected_v9, true);
            w.request_header(2, 9, 11, "client-a").unwrap();
            w.i32(-1); // replica
            w.i8(0); // isolation_level
            w.array_len(1).unwrap();
            w.string("topic-a").unwrap();
            w.array_len(1).unwrap();
            w.i32(2); // partition
            w.i32(-1); // current_leader_epoch
            w.i64(-1); // time
            w.tags();
            w.tags();
            w.tags();
        }
        assert_eq!(&frame_v9[4..], expected_v9.as_slice());

        let frame_v10 = encode_request(&req, 10, 11, "client-a").unwrap();
        let mut expected_v10 = Vec::new();
        {
            let mut w = Writer::new(&mut expected_v10, true);
            w.request_header(2, 10, 11, "client-a").unwrap();
            w.i32(-1); // replica
            w.i8(0); // isolation_level
            w.array_len(1).unwrap();
            w.string("topic-a").unwrap();
            w.array_len(1).unwrap();
            w.i32(2); // partition
            w.i32(-1); // current_leader_epoch
            w.i64(-1); // time
            w.tags();
            w.tags();
            w.i32(15_000); // timeout_ms added in v10
            w.tags();
        }
        assert_eq!(&frame_v10[4..], expected_v10.as_slice());
    }

    #[test]
    fn test_list_offsets_response_v10_decoding() {
        let mut buf = Vec::new();
        {
            let mut w = Writer::new(&mut buf, true);
            w.i32(11); // correlation
            w.tags(); // ResponseHeader v1
            w.i32(25); // throttle_time_ms
            w.array_len(1).unwrap(); // topics
            w.string("topic-a").unwrap();
            w.array_len(1).unwrap(); // partitions
            w.i32(2); // partition
            w.i16(0); // error_code
            w.i64(123); // timestamp
            w.i64(456); // offset
            w.i32(9); // leader_epoch
            w.tags();
            w.tags();
            w.tags();
        }

        let resp = ListOffsetsRequest::new(30_000).decode(10, buf).unwrap();
        assert_eq!(resp.correlation, 11);
        assert_eq!(resp.throttle_time_ms, 25);
        let p = &resp.topics[0].partitions[0];
        assert_eq!(p.partition, 2);
        assert_eq!(p.timestamp, 123);
        assert_eq!(p.offset, 456);
        assert_eq!(p.leader_epoch, 9);
    }
}
