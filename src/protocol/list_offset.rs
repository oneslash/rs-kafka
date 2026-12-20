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
    pub fn new() -> ListOffsetsRequest<'a> {
        ListOffsetsRequest {
            replica: -1,
            isolation_level: 0,
            topics: vec![],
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
    const MIN_VERSION: i16 = 5;
    const MAX_VERSION: i16 = 5;
    const FIRST_FLEXIBLE: i16 = 6;

    type Response = ListOffsetsResponse;

    fn encode_body(&self, _version: i16, w: &mut Writer<'_>) -> Result<()> {
        w.i32(self.replica);
        w.i8(self.isolation_level);
        w.array(&self.topics, |w, tp| {
            w.string(tp.topic)?;
            w.array(&tp.partitions, |w, p| {
                w.i32(p.partition);
                w.i32(p.current_leader_epoch);
                w.i64(p.time);
                Ok(())
            })
        })
    }

    fn decode(&self, _version: i16, frame: Vec<u8>) -> Result<Self::Response> {
        let mut r = Reader::new(&frame, false);
        let correlation = r.response_header(false)?;
        let throttle_time_ms = r.i32()?;
        let topics = r.array(|r| {
            let topic = r.string()?.to_owned();
            let partitions = r.array(|r| {
                Ok(TimestampedPartitionOffsetListOffsetsResponse {
                    partition: r.i32()?,
                    error_code: r.i16()?,
                    timestamp: r.i64()?,
                    offset: r.i64()?,
                    leader_epoch: r.i32()?,
                })
            })?;
            Ok(TopicListOffsetsResponse { topic, partitions })
        })?;
        Ok(ListOffsetsResponse {
            correlation,
            throttle_time_ms,
            topics,
        })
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
        match KafkaCode::from_protocol(self.error_code) {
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
    fn test_list_offsets_request_v5_encoding_includes_isolation_and_leader_epoch() {
        let mut req = ListOffsetsRequest::new();
        req.add("topic-a", 2, -1);

        let frame = encode_request(&req, 5, 11, "client-a").unwrap();
        let buf = &frame[4..];

        // api_key=2, api_version=5
        assert_eq!(&buf[0..4], &[0, 2, 0, 5]);
        let mut expected = Vec::new();
        {
            let mut w = Writer::new(&mut expected, false);
            w.request_header(2, 5, 11, "client-a").unwrap();
            w.i32(-1); // replica
            w.i8(0); // isolation_level
            w.i32(1); // topics len
            w.string("topic-a").unwrap();
            w.i32(1); // partitions len
            w.i32(2); // partition
            w.i32(-1); // current_leader_epoch
            w.i64(-1); // time
        }
        assert_eq!(buf, expected.as_slice());
    }

    #[test]
    fn test_list_offsets_response_v5_decoding() {
        let mut buf = Vec::new();
        {
            let mut w = Writer::new(&mut buf, false);
            w.i32(11); // correlation
            w.i32(25); // throttle_time_ms
            w.i32(1); // topics len
            w.string("topic-a").unwrap();
            w.i32(1); // partitions len
            w.i32(2); // partition
            w.i16(0); // error_code
            w.i64(123); // timestamp
            w.i64(456); // offset
            w.i32(9); // leader_epoch
        }

        let resp = ListOffsetsRequest::new().decode(5, buf).unwrap();
        assert_eq!(resp.correlation, 11);
        assert_eq!(resp.throttle_time_ms, 25);
        let p = &resp.topics[0].partitions[0];
        assert_eq!(p.partition, 2);
        assert_eq!(p.timestamp, 123);
        assert_eq!(p.offset, 456);
        assert_eq!(p.leader_epoch, 9);
    }
}
