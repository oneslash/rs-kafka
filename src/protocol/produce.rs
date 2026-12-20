use crate::client::ProduceMessage;
use crate::codecs::Writer;
use crate::compression::Compression;
use crate::error::{Error, KafkaCode, Result};
use crate::producer::{ProduceConfirm, ProducePartitionConfirm};
use crate::utils::TopicId;

use super::records::{RecordInput, encode_record_batch};
use super::zreader::Reader;
use super::{API_KEY_PRODUCE, Request};

#[derive(Debug)]
pub struct ProduceRequest<'a, 'b> {
    pub transactional_id: Option<&'a str>,
    pub required_acks: i16,
    pub timeout: i32,
    pub topic_partitions: Vec<TopicPartitionProduceRequest<'a, 'b>>,
    pub compression: Compression,
    #[allow(deprecated)]
    pub timestamp: Option<ProducerTimestamp>,
}

#[derive(Debug)]
pub struct TopicPartitionProduceRequest<'a, 'b> {
    pub topic: &'a str,
    pub topic_id: Option<TopicId>,
    pub partitions: Vec<PartitionProduceRequest<'b>>,
    pub compression: Compression,
    #[allow(unused, deprecated)]
    pub timestamp: Option<ProducerTimestamp>,
}

#[derive(Debug)]
pub struct PartitionProduceRequest<'b> {
    pub partition: i32,
    pub messages: Vec<RecordInput<'b>>,
}

#[allow(unused)]
#[deprecated(
    note = "Kafka brokers own LogAppendTime via topic config `message.timestamp.type` and reject v2 Produce batches with the LogAppendTime attribute bit set. Outgoing batches are always encoded as CreateTime; use Record::with_timestamp / ProduceMessage::with_timestamp for per-record timestamps."
)]
#[derive(Debug, Copy, Clone)]
#[repr(u8)]
pub enum ProducerTimestamp {
    CreateTime = 0,
    LogAppendTime = 8,
}

impl<'a, 'b> ProduceRequest<'a, 'b> {
    #[allow(deprecated)]
    pub fn new(
        required_acks: i16,
        timeout: i32,
        compression: Compression,
        #[cfg(feature = "producer_timestamp")] timestamp: Option<ProducerTimestamp>,
    ) -> ProduceRequest<'a, 'b> {
        ProduceRequest {
            transactional_id: None,
            required_acks,
            timeout,
            topic_partitions: vec![],
            compression,
            #[cfg(feature = "producer_timestamp")]
            timestamp,
            #[cfg(not(feature = "producer_timestamp"))]
            timestamp: None,
        }
    }

    pub fn add(&mut self, topic_id: Option<TopicId>, msg: &ProduceMessage<'a, 'b>) {
        let input = RecordInput {
            key: msg.key,
            value: msg.value,
            timestamp: msg.timestamp,
            headers: msg.headers,
        };
        for tp in &mut self.topic_partitions {
            if tp.topic == msg.topic {
                tp.add(msg.partition, input);
                return;
            }
        }
        let mut tp = TopicPartitionProduceRequest::new(
            msg.topic,
            topic_id,
            self.compression,
            self.timestamp,
        );
        tp.add(msg.partition, input);
        self.topic_partitions.push(tp);
    }

    fn topic_name_for_id(&self, topic_id: TopicId) -> Option<&str> {
        self.topic_partitions
            .iter()
            .find(|tp| tp.topic_id == Some(topic_id))
            .map(|tp| tp.topic)
    }
}

impl<'a, 'b> TopicPartitionProduceRequest<'a, 'b> {
    #[allow(deprecated)]
    pub fn new(
        topic: &'a str,
        topic_id: Option<TopicId>,
        compression: Compression,
        timestamp: Option<ProducerTimestamp>,
    ) -> TopicPartitionProduceRequest<'a, 'b> {
        TopicPartitionProduceRequest {
            topic,
            topic_id,
            partitions: vec![],
            compression,
            timestamp,
        }
    }

    pub fn add(&mut self, partition: i32, input: RecordInput<'b>) {
        if let Some(pp) = self
            .partitions
            .iter_mut()
            .find(|pp| pp.partition == partition)
        {
            pp.add(input);
            return;
        }

        self.partitions
            .push(PartitionProduceRequest::new(partition, input));
    }
}

impl<'b> PartitionProduceRequest<'b> {
    pub fn new(partition: i32, input: RecordInput<'b>) -> PartitionProduceRequest<'b> {
        PartitionProduceRequest {
            partition,
            messages: vec![input],
        }
    }

    pub fn add(&mut self, input: RecordInput<'b>) {
        self.messages.push(input);
    }

    fn encode_batch(&self, compression: Compression) -> Result<Vec<u8>> {
        // Outgoing v2 RecordBatches must always carry CreateTime (attribute bit 3 = 0);
        // brokers assign LogAppendTime from topic config `message.timestamp.type` and
        // reject producer batches that set LogAppendTime with InvalidTimestamp.
        encode_record_batch(&self.messages, compression)
    }
}

impl Request for ProduceRequest<'_, '_> {
    const API_KEY: i16 = API_KEY_PRODUCE;
    const MIN_VERSION: i16 = 9;
    const MAX_VERSION: i16 = 13;
    const FIRST_FLEXIBLE: i16 = 9;

    type Response = ProduceResponse;

    fn max_version(&self) -> i16 {
        if self
            .topic_partitions
            .iter()
            .all(|tp| tp.topic_id.is_some_and(|id| !id.is_zero()))
        {
            Self::MAX_VERSION
        } else {
            12
        }
    }

    fn encode_body(&self, version: i16, w: &mut Writer<'_>) -> Result<()> {
        w.nullable_string(self.transactional_id)?;
        w.i16(self.required_acks);
        w.i32(self.timeout);
        w.array(&self.topic_partitions, |w, tp| {
            if version >= 13 {
                let topic_id = tp
                    .topic_id
                    .filter(|id| !id.is_zero())
                    .ok_or(Error::CodecError)?;
                w.uuid(topic_id);
            } else {
                w.string(tp.topic)?;
            }
            w.array(&tp.partitions, |w, p| {
                w.i32(p.partition);
                let batch = p.encode_batch(tp.compression)?;
                w.nullable_bytes(Some(&batch))?;
                w.tags();
                Ok(())
            })?;
            w.tags();
            Ok(())
        })?;
        w.tags();
        Ok(())
    }

    fn decode(&self, version: i16, frame: Vec<u8>) -> Result<Self::Response> {
        let mut r = Reader::new(&frame, true);
        let correlation = r.response_header(true)?;
        let topic_partitions = r.array(|r| {
            let topic = if version >= 13 {
                let topic_id = r.uuid()?;
                self.topic_name_for_id(topic_id)
                    .ok_or(Error::CodecError)?
                    .to_owned()
            } else {
                r.string()?.to_owned()
            };
            let partitions = r.array(|r| {
                let partition = r.i32()?;
                let error = r.i16()?;
                let offset = r.i64()?;
                let log_append_time = r.i64()?;
                let log_start_offset = r.i64()?;
                let record_errors = r.array(|r| {
                    let batch_index = r.i32()?;
                    let batch_index_error_message =
                        r.nullable_string()?.unwrap_or_default().to_owned();
                    r.skip_tags()?;
                    Ok(RecordError {
                        batch_index,
                        batch_index_error_message,
                    })
                })?;
                let error_message = r.nullable_string()?.unwrap_or_default().to_owned();
                r.skip_tags()?;
                Ok(PartitionProduceResponse {
                    partition,
                    error,
                    offset,
                    log_append_time,
                    log_start_offset,
                    record_errors,
                    error_message,
                })
            })?;
            r.skip_tags()?;
            Ok(TopicPartitionProduceResponse { topic, partitions })
        })?;
        let throttle_time_ms = r.i32()?;
        r.skip_tags()?;
        Ok(ProduceResponse {
            correlation,
            topic_partitions,
            throttle_time_ms,
        })
    }
}

// --------------------------------------------------------------------

#[allow(dead_code)]
#[derive(Default, Debug, Clone)]
pub struct ProduceResponse {
    pub correlation: i32,
    pub topic_partitions: Vec<TopicPartitionProduceResponse>,
    pub throttle_time_ms: i32,
}

#[derive(Default, Debug, Clone)]
pub struct TopicPartitionProduceResponse {
    pub topic: String,
    pub partitions: Vec<PartitionProduceResponse>,
}

#[allow(dead_code)]
#[derive(Default, Debug, Clone)]
pub struct PartitionProduceResponse {
    pub partition: i32,
    pub error: i16,
    pub offset: i64,
    pub log_append_time: i64,
    pub log_start_offset: i64,
    pub record_errors: Vec<RecordError>,
    pub error_message: String,
}

#[allow(dead_code)]
#[derive(Default, Debug, Clone)]
pub struct RecordError {
    pub batch_index: i32,
    pub batch_index_error_message: String,
}

impl ProduceResponse {
    pub fn get_response(self) -> Vec<ProduceConfirm> {
        self.topic_partitions
            .into_iter()
            .map(TopicPartitionProduceResponse::get_response)
            .collect()
    }
}

impl TopicPartitionProduceResponse {
    pub fn get_response(self) -> ProduceConfirm {
        let Self { topic, partitions } = self;
        let partition_confirms = partitions
            .iter()
            .map(PartitionProduceResponse::get_response)
            .collect();

        ProduceConfirm {
            topic,
            partition_confirms,
        }
    }
}

impl PartitionProduceResponse {
    pub fn get_response(&self) -> ProducePartitionConfirm {
        ProducePartitionConfirm {
            partition: self.partition,
            offset: match KafkaCode::from_protocol(self.error) {
                None => Ok(self.offset),
                Some(code) => Err(code),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::client::ProduceMessage;
    use crate::codecs::Writer;
    use crate::compression::Compression;
    use crate::error::Error;
    use crate::protocol::{Request, encode_request};
    use crate::utils::TopicId;

    use super::ProduceRequest;

    #[test]
    fn test_produce_request_v9_to_v12_flexible_encoding() {
        let mut req = ProduceRequest::new(
            1,
            1_000,
            Compression::NONE,
            #[cfg(feature = "producer_timestamp")]
            None,
        );
        req.add(None, &ProduceMessage::new("topic-a", 0, None, Some(b"v")));
        assert_eq!(req.max_version(), 12);

        let frame = encode_request(&req, 12, 123, "client-a").unwrap();

        // api_key=0, api_version=12
        assert_eq!(&frame[4..8], &[0, 0, 0, 12]);
        // RequestHeader v2 ends with tag byte 0x00, followed by null transactional_id (0x00),
        // acks (0, 1), timeout (0, 0, 3, 0xe8), compact topics len 1+1=2.
        let header_len = 2 + 2 + 4 + 2 + "client-a".len() + 1;
        assert_eq!(
            &frame[4 + header_len..4 + header_len + 8],
            &[0x00, 0x00, 0x01, 0x00, 0x00, 0x03, 0xe8, 0x02]
        );
        // Trailing tags for partition, topic, and top-level
        assert_eq!(&frame[frame.len() - 3..], &[0x00, 0x00, 0x00]);
    }

    #[test]
    fn test_decode_v12_produce_response_with_tagged_fields() {
        let mut buf = Vec::new();
        {
            let mut w = Writer::new(&mut buf, true);
            w.i32(7); // correlation
            w.tags(); // ResponseHeader v1
            w.array_len(1).unwrap(); // topics
            w.string("topic-a").unwrap();
            w.array_len(1).unwrap(); // partitions
            w.i32(0); // partition
            w.i16(0); // error_code
            w.i64(42); // base_offset
            w.i64(-1); // log_append_time_ms
            w.i64(7); // log_start_offset
            w.array_len(1).unwrap(); // record_errors
            w.i32(3); // batch_index
            w.nullable_string(Some("bad record")).unwrap();
            w.tags(); // record_error tags
            w.nullable_string(Some("global error")).unwrap();
            // Include a tagged field (tag 0: CurrentLeader) on partition to verify skip_tags
            w.uvarint(1); // 1 tagged field
            w.uvarint(0); // tag 0
            w.uvarint(9); // len: leader_id(4) + leader_epoch(4) + tags(1)
            w.i32(1);
            w.i32(2);
            w.tags();
            w.tags(); // topic tags
            w.i32(5); // throttle_time_ms
            w.tags(); // top-level tags
        }

        let req = ProduceRequest::new(
            1,
            1_000,
            Compression::NONE,
            #[cfg(feature = "producer_timestamp")]
            None,
        );
        let resp = req.decode(12, buf).unwrap();
        assert_eq!(resp.correlation, 7);
        assert_eq!(resp.throttle_time_ms, 5);
        assert_eq!(resp.topic_partitions.len(), 1);
        let p = &resp.topic_partitions[0].partitions[0];
        assert_eq!(p.partition, 0);
        assert_eq!(p.offset, 42);
        assert_eq!(p.log_start_offset, 7);
        assert_eq!(p.record_errors.len(), 1);
        assert_eq!(p.record_errors[0].batch_index, 3);
        assert_eq!(p.record_errors[0].batch_index_error_message, "bad record");
        assert_eq!(p.error_message, "global error");
    }

    #[test]
    fn test_produce_v13_topic_id_roundtrip() {
        let tid = TopicId::from_bytes([0x99; 16]);
        let mut req = ProduceRequest::new(
            1,
            1_000,
            Compression::NONE,
            #[cfg(feature = "producer_timestamp")]
            None,
        );
        req.add(
            Some(tid),
            &ProduceMessage::new("topic-a", 0, None, Some(b"v")),
        );
        assert_eq!(req.max_version(), 13);

        let frame = encode_request(&req, 13, 123, "client-a").unwrap();
        assert_eq!(&frame[4..8], &[0, 0, 0, 13]);
        assert!(frame.windows(16).any(|w| w == tid.as_bytes()));

        let mut resp_buf = Vec::new();
        {
            let mut w = Writer::new(&mut resp_buf, true);
            w.i32(123);
            w.tags();
            w.array_len(1).unwrap();
            w.uuid(tid);
            w.array_len(1).unwrap();
            w.i32(0);
            w.i16(0);
            w.i64(99);
            w.i64(-1);
            w.i64(0);
            w.array_len(0).unwrap();
            w.nullable_string(None).unwrap();
            w.tags();
            w.tags();
            w.i32(0);
            w.tags();
        }
        let resp = req.decode(13, resp_buf).unwrap();
        assert_eq!(resp.topic_partitions[0].topic, "topic-a");
        assert_eq!(resp.topic_partitions[0].partitions[0].offset, 99);

        // Unknown TopicId in v13 response fails with CodecError
        let mut bad_buf = Vec::new();
        {
            let mut w = Writer::new(&mut bad_buf, true);
            w.i32(123);
            w.tags();
            w.array_len(1).unwrap();
            w.uuid(TopicId::from_bytes([0xee; 16]));
            w.array_len(0).unwrap();
            w.tags();
            w.i32(0);
            w.tags();
        }
        assert!(matches!(req.decode(13, bad_buf), Err(Error::CodecError)));
    }

    #[cfg(feature = "producer_timestamp")]
    #[test]
    #[allow(deprecated)]
    fn test_legacy_log_append_time_option_encodes_create_time_batch() {
        let mut req = ProduceRequest::new(
            1,
            1_000,
            Compression::NONE,
            Some(super::ProducerTimestamp::LogAppendTime),
        );
        req.add(
            None,
            &ProduceMessage::new("topic-a", 0, None, Some(b"payload")),
        );
        let batch = req.topic_partitions[0].partitions[0]
            .encode_batch(Compression::NONE)
            .unwrap();
        let attrs = i16::from_be_bytes([batch[21], batch[22]]);
        assert_eq!(
            attrs & 0x08,
            0,
            "outgoing v2 RecordBatches must carry CreateTime even when legacy LogAppendTime is set"
        );
    }
}
