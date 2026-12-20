//! A representation of fetched messages from Kafka.

use std::borrow::Cow;
use std::collections::HashMap;
use std::hash::BuildHasherDefault;
use std::io::Write;
use std::sync::Arc;
use std::{mem, result};

use fnv::FnvHasher;

use crate::codecs::ToByte;
use crate::{Error, Result};

use super::records::{
    decode_uncompressed_record_set_with_next_offset, decompress_record_set_with_budget,
    record_set_has_compressed_batches,
};
use super::zreader::ZReader;
use super::{API_KEY_FETCH, HeaderRequest};

pub type PartitionHasher = BuildHasherDefault<FnvHasher>;
const FETCH_API_VERSION: i16 = 11;

#[derive(Debug)]
pub struct FetchRequest<'a, 'b> {
    pub header: HeaderRequest<'a>,
    pub replica: i32,
    pub max_wait_time: i32,
    pub min_bytes: i32,
    pub max_bytes: i32,
    pub isolation_level: i8,
    pub session_id: i32,
    pub session_epoch: i32,
    pub rack_id: &'a str,
    // topic -> partitions
    pub topic_partitions: HashMap<&'b str, TopicPartitionFetchRequest>,
}

#[derive(Debug)]
pub struct TopicPartitionFetchRequest {
    // partition-id -> partition-data
    pub partitions: HashMap<i32, PartitionFetchRequest, PartitionHasher>,
}

#[derive(Debug)]
pub struct PartitionFetchRequest {
    pub current_leader_epoch: i32,
    pub offset: i64,
    pub log_start_offset: i64,
    pub max_bytes: i32,
}

impl<'a, 'b> FetchRequest<'a, 'b> {
    pub fn new_v11(
        correlation_id: i32,
        client_id: &'a str,
        max_wait_time: i32,
        min_bytes: i32,
        max_bytes: i32,
        rack_id: &'a str,
    ) -> FetchRequest<'a, 'b> {
        FetchRequest {
            header: HeaderRequest::new(API_KEY_FETCH, FETCH_API_VERSION, correlation_id, client_id),
            replica: -1,
            max_wait_time,
            min_bytes,
            max_bytes,
            isolation_level: 0,
            session_id: 0,
            session_epoch: -1,
            rack_id,
            topic_partitions: HashMap::new(),
        }
    }

    pub fn add(&mut self, topic: &'b str, partition: i32, offset: i64, max_bytes: i32) {
        self.topic_partitions
            .entry(topic)
            .or_insert_with(TopicPartitionFetchRequest::new)
            .add(partition, offset, max_bytes);
    }

    pub fn get<'d>(&'a self, topic: &'d str) -> Option<&'a TopicPartitionFetchRequest> {
        self.topic_partitions.get(topic)
    }
}

impl TopicPartitionFetchRequest {
    pub fn new() -> TopicPartitionFetchRequest {
        TopicPartitionFetchRequest {
            partitions: HashMap::default(),
        }
    }

    pub fn add(&mut self, partition: i32, offset: i64, max_bytes: i32) {
        self.partitions
            .insert(partition, PartitionFetchRequest::new(offset, max_bytes));
    }

    pub fn get(&self, partition: i32) -> Option<&PartitionFetchRequest> {
        self.partitions.get(&partition)
    }
}

impl PartitionFetchRequest {
    pub fn new(offset: i64, max_bytes: i32) -> PartitionFetchRequest {
        PartitionFetchRequest {
            current_leader_epoch: -1,
            offset,
            log_start_offset: -1,
            max_bytes,
        }
    }
}

impl ToByte for FetchRequest<'_, '_> {
    fn encode<W: Write>(&self, buffer: &mut W) -> Result<()> {
        self.header.encode(buffer)?;
        self.replica.encode(buffer)?;
        self.max_wait_time.encode(buffer)?;
        self.min_bytes.encode(buffer)?;
        self.max_bytes.encode(buffer)?;
        self.isolation_level.encode(buffer)?;
        self.session_id.encode(buffer)?;
        self.session_epoch.encode(buffer)?;
        // encode the hashmap as a vector
        let len = i32::try_from(self.topic_partitions.len()).map_err(|_| Error::CodecError)?;
        len.encode(buffer)?;
        for (name, tp) in &self.topic_partitions {
            tp.encode(name, buffer)?;
        }
        // forgotten_topics_data
        (0i32).encode(buffer)?;
        self.rack_id.encode(buffer)?;
        Ok(())
    }
}

impl super::KafkaRequest for FetchRequest<'_, '_> {
    fn correlation_id(&self) -> i32 {
        self.header.correlation_id
    }
}

impl TopicPartitionFetchRequest {
    fn encode<W: Write>(&self, topic: &str, buffer: &mut W) -> Result<()> {
        topic.encode(buffer)?;
        // encode the hashmap as a vector
        let len = i32::try_from(self.partitions.len()).map_err(|_| Error::CodecError)?;
        len.encode(buffer)?;
        for (&pid, p) in &self.partitions {
            p.encode(pid, buffer)?;
        }
        Ok(())
    }
}

impl PartitionFetchRequest {
    fn encode<T: Write>(&self, partition: i32, buffer: &mut T) -> Result<()> {
        try_multi!(
            partition.encode(buffer),
            self.current_leader_epoch.encode(buffer),
            self.offset.encode(buffer),
            self.log_start_offset.encode(buffer),
            self.max_bytes.encode(buffer)
        )
    }
}

// ~ response related -------------------------------------------------

pub struct ResponseParser<'a, 'b, 'c> {
    pub validate_crc: bool,
    pub max_decompressed_bytes: usize,
    pub requests: Option<&'c FetchRequest<'a, 'b>>,
}

impl super::ResponseParser for ResponseParser<'_, '_, '_> {
    type T = Response;
    fn parse(&self, response: Vec<u8>) -> Result<Self::T> {
        Response::from_vec(
            response,
            self.requests,
            self.validate_crc,
            self.max_decompressed_bytes,
        )
    }
}

// ~ helper macro to aid parsing arrays of values (as defined by the
// Kafka protocol.)
macro_rules! array_of {
    ($zreader:ident, $parse_elem:expr) => {{
        let n_elems = $zreader.read_array_len()?;
        let cap = n_elems.min($zreader.rest().len()).min(1024);
        let mut array = Vec::with_capacity(cap);
        for _ in 0..n_elems {
            array.push($parse_elem?);
        }
        array
    }};
}

/// The result of a "fetch messages" request from a particular Kafka
/// broker. Such a response can contain messages for multiple topic
/// partitions.
#[derive(Debug)]
pub struct Response {
    correlation_id: i32,

    // ~ Static is used here to get around the fact that we don't want
    // Response have to a lifetime parameter as well.  The field is
    // exposed only through an accessor which binds the exposed
    // lifetime to the lifetime of the Response instance.
    //
    // Declared BEFORE `raw_data` so references are dropped before the backing
    // buffer is freed.
    topics: Vec<Topic<'static>>,

    // used to "own" the data all other references of this struct
    // point to.
    #[allow(dead_code)]
    raw_data: Vec<u8>,
}

impl Response {
    /// Parses a Response from binary data as defined by the
    /// Kafka Protocol.
    fn from_vec(
        response: Vec<u8>,
        reqs: Option<&FetchRequest<'_, '_>>,
        validate_crc: bool,
        max_decompressed_bytes: usize,
    ) -> Result<Response> {
        let slice: &'static [u8] = unsafe { mem::transmute::<&[u8], &'static [u8]>(&response[..]) };
        let mut r = ZReader::new(slice);
        let correlation_id = r.read_i32()?;
        // throttle_time_ms
        let _ = r.read_i32()?;
        // error_code, session_id
        let error_code = r.read_i16()?;
        let _ = r.read_i32()?;
        if let Some(err) = Error::from_protocol(error_code) {
            return Err(err);
        }
        let topics = array_of!(
            r,
            Topic::read(&mut r, reqs, validate_crc, max_decompressed_bytes)
        );
        Ok(Response {
            correlation_id,
            topics,
            raw_data: response,
        })
    }

    /// Retrieves the id corresponding to the fetch messages request
    /// (provided for debugging purposes only).
    #[inline]
    #[must_use]
    pub fn correlation_id(&self) -> i32 {
        self.correlation_id
    }

    /// Provides an iterator over all the topics and the fetched data
    /// relative to these topics.
    #[inline]
    #[must_use]
    pub fn topics(&self) -> &[Topic<'_>] {
        &self.topics
    }
}

/// The result of a "fetch messages" request from a particular Kafka
/// broker for a single topic only.  Beside the name of the topic,
/// this structure provides an iterator over the topic partitions from
/// which messages were requested.
#[derive(Debug)]
pub struct Topic<'a> {
    topic: &'a str,
    partitions: Vec<Partition<'a>>,
}

impl<'a> Topic<'a> {
    fn read(
        r: &mut ZReader<'a>,
        reqs: Option<&FetchRequest<'_, '_>>,
        validate_crc: bool,
        max_decompressed_bytes: usize,
    ) -> Result<Topic<'a>> {
        let name = r.read_str()?;
        let preqs = reqs.and_then(|reqs| reqs.get(name));
        let partitions = array_of!(
            r,
            Partition::read(r, preqs, validate_crc, max_decompressed_bytes)
        );
        Ok(Topic {
            topic: name,
            partitions,
        })
    }

    /// Retrieves the identifier/name of the represented topic.
    #[inline]
    #[must_use]
    pub fn topic(&self) -> &'a str {
        self.topic
    }

    /// Provides an iterator over all the partitions of this topic for
    /// which messages were requested.
    #[inline]
    #[must_use]
    pub fn partitions(&self) -> &[Partition<'a>] {
        &self.partitions
    }
}

/// The result of a "fetch messages" request from a particular Kafka
/// broker for a single topic partition only.  Beside the partition
/// identifier, this structure provides an iterator over the actually
/// requested message data.
///
/// Note: There might have been a (recoverable) error for a particular
/// partition (but not for another).
#[derive(Debug)]
pub struct Partition<'a> {
    /// The identifier of the represented partition.
    partition: i32,

    /// The partition data.
    data: result::Result<Data<'a>, Arc<Error>>,
}

impl<'a> Partition<'a> {
    fn read(
        r: &mut ZReader<'a>,
        preqs: Option<&TopicPartitionFetchRequest>,
        validate_crc: bool,
        max_decompressed_bytes: usize,
    ) -> Result<Partition<'a>> {
        let partition = r.read_i32()?;
        let proffs = preqs
            .and_then(|preqs| preqs.get(partition))
            .map_or(0, |preq| preq.offset);

        let err = Error::from_protocol(r.read_i16()?);
        // we need to consume the rest of the partition header/bytes even if
        // there was an error so ZReader stays aligned for subsequent partitions.
        let highwatermark = r.read_i64()?;
        // last_stable_offset, log_start_offset
        let _ = r.read_i64()?;
        let _ = r.read_i64()?;
        // aborted_transactions
        let aborted_len = r.read_array_len()?;
        for _ in 0..aborted_len {
            // producer_id, first_offset
            let _ = r.read_i64()?;
            let _ = r.read_i64()?;
        }
        // preferred_read_replica
        let _ = r.read_i32()?;
        let record_set = r.read_bytes()?;

        if let Some(err) = err {
            return Ok(Partition {
                partition,
                data: Err(Arc::new(err)),
            });
        }

        // Enforce `max_decompressed_bytes` cumulatively across all batches
        // within this partition (not across unrelated partitions in the same
        // fetch response).
        let mut remaining_decompressed_bytes = max_decompressed_bytes;
        let msgset = MessageSet::from_record_set_slice(
            record_set,
            proffs,
            validate_crc,
            max_decompressed_bytes,
            &mut remaining_decompressed_bytes,
        )?;

        Ok(Partition {
            partition,
            data: Ok(Data {
                highwatermark_offset: highwatermark,
                message_set: msgset,
            }),
        })
    }

    /// Retrieves the identifier of the represented partition.
    #[inline]
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Retrieves the data payload for this partition.
    pub fn data(&'a self) -> result::Result<&'a Data<'a>, Arc<Error>> {
        match self.data.as_ref() {
            Ok(data) => Ok(data),
            Err(err) => Err(err.clone()),
        }
    }
}

/// The successfully fetched data payload for a particular partition.
#[derive(Debug)]
pub struct Data<'a> {
    highwatermark_offset: i64,
    message_set: MessageSet<'a>,
}

impl<'a> Data<'a> {
    /// Retrieves the so-called "high water mark offset" indicating
    /// the "latest" offset for this partition at the remote broker.
    /// This can be used by clients to find out how much behind the
    /// latest available message they are.
    #[inline]
    #[must_use]
    pub fn highwatermark_offset(&self) -> i64 {
        self.highwatermark_offset
    }

    /// Retrieves the fetched message data for this partition.
    #[inline]
    #[must_use]
    pub fn messages(&self) -> &[Message<'a>] {
        &self.message_set.messages
    }

    /// Retrieves the next offset from which a subsequent fetch should start.
    ///
    /// This advances past every complete decoded batch, including control
    /// batches and compacted batches that contain no application messages.
    #[inline]
    #[must_use]
    pub fn next_offset(&self) -> i64 {
        self.message_set.next_offset
    }
}

#[derive(Debug)]
struct MessageSet<'a> {
    // Declared BEFORE `raw_data` so borrowed message slices are dropped before
    // any owned backing buffer is freed.
    messages: Vec<Message<'a>>,
    next_offset: i64,
    #[allow(dead_code)]
    raw_data: Cow<'a, [u8]>, // ~ this field is used to potentially "own" the underlying vector
}

/// A fetched message from a remote Kafka broker for a particular
/// topic partition.
#[derive(Debug)]
pub struct Message<'a> {
    /// The offset at which this message resides in the remote kafka
    /// broker topic partition.
    pub offset: i64,

    /// The "key" data of this message.  Empty if there is no such
    /// data for this message.
    pub key: &'a [u8],

    /// The value data of this message.  Empty if there is no such
    /// data for this message.
    pub value: &'a [u8],
}

impl<'a> MessageSet<'a> {
    fn from_record_set_slice(
        raw_data: &'a [u8],
        req_offset: i64,
        validate_crc: bool,
        max_decompressed_bytes: usize,
        remaining_decompressed_bytes: &mut usize,
    ) -> Result<MessageSet<'a>> {
        let (raw_data_cow, records) = if record_set_has_compressed_batches(raw_data)? {
            let data = decompress_record_set_with_budget(
                raw_data,
                validate_crc,
                max_decompressed_bytes,
                remaining_decompressed_bytes,
            )?;
            let slice: &'a [u8] = unsafe { mem::transmute::<&[u8], &'a [u8]>(&data[..]) };
            (Cow::Owned(data), slice)
        } else {
            (Cow::Borrowed(raw_data), raw_data)
        };

        let decoded =
            decode_uncompressed_record_set_with_next_offset(records, req_offset, validate_crc)?;
        let next_offset = decoded.next_offset;
        let mut msgs = Vec::with_capacity(decoded.messages.len());
        for rm in decoded.messages {
            msgs.push(Message {
                offset: rm.offset,
                key: rm.key,
                value: rm.value,
            });
        }
        Ok(MessageSet {
            messages: msgs,
            next_offset,
            raw_data: raw_data_cow,
        })
    }
}

// tests --------------------------------------------------------------

#[cfg(test)]
mod tests {
    #[cfg(feature = "gzip")]
    use super::Message;
    #[cfg(any(feature = "gzip", feature = "snappy"))]
    use super::MessageSet;
    use super::{FetchRequest, Response};
    use crate::client::DEFAULT_MAX_DECOMPRESSED_BYTES;
    use crate::codecs::ToByte;
    #[cfg(any(feature = "gzip", feature = "snappy"))]
    use crate::compression::Compression;
    use crate::error::{Error, KafkaCode};
    #[cfg(any(feature = "gzip", feature = "snappy"))]
    use crate::protocol::records::encode_record_batch;

    #[cfg(feature = "gzip")]
    fn into_messages(r: &Response) -> Vec<&Message<'_>> {
        let mut all_msgs = Vec::new();
        for t in r.topics() {
            for p in t.partitions() {
                let data = p.data().unwrap();
                all_msgs.extend(data.messages());
            }
        }
        all_msgs
    }

    #[test]
    fn test_fetch_request_v11_header_encoding() {
        let req = FetchRequest::new_v11(1, "client-a", 100, 1, 1024 * 1024, "");
        let mut buf = Vec::new();
        req.encode(&mut buf).unwrap();
        // api_key=1, api_version=11
        assert_eq!(&buf[0..4], &[0, 1, 0, 11]);
    }

    #[test]
    fn test_parse_fetch_response_v11_with_empty_topics() {
        let req = FetchRequest::new_v11(1, "client-a", 100, 1, 1024 * 1024, "");
        let mut response = Vec::new();
        (1i32).encode(&mut response).unwrap(); // correlation_id
        (0i32).encode(&mut response).unwrap(); // throttle_time_ms
        (0i16).encode(&mut response).unwrap(); // error_code
        (0i32).encode(&mut response).unwrap(); // session_id
        (0i32).encode(&mut response).unwrap(); // responses len

        let parsed =
            Response::from_vec(response, Some(&req), true, DEFAULT_MAX_DECOMPRESSED_BYTES).unwrap();
        assert_eq!(parsed.correlation_id(), 1);
        assert!(parsed.topics().is_empty());
    }

    #[cfg(feature = "gzip")]
    #[test]
    fn test_from_record_set_slice_gzip_respects_max_decompressed_bytes() {
        let batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::GZIP).unwrap();

        let mut remaining = DEFAULT_MAX_DECOMPRESSED_BYTES;
        let msg_set = MessageSet::from_record_set_slice(
            &batch,
            0,
            true,
            DEFAULT_MAX_DECOMPRESSED_BYTES,
            &mut remaining,
        )
        .unwrap();
        assert_eq!(msg_set.messages.len(), 1);
        assert_eq!(msg_set.messages[0].value, b"hello");

        let mut remaining = 1;
        assert!(matches!(
            MessageSet::from_record_set_slice(&batch, 0, true, 1, &mut remaining),
            Err(Error::DecompressionLimitExceeded { limit: 1 })
        ));
    }

    #[cfg(feature = "snappy")]
    #[test]
    fn test_from_record_set_slice_snappy_respects_max_decompressed_bytes() {
        let batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::SNAPPY).unwrap();

        let mut remaining = DEFAULT_MAX_DECOMPRESSED_BYTES;
        let msg_set = MessageSet::from_record_set_slice(
            &batch,
            0,
            true,
            DEFAULT_MAX_DECOMPRESSED_BYTES,
            &mut remaining,
        )
        .unwrap();
        assert_eq!(msg_set.messages.len(), 1);
        assert_eq!(msg_set.messages[0].value, b"hello");

        let mut remaining = 1;
        assert!(matches!(
            MessageSet::from_record_set_slice(&batch, 0, true, 1, &mut remaining),
            Err(Error::DecompressionLimitExceeded { limit: 1 })
        ));
    }

    #[test]
    fn test_fetch_response_v11_surfaces_top_level_error_code() {
        let req = FetchRequest::new_v11(1, "client-a", 100, 1, 1024, "");
        let mut response = Vec::new();
        (1i32).encode(&mut response).unwrap(); // correlation_id
        (0i32).encode(&mut response).unwrap(); // throttle_time_ms
        KafkaCode::ClusterAuthorizationFailed
            .code()
            .encode(&mut response)
            .unwrap();
        (0i32).encode(&mut response).unwrap(); // session_id
        (0i32).encode(&mut response).unwrap(); // topics len

        let err = Response::from_vec(response, Some(&req), true, DEFAULT_MAX_DECOMPRESSED_BYTES)
            .unwrap_err();
        assert!(matches!(
            err,
            Error::Kafka(KafkaCode::ClusterAuthorizationFailed)
        ));
    }

    #[test]
    fn test_errored_partition_skips_parsing_corrupt_record_set_bytes() {
        let mut req = FetchRequest::new_v11(1, "client-a", 100, 1, 1024, "");
        req.add("t1", 0, 0, 1024);

        let mut response = Vec::new();
        (1i32).encode(&mut response).unwrap(); // correlation_id
        (0i32).encode(&mut response).unwrap(); // throttle_time_ms
        (0i16).encode(&mut response).unwrap(); // top-level error_code
        (0i32).encode(&mut response).unwrap(); // session_id
        (1i32).encode(&mut response).unwrap(); // topics len
        "t1".encode(&mut response).unwrap();
        (1i32).encode(&mut response).unwrap(); // partitions len
        (0i32).encode(&mut response).unwrap(); // partition 0
        KafkaCode::NotLeaderForPartition
            .code()
            .encode(&mut response)
            .unwrap();
        (0i64).encode(&mut response).unwrap(); // highwatermark
        (0i64).encode(&mut response).unwrap(); // last_stable_offset
        (0i64).encode(&mut response).unwrap(); // log_start_offset
        (0i32).encode(&mut response).unwrap(); // aborted_transactions
        (-1i32).encode(&mut response).unwrap(); // preferred_read_replica
        // Corrupt record batch bytes (negative batch_length) must not mask the partition error.
        let corrupt = [0u8, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff];
        corrupt.as_slice().encode(&mut response).unwrap();

        let parsed =
            Response::from_vec(response, Some(&req), true, DEFAULT_MAX_DECOMPRESSED_BYTES).unwrap();
        let part_err = parsed.topics()[0].partitions()[0].data().unwrap_err();
        assert!(matches!(
            part_err.as_ref(),
            Error::Kafka(KafkaCode::NotLeaderForPartition)
        ));
    }

    #[test]
    fn test_huge_truncated_topics_array_fails_without_oom() {
        let req = FetchRequest::new_v11(1, "client-a", 100, 1, 1024, "");
        let mut response = Vec::new();
        (1i32).encode(&mut response).unwrap(); // correlation_id
        (0i32).encode(&mut response).unwrap(); // throttle_time_ms
        (0i16).encode(&mut response).unwrap(); // top-level error_code
        (0i32).encode(&mut response).unwrap(); // session_id
        i32::MAX.encode(&mut response).unwrap(); // bogus topics len

        let err = Response::from_vec(response, Some(&req), true, DEFAULT_MAX_DECOMPRESSED_BYTES)
            .unwrap_err();
        assert!(matches!(err, Error::UnexpectedEOF));
    }

    #[cfg(feature = "gzip")]
    #[test]
    fn test_fetch_response_applies_decompression_limit_per_partition() {
        let mut req = FetchRequest::new_v11(1, "client-a", 100, 1, 1024, "");
        req.add("t1", 0, 0, 1024);
        req.add("t1", 1, 0, 1024);

        let payload = vec![b'a'; 100];
        let batch =
            encode_record_batch(&[(None, Some(payload.as_slice()))], Compression::GZIP).unwrap();

        let mut response = Vec::new();
        (1i32).encode(&mut response).unwrap(); // correlation_id
        (0i32).encode(&mut response).unwrap(); // throttle_time_ms
        (0i16).encode(&mut response).unwrap(); // top-level error_code
        (0i32).encode(&mut response).unwrap(); // session_id
        (1i32).encode(&mut response).unwrap(); // topics len
        "t1".encode(&mut response).unwrap();
        (2i32).encode(&mut response).unwrap(); // partitions len
        for partition in [0i32, 1i32] {
            partition.encode(&mut response).unwrap();
            (0i16).encode(&mut response).unwrap();
            (1i64).encode(&mut response).unwrap();
            (1i64).encode(&mut response).unwrap();
            (0i64).encode(&mut response).unwrap();
            (0i32).encode(&mut response).unwrap();
            (-1i32).encode(&mut response).unwrap();
            batch.as_slice().encode(&mut response).unwrap();
        }

        // Limit of 150 bytes is enough for each partition individually (~110 bytes
        // each) even though the sum across both partitions (~220 bytes) exceeds 150.
        let parsed = Response::from_vec(response, Some(&req), true, 150).unwrap();
        assert_eq!(into_messages(&parsed).len(), 2);
    }
}
