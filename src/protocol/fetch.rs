//! A representation of fetched messages from Kafka.

use std::collections::HashMap;
use std::fmt;
use std::hash::BuildHasherDefault;
use std::ptr::{self, NonNull};
use std::result;
use std::sync::Arc;

use fnv::FnvHasher;

use crate::codecs::Writer;
use crate::utils::{Header, TimestampType, TopicId};
use crate::{Error, Result};

use super::records::{
    decode_uncompressed_record_set_with_next_offset, decompress_record_set,
    record_set_has_compressed_batches,
};
use super::zreader::Reader;
use super::{API_KEY_FETCH, Request};

pub type PartitionHasher = BuildHasherDefault<FnvHasher>;

#[derive(Debug)]
pub struct FetchRequest<'a, 'b> {
    pub replica: i32,
    pub max_wait_time: i32,
    pub min_bytes: i32,
    pub max_bytes: i32,
    pub isolation_level: i8,
    pub session_id: i32,
    pub session_epoch: i32,
    pub rack_id: &'a str,
    // Decode-time settings (not sent on the wire).
    pub validate_crc: bool,
    pub max_decompressed_bytes: usize,
    // topic -> partitions
    pub topic_partitions: HashMap<&'b str, TopicPartitionFetchRequest>,
    // reverse index for O(1) TopicId -> topic name lookup when decoding v13+
    topic_id_index: HashMap<TopicId, &'b str>,
}

#[derive(Debug)]
pub struct TopicPartitionFetchRequest {
    pub topic_id: Option<TopicId>,
    // partition-id -> partition-data
    pub partitions: HashMap<i32, PartitionFetchRequest, PartitionHasher>,
}

#[derive(Debug)]
pub struct PartitionFetchRequest {
    pub current_leader_epoch: i32,
    pub offset: i64,
    pub last_fetched_epoch: i32,
    pub log_start_offset: i64,
    pub max_bytes: i32,
}

impl<'a, 'b> FetchRequest<'a, 'b> {
    pub fn new(
        max_wait_time: i32,
        min_bytes: i32,
        max_bytes: i32,
        rack_id: &'a str,
        validate_crc: bool,
        max_decompressed_bytes: usize,
    ) -> FetchRequest<'a, 'b> {
        FetchRequest {
            replica: -1,
            max_wait_time,
            min_bytes,
            max_bytes,
            isolation_level: 0,
            session_id: 0,
            session_epoch: -1,
            rack_id,
            validate_crc,
            max_decompressed_bytes,
            topic_partitions: HashMap::new(),
            topic_id_index: HashMap::new(),
        }
    }

    pub fn add(
        &mut self,
        topic: &'b str,
        topic_id: Option<TopicId>,
        partition: i32,
        offset: i64,
        max_bytes: i32,
    ) {
        if let Some(tid) = topic_id.filter(|id| !id.is_zero()) {
            self.topic_id_index.insert(tid, topic);
        }
        self.topic_partitions
            .entry(topic)
            .or_insert_with(|| TopicPartitionFetchRequest::new(topic_id))
            .add(partition, offset, max_bytes);
    }

    pub fn get(&self, topic: &str) -> Option<&TopicPartitionFetchRequest> {
        self.topic_partitions.get(topic)
    }

    fn get_by_id(&self, topic_id: TopicId) -> Option<(&str, &TopicPartitionFetchRequest)> {
        let &name = self.topic_id_index.get(&topic_id)?;
        let tp = self.topic_partitions.get(name)?;
        Some((name, tp))
    }
}

impl TopicPartitionFetchRequest {
    pub fn new(topic_id: Option<TopicId>) -> TopicPartitionFetchRequest {
        TopicPartitionFetchRequest {
            topic_id,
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
            last_fetched_epoch: -1,
            log_start_offset: -1,
            max_bytes,
        }
    }
}

impl Request for FetchRequest<'_, '_> {
    const API_KEY: i16 = API_KEY_FETCH;
    const MIN_VERSION: i16 = 12;
    const MAX_VERSION: i16 = 18;
    const FIRST_FLEXIBLE: i16 = 12;

    type Response = Response;

    fn max_version(&self) -> i16 {
        if self
            .topic_partitions
            .values()
            .all(|tp| tp.topic_id.is_some_and(|id| !id.is_zero()))
        {
            Self::MAX_VERSION
        } else {
            12
        }
    }

    fn encode_body(&self, version: i16, w: &mut Writer<'_>) -> Result<()> {
        if version < 15 {
            w.i32(self.replica);
        }
        w.i32(self.max_wait_time);
        w.i32(self.min_bytes);
        w.i32(self.max_bytes);
        w.i8(self.isolation_level);
        w.i32(self.session_id);
        w.i32(self.session_epoch);
        w.array_len(self.topic_partitions.len())?;
        for (name, tp) in &self.topic_partitions {
            if version >= 13 {
                let topic_id = tp
                    .topic_id
                    .filter(|id| !id.is_zero())
                    .ok_or(Error::CodecError)?;
                w.uuid(topic_id);
            } else {
                w.string(name)?;
            }
            w.array_len(tp.partitions.len())?;
            for (&pid, p) in &tp.partitions {
                w.i32(pid);
                w.i32(p.current_leader_epoch);
                w.i64(p.offset);
                w.i32(p.last_fetched_epoch);
                w.i64(p.log_start_offset);
                w.i32(p.max_bytes);
                w.tags();
            }
            w.tags();
        }
        // forgotten_topics_data
        w.array_len(0)?;
        w.string(self.rack_id)?;
        w.tags();
        Ok(())
    }

    fn decode(&self, version: i16, frame: Vec<u8>) -> Result<Self::Response> {
        Response::from_vec(
            version,
            frame,
            self,
            self.validate_crc,
            self.max_decompressed_bytes,
        )
    }
}

// ~ response related -------------------------------------------------

/// Heap-allocated byte buffer backed by a raw pointer rather than `Vec<u8>` or
/// `Box<[u8]>`, so moving the owning struct never asserts `Unique`/`noalias`
/// access over the buffer and does not invalidate borrowed slices stored in
/// earlier fields of the same struct.
struct RawOwnedBytes {
    ptr: NonNull<u8>,
    len: usize,
}

// SAFETY: `RawOwnedBytes` uniquely owns its immutable heap allocation until
// `Drop` and never mutates the underlying bytes after construction.
unsafe impl Send for RawOwnedBytes {}
unsafe impl Sync for RawOwnedBytes {}

impl RawOwnedBytes {
    fn from_vec(vec: Vec<u8>) -> Self {
        let boxed: Box<[u8]> = vec.into_boxed_slice();
        let len = boxed.len();
        let raw_slice: *mut [u8] = Box::into_raw(boxed);
        let ptr = NonNull::new(raw_slice.cast::<u8>()).expect("Box::into_raw is non-null");
        Self { ptr, len }
    }

    /// Returns a shared slice over the owned bytes with an unconstrained
    /// lifetime.
    ///
    /// # Safety
    /// Any references derived from the returned slice must not outlive `self`
    /// (for example, by storing them in fields declared before `self` so Rust
    /// drops all borrows before `self` is dropped).
    unsafe fn as_slice_unchecked<'a>(&self) -> &'a [u8] {
        // SAFETY: `self.ptr` points to `self.len` initialized immutable bytes
        // valid until `self` is dropped.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }
}

impl fmt::Debug for RawOwnedBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RawOwnedBytes")
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

impl Drop for RawOwnedBytes {
    fn drop(&mut self) {
        let raw_slice = ptr::slice_from_raw_parts_mut(self.ptr.as_ptr(), self.len);
        // SAFETY: `raw_slice` was produced by `Box::into_raw` in `from_vec`,
        // and all borrowing fields declared ahead of this field have been
        // dropped before `Drop::drop` runs.
        unsafe {
            drop(Box::from_raw(raw_slice));
        }
    }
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
    // Declared BEFORE `_raw_data` so references are dropped before the backing
    // buffer is freed.
    topics: Vec<Topic<'static>>,

    // Owns the heap buffer backing all borrowed slices in `topics`.
    _raw_data: RawOwnedBytes,
}

impl Response {
    /// Parses a Response from binary data as defined by the
    /// Kafka Protocol.
    fn from_vec(
        version: i16,
        response: Vec<u8>,
        reqs: &FetchRequest<'_, '_>,
        validate_crc: bool,
        max_decompressed_bytes: usize,
    ) -> Result<Response> {
        let raw_data = RawOwnedBytes::from_vec(response);
        // SAFETY: `topics` is stored before `_raw_data` in `Response` and only
        // exposed with lifetime tied to `&self`, so all borrowed slices drop
        // before `_raw_data` is freed (and `RawOwnedBytes` can be moved without
        // invalidating shared slices).
        let slice: &'static [u8] = unsafe { raw_data.as_slice_unchecked() };
        let mut r = Reader::new(slice, true);
        let correlation_id = r.response_header(true)?;
        // throttle_time_ms
        let _ = r.i32()?;
        // error_code, session_id
        let error_code = r.i16()?;
        let _ = r.i32()?;
        if let Some(err) = Error::from_protocol(error_code) {
            return Err(err);
        }
        let topics =
            r.array(|r| Topic::read(version, r, reqs, validate_crc, max_decompressed_bytes))?;
        r.skip_tags()?;
        Ok(Response {
            correlation_id,
            topics,
            _raw_data: raw_data,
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
    name: String,
    /// The id sent by the broker, `None` before v13.
    pub(crate) id: Option<TopicId>,
    partitions: Vec<Partition<'a>>,
}

impl<'a> Topic<'a> {
    fn read(
        version: i16,
        r: &mut Reader<'a>,
        reqs: &FetchRequest<'_, '_>,
        validate_crc: bool,
        max_decompressed_bytes: usize,
    ) -> Result<Topic<'a>> {
        let (name, id, preqs) = if version >= 13 {
            let topic_id = r.uuid()?;
            let (resolved_name, preqs) = reqs.get_by_id(topic_id).ok_or(Error::CodecError)?;
            (resolved_name.to_owned(), Some(topic_id), Some(preqs))
        } else {
            let name = r.string()?.to_owned();
            let preqs = reqs.get(&name);
            (name, None, preqs)
        };
        let partitions =
            r.array(|r| Partition::read(r, preqs, validate_crc, max_decompressed_bytes))?;
        r.skip_tags()?;
        Ok(Topic {
            name,
            id,
            partitions,
        })
    }

    /// Retrieves the identifier/name of the represented topic.
    #[inline]
    #[must_use]
    pub fn topic(&self) -> &str {
        &self.name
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
        r: &mut Reader<'a>,
        preqs: Option<&TopicPartitionFetchRequest>,
        validate_crc: bool,
        max_decompressed_bytes: usize,
    ) -> Result<Partition<'a>> {
        let partition = r.i32()?;
        let proffs = preqs
            .and_then(|preqs| preqs.get(partition))
            .map_or(0, |preq| preq.offset);

        let err = Error::from_protocol(r.i16()?);
        // we need to consume the rest of the partition header/bytes even if
        // there was an error so Reader stays aligned for subsequent partitions.
        let highwatermark = r.i64()?;
        // last_stable_offset, log_start_offset
        let _ = r.i64()?;
        let _ = r.i64()?;
        // aborted_transactions (nullable compact array of structs)
        if let Some(aborted_len) = r.nullable_array_len()? {
            for _ in 0..aborted_len {
                // producer_id, first_offset
                let _ = r.i64()?;
                let _ = r.i64()?;
                r.skip_tags()?;
            }
        }
        // preferred_read_replica
        let _ = r.i32()?;
        let record_set = r.nullable_bytes()?.unwrap_or(&[]);
        r.skip_tags()?;

        if let Some(err) = err {
            return Ok(Partition {
                partition,
                data: Err(Arc::new(err)),
            });
        }

        // Enforce `max_decompressed_bytes` cumulatively across all batches
        // within this partition (not across unrelated partitions in the same
        // fetch response).
        let msgset = MessageSet::from_record_set_slice(
            record_set,
            proffs,
            validate_crc,
            max_decompressed_bytes,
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
    // Declared BEFORE `_raw_data` so borrowed message slices are dropped before
    // any owned decompressed backing buffer is freed.
    messages: Vec<Message<'a>>,
    next_offset: i64,
    _raw_data: Option<RawOwnedBytes>,
}

/// A fetched message from a remote Kafka broker for a particular
/// topic partition.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Message<'a> {
    /// The offset at which this message resides in the remote kafka
    /// broker topic partition.
    pub offset: i64,

    /// The "key" data of this message, or `None` if the record has a Kafka
    /// `null` key (distinct from `Some(&[])`, an empty zero-length key).
    pub key: Option<&'a [u8]>,

    /// The value data of this message, or `None` if the record has a Kafka
    /// `null` value (for example, a log-compaction tombstone, distinct from
    /// `Some(&[])`).
    pub value: Option<&'a [u8]>,

    /// The record timestamp in milliseconds since the Unix epoch.
    pub timestamp: i64,

    /// Indicates whether [`timestamp`](Self::timestamp) is a producer
    /// `CreateTime` or broker-assigned `LogAppendTime`.
    pub timestamp_type: TimestampType,

    /// The record headers in wire order (duplicate keys are preserved).
    pub headers: Vec<Header<'a>>,
}

impl<'a> MessageSet<'a> {
    fn from_record_set_slice(
        raw_data: &'a [u8],
        req_offset: i64,
        validate_crc: bool,
        max_decompressed_bytes: usize,
    ) -> Result<MessageSet<'a>> {
        let (owned_buf, records) = if record_set_has_compressed_batches(raw_data)? {
            let data = decompress_record_set(raw_data, validate_crc, max_decompressed_bytes)?;
            let owned = RawOwnedBytes::from_vec(data);
            // SAFETY: `messages` is stored before `_raw_data` in `MessageSet`,
            // so all borrowed slices drop before `_raw_data` is freed (and
            // moving `RawOwnedBytes` does not invalidate shared slices).
            let slice: &'a [u8] = unsafe { owned.as_slice_unchecked() };
            (Some(owned), slice)
        } else {
            (None, raw_data)
        };

        let decoded = decode_uncompressed_record_set_with_next_offset(
            records,
            req_offset,
            validate_crc,
            max_decompressed_bytes,
        )?;
        Ok(MessageSet {
            messages: decoded.messages,
            next_offset: decoded.next_offset,
            _raw_data: owned_buf,
        })
    }
}

// tests --------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::FetchRequest;
    #[cfg(feature = "gzip")]
    use super::Message;
    #[cfg(any(
        feature = "gzip",
        feature = "snappy",
        feature = "lz4",
        feature = "zstd"
    ))]
    use super::MessageSet;
    #[cfg(feature = "gzip")]
    use super::Response;
    use crate::client::DEFAULT_MAX_DECOMPRESSED_BYTES;
    use crate::codecs::Writer;
    #[cfg(any(
        feature = "gzip",
        feature = "snappy",
        feature = "lz4",
        feature = "zstd"
    ))]
    use crate::compression::Compression;
    use crate::error::{Error, KafkaCode};
    #[cfg(any(
        feature = "gzip",
        feature = "snappy",
        feature = "lz4",
        feature = "zstd"
    ))]
    use crate::protocol::records::encode_kv_record_batch as encode_record_batch;
    use crate::protocol::{Request, encode_request};
    use crate::utils::TopicId;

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
    fn test_fetch_request_v12_flexible_encoding() {
        let mut req = FetchRequest::new(
            100,
            1,
            1024 * 1024,
            "rack-a",
            true,
            DEFAULT_MAX_DECOMPRESSED_BYTES,
        );
        req.add("topic-a", None, 2, 42, 65536);
        assert_eq!(req.max_version(), 12);
        let frame = encode_request(&req, 12, 1, "client-a").unwrap();

        let mut expected = Vec::new();
        {
            let mut w = Writer::new(&mut expected, true);
            w.request_header(1, 12, 1, "client-a").unwrap();
            w.i32(-1); // replica
            w.i32(100); // max_wait_ms
            w.i32(1); // min_bytes
            w.i32(1024 * 1024); // max_bytes
            w.i8(0); // isolation_level
            w.i32(0); // session_id
            w.i32(-1); // session_epoch
            w.array_len(1).unwrap(); // topics
            w.string("topic-a").unwrap();
            w.array_len(1).unwrap(); // partitions
            w.i32(2); // partition
            w.i32(-1); // current_leader_epoch
            w.i64(42); // fetch_offset
            w.i32(-1); // last_fetched_epoch (added in v12)
            w.i64(-1); // log_start_offset
            w.i32(65536); // partition_max_bytes
            w.tags(); // partition tags
            w.tags(); // topic tags
            w.array_len(0).unwrap(); // forgotten_topics_data
            w.string("rack-a").unwrap();
            w.tags(); // top-level tags
        }
        assert_eq!(&frame[4..], expected.as_slice());
    }

    #[test]
    fn test_fetch_request_v13_and_v18_topic_id_and_replica_id_omission() {
        let tid = TopicId::from_bytes([0xab; 16]);
        let mut req = FetchRequest::new(
            100,
            1,
            1024 * 1024,
            "rack-a",
            true,
            DEFAULT_MAX_DECOMPRESSED_BYTES,
        );
        req.add("topic-a", Some(tid), 2, 42, 65536);
        assert_eq!(req.max_version(), 18);

        // v14 keeps ReplicaId and uses TopicId
        let frame_v14 = encode_request(&req, 14, 1, "c").unwrap();
        let mut expected_v14 = Vec::new();
        {
            let mut w = Writer::new(&mut expected_v14, true);
            w.request_header(1, 14, 1, "c").unwrap();
            w.i32(-1); // replica present in v13-14
            w.i32(100);
            w.i32(1);
            w.i32(1024 * 1024);
            w.i8(0);
            w.i32(0);
            w.i32(-1);
            w.array_len(1).unwrap();
            w.uuid(tid);
            w.array_len(1).unwrap();
            w.i32(2);
            w.i32(-1);
            w.i64(42);
            w.i32(-1);
            w.i64(-1);
            w.i32(65536);
            w.tags();
            w.tags();
            w.array_len(0).unwrap();
            w.string("rack-a").unwrap();
            w.tags();
        }
        assert_eq!(&frame_v14[4..], expected_v14.as_slice());

        // v18 omits top-level ReplicaId and uses TopicId
        let frame_v18 = encode_request(&req, 18, 1, "c").unwrap();
        let mut expected_v18 = Vec::new();
        {
            let mut w = Writer::new(&mut expected_v18, true);
            w.request_header(1, 18, 1, "c").unwrap();
            w.i32(100); // starts directly at max_wait_ms
            w.i32(1);
            w.i32(1024 * 1024);
            w.i8(0);
            w.i32(0);
            w.i32(-1);
            w.array_len(1).unwrap();
            w.uuid(tid);
            w.array_len(1).unwrap();
            w.i32(2);
            w.i32(-1);
            w.i64(42);
            w.i32(-1);
            w.i64(-1);
            w.i32(65536);
            w.tags();
            w.tags();
            w.array_len(0).unwrap();
            w.string("rack-a").unwrap();
            w.tags();
        }
        assert_eq!(&frame_v18[4..], expected_v18.as_slice());

        // Decode v18 response with TopicId back to topic name
        let mut resp_buf = Vec::new();
        {
            let mut w = Writer::new(&mut resp_buf, true);
            w.i32(1);
            w.tags();
            w.i32(0); // throttle_time_ms
            w.i16(0); // error_code
            w.i32(0); // session_id
            w.array_len(1).unwrap(); // topics
            w.uuid(tid);
            w.array_len(1).unwrap(); // partitions
            w.i32(2);
            w.i16(0);
            w.i64(42);
            w.i64(42);
            w.i64(0);
            w.array_len(0).unwrap();
            w.i32(-1);
            w.nullable_bytes(Some(&[])).unwrap();
            w.tags();
            w.tags();
            w.tags();
        }
        let parsed = req.decode(18, resp_buf).unwrap();
        assert_eq!(parsed.topics().len(), 1);
        assert_eq!(parsed.topics()[0].topic(), "topic-a");
        assert_eq!(parsed.topics()[0].partitions()[0].partition(), 2);

        // Unknown TopicId in v18 response fails with CodecError
        let mut unknown_buf = Vec::new();
        {
            let mut w = Writer::new(&mut unknown_buf, true);
            w.i32(1);
            w.tags();
            w.i32(0);
            w.i16(0);
            w.i32(0);
            w.array_len(1).unwrap();
            w.uuid(TopicId::from_bytes([0xff; 16]));
            w.array_len(0).unwrap();
            w.tags();
            w.tags();
        }
        assert!(matches!(
            req.decode(18, unknown_buf),
            Err(Error::CodecError)
        ));
    }

    #[test]
    fn test_parse_fetch_response_v12_with_empty_topics() {
        let req = FetchRequest::new(
            100,
            1,
            1024 * 1024,
            "",
            true,
            DEFAULT_MAX_DECOMPRESSED_BYTES,
        );
        let mut response = Vec::new();
        {
            let mut w = Writer::new(&mut response, true);
            w.i32(1); // correlation_id
            w.tags(); // ResponseHeader v1
            w.i32(0); // throttle_time_ms
            w.i16(0); // error_code
            w.i32(0); // session_id
            w.array_len(0).unwrap(); // responses len
            w.tags(); // top-level tags
        }

        let parsed = req.decode(12, response).unwrap();
        assert_eq!(parsed.correlation_id(), 1);
        assert!(parsed.topics().is_empty());
    }

    #[cfg(feature = "gzip")]
    #[test]
    fn test_from_record_set_slice_gzip_respects_max_decompressed_bytes() {
        let batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::GZIP).unwrap();

        let msg_set =
            MessageSet::from_record_set_slice(&batch, 0, true, DEFAULT_MAX_DECOMPRESSED_BYTES)
                .unwrap();
        assert_eq!(msg_set.messages.len(), 1);
        assert_eq!(msg_set.messages[0].value, Some(b"hello".as_slice()));

        assert!(matches!(
            MessageSet::from_record_set_slice(&batch, 0, true, 1),
            Err(Error::DecompressionLimitExceeded { limit: 1 })
        ));
    }

    #[cfg(feature = "snappy")]
    #[test]
    fn test_from_record_set_slice_snappy_respects_max_decompressed_bytes() {
        let batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::SNAPPY).unwrap();

        let msg_set =
            MessageSet::from_record_set_slice(&batch, 0, true, DEFAULT_MAX_DECOMPRESSED_BYTES)
                .unwrap();
        assert_eq!(msg_set.messages.len(), 1);
        assert_eq!(msg_set.messages[0].value, Some(b"hello".as_slice()));

        assert!(matches!(
            MessageSet::from_record_set_slice(&batch, 0, true, 1),
            Err(Error::DecompressionLimitExceeded { limit: 1 })
        ));
    }

    #[cfg(feature = "lz4")]
    #[test]
    fn test_from_record_set_slice_lz4_respects_max_decompressed_bytes() {
        let batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::LZ4).unwrap();

        let msg_set =
            MessageSet::from_record_set_slice(&batch, 0, true, DEFAULT_MAX_DECOMPRESSED_BYTES)
                .unwrap();
        assert_eq!(msg_set.messages.len(), 1);
        assert_eq!(msg_set.messages[0].value, Some(b"hello".as_slice()));

        assert!(matches!(
            MessageSet::from_record_set_slice(&batch, 0, true, 1),
            Err(Error::DecompressionLimitExceeded { limit: 1 })
        ));
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_from_record_set_slice_zstd_respects_max_decompressed_bytes() {
        let batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::ZSTD).unwrap();

        let msg_set =
            MessageSet::from_record_set_slice(&batch, 0, true, DEFAULT_MAX_DECOMPRESSED_BYTES)
                .unwrap();
        assert_eq!(msg_set.messages.len(), 1);
        assert_eq!(msg_set.messages[0].value, Some(b"hello".as_slice()));

        assert!(matches!(
            MessageSet::from_record_set_slice(&batch, 0, true, 1),
            Err(Error::DecompressionLimitExceeded { limit: 1 })
        ));
    }

    #[test]
    fn test_fetch_response_v12_surfaces_top_level_error_code() {
        let req = FetchRequest::new(100, 1, 1024, "", true, DEFAULT_MAX_DECOMPRESSED_BYTES);
        let mut response = Vec::new();
        {
            let mut w = Writer::new(&mut response, true);
            w.i32(1); // correlation_id
            w.tags(); // ResponseHeader v1
            w.i32(0); // throttle_time_ms
            w.i16(KafkaCode::ClusterAuthorizationFailed.code());
            w.i32(0); // session_id
            w.array_len(0).unwrap(); // topics len
            w.tags();
        }

        let err = req.decode(12, response).unwrap_err();
        assert!(matches!(
            err,
            Error::Kafka(KafkaCode::ClusterAuthorizationFailed)
        ));
    }

    #[test]
    fn test_errored_partition_skips_parsing_corrupt_record_set_bytes() {
        let mut req = FetchRequest::new(100, 1, 1024, "", true, DEFAULT_MAX_DECOMPRESSED_BYTES);
        req.add("t1", None, 0, 0, 1024);

        let mut response = Vec::new();
        {
            let mut w = Writer::new(&mut response, true);
            w.i32(1); // correlation_id
            w.tags(); // ResponseHeader v1
            w.i32(0); // throttle_time_ms
            w.i16(0); // top-level error_code
            w.i32(0); // session_id
            w.array_len(1).unwrap(); // topics len
            w.string("t1").unwrap();
            w.array_len(1).unwrap(); // partitions len
            w.i32(0); // partition 0
            w.i16(KafkaCode::NotLeaderForPartition.code());
            w.i64(0); // highwatermark
            w.i64(0); // last_stable_offset
            w.i64(0); // log_start_offset
            // Include 1 aborted_transaction to verify per-element tags are skipped.
            w.array_len(1).unwrap();
            w.i64(99); // producer_id
            w.i64(10); // first_offset
            w.tags(); // aborted_transaction tags
            w.i32(-1); // preferred_read_replica
            // Corrupt record batch bytes (negative batch_length) must not mask the partition error.
            let corrupt = [0u8, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff];
            w.nullable_bytes(Some(&corrupt)).unwrap();
            // Include a partition tagged field (tag 1: CurrentLeader) to verify skip_tags.
            w.uvarint(1);
            w.uvarint(1);
            w.uvarint(9);
            w.i32(2);
            w.i32(3);
            w.tags();
            w.tags(); // topic tags
            w.tags(); // top-level tags
        }

        let parsed = req.decode(12, response).unwrap();
        let part_err = parsed.topics()[0].partitions()[0].data().unwrap_err();
        assert!(matches!(
            part_err.as_ref(),
            Error::Kafka(KafkaCode::NotLeaderForPartition)
        ));
    }

    #[test]
    fn test_huge_truncated_topics_array_fails_without_oom() {
        let req = FetchRequest::new(100, 1, 1024, "", true, DEFAULT_MAX_DECOMPRESSED_BYTES);
        let mut response = Vec::new();
        {
            let mut w = Writer::new(&mut response, true);
            w.i32(1); // correlation_id
            w.tags(); // ResponseHeader v1
            w.i32(0); // throttle_time_ms
            w.i16(0); // top-level error_code
            w.i32(0); // session_id
            w.uvarint(u32::MAX); // bogus compact topics len
        }

        let err = req.decode(12, response).unwrap_err();
        assert!(matches!(err, Error::UnexpectedEOF));
    }

    #[cfg(feature = "gzip")]
    #[test]
    fn test_fetch_response_applies_decompression_limit_per_partition() {
        let mut req = FetchRequest::new(100, 1, 1024, "", true, 150);
        req.add("t1", None, 0, 0, 1024);
        req.add("t1", None, 1, 0, 1024);

        let payload = vec![b'a'; 100];
        let batch =
            encode_record_batch(&[(None, Some(payload.as_slice()))], Compression::GZIP).unwrap();

        let mut response = Vec::new();
        {
            let mut w = Writer::new(&mut response, true);
            w.i32(1); // correlation_id
            w.tags(); // ResponseHeader v1
            w.i32(0); // throttle_time_ms
            w.i16(0); // top-level error_code
            w.i32(0); // session_id
            w.array_len(1).unwrap(); // topics len
            w.string("t1").unwrap();
            w.array_len(2).unwrap(); // partitions len
            for partition in [0i32, 1i32] {
                w.i32(partition);
                w.i16(0);
                w.i64(1);
                w.i64(1);
                w.i64(0);
                w.array_len(0).unwrap();
                w.i32(-1);
                w.nullable_bytes(Some(&batch)).unwrap();
                w.tags();
            }
            w.tags();
            w.tags();
        }

        // Limit of 150 bytes is enough for each partition individually (~110 bytes
        // each) even though the sum across both partitions (~220 bytes) exceeds 150.
        let parsed = req.decode(12, response).unwrap();
        assert_eq!(into_messages(&parsed).len(), 2);
    }

    #[test]
    fn fetch_response_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<super::Response>();
    }
}
