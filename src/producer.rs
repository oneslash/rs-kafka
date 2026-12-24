//! Kafka Producer - A higher-level API for sending messages to Kafka
//! topics.
//!
//! This module hosts a multi-topic capable producer for a Kafka
//! cluster providing a convenient API for sending messages
//! synchronously.
//!
//! In Kafka, each message is a key/value pair where one or the other
//! is optional.  A `Record` represents all the data necessary to
//! produce such a message to Kafka using the `Producer`.  It
//! specifies the target topic and the target partition the message is
//! supposed to be delivered to as well as the key and the value.
//!
//! # Example
//! ```no_run
//! use std::fmt::Write;
//! use std::time::Duration;
//! use kafkang::producer::{Producer, Record, RequiredAcks};
//!
//! let mut producer =
//!     Producer::from_hosts(vec!["localhost:9092".to_owned()])
//!         .with_ack_timeout(Duration::from_secs(1))
//!         .with_required_acks(RequiredAcks::One)
//!         .create()
//!         .unwrap();
//!
//! let mut buf = String::with_capacity(2);
//! for i in 0..10 {
//!   let _ = write!(&mut buf, "{}", i); // some computation of the message data to be sent
//!   producer.send(&Record::from_value("my-topic", buf.as_bytes())).unwrap();
//!   buf.clear();
//! }
//! ```
//!
//! In this example, when the `producer.send(..)` returns
//! successfully, we are guaranteed the message is delivered to Kafka
//! and persisted by at least one Kafka broker.  However, when sending
//! multiple messages just like in this example, it is more efficient
//! to send them in batches using `Producer::send_all`.
//!
//! Since some of the `Record`s attributes are optional, convenience
//! constructors (`Record::from_value`, `Record::from_key_value`) and builder
//! methods (`with_partition`, `with_timestamp`, `with_header`, `with_headers`)
//! are provided to construct and customize records before sending.
//!
//! Beside the target topic, key, and the value of a `Record`, client
//! code is allowed to specify the topic partition the message is
//! supposed to be delivered to.  If the partition of a `Record` is
//! not specified - more precisely speaking if it's negative -
//! `Producer` will rely on its underlying `Partitioner` to find a
//! suitable one.  A `Partitioner` implementation can be supplied by
//! client code at the `Producer`'s construction time and defaults to
//! `DefaultPartitioner`.  See that for more information for its
//! strategy to find a partition.

// XXX 1) rethink return values for the send_all() method
// XXX 2) Handle recoverable errors behind the scenes through retry attempts

use crate::client::{self, KafkaClient};
use crate::error::{Error, KafkaCode, Result};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::hash::{BuildHasher, BuildHasherDefault, Hasher};
use std::slice::from_ref;
use std::time::Duration;
use tracing::{debug, warn};
use twox_hash::XxHash32;

#[cfg(feature = "producer_timestamp")]
#[allow(deprecated)]
use crate::protocol::produce::ProducerTimestamp;

#[cfg(any(feature = "rustls", feature = "openssl"))]
use crate::client::SecurityConfig;

#[cfg(not(any(feature = "rustls", feature = "openssl")))]
type SecurityConfig = ();
use crate::protocol;

// public re-exports
pub use crate::client::{
    Compression, Header, ProduceConfirm, ProducePartitionConfirm, RequiredAcks,
};

/// The default value for `Builder::with_ack_timeout`.
pub const DEFAULT_ACK_TIMEOUT_MILLIS: u64 = 30 * 1000;

/// The default value for `Builder::with_required_acks`.
pub const DEFAULT_REQUIRED_ACKS: RequiredAcks = RequiredAcks::One;

// --------------------------------------------------------------------

/// A trait used by `Producer` to obtain the bytes `Record::key` and
/// `Record::value` represent.  This leaves the choice of the types
/// for `key` and `value` with the client.
///
/// Use `()` or `Option::None` to represent Kafka `null` (keyless records or
/// compaction tombstones). Empty slices (`&[]`) and empty strings (`""`)
/// represent present zero-length payloads rather than `null`.
pub trait AsBytes {
    fn as_bytes(&self) -> &[u8];

    /// Returns `None` for Kafka `null` (no key / tombstone) or `Some(bytes)`
    /// for a present payload (including zero-length payloads).
    fn as_optional_bytes(&self) -> Option<&[u8]> {
        Some(self.as_bytes())
    }
}

impl AsBytes for () {
    fn as_bytes(&self) -> &[u8] {
        &[]
    }

    fn as_optional_bytes(&self) -> Option<&[u8]> {
        None
    }
}

impl<T: AsBytes> AsBytes for Option<T> {
    fn as_bytes(&self) -> &[u8] {
        self.as_ref().map_or(&[], AsBytes::as_bytes)
    }

    fn as_optional_bytes(&self) -> Option<&[u8]> {
        self.as_ref().and_then(AsBytes::as_optional_bytes)
    }
}

// There seems to be some compiler issue with this:
// impl<T: AsRef<[u8]>> AsBytes for T {
//     fn as_bytes(&self) -> &[u8] { self.as_ref() }
// }

// for now we provide the impl for some standard library types
impl AsBytes for String {
    fn as_bytes(&self) -> &[u8] {
        self.as_ref()
    }
}
impl AsBytes for Vec<u8> {
    fn as_bytes(&self) -> &[u8] {
        self.as_ref()
    }
}

impl AsBytes for &[u8] {
    fn as_bytes(&self) -> &[u8] {
        self
    }
}
impl AsBytes for &str {
    fn as_bytes(&self) -> &[u8] {
        str::as_bytes(self)
    }
}

// --------------------------------------------------------------------

/// A structure representing a message to be sent to Kafka through the
/// `Producer` API.  Such a message is basically a key/value pair
/// specifying the target topic and optionally the topic's partition.
#[non_exhaustive]
pub struct Record<'a, K, V> {
    /// Key data of this (message) record.
    pub key: K,

    /// Value data of this (message) record.
    pub value: V,

    /// Name of the topic this message is supposed to be delivered to.
    pub topic: &'a str,

    /// The partition id of the topic to deliver this message to.
    /// This partition may be `< 0` in which case it is considered
    /// "unspecified".  A `Producer` will then typically try to derive
    /// a partition on its own.
    pub partition: i32,

    /// Optional record timestamp in milliseconds since the Unix epoch.
    ///
    /// When `None`, [`Producer::send`] / [`Producer::send_all`] assigns the
    /// current wall-clock time once per call so retries preserve the same
    /// timestamp. Negative timestamps are rejected with
    /// [`KafkaCode::InvalidTimestamp`].
    pub timestamp: Option<i64>,

    /// Record headers to attach to this message (preserving order and
    /// duplicates).
    pub headers: Vec<Header<'a>>,
}

impl<'a, K, V> Record<'a, K, V> {
    /// Convenience function to create a new key/value record with an
    /// "unspecified" partition - this is, a partition set to a negative
    /// value.
    #[inline]
    pub fn from_key_value(topic: &'a str, key: K, value: V) -> Record<'a, K, V> {
        Record {
            key,
            value,
            topic,
            partition: -1,
            timestamp: None,
            headers: Vec::new(),
        }
    }

    /// Convenience method to set the partition.
    #[inline]
    #[must_use]
    pub fn with_partition(mut self, partition: i32) -> Self {
        self.partition = partition;
        self
    }

    /// Sets the record timestamp in milliseconds since the Unix epoch.
    #[inline]
    #[must_use]
    pub fn with_timestamp(mut self, timestamp_ms: i64) -> Self {
        self.timestamp = Some(timestamp_ms);
        self
    }

    /// Appends a single header to this record.
    #[inline]
    #[must_use]
    pub fn with_header(mut self, header: Header<'a>) -> Self {
        self.headers.push(header);
        self
    }

    /// Appends multiple headers to this record in iterator order.
    #[inline]
    #[must_use]
    pub fn with_headers(mut self, headers: impl IntoIterator<Item = Header<'a>>) -> Self {
        self.headers.extend(headers);
        self
    }
}

impl<'a, V> Record<'a, (), V> {
    /// Convenience function to create a new value only record with an
    /// "unspecified" partition - this is, a partition set to a negative
    /// value.
    #[inline]
    pub fn from_value(topic: &'a str, value: V) -> Record<'a, (), V> {
        Record {
            key: (),
            value,
            topic,
            partition: -1,
            timestamp: None,
            headers: Vec::new(),
        }
    }
}

impl<K: fmt::Debug, V: fmt::Debug> fmt::Debug for Record<'_, K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Record")
            .field("topic", &self.topic)
            .field("partition", &self.partition)
            .field("key", &self.key)
            .field("value", &self.value)
            .field("timestamp", &self.timestamp)
            .field("headers", &self.headers)
            .finish()
    }
}

// --------------------------------------------------------------------

/// The Kafka Producer
///
/// See module level documentation.
pub struct Producer<P = DefaultPartitioner> {
    client: KafkaClient,
    state: State<P>,
    config: Config,
    /// The known partition leaders may be wrong: a send failed with an I/O
    /// error, a metadata refresh failed, or a leader moved again during a
    /// retry. The next send refreshes the metadata first.
    metadata_stale: bool,
}

struct State<P> {
    /// A list of available partition IDs for each topic.
    partitions: HashMap<String, Partitions>,
    /// The partitioner to decide how to distribute messages
    partitioner: P,
}

struct Config {
    /// The maximum time to wait for acknowledgements. See
    /// `KafkaClient::produce_messages`.
    ack_timeout: i32,
    /// The number of acks to request. See
    /// `KafkaClient::produce_messages`.
    required_acks: i16,
}

impl Producer {
    /// Starts building a new producer using the given Kafka client.
    #[must_use]
    pub fn from_client(client: KafkaClient) -> Builder<DefaultPartitioner> {
        Builder::new(Some(client), Vec::new())
    }

    /// Starts building a producer bootstraping internally a new kafka
    /// client from the given kafka hosts.
    #[must_use]
    pub fn from_hosts(hosts: Vec<String>) -> Builder<DefaultPartitioner> {
        Builder::new(None, hosts)
    }
}

impl<P> Producer<P> {
    /// Borrows the underlying kafka client.
    #[must_use]
    pub fn client(&self) -> &KafkaClient {
        &self.client
    }

    /// Borrows the underlying kafka client as mut.
    pub fn client_mut(&mut self) -> &mut KafkaClient {
        &mut self.client
    }

    /// Destroys this producer returning the underlying kafka client.
    #[must_use]
    pub fn into_client(self) -> KafkaClient {
        self.client
    }

    /// Refreshes cluster metadata on the underlying client and updates this
    /// producer's cached partition table.
    pub fn refresh_metadata(&mut self) -> Result<()> {
        self.client.load_metadata_all()?;
        self.state.refresh_partitions(&self.client);
        self.metadata_stale = false;
        Ok(())
    }

    fn refresh_topics_metadata(&mut self, topics: &[&str]) -> Result<()> {
        if let Err(e) = self.client.load_metadata_no_auto_create(topics) {
            self.metadata_stale = true;
            return Err(e);
        }
        self.state.refresh_partitions(&self.client);
        Ok(())
    }

    fn refresh_stale_metadata(&mut self) {
        let topics: Vec<String> = self.state.partitions.keys().cloned().collect();
        let topics: Vec<&str> = topics.iter().map(String::as_str).collect();
        match self.refresh_topics_metadata(&topics) {
            Ok(()) => self.metadata_stale = false,
            // ~ not fatal: the known leaders may be reachable again
            Err(e) => warn!("failed to refresh stale metadata: {}", e),
        }
    }

    /// Sends the messages once. An I/O error is not retried, because the
    /// broker may have stored the messages before the connection failed.
    fn produce(&mut self, msgs: &[client::ProduceMessage<'_, '_>]) -> Result<Vec<ProduceConfirm>> {
        let res = self.client.internal_produce_messages(
            self.config.required_acks,
            self.config.ack_timeout,
            msgs,
        );
        if matches!(res, Err(Error::Io(_))) {
            self.metadata_stale = true;
        }
        res
    }
}

impl<P: Partitioner> Producer<P> {
    /// Synchronously send the specified message to Kafka.
    ///
    /// After an [`Error::Io`] it is unknown whether Kafka stored the message.
    /// The producer does not send it again, but it looks for a new partition
    /// leader at the start of the next send.
    pub fn send<K, V>(&mut self, rec: &Record<K, V>) -> Result<()>
    where
        K: AsBytes,
        V: AsBytes,
    {
        let mut rs = self.send_all(from_ref(rec))?;

        if self.config.required_acks == 0 {
            // ~ with no required_acks we get no response and
            // consider the send-data request blindly as successful
            Ok(())
        } else {
            if rs.len() != 1 {
                return Err(Error::CodecError);
            }
            let mut produce_confirm = rs.pop().ok_or(Error::CodecError)?;

            if produce_confirm.partition_confirms.len() != 1 {
                return Err(Error::CodecError);
            }
            produce_confirm
                .partition_confirms
                .pop()
                .ok_or(Error::CodecError)?
                .offset
                .map_err(Error::Kafka)?;
            Ok(())
        }
    }

    /// Synchronously send all of the specified messages to Kafka. To validate
    /// that all of the specified records have been successfully delivered,
    /// inspection of the offsets on the returned confirms is necessary.
    ///
    /// If a partition leader moved, the producer refreshes the metadata and
    /// sends the records of that partition once more. A later failure does not
    /// hide the results of other partitions: it is reported as the error of
    /// the partition, and [`KafkaCode::NetworkException`] means that it is
    /// unknown whether the records are stored.
    ///
    /// The producer is not idempotent. A broker can store records and still
    /// report an error, so a retry can store them twice.
    ///
    /// See [`Producer::send`] about [`Error::Io`].
    pub fn send_all<K, V>(&mut self, recs: &[Record<'_, K, V>]) -> Result<Vec<ProduceConfirm>>
    where
        K: AsBytes,
        V: AsBytes,
    {
        for rec in recs {
            if rec.timestamp.is_some_and(|ts| ts < 0) {
                return Err(Error::Kafka(KafkaCode::InvalidTimestamp));
            }
        }
        // Assign the default timestamp once for this send_all call so all
        // `timestamp: None` records share one timestamp and retries keep it.
        let default_ts = if recs.iter().any(|r| r.timestamp.is_none()) {
            Some(protocol::records::now_millis()?)
        } else {
            None
        };
        if self.metadata_stale {
            self.refresh_stale_metadata();
        }
        let mut resolved = self.resolve_records(recs, default_ts);

        let confirms = match self.produce(&resolved) {
            Ok(confirms) => confirms,
            Err(Error::Kafka(
                KafkaCode::UnknownTopicOrPartition | KafkaCode::LeaderNotAvailable,
            )) => {
                // Topic or partition leader may have appeared or moved since
                // metadata was last loaded. Refresh only the batch's topics
                // without auto-creating missing topics, re-resolve, and retry.
                let batch_topics = unique_topics(recs.iter().map(|r| r.topic));
                self.refresh_topics_metadata(&batch_topics)?;
                resolved = self.resolve_records(recs, default_ts);
                self.produce(&resolved)?
            }
            Err(e) => return Err(e),
        };

        self.retry_stale_partitions(recs, &resolved, confirms)
    }

    /// Sends the records of partitions which failed with a stale metadata
    /// error once more, and adds the results to `confirms`.
    ///
    /// Fails only when there are no other results, because the caller must
    /// know which records are already stored.
    fn retry_stale_partitions<K, V>(
        &mut self,
        recs: &[Record<'_, K, V>],
        sent: &[client::ProduceMessage<'_, '_>],
        confirms: Vec<ProduceConfirm>,
    ) -> Result<Vec<ProduceConfirm>> {
        let mut results = to_results(&confirms);
        let stale: HashSet<(String, i32)> = results
            .iter()
            .filter(|(_, result)| result.is_err_and(KafkaCode::invalidates_metadata))
            .map(|(partition, _)| partition.clone())
            .collect();
        if stale.is_empty() {
            return Ok(confirms);
        }
        let has_other_results = stale.len() < results.len();

        debug!(
            "send_all: refreshing metadata and retrying {} stale partition(s)",
            stale.len()
        );
        let stale_topics = unique_topics(stale.iter().map(|(t, _)| t.as_str()));
        if let Err(e) = self.refresh_topics_metadata(&stale_topics) {
            if has_other_results {
                warn!("send_all: failed to refresh metadata: {}", e);
                return Ok(confirms);
            }
            return Err(e);
        }

        let mut retry_msgs = Vec::new();
        // ~ the partition each of `retry_msgs` was sent to before
        let mut old_partitions = Vec::new();
        // ~ the errors of the retry by old partition
        let mut errors = BTreeMap::new();
        for (rec, msg) in recs.iter().zip(sent) {
            let old_partition = (msg.topic.to_owned(), msg.partition);
            if !stale.contains(&old_partition) {
                continue;
            }
            let mut msg = *msg;
            if rec.partition < 0 && self.needs_repartition(&msg) {
                msg.partition = rec.partition;
                self.state
                    .partitioner
                    .partition(Topics::new(&self.state.partitions), &mut msg);
            }
            if let Some(code) = self.client.leader_error(msg.topic, msg.partition) {
                errors.insert(old_partition, code);
            } else {
                retry_msgs.push(msg);
                old_partitions.push(old_partition);
            }
        }

        if !has_other_results
            && retry_msgs.is_empty()
            && let Some(&code) = errors.values().next()
        {
            return Err(Error::Kafka(code));
        }

        let (retried, missing_code) = match self.produce(&retry_msgs) {
            Ok(confirms) => (to_results(&confirms), KafkaCode::NetworkException),
            Err(e) if has_other_results => {
                warn!("send_all: failed to retry stale partition(s): {}", e);
                let code = match e {
                    Error::Kafka(code) => code,
                    Error::Io(_) => KafkaCode::NetworkException,
                    _ => KafkaCode::Unknown,
                };
                (PartitionResults::new(), code)
            }
            Err(e) => return Err(e),
        };

        if retried
            .values()
            .any(|result| result.is_err_and(KafkaCode::invalidates_metadata))
        {
            self.metadata_stale = true;
        }

        for (msg, old_partition) in retry_msgs.iter().zip(old_partitions) {
            results.remove(&old_partition);
            match retried.get(&(msg.topic.to_owned(), msg.partition)) {
                Some(Ok(_)) => {}
                Some(&Err(code)) => {
                    errors.insert(old_partition, code);
                }
                None => {
                    errors.insert(old_partition, missing_code);
                }
            }
        }
        // ~ A partition can also have records which were not retried, or which
        // moved to another partition: a success must not replace any error.
        for (partition, result) in retried {
            if result.is_ok() && !matches!(results.get(&partition), Some(Err(_))) {
                results.insert(partition, result);
            }
        }
        results.extend(errors.into_iter().map(|(p, code)| (p, Err(code))));
        Ok(to_confirms(results))
    }

    /// Whether the partition chosen by the partitioner can no longer be used.
    fn needs_repartition(&self, msg: &client::ProduceMessage<'_, '_>) -> bool {
        let Some(partitions) = self.client.topics().partitions(msg.topic) else {
            return true;
        };
        match partitions.partition(msg.partition) {
            None => true,
            Some(p) => {
                msg.key.is_none() && !p.is_available() && !partitions.available_ids().is_empty()
            }
        }
    }

    fn resolve_records<'a, 'b, K, V>(
        &mut self,
        recs: &'b [Record<'a, K, V>],
        default_ts: Option<i64>,
    ) -> Vec<client::ProduceMessage<'a, 'b>>
    where
        K: AsBytes,
        V: AsBytes,
    {
        let partitioner = &mut self.state.partitioner;
        let partitions = &self.state.partitions;
        recs.iter()
            .map(|r| {
                let mut m = client::ProduceMessage {
                    key: r.key.as_optional_bytes(),
                    value: r.value.as_optional_bytes(),
                    topic: r.topic,
                    partition: r.partition,
                    timestamp: r.timestamp.or(default_ts),
                    headers: &r.headers[..],
                };
                partitioner.partition(Topics::new(partitions), &mut m);
                m
            })
            .collect()
    }
}

fn unique_topics<'a>(iter: impl Iterator<Item = &'a str>) -> Vec<&'a str> {
    let mut topics = Vec::new();
    for topic in iter {
        if !topics.contains(&topic) {
            topics.push(topic);
        }
    }
    topics
}

/// The results of a send by topic and partition.
type PartitionResults = BTreeMap<(String, i32), std::result::Result<i64, KafkaCode>>;

fn to_results(confirms: &[ProduceConfirm]) -> PartitionResults {
    confirms
        .iter()
        .flat_map(|c| {
            c.partition_confirms
                .iter()
                .map(|pc| ((c.topic.clone(), pc.partition), pc.offset))
        })
        .collect()
}

fn to_confirms(results: PartitionResults) -> Vec<ProduceConfirm> {
    let mut confirms: Vec<ProduceConfirm> = Vec::new();
    for ((topic, partition), offset) in results {
        let confirm = ProducePartitionConfirm { offset, partition };
        match confirms.last_mut() {
            Some(last) if last.topic == topic => last.partition_confirms.push(confirm),
            _ => confirms.push(ProduceConfirm {
                topic,
                partition_confirms: vec![confirm],
            }),
        }
    }
    confirms
}

// --------------------------------------------------------------------

impl<P> State<P> {
    fn new(client: &KafkaClient, partitioner: P) -> State<P> {
        let mut state = State {
            partitions: HashMap::new(),
            partitioner,
        };
        state.refresh_partitions(client);
        state
    }

    fn refresh_partitions(&mut self, client: &KafkaClient) {
        let ts = client.topics();
        let mut ids = HashMap::with_capacity(ts.len());
        for t in ts {
            let ps = t.partitions();
            ids.insert(
                t.name().to_owned(),
                Partitions {
                    available_ids: ps.available_ids(),
                    num_all_partitions: ps.len() as u32,
                },
            );
        }
        self.partitions = ids;
    }
}

// --------------------------------------------------------------------

/// A Kafka Producer builder easing the process of setting up various
/// configuration settings.
pub struct Builder<P = DefaultPartitioner> {
    client: Option<KafkaClient>,
    hosts: Vec<String>,
    compression: Compression,
    ack_timeout: Duration,
    conn_idle_timeout: Duration,
    required_acks: RequiredAcks,
    partitioner: P,
    security_config: Option<SecurityConfig>,
    client_id: Option<String>,
    #[cfg(feature = "producer_timestamp")]
    #[allow(deprecated)]
    producer_timestamp: Option<ProducerTimestamp>,
}

impl Builder {
    fn new(client: Option<KafkaClient>, hosts: Vec<String>) -> Builder<DefaultPartitioner> {
        let mut b = Builder {
            client,
            hosts,
            compression: client::DEFAULT_COMPRESSION,
            ack_timeout: Duration::from_millis(DEFAULT_ACK_TIMEOUT_MILLIS),
            conn_idle_timeout: Duration::from_millis(
                client::DEFAULT_CONNECTION_IDLE_TIMEOUT_MILLIS,
            ),
            required_acks: DEFAULT_REQUIRED_ACKS,
            partitioner: DefaultPartitioner::default(),
            security_config: None,
            client_id: None,
            #[cfg(feature = "producer_timestamp")]
            producer_timestamp: None,
        };
        if let Some(ref c) = b.client {
            b.compression = c.compression();
            b.conn_idle_timeout = c.connection_idle_timeout();
            #[cfg(feature = "producer_timestamp")]
            #[allow(deprecated)]
            {
                b.producer_timestamp = c.producer_timestamp();
            }
        }
        b
    }
}

impl<P> Builder<P> {
    /// Specifies the security config to use.
    /// See `KafkaClient::new_secure` for more info.
    #[cfg(any(feature = "rustls", feature = "openssl"))]
    #[must_use]
    pub fn with_security(mut self, security: SecurityConfig) -> Self {
        self.security_config = Some(security);
        self
    }

    /// Sets the compression algorithm to use when sending out data.
    ///
    /// See `KafkaClient::set_compression`.
    #[must_use]
    pub fn with_compression(mut self, compression: Compression) -> Self {
        self.compression = compression;
        self
    }

    /// Sets the maximum time the kafka brokers can await the receipt
    /// of required acknowledgements (which is specified through
    /// `Builder::with_required_acks`.)  Note that Kafka explicitly
    /// documents this not to be a hard limit.
    #[must_use]
    pub fn with_ack_timeout(mut self, timeout: Duration) -> Self {
        self.ack_timeout = timeout;
        self
    }

    /// Specifies the timeout for idle connections.
    /// See `KafkaClient::set_connection_idle_timeout`.
    #[must_use]
    pub fn with_connection_idle_timeout(mut self, timeout: Duration) -> Self {
        self.conn_idle_timeout = timeout;
        self
    }

    /// Sets how many acknowledgements the kafka brokers should
    /// receive before responding to sent messages.
    ///
    /// See `RequiredAcks`.
    #[must_use]
    pub fn with_required_acks(mut self, acks: RequiredAcks) -> Self {
        self.required_acks = acks;
        self
    }

    /// Specifies a `client_id` to be sent along every request to Kafka
    /// brokers. See `KafkaClient::set_client_id`.
    #[must_use]
    pub fn with_client_id(mut self, client_id: String) -> Self {
        self.client_id = Some(client_id);
        self
    }

    #[cfg(feature = "producer_timestamp")]
    #[deprecated(
        since = "0.6.0",
        note = "Kafka brokers assign LogAppendTime via topic config `message.timestamp.type`; outgoing v2 batches are always encoded as CreateTime. Use `Record::with_timestamp` for per-record timestamps."
    )]
    #[allow(deprecated)]
    /// Sets the legacy batch timestamp attribute option (ignored on wire; outgoing
    /// v2 batches always use `CreateTime`).
    ///
    /// See `KafkaClient::set_producer_timestamp`.
    #[must_use]
    pub fn with_timestamp(mut self, timestamp: ProducerTimestamp) -> Self {
        self.producer_timestamp = Some(timestamp);
        self
    }

    /// Sets the partitioner to dispatch when sending messages without
    /// an explicit partition assignment.
    pub fn with_partitioner<Q: Partitioner>(self, partitioner: Q) -> Builder<Q> {
        Builder {
            client: self.client,
            hosts: self.hosts,
            compression: self.compression,
            ack_timeout: self.ack_timeout,
            conn_idle_timeout: self.conn_idle_timeout,
            required_acks: self.required_acks,
            partitioner,
            security_config: self.security_config,
            client_id: self.client_id,
            #[cfg(feature = "producer_timestamp")]
            producer_timestamp: self.producer_timestamp,
        }
    }

    #[cfg(not(any(feature = "rustls", feature = "openssl")))]
    fn new_kafka_client(hosts: Vec<String>, _: Option<SecurityConfig>) -> KafkaClient {
        KafkaClient::new(hosts)
    }

    #[cfg(any(feature = "rustls", feature = "openssl"))]
    fn new_kafka_client(hosts: Vec<String>, security: Option<SecurityConfig>) -> KafkaClient {
        if let Some(security) = security {
            KafkaClient::new_secure(hosts, security)
        } else {
            KafkaClient::new(hosts)
        }
    }

    /// Finally creates/builds a new producer based on the so far
    /// supplied settings.
    pub fn create(self) -> Result<Producer<P>> {
        // ~ create the client if necessary
        let (mut client, need_metadata) = match self.client {
            Some(client) => (client, false),
            None => (
                Self::new_kafka_client(self.hosts, self.security_config),
                true,
            ),
        };
        // ~ apply configuration settings
        client.set_compression(self.compression);
        client.set_connection_idle_timeout(self.conn_idle_timeout);
        #[cfg(feature = "producer_timestamp")]
        #[allow(deprecated)]
        client.set_producer_timestamp(self.producer_timestamp);
        if let Some(client_id) = self.client_id {
            client.set_client_id(client_id);
        }
        let producer_config = Config {
            ack_timeout: protocol::to_millis_i32(self.ack_timeout)?,
            required_acks: self.required_acks as i16,
        };
        // ~ load metadata if necessary
        if need_metadata {
            client.load_metadata_all()?;
        }
        // ~ create producer state
        let state = State::new(&client, self.partitioner);
        Ok(Producer {
            client,
            state,
            config: producer_config,
            metadata_stale: false,
        })
    }
}

// --------------------------------------------------------------------

/// A description of available topics and their available partitions.
///
/// Indented for use by `Partitioner`s.
pub struct Topics<'a> {
    partitions: &'a HashMap<String, Partitions>,
}

/// Producer relevant partition information of a particular topic.
///
/// Indented for use by `Partition`s.
pub struct Partitions {
    available_ids: Vec<i32>,
    num_all_partitions: u32,
}

impl Partitions {
    /// Retrieves the list of the identifiers of currently "available"
    /// partitions for the given topic.  This list excludes partitions
    /// which do not have a leader broker assigned.
    #[inline]
    #[must_use]
    pub fn available_ids(&self) -> &[i32] {
        &self.available_ids
    }

    /// Retrieves the number of "available" partitions. This is a
    /// merely a convenience method. See `Partitions::available_ids`.
    #[inline]
    #[must_use]
    pub fn num_available(&self) -> u32 {
        self.available_ids.len() as u32
    }

    /// The total number of partitions of the underlygin topic.  This
    /// number includes also partitions without a current leader
    /// assignment.
    #[inline]
    #[must_use]
    pub fn num_all(&self) -> u32 {
        self.num_all_partitions
    }
}

impl<'a> Topics<'a> {
    fn new(partitions: &'a HashMap<String, Partitions>) -> Topics<'a> {
        Topics { partitions }
    }

    /// Retrieves informationa about a topic's partitions.
    #[inline]
    #[must_use]
    pub fn partitions(&'a self, topic: &str) -> Option<&'a Partitions> {
        self.partitions.get(topic)
    }
}

/// A partitioner is given a chance to choose/redefine a partition for
/// a message to be sent to Kafka.  See also
/// `Record#with_partition`.
///
/// Implementations can be stateful.
pub trait Partitioner {
    /// Supposed to inspect the given message and if desired re-assign
    /// the message's target partition.
    ///
    /// `topics` a description of the currently known topics and their
    /// currently available partitions.
    ///
    /// `msg` the message whose partition assignment potentially to
    /// change.
    fn partition(&mut self, topics: Topics<'_>, msg: &mut client::ProduceMessage<'_, '_>);
}

/// The default hasher implementation used of `DefaultPartitioner`.
pub type DefaultHasher = XxHash32;

/// As its name implies `DefaultPartitioner` is the default
/// partitioner for `Producer`.
///
/// For every message it proceeds as follows:
///
/// - If the messages contains a non-negative partition value it
///   leaves the message untouched.  This will cause `Producer` to try
///   to send the message to exactly that partition to.
///
/// - Otherwise, if the message has an "unspecified" `partition` -
///   this is, it has a negative partition value - and a specified key,
///   `DefaultPartitioner` will compute a hash from the key using the
///   underlying hasher and take `hash % num_all_partitions` to derive
///   the partition to send the message to.  This will consistently
///   cause messages with the same key to be sent to the same partition.
///
/// - Otherwise - a message with an "unspecified" `partition` and no
///   key - `DefaultPartitioner` will "randomly" pick one from the
///   "available" partitions trying to distribute the messages across
///   the multiple partitions.  In particular, it tries to distribute
///   such messages across the "available" partitions in a round robin
///   fashion.  "Available" it this context means partitions with a
///   known leader.  If no partition is available, it picks partition 0.
///
/// This behavior may not suffice every workload.  If your application
/// is dependent on a particular distribution scheme different from
/// the one outlined above, you want to provide your own partioner to
/// the `Producer` at its initialization time.
///
/// See `Builder::with_partitioner`.
#[derive(Default)]
pub struct DefaultPartitioner<H = BuildHasherDefault<DefaultHasher>> {
    // ~ a hasher builder; used to consistently hash keys
    hash_builder: H,
    // ~ a counter incremented with each partitioned message to
    // achieve a different partition assignment for each message
    cntr: u32,
}

impl DefaultPartitioner {
    /// Creates a new partitioner which will use the given hash
    /// builder to hash message keys.
    pub fn with_hasher<B: BuildHasher>(hash_builder: B) -> DefaultPartitioner<B> {
        DefaultPartitioner {
            hash_builder,
            cntr: 0,
        }
    }

    #[must_use]
    pub fn with_default_hasher<B>() -> DefaultPartitioner<BuildHasherDefault<B>>
    where
        B: Hasher + Default,
    {
        DefaultPartitioner {
            hash_builder: BuildHasherDefault::<B>::default(),
            cntr: 0,
        }
    }
}

impl<H: BuildHasher> Partitioner for DefaultPartitioner<H> {
    fn partition(&mut self, topics: Topics<'_>, rec: &mut client::ProduceMessage<'_, '_>) {
        if rec.partition >= 0 {
            // ~ partition explicitly defined, trust the user
            return;
        }
        let Some(partitions) = topics.partitions(rec.topic) else {
            // ~ unknown topic, this is not the place to deal with it.
            return;
        };

        if let Some(key) = rec.key {
            let num_partitions = partitions.num_all();
            if num_partitions == 0 {
                // ~ no partitions at all ... a rather strange
                // topic. again, this is not the right place to
                // deal with it.
                return;
            }
            let mut h = self.hash_builder.build_hasher();
            h.write(key);
            // ~ unconditionally dispatch to partitions no matter
            // whether they are currently available or not.  this
            // guarantees consistency which is the point of
            // partitioning by key.  other behaviour - if desired
            // - can be implemented in custom, user provided
            // partitioners.
            let hash = h.finish() as u32;
            // if `num_partitions == u32::MAX` this can lead to a
            // negative partition ... such a partition count is very
            // unlikely though
            rec.partition = (hash % num_partitions) as i32;
        } else {
            // ~ no key available, determine a partition from the
            // available ones.
            let avail = partitions.available_ids();
            if !avail.is_empty() {
                rec.partition = avail[self.cntr as usize % avail.len()];
                // ~ update internal state so that the next time we choose
                // a different partition
                self.cntr = self.cntr.wrapping_add(1);
            } else if partitions.num_all() > 0 {
                // ~ the topic exists, so let the send fail with
                // `LeaderNotAvailable` for a real partition
                rec.partition = 0;
            }
        }
    }
}

// --------------------------------------------------------------------

#[cfg(test)]
mod default_partitioner_tests {
    use std::collections::HashMap;
    use std::hash::{BuildHasherDefault, Hasher};

    use super::{DefaultHasher, DefaultPartitioner, Partitioner, Partitions, Topics};
    use crate::client;

    fn topics_map(topics: Vec<(&str, Partitions)>) -> HashMap<String, Partitions> {
        let mut h = HashMap::new();
        for topic in topics {
            h.insert(topic.0.into(), topic.1);
        }
        h
    }

    fn assert_partitioning<P: Partitioner>(
        topics: &HashMap<String, Partitions>,
        p: &mut P,
        topic: &str,
        key: &str,
    ) -> i32 {
        let mut msg = client::ProduceMessage::new(topic, -1, Some(key.as_bytes()), None);
        p.partition(Topics::new(topics), &mut msg);
        let num_partitions = topics.get(topic).unwrap().num_all_partitions as i32;
        assert!(msg.partition >= 0 && msg.partition < num_partitions);
        msg.partition
    }

    /// Validate consistent partitioning on a message's key
    #[test]
    fn test_key_partitioning() {
        let h = topics_map(vec![
            (
                "foo",
                Partitions {
                    available_ids: vec![0, 1, 4],
                    num_all_partitions: 5,
                },
            ),
            (
                "bar",
                Partitions {
                    available_ids: vec![0, 1],
                    num_all_partitions: 2,
                },
            ),
        ]);

        let mut p: DefaultPartitioner<BuildHasherDefault<DefaultHasher>> =
            DefaultPartitioner::default();

        // ~ validate that partitioning by the same key leads to the same
        // partition
        let h1 = assert_partitioning(&h, &mut p, "foo", "foo-key");
        let h2 = assert_partitioning(&h, &mut p, "foo", "foo-key");
        assert_eq!(h1, h2);

        // ~ validate that partitioning by different keys leads to
        // different partitions (the keys are chosen such that they lead
        // to different partitions)
        let h3 = assert_partitioning(&h, &mut p, "foo", "foo-key");
        let h4 = assert_partitioning(&h, &mut p, "foo", "bar-key");
        assert_ne!(h3, h4);
    }

    #[derive(Default)]
    struct MyCustomHasher(u64);

    impl Hasher for MyCustomHasher {
        fn finish(&self) -> u64 {
            self.0
        }
        fn write(&mut self, bytes: &[u8]) {
            self.0 = u64::from(bytes[0]);
        }
    }

    /// Validate it is possible to register a custom hasher with the
    /// default partitioner
    #[test]
    fn default_partitioner_with_custom_hasher_default() {
        // this must compile
        let mut p = DefaultPartitioner::with_default_hasher::<MyCustomHasher>();

        let h = topics_map(vec![
            (
                "confirms",
                Partitions {
                    available_ids: vec![0, 1],
                    num_all_partitions: 2,
                },
            ),
            (
                "contents",
                Partitions {
                    available_ids: vec![0, 1, 9],
                    num_all_partitions: 10,
                },
            ),
        ]);

        // verify also the partitioner derives the correct partition
        // ... this is hash modulo num_all_partitions. here it is a
        // topic with a total of 2 partitions.
        let p1 = assert_partitioning(&h, &mut p, "confirms", "A" /* ascii: 65 */);
        assert_eq!(1, p1);

        // here it is a topic with a total of 10 partitions
        let p2 = assert_partitioning(&h, &mut p, "contents", "B" /* ascii: 66 */);
        assert_eq!(6, p2);
    }

    #[test]
    fn builder_with_partitioner_preserves_client_id_and_security() {
        struct FixedPartitioner;
        impl Partitioner for FixedPartitioner {
            fn partition(&mut self, _: Topics<'_>, msg: &mut client::ProduceMessage<'_, '_>) {
                msg.partition = 0;
            }
        }

        let builder = super::Producer::from_hosts(vec!["localhost:9092".to_owned()])
            .with_client_id("my-producer".to_owned());
        #[cfg(any(feature = "rustls", feature = "openssl"))]
        let builder = builder.with_security(crate::client::SecurityConfig::new(
            crate::client::TlsConnector::default(),
        ));
        let builder = builder.with_partitioner(FixedPartitioner);
        assert_eq!(builder.client_id.as_deref(), Some("my-producer"));
        #[cfg(any(feature = "rustls", feature = "openssl"))]
        assert!(builder.security_config.is_some());

        // Also ensure builder methods can be chained after `with_partitioner`.
        let builder2 = super::Producer::from_hosts(vec!["localhost:9092".to_owned()])
            .with_partitioner(FixedPartitioner)
            .with_client_id("after-partitioner".to_owned());
        assert_eq!(builder2.client_id.as_deref(), Some("after-partitioner"));
    }

    #[test]
    fn as_bytes_distinguishes_null_from_empty_payload() {
        use super::AsBytes;

        struct CustomBytes(Vec<u8>);
        impl AsBytes for CustomBytes {
            fn as_bytes(&self) -> &[u8] {
                &self.0
            }
        }

        assert_eq!(().as_optional_bytes(), None);
        assert_eq!(Option::<&[u8]>::None.as_optional_bytes(), None);
        assert_eq!("".as_optional_bytes(), Some(&[][..]));
        assert_eq!(String::new().as_optional_bytes(), Some(&[][..]));
        assert_eq!((&[][..]).as_optional_bytes(), Some(&[][..]));
        assert_eq!(Vec::<u8>::new().as_optional_bytes(), Some(&[][..]));
        assert_eq!(Some("").as_optional_bytes(), Some(&[][..]));
        assert_eq!(CustomBytes(Vec::new()).as_optional_bytes(), Some(&[][..]));
    }

    #[test]
    fn producer_send_refreshes_metadata_and_retries_on_not_leader() {
        use std::net::TcpListener;
        use std::thread;

        use crate::codecs::Writer;
        use crate::error::KafkaCode;
        use crate::test_support::{
            encode_api_versions_v4, encode_single_partition_metadata_v13, read_frame, write_frame,
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = i32::from(addr.port());

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut metadata_calls = 0usize;
            let mut produce_calls = 0usize;
            let mut refresh_auto_create = None;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => {
                        metadata_calls += 1;
                        if metadata_calls == 2 {
                            // Last 3 bytes: allow_auto_topic_creation, topic_auth, tags
                            refresh_auto_create = Some(req.body[req.body.len() - 3]);
                        }
                        encode_single_partition_metadata_v13(corr, port, "t1", 1)
                    }
                    0 => {
                        assert_eq!(req.api_version, 13);
                        produce_calls += 1;
                        let err_code = if produce_calls == 1 {
                            KafkaCode::NotLeaderForPartition.code()
                        } else {
                            0
                        };
                        let mut buf = Vec::new();
                        let mut w = Writer::new(&mut buf, true);
                        w.i32(corr);
                        w.tags(); // ResponseHeader v1
                        w.array_len(1).unwrap(); // topics
                        w.uuid(crate::utils::TopicId::from_bytes([1; 16]));
                        w.array_len(1).unwrap(); // partitions
                        w.i32(0); // partition 0
                        w.i16(err_code);
                        w.i64(42); // base_offset
                        w.i64(-1); // log_append_time
                        w.i64(0); // log_start_offset
                        w.array_len(0).unwrap(); // record_errors
                        w.nullable_string(None).unwrap(); // error_message
                        w.tags(); // partition tags
                        w.tags(); // topic tags
                        w.i32(0); // throttle_time_ms
                        w.tags(); // top-level tags
                        buf
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            (metadata_calls, produce_calls, refresh_auto_create)
        });

        let mut producer = super::Producer::from_hosts(vec![addr.to_string()])
            .create()
            .unwrap();
        producer
            .send(&super::Record::from_value("t1", b"payload".as_slice()))
            .unwrap();
        drop(producer);

        let (metadata_calls, produce_calls, refresh_auto_create) = server.join().unwrap();
        assert_eq!(metadata_calls, 2);
        assert_eq!(produce_calls, 2);
        assert_eq!(refresh_auto_create, Some(0));
    }

    #[test]
    fn producer_send_returns_codec_error_on_empty_produce_response() {
        use std::net::TcpListener;
        use std::thread;

        use crate::codecs::Writer;
        use crate::error::Error;
        use crate::test_support::{
            encode_api_versions_v4, encode_single_partition_metadata_v13, read_frame, write_frame,
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = i32::from(addr.port());

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => encode_single_partition_metadata_v13(corr, port, "t1", 1),
                    0 => {
                        let mut buf = Vec::new();
                        let mut w = Writer::new(&mut buf, true);
                        w.i32(corr);
                        w.tags(); // ResponseHeader v1
                        w.array_len(0).unwrap(); // topics
                        w.i32(0); // throttle_time_ms
                        w.tags();
                        buf
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
        });

        let mut producer = super::Producer::from_hosts(vec![addr.to_string()])
            .create()
            .unwrap();
        let err = producer
            .send(&super::Record::from_value("t1", b"payload".as_slice()))
            .unwrap_err();
        drop(producer);
        server.join().unwrap();

        assert!(matches!(err, Error::CodecError));
    }

    #[test]
    fn producer_send_refreshes_metadata_and_retries_on_unknown_topic_id() {
        use std::net::TcpListener;
        use std::thread;

        use crate::codecs::Writer;
        use crate::error::KafkaCode;
        use crate::test_support::{
            encode_api_versions_v4, encode_single_partition_metadata_v13_with_id, read_frame,
            write_frame,
        };
        use crate::utils::TopicId;

        let old_id = TopicId::from_bytes([0x11; 16]);
        let new_id = TopicId::from_bytes([0x22; 16]);

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = i32::from(addr.port());

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut metadata_calls = 0usize;
            let mut produce_calls = 0usize;
            let mut saw_new_id = false;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => {
                        metadata_calls += 1;
                        let tid = if metadata_calls == 1 { old_id } else { new_id };
                        encode_single_partition_metadata_v13_with_id(corr, port, "t1", tid, 1)
                    }
                    0 => {
                        assert_eq!(req.api_version, 13);
                        produce_calls += 1;
                        let (tid, err_code) = if produce_calls == 1 {
                            assert!(req.body.windows(16).any(|w| w == old_id.as_bytes()));
                            (old_id, KafkaCode::UnknownTopicId.code())
                        } else {
                            saw_new_id = req.body.windows(16).any(|w| w == new_id.as_bytes());
                            (new_id, 0)
                        };
                        let mut buf = Vec::new();
                        let mut w = Writer::new(&mut buf, true);
                        w.i32(corr);
                        w.tags();
                        w.array_len(1).unwrap();
                        w.uuid(tid);
                        w.array_len(1).unwrap();
                        w.i32(0);
                        w.i16(err_code);
                        w.i64(5);
                        w.i64(-1);
                        w.i64(0);
                        w.array_len(0).unwrap();
                        w.nullable_string(None).unwrap();
                        w.tags();
                        w.tags();
                        w.i32(0);
                        w.tags();
                        buf
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            (metadata_calls, produce_calls, saw_new_id)
        });

        let mut producer = super::Producer::from_hosts(vec![addr.to_string()])
            .create()
            .unwrap();
        producer
            .send(&super::Record::from_value("t1", b"payload".as_slice()))
            .unwrap();
        drop(producer);

        let (metadata_calls, produce_calls, saw_new_id) = server.join().unwrap();
        assert_eq!(metadata_calls, 2);
        assert_eq!(produce_calls, 2);
        assert!(saw_new_id);
    }

    #[test]
    fn producer_send_caps_to_v12_when_topic_id_is_missing() {
        use std::net::TcpListener;
        use std::thread;

        use crate::codecs::Writer;
        use crate::test_support::{
            encode_api_versions_v4, encode_single_partition_metadata_v13_with_id, read_frame,
            write_frame,
        };
        use crate::utils::TopicId;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = i32::from(addr.port());

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut produce_version = None;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => encode_single_partition_metadata_v13_with_id(
                        corr,
                        port,
                        "t1",
                        TopicId::ZERO,
                        1,
                    ),
                    0 => {
                        produce_version = Some(req.api_version);
                        let mut buf = Vec::new();
                        let mut w = Writer::new(&mut buf, true);
                        w.i32(corr);
                        w.tags();
                        w.array_len(1).unwrap();
                        w.string("t1").unwrap();
                        w.array_len(1).unwrap();
                        w.i32(0);
                        w.i16(0);
                        w.i64(7);
                        w.i64(-1);
                        w.i64(0);
                        w.array_len(0).unwrap();
                        w.nullable_string(None).unwrap();
                        w.tags();
                        w.tags();
                        w.i32(0);
                        w.tags();
                        buf
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            produce_version
        });

        let mut producer = super::Producer::from_hosts(vec![addr.to_string()])
            .create()
            .unwrap();
        producer
            .send(&super::Record::from_value("t1", b"payload".as_slice()))
            .unwrap();
        drop(producer);

        assert_eq!(server.join().unwrap(), Some(12));
    }

    #[test]
    fn producer_send_repartitions_unpinned_record_when_recreated_topic_shrinks_partitions() {
        use std::net::TcpListener;
        use std::thread;

        use crate::codecs::Writer;
        use crate::error::KafkaCode;
        use crate::test_support::{
            encode_api_versions_v4, encode_single_partition_metadata_v13_with_id, read_frame,
            write_frame,
        };
        use crate::utils::TopicId;

        // Deterministic partitioner that picks the last available partition:
        // round 1 -> partition 1 (which vanishes after recreate), round 2 -> partition 0.
        #[derive(Clone)]
        struct LastPartitioner;
        impl super::Partitioner for LastPartitioner {
            fn partition(
                &mut self,
                topic_partitions: super::Topics<'_>,
                msg: &mut crate::client::ProduceMessage<'_, '_>,
            ) {
                let ps = topic_partitions.partitions.get(msg.topic).unwrap();
                msg.partition = *ps.available_ids.last().unwrap();
            }
        }

        let old_id = TopicId::from_bytes([0x11; 16]);
        let new_id = TopicId::from_bytes([0x22; 16]);

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = i32::from(addr.port());

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut metadata_calls = 0usize;
            let mut produce_calls = 0usize;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => {
                        metadata_calls += 1;
                        if metadata_calls == 1 {
                            // Initial metadata: 2 partitions (0 and 1)
                            let mut buf = Vec::new();
                            let mut w = Writer::new(&mut buf, true);
                            w.i32(corr);
                            w.tags();
                            w.i32(0);
                            w.array_len(1).unwrap();
                            w.i32(1);
                            w.string("127.0.0.1").unwrap();
                            w.i32(port);
                            w.nullable_string(None).unwrap();
                            w.tags();
                            w.nullable_string(Some("cluster")).unwrap();
                            w.i32(1);
                            w.array_len(1).unwrap();
                            w.i16(0);
                            w.nullable_string(Some("t1")).unwrap();
                            w.uuid(old_id);
                            w.bool(false);
                            w.array_len(2).unwrap();
                            for pid in [0i32, 1i32] {
                                w.i16(0);
                                w.i32(pid);
                                w.i32(1);
                                w.i32(0);
                                w.array_len(0).unwrap();
                                w.array_len(0).unwrap();
                                w.array_len(0).unwrap();
                                w.tags();
                            }
                            w.i32(0);
                            w.tags();
                            w.i16(0);
                            w.tags();
                            buf
                        } else {
                            // Recreated topic: only partition 0!
                            encode_single_partition_metadata_v13_with_id(
                                corr, port, "t1", new_id, 1,
                            )
                        }
                    }
                    0 => {
                        produce_calls += 1;
                        let (tid, pid, err_code) = if produce_calls == 1 {
                            (old_id, 1, KafkaCode::UnknownTopicId.code())
                        } else {
                            (new_id, 0, 0)
                        };
                        let mut buf = Vec::new();
                        let mut w = Writer::new(&mut buf, true);
                        w.i32(corr);
                        w.tags();
                        w.array_len(1).unwrap();
                        w.uuid(tid);
                        w.array_len(1).unwrap();
                        w.i32(pid);
                        w.i16(err_code);
                        w.i64(0);
                        w.i64(-1);
                        w.i64(0);
                        w.array_len(0).unwrap();
                        w.nullable_string(None).unwrap();
                        w.tags();
                        w.tags();
                        w.i32(0);
                        w.tags();
                        buf
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            (metadata_calls, produce_calls)
        });

        let mut producer = super::Producer::from_hosts(vec![addr.to_string()])
            .with_partitioner(LastPartitioner)
            .create()
            .unwrap();
        producer
            .send(&super::Record::from_value("t1", b"payload".as_slice()))
            .unwrap();
        drop(producer);

        assert_eq!(server.join().unwrap(), (2, 2));
    }

    #[test]
    fn producer_rejects_negative_timestamp_without_sending() {
        use std::net::TcpListener;
        use std::thread;

        use crate::error::{Error, KafkaCode};
        use crate::test_support::{
            encode_api_versions_v4, encode_single_partition_metadata_v13_with_id, read_frame,
            write_frame,
        };
        use crate::utils::TopicId;

        let tid = TopicId::from_bytes([0x33; 16]);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = i32::from(addr.port());

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut produce_calls = 0usize;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => encode_single_partition_metadata_v13_with_id(corr, port, "t1", tid, 1),
                    0 => {
                        produce_calls += 1;
                        break;
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            produce_calls
        });

        let mut producer = super::Producer::from_hosts(vec![addr.to_string()])
            .create()
            .unwrap();
        let err = producer
            .send(&super::Record::from_value("t1", b"x".as_slice()).with_timestamp(-1))
            .unwrap_err();
        assert!(matches!(err, Error::Kafka(KafkaCode::InvalidTimestamp)));
        drop(producer);
        assert_eq!(server.join().unwrap(), 0);
    }

    #[test]
    fn producer_send_all_shares_default_timestamp_and_preserves_headers_across_retries() {
        use std::net::TcpListener;
        use std::thread;
        use std::time::Duration;

        use crate::codecs::Writer;
        use crate::error::KafkaCode;
        use crate::protocol::records::decode_uncompressed_record_set;
        use crate::protocol::zreader::Reader;
        use crate::test_support::{
            encode_api_versions_v4, encode_single_partition_metadata_v13_with_id, read_frame,
            write_frame,
        };
        use crate::utils::{Header, TopicId};

        let tid = TopicId::from_bytes([0x44; 16]);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = i32::from(addr.port());

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut produce_batches: Vec<Vec<u8>> = Vec::new();
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => encode_single_partition_metadata_v13_with_id(corr, port, "t1", tid, 1),
                    0 => {
                        // Extract the raw RecordBatch from the Produce v13 request frame.
                        let mut r = Reader::new(&req.body, true);
                        let _api_key = r.i16().unwrap();
                        let _api_version = r.i16().unwrap();
                        let _corr_id = r.i32().unwrap();
                        // RequestHeader v2 keeps client_id as classic INT16 NULLABLE_STRING.
                        let client_id_len = r.i16().unwrap();
                        if client_id_len > 0 {
                            let _ = r.read_exact(client_id_len as usize).unwrap();
                        }
                        r.skip_tags().unwrap();
                        let _transactional_id = r.nullable_string().unwrap();
                        let _acks = r.i16().unwrap();
                        let _timeout = r.i32().unwrap();
                        let topics_len = r.array_len().unwrap();
                        assert_eq!(topics_len, 1);
                        let _topic_id = r.uuid().unwrap();
                        let parts_len = r.array_len().unwrap();
                        assert_eq!(parts_len, 1);
                        let _partition = r.i32().unwrap();
                        let records = r.nullable_bytes().unwrap().unwrap().to_vec();
                        produce_batches.push(records);

                        let err_code = if produce_batches.len() == 1 {
                            // Sleep briefly so a re-stamped retry would get a different clock tick.
                            thread::sleep(Duration::from_millis(5));
                            KafkaCode::NotLeaderForPartition.code()
                        } else {
                            0
                        };
                        let mut buf = Vec::new();
                        let mut w = Writer::new(&mut buf, true);
                        w.i32(corr);
                        w.tags();
                        w.array_len(1).unwrap();
                        w.uuid(tid);
                        w.array_len(1).unwrap();
                        w.i32(0);
                        w.i16(err_code);
                        w.i64(0);
                        w.i64(-1);
                        w.i64(0);
                        w.array_len(0).unwrap();
                        w.nullable_string(None).unwrap();
                        w.tags();
                        w.tags();
                        w.i32(0);
                        w.tags();
                        buf
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            produce_batches
        });

        let mut producer = super::Producer::from_hosts(vec![addr.to_string()])
            .create()
            .unwrap();
        let explicit_ts = 1_700_000_123_456i64;
        let recs = [
            super::Record::from_value("t1", b"a".as_slice())
                .with_partition(0)
                .with_header(Header::new("h", b"1".as_slice()))
                .with_header(Header::null("h")),
            super::Record::from_value("t1", b"b".as_slice()).with_partition(0),
            super::Record::from_value("t1", b"c".as_slice())
                .with_partition(0)
                .with_timestamp(explicit_ts)
                .with_headers([Header::new("empty", &[][..])]),
        ];
        producer.send_all(&recs).unwrap();
        drop(producer);

        let batches = server.join().unwrap();
        assert_eq!(batches.len(), 2);
        let round1 = decode_uncompressed_record_set(&batches[0], 0, true).unwrap();
        let round2 = decode_uncompressed_record_set(&batches[1], 0, true).unwrap();
        assert_eq!(round1.len(), 3);
        assert_eq!(round2.len(), 3);

        // Both `timestamp: None` records share the exact same default timestamp.
        assert_eq!(round1[0].timestamp, round1[1].timestamp);
        assert_eq!(round1[2].timestamp, explicit_ts);

        // Retry preserves the exact same timestamps and headers across all records.
        for (m1, m2) in round1.iter().zip(round2.iter()) {
            assert_eq!(m1.value, m2.value);
            assert_eq!(m1.timestamp, m2.timestamp);
            assert_eq!(m1.headers, m2.headers);
        }
        assert_eq!(
            round2[0].headers,
            vec![Header::new("h", b"1".as_slice()), Header::null("h")]
        );
        assert_eq!(round2[1].headers, []);
        assert_eq!(round2[2].headers, vec![Header::new("empty", &[][..])]);
    }

    #[test]
    fn producer_send_all_multi_broker_partial_retry_merges_cleanly() {
        use std::net::TcpListener;
        use std::thread;

        use crate::codecs::Writer;
        use crate::error::KafkaCode;
        use crate::test_support::{encode_api_versions_v4, read_frame, write_frame};
        use crate::utils::TopicId;

        let tid = TopicId::from_bytes([0x66; 16]);
        let l1 = TcpListener::bind("127.0.0.1:0").unwrap();
        let l2 = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr1 = l1.local_addr().unwrap();
        let addr2 = l2.local_addr().unwrap();
        let port1 = i32::from(addr1.port());
        let port2 = i32::from(addr2.port());

        let encode_md = move |corr: i32, p1_leader: i32| {
            let mut buf = Vec::new();
            let mut w = Writer::new(&mut buf, true);
            w.i32(corr);
            w.tags();
            w.i32(0); // throttle_time_ms
            w.array_len(2).unwrap();
            for (node_id, port) in [(1, port1), (2, port2)] {
                w.i32(node_id);
                w.string("127.0.0.1").unwrap();
                w.i32(port);
                w.nullable_string(None).unwrap();
                w.tags();
            }
            w.nullable_string(Some("cluster")).unwrap();
            w.i32(1);
            w.array_len(1).unwrap();
            w.i16(0);
            w.nullable_string(Some("t1")).unwrap();
            w.uuid(tid);
            w.bool(false);
            w.array_len(2).unwrap();
            for (pid, leader) in [(0, 1), (1, p1_leader)] {
                w.i16(0);
                w.i32(pid);
                w.i32(leader);
                w.i32(1);
                w.array_len(0).unwrap();
                w.array_len(0).unwrap();
                w.array_len(0).unwrap();
                w.tags();
            }
            w.i32(0);
            w.tags();
            w.i16(0);
            w.tags();
            buf
        };

        let encode_produce = move |corr: i32, partition: i32, err: i16, offset: i64| {
            let mut buf = Vec::new();
            let mut w = Writer::new(&mut buf, true);
            w.i32(corr);
            w.tags();
            w.array_len(1).unwrap();
            w.uuid(tid);
            w.array_len(1).unwrap();
            w.i32(partition);
            w.i16(err);
            w.i64(offset);
            w.i64(-1);
            w.i64(0);
            w.array_len(0).unwrap();
            w.nullable_string(None).unwrap();
            w.tags();
            w.tags();
            w.i32(0);
            w.tags();
            buf
        };

        let s1 = thread::spawn(move || {
            let (mut stream, _) = l1.accept().unwrap();
            let mut md_calls = 0usize;
            let mut produce_calls = 0usize;
            while let Some(req) = read_frame(&mut stream) {
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(req.correlation_id),
                    3 => {
                        md_calls += 1;
                        // Call 1: p0->b1, p1->b2; Call 2 (refresh): p0->b1, p1->b1.
                        encode_md(req.correlation_id, if md_calls == 1 { 2 } else { 1 })
                    }
                    0 => {
                        produce_calls += 1;
                        if produce_calls == 1 {
                            encode_produce(req.correlation_id, 0, 0, 10)
                        } else {
                            encode_produce(req.correlation_id, 1, 0, 20)
                        }
                    }
                    _ => panic!("unexpected api_key on broker 1"),
                };
                write_frame(&mut stream, &resp);
            }
        });

        let s2 = thread::spawn(move || {
            let (mut stream, _) = l2.accept().unwrap();
            while let Some(req) = read_frame(&mut stream) {
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(req.correlation_id),
                    0 => encode_produce(
                        req.correlation_id,
                        1,
                        KafkaCode::NotLeaderForPartition.code(),
                        -1,
                    ),
                    _ => panic!("unexpected api_key on broker 2"),
                };
                write_frame(&mut stream, &resp);
            }
        });

        let mut producer = super::Producer::from_hosts(vec![addr1.to_string()])
            .create()
            .unwrap();
        let confirms = producer
            .send_all(&[
                super::Record::from_value("t1", b"p0".as_slice()).with_partition(0),
                super::Record::from_value("t1", b"p1".as_slice()).with_partition(1),
            ])
            .unwrap();
        drop(producer);
        s1.join().unwrap();
        s2.join().unwrap();

        assert_eq!(confirms.len(), 1);
        assert_eq!(confirms[0].topic, "t1");
        assert_eq!(confirms[0].partition_confirms.len(), 2);
        for pc in &confirms[0].partition_confirms {
            match pc.partition {
                0 => assert_eq!(pc.offset, Ok(10)),
                1 => assert_eq!(pc.offset, Ok(20)),
                other => panic!("unexpected partition {other}"),
            }
        }
    }

    #[test]
    fn default_partitioner_keyless_round_robin_skips_leaderless_and_preserves_explicit() {
        let topics = topics_map(vec![(
            "t1",
            Partitions {
                available_ids: vec![0, 2],
                num_all_partitions: 3,
            },
        )]);
        let mut partitioner: DefaultPartitioner<BuildHasherDefault<DefaultHasher>> =
            DefaultPartitioner::default();

        // Keyless records round-robin only across available partitions [0, 2].
        let mut chosen = Vec::new();
        for _ in 0..4 {
            let mut msg = client::ProduceMessage::new("t1", -1, None, Some(b"v"));
            partitioner.partition(Topics::new(&topics), &mut msg);
            chosen.push(msg.partition);
        }
        assert_eq!(chosen, vec![0, 2, 0, 2]);

        // Explicit partition >= 0 is preserved untouched.
        let mut pinned = client::ProduceMessage::new("t1", 1, None, Some(b"v"));
        partitioner.partition(Topics::new(&topics), &mut pinned);
        assert_eq!(pinned.partition, 1);

        // Unknown topic leaves partition untouched.
        let mut unknown = client::ProduceMessage::new("missing", -1, None, Some(b"v"));
        partitioner.partition(Topics::new(&topics), &mut unknown);
        assert_eq!(unknown.partition, -1);
    }
}

#[cfg(test)]
mod dead_leader_tests {
    use super::{Producer, Record};
    use crate::error::{Error, KafkaCode};
    use crate::test_cluster::{Cluster, METADATA, PRODUCE, TOPIC};

    #[test]
    fn next_send_refreshes_metadata_after_leader_dies() {
        let cluster = Cluster::start(2, &[2]);
        let record = Record::from_value(TOPIC, "x");
        let mut producer = Producer::from_hosts(cluster.host(1)).create().unwrap();
        producer.send(&record).unwrap();

        {
            let mut state = cluster.state();
            state.stop(2);
            state.set_leaders(&[1]);
            state.requests.clear();
        }
        // The broker may have stored the record, so it must not be sent again.
        assert!(matches!(producer.send(&record), Err(Error::Io(_))));
        assert_eq!(cluster.state().requests(PRODUCE), 0);
        assert_eq!(cluster.state().requests(METADATA), 0);

        producer.send(&record).unwrap();
        producer.send(&record).unwrap();
        assert_eq!(cluster.state().requests(PRODUCE), 2);
        assert_eq!(cluster.state().requests(METADATA), 1);
    }

    #[test]
    fn failed_metadata_refresh_is_repeated_on_next_send() {
        let cluster = Cluster::start(2, &[2]);
        let record = Record::from_value(TOPIC, "x");
        let mut producer = Producer::from_hosts(cluster.host(1)).create().unwrap();

        {
            let mut state = cluster.state();
            state.stop(2);
            for broker in [1, 2] {
                state
                    .metadata_errors
                    .insert(broker, KafkaCode::BrokerNotAvailable);
            }
        }
        assert!(matches!(producer.send(&record), Err(Error::Io(_))));
        assert!(matches!(producer.send(&record), Err(Error::Io(_))));

        // The same leader comes back: no metadata is necessary to reach it.
        cluster.state().restart(2);
        producer.send(&record).unwrap();

        {
            let mut state = cluster.state();
            state.metadata_errors.clear();
            state.requests.clear();
        }
        producer.send(&record).unwrap();
        producer.send(&record).unwrap();
        assert_eq!(cluster.state().requests(METADATA), 1);
    }
}

#[cfg(test)]
mod retry_results_tests {
    use super::{Producer, Record};
    use crate::error::{Error, KafkaCode};
    use crate::test_cluster::{Cluster, METADATA, PRODUCE, TOPIC};

    type Results = Vec<(i32, Result<i64, KafkaCode>)>;

    fn producer(cluster: &Cluster) -> Producer {
        Producer::from_hosts(cluster.host(1)).create().unwrap()
    }

    fn send_all(producer: &mut Producer, records: &[Record<'_, (), &str>]) -> Results {
        let mut results: Results = producer
            .send_all(records)
            .unwrap()
            .iter()
            .flat_map(|c| &c.partition_confirms)
            .map(|pc| (pc.partition, pc.offset))
            .collect();
        results.sort_by_key(|&(partition, _)| partition);
        results
    }

    fn pinned() -> [Record<'static, (), &'static str>; 2] {
        [0, 1].map(|p| Record::from_value(TOPIC, "x").with_partition(p))
    }

    fn keyless() -> [Record<'static, (), &'static str>; 2] {
        [0, 1].map(|_| Record::from_value(TOPIC, "x"))
    }

    #[test]
    fn keeps_results_when_metadata_refresh_fails() {
        let cluster = Cluster::start(3, &[1, 2]);
        let mut producer = producer(&cluster);
        {
            let mut state = cluster.state();
            state.set_leaders(&[1, 3]);
            for broker in [1, 2, 3] {
                state
                    .metadata_errors
                    .insert(broker, KafkaCode::BrokerNotAvailable);
            }
        }
        assert_eq!(
            send_all(&mut producer, &pinned()),
            [(0, Ok(0)), (1, Err(KafkaCode::NotLeaderForPartition))]
        );

        // The next send must refresh the metadata before it sends anything,
        // because the old leader can be dead now.
        {
            let mut state = cluster.state();
            state.metadata_errors.clear();
            state.stop(2);
        }
        assert_eq!(send_all(&mut producer, &pinned()), [(0, Ok(1)), (1, Ok(0))]);
    }

    #[test]
    fn next_send_refreshes_metadata_when_leader_moves_again_during_retry() {
        let cluster = Cluster::start(3, &[1, 1]);
        let mut producer = producer(&cluster);
        {
            let mut state = cluster.state();
            state.set_leaders(&[1, 2]);
            state
                .produce_results
                .insert(1, [Some(KafkaCode::NotLeaderForPartition)].into());
        }
        assert_eq!(
            send_all(&mut producer, &pinned()),
            [(0, Ok(0)), (1, Err(KafkaCode::NotLeaderForPartition))]
        );

        {
            let mut state = cluster.state();
            state.set_leaders(&[1, 3]);
            state.stop(2);
        }
        assert_eq!(send_all(&mut producer, &pinned()), [(0, Ok(1)), (1, Ok(0))]);
    }

    #[test]
    fn keeps_results_when_a_partition_has_no_leader() {
        let cluster = Cluster::start(1, &[1, 1]);
        let mut producer = producer(&cluster);
        cluster.state().set_leaders(&[1, -1]);
        assert_eq!(
            send_all(&mut producer, &pinned()),
            [(0, Ok(0)), (1, Err(KafkaCode::LeaderNotAvailable))]
        );
    }

    #[test]
    fn keeps_results_when_retry_fails_with_io_error() {
        let cluster = Cluster::start(2, &[1, 1]);
        let mut producer = producer(&cluster);
        {
            let mut state = cluster.state();
            state.set_leaders(&[1, 2]);
            state.stop(2);
        }
        assert_eq!(
            send_all(&mut producer, &pinned()),
            [(0, Ok(0)), (1, Err(KafkaCode::NetworkException))]
        );

        // The I/O error still causes a metadata refresh at the next send.
        {
            let mut state = cluster.state();
            state.set_leaders(&[1, 1]);
            state.requests.clear();
        }
        assert_eq!(send_all(&mut producer, &pinned()), [(0, Ok(1)), (1, Ok(0))]);
        assert_eq!(cluster.state().requests(METADATA), 1);
    }

    #[test]
    fn returns_io_error_of_retry_when_there_are_no_other_results() {
        let cluster = Cluster::start(2, &[1]);
        let mut producer = producer(&cluster);
        {
            let mut state = cluster.state();
            state.set_leaders(&[2]);
            state.stop(2);
        }
        let result = producer.send(&Record::from_value(TOPIC, "x"));
        assert!(matches!(result, Err(Error::Io(_))));
    }

    #[test]
    fn moved_record_does_not_hide_error_of_its_new_partition() {
        let cluster = Cluster::start(1, &[1, 1]);
        let mut producer = producer(&cluster);
        {
            let mut state = cluster.state();
            state.set_leaders(&[1, -1]);
            state
                .produce_results
                .insert(0, [Some(KafkaCode::InvalidTimestamp)].into());
        }
        // The record of partition 1 moves to partition 0 and is stored there.
        assert_eq!(
            send_all(&mut producer, &keyless()),
            [(0, Err(KafkaCode::InvalidTimestamp))]
        );
        assert_eq!(cluster.state().logs[0].len(), 1);
    }

    #[test]
    fn failed_moved_record_does_not_hide_success_of_its_new_partition() {
        let cluster = Cluster::start(1, &[1, 1]);
        let mut producer = producer(&cluster);
        {
            let mut state = cluster.state();
            state.set_leaders(&[1, -1]);
            state
                .produce_results
                .insert(0, [None, Some(KafkaCode::MessageSizeTooLarge)].into());
        }
        assert_eq!(
            send_all(&mut producer, &keyless()),
            [(0, Ok(0)), (1, Err(KafkaCode::MessageSizeTooLarge))]
        );
    }

    #[test]
    fn returns_error_when_the_only_partition_has_no_leader() {
        let cluster = Cluster::start(1, &[1]);
        let mut producer = producer(&cluster);
        cluster.state().set_leaders(&[-1]);
        assert!(matches!(
            producer.send_all(&[Record::from_value(TOPIC, "x").with_partition(0)]),
            Err(Error::Kafka(KafkaCode::LeaderNotAvailable))
        ));
    }

    #[test]
    fn stored_moved_record_does_not_hide_failed_record_of_its_old_partition() {
        let cluster = Cluster::start(1, &[1, 1]);
        let mut producer = producer(&cluster);
        cluster.state().set_leaders(&[1, -1]);
        let [first, second] = keyless();
        let [_, pinned] = pinned();
        // Partition 1 gets `second`, which can move, and `pinned`, which cannot.
        assert_eq!(
            send_all(&mut producer, &[first, second, pinned]),
            [(0, Ok(1)), (1, Err(KafkaCode::LeaderNotAvailable))]
        );
    }

    #[test]
    fn reports_failure_when_records_move_to_different_partitions() {
        for failing in [0, 1] {
            let cluster = Cluster::start(1, &[-1, -1, 1]);
            let mut producer = producer(&cluster);
            {
                let mut state = cluster.state();
                state.set_leaders(&[1, 1, -1]);
                state
                    .produce_results
                    .insert(failing, [Some(KafkaCode::InvalidTimestamp)].into());
            }
            // Both records move from partition 2, one of them is stored.
            assert_eq!(
                send_all(&mut producer, &keyless()),
                [(1 - failing, Ok(0)), (2, Err(KafkaCode::InvalidTimestamp))]
            );
        }
    }

    #[test]
    fn send_returns_error_of_moved_record() {
        let cluster = Cluster::start(1, &[1, 1]);
        let mut producer = producer(&cluster);
        let record = Record::from_value(TOPIC, "x");
        producer.send(&record).unwrap(); // the next one goes to partition 1
        {
            let mut state = cluster.state();
            state.set_leaders(&[1, -1]);
            state
                .produce_results
                .insert(0, [Some(KafkaCode::MessageSizeTooLarge)].into());
        }
        assert!(matches!(
            producer.send(&record),
            Err(Error::Kafka(KafkaCode::MessageSizeTooLarge))
        ));
    }

    #[test]
    fn reports_leader_not_available_for_partition_without_leader() {
        let cluster = Cluster::start(1, &[-1]);
        for record in [
            Record::from_value(TOPIC, "x"),
            Record::from_value(TOPIC, "x").with_partition(0),
        ] {
            assert!(matches!(
                producer(&cluster).send(&record),
                Err(Error::Kafka(KafkaCode::LeaderNotAvailable))
            ));
        }
        assert_eq!(cluster.state().requests(PRODUCE), 0);
    }
}
