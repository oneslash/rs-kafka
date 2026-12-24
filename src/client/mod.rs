//! Kafka Client - A mid-level abstraction for a kafka cluster
//! allowing building higher level constructs.
//!
//! The entry point into this module is `KafkaClient` obtained by a
//! call to `KafkaClient::new()`.

use std::collections::hash_map::{self, HashMap};
use std::thread;
use std::time::{Duration, Instant};

use tracing::debug;

// pub re-export
pub use crate::compression::Compression;
pub use crate::utils::{
    Header, PartitionOffset, TimestampType, TimestampedPartitionOffset, TopicId,
};

#[cfg(feature = "producer_timestamp")]
#[allow(deprecated)]
pub use crate::protocol::produce::ProducerTimestamp;

#[cfg(any(feature = "rustls", feature = "openssl"))]
pub use self::tls::{SecurityConfig, TlsBackend, TlsConnector, TlsConnectorBuilder};

use crate::error::{Error, KafkaCode, Result};
use crate::protocol;

pub mod metadata;
mod network;
mod state;
#[cfg(any(feature = "rustls", feature = "openssl"))]
mod tls;

pub mod sasl;

pub use self::sasl::{SaslConfig, SaslPlainConfig};

// ~ re-export (only) certain types from the protocol::fetch module as
// 'client::fetch'.
pub mod fetch {
    //! A representation of fetched messages from Kafka.

    pub use crate::protocol::fetch::{Data, Message, Partition, Response, Topic};
    pub use crate::utils::{Header, TimestampType};
}

const DEFAULT_CONNECTION_RW_TIMEOUT: Duration = Duration::from_secs(120);

/// The default value for `KafkaClient::set_compression(..)`
pub const DEFAULT_COMPRESSION: Compression = Compression::NONE;

/// The default value for `KafkaClient::set_fetch_max_wait_time(..)`
pub const DEFAULT_FETCH_MAX_WAIT_TIME_MILLIS: u64 = 100;

/// The default value for `KafkaClient::set_fetch_min_bytes(..)`
pub const DEFAULT_FETCH_MIN_BYTES: i32 = 4096;

/// The default value for `KafkaClient::set_fetch_max_bytes(..)`
pub const DEFAULT_FETCH_MAX_BYTES_PER_PARTITION: i32 = 32 * 1024;

/// The default value for `KafkaClient::set_fetch_crc_validation(..)`
pub const DEFAULT_FETCH_CRC_VALIDATION: bool = true;

/// The default value for `KafkaClient::set_max_decompressed_bytes(..)`
pub const DEFAULT_MAX_DECOMPRESSED_BYTES: usize = 64 * 1024 * 1024;

/// The default value for `KafkaClient::set_group_offset_storage(..)`
pub const DEFAULT_GROUP_OFFSET_STORAGE: Option<GroupOffsetStorage> = None;

/// The default value for `KafkaClient::set_retry_backoff_time(..)`
pub const DEFAULT_RETRY_BACKOFF_TIME_MILLIS: u64 = 100;

/// The default value for `KafkaClient::set_retry_max_attempts(..)`
// the default value: re-attempt a repeatable operation for
// approximetaly up to two minutes
pub const DEFAULT_RETRY_MAX_ATTEMPTS: u32 = 120_000 / DEFAULT_RETRY_BACKOFF_TIME_MILLIS as u32;

/// The default value for `KafkaClient::set_connection_idle_timeout(..)`
pub const DEFAULT_CONNECTION_IDLE_TIMEOUT_MILLIS: u64 = 540_000;

/// Client struct keeping track of brokers and topic metadata.
///
/// Implements methods described by the [Kafka Protocol](http://kafka.apache.org/protocol.html).
///
/// You will have to load metadata before making any other request.
#[derive(Debug)]
pub struct KafkaClient {
    // ~ this kafka client configuration
    config: ClientConfig,

    // ~ a pool of re-usable connections to kafka brokers
    conn_pool: network::Connections,

    // ~ the current state of this client
    state: state::ClientState,
}

#[derive(Debug)]
struct ClientConfig {
    client_id: String,
    hosts: Vec<String>,
    // ~ compression to use when sending messages
    compression: Compression,
    // ~ these are the defaults when fetching messages for details
    // refer to the kafka wire protocol
    fetch_max_wait_time: i32,
    fetch_min_bytes: i32,
    fetch_max_bytes_per_partition: i32,
    fetch_crc_validation: bool,
    max_decompressed_bytes: usize,
    offset_storage: Option<GroupOffsetStorage>,
    // ~ the duration to wait before retrying a failed
    // operation like refreshing group coordinators; this avoids
    // operation retries in a tight loop.
    retry_backoff_time: Duration,
    // ~ the number of repeated retry attempts; prevents endless
    // repetition of a retry attempt
    retry_max_attempts: u32,
    // ~ legacy producer timestamp option (kept only for deprecated getter/setter compatibility)
    #[cfg(feature = "producer_timestamp")]
    #[allow(deprecated)]
    producer_timestamp: Option<ProducerTimestamp>,
}

// --------------------------------------------------------------------

/// Possible values when querying a topic's offset.
/// See `KafkaClient::fetch_offsets`.
#[derive(Debug, Copy, Clone)]
pub enum FetchOffset {
    /// Receive the earliest available offset.
    Earliest,
    /// Receive the latest offset.
    Latest,
    /// Used to ask for all messages before a certain time (ms); unix
    /// timestamp in milliseconds.
    /// See [Writing a Driver for Kafka](https://cwiki.apache.org/confluence/display/KAFKA/Writing+a+Driver+for+Kafka#WritingaDriverforKafka-Offsets)
    ByTime(i64),
}

impl FetchOffset {
    fn to_kafka_value(self) -> i64 {
        match self {
            FetchOffset::Earliest => -2,
            FetchOffset::Latest => -1,
            FetchOffset::ByTime(n) => n,
        }
    }
}

// --------------------------------------------------------------------

/// Defines the available storage types to utilize when fetching or
/// committing group offsets. See also `KafkaClient::set_group_offset_storage`.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum GroupOffsetStorage {
    /// Kafka broker-managed offset storage (`__consumer_offsets`).
    Kafka,
}

/// Data point identifying a topic partition to fetch a group's offset
/// for.  See `KafkaClient::fetch_group_offsets`.
#[derive(Debug)]
pub struct FetchGroupOffset<'a> {
    /// The topic to fetch the group offset for
    pub topic: &'a str,
    /// The partition to fetch the group offset for
    pub partition: i32,
}

impl<'a> FetchGroupOffset<'a> {
    #[inline]
    #[must_use]
    pub fn new(topic: &'a str, partition: i32) -> Self {
        FetchGroupOffset { topic, partition }
    }
}

impl<'a> AsRef<FetchGroupOffset<'a>> for FetchGroupOffset<'a> {
    fn as_ref(&self) -> &Self {
        self
    }
}

// --------------------------------------------------------------------

/// Data point identifying a particular topic partition offset to be
/// committed.
/// See `KafkaClient::commit_offsets`.
#[derive(Debug)]
pub struct CommitOffset<'a> {
    /// The offset to be committed
    pub offset: i64,
    /// The topic to commit the offset for
    pub topic: &'a str,
    /// The partition to commit the offset for
    pub partition: i32,
}

impl<'a> CommitOffset<'a> {
    #[must_use]
    pub fn new(topic: &'a str, partition: i32, offset: i64) -> Self {
        CommitOffset {
            offset,
            topic,
            partition,
        }
    }
}

impl<'a> AsRef<CommitOffset<'a>> for CommitOffset<'a> {
    fn as_ref(&self) -> &Self {
        self
    }
}

// --------------------------------------------------------------------

/// Possible choices on acknowledgement requirements when
/// producing/sending messages to Kafka. See
/// `KafkaClient::produce_messages`.
#[derive(Debug, Copy, Clone)]
pub enum RequiredAcks {
    /// Indicates to the receiving Kafka broker not to acknowledge
    /// messages sent to it at all. Sending messages with this
    /// acknowledgement requirement translates into a fire-and-forget
    /// scenario which - of course - is very fast but not reliable.
    None = 0,
    /// Requires the receiving Kafka broker to wait until the sent
    /// messages are written to local disk.  Such messages can be
    /// regarded as acknowledged by one broker in the cluster.
    One = 1,
    /// Requires the sent messages to be acknowledged by all in-sync
    /// replicas of the targeted topic partitions.
    All = -1,
}

// --------------------------------------------------------------------

/// Message data to be sent/produced to a particular topic partition.
/// See `KafkaClient::produce_messages` and `Producer::send`.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct ProduceMessage<'a, 'b> {
    /// The "key" data of this message.
    pub key: Option<&'b [u8]>,

    /// The "value" data of this message.
    pub value: Option<&'b [u8]>,

    /// The topic to produce this message to.
    pub topic: &'a str,

    /// The partition (of the corresponding topic) to produce this
    /// message to.
    pub partition: i32,

    /// Optional record timestamp in milliseconds since the Unix epoch.
    ///
    /// When `None`, the client assigns the current wall-clock time. Negative
    /// timestamps are rejected with [`KafkaCode::InvalidTimestamp`].
    pub timestamp: Option<i64>,

    /// Record headers to attach to this message (preserving order and duplicates).
    pub headers: &'b [Header<'b>],
}

impl<'a, 'b> AsRef<ProduceMessage<'a, 'b>> for ProduceMessage<'a, 'b> {
    fn as_ref(&self) -> &Self {
        self
    }
}

impl<'a, 'b> ProduceMessage<'a, 'b> {
    /// A convenient constructor method to create a new produce
    /// message with key, value, topic, and partition specified.
    #[must_use]
    pub fn new(
        topic: &'a str,
        partition: i32,
        key: Option<&'b [u8]>,
        value: Option<&'b [u8]>,
    ) -> Self {
        ProduceMessage {
            key,
            value,
            topic,
            partition,
            timestamp: None,
            headers: &[],
        }
    }

    /// Sets the record timestamp in milliseconds since the Unix epoch.
    #[inline]
    #[must_use]
    pub fn with_timestamp(mut self, timestamp_ms: i64) -> Self {
        self.timestamp = Some(timestamp_ms);
        self
    }

    /// Sets the record headers to attach to this message.
    #[inline]
    #[must_use]
    pub fn with_headers(mut self, headers: &'b [Header<'b>]) -> Self {
        self.headers = headers;
        self
    }
}

// --------------------------------------------------------------------

/// Partition related request data for fetching messages.
/// See `KafkaClient::fetch_messages`.
#[derive(Debug)]
pub struct FetchPartition<'a> {
    /// The topic to fetch messages from.
    pub topic: &'a str,

    /// The offset as of which to fetch messages.
    pub offset: i64,

    /// The partition to fetch messasges from.
    pub partition: i32,

    /// Specifies the max. amount of data to fetch (for this
    /// partition.)  This implicitly defines the biggest message the
    /// client can accept.  If this value is too small, no messages
    /// can be delivered.  Setting this size should be in sync with
    /// the producers to the partition.
    ///
    /// Zero or negative values are treated as "unspecified".
    pub max_bytes: i32,
}

impl<'a> FetchPartition<'a> {
    /// Creates a new "fetch messages" request structure with an
    /// unspecified `max_bytes`.
    #[must_use]
    pub fn new(topic: &'a str, partition: i32, offset: i64) -> Self {
        FetchPartition {
            topic,
            partition,
            offset,
            max_bytes: -1,
        }
    }

    /// Sets the `max_bytes` value for the "fetch messages" request.
    #[must_use]
    pub fn with_max_bytes(mut self, max_bytes: i32) -> Self {
        self.max_bytes = max_bytes;
        self
    }
}

impl<'a> AsRef<FetchPartition<'a>> for FetchPartition<'a> {
    fn as_ref(&self) -> &Self {
        self
    }
}

/// A confirmation of messages sent back by the Kafka broker
/// to confirm delivery of producer messages.
#[derive(Debug)]
pub struct ProduceConfirm {
    /// The topic the messages were sent to.
    pub topic: String,

    /// The list of individual confirmations for each offset and partition.
    pub partition_confirms: Vec<ProducePartitionConfirm>,
}

/// A confirmation of messages sent back by the Kafka broker
/// to confirm delivery of producer messages for a particular topic.
#[derive(Debug)]
pub struct ProducePartitionConfirm {
    /// The offset assigned to the first message in the message set appended
    /// to this partition, or an error if one occurred.
    pub offset: std::result::Result<i64, KafkaCode>,

    /// The partition to which the message(s) were appended.
    pub partition: i32,
}

// --------------------------------------------------------------------

impl KafkaClient {
    /// Creates a new instance of `KafkaClient`. Before being able to
    /// successfully use the new client, you'll have to load metadata.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// let mut client = kafkang::client::KafkaClient::new(vec!["localhost:9092".to_owned()]);
    /// client.load_metadata_all().unwrap();
    /// ```
    #[must_use]
    pub fn new(hosts: Vec<String>) -> KafkaClient {
        KafkaClient {
            config: ClientConfig {
                client_id: String::new(),
                hosts,
                compression: DEFAULT_COMPRESSION,
                fetch_max_wait_time: protocol::to_millis_i32(Duration::from_millis(
                    DEFAULT_FETCH_MAX_WAIT_TIME_MILLIS,
                ))
                .expect("invalid default-fetch-max-time-millis"),
                fetch_min_bytes: DEFAULT_FETCH_MIN_BYTES,
                fetch_max_bytes_per_partition: DEFAULT_FETCH_MAX_BYTES_PER_PARTITION,
                fetch_crc_validation: DEFAULT_FETCH_CRC_VALIDATION,
                max_decompressed_bytes: DEFAULT_MAX_DECOMPRESSED_BYTES,
                offset_storage: DEFAULT_GROUP_OFFSET_STORAGE,
                retry_backoff_time: Duration::from_millis(DEFAULT_RETRY_BACKOFF_TIME_MILLIS),
                retry_max_attempts: DEFAULT_RETRY_MAX_ATTEMPTS,
                #[cfg(feature = "producer_timestamp")]
                producer_timestamp: None,
            },
            conn_pool: network::Connections::new(
                String::new(),
                Some(DEFAULT_CONNECTION_RW_TIMEOUT),
                Duration::from_millis(DEFAULT_CONNECTION_IDLE_TIMEOUT_MILLIS),
            ),
            state: state::ClientState::new(),
        }
    }

    /// Creates a new secure instance of `KafkaClient`. Before being able to
    /// successfully use the new client, you'll have to load metadata.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use kafkang::client::{KafkaClient, SecurityConfig, TlsConnector};
    ///
    /// fn main() {
    ///     // Default TLS connector:
    ///     // - uses `rustls` by default (or `openssl` when built with only the `openssl` feature)
    ///     // - trusts system/default root CAs (with a `webpki-roots` fallback on `rustls`)
    ///     let connector = TlsConnector::default();
    ///
    ///     // For private CAs, append a PEM bundle:
    ///     // let connector = TlsConnector::builder()
    ///     //     .add_ca_certs_pem_file("ca.crt.pem")
    ///     //     .unwrap()
    ///     //     .build()
    ///     //     .unwrap();
    ///
    ///     let mut client = KafkaClient::new_secure(
    ///         vec!["localhost:9094".to_owned()],
    ///         SecurityConfig::new(connector),
    ///     );
    ///     client.load_metadata_all().unwrap();
    /// }
    /// ```
    /// See also `SecurityConfig#with_hostname_verification` to disable hostname verification.
    ///
    /// See also `KafkaClient::load_metadata_all` and
    /// `KafkaClient::load_metadata` methods, and
    /// [Kafka's documentation](https://kafka.apache.org/documentation.html#security_ssl).
    #[cfg(any(feature = "rustls", feature = "openssl"))]
    #[must_use]
    pub fn new_secure(hosts: Vec<String>, security: SecurityConfig) -> KafkaClient {
        KafkaClient {
            config: ClientConfig {
                client_id: String::new(),
                hosts,
                compression: DEFAULT_COMPRESSION,
                fetch_max_wait_time: protocol::to_millis_i32(Duration::from_millis(
                    DEFAULT_FETCH_MAX_WAIT_TIME_MILLIS,
                ))
                .expect("invalid default-fetch-max-time-millis"),
                fetch_min_bytes: DEFAULT_FETCH_MIN_BYTES,
                fetch_max_bytes_per_partition: DEFAULT_FETCH_MAX_BYTES_PER_PARTITION,
                fetch_crc_validation: DEFAULT_FETCH_CRC_VALIDATION,
                max_decompressed_bytes: DEFAULT_MAX_DECOMPRESSED_BYTES,
                offset_storage: DEFAULT_GROUP_OFFSET_STORAGE,
                retry_backoff_time: Duration::from_millis(DEFAULT_RETRY_BACKOFF_TIME_MILLIS),
                retry_max_attempts: DEFAULT_RETRY_MAX_ATTEMPTS,
                #[cfg(feature = "producer_timestamp")]
                producer_timestamp: None,
            },
            conn_pool: network::Connections::new_with_security(
                String::new(),
                Some(DEFAULT_CONNECTION_RW_TIMEOUT),
                Duration::from_millis(DEFAULT_CONNECTION_IDLE_TIMEOUT_MILLIS),
                Some(security),
            ),
            state: state::ClientState::new(),
        }
    }

    /// Exposes the hosts used for discovery of the target kafka
    /// cluster.  This set of hosts corresponds to the values supplied
    /// to `KafkaClient::new`.
    #[inline]
    #[must_use]
    pub fn hosts(&self) -> &[String] {
        &self.config.hosts
    }

    /// Sets the `client_id` to be sent along every request to the
    /// remote Kafka brokers.  By default, this value is the empty
    /// string.
    ///
    /// Kafka brokers write out this client id to their
    /// request/response trace log - if configured appropriately.
    pub fn set_client_id(&mut self, client_id: String) {
        self.conn_pool.set_client_id(client_id.clone());
        self.config.client_id = client_id;
    }

    /// Sets SASL authentication to use when establishing new broker connections.
    ///
    /// Setting/changing this clears the connection pool so existing connections are dropped and
    /// will be re-established (and re-authenticated) on next use.
    ///
    /// Note: SASL provides authentication, not encryption. In production, combine SASL/PLAIN
    /// with TLS (`KafkaClient::new_secure`) to protect credentials in transit.
    pub fn set_sasl_config(&mut self, sasl: Option<SaslConfig>) {
        self.conn_pool.set_sasl_config(sasl);
    }

    /// Retrieves the current `KafkaClient::set_client_id` setting.
    #[must_use]
    pub fn client_id(&self) -> &str {
        &self.config.client_id
    }

    /// Sets the compression algorithm to use when sending out messages.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use kafkang::client::{Compression, KafkaClient};
    ///
    /// let mut client = KafkaClient::new(vec!["localhost:9092".to_owned()]);
    /// client.load_metadata_all().unwrap();
    /// client.set_compression(Compression::NONE);
    /// ```
    #[inline]
    pub fn set_compression(&mut self, compression: Compression) {
        self.config.compression = compression;
    }

    /// Retrieves the current `KafkaClient::set_compression` setting.
    #[inline]
    #[must_use]
    pub fn compression(&self) -> Compression {
        self.config.compression
    }

    /// Sets the maximum time in milliseconds to wait for insufficient
    /// data to become available when fetching messages.
    ///
    /// See also `KafkaClient::set_fetch_min_bytes(..)` and
    /// `KafkaClient::set_fetch_max_bytes_per_partition(..)`.
    #[inline]
    pub fn set_fetch_max_wait_time(&mut self, max_wait_time: Duration) -> Result<()> {
        self.config.fetch_max_wait_time = protocol::to_millis_i32(max_wait_time)?;
        Ok(())
    }

    /// Retrieves the current `KafkaClient::set_fetch_max_wait_time`
    /// setting.
    #[inline]
    #[must_use]
    pub fn fetch_max_wait_time(&self) -> Duration {
        Duration::from_millis(self.config.fetch_max_wait_time as u64)
    }

    /// Sets the minimum number of bytes of available data to wait for
    /// as long as specified by `KafkaClient::set_fetch_max_wait_time`
    /// when fetching messages.
    ///
    /// By setting higher values in combination with the timeout the
    /// consumer can tune for throughput and trade a little additional
    /// latency for reading only large chunks of data (e.g. setting
    /// `MaxWaitTime` to 100 ms and setting `MinBytes` to 64k would allow
    /// the server to wait up to 100ms to try to accumulate 64k of
    /// data before responding).
    ///
    /// # Example
    ///
    /// ```no_run
    /// use std::time::Duration;
    /// use kafkang::client::{KafkaClient, FetchPartition};
    ///
    /// let mut client = KafkaClient::new(vec!["localhost:9092".to_owned()]);
    /// client.load_metadata_all().unwrap();
    /// client.set_fetch_max_wait_time(Duration::from_millis(100));
    /// client.set_fetch_min_bytes(64 * 1024);
    /// let r = client.fetch_messages(&[FetchPartition::new("my-topic", 0, 0)]);
    /// ```
    ///
    /// See also `KafkaClient::set_fetch_max_wait_time(..)` and
    /// `KafkaClient::set_fetch_max_bytes_per_partition(..)`.
    #[inline]
    pub fn set_fetch_min_bytes(&mut self, min_bytes: i32) {
        self.config.fetch_min_bytes = min_bytes;
    }

    /// Retrieves the current `KafkaClient::set_fetch_min_bytes`
    /// setting.
    #[inline]
    #[must_use]
    pub fn fetch_min_bytes(&self) -> i32 {
        self.config.fetch_min_bytes
    }

    /// Sets the default maximum number of bytes to obtain from _a
    /// single kafka partition_ when fetching messages.
    ///
    /// This basically determines the maximum message size this client
    /// will be able to fetch.  If a topic partition contains a
    /// message larger than this specified number of bytes, the server
    /// will not deliver it.
    ///
    /// Note that this setting is related to a single partition.  The
    /// overall potential data size in a fetch messages response will
    /// thus be determined by the number of partitions in the fetch
    /// messages request times this "max bytes per partitions."
    ///
    /// This limit applies to the compressed bytes returned by the
    /// broker. To bound client-side expansion after fetch, see
    /// `KafkaClient::set_max_decompressed_bytes`.
    ///
    /// This client will use this setting by default for all queried
    /// partitions, however, `fetch_messages` does allow you to
    /// override this setting for a particular partition being
    /// queried.
    ///
    /// See also `KafkaClient::set_fetch_max_wait_time`,
    /// `KafkaClient::set_fetch_min_bytes`, and `KafkaClient::fetch_messages`.
    #[inline]
    pub fn set_fetch_max_bytes_per_partition(&mut self, max_bytes: i32) {
        self.config.fetch_max_bytes_per_partition = max_bytes;
    }

    /// Retrieves the current
    /// `KafkaClient::set_fetch_max_bytes_per_partition` setting.
    #[inline]
    #[must_use]
    pub fn fetch_max_bytes_per_partition(&self) -> i32 {
        self.config.fetch_max_bytes_per_partition
    }

    /// Specifies whether the to perform CRC validation on fetched
    /// messages.
    ///
    /// This ensures detection of on-the-wire or on-disk corruption to
    /// fetched messages.  This check adds some overhead, so it may be
    /// disabled in cases seeking extreme performance.
    #[inline]
    pub fn set_fetch_crc_validation(&mut self, validate_crc: bool) {
        self.config.fetch_crc_validation = validate_crc;
    }

    /// Retrieves the current `KafkaClient::set_fetch_crc_validation`
    /// setting.
    #[inline]
    #[must_use]
    pub fn fetch_crc_validation(&self) -> bool {
        self.config.fetch_crc_validation
    }

    /// Sets the per-partition client-side expansion limit (in bytes) enforced
    /// when decoding fetched record batches.
    ///
    /// This limit is enforced independently per fetched partition against:
    /// 1. Cumulative decompressed bytes across compressed record batches in the
    ///    partition response (note that `libzstd` additionally maintains its own
    ///    default `2^27`-byte / 128 MiB decoder window cap).
    /// 2. Cumulative materialized record header memory (`Header` structs plus
    ///    any owned lossy-UTF-8 header keys) across kept records in both
    ///    compressed and uncompressed batches.
    ///
    /// Exceeding either limit returns [`Error::DecompressionLimitExceeded`].
    /// This is a client-side safety limit applied after the broker has returned
    /// the partition bytes; it does not affect Kafka fetch request sizing (see
    /// [`KafkaClient::set_fetch_max_bytes_per_partition`] for that).
    #[inline]
    pub fn set_max_decompressed_bytes(&mut self, max_decompressed_bytes: usize) {
        self.config.max_decompressed_bytes = max_decompressed_bytes;
    }

    /// Retrieves the current `KafkaClient::set_max_decompressed_bytes`
    /// setting.
    #[inline]
    #[must_use]
    pub fn max_decompressed_bytes(&self) -> usize {
        self.config.max_decompressed_bytes
    }

    /// Specifies whether group offset storage is enabled when fetching or
    /// committing group offsets.
    ///
    /// Set to `Some(GroupOffsetStorage::Kafka)` to store and retrieve offsets
    /// via Kafka brokers (`__consumer_offsets`), or `None` to disable group
    /// offset operations.
    ///
    /// See also `KafkaClient::fetch_group_offsets` and
    /// `KafkaClient::commit_offsets`.
    #[inline]
    pub fn set_group_offset_storage(&mut self, storage: Option<GroupOffsetStorage>) {
        self.config.offset_storage = storage;
    }

    /// Retrieves the current `KafkaClient::set_group_offset_storage`
    /// settings.
    #[must_use]
    pub fn group_offset_storage(&self) -> Option<GroupOffsetStorage> {
        self.config.offset_storage
    }

    /// Specifies the time to wait before retrying a failed,
    /// repeatable operation against Kafka.  This avoids retrying such
    /// operations in a tight loop.
    #[inline]
    pub fn set_retry_backoff_time(&mut self, time: Duration) {
        self.config.retry_backoff_time = time;
    }

    /// Retrieves the current `KafkaClient::set_retry_backoff_time`
    /// setting.
    #[must_use]
    pub fn retry_backoff_time(&self) -> Duration {
        self.config.retry_backoff_time
    }

    /// Specifies the upper limit of retry attempts for failed,
    /// repeatable operations against kafka.  This avoids retrying
    /// them forever.
    #[inline]
    pub fn set_retry_max_attempts(&mut self, attempts: u32) {
        self.config.retry_max_attempts = attempts;
    }

    /// Retrieves the current `KafkaClient::set_retry_max_attempts`
    /// setting.
    #[inline]
    #[must_use]
    pub fn retry_max_attempts(&self) -> u32 {
        self.config.retry_max_attempts
    }

    /// Specifies the timeout after which idle connections will
    /// transparently be closed/re-established by `KafkaClient`.
    ///
    /// To be effective this value must be smaller than the [remote
    /// broker's `connections.max.idle.ms`
    /// setting](https://kafka.apache.org/documentation.html#brokerconfigs).
    #[inline]
    pub fn set_connection_idle_timeout(&mut self, timeout: Duration) {
        self.conn_pool.set_idle_timeout(timeout);
    }

    /// Retrieves the current
    /// `KafkaClient::set_connection_idle_timeout` setting.
    #[inline]
    #[must_use]
    pub fn connection_idle_timeout(&self) -> Duration {
        self.conn_pool.idle_timeout()
    }

    #[cfg(feature = "producer_timestamp")]
    #[deprecated(
        since = "0.6.0",
        note = "Kafka brokers assign LogAppendTime via topic config `message.timestamp.type`; outgoing v2 batches are always encoded as CreateTime. Use `ProduceMessage::with_timestamp` for per-record timestamps."
    )]
    #[allow(deprecated)]
    /// Sets the legacy batch timestamp attribute option (ignored on wire; outgoing
    /// v2 batches always use `CreateTime`).
    ///
    /// # Example
    ///
    /// ```no_run
    /// # #[allow(deprecated)]
    /// # fn example() {
    /// use kafkang::client::{KafkaClient, ProducerTimestamp};
    ///
    /// let mut client = KafkaClient::new(vec!["localhost:9092".to_owned()]);
    /// client.load_metadata_all().unwrap();
    /// client.set_producer_timestamp(Some(ProducerTimestamp::CreateTime));
    /// # }
    /// ```
    #[inline]
    pub fn set_producer_timestamp(&mut self, producer_timestamp: Option<ProducerTimestamp>) {
        self.config.producer_timestamp = producer_timestamp;
    }

    #[cfg(feature = "producer_timestamp")]
    #[deprecated(
        since = "0.6.0",
        note = "Kafka brokers assign LogAppendTime via topic config `message.timestamp.type`; use `ProduceMessage::with_timestamp` for per-record timestamps."
    )]
    #[allow(deprecated)]
    /// Retrieves the current `KafkaClient::producer_timestamp` setting.
    #[inline]
    #[must_use]
    pub fn producer_timestamp(&self) -> Option<ProducerTimestamp> {
        self.config.producer_timestamp
    }

    /// Provides a view onto the currently loaded metadata of known .
    ///
    /// # Examples
    /// ```no_run
    /// use kafkang::client::KafkaClient;
    /// use kafkang::client::metadata::Broker;
    ///
    /// let mut client = KafkaClient::new(vec!["localhost:9092".to_owned()]);
    /// client.load_metadata_all().unwrap();
    /// for topic in client.topics() {
    ///   for partition in topic.partitions() {
    ///     println!("{} #{} => {}", topic.name(), partition.id(),
    ///              partition.leader()
    ///                       .map(Broker::host)
    ///                       .unwrap_or("no-leader!"));
    ///   }
    /// }
    /// ```
    #[inline]
    #[must_use]
    pub fn topics(&self) -> metadata::Topics<'_> {
        metadata::Topics::new(self)
    }

    /// Returns the cluster ID advertised by the brokers in the latest metadata response.
    #[inline]
    #[must_use]
    pub fn cluster_id(&self) -> Option<&str> {
        self.state.cluster_id()
    }

    /// Resets and loads metadata for all topics from the underlying
    /// brokers.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// let mut client = kafkang::client::KafkaClient::new(vec!["localhost:9092".to_owned()]);
    /// client.load_metadata_all().unwrap();
    /// for topic in client.topics().names() {
    ///   println!("topic: {}", topic);
    /// }
    /// ```
    ///
    /// Returns the metadata for all loaded topics underlying this
    /// client.
    #[inline]
    pub fn load_metadata_all(&mut self) -> Result<()> {
        let resp = self.fetch_metadata_with_auto_create::<&str>(&[], false)?;
        let mut next = state::ClientState::new();
        next.update_metadata(resp)?;
        self.state = next;
        Ok(())
    }

    /// Reloads metadata for a list of supplied topics.
    ///
    /// Note: if any of the specified topics does not exist yet on the
    /// underlying brokers and these have the [configuration for "auto
    /// create topics"
    /// enabled](https://kafka.apache.org/documentation.html#configuration),
    /// the remote kafka instance will create the yet missing topics
    /// on the fly as a result of explicitly loading their metadata.
    /// This is in contrast to other methods of this `KafkaClient`
    /// which will silently filter out requests to
    /// not-yet-loaded/not-yet-known topics and, thus, not cause
    /// topics to be automatically created.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// let mut client = kafkang::client::KafkaClient::new(vec!["localhost:9092".to_owned()]);
    /// let _ = client.load_metadata(&["my-topic"]).unwrap();
    /// ```
    ///
    /// Returns the metadata for _all_ loaded topics underlying this
    /// client (this might be more topics than specified right to this
    /// method call.)
    #[inline]
    pub fn load_metadata<T: AsRef<str>>(&mut self, topics: &[T]) -> Result<()> {
        let resp = self.fetch_metadata_with_auto_create(topics, !topics.is_empty())?;
        self.state.update_metadata(resp)?;
        Ok(())
    }

    pub(crate) fn load_metadata_no_auto_create<T: AsRef<str>>(
        &mut self,
        topics: &[T],
    ) -> Result<()> {
        let resp = self.fetch_metadata_with_auto_create(topics, false)?;
        self.state.update_metadata(resp)?;
        Ok(())
    }

    /// Clears metadata stored in the client.  You must load metadata
    /// after this call if you want to use the client.
    #[inline]
    pub fn reset_metadata(&mut self) {
        self.state.clear_metadata();
    }

    /// Fetches metadata about the specified topics from the configured
    /// bootstrap hosts and any already discovered cluster brokers.
    fn fetch_metadata_with_auto_create<T: AsRef<str>>(
        &mut self,
        topics: &[T],
        allow_auto_topic_creation: bool,
    ) -> Result<protocol::MetadataResponse> {
        __fetch_metadata_with_auto_create(
            topics,
            allow_auto_topic_creation,
            &self.state,
            &mut self.conn_pool,
            &self.config,
        )
    }

    /// Fetch offsets for a list of topics
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use kafkang::client::KafkaClient;
    ///
    /// let mut client = KafkaClient::new(vec!["localhost:9092".to_owned()]);
    /// client.load_metadata_all().unwrap();
    /// let topics: Vec<String> = client.topics().names().map(ToOwned::to_owned).collect();
    /// let offsets = client.fetch_offsets(&topics, kafkang::client::FetchOffset::Latest).unwrap();
    /// ```
    ///
    /// Returns a mapping of topic name to `PartitionOffset`s for each
    /// currently available partition of the corresponding topic.
    pub fn fetch_offsets<T: AsRef<str>>(
        &mut self,
        topics: &[T],
        offset: FetchOffset,
    ) -> Result<HashMap<String, Vec<PartitionOffset>>> {
        let res = self.list_offsets(topics, offset)?;
        Ok(res
            .into_iter()
            .map(|(topic, offs)| {
                (
                    topic,
                    offs.into_iter()
                        .map(|o| PartitionOffset {
                            partition: o.partition,
                            offset: o.offset,
                        })
                        .collect(),
                )
            })
            .collect())
    }

    /// Fetch offsets for a list of topics
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use kafkang::client::{FetchOffset, KafkaClient};
    ///
    /// let mut client = KafkaClient::new(vec!["localhost:9092".to_owned()]);
    /// client.load_metadata_all().unwrap();
    /// let topics = vec!["test-topic".to_string()];
    /// let offsets = client.list_offsets(&topics, FetchOffset::ByTime(1698425676797));
    /// ```
    ///
    /// Returns a mapping of topic name to `TimestampedPartitionOffset`s.
    /// Each entry in the vector represents the timestamp, and the corresponding offset,
    /// that Kafka finds to be the first message with timestamp *later* than the passed in
    /// FetchOffset parameter.
    /// example: Ok({"test-topic": [TimestampedPartitionOffset { offset: 20, partition: 0, time: 1698425676798 } ]
    /// Note that the message might not be exactly at the given timestamp.
    pub fn list_offsets<T: AsRef<str>>(
        &mut self,
        topics: &[T],
        offset: FetchOffset,
    ) -> Result<HashMap<String, Vec<TimestampedPartitionOffset>>> {
        let mut partitions = Vec::new();
        for topic in topics {
            let topic = topic.as_ref();
            if let Some(ps) = self.state.partitions_for(topic) {
                partitions.extend(
                    ps.iter()
                        .filter(|(_, p)| p.broker(&self.state).is_some())
                        .map(|(id, _)| (topic, id)),
                );
            }
        }
        self.list_partition_offsets(&partitions, offset)
    }

    /// Like `list_offsets` but only for the given partitions. Fails if one of
    /// them has no known leader.
    pub(crate) fn list_partition_offsets(
        &mut self,
        partitions: &[(&str, i32)],
        offset: FetchOffset,
    ) -> Result<HashMap<String, Vec<TimestampedPartitionOffset>>> {
        let time = offset.to_kafka_value();
        let timeout_ms = list_offsets_timeout_ms(self.conn_pool.rw_timeout());

        // Map topic and partition to the corresponding broker
        let mut reqs: HashMap<&str, protocol::ListOffsetsRequest<'_>> = HashMap::new();
        for &(topic, partition) in partitions {
            let host = self
                .state
                .leader_host(topic, partition)
                .map_err(Error::Kafka)?;
            reqs.entry(host)
                .or_insert_with(|| protocol::ListOffsetsRequest::new(timeout_ms))
                .add(topic, partition, time);
        }

        // Call each broker with the request formed earlier
        let now = Instant::now();
        let mut responses: HashMap<String, Vec<TimestampedPartitionOffset>> = HashMap::new();
        for (host, req) in reqs {
            let resp = self.conn_pool.send_receive(host, now, &req)?;
            for tp in resp.topics {
                let mut entry = responses.entry(tp.topic);
                let mut new_resp_offsets = None;
                let mut err = None;
                // Use an explicit scope here to allow insertion into a vacant entry
                // below
                {
                    let resp_offsets = match entry {
                        hash_map::Entry::Occupied(ref mut e) => e.get_mut(),
                        hash_map::Entry::Vacant(_) => {
                            new_resp_offsets = Some(Vec::new());
                            new_resp_offsets.as_mut().unwrap()
                        }
                    };
                    for p in tp.partitions {
                        let pto: TimestampedPartitionOffset = match p.to_offset() {
                            Ok(po) => po,
                            Err(code) => {
                                err = Some((p.partition, code));
                                break;
                            }
                        };
                        resp_offsets.push(pto);
                    }
                }
                if let Some((partition, code)) = err {
                    let topic = KafkaClient::get_key_from_entry(entry);
                    return Err(Error::TopicPartitionError {
                        topic_name: topic,
                        partition_id: partition,
                        error_code: code,
                    });
                }
                if let hash_map::Entry::Vacant(e) = entry {
                    // unwrap is ok because if it is Vacant, it would have
                    // been made into a Some above
                    e.insert(new_resp_offsets.unwrap());
                }
            }
        }
        Ok(responses)
    }

    /// Takes ownership back from the given HashMap Entry.
    fn get_key_from_entry<'a, K: 'a, V: 'a>(entry: hash_map::Entry<'a, K, V>) -> K {
        match entry {
            hash_map::Entry::Occupied(e) => e.remove_entry().0,
            hash_map::Entry::Vacant(e) => e.into_key(),
        }
    }

    /// Fetch offset for a single topic.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use kafkang::client::{KafkaClient, FetchOffset};
    ///
    /// let mut client = KafkaClient::new(vec!["localhost:9092".to_owned()]);
    /// client.load_metadata_all().unwrap();
    /// let offsets = client.fetch_topic_offsets("my-topic", FetchOffset::Latest).unwrap();
    /// ```
    ///
    /// Returns a vector of the offset data for each available partition.
    /// See also `KafkaClient::fetch_offsets`.
    pub fn fetch_topic_offsets<T: AsRef<str>>(
        &mut self,
        topic: T,
        offset: FetchOffset,
    ) -> Result<Vec<PartitionOffset>> {
        let topic = topic.as_ref();

        let mut m = self.fetch_offsets(&[topic], offset)?;
        let offs = m.remove(topic).unwrap_or_default();
        if offs.is_empty() {
            Err(Error::Kafka(KafkaCode::UnknownTopicOrPartition))
        } else {
            Ok(offs)
        }
    }

    /// Fetch messages from Kafka (multiple topic, partitions).
    ///
    /// It takes a vector specifying the topic partitions and their
    /// offsets as of which to fetch messages.  Additionally, the
    /// default "max fetch size per partition" can be explicitly
    /// overridden if it is "defined" - this is, if `max_bytes` is
    /// greater than zero.
    ///
    /// The result is exposed in a raw, complicated manner but allows
    /// for very efficient consumption possibilities. All of the data
    /// available through the returned fetch responses is bound to
    /// their lifetime as that data is merely a "view" into parts of
    /// the response structs.  If you need to keep individual messages
    /// for a longer time than the whole fetch responses, you'll need
    /// to make a copy of the message data.
    ///
    /// * This method transparently uncompresses messages (while Kafka
    ///   might sent them in compressed format.)
    ///
    /// * This method ensures to skip messages with a lower offset
    ///   than requested (while Kafka might for efficiency reasons sent
    ///   messages with a lower offset.)
    ///
    /// Note: before using this method consider using
    /// `kafkang::consumer::Consumer` instead which provides an easier
    /// to use API for the regular use-case of fetching messesage from
    /// Kafka.
    ///
    /// # Example
    ///
    /// This example demonstrates iterating all fetched messages from
    /// two topic partitions.  From one partition we allow Kafka to
    /// deliver to us the default number bytes as defined by
    /// `KafkaClient::set_fetch_max_bytes_per_partition`, from the
    /// other partition we allow Kafka to deliver up to 1MiB of
    /// messages.
    ///
    /// ```no_run
    /// use kafkang::client::{KafkaClient, FetchPartition};
    ///
    /// let mut client = KafkaClient::new(vec!["localhost:9092".to_owned()]);
    /// client.load_metadata_all().unwrap();
    /// let reqs = &[FetchPartition::new("my-topic", 0, 0),
    ///              FetchPartition::new("my-topic-2", 0, 0).with_max_bytes(1024*1024)];
    /// let resps = client.fetch_messages(reqs).unwrap();
    /// for resp in resps {
    ///   for t in resp.topics() {
    ///     for p in t.partitions() {
    ///       match p.data() {
    ///         Err(ref e) => {
    ///           println!("partition error: {}:{}: {}", t.topic(), p.partition(), e)
    ///         }
    ///         Ok(ref data) => {
    ///           println!("topic: {} / partition: {} / latest available message offset: {}",
    ///                    t.topic(), p.partition(), data.highwatermark_offset());
    ///           for msg in data.messages() {
    ///             println!("topic: {} / partition: {} / message.offset: {} / message.len: {}",
    ///                      t.topic(), p.partition(), msg.offset, msg.value.map_or(0, |v| v.len()));
    ///           }
    ///         }
    ///       }
    ///     }
    ///   }
    /// }
    /// ```
    /// See also `kafkang::consumer`.
    /// See also `KafkaClient::set_fetch_max_bytes_per_partition`.
    pub fn fetch_messages<'a, I, J>(&mut self, input: I) -> Result<Vec<fetch::Response>>
    where
        J: AsRef<FetchPartition<'a>>,
        I: IntoIterator<Item = J>,
    {
        let state = &self.state;
        let config = &self.config;

        // Map topic and partition to the corresponding broker
        let mut reqs: HashMap<&str, protocol::FetchRequest<'_, '_>> = HashMap::new();
        for inp in input {
            let inp = inp.as_ref();
            if let Some(broker) = state.find_broker(inp.topic, inp.partition) {
                let topic_id = state.topic_id(inp.topic);
                reqs.entry(broker)
                    .or_insert_with(|| {
                        protocol::FetchRequest::new(
                            config.fetch_max_wait_time,
                            config.fetch_min_bytes,
                            i32::MAX,
                            "",
                            config.fetch_crc_validation,
                            config.max_decompressed_bytes,
                        )
                    })
                    .add(
                        inp.topic,
                        topic_id,
                        inp.partition,
                        inp.offset,
                        if inp.max_bytes > 0 {
                            inp.max_bytes
                        } else {
                            config.fetch_max_bytes_per_partition
                        },
                    );
            }
        }

        __fetch_messages(&mut self.conn_pool, reqs)
    }

    /// Fetch messages from a single kafka partition.
    ///
    /// See `KafkaClient::fetch_messages`.
    pub fn fetch_messages_for_partition(
        &mut self,
        req: &FetchPartition<'_>,
    ) -> Result<Vec<fetch::Response>> {
        self.fetch_messages([req])
    }

    /// Send a message to Kafka
    ///
    /// `required_acks` - indicates how many acknowledgements the
    /// servers should receive before responding to the request
    ///
    /// `ack_timeout` - provides a maximum time in milliseconds the
    /// server can await the receipt of the number of acknowledgements
    /// in `required_acks`
    ///
    /// `input` - the set of `ProduceMessage`s to send
    ///
    /// Note: Unlike the higher-level `Producer` API, this method will
    /// *not* automatically determine the partition to deliver the
    /// message to.  It will strictly try to send the message to the
    /// specified partition.
    ///
    /// Note: Trying to send messages to non-existing topics or
    /// non-existing partitions will result in an error.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use std::time::Duration;
    /// use kafkang::client::{KafkaClient, ProduceMessage, RequiredAcks};
    ///
    /// let mut client = KafkaClient::new(vec!["localhost:9092".to_owned()]);
    /// client.load_metadata_all().unwrap();
    /// let req = vec![ProduceMessage::new("my-topic", 0, None, Some("a".as_bytes())),
    ///                ProduceMessage::new("my-topic-2", 0, None, Some("b".as_bytes()))];
    /// let resp = client.produce_messages(RequiredAcks::One, Duration::from_millis(100), req);
    /// println!("{:?}", resp);
    /// ```
    ///
    /// The return value will contain a vector of topic, partition,
    /// offset and error if any OR error:Error.
    // XXX rework signaling an error; note that we need to either return the
    // messages which kafka failed to accept or otherwise tell the client about them
    pub fn produce_messages<'a, 'b, I, J>(
        &mut self,
        acks: RequiredAcks,
        ack_timeout: Duration,
        messages: I,
    ) -> Result<Vec<ProduceConfirm>>
    where
        J: AsRef<ProduceMessage<'a, 'b>>,
        I: IntoIterator<Item = J>,
    {
        self.internal_produce_messages(acks as i16, protocol::to_millis_i32(ack_timeout)?, messages)
    }

    /// Commit offset for a topic partitions on behalf of a consumer group.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use kafkang::client::{KafkaClient, CommitOffset};
    ///
    /// let mut client = KafkaClient::new(vec!["localhost:9092".to_owned()]);
    /// client.load_metadata_all().unwrap();
    /// client.commit_offsets("my-group",
    ///     &[CommitOffset::new("my-topic", 0, 100),
    ///       CommitOffset::new("my-topic", 1, 99)])
    ///    .unwrap();
    /// ```
    ///
    /// In this example, we commit the offset 100 for the topic
    /// partition "my-topic:0" and 99 for the topic partition
    /// "my-topic:1".  Once successfully committed, these can then be
    /// retrieved using `fetch_group_offsets` even from another
    /// process or at much later point in time to resume comusing the
    /// topic partitions as of these offsets.
    pub fn commit_offsets<'a, J, I>(&mut self, group: &str, offsets: I) -> Result<()>
    where
        J: AsRef<CommitOffset<'a>>,
        I: IntoIterator<Item = J>,
    {
        self.internal_commit_offsets(group, offsets, true)
    }

    /// Like `commit_offsets`. Without `allow_recreated` it fails with
    /// `UnknownTopicId` when a topic was recreated, instead of committing the
    /// offsets to the new topic.
    pub(crate) fn internal_commit_offsets<'a, J, I>(
        &mut self,
        group: &str,
        offsets: I,
        allow_recreated: bool,
    ) -> Result<()>
    where
        J: AsRef<CommitOffset<'a>>,
        I: IntoIterator<Item = J>,
    {
        match self.config.offset_storage {
            Some(GroupOffsetStorage::Kafka) => {
                let mut req = protocol::OffsetCommitRequest::new(group);
                for o in offsets {
                    let o = o.as_ref();
                    if self.state.contains_topic_partition(o.topic, o.partition) {
                        req.add(
                            o.topic,
                            self.state.topic_id(o.topic),
                            o.partition,
                            o.offset,
                            "",
                        );
                    } else {
                        return Err(Error::Kafka(KafkaCode::UnknownTopicOrPartition));
                    }
                }
                if req.topic_partitions.is_empty() {
                    debug!("commit_offsets: no offsets provided");
                    Ok(())
                } else {
                    __commit_offsets(
                        &mut req,
                        allow_recreated,
                        &mut self.state,
                        &mut self.conn_pool,
                        &self.config,
                    )
                }
            }
            None => Err(Error::UnsetOffsetStorage),
        }
    }

    /// Commit offset of a particular topic partition on behalf of a
    /// consumer group.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use kafkang::client::KafkaClient;
    ///
    /// let mut client = KafkaClient::new(vec!["localhost:9092".to_owned()]);
    /// client.load_metadata_all().unwrap();
    /// client.commit_offset("my-group", "my-topic", 0, 100).unwrap();
    /// ```
    ///
    /// See also `KafkaClient::commit_offsets`.
    pub fn commit_offset(
        &mut self,
        group: &str,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Result<()> {
        self.commit_offsets(group, &[CommitOffset::new(topic, partition, offset)])
    }

    /// Fetch offset for a specified list of topic partitions of a consumer group
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use kafkang::client::{KafkaClient, FetchGroupOffset};
    ///
    /// let mut client = KafkaClient::new(vec!["localhost:9092".to_owned()]);
    /// client.load_metadata_all().unwrap();
    ///
    /// let offsets =
    ///      client.fetch_group_offsets("my-group",
    ///             &[FetchGroupOffset::new("my-topic", 0),
    ///               FetchGroupOffset::new("my-topic", 1)])
    ///             .unwrap();
    /// ```
    ///
    /// See also `KafkaClient::fetch_group_topic_offset`.
    pub fn fetch_group_offsets<'a, J, I>(
        &mut self,
        group: &str,
        partitions: I,
    ) -> Result<HashMap<String, Vec<PartitionOffset>>>
    where
        J: AsRef<FetchGroupOffset<'a>>,
        I: IntoIterator<Item = J>,
    {
        match self.config.offset_storage {
            Some(GroupOffsetStorage::Kafka) => {
                let mut req = protocol::OffsetFetchRequest::new(group);
                for p in partitions {
                    let p = p.as_ref();
                    if self.state.contains_topic_partition(p.topic, p.partition) {
                        req.add(p.topic, self.state.topic_id(p.topic), p.partition);
                    } else {
                        return Err(Error::Kafka(KafkaCode::UnknownTopicOrPartition));
                    }
                }
                __fetch_group_offsets(&mut req, &mut self.state, &mut self.conn_pool, &self.config)
            }
            None => Err(Error::UnsetOffsetStorage),
        }
    }

    /// Fetch offset for all partitions of a particular topic of a consumer group
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use kafkang::client::KafkaClient;
    ///
    /// let mut client = KafkaClient::new(vec!["localhost:9092".to_owned()]);
    /// client.load_metadata_all().unwrap();
    /// let offsets = client.fetch_group_topic_offset("my-group", "my-topic").unwrap();
    /// ```
    pub fn fetch_group_topic_offset(
        &mut self,
        group: &str,
        topic: &str,
    ) -> Result<Vec<PartitionOffset>> {
        match self.config.offset_storage {
            Some(GroupOffsetStorage::Kafka) => {
                let mut req = protocol::OffsetFetchRequest::new(group);

                match self.state.partitions_for(topic) {
                    None => return Err(Error::Kafka(KafkaCode::UnknownTopicOrPartition)),
                    Some(tp) => {
                        let topic_id = self.state.topic_id(topic);
                        for (id, _) in tp {
                            req.add(topic, topic_id, id);
                        }
                    }
                }

                Ok(__fetch_group_offsets(
                    &mut req,
                    &mut self.state,
                    &mut self.conn_pool,
                    &self.config,
                )?
                .remove(topic)
                .unwrap_or_default())
            }
            None => Err(Error::UnsetOffsetStorage),
        }
    }
}

impl KafkaClient {
    /// The reason why the partition has no known leader, if so.
    pub(crate) fn leader_error(&self, topic: &str, partition: i32) -> Option<KafkaCode> {
        self.state.leader_host(topic, partition).err()
    }

    pub(crate) fn internal_produce_messages<'a, 'b, I, J>(
        &mut self,
        required_acks: i16,
        ack_timeout: i32,
        messages: I,
    ) -> Result<Vec<ProduceConfirm>>
    where
        J: AsRef<ProduceMessage<'a, 'b>>,
        I: IntoIterator<Item = J>,
    {
        let state = &self.state;

        // ~ map topic and partition to the corresponding brokers
        let config = &self.config;
        let mut reqs: HashMap<&str, protocol::ProduceRequest<'_, '_>> = HashMap::new();
        for msg in messages {
            let msg = msg.as_ref();
            if msg.timestamp.is_some_and(|ts| ts < 0) {
                return Err(Error::Kafka(KafkaCode::InvalidTimestamp));
            }
            let broker = state
                .leader_host(msg.topic, msg.partition)
                .map_err(Error::Kafka)?;
            reqs.entry(broker)
                .or_insert_with(|| {
                    protocol::ProduceRequest::new(required_acks, ack_timeout, config.compression)
                })
                .add(state.topic_id(msg.topic), msg);
        }
        __produce_messages(&mut self.conn_pool, reqs, required_acks == 0)
    }
}

fn __get_group_coordinator<'a>(
    group: &str,
    state: &'a mut state::ClientState,
    conn_pool: &mut network::Connections,
    config: &ClientConfig,
) -> Result<&'a str> {
    if state.group_coordinator(group).is_none() {
        let req = protocol::GroupCoordinatorRequest::new(group);
        let mut fallback_hosts = state.broker_hosts();
        for host in &config.hosts {
            if !fallback_hosts.contains(host) {
                fallback_hosts.push(host.clone());
            }
        }
        let mut attempt = 1;
        loop {
            debug!(
                "get_group_coordinator: asking for coordinator of '{}'",
                group
            );
            let now = Instant::now();
            let r = conn_pool.send_receive_any(&fallback_hosts, now, &req)?;
            let retry_code = match r.into_result() {
                Ok(r) => {
                    state.set_group_coordinator(group, &r);
                    break;
                }
                Err(Error::Kafka(
                    e @ (KafkaCode::GroupCoordinatorNotAvailable | KafkaCode::GroupLoadInProgress),
                )) => e,
                Err(e) => {
                    return Err(e);
                }
            };
            if attempt < config.retry_max_attempts {
                debug!(
                    "get_group_coordinator: will retry request for '{}' due to: {:?}",
                    group, retry_code
                );
                attempt += 1;
                __retry_sleep(config);
            } else {
                return Err(Error::Kafka(retry_code));
            }
        }
    }

    state
        .group_coordinator(group)
        .ok_or(Error::Kafka(KafkaCode::GroupCoordinatorNotAvailable))
}

fn list_offsets_timeout_ms(rw_timeout: Option<Duration>) -> i32 {
    let Some(rw) = rw_timeout else {
        return 30_000;
    };
    let rw_ms = rw.as_millis();
    // Leave headroom below the socket read timeout so a slow broker returns
    // REQUEST_TIMED_OUT cleanly instead of tripping a client I/O timeout and
    // evicting the pooled connection.
    let margin = (rw_ms / 5).min(5_000);
    let effective = rw_ms.saturating_sub(margin).max(1);
    i32::try_from(effective).unwrap_or(i32::MAX)
}

fn __fetch_metadata_with_auto_create<T: AsRef<str>>(
    topics: &[T],
    allow_auto_topic_creation: bool,
    state: &state::ClientState,
    conn_pool: &mut network::Connections,
    config: &ClientConfig,
) -> Result<protocol::MetadataResponse> {
    let mut last_error: Option<Error> = None;

    let mut hosts = config.hosts.clone();
    for host in state.broker_hosts() {
        if !hosts.contains(&host) {
            hosts.push(host);
        }
    }
    // ~ prefer brokers we are connected to, a bootstrap host may be dead
    hosts.sort_by_key(|host| !conn_pool.is_connected(host));

    let req =
        protocol::MetadataRequest::new_with_auto_topic_creation(topics, allow_auto_topic_creation);
    for host in &hosts {
        debug!("fetch_metadata: requesting metadata from {}", host);
        let now = Instant::now();
        match conn_pool.send_receive(host, now, &req) {
            Ok(response) => match KafkaCode::from_code(response.error) {
                None => return Ok(response),
                Some(code) => {
                    debug!("fetch_metadata: {} returned {:?}", host, code);
                    last_error = Some(Error::Kafka(code));
                }
            },
            Err(e) => {
                debug!(
                    "fetch_metadata: failed to request metadata from {}: {}",
                    host, e
                );
                last_error = Some(e);
            }
        }
    }
    Err(last_error.unwrap_or(Error::NoHostReachable))
}

fn __refresh_metadata_no_auto_create<T: AsRef<str>>(
    topics: &[T],
    state: &mut state::ClientState,
    conn_pool: &mut network::Connections,
    config: &ClientConfig,
) -> Result<()> {
    let resp = __fetch_metadata_with_auto_create(topics, false, state, conn_pool, config)?;
    state.update_metadata(resp)
}

fn __commit_offsets(
    req: &mut protocol::OffsetCommitRequest<'_, '_>,
    allow_recreated: bool,
    state: &mut state::ClientState,
    conn_pool: &mut network::Connections,
    config: &ClientConfig,
) -> Result<()> {
    let mut attempt = 1;
    let mut refreshed_metadata = false;
    loop {
        let now = Instant::now();

        let tps = {
            let host = __get_group_coordinator(req.group, state, conn_pool, config)?;
            debug!(
                "__commit_offsets: sending offset commit request '{:?}' to: {}",
                req, host
            );
            match conn_pool.send_receive(host, now, req) {
                Ok(resp) => resp.topic_partitions,
                Err(e) => {
                    state.remove_group_coordinator(req.group);
                    return Err(e);
                }
            }
        };

        let mut retry_code = None;
        let mut stale_topic_id = None;

        'rproc: for tp in tps {
            for p in tp.partitions {
                match p.to_error() {
                    None => {}
                    Some(e @ KafkaCode::GroupLoadInProgress) => {
                        retry_code = Some(e);
                        break 'rproc;
                    }
                    Some(
                        e @ (KafkaCode::NotCoordinatorForGroup
                        | KafkaCode::GroupCoordinatorNotAvailable),
                    ) => {
                        debug!(
                            "commit_offsets: resetting group coordinator for '{}'",
                            req.group
                        );
                        state.remove_group_coordinator(req.group);
                        retry_code = Some(e);
                        break 'rproc;
                    }
                    Some(e @ (KafkaCode::UnknownTopicId | KafkaCode::InconsistentTopicId)) => {
                        stale_topic_id = Some(e);
                        break 'rproc;
                    }
                    Some(code) => {
                        // ~ immediately abort with the error
                        return Err(Error::Kafka(code));
                    }
                }
            }
        }
        if let Some(code) = stale_topic_id {
            if refreshed_metadata {
                return Err(Error::Kafka(code));
            }
            refreshed_metadata = true;
            let topics: Vec<&str> = req.topic_partitions.iter().map(|tp| tp.topic).collect();
            debug!(
                "commit_offsets: refreshing metadata after {:?} for {:?}",
                code, topics
            );
            __refresh_metadata_no_auto_create(&topics, state, conn_pool, config)?;
            for tp in &mut req.topic_partitions {
                if !allow_recreated
                    && state
                        .topic_id(tp.topic)
                        .is_some_and(|id| tp.topic_id != Some(id))
                {
                    return Err(Error::Kafka(code));
                }
                for p in &tp.partitions {
                    if !state.contains_topic_partition(tp.topic, p.partition) {
                        return Err(Error::Kafka(KafkaCode::UnknownTopicOrPartition));
                    }
                }
                tp.topic_id = state.topic_id(tp.topic);
            }
            continue;
        }
        match retry_code {
            Some(e) => {
                if attempt < config.retry_max_attempts {
                    debug!(
                        "commit_offsets: will retry request for '{}' due to: {:?}",
                        req.group, e
                    );
                    attempt += 1;
                    __retry_sleep(config);
                } else {
                    return Err(Error::Kafka(e));
                }
            }
            None => {
                return Ok(());
            }
        }
    }
}

fn __fetch_group_offsets(
    req: &mut protocol::OffsetFetchRequest<'_, '_>,
    state: &mut state::ClientState,
    conn_pool: &mut network::Connections,
    config: &ClientConfig,
) -> Result<HashMap<String, Vec<PartitionOffset>>> {
    let mut attempt = 1;
    let mut refreshed_metadata = false;
    loop {
        let now = Instant::now();

        let r = {
            let host = __get_group_coordinator(req.group, state, conn_pool, config)?;
            debug!(
                "fetch_group_offsets: sending request {:?} to: {}",
                req, host
            );
            match conn_pool.send_receive(host, now, req) {
                Ok(resp) => resp,
                Err(e) => {
                    state.remove_group_coordinator(req.group);
                    return Err(e);
                }
            }
        };

        debug!("fetch_group_offsets: received response: {:#?}", r);

        let mut retry_code = None;
        let mut stale_topic_id = None;
        if let Some(group_error) = r.group_error() {
            match group_error {
                Error::Kafka(e @ KafkaCode::GroupLoadInProgress) => {
                    retry_code = Some(e);
                }
                Error::Kafka(
                    e @ (KafkaCode::NotCoordinatorForGroup
                    | KafkaCode::GroupCoordinatorNotAvailable),
                ) => {
                    debug!(
                        "fetch_group_offsets: resetting group coordinator for '{}'",
                        req.group
                    );
                    state.remove_group_coordinator(req.group);
                    retry_code = Some(e);
                }
                e => {
                    return Err(e);
                }
            }
        }

        let mut topic_map = HashMap::with_capacity(r.topic_partitions.len());

        'rproc: for tp in r.topic_partitions {
            if retry_code.is_some() {
                break;
            }

            let mut partition_offsets = Vec::with_capacity(tp.partitions.len());

            for p in tp.partitions {
                match p.get_offsets() {
                    Ok(o) => {
                        partition_offsets.push(o);
                    }
                    Err(Error::Kafka(e @ KafkaCode::GroupLoadInProgress)) => {
                        retry_code = Some(e);
                        break 'rproc;
                    }
                    Err(Error::Kafka(
                        e @ (KafkaCode::NotCoordinatorForGroup
                        | KafkaCode::GroupCoordinatorNotAvailable),
                    )) => {
                        debug!(
                            "fetch_group_offsets: resetting group coordinator for '{}'",
                            req.group
                        );
                        state.remove_group_coordinator(req.group);
                        retry_code = Some(e);
                        break 'rproc;
                    }
                    Err(Error::Kafka(
                        e @ (KafkaCode::UnknownTopicId | KafkaCode::InconsistentTopicId),
                    )) => {
                        stale_topic_id = Some(e);
                        break 'rproc;
                    }
                    Err(e) => {
                        // ~ immediately abort with the error
                        return Err(e);
                    }
                }
            }

            topic_map.insert(tp.topic, partition_offsets);
        }

        if let Some(code) = stale_topic_id {
            if refreshed_metadata {
                return Err(Error::Kafka(code));
            }
            refreshed_metadata = true;
            let topics: Vec<&str> = req.topic_partitions.iter().map(|tp| tp.topic).collect();
            debug!(
                "fetch_group_offsets: refreshing metadata after {:?} for {:?}",
                code, topics
            );
            __refresh_metadata_no_auto_create(&topics, state, conn_pool, config)?;
            for tp in &mut req.topic_partitions {
                for p in &tp.partitions {
                    if !state.contains_topic_partition(tp.topic, p.partition) {
                        return Err(Error::Kafka(KafkaCode::UnknownTopicOrPartition));
                    }
                }
                tp.topic_id = state.topic_id(tp.topic);
            }
            continue;
        }

        // ~ have we processed the result successfully or shall we
        // retry once more?
        match retry_code {
            Some(e) => {
                if attempt < config.retry_max_attempts {
                    debug!(
                        "fetch_group_offsets: will retry request for '{}' due to: {:?}",
                        req.group, e
                    );
                    attempt += 1;
                    __retry_sleep(config);
                } else {
                    return Err(Error::Kafka(e));
                }
            }
            None => {
                return Ok(topic_map);
            }
        }
    }
}

/// ~ carries out the given fetch requests and returns the response
fn __fetch_messages(
    conn_pool: &mut network::Connections,
    reqs: HashMap<&str, protocol::FetchRequest<'_, '_>>,
) -> Result<Vec<fetch::Response>> {
    let now = Instant::now();
    let mut responses = Vec::with_capacity(reqs.len());
    for (host, req) in reqs {
        responses.push(conn_pool.send_receive(host, now, &req)?);
    }
    Ok(responses)
}

/// ~ carries out the given produce requests and returns the response
fn __produce_messages(
    conn_pool: &mut network::Connections,
    reqs: HashMap<&str, protocol::ProduceRequest<'_, '_>>,
    no_acks: bool,
) -> Result<Vec<ProduceConfirm>> {
    let now = Instant::now();
    if no_acks {
        for (host, req) in reqs {
            conn_pool.send_noack(host, now, &req)?;
        }
        Ok(vec![])
    } else {
        let mut responses: Vec<ProduceConfirm> = vec![];
        for (host, req) in reqs {
            let resp = conn_pool.send_receive(host, now, &req)?;
            for tpo in resp.get_response() {
                responses.push(tpo);
            }
        }
        Ok(responses)
    }
}

/// Suspends the calling thread for the configured "retry" time. This
/// method should be called _only_ as part of a retry attempt.
fn __retry_sleep(cfg: &ClientConfig) {
    thread::sleep(cfg.retry_backoff_time);
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::thread;
    use std::time::Duration;

    use super::{DEFAULT_MAX_DECOMPRESSED_BYTES, GroupOffsetStorage, KafkaClient};
    use crate::error::{Error, KafkaCode};
    use crate::protocol;
    use crate::test_support::{
        encode_api_versions_v4, encode_find_coordinator_v6, encode_offset_commit_v9, read_frame,
        write_frame,
    };

    #[test]
    fn test_new_client_uses_default_max_decompressed_bytes() {
        let client = KafkaClient::new(vec!["localhost:9092".to_owned()]);
        assert_eq!(
            client.max_decompressed_bytes(),
            DEFAULT_MAX_DECOMPRESSED_BYTES
        );
    }

    #[test]
    fn test_set_max_decompressed_bytes() {
        let mut client = KafkaClient::new(vec!["localhost:9092".to_owned()]);
        client.set_max_decompressed_bytes(1024);
        assert_eq!(client.max_decompressed_bytes(), 1024);
    }

    #[test]
    fn commit_offsets_stops_after_retry_max_attempts_on_group_load_in_progress() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let host = addr.to_string();
        let port = i32::from(addr.port());

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut commit_attempts = 0u32;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                match req.api_key {
                    18 => write_frame(&mut stream, &encode_api_versions_v4(corr)),
                    10 => write_frame(
                        &mut stream,
                        &encode_find_coordinator_v6(corr, "g1", "127.0.0.1", port),
                    ),
                    8 => {
                        commit_attempts += 1;
                        let resp = encode_offset_commit_v9(
                            corr,
                            "t1",
                            0,
                            KafkaCode::GroupLoadInProgress.code(),
                        );
                        write_frame(&mut stream, &resp);
                    }
                    _ => panic!("unexpected api_key"),
                }
            }
            commit_attempts
        });

        let mut client = KafkaClient::new(vec![host]);
        client.set_group_offset_storage(Some(GroupOffsetStorage::Kafka));
        client.set_retry_backoff_time(Duration::from_millis(1));
        client.set_retry_max_attempts(3);
        client
            .state
            .update_metadata(protocol::MetadataResponse {
                brokers: vec![protocol::metadata::BrokerMetadata {
                    node_id: 1,
                    host: "127.0.0.1".to_owned(),
                    port,
                    rack: None,
                }],
                topics: vec![protocol::metadata::TopicMetadata {
                    error: 0,
                    topic: "t1".to_owned(),
                    partitions: vec![protocol::metadata::PartitionMetadata {
                        id: 0,
                        leader: 1,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            })
            .unwrap();

        let err = client.commit_offset("g1", "t1", 0, 10).unwrap_err();
        drop(client);
        let attempts = server.join().unwrap();

        assert!(matches!(err, Error::Kafka(KafkaCode::GroupLoadInProgress)));
        assert_eq!(attempts, 3);
    }

    #[test]
    fn commit_offsets_evicts_cached_coordinator_on_io_error() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let host = addr.to_string();
        let port = i32::from(addr.port());

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let req = read_frame(&mut stream).unwrap();
            assert_eq!(req.api_key, 18);
            write_frame(&mut stream, &encode_api_versions_v4(req.correlation_id));
            // Read the OffsetCommit request and close socket abruptly.
            let req = read_frame(&mut stream).unwrap();
            assert_eq!(req.api_key, 8);
            drop(stream);
        });

        let mut client = KafkaClient::new(vec![host]);
        client.set_group_offset_storage(Some(GroupOffsetStorage::Kafka));
        client
            .state
            .update_metadata(protocol::MetadataResponse {
                brokers: vec![protocol::metadata::BrokerMetadata {
                    node_id: 1,
                    host: "127.0.0.1".to_owned(),
                    port,
                    rack: None,
                }],
                topics: vec![protocol::metadata::TopicMetadata {
                    error: 0,
                    topic: "t1".to_owned(),
                    partitions: vec![protocol::metadata::PartitionMetadata {
                        id: 0,
                        leader: 1,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            })
            .unwrap();
        client.state.set_group_coordinator(
            "g1",
            &protocol::GroupCoordinatorResponse {
                broker_id: 1,
                host: "127.0.0.1".to_owned(),
                port,
                ..Default::default()
            },
        );
        assert!(client.state.group_coordinator("g1").is_some());

        let err = client.commit_offset("g1", "t1", 0, 10).unwrap_err();
        server.join().unwrap();

        assert!(matches!(err, Error::Io(_)));
        assert_eq!(
            client.state.group_coordinator("g1"),
            None,
            "cached group coordinator must be evicted on I/O error"
        );
    }

    #[test]
    fn offset_commit_and_fetch_negotiate_v9_names_vs_v10_topic_ids() {
        use crate::codecs::Writer;
        use crate::test_support::{
            encode_api_versions_v4_ranges, encode_single_partition_metadata_v13_with_id,
        };
        use crate::utils::TopicId;

        let tid = TopicId::from_bytes([0x33; 16]);

        for broker_max in [9i16, 10i16] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let port = i32::from(addr.port());

            let server = thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                let mut seen_versions = Vec::new();
                while let Some(req) = read_frame(&mut stream) {
                    let corr = req.correlation_id;
                    let resp = match req.api_key {
                        18 => encode_api_versions_v4_ranges(
                            corr,
                            &[
                                (3, 0, 13),
                                (8, 2, broker_max),
                                (9, 1, broker_max),
                                (10, 0, 6),
                                (18, 0, 4),
                            ],
                        ),
                        3 => encode_single_partition_metadata_v13_with_id(corr, port, "t1", tid, 1),
                        10 => encode_find_coordinator_v6(corr, "g1", "127.0.0.1", port),
                        8 => {
                            seen_versions.push((8, req.api_version));
                            let mut buf = Vec::new();
                            let mut w = Writer::new(&mut buf, true);
                            w.i32(corr);
                            w.tags();
                            w.i32(0);
                            w.array_len(1).unwrap();
                            if req.api_version >= 10 {
                                assert!(req.body.windows(16).any(|b| b == tid.as_bytes()));
                                w.uuid(tid);
                            } else {
                                w.string("t1").unwrap();
                            }
                            w.array_len(1).unwrap();
                            w.i32(0);
                            w.i16(0);
                            w.tags();
                            w.tags();
                            w.tags();
                            buf
                        }
                        9 => {
                            seen_versions.push((9, req.api_version));
                            let mut buf = Vec::new();
                            let mut w = Writer::new(&mut buf, true);
                            w.i32(corr);
                            w.tags();
                            w.i32(0);
                            w.array_len(1).unwrap();
                            w.string("g1").unwrap();
                            w.array_len(1).unwrap();
                            if req.api_version >= 10 {
                                assert!(req.body.windows(16).any(|b| b == tid.as_bytes()));
                                w.uuid(tid);
                            } else {
                                w.string("t1").unwrap();
                            }
                            w.array_len(1).unwrap();
                            w.i32(0);
                            w.i64(77);
                            w.i32(0);
                            w.nullable_string(None).unwrap();
                            w.i16(0);
                            w.tags();
                            w.tags();
                            w.i16(0);
                            w.tags();
                            w.tags();
                            buf
                        }
                        _ => panic!("unexpected api_key"),
                    };
                    write_frame(&mut stream, &resp);
                }
                seen_versions
            });

            let mut client = KafkaClient::new(vec![addr.to_string()]);
            client.set_group_offset_storage(Some(GroupOffsetStorage::Kafka));
            client.load_metadata(&["t1"]).unwrap();
            client.commit_offset("g1", "t1", 0, 77).unwrap();
            let fetched = client.fetch_group_topic_offset("g1", "t1").unwrap();
            drop(client);
            let seen_versions = server.join().unwrap();

            assert_eq!(seen_versions, vec![(8, broker_max), (9, broker_max)]);
            assert_eq!(fetched.len(), 1);
            assert_eq!(fetched[0].offset, 77);
        }
    }

    #[test]
    fn offset_commit_and_fetch_v10_refresh_metadata_on_unknown_topic_id() {
        use crate::codecs::Writer;
        use crate::test_support::encode_single_partition_metadata_v13_with_id;
        use crate::utils::TopicId;

        let id1 = TopicId::from_bytes([0x11; 16]);
        let id2 = TopicId::from_bytes([0x22; 16]);
        let id3 = TopicId::from_bytes([0x33; 16]);

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = i32::from(addr.port());

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut metadata_calls = 0usize;
            let mut commit_calls = 0usize;
            let mut fetch_calls = 0usize;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => {
                        metadata_calls += 1;
                        let tid = match metadata_calls {
                            1 => id1,
                            2 => id2,
                            _ => id3,
                        };
                        encode_single_partition_metadata_v13_with_id(corr, port, "t1", tid, 1)
                    }
                    10 => encode_find_coordinator_v6(corr, "g1", "127.0.0.1", port),
                    8 => {
                        assert_eq!(req.api_version, 10);
                        commit_calls += 1;
                        let (tid, err) = if commit_calls == 1 {
                            assert!(req.body.windows(16).any(|b| b == id1.as_bytes()));
                            (id1, KafkaCode::UnknownTopicId.code())
                        } else {
                            assert!(req.body.windows(16).any(|b| b == id2.as_bytes()));
                            (id2, 0)
                        };
                        let mut buf = Vec::new();
                        let mut w = Writer::new(&mut buf, true);
                        w.i32(corr);
                        w.tags();
                        w.i32(0);
                        w.array_len(1).unwrap();
                        w.uuid(tid);
                        w.array_len(1).unwrap();
                        w.i32(0);
                        w.i16(err);
                        w.tags();
                        w.tags();
                        w.tags();
                        buf
                    }
                    9 => {
                        assert_eq!(req.api_version, 10);
                        fetch_calls += 1;
                        let (tid, err, offset) = if fetch_calls == 1 {
                            assert!(req.body.windows(16).any(|b| b == id2.as_bytes()));
                            (id2, KafkaCode::UnknownTopicId.code(), -1)
                        } else {
                            assert!(req.body.windows(16).any(|b| b == id3.as_bytes()));
                            (id3, 0, 88)
                        };
                        let mut buf = Vec::new();
                        let mut w = Writer::new(&mut buf, true);
                        w.i32(corr);
                        w.tags();
                        w.i32(0);
                        w.array_len(1).unwrap();
                        w.string("g1").unwrap();
                        w.array_len(1).unwrap();
                        w.uuid(tid);
                        w.array_len(1).unwrap();
                        w.i32(0);
                        w.i64(offset);
                        w.i32(0);
                        w.nullable_string(None).unwrap();
                        w.i16(err);
                        w.tags();
                        w.tags();
                        w.i16(0);
                        w.tags();
                        w.tags();
                        buf
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            (metadata_calls, commit_calls, fetch_calls)
        });

        let mut client = KafkaClient::new(vec![addr.to_string()]);
        client.set_group_offset_storage(Some(GroupOffsetStorage::Kafka));
        client.load_metadata(&["t1"]).unwrap();

        client.commit_offset("g1", "t1", 0, 88).unwrap();
        let fetched = client.fetch_group_topic_offset("g1", "t1").unwrap();
        drop(client);

        let (metadata_calls, commit_calls, fetch_calls) = server.join().unwrap();
        assert_eq!(metadata_calls, 3);
        assert_eq!(commit_calls, 2);
        assert_eq!(fetch_calls, 2);
        assert_eq!(fetched.len(), 1);
        assert_eq!(fetched[0].offset, 88);
    }

    #[test]
    fn list_offsets_timeout_leaves_headroom_below_rw_timeout() {
        assert_eq!(super::list_offsets_timeout_ms(None), 30_000);
        assert_eq!(
            super::list_offsets_timeout_ms(Some(Duration::from_secs(60))),
            55_000
        );
        assert_eq!(
            super::list_offsets_timeout_ms(Some(Duration::from_secs(10))),
            8_000
        );
        assert_eq!(
            super::list_offsets_timeout_ms(Some(Duration::from_millis(1))),
            1
        );
    }

    #[test]
    fn produce_messages_rejects_negative_timestamp_before_sending_to_any_broker() {
        use std::net::TcpListener;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::thread;

        use crate::client::{ProduceMessage, RequiredAcks};
        use crate::codecs::Writer;
        use crate::test_support::{encode_api_versions_v4, read_frame, write_frame};
        use crate::utils::TopicId;

        let tid = TopicId::from_bytes([0x55; 16]);
        let l1 = TcpListener::bind("127.0.0.1:0").unwrap();
        let l2 = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr1 = l1.local_addr().unwrap();
        let addr2 = l2.local_addr().unwrap();
        let port1 = i32::from(addr1.port());
        let port2 = i32::from(addr2.port());

        let produce_count_b1 = Arc::new(AtomicUsize::new(0));
        let produce_count_b2 = Arc::new(AtomicUsize::new(0));
        let pc1 = Arc::clone(&produce_count_b1);
        let pc2 = Arc::clone(&produce_count_b2);

        let s1 = thread::spawn(move || {
            let (mut stream, _) = l1.accept().unwrap();
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => {
                        let mut buf = Vec::new();
                        let mut w = Writer::new(&mut buf, true);
                        w.i32(corr);
                        w.tags();
                        w.i32(0);
                        w.array_len(2).unwrap();
                        for (id, port) in [(1i32, port1), (2i32, port2)] {
                            w.i32(id);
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
                        for (part, leader) in [(0i32, 1i32), (1i32, 2i32)] {
                            w.i16(0);
                            w.i32(part);
                            w.i32(leader);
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
                    }
                    0 => {
                        pc1.fetch_add(1, Ordering::SeqCst);
                        break;
                    }
                    _ => panic!("unexpected Kafka request"),
                };
                write_frame(&mut stream, &resp);
            }
        });

        let s2 = thread::spawn(move || {
            // Broker 2 should never even be contacted when validation fails upfront.
            l2.set_nonblocking(true).unwrap();
            for _ in 0..20 {
                if let Ok((mut stream, _)) = l2.accept() {
                    stream.set_nonblocking(false).unwrap();
                    while let Some(req) = read_frame(&mut stream) {
                        if req.api_key == 0 {
                            pc2.fetch_add(1, Ordering::SeqCst);
                            break;
                        }
                        write_frame(&mut stream, &encode_api_versions_v4(req.correlation_id));
                    }
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
        });

        let mut client = KafkaClient::new(vec![addr1.to_string()]);
        client.load_metadata(&["t1"]).unwrap();

        for acks in [RequiredAcks::None, RequiredAcks::One] {
            for _ in 0..16 {
                let err = client
                    .produce_messages(
                        acks,
                        Duration::from_secs(1),
                        [
                            ProduceMessage::new("t1", 0, None, Some(b"ok")),
                            ProduceMessage::new("t1", 1, None, Some(b"bad")).with_timestamp(-1),
                        ],
                    )
                    .unwrap_err();
                assert!(matches!(err, Error::Kafka(KafkaCode::InvalidTimestamp)));
            }
        }
        drop(client);
        s1.join().unwrap();
        s2.join().unwrap();

        assert_eq!(produce_count_b1.load(Ordering::SeqCst), 0);
        assert_eq!(produce_count_b2.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn load_metadata_all_preserves_existing_state_on_v13_error() {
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
        let tid = TopicId::from_bytes([0x42; 16]);

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut md_calls = 0usize;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => {
                        md_calls += 1;
                        if md_calls == 1 {
                            encode_single_partition_metadata_v13_with_id(corr, port, "t1", tid, 1)
                        } else {
                            let mut buf = Vec::new();
                            let mut w = Writer::new(&mut buf, true);
                            w.i32(corr);
                            w.tags();
                            w.i32(0); // throttle_time_ms
                            w.array_len(0).unwrap(); // brokers
                            w.nullable_string(None).unwrap(); // cluster_id
                            w.i32(-1); // controller_id
                            w.array_len(0).unwrap(); // topics
                            w.i16(KafkaCode::RebootstrapRequired.code());
                            w.tags();
                            buf
                        }
                    }
                    _ => panic!("unexpected Kafka request"),
                };
                write_frame(&mut stream, &resp);
            }
        });

        let mut client = KafkaClient::new(vec![addr.to_string()]);
        client.load_metadata_all().unwrap();
        assert_eq!(client.topics().id("t1"), Some(tid));

        let err = client.load_metadata_all().unwrap_err();
        assert!(matches!(err, Error::Kafka(KafkaCode::RebootstrapRequired)));
        // Cached cluster metadata must survive a failed `load_metadata_all()`.
        assert_eq!(client.topics().id("t1"), Some(tid));
        assert!(client.topics().contains("t1"));

        drop(client);
        server.join().unwrap();
    }

    #[cfg(feature = "producer_timestamp")]
    #[test]
    #[allow(deprecated)]
    fn deprecated_producer_timestamp_setter_and_getter_roundtrip() {
        let mut client = KafkaClient::new(vec!["127.0.0.1:9092".to_owned()]);
        assert!(client.producer_timestamp().is_none());
        client.set_producer_timestamp(Some(super::ProducerTimestamp::LogAppendTime));
        assert!(matches!(
            client.producer_timestamp(),
            Some(super::ProducerTimestamp::LogAppendTime)
        ));
    }

    #[test]
    fn metadata_refresh_uses_connected_brokers_first() {
        use crate::client::FetchPartition;
        use crate::test_cluster::{Cluster, TOPIC};

        let cluster = Cluster::start(2, &[2]);
        let mut client = KafkaClient::new(cluster.host(1));
        client.load_metadata_all().unwrap();
        client
            .fetch_messages([FetchPartition::new(TOPIC, 0, 0)])
            .unwrap();

        // The bootstrap broker is dead and has no pooled connection any more.
        cluster.state().stop(1);
        client.conn_pool.invalidate(&cluster.host(1)[0]);
        client.load_metadata_all().unwrap();
        assert_eq!(cluster.state().connects(1), 1);
    }

    #[test]
    fn metadata_refresh_tries_next_broker_after_top_level_error() {
        use crate::test_cluster::Cluster;

        let cluster = Cluster::start(2, &[2]);
        let mut client = KafkaClient::new(cluster.host(1));
        client.load_metadata_all().unwrap();

        cluster
            .state()
            .metadata_errors
            .insert(1, KafkaCode::RebootstrapRequired);
        client.load_metadata_all().unwrap();

        cluster
            .state()
            .metadata_errors
            .insert(2, KafkaCode::RebootstrapRequired);
        assert!(matches!(
            client.load_metadata_all(),
            Err(Error::Kafka(KafkaCode::RebootstrapRequired))
        ));
    }
}
