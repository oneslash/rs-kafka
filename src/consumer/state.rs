use std::collections::HashMap;
use std::collections::VecDeque;
use std::fmt;
use std::hash::BuildHasherDefault;

use fnv::FnvHasher;
use tracing::{debug, warn};

use crate::client::metadata::Topics;
use crate::client::{FetchGroupOffset, FetchOffset, KafkaClient};
use crate::error::{Error, KafkaCode, Result};
use crate::utils::TopicId;

use super::assignment::{Assignment, AssignmentRef, Assignments};
use super::config::Config;
use super::unwrap_kafka_code;

pub type PartitionHasher = BuildHasherDefault<FnvHasher>;

// The "fetch state" for a particular topic partition.
#[derive(Debug)]
pub struct FetchState {
    /// ~ specifies the offset which to fetch from
    pub offset: i64,
    /// ~ specifies the `max_bytes` to be fetched
    pub max_bytes: i32,
    /// ~ true when the topic was recreated with a new `TopicId` and this
    /// partition still requires an offset reset (or explicit `seek`) before
    /// fetching from the new topic.
    pub needs_reset: bool,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TopicPartition {
    /// ~ indirect reference to the topic through config.topic(..)
    pub topic_ref: AssignmentRef,
    /// ~ the partition to retry
    pub partition: i32,
}

#[derive(Debug)]
pub struct ConsumedOffset {
    /// ~ the consumed offset
    pub offset: i64,
    /// ~ true if the consumed offset is chnaged but not committed to
    /// kafka yet
    pub dirty: bool,
}

pub struct State {
    /// Contains the topic partitions the consumer is assigned to
    /// consume; this is a _read-only_ data structure
    pub assignments: Assignments,

    /// Contains the information relevant for the next fetch operation
    /// on the corresponding partitions
    pub fetch_offsets: HashMap<TopicPartition, FetchState, PartitionHasher>,

    /// Specifies partitions to be fetched on their own in the next
    /// poll request.
    pub retry_partitions: VecDeque<TopicPartition>,

    /// Contains the offsets of messages marked as "consumed" (to be
    /// committed)
    pub consumed_offsets: HashMap<TopicPartition, ConsumedOffset, PartitionHasher>,

    /// Last non-zero KIP-516 `TopicId` observed by this consumer for each
    /// assigned topic. Retained even if metadata temporarily drops a deleted
    /// topic so a subsequent recreation is still detected.
    pub known_topic_ids: HashMap<AssignmentRef, TopicId>,
}

impl fmt::Debug for State {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "State {{ assignments: {:?}, fetch_offsets: {:?}, retry_partitions: {:?}, \
                consumed_offsets: {:?}, known_topic_ids: {:?} }}",
            self.assignments,
            self.fetch_offsets_debug(),
            TopicPartitionsDebug {
                state: self,
                tps: &self.retry_partitions,
            },
            self.consumed_offsets_debug(),
            self.known_topic_ids,
        )
    }
}

impl State {
    pub fn new(
        client: &mut KafkaClient,
        config: &Config,
        assignments: Assignments,
    ) -> Result<State> {
        let (consumed_offsets, fetch_offsets) = match load_offsets(client, config, &assignments) {
            // ~ the metadata of the given client may be old
            Err(e) if is_stale_metadata_error(&e) => {
                debug!("State::new: refreshing metadata after: {}", e);
                if let Err(refresh_err) = load_metadata(client, &assignments) {
                    warn!("State::new: failed to refresh metadata: {}", refresh_err);
                    return Err(e);
                }
                load_offsets(client, config, &assignments)?
            }
            res => res?,
        };
        let mut known_topic_ids = HashMap::new();
        {
            let md_topics = client.topics();
            for a in assignments.as_slice() {
                if let Some(tid) = md_topics.id(a.topic())
                    && let Some(topic_ref) = assignments.topic_ref(a.topic())
                {
                    known_topic_ids.insert(topic_ref, tid);
                }
            }
        }
        Ok(State {
            assignments,
            fetch_offsets,
            retry_partitions: VecDeque::new(),
            consumed_offsets,
            known_topic_ids,
        })
    }

    pub fn topic_name(&self, assignment: AssignmentRef) -> &str {
        self.assignments[assignment].topic()
    }

    pub fn topic_ref(&self, name: &str) -> Option<AssignmentRef> {
        self.assignments.topic_ref(name)
    }

    /// Returns a wrapper around `self.fetch_offsets` for nice dumping
    /// in debug messages
    pub fn fetch_offsets_debug(&self) -> OffsetsMapDebug<'_, FetchState> {
        OffsetsMapDebug {
            state: self,
            offsets: &self.fetch_offsets,
        }
    }

    pub fn consumed_offsets_debug(&self) -> OffsetsMapDebug<'_, ConsumedOffset> {
        OffsetsMapDebug {
            state: self,
            offsets: &self.consumed_offsets,
        }
    }
}

/// Whether new metadata may solve the error, e.g. because it tells the new
/// leader of a partition.
pub(super) fn is_stale_metadata_error(err: &Error) -> bool {
    matches!(err, Error::Io(_))
        || unwrap_kafka_code(err).is_some_and(KafkaCode::invalidates_metadata)
}

/// Loads the current metadata of the assigned topics.
pub(super) fn load_metadata(client: &mut KafkaClient, assignments: &Assignments) -> Result<()> {
    let topics: Vec<&str> = assignments
        .as_slice()
        .iter()
        .map(Assignment::topic)
        .collect();
    client.load_metadata_no_auto_create(&topics)
}

type PartitionMap<T> = HashMap<TopicPartition, T, PartitionHasher>;

/// Loads the consumed offsets of the group and the offsets to fetch from.
fn load_offsets(
    client: &mut KafkaClient,
    config: &Config,
    assignments: &Assignments,
) -> Result<(PartitionMap<ConsumedOffset>, PartitionMap<FetchState>)> {
    let mut subscriptions = Vec::with_capacity(assignments.as_slice().len());
    for a in assignments.as_slice() {
        subscriptions.push(determine_partitions(a, &client.topics())?);
    }
    let n = subscriptions.iter().map(|s| s.partitions.len()).sum();
    let mut consumed =
        load_consumed_offsets(client, &config.group, assignments, &subscriptions, n)?;
    let fetch_next = load_fetch_states(client, config, assignments, &subscriptions, &mut consumed)?;
    Ok((consumed, fetch_next))
}

// Specifies the actual partitions of a topic to be consumed
struct Subscription<'a> {
    assignment: &'a Assignment, // the assignment - user configuration
    partitions: Vec<i32>,       // the actual partitions to be consumed
}

/// Determines the partitions to be consumed according to the
/// specified topic and requested partitions configuration. Returns an
/// ordered list of the partition ids to consume.
fn determine_partitions<'a>(
    assignment: &'a Assignment,
    metadata: &Topics<'_>,
) -> Result<Subscription<'a>> {
    let topic = assignment.topic();
    let req_partitions = assignment.partitions();

    let avail_partitions = metadata.partitions(topic).ok_or_else(|| {
        debug!(
            "determine_partitions: no such topic: {} (all metadata: {:?})",
            topic, metadata
        );
        Error::Kafka(KafkaCode::UnknownTopicOrPartition)
    })?;

    let ps = if req_partitions.is_empty() {
        // ~ no partitions configured ... subscribe to all partitions, requiring
        // every partition to have an assigned leader rather than silently
        // dropping leaderless partitions for the lifetime of the consumer.
        if avail_partitions.is_empty() {
            return Err(Error::Kafka(KafkaCode::UnknownTopicOrPartition));
        }
        let mut ps: Vec<i32> = Vec::with_capacity(avail_partitions.len());
        for part in &avail_partitions {
            if !part.is_available() {
                debug!(
                    "determine_partitions: partition has no leader: \"{}:{}\"",
                    topic,
                    part.id()
                );
                return Err(Error::Kafka(KafkaCode::LeaderNotAvailable));
            }
            ps.push(part.id());
        }
        ps
    } else {
        // ~ validate that all partitions we're going to consume exist and are
        // currently available (have an assigned leader)
        let mut ps: Vec<i32> = Vec::with_capacity(req_partitions.len());
        for &p in req_partitions {
            match avail_partitions.partition(p) {
                None => {
                    debug!(
                        "determine_partitions: no such partition: \"{}:{}\" \
                            (all metadata: {:?})",
                        topic, p, metadata
                    );
                    return Err(Error::Kafka(KafkaCode::UnknownTopicOrPartition));
                }
                Some(part) if !part.is_available() => {
                    debug!(
                        "determine_partitions: partition has no leader: \"{}:{}\"",
                        topic, p
                    );
                    return Err(Error::Kafka(KafkaCode::LeaderNotAvailable));
                }
                Some(_) => ps.push(p),
            }
        }
        ps
    };
    Ok(Subscription {
        assignment,
        partitions: ps,
    })
}

// Fetches the so-far commited/consumed offsets for the configured
// group/topic/partitions.
fn load_consumed_offsets(
    client: &mut KafkaClient,
    group: &str,
    assignments: &Assignments,
    subscriptions: &[Subscription<'_>],
    result_capacity: usize,
) -> Result<HashMap<TopicPartition, ConsumedOffset, PartitionHasher>> {
    assert!(!subscriptions.is_empty());
    // ~ pre-allocate the right size
    let mut offs = HashMap::with_capacity_and_hasher(result_capacity, PartitionHasher::default());
    // ~ no group, no persisted consumed offsets
    if group.is_empty() {
        return Ok(offs);
    }
    // ~ otherwise try load them for the group
    let tpos = client.fetch_group_offsets(
        group,
        subscriptions.iter().flat_map(|s| {
            let topic = s.assignment.topic();
            s.partitions
                .iter()
                .map(move |&p| FetchGroupOffset::new(topic, p))
        }),
    )?;
    for (topic, pos) in tpos {
        let topic_ref = assignments.topic_ref(&topic).ok_or(Error::CodecError)?;
        for po in pos {
            if po.offset == -1 {
                continue;
            }
            if po.offset < -1 {
                return Err(Error::CodecError);
            }
            offs.insert(
                TopicPartition {
                    topic_ref,
                    partition: po.partition,
                },
                // the committed offset is the next message to be fetched, so
                // the last consumed message is that - 1
                ConsumedOffset {
                    offset: po.offset - 1,
                    dirty: false,
                },
            );
        }
    }

    debug!("load_consumed_offsets: constructed consumed: {:#?}", offs);

    Ok(offs)
}

/// Loads the offset of each given partition, in the same order.
fn load_partition_offsets(
    client: &mut KafkaClient,
    partitions: &[(&str, i32)],
    offset: FetchOffset,
) -> Result<Vec<i64>> {
    let loaded = client.list_partition_offsets(partitions, offset)?;
    let loaded: HashMap<(&str, i32), i64> = loaded
        .iter()
        .flat_map(|(t, ps)| {
            ps.iter()
                .map(move |p| ((t.as_str(), p.partition), p.offset))
        })
        .collect();
    partitions
        .iter()
        .map(|tp| loaded.get(tp).copied())
        .collect::<Option<_>>()
        .ok_or(Error::Kafka(KafkaCode::LeaderNotAvailable))
}

/// Loads the offset to start from for each given partition, in the same order.
pub(super) fn load_start_offsets(
    client: &mut KafkaClient,
    partitions: &[(&str, i32)],
    offset: FetchOffset,
) -> Result<Vec<i64>> {
    // ~ Kafka returns -1 when no record has the requested time or a later one;
    // start from the latest offset then. Load it before the lookup, otherwise
    // records which arrive in between are skipped.
    let latest = match offset {
        FetchOffset::ByTime(_) => load_partition_offsets(client, partitions, FetchOffset::Latest)?,
        FetchOffset::Earliest | FetchOffset::Latest => Vec::new(),
    };
    let mut offsets = load_partition_offsets(client, partitions, offset)?;
    for (offset, latest) in offsets.iter_mut().zip(latest) {
        if *offset == -1 {
            *offset = latest;
        }
    }
    if offsets.iter().any(|&o| o < 0) {
        return Err(Error::CodecError);
    }
    Ok(offsets)
}

fn committed_next_offset_in_range(
    consumed_offset: Option<i64>,
    e_off: i64,
    l_off: i64,
) -> Option<i64> {
    let next_offset = consumed_offset?.checked_add(1)?;
    if e_off >= 0 && l_off >= 0 && next_offset >= e_off && next_offset <= l_off {
        Some(next_offset)
    } else {
        None
    }
}

fn resolve_committed_or_fallback_offset(
    consumed_offset: Option<i64>,
    e_off: i64,
    l_off: i64,
    fallback_offset: FetchOffset,
    by_time_offset: Option<i64>,
) -> Result<i64> {
    if e_off < 0 || l_off < 0 {
        return Err(Error::Kafka(KafkaCode::LeaderNotAvailable));
    }

    if let Some(next_offset) = committed_next_offset_in_range(consumed_offset, e_off, l_off) {
        return Ok(next_offset);
    }

    match fallback_offset {
        FetchOffset::Latest => Ok(l_off),
        FetchOffset::Earliest => Ok(e_off),
        FetchOffset::ByTime(_) => match by_time_offset {
            Some(offset) if offset >= 0 => Ok(offset),
            // Kafka returns -1 when no record has timestamp >= requested time;
            // fall back to latest so polling begins at newly arriving records.
            Some(-1) => Ok(l_off),
            Some(_) => Err(Error::CodecError),
            None => Err(Error::Kafka(KafkaCode::LeaderNotAvailable)),
        },
    }
}

/// Fetches the "next fetch" offsets/states based on the specified
/// subscriptions and the given consumed offsets.
fn load_fetch_states(
    client: &mut KafkaClient,
    config: &Config,
    assignments: &Assignments,
    subscriptions: &[Subscription<'_>],
    consumed_offsets: &mut PartitionMap<ConsumedOffset>,
) -> Result<PartitionMap<FetchState>> {
    let max_bytes = client.fetch_max_bytes_per_partition();
    let partitions: Vec<(&str, i32)> = subscriptions
        .iter()
        .flat_map(|s| s.partitions.iter().map(|&p| (s.assignment.topic(), p)))
        .collect();
    let tps = partitions.iter().map(|&(topic, partition)| TopicPartition {
        topic_ref: assignments
            .topic_ref(topic)
            .expect("unassigned subscription"),
        partition,
    });
    let fetch_state = |offset| FetchState {
        offset,
        max_bytes,
        needs_reset: false,
    };

    if consumed_offsets.is_empty() {
        // ~ if there are no offsets on behalf of the consumer
        // group - if any - we can directly use the fallback offsets.
        let offsets = load_start_offsets(client, &partitions, config.fallback_offset)?;
        return Ok(tps.zip(offsets.into_iter().map(fetch_state)).collect());
    }

    // fetch the earliest and latest available offsets
    let latest = load_partition_offsets(client, &partitions, FetchOffset::Latest)?;
    let earliest = load_partition_offsets(client, &partitions, FetchOffset::Earliest)?;
    let mut by_time = None;
    let mut fetch_offsets =
        HashMap::with_capacity_and_hasher(partitions.len(), PartitionHasher::default());
    // ~ for each subscribed partition if we have a
    // consumed_offset verify its next offset (consumed_offset + 1)
    // is in the [earliest, latest] range and use it.
    for (i, tp) in tps.enumerate() {
        let (e_off, l_off) = (earliest[i], latest[i]);
        let co = consumed_offsets.get(&tp).map(|c| c.offset);
        let in_range = committed_next_offset_in_range(co, e_off, l_off).is_some();
        let by_time_offset =
            if !in_range && matches!(config.fallback_offset, FetchOffset::ByTime(_)) {
                if by_time.is_none() {
                    by_time = Some(load_partition_offsets(
                        client,
                        &partitions,
                        config.fallback_offset,
                    )?);
                }
                by_time.as_ref().map(|offsets| offsets[i])
            } else {
                None
            };

        let offset = resolve_committed_or_fallback_offset(
            co,
            e_off,
            l_off,
            config.fallback_offset,
            by_time_offset,
        )?;
        if !in_range {
            // Drop out-of-range startup committed offsets so `consume_message`
            // and `commit_consumed` are not permanently blocked by a higher
            // stale offset (e.g. after topic recreation or truncation).
            consumed_offsets.remove(&tp);
        }
        fetch_offsets.insert(tp, fetch_state(offset));
    }
    Ok(fetch_offsets)
}

pub struct OffsetsMapDebug<'a, T> {
    state: &'a State,
    offsets: &'a HashMap<TopicPartition, T, PartitionHasher>,
}

impl<T: fmt::Debug> fmt::Debug for OffsetsMapDebug<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{{")?;
        for (i, (tp, v)) in self.offsets.iter().enumerate() {
            if i != 0 {
                write!(f, ", ")?;
            }
            let topic = self.state.topic_name(tp.topic_ref);
            write!(f, "\"{}:{}\": {:?}", topic, tp.partition, v)?;
        }
        write!(f, "}}")
    }
}

struct TopicPartitionsDebug<'a> {
    state: &'a State,
    tps: &'a VecDeque<TopicPartition>,
}

impl fmt::Debug for TopicPartitionsDebug<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[")?;
        for (i, tp) in self.tps.iter().enumerate() {
            if i != 0 {
                write!(f, ", ")?;
            }
            write!(
                f,
                "\"{}:{}\"",
                self.state.topic_name(tp.topic_ref),
                tp.partition
            )?;
        }
        write!(f, "]")
    }
}

#[cfg(test)]
mod tests {
    use super::{determine_partitions, resolve_committed_or_fallback_offset};
    use crate::client::{FetchOffset, KafkaClient};
    use crate::consumer::assignment;
    use crate::error::{Error, KafkaCode};
    use std::collections::HashMap;

    #[test]
    fn committed_offset_equal_to_earliest_is_in_range() {
        // Simulates `kafka-consumer-groups --reset-offsets --to-earliest` or
        // log retention advancing up to the consumer's committed offset (100).
        // Stored `consumed_offset` is `committed - 1 = 99`.
        let next =
            resolve_committed_or_fallback_offset(Some(99), 100, 150, FetchOffset::Latest, None)
                .unwrap();
        assert_eq!(next, 100);
    }

    #[test]
    fn committed_offset_zero_is_in_range() {
        // Committed offset 0 -> stored consumed_offset is -1, next offset is 0.
        let next = resolve_committed_or_fallback_offset(Some(-1), 0, 50, FetchOffset::Latest, None)
            .unwrap();
        assert_eq!(next, 0);
    }

    #[test]
    fn committed_offset_equal_to_latest_is_in_range() {
        // Caught up to end of partition (committed 150 == latest 150).
        let next =
            resolve_committed_or_fallback_offset(Some(149), 100, 150, FetchOffset::Earliest, None)
                .unwrap();
        assert_eq!(next, 150);

        // Empty partition after retention where earliest == latest == committed.
        let next =
            resolve_committed_or_fallback_offset(Some(99), 100, 100, FetchOffset::Earliest, None)
                .unwrap();
        assert_eq!(next, 100);
    }

    #[test]
    fn out_of_range_committed_offset_uses_fallback() {
        // Behind retention (committed 50 < earliest 100).
        assert_eq!(
            resolve_committed_or_fallback_offset(Some(49), 100, 150, FetchOffset::Earliest, None)
                .unwrap(),
            100
        );
        assert_eq!(
            resolve_committed_or_fallback_offset(Some(49), 100, 150, FetchOffset::Latest, None)
                .unwrap(),
            150
        );
        // Ahead of latest (committed 200 > latest 150).
        assert_eq!(
            resolve_committed_or_fallback_offset(Some(199), 100, 150, FetchOffset::Latest, None)
                .unwrap(),
            150
        );
    }

    #[test]
    fn by_time_fallback_handles_found_and_not_found() {
        // Uncommitted partition with ByTime fallback returning a concrete offset.
        assert_eq!(
            resolve_committed_or_fallback_offset(None, 10, 50, FetchOffset::ByTime(1234), Some(25))
                .unwrap(),
            25
        );
        // Kafka returns -1 when no record has timestamp >= requested time -> fall back to latest.
        assert_eq!(
            resolve_committed_or_fallback_offset(None, 10, 50, FetchOffset::ByTime(9999), Some(-1))
                .unwrap(),
            50
        );
    }

    #[test]
    fn missing_broker_offsets_return_leader_not_available() {
        assert!(matches!(
            resolve_committed_or_fallback_offset(None, -1, 50, FetchOffset::Latest, None),
            Err(Error::Kafka(KafkaCode::LeaderNotAvailable))
        ));
        assert!(matches!(
            resolve_committed_or_fallback_offset(None, 10, -1, FetchOffset::Latest, None),
            Err(Error::Kafka(KafkaCode::LeaderNotAvailable))
        ));
    }

    #[test]
    fn determine_partitions_errors_on_unknown_topic() {
        let client = KafkaClient::new(Vec::new());
        let assignments = assignment::from_map(HashMap::from([("missing".to_owned(), vec![])]));
        let err = determine_partitions(&assignments.as_slice()[0], &client.topics())
            .err()
            .unwrap();
        assert!(matches!(
            err,
            Error::Kafka(KafkaCode::UnknownTopicOrPartition)
        ));
    }

    #[test]
    fn determine_partitions_rejects_leaderless_partition_on_whole_topic() {
        use std::net::TcpListener;
        use std::thread;

        use crate::codecs::Writer;
        use crate::test_support::{encode_api_versions_v4, read_frame, write_frame};
        use crate::utils::TopicId;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = i32::from(addr.port());

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => {
                        // Two partitions: p0 has leader 1, p1 is leaderless (-1).
                        let mut buf = Vec::new();
                        let mut w = Writer::new(&mut buf, true);
                        w.i32(corr);
                        w.tags(); // ResponseHeader v1
                        w.i32(0); // throttle_time_ms
                        w.array_len(1).unwrap(); // brokers
                        w.i32(1);
                        w.string("127.0.0.1").unwrap();
                        w.i32(port);
                        w.nullable_string(None).unwrap(); // rack
                        w.tags();
                        w.nullable_string(Some("cluster")).unwrap();
                        w.i32(1); // controller_id
                        w.array_len(1).unwrap(); // topics
                        w.i16(0); // topic error
                        w.nullable_string(Some("t1")).unwrap();
                        w.uuid(TopicId::from_bytes([1; 16]));
                        w.bool(false); // is_internal
                        w.array_len(2).unwrap(); // partitions
                        for (pid, leader) in [(0i32, 1i32), (1i32, -1i32)] {
                            w.i16(0);
                            w.i32(pid);
                            w.i32(leader);
                            w.i32(0); // leader_epoch
                            w.array_len(0).unwrap(); // replicas
                            w.array_len(0).unwrap(); // isr
                            w.array_len(0).unwrap(); // offline_replicas
                            w.tags();
                        }
                        w.i32(0); // topic_authorized_operations
                        w.tags();
                        w.i16(0); // v13 top-level error_code
                        w.tags();
                        buf
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
        });

        let mut client = KafkaClient::new(vec![addr.to_string()]);
        client.load_metadata_all().unwrap();
        let assignments = assignment::from_map(HashMap::from([("t1".to_owned(), vec![])]));
        let err = determine_partitions(&assignments.as_slice()[0], &client.topics())
            .err()
            .unwrap();
        drop(client);
        server.join().unwrap();

        assert!(matches!(err, Error::Kafka(KafkaCode::LeaderNotAvailable)));
    }
}
