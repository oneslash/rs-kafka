use std::collections::hash_map::{Entry, HashMap, Keys};
use std::convert::AsRef;
use std::slice;

use crate::error::{Error, KafkaCode, Result};
use crate::protocol;

#[derive(Debug)]
pub struct ClientState {
    // ~ the last correlation used when communicating with kafka
    // (see `#next_correlation_id`)
    correlation: i32,

    // ~ a list of known brokers referred to by the index in this
    // vector.  This index is also referred to as `BrokerRef` and is
    // enforced by this module.
    //
    // Note: loading of additional topic metadata must preserve
    // already present brokers in this vector at their position.
    // See `ClientState::update_metadata`
    brokers: Vec<Broker>,

    // ~ a mapping of topic to information about its partitions
    topic_partitions: HashMap<String, TopicPartitions>,

    // ~ a mapping of groups to their coordinators
    group_coordinators: HashMap<String, BrokerRef>,
}

// --------------------------------------------------------------------

// ~ note: this type is re-exported to the crate's public api through
// client::metadata
/// Describes a Kafka broker node `kafkang` is communicating with.
#[derive(Clone, Debug)]
pub struct Broker {
    /// The identifier of this broker as understood in a Kafka
    /// cluster.
    node_id: i32,
    /// "host:port" of this broker. This information is advertised by
    /// and originating from Kafka cluster itself.
    host: String,
}

impl Broker {
    /// Retrieves the `node_id` of this broker as identified with the
    /// remote Kafka cluster.
    #[inline]
    #[must_use]
    pub fn id(&self) -> i32 {
        self.node_id
    }

    /// Retrieves the host:port of the this Kafka broker.
    #[inline]
    #[must_use]
    pub fn host(&self) -> &str {
        &self.host
    }
}

// See `Brokerref`
const UNKNOWN_BROKER_INDEX: u32 = u32::MAX;

/// ~ A custom identifier for a broker.  This type hides the fact that
/// a `TopicPartition` references a `Broker` indirectly, loosely
/// through an index, thereby being able to share broker data without
/// having to fallback to `Rc` or `Arc` or otherwise fighting the
/// borrowck.
// ~ The value `UNKNOWN_BROKER_INDEX` is artificial and represents an
// index to an unknown broker (aka the null value.) Code indexing
// `self.brokers` using a `BrokerRef` _must_ check against this
// constant and/or treat it conditionally.
#[derive(Debug, Copy, Clone)]
pub struct BrokerRef {
    index: u32,
}

impl BrokerRef {
    // ~ private constructor on purpose
    fn new(index: u32) -> Self {
        BrokerRef { index }
    }

    fn index(self) -> usize {
        self.index as usize
    }

    fn set(&mut self, other: BrokerRef) {
        if self.index != other.index {
            self.index = other.index;
        }
    }

    fn set_unknown(&mut self) {
        self.set(BrokerRef::new(UNKNOWN_BROKER_INDEX));
    }
}

// --------------------------------------------------------------------

/// A representation of partitions for a single topic.
#[derive(Clone, Debug)]
pub struct TopicPartitions {
    // ~ This list keeps information about each partition of the
    // corresponding topic - even about partitions currently without a
    // leader.  The index into this list specifies the partition
    // identifier.  (This works due to Kafka numbering partitions 0..N
    // where N is the number of partitions of the topic.)
    partitions: Vec<TopicPartition>,
}

impl TopicPartitions {
    /// Creates a new partitions vector with all partitions leaderless
    fn new_with_partitions(n: usize) -> TopicPartitions {
        TopicPartitions {
            partitions: (0..n).map(|_| TopicPartition::new()).collect(),
        }
    }

    pub fn len(&self) -> usize {
        self.partitions.len()
    }

    pub fn is_empty(&self) -> bool {
        self.partitions.is_empty()
    }

    pub fn partition(&self, partition_id: i32) -> Option<&TopicPartition> {
        self.partitions.get(partition_id as usize)
    }

    pub fn iter(&self) -> TopicPartitionIter<'_> {
        self.into_iter()
    }
}

impl<'a> IntoIterator for &'a TopicPartitions {
    type Item = (i32, &'a TopicPartition);
    type IntoIter = TopicPartitionIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        TopicPartitionIter {
            partition_id: 0,
            iter: self.partitions.iter(),
        }
    }
}

/// Metadata for a single topic partition.
#[derive(Clone, Debug)]
pub struct TopicPartition {
    broker: BrokerRef,
}

impl TopicPartition {
    fn new() -> TopicPartition {
        TopicPartition {
            broker: BrokerRef::new(UNKNOWN_BROKER_INDEX),
        }
    }

    pub fn broker<'a>(&self, state: &'a ClientState) -> Option<&'a Broker> {
        state.brokers.get(self.broker.index())
    }
}

/// An iterator over a topic's partitions.
pub struct TopicPartitionIter<'a> {
    iter: slice::Iter<'a, TopicPartition>,
    partition_id: i32,
}

impl<'a> Iterator for TopicPartitionIter<'a> {
    type Item = (i32, &'a TopicPartition);
    fn next(&mut self) -> Option<Self::Item> {
        self.iter.next().map(|tp| {
            let partition_id = self.partition_id;
            self.partition_id += 1;
            (partition_id, tp)
        })
    }
}

// --------------------------------------------------------------------

// ~ note: this type is re-exported to the crate's public api through
// client::metadata
/// An iterator over the topic names.
pub struct TopicNames<'a> {
    iter: Keys<'a, String, TopicPartitions>,
}

impl<'a> Iterator for TopicNames<'a> {
    type Item = &'a str;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.iter.next().map(AsRef::as_ref)
    }
}

impl Default for ClientState {
    fn default() -> Self {
        Self::new()
    }
}

impl ClientState {
    pub fn new() -> Self {
        ClientState {
            correlation: 0,
            brokers: Vec::new(),
            topic_partitions: HashMap::new(),
            group_coordinators: HashMap::new(),
        }
    }

    pub fn num_topics(&self) -> usize {
        self.topic_partitions.len()
    }

    pub fn contains_topic(&self, topic: &str) -> bool {
        self.topic_partitions.contains_key(topic)
    }

    pub fn contains_topic_partition(&self, topic: &str, partition_id: i32) -> bool {
        self.topic_partitions
            .get(topic)
            .and_then(|tp| tp.partition(partition_id))
            .is_some()
    }

    pub fn broker_hosts(&self) -> Vec<String> {
        self.brokers.iter().map(|b| b.host.clone()).collect()
    }

    pub fn topic_names(&self) -> TopicNames<'_> {
        TopicNames {
            iter: self.topic_partitions.keys(),
        }
    }

    // exposed for the sake of the metadata module
    pub fn topic_partitions(&self) -> &HashMap<String, TopicPartitions> {
        &self.topic_partitions
    }

    pub fn partitions_for<'a>(&'a self, topic: &str) -> Option<&'a TopicPartitions> {
        self.topic_partitions.get(topic)
    }

    pub fn next_correlation_id(&mut self) -> i32 {
        self.correlation = (self.correlation + 1) % (1i32 << 30);
        self.correlation
    }

    pub fn find_broker<'a>(&'a self, topic: &str, partition_id: i32) -> Option<&'a str> {
        self.topic_partitions
            .get(topic)
            .and_then(|tp| tp.partition(partition_id))
            .and_then(|p| p.broker(self))
            .map(|b| &b.host[..])
    }

    /// Clears all metadata.
    pub fn clear_metadata(&mut self) {
        // ~ important to clear all three since `topic_partitions` and
        // `group_coordinators` reference `brokers` through `BrokerRef`
        self.topic_partitions.clear();
        self.group_coordinators.clear();
        self.brokers.clear();
    }

    /// Loads new and updates existing metadata from the given
    /// metadata response.
    pub fn update_metadata(&mut self, md: protocol::MetadataResponse) -> Result<()> {
        debug!("updating metadata from: {:?}", md);

        let mut brokers_state = self.brokers.clone();
        let mut topic_partitions = self.topic_partitions.clone();

        // ~ register new brokers with self.brokers and obtain an
        // index over them by broker-node-id
        let brokers = Self::update_brokers(&mut brokers_state, &md);

        // ~ now update partitions
        for t in md.topics {
            if let Some(err_code) = KafkaCode::from_protocol(t.error) {
                match err_code {
                    KafkaCode::UnknownTopicOrPartition
                    | KafkaCode::TopicAuthorizationFailed
                    | KafkaCode::InvalidTopic => {
                        debug!(
                            "update_metadata: removing/skipping topic '{}' due to {:?}",
                            t.topic, err_code
                        );
                        topic_partitions.remove(&t.topic);
                    }
                    _ => {
                        debug!(
                            "update_metadata: skipping topic '{}' with transient error {:?}",
                            t.topic, err_code
                        );
                    }
                }
                continue;
            }
            // ~ get a mutable reference to the partitions vector
            // (maintained in self.topic_partitions) for the topic
            let tps = match topic_partitions.entry(t.topic) {
                Entry::Occupied(e) => {
                    let ps = &mut e.into_mut().partitions;
                    match (ps.len(), t.partitions.len()) {
                        (n, m) if n > m => ps.truncate(m),
                        (n, m) if n < m => {
                            ps.reserve(m - n);
                            for _ in 0..(m - n) {
                                ps.push(TopicPartition::new());
                            }
                        }
                        _ => {}
                    }
                    ps
                }
                Entry::Vacant(e) => {
                    &mut e
                        .insert(TopicPartitions::new_with_partitions(t.partitions.len()))
                        .partitions
                }
            };
            // ~ sync the partitions vector with the new information
            for partition in t.partitions {
                let partition_id = usize::try_from(partition.id).map_err(|_| Error::CodecError)?;
                if partition_id >= tps.len() {
                    return Err(Error::CodecError);
                }
                let tp = &mut tps[partition_id];
                if let Some(bref) = brokers.get(&partition.leader) {
                    tp.broker.set(*bref);
                } else {
                    tp.broker.set_unknown();
                }
            }
        }
        self.brokers = brokers_state;
        self.topic_partitions = topic_partitions;
        Ok(())
    }

    /// Updates self.brokers from the given metadata returning an
    /// index `NodeId -> BrokerRef`
    fn update_brokers(
        brokers_state: &mut Vec<Broker>,
        md: &protocol::MetadataResponse,
    ) -> HashMap<i32, BrokerRef> {
        // ~ build an index of the already loaded brokers -- if any
        let mut brokers = HashMap::with_capacity(brokers_state.len() + md.brokers.len());
        for (i, broker) in (0u32..).zip(brokers_state.iter()) {
            brokers.insert(broker.node_id, BrokerRef::new(i));
        }

        // ~ now add new brokers or updated existing ones while
        // keeping the above 'broker' index up-to-date
        for broker in &md.brokers {
            let broker_host = format_host_port(&broker.host, broker.port);
            match brokers.entry(broker.node_id) {
                Entry::Occupied(e) => {
                    // ~ verify our information of the already tracked
                    // broker is up-to-date
                    let bref = *e.get();
                    let b = &mut brokers_state[bref.index()];
                    if b.host != broker_host {
                        b.host = broker_host;
                    }
                }
                Entry::Vacant(e) => {
                    // ~ insert the new broker
                    let new_index = brokers_state.len();
                    brokers_state.push(Broker {
                        node_id: broker.node_id,
                        host: broker_host,
                    });
                    // ~ track the pushed broker's index
                    e.insert(BrokerRef::new(new_index as u32));
                }
            }
        }
        brokers
    }

    /// ~ Retrieves the host:port of the coordinator for the specified
    /// group - if any.
    pub fn group_coordinator<'a>(&'a self, group: &str) -> Option<&'a str> {
        self.group_coordinators
            .get(group)
            .and_then(|b| self.brokers.get(b.index()))
            .map(|b| &b.host[..])
    }

    /// ~ Removes the current coordinator - if any - for the specified
    /// group.
    pub fn remove_group_coordinator(&mut self, group: &str) {
        self.group_coordinators.remove(group);
    }

    /// ~ Updates the coordinator for the specified group and returns
    /// the coordinator host as if `group_coordinator` would have
    /// been called subsequently.
    pub fn set_group_coordinator<'a>(
        &'a mut self,
        group: &str,
        gc: &protocol::GroupCoordinatorResponse,
    ) -> &'a str {
        debug!(
            "set_group_coordinator: registering coordinator for '{}': {:?}",
            group, gc
        );

        let group_host = format_host_port(&gc.host, gc.port);
        // ~ try to find an already existing broker
        let mut broker_ref = BrokerRef::new(UNKNOWN_BROKER_INDEX);
        for (i, broker) in (0u32..).zip(self.brokers.iter_mut()) {
            if gc.broker_id == broker.node_id {
                if group_host != broker.host {
                    warn!(
                        "set_group_coordinator: coord_host({}) != broker_host({}) for \
                           broker_id({})!",
                        group_host, broker.host, broker.node_id
                    );
                    broker.host.clone_from(&group_host);
                }
                broker_ref.index = i;
                break;
            }
        }
        // ~ if not found, add it to the list of known brokers
        if broker_ref.index == UNKNOWN_BROKER_INDEX {
            broker_ref.index = self.brokers.len() as u32;
            self.brokers.push(Broker {
                node_id: gc.broker_id,
                host: group_host,
            });
        }
        self.group_coordinators.insert(group.to_owned(), broker_ref);
        &self.brokers[broker_ref.index()].host
    }
}

fn format_host_port(host: &str, port: i32) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

#[cfg(test)]
mod tests {
    use super::ClientState;
    use crate::protocol;
    use crate::protocol::metadata as md;

    fn new_partition(id: i32, leader: i32) -> md::PartitionMetadata {
        md::PartitionMetadata {
            error: 0,
            id,
            leader,
            leader_epoch: 0,
            replicas: vec![],
            isr: vec![],
            offline_replicas: vec![],
        }
    }

    /// Utility to sort the given vector and return it.
    fn sorted<O: Ord>(mut xs: Vec<O>) -> Vec<O> {
        xs.sort();
        xs
    }

    // mock data for an initial kafka metadata response
    fn metadata_response_initial() -> protocol::MetadataResponse {
        protocol::MetadataResponse {
            header: protocol::HeaderResponse { correlation: 1 },
            throttle_time_ms: 0,
            brokers: vec![
                md::BrokerMetadata {
                    node_id: 10,
                    host: "gin1.dev".to_owned(),
                    port: 1234,
                    rack: String::new(),
                },
                md::BrokerMetadata {
                    node_id: 50,
                    host: "gin2.dev".to_owned(),
                    port: 9876,
                    rack: String::new(),
                },
                md::BrokerMetadata {
                    node_id: 30,
                    host: "gin3.dev".to_owned(),
                    port: 9092,
                    rack: String::new(),
                },
            ],
            cluster_id: String::new(),
            controller_id: -1,
            topics: vec![
                md::TopicMetadata {
                    error: 0,
                    topic: "tee-one".to_owned(),
                    is_internal: 0,
                    partitions: vec![
                        new_partition(0, 50),
                        new_partition(1, 10),
                        new_partition(2, 30),
                        new_partition(3, -1),
                        new_partition(4, 50),
                    ],
                    topic_authorized_operations: 0,
                },
                md::TopicMetadata {
                    error: 0,
                    topic: "tee-two".to_owned(),
                    is_internal: 0,
                    partitions: vec![
                        new_partition(0, 30),
                        new_partition(1, -1),
                        new_partition(2, -1),
                        new_partition(3, 10),
                    ],
                    topic_authorized_operations: 0,
                },
                md::TopicMetadata {
                    error: 0,
                    topic: "tee-three".to_owned(),
                    is_internal: 0,
                    partitions: vec![],
                    topic_authorized_operations: 0,
                },
            ],
            cluster_authorized_operations: 0,
        }
    }

    fn assert_partitions(
        state: &ClientState,
        topic: &str,
        expected: &[(i32, Option<(i32, &str)>)],
    ) {
        let partitions = state.partitions_for(topic).unwrap();
        assert_eq!(expected.len(), partitions.len());
        assert_eq!(expected.is_empty(), partitions.is_empty());
        assert_eq!(
            expected,
            &partitions
                .iter()
                .map(|(id, tp)| {
                    let broker = tp.broker(state).map(|b| (b.id(), b.host()));
                    // ~ verify that find_broker delivers the same information
                    assert_eq!(broker.map(|b| b.1), state.find_broker(topic, id));
                    (id, broker)
                })
                .collect::<Vec<_>>()[..]
        );
    }

    fn assert_initial_metadata_load(state: &ClientState) {
        assert_eq!(
            vec!["tee-one", "tee-three", "tee-two"],
            sorted(state.topic_names().collect::<Vec<_>>())
        );
        assert_eq!(3, state.num_topics());

        assert!(state.contains_topic("tee-one"));
        assert!(state.partitions_for("tee-one").is_some());

        assert!(state.contains_topic("tee-two"));
        assert!(state.partitions_for("tee-two").is_some());

        assert!(state.contains_topic("tee-three"));
        assert!(state.partitions_for("tee-three").is_some());

        assert!(!state.contains_topic("foobar"));
        assert!(state.partitions_for("foobar").is_none());

        assert_partitions(
            state,
            "tee-one",
            &[
                (0, Some((50, "gin2.dev:9876"))),
                (1, Some((10, "gin1.dev:1234"))),
                (2, Some((30, "gin3.dev:9092"))),
                (3, None),
                (4, Some((50, "gin2.dev:9876"))),
            ],
        );
        assert_partitions(
            state,
            "tee-two",
            &[
                (0, Some((30, "gin3.dev:9092"))),
                (1, None),
                (2, None),
                (3, Some((10, "gin1.dev:1234"))),
            ],
        );
        assert_partitions(state, "tee-three", &[]);
    }

    fn metadata_response_update() -> protocol::MetadataResponse {
        protocol::MetadataResponse {
            header: protocol::HeaderResponse { correlation: 2 },
            throttle_time_ms: 0,
            brokers: vec![
                md::BrokerMetadata {
                    node_id: 10,
                    host: "gin1.dev".to_owned(),
                    port: 1234,
                    rack: String::new(),
                },
                // note: compared to the initial metadata
                // response this broker moved to a different
                // machine
                md::BrokerMetadata {
                    node_id: 50,
                    host: "aladin1.dev".to_owned(),
                    port: 9091,
                    rack: String::new(),
                },
                md::BrokerMetadata {
                    node_id: 30,
                    host: "gin3.dev".to_owned(),
                    port: 9092,
                    rack: String::new(),
                },
            ],
            cluster_id: String::new(),
            controller_id: -1,
            // metadata for topic "tee-two" only
            topics: vec![md::TopicMetadata {
                error: 0,
                topic: "tee-two".to_owned(),
                is_internal: 0,
                partitions: vec![
                    new_partition(0, 10),
                    new_partition(1, 10),
                    new_partition(2, 50),
                    new_partition(3, -1),
                    new_partition(4, 30),
                ],
                topic_authorized_operations: 0,
            }],
            cluster_authorized_operations: 0,
        }
    }

    fn assert_updated_metadata_load(state: &ClientState) {
        assert_eq!(
            vec!["tee-one", "tee-three", "tee-two"],
            sorted(state.topic_names().collect::<Vec<_>>())
        );
        assert_eq!(3, state.num_topics());

        assert!(state.contains_topic("tee-one"));
        assert!(state.partitions_for("tee-one").is_some());

        assert!(state.contains_topic("tee-two"));
        assert!(state.partitions_for("tee-two").is_some());

        assert!(state.contains_topic("tee-three"));
        assert!(state.partitions_for("tee-three").is_some());

        assert!(!state.contains_topic("foobar"));
        assert!(state.partitions_for("foobar").is_none());

        assert_partitions(
            state,
            "tee-one",
            &[
                (0, Some((50, "aladin1.dev:9091"))),
                (1, Some((10, "gin1.dev:1234"))),
                (2, Some((30, "gin3.dev:9092"))),
                (3, None),
                (4, Some((50, "aladin1.dev:9091"))),
            ],
        );
        assert_partitions(
            state,
            "tee-two",
            &[
                (0, Some((10, "gin1.dev:1234"))),
                (1, Some((10, "gin1.dev:1234"))),
                (2, Some((50, "aladin1.dev:9091"))),
                (3, None),
                (4, Some((30, "gin3.dev:9092"))),
            ],
        );
        assert_partitions(state, "tee-three", &[]);
    }

    #[test]
    fn test_loading_metadata() {
        let mut state = ClientState::new();
        // Test loading metadata into a new, empty client state.
        state.update_metadata(metadata_response_initial()).unwrap();
        assert_initial_metadata_load(&state);

        // Test loading a metadata update into a client state with
        // already some initial metadata loaded.
        state.update_metadata(metadata_response_update()).unwrap();
        assert_updated_metadata_load(&state);
    }

    #[test]
    fn test_loading_metadata_rejects_negative_partition_id() {
        let mut state = ClientState::new();
        let mut md = metadata_response_initial();
        md.topics[0].partitions[0].id = -1;

        assert!(matches!(
            state.update_metadata(md),
            Err(crate::Error::CodecError)
        ));
        assert_eq!(state.num_topics(), 0);
    }

    #[test]
    fn test_loading_metadata_keeps_existing_state_when_update_is_rejected() {
        let mut state = ClientState::new();
        state.update_metadata(metadata_response_initial()).unwrap();

        let mut md = metadata_response_update();
        md.topics[0].partitions[0].id = -1;

        assert!(matches!(
            state.update_metadata(md),
            Err(crate::Error::CodecError)
        ));
        assert_initial_metadata_load(&state);
    }

    #[test]
    fn test_loading_metadata_rejects_out_of_range_partition_id() {
        let mut state = ClientState::new();
        let mut md = metadata_response_initial();
        md.topics[0].partitions[0].id = 99;

        assert!(matches!(
            state.update_metadata(md),
            Err(crate::Error::CodecError)
        ));
    }

    #[test]
    fn test_contains_topic_partition_checks_partition_existence() {
        let mut state = ClientState::new();
        state.update_metadata(metadata_response_initial()).unwrap();

        assert!(state.contains_topic_partition("tee-one", 0));
        assert!(state.contains_topic_partition("tee-one", 4));
        assert!(!state.contains_topic_partition("tee-one", 5));
        assert!(!state.contains_topic_partition("tee-one", -1));
        assert!(!state.contains_topic_partition("non-existent", 0));
    }

    #[test]
    fn test_clear_metadata_clears_group_coordinators() {
        let mut state = ClientState::new();
        state.update_metadata(metadata_response_initial()).unwrap();
        let gc = protocol::GroupCoordinatorResponse {
            broker_id: 50,
            host: "gin2.dev".to_owned(),
            port: 9876,
            ..Default::default()
        };
        assert_eq!(state.set_group_coordinator("g1", &gc), "gin2.dev:9876");
        assert_eq!(state.group_coordinator("g1"), Some("gin2.dev:9876"));

        state.clear_metadata();
        assert_eq!(state.group_coordinator("g1"), None);

        // Reloading brokers in a different order must not map "g1" to another broker.
        let mut reordered = metadata_response_initial();
        reordered.brokers.reverse();
        state.update_metadata(reordered).unwrap();
        assert_eq!(state.group_coordinator("g1"), None);
    }

    #[test]
    fn test_update_metadata_handles_errored_topics() {
        let mut state = ClientState::new();
        state.update_metadata(metadata_response_initial()).unwrap();

        let err_md = protocol::MetadataResponse {
            header: protocol::HeaderResponse { correlation: 3 },
            brokers: metadata_response_initial().brokers,
            topics: vec![
                md::TopicMetadata {
                    error: crate::error::KafkaCode::UnknownTopicOrPartition.code(),
                    topic: "missing-topic".to_owned(),
                    partitions: vec![],
                    ..Default::default()
                },
                md::TopicMetadata {
                    error: crate::error::KafkaCode::LeaderNotAvailable.code(),
                    topic: "tee-one".to_owned(),
                    partitions: vec![],
                    ..Default::default()
                },
                md::TopicMetadata {
                    error: crate::error::KafkaCode::TopicAuthorizationFailed.code(),
                    topic: "tee-two".to_owned(),
                    partitions: vec![],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        state.update_metadata(err_md).unwrap();

        // Non-existent topics are not inserted with 0 partitions.
        assert!(!state.contains_topic("missing-topic"));
        // Transient topic errors preserve existing cached partitions.
        assert_eq!(state.partitions_for("tee-one").unwrap().len(), 5);
        // Deleted/unauthorized topics drop stale cached leaders instead of keeping them.
        assert!(!state.contains_topic("tee-two"));
    }

    #[test]
    fn test_ipv6_broker_and_coordinator_hosts_are_bracketed() {
        let mut state = ClientState::new();
        let md = protocol::MetadataResponse {
            header: protocol::HeaderResponse { correlation: 1 },
            brokers: vec![md::BrokerMetadata {
                node_id: 1,
                host: "::1".to_owned(),
                port: 9092,
                rack: String::new(),
            }],
            topics: vec![md::TopicMetadata {
                error: 0,
                topic: "v6".to_owned(),
                partitions: vec![new_partition(0, 1)],
                ..Default::default()
            }],
            ..Default::default()
        };
        state.update_metadata(md).unwrap();
        assert_eq!(state.find_broker("v6", 0), Some("[::1]:9092"));

        let gc = protocol::GroupCoordinatorResponse {
            broker_id: 2,
            host: "2001:db8::1".to_owned(),
            port: 9093,
            ..Default::default()
        };
        assert_eq!(
            state.set_group_coordinator("v6-group", &gc),
            "[2001:db8::1]:9093"
        );
    }
}
