//! Kafka Consumer - A higher-level API for consuming kafka topics.
//!
//! A consumer for Kafka topics on behalf of a specified group
//! providing help in offset management.  The consumer requires at
//! least one topic for consumption and allows consuming multiple
//! topics at the same time. Further, clients can restrict the
//! consumer to only specific topic partitions as demonstrated in the
//! following example.
//!
//! # Example
//! ```no_run
//! use kafkang::consumer::{Consumer, FetchOffset, GroupOffsetStorage};
//!
//! let mut consumer =
//!    Consumer::from_hosts(vec!["localhost:9092".to_owned()])
//!       .with_topic_partitions("my-topic".to_owned(), &[0, 1])
//!       .with_fallback_offset(FetchOffset::Earliest)
//!       .with_group("my-group".to_owned())
//!       .with_offset_storage(Some(GroupOffsetStorage::Kafka))
//!       .create()
//!       .unwrap();
//! loop {
//!   for ms in consumer.poll().unwrap().iter() {
//!     for m in ms.messages() {
//!       println!("{:?}", m);
//!     }
//!     consumer.consume_messageset(&ms);
//!   }
//!   consumer.commit_consumed().unwrap();
//! }
//! ```
//!
//! Please refer to the documentation of the individual "with" methods
//! used to set up the consumer. These contain further information or
//! links to such.
//!
//! A call to `.poll()` on the consumer will ask for the next
//! available "chunk of data" for the client code to process.  The
//! returned data are `MessageSet`s. There is at most one for each partition
//! of the consumed topics. Individual messages are embedded in the
//! retrieved messagesets and can be processed using the `messages()`
//! iterator.  Due to this embedding, an individual message's lifetime
//! is bound to the `MessageSet` it is part of. Typically, client
//! code accesses the raw data/bytes, parses it into custom data types,
//! and passes that along for further processing within the application.
//! Although inconvenient, this helps in reducing the number of
//! allocations within the pipeline of processing incoming messages.
//!
//! If the consumer is configured for a non-empty group, it helps in
//! keeping track of already consumed messages by maintaining a map of
//! the consumed offsets.  Messages can be marked "consumed" either
//! through `consume_message` or `consume_messageset` methods.  Once
//! these consumed messages are committed to Kafka using
//! `commit_consumed`, the consumer will start fetching messages from
//! here even after restart.  Since committing is a certain overhead,
//! it is up to the client to decide the frequency of the commits.
//! The consumer will *not* commit any messages to Kafka
//! automatically.
//!
//! The configuration of a group is optional. If the consumer has no
//! group configured, polling and local consumed-offset tracking still
//! work, while `commit_consumed` returns `Err(Error::UnsetGroupId)`.

use std::collections::hash_map::{Entry, HashMap};
use std::slice;

use tracing::{debug, warn};

use crate::client::fetch;
use crate::client::{CommitOffset, FetchPartition, KafkaClient};
use crate::error::{Error, KafkaCode, Result};
use crate::protocol;
use crate::utils::TopicId;

// public re-exports
pub use self::builder::Builder;
use self::state::TopicPartition;
pub use crate::client::FetchOffset;
pub use crate::client::GroupOffsetStorage;
pub use crate::client::fetch::Message;
pub use crate::utils::{Header, TimestampType};

mod assignment;
mod builder;
mod config;
mod state;

/// The default value for `Builder::with_retry_max_bytes_limit`.
pub const DEFAULT_RETRY_MAX_BYTES_LIMIT: i32 = 0;

/// The default value for `Builder::with_fallback_offset`.
pub const DEFAULT_FALLBACK_OFFSET: FetchOffset = FetchOffset::Latest;

/// The Kafka Consumer
///
/// See module level documentation.
#[derive(Debug)]
pub struct Consumer {
    client: KafkaClient,
    state: state::State,
    config: config::Config,
}

// XXX Issue IO in a separate (background) thread and pre-fetch messagesets

impl Consumer {
    /// Starts building a consumer using the given kafka client.
    #[must_use]
    pub fn from_client(client: KafkaClient) -> Builder {
        builder::new(Some(client), Vec::new())
    }

    /// Starts building a consumer bootstrapping internally a new kafka
    /// client from the given kafka hosts.
    #[must_use]
    pub fn from_hosts(hosts: Vec<String>) -> Builder {
        builder::new(None, hosts)
    }

    /// Borrows the underlying kafka client.
    #[must_use]
    pub fn client(&self) -> &KafkaClient {
        &self.client
    }

    /// Borrows the underlying kafka client as mut.
    #[must_use]
    pub fn client_mut(&mut self) -> &mut KafkaClient {
        &mut self.client
    }

    /// Destroys this consumer returning back the underlying kafka client.
    #[must_use]
    pub fn into_client(self) -> KafkaClient {
        self.client
    }

    /// Retrieves the topic partitions being currently consumed by
    /// this consumer.
    #[must_use]
    pub fn subscriptions(&self) -> HashMap<String, Vec<i32>> {
        // ~ current subscriptions are reflected by
        // `self.state.fetch_offsets` see `self.fetch_messages()`.
        // ~ the number of topics subscribed can be estimated from the
        // user specified assignments stored in `self.state.assignments`.
        let mut h: HashMap<String, Vec<i32>> =
            HashMap::with_capacity(self.state.assignments.as_slice().len());
        // ~ expand subscriptions to (topic-name, partition id)
        let tps = self
            .state
            .fetch_offsets
            .keys()
            .map(|tp| (self.state.topic_name(tp.topic_ref), tp.partition));
        // ~ group by topic-name
        for tp in tps {
            // ~ allocate topic-name only once per topic
            if let Some(ps) = h.get_mut(tp.0) {
                ps.push(tp.1);
                continue;
            }
            h.insert(tp.0.to_owned(), vec![tp.1]);
        }
        h
    }

    /// Polls for the next available message data.
    pub fn poll(&mut self) -> Result<MessageSets> {
        let mut refreshed_metadata = false;
        let mut reset_recreated = false;
        let mut reset_out_of_range = false;

        loop {
            self.reconcile_topic_ids();

            let retry_tp = self.state.retry_partitions.pop_front();

            let pending_recreated = self.pending_reset_partitions();
            if !pending_recreated.is_empty() {
                if let Some(tp) = retry_tp {
                    self.state.retry_partitions.push_front(tp);
                }
                let Some(reset_offset) = self.config.auto_offset_reset else {
                    return Err(Error::Kafka(KafkaCode::UnknownTopicId));
                };
                if let Some(err_code) = self.missing_leader_error_for(&pending_recreated) {
                    if !refreshed_metadata {
                        refreshed_metadata = true;
                        debug!("poll: refreshing metadata before resetting recreated partition(s)");
                        self.refresh_assigned_metadata()?;
                        continue;
                    }
                    return Err(Error::Kafka(err_code));
                }
                if !reset_recreated {
                    debug!(
                        "poll: resetting {} recreated partition(s) using {:?}",
                        pending_recreated.len(),
                        reset_offset
                    );
                    match self.reset_partition_offsets(&pending_recreated, reset_offset) {
                        Ok(()) => reset_recreated = true,
                        Err(e) => self.refresh_stale_metadata(e, &mut refreshed_metadata)?,
                    }
                    continue;
                }
                return Err(Error::Kafka(KafkaCode::LeaderNotAvailable));
            }

            if let Some(err_code) = self.missing_leader_error(retry_tp.as_ref()) {
                if let Some(tp) = retry_tp {
                    self.state.retry_partitions.push_front(tp);
                }
                if !refreshed_metadata {
                    refreshed_metadata = true;
                    debug!("poll: refreshing metadata for leaderless partition(s)");
                    self.refresh_assigned_metadata()?;
                    continue;
                }
                return Err(Error::Kafka(err_code));
            }

            let (n, resps) = self.fetch_messages_for(retry_tp.as_ref());
            let resps = match resps {
                Ok(resps) => resps,
                Err(e) => {
                    if let Some(tp) = retry_tp {
                        self.state.retry_partitions.push_front(tp);
                    }
                    self.refresh_stale_metadata(e, &mut refreshed_metadata)?;
                    continue;
                }
            };

            let mut stale_metadata = false;
            let mut out_of_range = Vec::new();
            let mut other_err = false;
            for resp in &resps {
                for t in resp.topics() {
                    let Some(topic_ref) = self.state.assignments.topic_ref(t.topic()) else {
                        continue;
                    };
                    for p in t.partitions() {
                        if let Err(err) = p.data() {
                            match unwrap_kafka_code(&err) {
                                Some(code) if code.invalidates_metadata() => stale_metadata = true,
                                Some(KafkaCode::OffsetOutOfRange) => {
                                    out_of_range.push(TopicPartition {
                                        topic_ref,
                                        partition: p.partition(),
                                    });
                                }
                                _ => other_err = true,
                            }
                        }
                    }
                }
            }

            if !other_err && stale_metadata && !refreshed_metadata {
                refreshed_metadata = true;
                if let Some(tp) = retry_tp {
                    self.state.retry_partitions.push_front(tp);
                }
                debug!("poll: refreshing metadata after stale leader error");
                self.refresh_assigned_metadata()?;
                continue;
            }

            if !other_err
                && !stale_metadata
                && !out_of_range.is_empty()
                && !reset_out_of_range
                && let Some(reset_offset) = self.config.auto_offset_reset
            {
                if let Some(tp) = retry_tp {
                    self.state.retry_partitions.push_front(tp);
                }
                debug!(
                    "poll: resetting {} out-of-range partition(s) using {:?}",
                    out_of_range.len(),
                    reset_offset
                );
                match self.reset_partition_offsets(&out_of_range, reset_offset) {
                    Ok(()) => reset_out_of_range = true,
                    Err(e) => self.refresh_stale_metadata(e, &mut refreshed_metadata)?,
                }
                continue;
            }

            return self.process_fetch_responses(n, resps);
        }
    }

    fn partition_leader_error(&self, tp: &TopicPartition) -> Option<KafkaCode> {
        let topic = self.state.topic_name(tp.topic_ref);
        match self
            .client
            .topics()
            .partitions(topic)
            .and_then(|ps| ps.partition(tp.partition))
        {
            None => Some(KafkaCode::UnknownTopicOrPartition),
            Some(p) if !p.is_available() => Some(KafkaCode::LeaderNotAvailable),
            Some(_) => None,
        }
    }

    fn missing_leader_error(&self, retry_tp: Option<&TopicPartition>) -> Option<KafkaCode> {
        if let Some(tp) = retry_tp {
            self.partition_leader_error(tp)
        } else {
            self.state
                .fetch_offsets
                .keys()
                .find_map(|tp| self.partition_leader_error(tp))
        }
    }

    fn missing_leader_error_for(&self, tps: &[TopicPartition]) -> Option<KafkaCode> {
        tps.iter().find_map(|tp| self.partition_leader_error(tp))
    }

    fn pending_reset_partitions(&self) -> Vec<TopicPartition> {
        self.state
            .fetch_offsets
            .iter()
            .filter(|(_, fs)| fs.needs_reset)
            .map(|(tp, _)| TopicPartition {
                topic_ref: tp.topic_ref,
                partition: tp.partition,
            })
            .collect()
    }

    fn reconcile_topic_ids(&mut self) {
        let md_topics = self.client.topics();
        for a in self.state.assignments.as_slice() {
            let name = a.topic();
            let Some(topic_ref) = self.state.assignments.topic_ref(name) else {
                continue;
            };
            let Some(current_id) = md_topics.id(name) else {
                // Keep the last known TopicId intact while the topic is absent
                // (e.g. deleted) so a later recreation with a new TopicId is
                // still detected.
                continue;
            };
            match self.state.known_topic_ids.get(&topic_ref).copied() {
                Some(old_id) if old_id != current_id => {
                    warn!(
                        "consumer: topic '{}' recreated ({} -> {}), marking partitions for offset reset",
                        name, old_id, current_id
                    );
                    self.state.known_topic_ids.insert(topic_ref, current_id);
                    for (tp, fs) in &mut self.state.fetch_offsets {
                        if tp.topic_ref == topic_ref {
                            fs.needs_reset = true;
                        }
                    }
                }
                None => {
                    self.state.known_topic_ids.insert(topic_ref, current_id);
                }
                Some(_) => {}
            }
        }
    }

    fn refresh_assigned_metadata(&mut self) -> Result<()> {
        state::load_metadata(&mut self.client, &self.state.assignments)?;
        self.reconcile_topic_ids();
        Ok(())
    }

    /// Refreshes the metadata if this may solve the given error, e.g. because
    /// the leader is dead. Returns the error if not, if the metadata was
    /// already refreshed, or if the refresh fails.
    fn refresh_stale_metadata(&mut self, err: Error, refreshed: &mut bool) -> Result<()> {
        if *refreshed || !state::is_stale_metadata_error(&err) {
            return Err(err);
        }
        *refreshed = true;
        debug!("poll: refreshing metadata after: {}", err);
        self.refresh_assigned_metadata().map_err(|e| {
            warn!("poll: failed to refresh metadata: {}", e);
            err
        })
    }

    fn reset_partition_offsets(
        &mut self,
        tps: &[TopicPartition],
        reset_offset: FetchOffset,
    ) -> Result<()> {
        let partitions: Vec<(&str, i32)> = tps
            .iter()
            .map(|tp| (self.state.topic_name(tp.topic_ref), tp.partition))
            .collect();
        let offsets = state::load_start_offsets(&mut self.client, &partitions, reset_offset)?;
        let default_max_bytes = self.client.fetch_max_bytes_per_partition();

        // Apply all resolved resets atomically so a partial ListOffsets failure
        // leaves `needs_reset` intact for retry on the next poll.
        for (tp, new_offset) in tps.iter().zip(offsets) {
            if let Some(fetch_state) = self.state.fetch_offsets.get_mut(tp) {
                fetch_state.offset = new_offset;
                fetch_state.max_bytes = default_max_bytes;
                fetch_state.needs_reset = false;
            }
            // Clear stale consumed_offsets so lower offsets after a backward
            // reset (e.g. topic recreation/truncation) can be consumed and
            // committed instead of being ignored by `consume_message`.
            self.state.consumed_offsets.remove(tp);
            self.state.retry_partitions.retain(|r| r != tp);
        }
        Ok(())
    }

    /// Determines whether this consumer is set up to consume only a
    /// single topic partition.
    #[must_use]
    fn single_partition_consumer(&self) -> bool {
        self.state.fetch_offsets.len() == 1
    }

    /// Retrieves the group on which behalf this consumer is acting.
    /// The empty group name specifies a group-less consumer.
    #[must_use]
    pub fn group(&self) -> &str {
        &self.config.group
    }

    /// Manually repositions the consumer to a given topic, partition, and offset.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use kafkang::client::{FetchOffset, GroupOffsetStorage, KafkaClient};
    /// use kafkang::consumer::Consumer;
    /// use kafkang::Result;
    ///
    /// let mut consumer: Consumer = Consumer::from_hosts(vec!["localhost:9092".to_string()])
    ///     .with_topic("test-topic".to_string())
    ///     .with_fallback_offset(FetchOffset::Latest)
    ///     .with_offset_storage(Some(GroupOffsetStorage::Kafka))
    ///     .create()
    ///     .unwrap();
    ///
    /// let mut client = KafkaClient::new(vec!["localhost:9092".to_owned()]);
    /// client.load_metadata_all().unwrap();
    /// let topics = vec!["test-topic".to_string()];
    /// let offsets = client
    ///     .list_offsets(&topics, FetchOffset::ByTime(1698425676797))
    ///     .unwrap();
    /// let seek_results: Vec<Result<()>> = offsets
    ///     .into_iter()
    ///     .flat_map(|(topic, partition_offsets)| {
    ///         partition_offsets
    ///             .into_iter()
    ///             .map(move |po| (topic.clone(), po.partition, po.offset))
    ///     })
    ///     .map(|(topic, partition, offset)| consumer.seek(topic.as_str(), partition, offset))
    ///     .collect();
    /// ```
    ///
    /// This makes the consumer resets its fetch offsets to the nearest offsets after the
    /// timestamp.
    ///
    /// A negative offset is an error and leaves the position unchanged. Note
    /// that `list_offsets` returns the offset -1 for a partition without a
    /// message at or after the given timestamp.
    ///
    /// This changes only the position to fetch from, not the offsets marked as
    /// consumed. After a seek backward, `commit_consumed` never commits a lower
    /// offset for this partition than the last consumed one. To move the committed offset backward use
    /// `KafkaClient::commit_offset` and create a new consumer.
    pub fn seek(&mut self, topic: &str, partition: i32, offset: i64) -> Result<()> {
        self.reconcile_topic_ids();
        let topic_ref = self.state.topic_ref(topic);
        match topic_ref {
            Some(topic_ref) => {
                let tp = TopicPartition {
                    topic_ref,
                    partition,
                };
                let maybe_entry = self.state.fetch_offsets.entry(tp);
                match maybe_entry {
                    Entry::Occupied(_) if offset < 0 => Err(Error::TopicPartitionError {
                        topic_name: topic.to_string(),
                        partition_id: partition,
                        error_code: KafkaCode::OffsetOutOfRange,
                    }),
                    Entry::Occupied(mut e) => {
                        let fs = e.get_mut();
                        let was_recreated = fs.needs_reset;
                        fs.offset = offset;
                        fs.max_bytes = self.client.fetch_max_bytes_per_partition();
                        fs.needs_reset = false;
                        if was_recreated {
                            self.state.consumed_offsets.remove(&TopicPartition {
                                topic_ref,
                                partition,
                            });
                        }
                        self.state
                            .retry_partitions
                            .retain(|r| !(r.topic_ref == topic_ref && r.partition == partition));
                        Ok(())
                    }
                    Entry::Vacant(_) => Err(Error::TopicPartitionError {
                        topic_name: topic.to_string(),
                        partition_id: partition,
                        error_code: KafkaCode::UnknownTopicOrPartition,
                    }),
                }
            }
            None => Err(Error::Kafka(KafkaCode::UnknownTopicOrPartition)),
        }
    }

    // ~ returns (number partitions queried, fetch responses)
    fn fetch_messages_for(
        &mut self,
        retry_tp: Option<&TopicPartition>,
    ) -> (u32, Result<Vec<fetch::Response>>) {
        // ~ if there's a retry partition ... fetch messages just for
        // that one. Otherwise try to fetch messages for all assigned
        // partitions.
        if let Some(tp) = retry_tp {
            let Some(s) = self.state.fetch_offsets.get(tp) else {
                return (1, Err(Error::Kafka(KafkaCode::UnknownTopicOrPartition)));
            };

            let topic = self.state.topic_name(tp.topic_ref);
            debug!(
                "fetching retry messages: (fetch-offset: {{\"{}:{}\": {:?}}})",
                topic, tp.partition, s
            );
            (
                1,
                self.client.fetch_messages_for_partition(
                    &FetchPartition::new(topic, tp.partition, s.offset).with_max_bytes(s.max_bytes),
                ),
            )
        } else {
            let client = &mut self.client;
            let state = &self.state;
            debug!(
                "fetching messages: (fetch-offsets: {:?})",
                state.fetch_offsets_debug()
            );
            let reqs = state.fetch_offsets.iter().map(|(tp, s)| {
                let topic = state.topic_name(tp.topic_ref);
                FetchPartition::new(topic, tp.partition, s.offset).with_max_bytes(s.max_bytes)
            });
            (
                state.fetch_offsets.len() as u32,
                client.fetch_messages(reqs),
            )
        }
    }

    // ~ post process a data retrieved through fetch_messages before
    // handing them out to client code
    //   - update the fetch state for the next fetch cycle
    // ~ num_partitions_queried: the original number of partitions requested/queried for
    //   the responses
    // ~ resps: the responses to post process
    fn process_fetch_responses(
        &mut self,
        num_partitions_queried: u32,
        resps: Vec<fetch::Response>,
    ) -> Result<MessageSets> {
        struct FetchStateUpdate {
            tp: state::TopicPartition,
            offset: i64,
            max_bytes: i32,
            made_progress: bool,
            retry: bool,
        }

        let single_partition_consumer = self.single_partition_consumer();
        let default_max_bytes = self.client.fetch_max_bytes_per_partition();
        let mut empty = true;
        let mut updates = Vec::new();

        for resp in &resps {
            for t in resp.topics() {
                let topic_ref = self
                    .state
                    .assignments
                    .topic_ref(t.topic())
                    .ok_or(Error::CodecError)?;

                for p in t.partitions() {
                    let tp = state::TopicPartition {
                        topic_ref,
                        partition: p.partition(),
                    };

                    // ~ for now, as soon as a partition has an error
                    // we fail to prevent client programs from not
                    // noticing.  however, in future we don't need to
                    // fail immediately, we can try to recover from
                    // certain errors and retry the fetch operation
                    // transparently for the caller.

                    let data = p.data()?;

                    let fetch_state = self.state.fetch_offsets.get(&tp).ok_or(Error::CodecError)?;
                    let mut next_offset = fetch_state.offset;
                    let mut next_max_bytes = fetch_state.max_bytes;
                    let mut retry = false;
                    let has_messages = !data.messages().is_empty();
                    let made_progress = data.next_offset() > fetch_state.offset;

                    if made_progress {
                        next_offset = data.next_offset();
                        next_max_bytes = default_max_bytes;
                    }

                    if has_messages {
                        empty = false;
                    } else {
                        debug!(
                            "no data received for {}:{} (max_bytes: {} / fetch_offset: {} / \
                                highwatermark_offset: {})",
                            t.topic(),
                            tp.partition,
                            fetch_state.max_bytes,
                            fetch_state.offset,
                            data.highwatermark_offset()
                        );

                        // ~ when a partition is empty but has a
                        // highwatermark-offset equal to or greater
                        // than the one we tried to fetch ... we'll
                        // try to increase the max-fetch-size in the
                        // next fetch request
                        if !made_progress && fetch_state.offset < data.highwatermark_offset() {
                            if fetch_state.max_bytes < self.config.retry_max_bytes_limit {
                                // ~ try to double the max_bytes without signed overflow
                                let prev_max_bytes = fetch_state.max_bytes;
                                let base = if prev_max_bytes > 0 {
                                    prev_max_bytes
                                } else if default_max_bytes > 0 {
                                    default_max_bytes
                                } else {
                                    1
                                };
                                next_max_bytes = base
                                    .saturating_mul(2)
                                    .min(self.config.retry_max_bytes_limit);
                            } else if num_partitions_queried == 1 {
                                // ~ this was a single partition
                                // request and we didn't get anything
                                // and we won't be increasing the max
                                // fetch size ... this is will fail
                                // forever ... signal the problem to
                                // the user
                                return Err(Error::Kafka(KafkaCode::MessageSizeTooLarge));
                            }
                            // ~ if this consumer is subscribed to one
                            // partition only, there's no need to push
                            // the partition to the 'retry_partitions'
                            // (this is just a small optimization)
                            if !single_partition_consumer {
                                // ~ mark this partition for a retry on its own
                                retry = true;
                            }
                        }
                    }

                    updates.push(FetchStateUpdate {
                        tp,
                        offset: next_offset,
                        max_bytes: next_max_bytes,
                        made_progress,
                        retry,
                    });
                }
            }
        }

        // All fallible response processing is complete. Apply the planned
        // changes together so an error can never advance offsets for records
        // that are not returned to the caller.
        let assignments = &self.state.assignments;
        let fetch_offsets = &mut self.state.fetch_offsets;
        let retry_partitions = &mut self.state.retry_partitions;
        for update in updates {
            let topic = assignments[update.tp.topic_ref].topic();
            let fetch_state = fetch_offsets
                .get_mut(&update.tp)
                .expect("validated partition disappeared");
            let prev_max_bytes = fetch_state.max_bytes;

            fetch_state.offset = update.offset;
            fetch_state.max_bytes = update.max_bytes;

            if prev_max_bytes != update.max_bytes {
                if update.made_progress {
                    debug!(
                        "reset max_bytes for {}:{} from {} to {}",
                        topic, update.tp.partition, prev_max_bytes, update.max_bytes
                    );
                } else {
                    debug!(
                        "increased max_bytes for {}:{} from {} to {}",
                        topic, update.tp.partition, prev_max_bytes, update.max_bytes
                    );
                }
            }
            if update.retry {
                debug!("rescheduled for retry: {}:{}", topic, update.tp.partition);
                retry_partitions.push_back(update.tp);
            }
        }

        // XXX in future, issue one more fetch_messages request in the
        // background such that the next time the client polls that
        // request's response will likely be already ready for
        // consumption

        Ok(MessageSets {
            responses: resps,
            empty,
        })
    }

    /// Retrieves the offset of the last "consumed" message in the
    /// specified partition. Results in `None` if there is no such
    /// "consumed" message.
    #[must_use]
    pub fn last_consumed_message(&self, topic: &str, partition: i32) -> Option<i64> {
        self.state
            .topic_ref(topic)
            .and_then(|tref| {
                self.state.consumed_offsets.get(&state::TopicPartition {
                    topic_ref: tref,
                    partition,
                })
            })
            .map(|co| co.offset)
            // ~ -1 stands for the committed offset 0: nothing is consumed yet
            .filter(|&offset| offset >= 0)
    }

    /// Marks the message at the specified offset in the specified
    /// topic partition as consumed by the caller.
    ///
    /// Note: a message with a "later/higher" offset automatically
    /// marks all preceding messages as "consumed", this is messages
    /// with "earlier/lower" offsets in the same partition.
    /// Therefore, it is not necessary to invoke this method for
    /// every consumed message.
    ///
    /// Results in an error if the specified topic partition is not
    /// being consumed by this consumer, or if the offset is negative.
    ///
    /// Note: this method can't know whether the offset belongs to a
    /// topic which was deleted and recreated since the message was
    /// fetched. `Consumer::consume_messageset` detects this.
    pub fn consume_message(&mut self, topic: &str, partition: i32, offset: i64) -> Result<()> {
        let topic_ref = self
            .state
            .topic_ref(topic)
            .ok_or(Error::Kafka(KafkaCode::UnknownTopicOrPartition))?;

        let tp = state::TopicPartition {
            topic_ref,
            partition,
        };
        if !self.state.fetch_offsets.contains_key(&tp) {
            return Err(Error::Kafka(KafkaCode::UnknownTopicOrPartition));
        }
        if offset < 0 {
            return Err(Error::Kafka(KafkaCode::OffsetOutOfRange));
        }
        match self.state.consumed_offsets.entry(tp) {
            Entry::Vacant(v) => {
                v.insert(state::ConsumedOffset {
                    offset,
                    dirty: true,
                });
            }
            Entry::Occupied(mut v) => {
                let o = v.get_mut();
                if offset > o.offset {
                    o.offset = offset;
                    o.dirty = true;
                }
            }
        }
        Ok(())
    }

    /// A convenience method to mark the given message set consumed as a
    /// whole by the caller. This is equivalent to marking the last
    /// message of the given set as consumed.
    ///
    /// Results in `KafkaCode::UnknownTopicId` if this consumer noticed
    /// that the topic was deleted and recreated since the message set
    /// was fetched.
    pub fn consume_messageset(&mut self, msgs: &MessageSet<'_>) -> Result<()> {
        if let Some(last) = msgs.messages().last() {
            self.reconcile_topic_ids();
            let current_id = self
                .state
                .topic_ref(msgs.topic())
                .and_then(|topic_ref| self.state.known_topic_ids.get(&topic_ref));
            if let (Some(id), Some(current_id)) = (&msgs.topic_id, current_id)
                && id != current_id
            {
                return Err(Error::Kafka(KafkaCode::UnknownTopicId));
            }
            self.consume_message(msgs.topic(), msgs.partition(), last.offset)
        } else {
            Ok(())
        }
    }

    /// Persists the so-far "marked as consumed" messages (on behalf
    /// of this consumer's group for the underlying topic - if any.)
    ///
    /// Results in `KafkaCode::UnknownTopicId` if a topic was deleted
    /// and recreated: the messages consumed from the old topic are not
    /// committed to the new one. `Consumer::poll` continues with the
    /// new topic according to `Builder::with_auto_offset_reset`.
    ///
    /// Note: brokers before Kafka 4.2 identify the topic of a commit only
    /// by its name. With them, a recreated topic is detected only once
    /// `Consumer::poll` has noticed it.
    ///
    /// See also `Consumer::consume_message` and
    /// `Consumer::consume_messageset`.
    pub fn commit_consumed(&mut self) -> Result<()> {
        if self.config.group.is_empty() {
            return Err(Error::UnsetGroupId);
        }
        debug!(
            "commit_consumed: committing dirty-only consumer offsets (group: {} / offsets: {:?}",
            self.config.group,
            self.state.consumed_offsets_debug()
        );
        self.reconcile_topic_ids();
        let (client, state) = (&mut self.client, &mut self.state);
        // ~ until its reset, the offsets of a recreated topic are the ones of
        // the old topic
        let fetch_offsets = &state.fetch_offsets;
        let is_current =
            |tp: &TopicPartition| fetch_offsets.get(tp).is_some_and(|fs| !fs.needs_reset);
        client.internal_commit_offsets(
            &self.config.group,
            state
                .consumed_offsets
                .iter()
                .filter(|&(tp, o)| o.dirty && is_current(tp))
                .map(|(tp, o)| {
                    let topic = state.topic_name(tp.topic_ref);

                    // Note that the offset that is committed should be the
                    // offset of the next message a consumer should read, so
                    // add one to the consumed message's offset.
                    //
                    // https://kafka.apache.org/090/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html
                    CommitOffset::new(topic, tp.partition, o.offset.saturating_add(1))
                }),
            false,
        )?;
        let mut recreated = false;
        for (tp, co) in &mut state.consumed_offsets {
            if is_current(tp) {
                co.dirty = false;
            } else {
                recreated |= co.dirty;
            }
        }
        if recreated {
            return Err(Error::Kafka(KafkaCode::UnknownTopicId));
        }
        Ok(())
    }
}

// --------------------------------------------------------------------

/// Messages retrieved from kafka in one fetch request.  This is a
/// concatenation of blocks of messages successfully retrieved from
/// the consumed topic partitions.  Each such partitions is guaranteed
/// to be present at most once in this structure.
#[derive(Debug)]
pub struct MessageSets {
    responses: Vec<fetch::Response>,

    /// Precomputed; Says whether there are some messages or whether
    /// the responses actually contain consumeable messages
    empty: bool,
}

impl MessageSets {
    /// Determines efficiently whether there are any consumeable
    /// messages in this data set.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.empty
    }

    #[must_use]
    pub fn iter(&self) -> MessageSetsIter<'_> {
        <&Self as IntoIterator>::into_iter(self)
    }
}

/// Iterates over the message sets delivering the fetched message
/// data of consumed topic partitions.
impl<'a> IntoIterator for &'a MessageSets {
    type Item = MessageSet<'a>;
    type IntoIter = MessageSetsIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        MessageSetsIter {
            responses: self.responses.iter(),
            topics: None,
            curr_topic: "",
            curr_topic_id: None,
            partitions: None,
        }
    }
}

/// A set of messages successfully retrieved from a specific topic
/// partition.
pub struct MessageSet<'a> {
    topic: &'a str,
    topic_id: Option<TopicId>,
    partition: i32,
    messages: &'a [Message<'a>],
}

impl<'a> MessageSet<'a> {
    #[inline]
    #[must_use]
    pub fn topic(&self) -> &'a str {
        self.topic
    }

    #[inline]
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    #[inline]
    #[must_use]
    pub fn messages(&self) -> &'a [Message<'a>] {
        self.messages
    }
}

/// An iterator over the consumed topic partition message sets.
pub struct MessageSetsIter<'a> {
    responses: slice::Iter<'a, fetch::Response>,
    topics: Option<slice::Iter<'a, fetch::Topic<'a>>>,
    curr_topic: &'a str,
    curr_topic_id: Option<TopicId>,
    partitions: Option<slice::Iter<'a, fetch::Partition<'a>>>,
}

impl<'a> Iterator for MessageSetsIter<'a> {
    type Item = MessageSet<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            // ~ then the next available partition
            if let Some(p) = self.partitions.as_mut().and_then(Iterator::next) {
                // ~ skip erroneous partitions
                // ~ skip empty partitions
                if let Some(messages) = p
                    .data()
                    .ok()
                    .map(protocol::fetch::Data::messages)
                    .filter(|msgs| !msgs.is_empty())
                {
                    return Some(MessageSet {
                        topic: self.curr_topic,
                        topic_id: self.curr_topic_id,
                        partition: p.partition(),
                        messages,
                    });
                }
                continue;
            }
            // ~ then the next available topic
            if let Some(t) = self.topics.as_mut().and_then(Iterator::next) {
                self.curr_topic = t.topic();
                self.curr_topic_id = t.id;
                self.partitions = Some(t.partitions().iter());
                continue;
            }
            // ~ then the next available response
            if let Some(r) = self.responses.next() {
                self.topics = Some(r.topics().iter());
                continue;
            }
            // ~ finally we know there's nothing available anymore
            return None;
        }
    }
}

fn unwrap_kafka_code(mut err: &Error) -> Option<KafkaCode> {
    loop {
        match err {
            Error::Kafka(code)
            | Error::TopicPartitionError {
                error_code: code, ..
            } => return Some(*code),
            Error::ArcSelf(inner) => err = inner.as_ref(),
            _ => return None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, VecDeque};

    use crc::Crc;

    use super::*;
    use crate::client::DEFAULT_MAX_DECOMPRESSED_BYTES;
    use crate::codecs::Writer;
    use crate::compression::Compression;
    use crate::protocol::Request as _;
    use crate::protocol::records::encode_kv_record_batch as encode_record_batch;

    const TOPIC: &str = "partial-fetch-error";
    const INITIAL_FETCH_OFFSET: i64 = 0;

    fn mark_as_control_batch(batch: &mut [u8]) {
        let attributes = i16::from_be_bytes(batch[21..23].try_into().unwrap()) | 0x20;
        batch[21..23].copy_from_slice(&attributes.to_be_bytes());
        let checksum = Crc::<u32>::new(&crc::CRC_32_ISCSI).checksum(&batch[21..]);
        batch[17..21].copy_from_slice(&checksum.to_be_bytes());
    }

    fn encode_fetch_partition(
        w: &mut Writer<'_>,
        partition: i32,
        error_code: i16,
        highwatermark_offset: i64,
        record_set: &[u8],
    ) {
        w.i32(partition);
        w.i16(error_code);
        w.i64(highwatermark_offset);
        w.i64(highwatermark_offset); // last_stable_offset
        w.i64(INITIAL_FETCH_OFFSET); // log_start_offset
        w.array_len(0).unwrap(); // aborted_transactions
        w.i32(-1); // preferred_read_replica
        w.nullable_bytes(Some(record_set)).unwrap();
        w.tags();
    }

    fn encode_fetch_response_v12(
        corr: i32,
        topic: &str,
        partitions: &[(i32, i16, i64, &[u8])],
    ) -> Vec<u8> {
        let mut response = Vec::new();
        let mut w = Writer::new(&mut response, true);
        w.i32(corr);
        w.tags(); // ResponseHeader v1
        w.i32(0); // throttle_time_ms
        w.i16(0); // top-level error_code
        w.i32(0); // session_id
        w.array_len(1).unwrap(); // topics
        w.string(topic).unwrap();
        w.array_len(partitions.len()).unwrap();
        for &(pid, err, hwm, records) in partitions {
            encode_fetch_partition(&mut w, pid, err, hwm, records);
        }
        w.tags(); // topic tags
        w.tags(); // top-level tags
        response
    }

    fn encode_fetch_response_v18(
        corr: i32,
        topic_id: crate::utils::TopicId,
        partitions: &[(i32, i16, i64, &[u8])],
    ) -> Vec<u8> {
        let mut response = Vec::new();
        let mut w = Writer::new(&mut response, true);
        w.i32(corr);
        w.tags(); // ResponseHeader v1
        w.i32(0); // throttle_time_ms
        w.i16(0); // top-level error_code
        w.i32(0); // session_id
        w.array_len(1).unwrap(); // topics
        w.uuid(topic_id);
        w.array_len(partitions.len()).unwrap();
        for &(pid, err, hwm, records) in partitions {
            encode_fetch_partition(&mut w, pid, err, hwm, records);
        }
        w.tags(); // topic tags
        w.tags(); // top-level tags
        response
    }

    fn mixed_success_and_error_response() -> fetch::Response {
        let mut request =
            protocol::FetchRequest::new(100, 1, 1024, "", true, DEFAULT_MAX_DECOMPRESSED_BYTES);
        request.add(TOPIC, None, 0, INITIAL_FETCH_OFFSET, 1024);
        request.add(TOPIC, None, 1, INITIAL_FETCH_OFFSET, 1024);

        let record_set =
            encode_record_batch(&[(None, Some(b"must not be skipped"))], Compression::NONE)
                .unwrap();

        let response = encode_fetch_response_v12(
            1,
            TOPIC,
            &[
                (0, 0, 1, &record_set),
                (1, KafkaCode::NotLeaderForPartition.code(), 0, &[]),
            ],
        );

        request.decode(12, response).unwrap()
    }

    fn control_batch_response() -> fetch::Response {
        let mut request =
            protocol::FetchRequest::new(100, 1, 1024, "", true, DEFAULT_MAX_DECOMPRESSED_BYTES);
        request.add(TOPIC, None, 0, INITIAL_FETCH_OFFSET, 1024);

        let control_key = [0, 0, 0, 1]; // version 0, COMMIT marker
        let mut record_set = encode_record_batch(
            &[(Some(control_key.as_slice()), Some(&[]))],
            Compression::NONE,
        )
        .unwrap();
        mark_as_control_batch(&mut record_set);

        let response = encode_fetch_response_v12(1, TOPIC, &[(0, 0, 1, &record_set)]);

        request.decode(12, response).unwrap()
    }

    fn consumer_for_fetch_test(partitions: &[i32]) -> (Consumer, assignment::AssignmentRef) {
        let assignments =
            assignment::from_map(HashMap::from([(TOPIC.to_owned(), partitions.to_vec())]));
        let topic_ref = assignments.topic_ref(TOPIC).unwrap();
        let mut fetch_offsets =
            HashMap::with_capacity_and_hasher(partitions.len(), state::PartitionHasher::default());
        for &partition in partitions {
            fetch_offsets.insert(
                state::TopicPartition {
                    topic_ref,
                    partition,
                },
                state::FetchState {
                    offset: INITIAL_FETCH_OFFSET,
                    max_bytes: 1024,
                    needs_reset: false,
                },
            );
        }

        let state = state::State {
            assignments,
            fetch_offsets,
            retry_partitions: VecDeque::new(),
            consumed_offsets: HashMap::with_hasher(state::PartitionHasher::default()),
            known_topic_ids: HashMap::new(),
        };
        let config = config::Config {
            group: String::new(),
            fallback_offset: FetchOffset::Earliest,
            auto_offset_reset: Some(FetchOffset::Earliest),
            retry_max_bytes_limit: 0,
        };

        (
            Consumer {
                client: KafkaClient::new(Vec::new()),
                state,
                config,
            },
            topic_ref,
        )
    }

    #[test]
    fn partial_fetch_error_does_not_advance_successful_partition_offset() {
        let (mut consumer, topic_ref) = consumer_for_fetch_test(&[0, 1]);
        let response = mixed_success_and_error_response();

        let result = consumer.process_fetch_responses(2, vec![response]);

        assert!(result.is_err(), "the partition error must fail the poll");
        let successful_partition = state::TopicPartition {
            topic_ref,
            partition: 0,
        };
        assert_eq!(
            consumer.state.fetch_offsets[&successful_partition].offset, INITIAL_FETCH_OFFSET,
            "a failed poll must not advance an offset for records it never returned"
        );
    }

    #[test]
    fn control_only_fetch_is_filtered_and_advances_offset() {
        let (mut consumer, topic_ref) = consumer_for_fetch_test(&[0]);
        let response = control_batch_response();

        let message_sets = consumer
            .process_fetch_responses(1, vec![response])
            .expect("a filtered control batch still represents fetch progress");

        assert!(message_sets.is_empty());
        let partition = state::TopicPartition {
            topic_ref,
            partition: 0,
        };
        assert_eq!(consumer.state.fetch_offsets[&partition].offset, 1);
        assert!(consumer.state.retry_partitions.is_empty());
    }

    #[test]
    fn consume_message_rejects_unassigned_partition() {
        let (mut consumer, _) = consumer_for_fetch_test(&[0]);
        let err = consumer.consume_message(TOPIC, 99, 5).unwrap_err();
        assert!(matches!(
            err,
            Error::Kafka(KafkaCode::UnknownTopicOrPartition)
        ));
        assert!(consumer.consume_message(TOPIC, 0, 5).is_ok());
    }

    #[test]
    fn max_bytes_doubling_saturates_instead_of_overflowing() {
        let (mut consumer, topic_ref) = consumer_for_fetch_test(&[0]);
        let tp = state::TopicPartition {
            topic_ref,
            partition: 0,
        };
        consumer.config.retry_max_bytes_limit = i32::MAX;
        consumer.state.fetch_offsets.get_mut(&tp).unwrap().max_bytes = (i32::MAX / 2) + 100;

        let mut request =
            protocol::FetchRequest::new(100, 1, 1024, "", true, DEFAULT_MAX_DECOMPRESSED_BYTES);
        request.add(TOPIC, None, 0, INITIAL_FETCH_OFFSET, 1024);

        // Empty records while highwatermark > offset triggers max_bytes doubling.
        let response = encode_fetch_response_v12(1, TOPIC, &[(0, 0, 5, &[])]);
        let parsed = request.decode(12, response).unwrap();

        consumer.process_fetch_responses(1, vec![parsed]).unwrap();
        assert_eq!(consumer.state.fetch_offsets[&tp].max_bytes, i32::MAX);
    }

    #[test]
    fn process_fetch_responses_returns_codec_error_for_unexpected_topic_or_partition() {
        let (mut consumer, _) = consumer_for_fetch_test(&[0]);
        let mut request =
            protocol::FetchRequest::new(100, 1, 1024, "", true, DEFAULT_MAX_DECOMPRESSED_BYTES);
        request.add(TOPIC, None, 0, INITIAL_FETCH_OFFSET, 1024);

        let response = encode_fetch_response_v12(1, TOPIC, &[(7, 0, 0, &[])]);
        let parsed = request.decode(12, response).unwrap();

        assert!(matches!(
            consumer.process_fetch_responses(1, vec![parsed]),
            Err(Error::CodecError)
        ));
    }

    #[test]
    fn poll_auto_resets_offset_and_clears_consumed_offsets_on_offset_out_of_range() {
        use std::net::TcpListener;
        use std::thread;

        use crate::test_support::{
            encode_api_versions_v4, encode_list_offsets_v10, encode_single_partition_metadata_v13,
            read_frame, write_frame,
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = i32::from(addr.port());

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut fetch_calls = 0usize;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => encode_single_partition_metadata_v13(corr, port, TOPIC, 1),
                    2 => encode_list_offsets_v10(corr, TOPIC, 0, 5),
                    1 => {
                        assert_eq!(req.api_version, 18);
                        let tid = crate::utils::TopicId::from_bytes([1; 16]);
                        fetch_calls += 1;
                        if fetch_calls == 1 {
                            encode_fetch_response_v18(
                                corr,
                                tid,
                                &[(0, KafkaCode::OffsetOutOfRange.code(), 6, &[])],
                            )
                        } else {
                            let mut batch = encode_record_batch(
                                &[(None, Some(b"recovered".as_slice()))],
                                Compression::NONE,
                            )
                            .unwrap();
                            batch[0..8].copy_from_slice(&5i64.to_be_bytes());
                            encode_fetch_response_v18(corr, tid, &[(0, 0, 6, &batch)])
                        }
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            fetch_calls
        });

        let mut consumer = Consumer::from_hosts(vec![addr.to_string()])
            .with_topic(TOPIC.to_owned())
            .with_fallback_offset(FetchOffset::Earliest)
            .create()
            .unwrap();

        // Simulate a consumer that previously consumed a high offset (e.g. 100)
        // before the topic was truncated/recreated down to offset 5.
        consumer.consume_message(TOPIC, 0, 100).unwrap();
        consumer.seek(TOPIC, 0, 101).unwrap();

        let mss = consumer.poll().unwrap();
        assert_eq!(consumer.last_consumed_message(TOPIC, 0), None);
        for ms in &mss {
            consumer.consume_messageset(&ms).unwrap();
        }
        assert_eq!(consumer.last_consumed_message(TOPIC, 0), Some(5));

        let fetched: Vec<_> = mss
            .iter()
            .flat_map(|ms| {
                ms.messages()
                    .iter()
                    .map(|m| (m.offset, m.value.unwrap_or_default().to_vec()))
            })
            .collect();
        drop(consumer);
        let fetch_calls = server.join().unwrap();

        assert_eq!(fetch_calls, 2);
        assert_eq!(fetched, vec![(5, b"recovered".to_vec())]);
    }

    #[test]
    fn poll_returns_offset_out_of_range_when_auto_reset_disabled() {
        use std::net::TcpListener;
        use std::thread;

        use crate::test_support::{
            encode_api_versions_v4, encode_list_offsets_v10, encode_single_partition_metadata_v13,
            read_frame, write_frame,
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = i32::from(addr.port());

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut fetch_calls = 0usize;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => encode_single_partition_metadata_v13(corr, port, TOPIC, 1),
                    2 => encode_list_offsets_v10(corr, TOPIC, 0, 50),
                    1 => {
                        assert_eq!(req.api_version, 18);
                        fetch_calls += 1;
                        encode_fetch_response_v18(
                            corr,
                            crate::utils::TopicId::from_bytes([1; 16]),
                            &[(0, KafkaCode::OffsetOutOfRange.code(), 51, &[])],
                        )
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            fetch_calls
        });

        let mut consumer = Consumer::from_hosts(vec![addr.to_string()])
            .with_topic(TOPIC.to_owned())
            .with_fallback_offset(FetchOffset::Earliest)
            .with_auto_offset_reset(None)
            .create()
            .unwrap();

        let err = consumer.poll().unwrap_err();
        drop(consumer);
        let fetch_calls = server.join().unwrap();

        assert_eq!(fetch_calls, 1);
        assert_eq!(unwrap_kafka_code(&err), Some(KafkaCode::OffsetOutOfRange));
    }

    #[test]
    fn poll_refreshes_metadata_without_auto_create_after_not_leader() {
        use std::net::TcpListener;
        use std::thread;

        use crate::test_support::{
            encode_api_versions_v4, encode_list_offsets_v10, encode_single_partition_metadata_v13,
            read_frame, write_frame,
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = i32::from(addr.port());

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut metadata_calls = 0usize;
            let mut fetch_calls = 0usize;
            let mut refresh_auto_create = None;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => {
                        metadata_calls += 1;
                        if metadata_calls == 2 {
                            refresh_auto_create = Some(req.body[req.body.len() - 3]);
                        }
                        encode_single_partition_metadata_v13(corr, port, TOPIC, 1)
                    }
                    2 => encode_list_offsets_v10(corr, TOPIC, 0, 0),
                    1 => {
                        assert_eq!(req.api_version, 18);
                        let tid = crate::utils::TopicId::from_bytes([1; 16]);
                        fetch_calls += 1;
                        if fetch_calls == 1 {
                            encode_fetch_response_v18(
                                corr,
                                tid,
                                &[(0, KafkaCode::NotLeaderForPartition.code(), 1, &[])],
                            )
                        } else {
                            let batch = encode_record_batch(
                                &[(None, Some(b"after-leader-change".as_slice()))],
                                Compression::NONE,
                            )
                            .unwrap();
                            encode_fetch_response_v18(corr, tid, &[(0, 0, 1, &batch)])
                        }
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            (metadata_calls, fetch_calls, refresh_auto_create)
        });

        let mut consumer = Consumer::from_hosts(vec![addr.to_string()])
            .with_topic(TOPIC.to_owned())
            .with_fallback_offset(FetchOffset::Earliest)
            .create()
            .unwrap();

        let mss = consumer.poll().unwrap();
        drop(consumer);
        let (metadata_calls, fetch_calls, refresh_auto_create) = server.join().unwrap();

        assert_eq!(metadata_calls, 2);
        assert_eq!(fetch_calls, 2);
        assert_eq!(refresh_auto_create, Some(0));
        let fetched: Vec<_> = mss
            .iter()
            .flat_map(|ms| {
                ms.messages()
                    .iter()
                    .map(|m| m.value.unwrap_or_default().to_vec())
            })
            .collect();
        assert_eq!(fetched, vec![b"after-leader-change".to_vec()]);
    }

    #[test]
    fn poll_returns_leader_not_available_when_refresh_leaves_partition_leaderless() {
        use std::net::TcpListener;
        use std::thread;

        use crate::test_support::{
            encode_api_versions_v4, encode_list_offsets_v10, encode_single_partition_metadata_v13,
            read_frame, write_frame,
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = i32::from(addr.port());

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut metadata_calls = 0usize;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => {
                        metadata_calls += 1;
                        // Startup has leader 1; refresh during election returns leader -1.
                        let leader = if metadata_calls == 1 { 1 } else { -1 };
                        encode_single_partition_metadata_v13(corr, port, TOPIC, leader)
                    }
                    2 => encode_list_offsets_v10(corr, TOPIC, 0, 0),
                    1 => {
                        assert_eq!(req.api_version, 18);
                        encode_fetch_response_v18(
                            corr,
                            crate::utils::TopicId::from_bytes([1; 16]),
                            &[(0, KafkaCode::NotLeaderForPartition.code(), 1, &[])],
                        )
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            metadata_calls
        });

        let mut consumer = Consumer::from_hosts(vec![addr.to_string()])
            .with_topic(TOPIC.to_owned())
            .with_fallback_offset(FetchOffset::Earliest)
            .create()
            .unwrap();

        let err = consumer.poll().unwrap_err();
        drop(consumer);
        let metadata_calls = server.join().unwrap();

        assert_eq!(metadata_calls, 2);
        assert!(matches!(err, Error::Kafka(KafkaCode::LeaderNotAvailable)));
    }

    #[test]
    fn poll_recovers_on_unknown_topic_id_topic_recreation() {
        use std::net::TcpListener;
        use std::thread;

        use crate::test_support::{
            encode_api_versions_v4, encode_list_offsets_v10,
            encode_single_partition_metadata_v13_with_id, read_frame, write_frame,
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
            let mut fetch_calls = 0usize;
            let mut saw_new_id = false;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => {
                        metadata_calls += 1;
                        let tid = if metadata_calls == 1 { old_id } else { new_id };
                        encode_single_partition_metadata_v13_with_id(corr, port, TOPIC, tid, 1)
                    }
                    2 => {
                        let off = if metadata_calls == 1 { 10 } else { 0 };
                        encode_list_offsets_v10(corr, TOPIC, 0, off)
                    }
                    1 => {
                        assert_eq!(req.api_version, 18);
                        fetch_calls += 1;
                        if fetch_calls == 1 {
                            assert!(req.body.windows(16).any(|w| w == old_id.as_bytes()));
                            encode_fetch_response_v18(
                                corr,
                                old_id,
                                &[(0, KafkaCode::UnknownTopicId.code(), 0, &[])],
                            )
                        } else {
                            saw_new_id = req.body.windows(16).any(|w| w == new_id.as_bytes());
                            let batch = encode_record_batch(
                                &[(None, Some(b"recreated-topic".as_slice()))],
                                Compression::NONE,
                            )
                            .unwrap();
                            encode_fetch_response_v18(corr, new_id, &[(0, 0, 1, &batch)])
                        }
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            (metadata_calls, fetch_calls, saw_new_id)
        });

        let mut consumer = Consumer::from_hosts(vec![addr.to_string()])
            .with_topic(TOPIC.to_owned())
            .with_fallback_offset(FetchOffset::Earliest)
            .create()
            .unwrap();
        consumer.consume_message(TOPIC, 0, 100).unwrap();
        consumer.seek(TOPIC, 0, 101).unwrap();

        let mss = consumer.poll().unwrap();
        assert_eq!(consumer.last_consumed_message(TOPIC, 0), None);
        let fetched: Vec<_> = mss
            .iter()
            .flat_map(|ms| {
                ms.messages()
                    .iter()
                    .map(|m| (m.offset, m.value.unwrap_or_default().to_vec()))
            })
            .collect();
        drop(consumer);
        let (metadata_calls, fetch_calls, saw_new_id) = server.join().unwrap();

        assert_eq!(metadata_calls, 2);
        assert_eq!(fetch_calls, 2);
        assert!(saw_new_id);
        assert_eq!(fetched, vec![(0, b"recreated-topic".to_vec())]);
    }

    #[test]
    fn poll_returns_unknown_topic_id_on_recreation_when_auto_reset_disabled() {
        use std::net::TcpListener;
        use std::thread;

        use crate::test_support::{
            encode_api_versions_v4, encode_list_offsets_v10,
            encode_single_partition_metadata_v13_with_id, read_frame, write_frame,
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
            let mut fetch_calls = 0usize;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => {
                        metadata_calls += 1;
                        let tid = if metadata_calls == 1 { old_id } else { new_id };
                        encode_single_partition_metadata_v13_with_id(corr, port, TOPIC, tid, 1)
                    }
                    2 => encode_list_offsets_v10(corr, TOPIC, 0, 10),
                    1 => {
                        fetch_calls += 1;
                        if fetch_calls == 1 {
                            encode_fetch_response_v18(
                                corr,
                                old_id,
                                &[(0, KafkaCode::UnknownTopicId.code(), 0, &[])],
                            )
                        } else {
                            let batch = encode_record_batch(
                                &[(None, Some(b"after-seek".as_slice()))],
                                Compression::NONE,
                            )
                            .unwrap();
                            encode_fetch_response_v18(corr, new_id, &[(0, 0, 1, &batch)])
                        }
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            metadata_calls
        });

        let mut consumer = Consumer::from_hosts(vec![addr.to_string()])
            .with_topic(TOPIC.to_owned())
            .with_fallback_offset(FetchOffset::Earliest)
            .with_auto_offset_reset(None)
            .create()
            .unwrap();
        consumer.consume_message(TOPIC, 0, 100).unwrap();

        let err = consumer.poll().unwrap_err();
        assert!(matches!(err, Error::Kafka(KafkaCode::UnknownTopicId)));

        // A second poll without `seek` must continue returning UnknownTopicId
        // rather than silently fetching the recreated topic from the old offset.
        let err2 = consumer.poll().unwrap_err();
        assert!(matches!(err2, Error::Kafka(KafkaCode::UnknownTopicId)));

        // Calling `seek` explicitly acknowledges the new topic, clears the
        // sticky reset state, and clears stale `consumed_offsets` so lower
        // offsets on the recreated topic can be consumed and committed.
        consumer.seek(TOPIC, 0, 0).unwrap();
        assert_eq!(consumer.last_consumed_message(TOPIC, 0), None);
        let mss = consumer.poll().unwrap();
        for ms in &mss {
            consumer.consume_messageset(&ms).unwrap();
        }
        assert_eq!(consumer.last_consumed_message(TOPIC, 0), Some(0));
        let fetched: Vec<_> = mss
            .iter()
            .flat_map(|ms| {
                ms.messages()
                    .iter()
                    .map(|m| (m.offset, m.value.unwrap_or_default().to_vec()))
            })
            .collect();
        drop(consumer);
        let metadata_calls = server.join().unwrap();

        assert_eq!(metadata_calls, 2);
        assert_eq!(fetched, vec![(0, b"after-seek".to_vec())]);
    }

    #[test]
    fn poll_resets_offsets_when_delete_is_observed_before_recreate() {
        use std::net::TcpListener;
        use std::thread;

        use crate::test_support::{
            encode_api_versions_v4, encode_list_offsets_v10,
            encode_single_partition_metadata_v13_with_id, read_frame, write_frame,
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
            let mut fetch_calls = 0usize;
            let mut second_fetch_offset = None;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => {
                        metadata_calls += 1;
                        if metadata_calls == 1 {
                            encode_single_partition_metadata_v13_with_id(
                                corr, port, TOPIC, old_id, 1,
                            )
                        } else if metadata_calls == 2 {
                            // Topic deleted: Metadata returns UnknownTopicOrPartition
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
                            w.i16(KafkaCode::UnknownTopicOrPartition.code());
                            w.nullable_string(Some(TOPIC)).unwrap();
                            w.uuid(TopicId::ZERO);
                            w.bool(false);
                            w.array_len(0).unwrap();
                            w.i32(0);
                            w.tags();
                            w.i16(0);
                            w.tags();
                            buf
                        } else {
                            // Topic recreated with a brand new TopicId
                            encode_single_partition_metadata_v13_with_id(
                                corr, port, TOPIC, new_id, 1,
                            )
                        }
                    }
                    2 => {
                        let off = if metadata_calls == 1 { 50 } else { 0 };
                        encode_list_offsets_v10(corr, TOPIC, 0, off)
                    }
                    1 => {
                        fetch_calls += 1;
                        if fetch_calls == 1 {
                            encode_fetch_response_v18(
                                corr,
                                old_id,
                                &[(0, KafkaCode::UnknownTopicId.code(), 0, &[])],
                            )
                        } else {
                            // Verify Fetch uses new_id and reset offset 0 (not old offset 50).
                            let pos = req
                                .body
                                .windows(16)
                                .position(|w| w == new_id.as_bytes())
                                .expect("new TopicId in Fetch v18");
                            // After TopicId(16): partitions_len(1) + pid(4) + epoch(4) + offset(8)
                            let off_start = pos + 16 + 1 + 4 + 4;
                            second_fetch_offset = Some(i64::from_be_bytes(
                                req.body[off_start..off_start + 8].try_into().unwrap(),
                            ));
                            let batch = encode_record_batch(
                                &[(None, Some(b"recreated-after-delete".as_slice()))],
                                Compression::NONE,
                            )
                            .unwrap();
                            encode_fetch_response_v18(corr, new_id, &[(0, 0, 1, &batch)])
                        }
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            (metadata_calls, fetch_calls, second_fetch_offset)
        });

        let mut consumer = Consumer::from_hosts(vec![addr.to_string()])
            .with_topic(TOPIC.to_owned())
            .with_fallback_offset(FetchOffset::Earliest)
            .create()
            .unwrap();
        consumer.consume_message(TOPIC, 0, 49).unwrap();

        // Poll 1 observes deletion (`UnknownTopicOrPartition` removes topic from ClientState).
        assert!(matches!(
            consumer.poll(),
            Err(Error::Kafka(KafkaCode::UnknownTopicOrPartition))
        ));

        // Poll 2 observes recreation (`None -> Some(new_id)` vs consumer's sticky `old_id`)
        // and MUST reset offset to 0 instead of reusing offset 50.
        let mss = consumer.poll().unwrap();
        assert_eq!(consumer.last_consumed_message(TOPIC, 0), None);
        let fetched: Vec<_> = mss
            .iter()
            .flat_map(|ms| {
                ms.messages()
                    .iter()
                    .map(|m| (m.offset, m.value.unwrap_or_default().to_vec()))
            })
            .collect();
        drop(consumer);
        let (metadata_calls, fetch_calls, second_fetch_offset) = server.join().unwrap();

        assert_eq!(metadata_calls, 3);
        assert_eq!(fetch_calls, 2);
        assert_eq!(second_fetch_offset, Some(0));
        assert_eq!(fetched, vec![(0, b"recreated-after-delete".to_vec())]);
    }

    #[test]
    fn poll_retries_recreation_reset_after_transient_list_offsets_failure() {
        use std::net::TcpListener;
        use std::thread;

        use crate::test_support::{
            encode_api_versions_v4, encode_list_offsets_v10,
            encode_single_partition_metadata_v13_with_id, read_frame, write_frame,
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
            let mut list_offsets_calls = 0usize;
            let mut fetch_calls = 0usize;
            let mut second_fetch_offset = None;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => {
                        metadata_calls += 1;
                        let tid = if metadata_calls == 1 { old_id } else { new_id };
                        encode_single_partition_metadata_v13_with_id(corr, port, TOPIC, tid, 1)
                    }
                    2 => {
                        list_offsets_calls += 1;
                        if list_offsets_calls == 1 {
                            encode_list_offsets_v10(corr, TOPIC, 0, 50)
                        } else if list_offsets_calls == 2 {
                            // First reset attempt fails with LeaderNotAvailable on fresh topic
                            let mut buf = Vec::new();
                            let mut w = Writer::new(&mut buf, true);
                            w.i32(corr);
                            w.tags();
                            w.i32(0);
                            w.array_len(1).unwrap();
                            w.string(TOPIC).unwrap();
                            w.array_len(1).unwrap();
                            w.i32(0);
                            w.i16(KafkaCode::LeaderNotAvailable.code());
                            w.i64(-1);
                            w.i64(-1);
                            w.i32(-1);
                            w.tags();
                            w.tags();
                            w.tags();
                            buf
                        } else {
                            encode_list_offsets_v10(corr, TOPIC, 0, 0)
                        }
                    }
                    1 => {
                        fetch_calls += 1;
                        if fetch_calls == 1 {
                            encode_fetch_response_v18(
                                corr,
                                old_id,
                                &[(0, KafkaCode::UnknownTopicId.code(), 0, &[])],
                            )
                        } else {
                            let pos = req
                                .body
                                .windows(16)
                                .position(|w| w == new_id.as_bytes())
                                .expect("new TopicId in Fetch v18");
                            let off_start = pos + 16 + 1 + 4 + 4;
                            second_fetch_offset = Some(i64::from_be_bytes(
                                req.body[off_start..off_start + 8].try_into().unwrap(),
                            ));
                            let batch = encode_record_batch(
                                &[(None, Some(b"reset-retried".as_slice()))],
                                Compression::NONE,
                            )
                            .unwrap();
                            encode_fetch_response_v18(corr, new_id, &[(0, 0, 1, &batch)])
                        }
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            (list_offsets_calls, fetch_calls, second_fetch_offset)
        });

        let mut consumer = Consumer::from_hosts(vec![addr.to_string()])
            .with_topic(TOPIC.to_owned())
            .with_fallback_offset(FetchOffset::Earliest)
            .create()
            .unwrap();
        consumer.consume_message(TOPIC, 0, 49).unwrap();

        // Poll 1 detects recreation, attempts reset, hits transient LeaderNotAvailable.
        let err = consumer.poll().unwrap_err();
        assert!(matches!(
            err,
            Error::TopicPartitionError {
                error_code: KafkaCode::LeaderNotAvailable,
                ..
            }
        ));

        // Poll 2 MUST retry the offset reset before fetching (never reuse offset 50).
        let mss = consumer.poll().unwrap();
        assert_eq!(consumer.last_consumed_message(TOPIC, 0), None);
        let fetched: Vec<_> = mss
            .iter()
            .flat_map(|ms| {
                ms.messages()
                    .iter()
                    .map(|m| (m.offset, m.value.unwrap_or_default().to_vec()))
            })
            .collect();
        drop(consumer);
        let (list_offsets_calls, fetch_calls, second_fetch_offset) = server.join().unwrap();

        assert_eq!(list_offsets_calls, 3);
        assert_eq!(fetch_calls, 2);
        assert_eq!(second_fetch_offset, Some(0));
        assert_eq!(fetched, vec![(0, b"reset-retried".to_vec())]);
    }

    #[test]
    fn fetch_caps_to_v12_when_topic_id_is_missing() {
        use std::net::TcpListener;
        use std::thread;

        use crate::test_support::{
            encode_api_versions_v4, encode_list_offsets_v10,
            encode_single_partition_metadata_v13_with_id, read_frame, write_frame,
        };
        use crate::utils::TopicId;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = i32::from(addr.port());

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut negotiated_fetch_version = None;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => encode_single_partition_metadata_v13_with_id(
                        corr,
                        port,
                        TOPIC,
                        TopicId::ZERO,
                        1,
                    ),
                    2 => encode_list_offsets_v10(corr, TOPIC, 0, 0),
                    1 => {
                        negotiated_fetch_version = Some(req.api_version);
                        let batch = encode_record_batch(
                            &[(None, Some(b"v12-fallback".as_slice()))],
                            Compression::NONE,
                        )
                        .unwrap();
                        encode_fetch_response_v12(corr, TOPIC, &[(0, 0, 1, &batch)])
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            negotiated_fetch_version
        });

        let mut consumer = Consumer::from_hosts(vec![addr.to_string()])
            .with_topic(TOPIC.to_owned())
            .with_fallback_offset(FetchOffset::Earliest)
            .create()
            .unwrap();

        let mss = consumer.poll().unwrap();
        let fetched: Vec<_> = mss
            .iter()
            .flat_map(|ms| {
                ms.messages()
                    .iter()
                    .map(|m| m.value.unwrap_or_default().to_vec())
            })
            .collect();
        drop(consumer);
        let version = server.join().unwrap();

        assert_eq!(version, Some(12));
        assert_eq!(fetched, vec![b"v12-fallback".to_vec()]);
    }

    #[test]
    fn startup_out_of_range_committed_offset_clears_stale_consumed_offset() {
        use std::net::TcpListener;
        use std::thread;

        use crate::client::GroupOffsetStorage;
        use crate::codecs::Writer;
        use crate::test_support::{
            encode_api_versions_v4, encode_list_offsets_v10,
            encode_single_partition_metadata_v13_with_id, read_frame, write_frame,
        };
        use crate::utils::TopicId;

        let tid = TopicId::from_bytes([0x55; 16]);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = i32::from(addr.port());

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut list_offsets_calls = 0usize;
            let mut committed_offset = None;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => encode_single_partition_metadata_v13_with_id(corr, port, TOPIC, tid, 1),
                    10 => {
                        // FindCoordinator v6
                        let mut buf = Vec::new();
                        let mut w = Writer::new(&mut buf, true);
                        w.i32(corr);
                        w.tags();
                        w.i32(0); // throttle_time_ms
                        w.array_len(1).unwrap();
                        w.string("g1").unwrap();
                        w.i32(1); // node_id
                        w.string("127.0.0.1").unwrap();
                        w.i32(port);
                        w.i16(0); // error_code
                        w.nullable_string(None).unwrap();
                        w.tags();
                        w.tags();
                        buf
                    }
                    9 => {
                        // OffsetFetch v10: committed offset 1000 (out of range for [0, 1])
                        let mut buf = Vec::new();
                        let mut w = Writer::new(&mut buf, true);
                        w.i32(corr);
                        w.tags();
                        w.i32(0); // throttle_time_ms
                        w.array_len(1).unwrap(); // groups
                        w.string("g1").unwrap();
                        w.array_len(1).unwrap(); // topics
                        w.uuid(tid);
                        w.array_len(1).unwrap(); // partitions
                        w.i32(0);
                        w.i64(1000); // stale committed offset (> latest)
                        w.i32(-1);
                        w.nullable_string(None).unwrap();
                        w.i16(0);
                        w.tags();
                        w.tags();
                        w.i16(0); // group error
                        w.tags();
                        w.tags();
                        buf
                    }
                    2 => {
                        // Call 1: Latest = 1, Call 2: Earliest = 0
                        list_offsets_calls += 1;
                        let offset = i64::from(list_offsets_calls == 1);
                        encode_list_offsets_v10(corr, TOPIC, 0, offset)
                    }
                    1 => {
                        let batch = encode_record_batch(
                            &[(None, Some(b"after-recreate".as_slice()))],
                            Compression::NONE,
                        )
                        .unwrap();
                        encode_fetch_response_v18(corr, tid, &[(0, 0, 1, &batch)])
                    }
                    8 => {
                        // OffsetCommit v10: extract committed offset after TopicId(16) + parts_len(1) + pid(4)
                        let pos = req
                            .body
                            .windows(16)
                            .position(|w| w == tid.as_bytes())
                            .expect("TopicId in OffsetCommit v10");
                        let off_start = pos + 16 + 1 + 4;
                        committed_offset = Some(i64::from_be_bytes(
                            req.body[off_start..off_start + 8].try_into().unwrap(),
                        ));
                        let mut buf = Vec::new();
                        let mut w = Writer::new(&mut buf, true);
                        w.i32(corr);
                        w.tags();
                        w.i32(0);
                        w.array_len(1).unwrap();
                        w.uuid(tid);
                        w.array_len(1).unwrap();
                        w.i32(0);
                        w.i16(0);
                        w.tags();
                        w.tags();
                        w.tags();
                        buf
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            committed_offset
        });

        let mut consumer = Consumer::from_hosts(vec![addr.to_string()])
            .with_topic(TOPIC.to_owned())
            .with_group("g1".to_owned())
            .with_offset_storage(Some(GroupOffsetStorage::Kafka))
            .with_fallback_offset(FetchOffset::Earliest)
            .create()
            .unwrap();

        // Stale committed offset 1000 must NOT remain in consumed_offsets after fallback.
        assert_eq!(consumer.last_consumed_message(TOPIC, 0), None);

        let mss = consumer.poll().unwrap();
        for ms in &mss {
            consumer.consume_messageset(&ms).unwrap();
        }
        assert_eq!(consumer.last_consumed_message(TOPIC, 0), Some(0));
        consumer.commit_consumed().unwrap();

        drop(consumer);
        let committed = server.join().unwrap();
        assert_eq!(committed, Some(1));
    }

    #[test]
    fn poll_auto_resets_both_recreated_and_out_of_range_topics_in_same_poll() {
        use std::net::TcpListener;
        use std::thread;

        use crate::codecs::Writer;
        use crate::test_support::{encode_api_versions_v4, read_frame, write_frame};
        use crate::utils::TopicId;

        let t1_old = TopicId::from_bytes([0x11; 16]);
        let t1_new = TopicId::from_bytes([0x22; 16]);
        let t2_id = TopicId::from_bytes([0x33; 16]);

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = i32::from(addr.port());

        let encode_two_topic_md = move |corr: i32, t1_id: TopicId| {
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
            w.array_len(2).unwrap();
            for (name, tid) in [("t1", t1_id), ("t2", t2_id)] {
                w.i16(0);
                w.nullable_string(Some(name)).unwrap();
                w.uuid(tid);
                w.bool(false);
                w.array_len(1).unwrap();
                w.i16(0);
                w.i32(0);
                w.i32(1);
                w.i32(1);
                w.array_len(0).unwrap();
                w.array_len(0).unwrap();
                w.array_len(0).unwrap();
                w.tags();
                w.i32(0);
                w.tags();
            }
            w.i16(0);
            w.tags();
            buf
        };

        let encode_list_offsets = |corr: i32, topics: &[(&str, i64)]| {
            let mut buf = Vec::new();
            let mut w = Writer::new(&mut buf, true);
            w.i32(corr);
            w.tags();
            w.i32(0);
            w.array_len(topics.len()).unwrap();
            for &(topic, offset) in topics {
                w.string(topic).unwrap();
                w.array_len(1).unwrap();
                w.i32(0);
                w.i16(0);
                w.i64(-1);
                w.i64(offset);
                w.i32(0);
                w.tags();
                w.tags();
            }
            w.tags();
            buf
        };

        let encode_two_topic_fetch = |corr: i32, entries: &[(TopicId, i16, &[u8])]| {
            let mut buf = Vec::new();
            let mut w = Writer::new(&mut buf, true);
            w.i32(corr);
            w.tags();
            w.i32(0);
            w.i16(0);
            w.i32(0);
            w.array_len(entries.len()).unwrap();
            for &(tid, err, batch) in entries {
                w.uuid(tid);
                w.array_len(1).unwrap();
                w.i32(0);
                w.i16(err);
                w.i64(1);
                w.i64(1);
                w.i64(0);
                w.array_len(0).unwrap();
                w.i32(-1);
                w.nullable_bytes(Some(batch)).unwrap();
                w.tags();
                w.tags();
            }
            w.tags();
            buf
        };

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut md_calls = 0usize;
            let mut lo_calls = 0usize;
            let mut fetch_calls = 0usize;
            while let Some(req) = read_frame(&mut stream) {
                let corr = req.correlation_id;
                let resp = match req.api_key {
                    18 => encode_api_versions_v4(corr),
                    3 => {
                        md_calls += 1;
                        encode_two_topic_md(corr, if md_calls == 1 { t1_old } else { t1_new })
                    }
                    2 => {
                        lo_calls += 1;
                        match lo_calls {
                            1 => encode_list_offsets(corr, &[("t1", 0), ("t2", 0)]),
                            2 => encode_list_offsets(corr, &[("t1", 0)]),
                            _ => encode_list_offsets(corr, &[("t2", 0)]),
                        }
                    }
                    1 => {
                        fetch_calls += 1;
                        match fetch_calls {
                            // Fetch 1: t1 recreated (`UnknownTopicId`), t2 out of range.
                            1 => encode_two_topic_fetch(
                                corr,
                                &[
                                    (t1_old, KafkaCode::UnknownTopicId.code(), &[]),
                                    (t2_id, KafkaCode::OffsetOutOfRange.code(), &[]),
                                ],
                            ),
                            // Fetch 2 (after t1 reset): t1 succeeds, t2 still out of range.
                            2 => encode_two_topic_fetch(
                                corr,
                                &[
                                    (t1_new, 0, &[]),
                                    (t2_id, KafkaCode::OffsetOutOfRange.code(), &[]),
                                ],
                            ),
                            // Fetch 3 (after t2 reset): both succeed!
                            _ => {
                                let b1 = encode_record_batch(
                                    &[(None, Some(b"from-t1".as_slice()))],
                                    Compression::NONE,
                                )
                                .unwrap();
                                let b2 = encode_record_batch(
                                    &[(None, Some(b"from-t2".as_slice()))],
                                    Compression::NONE,
                                )
                                .unwrap();
                                encode_two_topic_fetch(corr, &[(t1_new, 0, &b1), (t2_id, 0, &b2)])
                            }
                        }
                    }
                    _ => panic!("unexpected api_key"),
                };
                write_frame(&mut stream, &resp);
            }
            fetch_calls
        });

        let mut consumer = Consumer::from_hosts(vec![addr.to_string()])
            .with_topic("t1".to_owned())
            .with_topic("t2".to_owned())
            .with_fallback_offset(FetchOffset::Earliest)
            .create()
            .unwrap();

        let mss = consumer.poll().unwrap();
        let mut values: Vec<Vec<u8>> = mss
            .iter()
            .flat_map(|ms| {
                ms.messages()
                    .iter()
                    .map(|m| m.value.unwrap_or_default().to_vec())
            })
            .collect();
        values.sort();
        drop(consumer);
        let fetch_calls = server.join().unwrap();

        assert_eq!(fetch_calls, 3);
        assert_eq!(values, vec![b"from-t1".to_vec(), b"from-t2".to_vec()]);
    }

    #[test]
    fn commit_consumed_validates_group_and_storage_and_skips_clean_commits() {
        // Without a group, commit_consumed returns UnsetGroupId.
        let (mut no_group, _) = consumer_for_fetch_test(&[0]);
        assert!(matches!(
            no_group.commit_consumed(),
            Err(Error::UnsetGroupId)
        ));

        // With a group but no offset_storage, commit_consumed returns UnsetOffsetStorage.
        let (mut no_storage, _) = consumer_for_fetch_test(&[0]);
        no_storage.config.group = "g1".to_owned();
        no_storage.consume_message(TOPIC, 0, 5).unwrap();
        assert!(matches!(
            no_storage.commit_consumed(),
            Err(Error::UnsetOffsetStorage)
        ));

        // With group + storage set, calling commit_consumed with no dirty offsets
        // is a local no-op (no network call attempted).
        let (mut clean, _) = consumer_for_fetch_test(&[0]);
        clean.config.group = "g1".to_owned();
        clean
            .client
            .set_group_offset_storage(Some(crate::client::GroupOffsetStorage::Kafka));
        clean.commit_consumed().unwrap();
    }

    #[test]
    fn poll_refreshes_metadata_after_leader_dies() {
        use crate::client::FetchOffset;
        use crate::test_cluster::{Cluster, METADATA, TOPIC};

        let cluster = Cluster::start(2, &[2]);
        let mut consumer = super::Consumer::from_hosts(cluster.host(1))
            .with_topic(TOPIC.to_owned())
            .with_fallback_offset(FetchOffset::Earliest)
            .create()
            .unwrap();
        assert!(consumer.poll().unwrap().is_empty());

        {
            let mut state = cluster.state();
            state.stop(2);
            state.set_leaders(&[1]);
            state.logs[0].push(b"new".to_vec());
            state.requests.clear();
        }
        let sets = consumer.poll().unwrap();
        let set = sets.iter().next().unwrap();
        assert_eq!(set.messages()[0].value, Some(&b"new"[..]));
        assert_eq!(cluster.state().requests(METADATA), 1);
    }

    #[test]
    fn poll_returns_io_error_when_metadata_refresh_fails_and_recovers_later() {
        use crate::client::FetchOffset;
        use crate::error::Error;
        use crate::test_cluster::{Cluster, TOPIC};

        let cluster = Cluster::start(2, &[2]);
        let mut consumer = super::Consumer::from_hosts(cluster.host(1))
            .with_topic(TOPIC.to_owned())
            .with_fallback_offset(FetchOffset::Earliest)
            .create()
            .unwrap();
        {
            let mut state = cluster.state();
            state.stop(2);
            state
                .metadata_errors
                .insert(1, KafkaCode::BrokerNotAvailable);
            state.logs[0].push(b"new".to_vec());
        }
        assert!(matches!(consumer.poll(), Err(Error::Io(_))));

        {
            let mut state = cluster.state();
            state.metadata_errors.clear();
            state.set_leaders(&[1]);
        }
        assert!(!consumer.poll().unwrap().is_empty());
    }
}

#[cfg(test)]
mod offset_lookup_tests {
    use super::Consumer;
    use crate::client::{FetchOffset, KafkaClient};
    use crate::error::{Error, KafkaCode};
    use crate::test_cluster::{Cluster, LIST_OFFSETS, METADATA, TOPIC};

    fn poll_offsets(consumer: &mut Consumer) -> Vec<(i32, i64)> {
        let sets = consumer.poll().unwrap();
        let mut offsets = Vec::new();
        for set in &sets {
            offsets.extend(set.messages().iter().map(|m| (set.partition(), m.offset)));
        }
        offsets
    }

    #[test]
    fn unassigned_partition_with_dead_leader_does_not_matter() {
        let cluster = Cluster::start(2, &[1, 2]);
        {
            let mut state = cluster.state();
            state.logs[0].push(b"x".to_vec());
            state.stop(2);
        }
        let mut consumer = Consumer::from_hosts(cluster.host(1))
            .with_topic_partitions(TOPIC.to_owned(), &[0])
            .with_fallback_offset(FetchOffset::Earliest)
            .create()
            .unwrap();
        assert_eq!(poll_offsets(&mut consumer), [(0, 0)]);

        // The same applies to the reset of an offset which is out of range.
        consumer.seek(TOPIC, 0, 99).unwrap();
        assert_eq!(poll_offsets(&mut consumer), [(0, 0)]);
    }

    #[test]
    fn create_finds_new_leader() {
        // The old leader is alive or dead.
        for stop_old_leader in [false, true] {
            let cluster = Cluster::start(2, &[2]);
            let mut client = KafkaClient::new(cluster.host(1));
            client.load_metadata_all().unwrap();
            {
                let mut state = cluster.state();
                state.logs[0].push(b"x".to_vec());
                state.set_leaders(&[1]);
                if stop_old_leader {
                    state.stop(2);
                }
            }
            let mut consumer = Consumer::from_client(client)
                .with_topic(TOPIC.to_owned())
                .with_fallback_offset(FetchOffset::Earliest)
                .create()
                .unwrap();
            assert_eq!(poll_offsets(&mut consumer), [(0, 0)]);
        }
    }

    #[test]
    fn offset_reset_refreshes_stale_metadata_once() {
        let cluster = Cluster::start(1, &[1]);
        cluster.state().logs[0].push(b"x".to_vec());
        let mut consumer = Consumer::from_hosts(cluster.host(1))
            .with_topic(TOPIC.to_owned())
            .with_fallback_offset(FetchOffset::Earliest)
            .create()
            .unwrap();

        consumer.seek(TOPIC, 0, 99).unwrap();
        {
            let mut state = cluster.state();
            state.requests.clear();
            state.list_offsets_errors = [KafkaCode::NotLeaderForPartition].into();
        }
        assert_eq!(poll_offsets(&mut consumer), [(0, 0)]);
        assert_eq!(cluster.state().requests(METADATA), 1);

        consumer.seek(TOPIC, 0, 99).unwrap();
        {
            let mut state = cluster.state();
            state.requests.clear();
            state.list_offsets_errors = [KafkaCode::NotLeaderForPartition; 2].into();
        }
        assert!(consumer.poll().is_err());
        assert_eq!(cluster.state().requests(METADATA), 1);
        assert_eq!(cluster.state().requests(LIST_OFFSETS), 2);
    }

    #[test]
    fn recreated_topic_reset_refreshes_stale_metadata() {
        let cluster = Cluster::start(1, &[1]);
        cluster.state().logs[0].push(b"x".to_vec());
        let mut consumer = Consumer::from_hosts(cluster.host(1))
            .with_topic(TOPIC.to_owned())
            .with_fallback_offset(FetchOffset::Earliest)
            .create()
            .unwrap();
        for fetch_state in consumer.state.fetch_offsets.values_mut() {
            fetch_state.needs_reset = true;
        }
        cluster.state().list_offsets_errors = [KafkaCode::NotLeaderForPartition].into();
        assert_eq!(poll_offsets(&mut consumer), [(0, 0)]);
    }

    #[test]
    fn offset_reset_happens_once_per_poll() {
        let cluster = Cluster::start(1, &[1]);
        let mut consumer = Consumer::from_hosts(cluster.host(1))
            .with_topic(TOPIC.to_owned())
            .with_fallback_offset(FetchOffset::Earliest)
            .create()
            .unwrap();
        {
            let mut state = cluster.state();
            state.requests.clear();
            state.fetch_error = Some(KafkaCode::OffsetOutOfRange);
        }
        assert!(consumer.poll().is_err());
        assert_eq!(cluster.state().requests(LIST_OFFSETS), 1);
    }

    #[test]
    fn failed_refresh_returns_the_error_of_the_reset() {
        let cluster = Cluster::start(1, &[1]);
        cluster.state().logs[0].push(b"x".to_vec());
        let mut consumer = Consumer::from_hosts(cluster.host(1))
            .with_topic(TOPIC.to_owned())
            .with_fallback_offset(FetchOffset::Earliest)
            .create()
            .unwrap();
        consumer.seek(TOPIC, 0, 99).unwrap();
        {
            let mut state = cluster.state();
            state.list_offsets_errors = [KafkaCode::NotLeaderForPartition].into();
            state
                .metadata_errors
                .insert(1, KafkaCode::RebootstrapRequired);
        }
        let err = consumer.poll().unwrap_err();
        assert!(
            matches!(
                err,
                Error::TopicPartitionError {
                    error_code: KafkaCode::NotLeaderForPartition,
                    ..
                }
            ),
            "{err:?}"
        );

        cluster.state().metadata_errors.clear();
        assert_eq!(poll_offsets(&mut consumer), [(0, 0)]);
    }

    #[test]
    fn reset_by_time_does_not_skip_record_which_arrives_during_lookup() {
        let cluster = Cluster::start(1, &[1]);
        let mut consumer = Consumer::from_hosts(cluster.host(1))
            .with_topic(TOPIC.to_owned())
            .with_fallback_offset(FetchOffset::Earliest)
            .with_auto_offset_reset(Some(FetchOffset::ByTime(0)))
            .create()
            .unwrap();
        consumer.seek(TOPIC, 0, 99).unwrap();
        cluster.state().append_after_time_lookup = Some(b"new".to_vec());
        assert_eq!(poll_offsets(&mut consumer), [(0, 0)]);
    }

    #[test]
    fn start_by_time_does_not_skip_record_which_arrives_during_lookup() {
        let cluster = Cluster::start(1, &[1]);
        cluster.state().append_after_time_lookup = Some(b"new".to_vec());
        let mut consumer = Consumer::from_hosts(cluster.host(1))
            .with_topic(TOPIC.to_owned())
            .with_fallback_offset(FetchOffset::ByTime(0))
            .create()
            .unwrap();
        assert_eq!(poll_offsets(&mut consumer), [(0, 0)]);
    }
}

#[cfg(test)]
mod consumed_offset_tests {
    use super::Consumer;
    use crate::client::{FetchOffset, GroupOffsetStorage};
    use crate::error::{Error, KafkaCode};
    use crate::test_cluster::{Cluster, OFFSET_COMMIT, TOPIC};

    /// A cluster with one partition of `num_records` records.
    fn cluster(num_records: usize) -> Cluster {
        let cluster = Cluster::start(1, &[1]);
        cluster.state().logs[0] = vec![b"x".to_vec(); num_records];
        cluster
    }

    fn consumer(cluster: &Cluster, auto_offset_reset: Option<FetchOffset>) -> Consumer {
        Consumer::from_hosts(cluster.host(1))
            .with_topic(TOPIC.to_owned())
            .with_group("g".to_owned())
            .with_offset_storage(Some(GroupOffsetStorage::Kafka))
            .with_fallback_offset(FetchOffset::Earliest)
            .with_auto_offset_reset(auto_offset_reset)
            .create()
            .unwrap()
    }

    fn assert_code(result: crate::Result<()>, expected: KafkaCode) {
        let err = result.unwrap_err();
        assert_eq!(super::unwrap_kafka_code(&err), Some(expected), "{err:?}");
    }

    #[test]
    fn negative_offsets_are_rejected() {
        let cluster = cluster(2);
        let mut consumer = consumer(&cluster, Some(FetchOffset::Earliest));
        consumer.seek(TOPIC, 0, 1).unwrap();

        // -1 is what `KafkaClient::list_offsets` returns for no match.
        assert_code(consumer.seek(TOPIC, 0, -1), KafkaCode::OffsetOutOfRange);
        assert_code(
            consumer.consume_message(TOPIC, 0, -1),
            KafkaCode::OffsetOutOfRange,
        );
        // An unassigned partition stays the more important error.
        assert_code(
            consumer.seek(TOPIC, 9, -1),
            KafkaCode::UnknownTopicOrPartition,
        );
        // The position is unchanged and there is nothing to commit.
        let sets = consumer.poll().unwrap();
        assert_eq!(sets.iter().next().unwrap().messages()[0].offset, 1);
        consumer.commit_consumed().unwrap();
        assert_eq!(cluster.state().requests(OFFSET_COMMIT), 0);
    }

    #[test]
    fn committed_offset_zero_means_nothing_consumed() {
        let cluster = cluster(1);
        cluster.state().committed.insert(0, 0);
        let mut consumer = consumer(&cluster, None);
        assert_eq!(consumer.last_consumed_message(TOPIC, 0), None);

        consumer.consume_message(TOPIC, 0, 0).unwrap();
        assert_eq!(consumer.last_consumed_message(TOPIC, 0), Some(0));
        consumer.commit_consumed().unwrap();
        assert_eq!(cluster.state().committed[&0], 1);
    }

    #[test]
    fn progress_is_not_committed_to_a_recreated_topic() {
        let cluster = cluster(5);
        let mut consumer = consumer(&cluster, Some(FetchOffset::Earliest));
        consumer.consume_message(TOPIC, 0, 4).unwrap();
        cluster.state().recreate_topic();

        // The first commit finds the new topic, the second one knows it.
        for _ in 0..2 {
            assert_code(consumer.commit_consumed(), KafkaCode::UnknownTopicId);
            assert!(cluster.state().committed.is_empty());
        }

        // The next poll starts to read the new topic, which is still empty.
        assert!(consumer.poll().unwrap().is_empty());
        consumer.commit_consumed().unwrap();
        cluster.state().logs[0].push(b"new".to_vec());
        for ms in &consumer.poll().unwrap() {
            consumer.consume_messageset(&ms).unwrap();
        }
        consumer.commit_consumed().unwrap();
        assert_eq!(cluster.state().committed[&0], 1);
    }

    #[test]
    fn progress_is_not_committed_while_a_reset_is_pending() {
        let cluster = cluster(5);
        let mut consumer = consumer(&cluster, None);
        consumer.consume_message(TOPIC, 0, 4).unwrap();
        cluster.state().recreate_topic();

        assert!(matches!(
            consumer.poll(),
            Err(Error::Kafka(KafkaCode::UnknownTopicId))
        ));
        assert_code(consumer.commit_consumed(), KafkaCode::UnknownTopicId);
        assert!(cluster.state().committed.is_empty());

        // A rejected seek doesn't end the reset.
        assert_code(consumer.seek(TOPIC, 0, -1), KafkaCode::OffsetOutOfRange);
        assert_code(consumer.commit_consumed(), KafkaCode::UnknownTopicId);

        consumer.seek(TOPIC, 0, 0).unwrap();
        consumer.commit_consumed().unwrap();
        assert!(cluster.state().committed.is_empty());
    }

    #[test]
    fn a_pending_reset_does_not_block_other_partitions() {
        let cluster = Cluster::start(1, &[1, 1]);
        cluster.state().logs = vec![vec![b"x".to_vec(); 5]; 2];
        let mut consumer = consumer(&cluster, None);
        consumer.consume_message(TOPIC, 0, 4).unwrap();
        consumer.consume_message(TOPIC, 1, 4).unwrap();
        cluster.state().recreate_topic();
        consumer.poll().unwrap_err();

        consumer.seek(TOPIC, 0, 0).unwrap();
        consumer.consume_message(TOPIC, 0, 0).unwrap();
        assert_code(consumer.commit_consumed(), KafkaCode::UnknownTopicId);
        assert_eq!(cluster.state().committed, [(0, 1)].into());

        // Only the progress of the old topic is left.
        assert_code(consumer.commit_consumed(), KafkaCode::UnknownTopicId);
        assert_eq!(cluster.state().requests(OFFSET_COMMIT), 1);
    }

    #[test]
    fn old_messages_are_not_consumed_on_a_recreated_topic() {
        let cluster = cluster(5);
        let mut consumer = consumer(&cluster, Some(FetchOffset::Earliest));
        let old = consumer.poll().unwrap();
        {
            let mut state = cluster.state();
            state.recreate_topic();
            state.logs[0].push(b"new".to_vec());
        }
        let new = consumer.poll().unwrap();

        for ms in &old {
            assert_code(consumer.consume_messageset(&ms), KafkaCode::UnknownTopicId);
        }
        assert_eq!(consumer.last_consumed_message(TOPIC, 0), None);
        for ms in &new {
            consumer.consume_messageset(&ms).unwrap();
        }
        assert_eq!(consumer.last_consumed_message(TOPIC, 0), Some(0));
    }

    #[test]
    fn old_messages_are_not_consumed_after_a_commit_found_the_new_topic() {
        let cluster = Cluster::start(1, &[1, 1]);
        cluster.state().logs = vec![vec![b"x".to_vec(); 5]; 2];
        let mut consumer = consumer(&cluster, Some(FetchOffset::Earliest));
        let old = consumer.poll().unwrap();
        cluster.state().recreate_topic();

        let mut sets = old.iter();
        consumer.consume_messageset(&sets.next().unwrap()).unwrap();
        assert_code(consumer.commit_consumed(), KafkaCode::UnknownTopicId);
        assert_code(
            consumer.consume_messageset(&sets.next().unwrap()),
            KafkaCode::UnknownTopicId,
        );
    }

    #[test]
    fn commit_is_retried_when_the_topic_is_the_same() {
        let cluster = cluster(5);
        let mut consumer = consumer(&cluster, None);
        consumer.consume_message(TOPIC, 0, 4).unwrap();
        // The coordinator doesn't know the topic id yet.
        cluster.state().commit_errors = [KafkaCode::UnknownTopicId].into();
        consumer.commit_consumed().unwrap();
        assert_eq!(cluster.state().committed[&0], 5);
    }
}
