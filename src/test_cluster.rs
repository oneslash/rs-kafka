//! An in-process mock Kafka cluster for tests which need more than one broker.
//!
//! It serves one topic. All brokers share one [`State`], which a test changes
//! to move leaders, append records, or make requests fail.

use std::collections::{HashMap, VecDeque};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;

use crate::codecs::Writer;
use crate::compression::Compression;
use crate::error::KafkaCode;
use crate::protocol::records::encode_kv_record_batch;
use crate::protocol::zreader::Reader;
use crate::test_support::{RawRequest, encode_api_versions_v4, read_frame, write_frame};
use crate::utils::TopicId;

pub(crate) const TOPIC: &str = "t";

pub(crate) const PRODUCE: i16 = 0;
pub(crate) const FETCH: i16 = 1;
pub(crate) const LIST_OFFSETS: i16 = 2;
pub(crate) const METADATA: i16 = 3;
pub(crate) const OFFSET_COMMIT: i16 = 8;
const OFFSET_FETCH: i16 = 9;
const FIND_COORDINATOR: i16 = 10;
const API_VERSIONS: i16 = 18;

#[derive(Default)]
struct Broker {
    port: i32,
    down: bool,
    /// Accepted connections, including the ones refused while `down`.
    connects: usize,
    streams: Vec<TcpStream>,
}

pub(crate) struct State {
    brokers: Vec<Broker>,
    /// The leader's broker id for each partition.
    leaders: Vec<i32>,
    leader_epoch: i32,
    /// How often the topic was created.
    generation: u8,
    topic_id: TopicId,
    /// The record values stored in each partition.
    pub logs: Vec<Vec<Vec<u8>>>,
    /// Results of the next `Produce` requests by partition, `None` is success.
    /// A leader succeeds when nothing is left.
    pub produce_results: HashMap<i32, VecDeque<Option<KafkaCode>>>,
    /// Error of all `Fetch` partition results.
    pub fetch_error: Option<KafkaCode>,
    /// Errors of the next `ListOffsets` partition results.
    pub list_offsets_errors: VecDeque<KafkaCode>,
    /// Append this record when a `ListOffsets` request looks for a timestamp,
    /// after the lookup.
    pub append_after_time_lookup: Option<Vec<u8>>,
    /// The committed offset by partition, for all groups.
    pub committed: HashMap<i32, i64>,
    /// Errors of the next `OffsetCommit` partition results.
    pub commit_errors: VecDeque<KafkaCode>,
    /// Top-level `Metadata` error by broker id.
    pub metadata_errors: HashMap<i32, KafkaCode>,
    /// Number of requests received by api key.
    pub requests: HashMap<i16, usize>,
}

impl State {
    pub fn set_leaders(&mut self, leaders: &[i32]) {
        self.leaders = leaders.to_vec();
        self.leader_epoch += 1;
    }

    /// Deletes the topic and creates an empty one with the same name.
    pub fn recreate_topic(&mut self) {
        self.generation += 1;
        self.topic_id = TopicId::from_bytes([self.generation; 16]);
        self.logs.iter_mut().for_each(Vec::clear);
        self.committed.clear();
    }

    pub fn requests(&self, api_key: i16) -> usize {
        self.requests.get(&api_key).copied().unwrap_or(0)
    }

    pub fn connects(&self, broker: i32) -> usize {
        self.brokers[index(broker)].connects
    }

    /// Closes all connections of the broker and every new one it accepts.
    pub fn stop(&mut self, broker: i32) {
        let broker = &mut self.brokers[index(broker)];
        broker.down = true;
        for stream in broker.streams.drain(..) {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    pub fn restart(&mut self, broker: i32) {
        self.brokers[index(broker)].down = false;
    }
}

/// Broker ids start at 1.
fn index(id: i32) -> usize {
    usize::try_from(id - 1).unwrap()
}

pub(crate) struct Cluster(Arc<Mutex<State>>);

impl Cluster {
    /// Starts `num_brokers` brokers. `leaders` holds the leader of each partition.
    pub fn start(num_brokers: i32, leaders: &[i32]) -> Cluster {
        let listeners: Vec<_> = (0..num_brokers)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let state = Arc::new(Mutex::new(State {
            brokers: listeners
                .iter()
                .map(|l| Broker {
                    port: i32::from(l.local_addr().unwrap().port()),
                    ..Broker::default()
                })
                .collect(),
            leaders: leaders.to_vec(),
            leader_epoch: 1,
            generation: 1,
            topic_id: TopicId::from_bytes([1; 16]),
            logs: vec![Vec::new(); leaders.len()],
            produce_results: HashMap::new(),
            fetch_error: None,
            list_offsets_errors: VecDeque::new(),
            append_after_time_lookup: None,
            committed: HashMap::new(),
            commit_errors: VecDeque::new(),
            metadata_errors: HashMap::new(),
            requests: HashMap::new(),
        }));
        for (id, listener) in (1..).zip(listeners) {
            let state = Arc::clone(&state);
            thread::spawn(move || accept(id, &listener, &state));
        }
        Cluster(state)
    }

    pub fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap()
    }

    /// The address of the given broker as a bootstrap host list.
    pub fn host(&self, broker: i32) -> Vec<String> {
        vec![format!(
            "127.0.0.1:{}",
            self.state().brokers[index(broker)].port
        )]
    }
}

fn accept(id: i32, listener: &TcpListener, state: &Arc<Mutex<State>>) {
    for stream in listener.incoming() {
        let mut stream = stream.unwrap();
        {
            let broker = &mut state.lock().unwrap().brokers[index(id)];
            broker.connects += 1;
            if broker.down {
                continue;
            }
            broker.streams.push(stream.try_clone().unwrap());
        }
        let state = Arc::clone(state);
        thread::spawn(move || {
            while let Some(req) = read_frame(&mut stream) {
                let resp = {
                    let mut state = state.lock().unwrap();
                    if state.brokers[index(id)].down {
                        return;
                    }
                    respond(id, &mut state, &req)
                };
                write_frame(&mut stream, &resp);
            }
        });
    }
}

fn respond(id: i32, state: &mut State, req: &RawRequest) -> Vec<u8> {
    *state.requests.entry(req.api_key).or_default() += 1;
    if req.api_key == API_VERSIONS {
        return encode_api_versions_v4(req.correlation_id);
    }

    // ~ skip the rest of the request header: client id and tags
    let mut r = Reader::new(&req.body[8..], true);
    let client_id_len = r.i16().unwrap();
    r.read_exact(usize::try_from(client_id_len).unwrap_or(0))
        .unwrap();
    r.skip_tags().unwrap();

    let mut buf = Vec::new();
    let mut w = Writer::new(&mut buf, true);
    w.i32(req.correlation_id);
    w.tags();
    match (req.api_key, req.api_version) {
        (PRODUCE, 13) => produce(id, state, &mut r, &mut w),
        (FETCH, 18) => fetch(id, state, &mut r, &mut w),
        (LIST_OFFSETS, _) => list_offsets(id, state, &mut r, &mut w),
        (OFFSET_COMMIT, 10) => offset_commit(state, &mut r, &mut w),
        (OFFSET_FETCH, 10) => offset_fetch(state, &mut r, &mut w),
        (FIND_COORDINATOR, _) => find_coordinator(id, state, &mut r, &mut w),
        (METADATA, 13) => metadata(id, state, &mut w),
        other => panic!("unexpected request (api_key, version): {other:?}"),
    }
    .unwrap();
    buf
}

fn leader_error(id: i32, state: &State, partition: i32) -> i16 {
    if state.leaders[usize::try_from(partition).unwrap()] == id {
        0
    } else {
        KafkaCode::NotLeaderForPartition.code()
    }
}

fn metadata(id: i32, state: &State, w: &mut Writer<'_>) -> crate::Result<()> {
    let error = state.metadata_errors.get(&id);
    w.i32(0); // throttle_time_ms
    let brokers: Vec<_> = (1..).zip(state.brokers.iter().map(|b| b.port)).collect();
    w.array(&brokers, |w, &(id, port)| {
        w.i32(id);
        w.string("127.0.0.1")?;
        w.i32(port);
        w.nullable_string(None)?; // rack
        w.tags();
        Ok(())
    })?;
    w.nullable_string(Some("cluster"))?;
    w.i32(1); // controller_id
    w.array_len(1)?;
    w.i16(0); // topic error_code
    w.nullable_string(Some(TOPIC))?;
    w.uuid(state.topic_id);
    w.bool(false); // is_internal
    let partitions: Vec<_> = (0..).zip(&state.leaders).collect();
    w.array(&partitions, |w, &(partition, &leader)| {
        w.i16(0); // partition error_code
        w.i32(partition);
        w.i32(leader);
        w.i32(state.leader_epoch);
        w.array_len(0)?; // replicas
        w.array_len(0)?; // isr
        w.array_len(0)?; // offline_replicas
        w.tags();
        Ok(())
    })?;
    w.i32(0); // topic_authorized_operations
    w.tags();
    w.i16(error.map_or(0, |code| code.code()));
    w.tags();
    Ok(())
}

fn produce(
    id: i32,
    state: &mut State,
    r: &mut Reader<'_>,
    w: &mut Writer<'_>,
) -> crate::Result<()> {
    r.nullable_string()?; // transactional_id
    r.i16()?; // acks
    r.i32()?; // timeout_ms
    let topics = r.array(|r| {
        r.uuid()?;
        let partitions = r.array(|r| {
            let partition = r.i32()?;
            r.nullable_bytes()?;
            r.skip_tags()?;
            Ok(partition)
        })?;
        r.skip_tags()?;
        Ok(partitions)
    })?;
    w.array(&topics, |w, partitions| {
        w.uuid(state.topic_id);
        w.array(partitions, |w, &partition| {
            let mut error = leader_error(id, state, partition);
            if error == 0
                && let Some(results) = state.produce_results.get_mut(&partition)
                && let Some(Some(code)) = results.pop_front()
            {
                error = code.code();
            }
            let log = &mut state.logs[usize::try_from(partition).unwrap()];
            let base_offset = if error == 0 {
                log.push(b"produced".to_vec());
                i64::try_from(log.len()).unwrap() - 1
            } else {
                -1
            };
            w.i32(partition);
            w.i16(error);
            w.i64(base_offset);
            w.i64(-1); // log_append_time
            w.i64(0); // log_start_offset
            w.array_len(0)?; // record_errors
            w.nullable_string(None)?; // error_message
            w.tags();
            Ok(())
        })?;
        w.tags();
        Ok(())
    })?;
    w.i32(0); // throttle_time_ms
    w.tags();
    Ok(())
}

fn fetch(id: i32, state: &State, r: &mut Reader<'_>, w: &mut Writer<'_>) -> crate::Result<()> {
    r.i32()?; // max_wait_ms
    r.i32()?; // min_bytes
    r.i32()?; // max_bytes
    r.bool()?; // isolation_level
    r.i32()?; // session_id
    r.i32()?; // session_epoch
    let topics = r.array(|r| {
        let topic_id = r.uuid()?;
        let partitions = r.array(|r| {
            let partition = r.i32()?;
            r.i32()?; // current_leader_epoch
            let offset = r.i64()?;
            r.i32()?; // last_fetched_epoch
            r.i64()?; // log_start_offset
            r.i32()?; // partition_max_bytes
            r.skip_tags()?;
            Ok((partition, offset))
        })?;
        r.skip_tags()?;
        Ok((topic_id, partitions))
    })?;
    w.i32(0); // throttle_time_ms
    w.i16(0); // error_code
    w.i32(0); // session_id
    w.array(&topics, |w, (topic_id, partitions)| {
        w.uuid(*topic_id);
        w.array(partitions, |w, &(partition, offset)| {
            let log = &state.logs[usize::try_from(partition).unwrap()];
            let high_watermark = i64::try_from(log.len()).unwrap();
            let mut error = match state.fetch_error {
                Some(code) => code.code(),
                None if *topic_id != state.topic_id => KafkaCode::UnknownTopicId.code(),
                None => leader_error(id, state, partition),
            };
            if error == 0 && !(0..=high_watermark).contains(&offset) {
                error = KafkaCode::OffsetOutOfRange.code();
            }
            let mut records = Vec::new();
            if error == 0 {
                for (i, value) in (0i64..).zip(log).filter(|&(i, _)| i >= offset) {
                    let mut batch =
                        encode_kv_record_batch(&[(None, Some(value))], Compression::NONE)?;
                    batch[0..8].copy_from_slice(&i.to_be_bytes());
                    records.extend(batch);
                }
            }
            w.i32(partition);
            w.i16(error);
            w.i64(high_watermark);
            w.i64(high_watermark); // last_stable_offset
            w.i64(0); // log_start_offset
            w.array_len(0)?; // aborted_transactions
            w.i32(-1); // preferred_read_replica
            w.nullable_bytes(Some(&records))?;
            w.tags();
            Ok(())
        })?;
        w.tags();
        Ok(())
    })?;
    w.tags();
    Ok(())
}

fn list_offsets(
    id: i32,
    state: &mut State,
    r: &mut Reader<'_>,
    w: &mut Writer<'_>,
) -> crate::Result<()> {
    r.i32()?; // replica_id
    r.bool()?; // isolation_level
    let topics = r.array(|r| {
        let topic = r.string()?.to_owned();
        let partitions = r.array(|r| {
            let partition = r.i32()?;
            r.i32()?; // current_leader_epoch
            let time = r.i64()?;
            r.skip_tags()?;
            Ok((partition, time))
        })?;
        r.skip_tags()?;
        Ok((topic, partitions))
    })?;
    w.i32(0); // throttle_time_ms
    w.array(&topics, |w, (topic, partitions)| {
        w.string(topic)?;
        w.array(partitions, |w, &(partition, time)| {
            let error = match state.list_offsets_errors.pop_front() {
                Some(code) => code.code(),
                None => leader_error(id, state, partition),
            };
            let log = &mut state.logs[usize::try_from(partition).unwrap()];
            w.i32(partition);
            w.i16(error);
            w.i64(-1); // timestamp
            w.i64(match time {
                -2 => 0,
                -1 => i64::try_from(log.len()).unwrap(),
                _ => -1,
            });
            if time >= 0 {
                log.extend(state.append_after_time_lookup.take());
            }
            w.i32(0); // leader_epoch
            w.tags();
            Ok(())
        })?;
        w.tags();
        Ok(())
    })?;
    w.tags();
    Ok(())
}

fn find_coordinator(
    id: i32,
    state: &State,
    r: &mut Reader<'_>,
    w: &mut Writer<'_>,
) -> crate::Result<()> {
    r.read_exact(1)?; // key_type
    let groups = r.array(|r| Ok(r.string()?.to_owned()))?;
    w.i32(0); // throttle_time_ms
    w.array(&groups, |w, group| {
        w.string(group)?;
        w.i32(id);
        w.string("127.0.0.1")?;
        w.i32(state.brokers[index(id)].port);
        w.i16(0); // error_code
        w.nullable_string(None)?; // error_message
        w.tags();
        Ok(())
    })?;
    w.tags();
    Ok(())
}

fn offset_commit(state: &mut State, r: &mut Reader<'_>, w: &mut Writer<'_>) -> crate::Result<()> {
    r.string()?; // group_id
    r.i32()?; // generation_id_or_member_epoch
    r.string()?; // member_id
    r.nullable_string()?; // group_instance_id
    let topics = r.array(|r| {
        let topic_id = r.uuid()?;
        let partitions = r.array(|r| {
            let partition = r.i32()?;
            let offset = r.i64()?;
            r.i32()?; // committed_leader_epoch
            r.nullable_string()?; // metadata
            r.skip_tags()?;
            Ok((partition, offset))
        })?;
        r.skip_tags()?;
        Ok((topic_id, partitions))
    })?;
    w.i32(0); // throttle_time_ms
    w.array(&topics, |w, (topic_id, partitions)| {
        w.uuid(*topic_id);
        w.array(partitions, |w, &(partition, offset)| {
            let error = if *topic_id == state.topic_id {
                state.commit_errors.pop_front()
            } else {
                Some(KafkaCode::UnknownTopicId)
            };
            if error.is_none() {
                state.committed.insert(partition, offset);
            }
            w.i32(partition);
            w.i16(error.map_or(0, KafkaCode::code));
            w.tags();
            Ok(())
        })?;
        w.tags();
        Ok(())
    })?;
    w.tags();
    Ok(())
}

fn offset_fetch(state: &State, r: &mut Reader<'_>, w: &mut Writer<'_>) -> crate::Result<()> {
    let groups = r.array(|r| {
        let group = r.string()?.to_owned();
        r.nullable_string()?; // member_id
        r.i32()?; // member_epoch
        let topics = r.array(|r| {
            let topic_id = r.uuid()?;
            let partitions = r.array(Reader::i32)?;
            r.skip_tags()?;
            Ok((topic_id, partitions))
        })?;
        r.skip_tags()?;
        Ok((group, topics))
    })?;
    w.i32(0); // throttle_time_ms
    w.array(&groups, |w, (group, topics)| {
        w.string(group)?;
        w.array(topics, |w, (topic_id, partitions)| {
            w.uuid(*topic_id);
            w.array(partitions, |w, partition| {
                let (offset, error) = if *topic_id == state.topic_id {
                    (state.committed.get(partition).copied().unwrap_or(-1), 0)
                } else {
                    (-1, KafkaCode::UnknownTopicId.code())
                };
                w.i32(*partition);
                w.i64(offset);
                w.i32(-1); // committed_leader_epoch
                w.nullable_string(None)?; // metadata
                w.i16(error);
                w.tags();
                Ok(())
            })?;
            w.tags();
            Ok(())
        })?;
        w.i16(0); // error_code
        w.tags();
        Ok(())
    })?;
    w.tags();
    Ok(())
}
