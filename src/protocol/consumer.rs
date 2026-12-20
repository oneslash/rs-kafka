use crate::codecs::Writer;
use crate::error::{self, Error, Result};
use crate::utils::{PartitionOffset, TopicId};

use super::zreader::Reader;
use super::{API_KEY_GROUP_COORDINATOR, API_KEY_OFFSET_COMMIT, API_KEY_OFFSET_FETCH, Request};

// --------------------------------------------------------------------

#[derive(Debug)]
pub struct GroupCoordinatorRequest<'b> {
    pub key: &'b str,
    pub key_type: i8,
}

impl<'b> GroupCoordinatorRequest<'b> {
    pub fn new(group: &'b str) -> GroupCoordinatorRequest<'b> {
        GroupCoordinatorRequest {
            key: group,
            key_type: 0,
        }
    }
}

impl Request for GroupCoordinatorRequest<'_> {
    const API_KEY: i16 = API_KEY_GROUP_COORDINATOR;
    const MIN_VERSION: i16 = 4;
    const MAX_VERSION: i16 = 6;
    const FIRST_FLEXIBLE: i16 = 3;

    type Response = GroupCoordinatorResponse;

    fn encode_body(&self, _version: i16, w: &mut Writer<'_>) -> Result<()> {
        w.i8(self.key_type);
        w.array(&[self.key], |w, &k| w.string(k))?;
        w.tags();
        Ok(())
    }

    fn decode(&self, _version: i16, frame: Vec<u8>) -> Result<Self::Response> {
        let mut r = Reader::new(&frame, true);
        let correlation = r.response_header(true)?;
        let throttle_time_ms = r.i32()?;
        let coordinators = r.array(|r| {
            let key = r.string()?.to_owned();
            let broker_id = r.i32()?;
            let host = r.string()?.to_owned();
            let port = r.i32()?;
            let error = r.i16()?;
            let error_message = r.nullable_string()?.unwrap_or_default().to_owned();
            r.skip_tags()?;
            Ok((key, broker_id, host, port, error, error_message))
        })?;
        r.skip_tags()?;

        let (_, broker_id, host, port, error, error_message) = coordinators
            .into_iter()
            .find(|(key, ..)| key == self.key)
            .ok_or(Error::CodecError)?;

        Ok(GroupCoordinatorResponse {
            correlation,
            throttle_time_ms,
            error,
            error_message,
            broker_id,
            port,
            host,
        })
    }

    fn is_unsupported_version(resp: &Self::Response) -> bool {
        resp.error == error::KafkaCode::UnsupportedVersion.code()
    }
}

#[allow(dead_code)]
#[derive(Debug, Default)]
pub struct GroupCoordinatorResponse {
    pub correlation: i32,
    pub throttle_time_ms: i32,
    pub error: i16,
    pub error_message: String,
    pub broker_id: i32,
    pub port: i32,
    pub host: String,
}

impl GroupCoordinatorResponse {
    pub fn into_result(self) -> Result<Self> {
        match Error::from_protocol(self.error) {
            Some(e) => Err(e),
            None => Ok(self),
        }
    }
}

// --------------------------------------------------------------------

#[derive(Debug)]
pub struct OffsetFetchRequest<'b, 'c> {
    pub group: &'b str,
    pub topic_partitions: Vec<TopicPartitionOffsetFetchRequest<'c>>,
}

#[derive(Debug)]
pub struct TopicPartitionOffsetFetchRequest<'a> {
    pub topic: &'a str,
    pub topic_id: Option<TopicId>,
    pub partitions: Vec<PartitionOffsetFetchRequest>,
}

#[derive(Debug)]
pub struct PartitionOffsetFetchRequest {
    pub partition: i32,
}

impl<'b, 'c> OffsetFetchRequest<'b, 'c> {
    pub fn new(group: &'b str) -> OffsetFetchRequest<'b, 'c> {
        OffsetFetchRequest {
            group,
            topic_partitions: vec![],
        }
    }

    pub fn add(&mut self, topic: &'c str, topic_id: Option<TopicId>, partition: i32) {
        for tp in &mut self.topic_partitions {
            if tp.topic == topic {
                tp.add(partition);
                return;
            }
        }
        let mut tp = TopicPartitionOffsetFetchRequest::new(topic, topic_id);
        tp.add(partition);
        self.topic_partitions.push(tp);
    }

    fn topic_name_for_id(&self, topic_id: TopicId) -> Option<&str> {
        self.topic_partitions
            .iter()
            .find(|tp| tp.topic_id == Some(topic_id))
            .map(|tp| tp.topic)
    }
}

impl<'a> TopicPartitionOffsetFetchRequest<'a> {
    pub fn new(topic: &'a str, topic_id: Option<TopicId>) -> TopicPartitionOffsetFetchRequest<'a> {
        TopicPartitionOffsetFetchRequest {
            topic,
            topic_id,
            partitions: vec![],
        }
    }

    pub fn add(&mut self, partition: i32) {
        self.partitions
            .push(PartitionOffsetFetchRequest::new(partition));
    }
}

impl PartitionOffsetFetchRequest {
    pub fn new(partition: i32) -> PartitionOffsetFetchRequest {
        PartitionOffsetFetchRequest { partition }
    }
}

impl Request for OffsetFetchRequest<'_, '_> {
    const API_KEY: i16 = API_KEY_OFFSET_FETCH;
    const MIN_VERSION: i16 = 8;
    const MAX_VERSION: i16 = 10;
    const FIRST_FLEXIBLE: i16 = 6;

    type Response = OffsetFetchResponse;

    fn max_version(&self) -> i16 {
        if self
            .topic_partitions
            .iter()
            .all(|tp| tp.topic_id.is_some_and(|id| !id.is_zero()))
        {
            Self::MAX_VERSION
        } else {
            9
        }
    }

    fn encode_body(&self, version: i16, w: &mut Writer<'_>) -> Result<()> {
        // Groups array with a single group entry.
        w.array_len(1)?;
        w.string(self.group)?;
        if version >= 9 {
            w.nullable_string(None)?; // MemberId
            w.i32(-1); // MemberEpoch
        }
        w.array(&self.topic_partitions, |w, tp| {
            if version >= 10 {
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
                Ok(())
            })?;
            w.tags();
            Ok(())
        })?;
        w.tags(); // group tags
        w.bool(false); // RequireStable
        w.tags(); // top-level tags
        Ok(())
    }

    fn decode(&self, version: i16, frame: Vec<u8>) -> Result<Self::Response> {
        let mut r = Reader::new(&frame, true);
        let correlation = r.response_header(true)?;
        let throttle_time_ms = r.i32()?;
        let groups = r.array(|r| {
            let group_id = r.string()?.to_owned();
            let topics = r.array(|r| {
                let topic = if version >= 10 {
                    let topic_id = r.uuid()?;
                    if group_id == self.group {
                        self.topic_name_for_id(topic_id)
                            .ok_or(Error::CodecError)?
                            .to_owned()
                    } else {
                        String::new()
                    }
                } else {
                    r.string()?.to_owned()
                };
                let partitions = r.array(|r| {
                    let partition = r.i32()?;
                    let offset = r.i64()?;
                    let committed_leader_epoch = r.i32()?;
                    let metadata = r.nullable_string()?.unwrap_or_default().to_owned();
                    let error = r.i16()?;
                    r.skip_tags()?;
                    Ok(PartitionOffsetFetchResponse {
                        partition,
                        offset,
                        committed_leader_epoch,
                        metadata,
                        error,
                    })
                })?;
                r.skip_tags()?;
                Ok(TopicPartitionOffsetFetchResponse { topic, partitions })
            })?;
            let error_code = r.i16()?;
            r.skip_tags()?;
            Ok((group_id, topics, error_code))
        })?;
        r.skip_tags()?;

        let (_, topic_partitions, error_code) = groups
            .into_iter()
            .find(|(group_id, ..)| group_id == self.group)
            .ok_or(Error::CodecError)?;

        Ok(OffsetFetchResponse {
            correlation,
            throttle_time_ms,
            topic_partitions,
            error_code,
        })
    }

    fn is_unsupported_version(resp: &Self::Response) -> bool {
        let code = error::KafkaCode::UnsupportedVersion.code();
        resp.error_code == code
            || resp
                .topic_partitions
                .iter()
                .any(|tp| tp.partitions.iter().any(|p| p.error == code))
    }
}

// --------------------------------------------------------------------

#[allow(dead_code)]
#[derive(Default, Debug)]
pub struct OffsetFetchResponse {
    pub correlation: i32,
    pub throttle_time_ms: i32,
    pub topic_partitions: Vec<TopicPartitionOffsetFetchResponse>,
    pub error_code: i16,
}

impl OffsetFetchResponse {
    pub fn group_error(&self) -> Option<Error> {
        Error::from_protocol(self.error_code)
    }
}

#[derive(Default, Debug)]
pub struct TopicPartitionOffsetFetchResponse {
    pub topic: String,
    pub partitions: Vec<PartitionOffsetFetchResponse>,
}

#[allow(dead_code)]
#[derive(Default, Debug)]
pub struct PartitionOffsetFetchResponse {
    pub partition: i32,
    pub offset: i64,
    pub committed_leader_epoch: i32,
    pub metadata: String,
    pub error: i16,
}

impl PartitionOffsetFetchResponse {
    pub fn get_offsets(&self) -> Result<PartitionOffset> {
        match Error::from_protocol(self.error) {
            Some(e) => Err(e),
            None => Ok(PartitionOffset {
                partition: self.partition,
                offset: self.offset,
            }),
        }
    }
}

// --------------------------------------------------------------------

#[derive(Debug)]
pub struct OffsetCommitRequest<'a, 'b> {
    pub group: &'b str,
    pub generation_id_or_member_epoch: i32,
    pub member_id: &'a str,
    pub group_instance_id: Option<&'a str>,
    pub topic_partitions: Vec<TopicPartitionOffsetCommitRequest<'b>>,
}

#[derive(Debug)]
pub struct TopicPartitionOffsetCommitRequest<'a> {
    pub topic: &'a str,
    pub topic_id: Option<TopicId>,
    pub partitions: Vec<PartitionOffsetCommitRequest<'a>>,
}

#[derive(Debug)]
pub struct PartitionOffsetCommitRequest<'a> {
    pub partition: i32,
    pub offset: i64,
    pub committed_leader_epoch: i32,
    pub metadata: &'a str,
}

impl<'b> OffsetCommitRequest<'_, 'b> {
    pub fn new(group: &'b str) -> OffsetCommitRequest<'static, 'b> {
        OffsetCommitRequest {
            group,
            generation_id_or_member_epoch: -1,
            member_id: "",
            group_instance_id: None,
            topic_partitions: vec![],
        }
    }

    pub fn add(
        &mut self,
        topic: &'b str,
        topic_id: Option<TopicId>,
        partition: i32,
        offset: i64,
        metadata: &'b str,
    ) {
        for tp in &mut self.topic_partitions {
            if tp.topic == topic {
                tp.add(partition, offset, metadata);
                return;
            }
        }
        let mut tp = TopicPartitionOffsetCommitRequest::new(topic, topic_id);
        tp.add(partition, offset, metadata);
        self.topic_partitions.push(tp);
    }

    fn topic_name_for_id(&self, topic_id: TopicId) -> Option<&str> {
        self.topic_partitions
            .iter()
            .find(|tp| tp.topic_id == Some(topic_id))
            .map(|tp| tp.topic)
    }
}

impl<'a> TopicPartitionOffsetCommitRequest<'a> {
    pub fn new(topic: &'a str, topic_id: Option<TopicId>) -> TopicPartitionOffsetCommitRequest<'a> {
        TopicPartitionOffsetCommitRequest {
            topic,
            topic_id,
            partitions: vec![],
        }
    }

    pub fn add(&mut self, partition: i32, offset: i64, metadata: &'a str) {
        self.partitions.push(PartitionOffsetCommitRequest::new(
            partition, offset, metadata,
        ));
    }
}

impl<'a> PartitionOffsetCommitRequest<'a> {
    pub fn new(partition: i32, offset: i64, metadata: &'a str) -> PartitionOffsetCommitRequest<'a> {
        PartitionOffsetCommitRequest {
            partition,
            offset,
            committed_leader_epoch: -1,
            metadata,
        }
    }
}

impl Request for OffsetCommitRequest<'_, '_> {
    const API_KEY: i16 = API_KEY_OFFSET_COMMIT;
    const MIN_VERSION: i16 = 8;
    const MAX_VERSION: i16 = 10;
    const FIRST_FLEXIBLE: i16 = 8;

    type Response = OffsetCommitResponse;

    fn max_version(&self) -> i16 {
        if self
            .topic_partitions
            .iter()
            .all(|tp| tp.topic_id.is_some_and(|id| !id.is_zero()))
        {
            Self::MAX_VERSION
        } else {
            9
        }
    }

    fn encode_body(&self, version: i16, w: &mut Writer<'_>) -> Result<()> {
        w.string(self.group)?;
        w.i32(self.generation_id_or_member_epoch);
        w.string(self.member_id)?;
        w.nullable_string(self.group_instance_id)?;
        w.array(&self.topic_partitions, |w, tp| {
            if version >= 10 {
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
                w.i64(p.offset);
                w.i32(p.committed_leader_epoch);
                w.nullable_string(Some(p.metadata))?;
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
        let throttle_time_ms = r.i32()?;
        let topic_partitions = r.array(|r| {
            let topic = if version >= 10 {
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
                r.skip_tags()?;
                Ok(PartitionOffsetCommitResponse { partition, error })
            })?;
            r.skip_tags()?;
            Ok(TopicPartitionOffsetCommitResponse { topic, partitions })
        })?;
        r.skip_tags()?;
        Ok(OffsetCommitResponse {
            correlation,
            throttle_time_ms,
            topic_partitions,
        })
    }

    fn is_unsupported_version(resp: &Self::Response) -> bool {
        let code = error::KafkaCode::UnsupportedVersion.code();
        resp.topic_partitions
            .iter()
            .any(|tp| tp.partitions.iter().any(|p| p.error == code))
    }
}

// --------------------------------------------------------------------

#[allow(dead_code)]
#[derive(Default, Debug)]
pub struct OffsetCommitResponse {
    pub correlation: i32,
    pub throttle_time_ms: i32,
    pub topic_partitions: Vec<TopicPartitionOffsetCommitResponse>,
}

#[allow(dead_code)]
#[derive(Default, Debug)]
pub struct TopicPartitionOffsetCommitResponse {
    pub topic: String,
    pub partitions: Vec<PartitionOffsetCommitResponse>,
}

#[allow(dead_code)]
#[derive(Default, Debug)]
pub struct PartitionOffsetCommitResponse {
    pub partition: i32,
    pub error: i16,
}

impl PartitionOffsetCommitResponse {
    pub fn to_error(&self) -> Option<error::KafkaCode> {
        error::KafkaCode::from_code(self.error)
    }
}

#[cfg(test)]
mod tests {
    use crate::codecs::Writer;
    use crate::error::{Error, KafkaCode};
    use crate::protocol::{Request, encode_request};
    use crate::utils::TopicId;

    use super::{GroupCoordinatorRequest, OffsetCommitRequest, OffsetFetchRequest};

    #[test]
    fn test_find_coordinator_request_v4_to_v6_encoding() {
        let req = GroupCoordinatorRequest::new("group-a");
        let frame = encode_request(&req, 6, 42, "client-a").unwrap();

        let mut expected = Vec::new();
        {
            let mut w = Writer::new(&mut expected, true);
            w.request_header(10, 6, 42, "client-a").unwrap();
            w.i8(0); // key_type = GROUP
            w.array_len(1).unwrap();
            w.string("group-a").unwrap();
            w.tags();
        }
        assert_eq!(&frame[4..], expected.as_slice());
    }

    #[test]
    fn test_find_coordinator_response_v6_decoding_and_missing_key() {
        let mut buf = Vec::new();
        {
            let mut w = Writer::new(&mut buf, true);
            w.i32(42);
            w.tags(); // ResponseHeader v1
            w.i32(5); // throttle_time_ms
            w.array_len(2).unwrap();
            // Another key first to verify lookup by key
            w.string("other-group").unwrap();
            w.i32(2);
            w.string("other-host").unwrap();
            w.i32(9093);
            w.i16(0);
            w.nullable_string(None).unwrap();
            w.tags();
            // Target key
            w.string("group-a").unwrap();
            w.i32(1);
            w.string("broker-1").unwrap();
            w.i32(9092);
            w.i16(0);
            w.nullable_string(None).unwrap();
            w.tags();
            w.tags();
        }

        let resp = GroupCoordinatorRequest::new("group-a")
            .decode(6, buf.clone())
            .unwrap()
            .into_result()
            .unwrap();
        assert_eq!(resp.correlation, 42);
        assert_eq!(resp.broker_id, 1);
        assert_eq!(resp.host, "broker-1");
        assert_eq!(resp.port, 9092);

        let err = GroupCoordinatorRequest::new("missing-group")
            .decode(6, buf)
            .unwrap_err();
        assert!(matches!(err, Error::CodecError));
    }

    #[test]
    fn test_offset_commit_request_v8_v9_encoding_and_decoding() {
        let mut req = OffsetCommitRequest::new("group-a");
        req.add("topic-a", None, 1, 100, "m");
        assert_eq!(req.max_version(), 9);

        let frame = encode_request(&req, 9, 42, "client-a").unwrap();
        let mut expected = Vec::new();
        {
            let mut w = Writer::new(&mut expected, true);
            w.request_header(8, 9, 42, "client-a").unwrap();
            w.string("group-a").unwrap();
            w.i32(-1);
            w.string("").unwrap();
            w.nullable_string(None).unwrap();
            w.array_len(1).unwrap();
            w.string("topic-a").unwrap();
            w.array_len(1).unwrap();
            w.i32(1);
            w.i64(100);
            w.i32(-1);
            w.nullable_string(Some("m")).unwrap();
            w.tags();
            w.tags();
            w.tags();
        }
        assert_eq!(&frame[4..], expected.as_slice());

        let mut resp_buf = Vec::new();
        {
            let mut w = Writer::new(&mut resp_buf, true);
            w.i32(77);
            w.tags();
            w.i32(15);
            w.array_len(1).unwrap();
            w.string("topic-a").unwrap();
            w.array_len(1).unwrap();
            w.i32(2);
            w.i16(0);
            w.tags();
            w.tags();
            w.tags();
        }

        let resp = req.decode(9, resp_buf).unwrap();
        assert_eq!(resp.correlation, 77);
        assert_eq!(resp.throttle_time_ms, 15);
        assert_eq!(resp.topic_partitions[0].topic, "topic-a");
        assert_eq!(resp.topic_partitions[0].partitions[0].partition, 2);
    }

    #[test]
    fn test_offset_fetch_request_v8_vs_v9_encoding() {
        let mut req = OffsetFetchRequest::new("group-a");
        req.add("topic-a", None, 1);
        assert_eq!(req.max_version(), 9);

        let frame_v8 = encode_request(&req, 8, 10, "c").unwrap();
        let mut expected_v8 = Vec::new();
        {
            let mut w = Writer::new(&mut expected_v8, true);
            w.request_header(9, 8, 10, "c").unwrap();
            w.array_len(1).unwrap();
            w.string("group-a").unwrap();
            w.array_len(1).unwrap();
            w.string("topic-a").unwrap();
            w.array_len(1).unwrap();
            w.i32(1);
            w.tags();
            w.tags();
            w.bool(false);
            w.tags();
        }
        assert_eq!(&frame_v8[4..], expected_v8.as_slice());

        let frame_v9 = encode_request(&req, 9, 10, "c").unwrap();
        let mut expected_v9 = Vec::new();
        {
            let mut w = Writer::new(&mut expected_v9, true);
            w.request_header(9, 9, 10, "c").unwrap();
            w.array_len(1).unwrap();
            w.string("group-a").unwrap();
            w.nullable_string(None).unwrap(); // MemberId
            w.i32(-1); // MemberEpoch
            w.array_len(1).unwrap();
            w.string("topic-a").unwrap();
            w.array_len(1).unwrap();
            w.i32(1);
            w.tags();
            w.tags();
            w.bool(false);
            w.tags();
        }
        assert_eq!(&frame_v9[4..], expected_v9.as_slice());
    }

    #[test]
    fn test_offset_fetch_response_v8_v9_decoding_and_group_error() {
        let mut buf = Vec::new();
        {
            let mut w = Writer::new(&mut buf, true);
            w.i32(42);
            w.tags(); // ResponseHeader v1
            w.i32(10); // throttle_time_ms
            w.array_len(1).unwrap(); // Groups
            w.string("group-a").unwrap();
            w.array_len(1).unwrap(); // Topics
            w.string("topic-a").unwrap();
            w.array_len(1).unwrap(); // Partitions
            w.i32(1); // partition
            w.i64(100); // committed_offset
            w.i32(3); // committed_leader_epoch
            w.nullable_string(Some("meta")).unwrap();
            w.i16(0); // partition error
            w.tags();
            w.tags();
            w.i16(KafkaCode::GroupLoadInProgress.code()); // group error AFTER Topics
            w.tags();
            w.tags();
        }

        let resp = OffsetFetchRequest::new("group-a")
            .decode(9, buf.clone())
            .unwrap();
        assert_eq!(resp.correlation, 42);
        assert_eq!(resp.throttle_time_ms, 10);
        assert!(matches!(
            resp.group_error(),
            Some(Error::Kafka(KafkaCode::GroupLoadInProgress))
        ));
        let p = &resp.topic_partitions[0].partitions[0];
        assert_eq!(p.partition, 1);
        assert_eq!(p.offset, 100);
        assert_eq!(p.committed_leader_epoch, 3);

        let err = OffsetFetchRequest::new("other-group")
            .decode(9, buf)
            .unwrap_err();
        assert!(matches!(err, Error::CodecError));
    }

    #[test]
    fn test_offset_commit_and_fetch_v10_topic_id_roundtrip() {
        let tid = TopicId::from_bytes([0x5a; 16]);

        // OffsetCommit v10
        let mut commit_req = OffsetCommitRequest::new("group-a");
        commit_req.add("topic-a", Some(tid), 1, 100, "m");
        assert_eq!(commit_req.max_version(), 10);

        let frame = encode_request(&commit_req, 10, 42, "c").unwrap();
        let mut expected = Vec::new();
        {
            let mut w = Writer::new(&mut expected, true);
            w.request_header(8, 10, 42, "c").unwrap();
            w.string("group-a").unwrap();
            w.i32(-1);
            w.string("").unwrap();
            w.nullable_string(None).unwrap();
            w.array_len(1).unwrap();
            w.uuid(tid);
            w.array_len(1).unwrap();
            w.i32(1);
            w.i64(100);
            w.i32(-1);
            w.nullable_string(Some("m")).unwrap();
            w.tags();
            w.tags();
            w.tags();
        }
        assert_eq!(&frame[4..], expected.as_slice());

        let mut commit_resp = Vec::new();
        {
            let mut w = Writer::new(&mut commit_resp, true);
            w.i32(42);
            w.tags();
            w.i32(0);
            w.array_len(1).unwrap();
            w.uuid(tid);
            w.array_len(1).unwrap();
            w.i32(1);
            w.i16(0);
            w.tags();
            w.tags();
            w.tags();
        }
        let decoded_commit = commit_req.decode(10, commit_resp).unwrap();
        assert_eq!(decoded_commit.topic_partitions[0].topic, "topic-a");
        assert_eq!(
            decoded_commit.topic_partitions[0].partitions[0].partition,
            1
        );

        // OffsetFetch v10
        let mut fetch_req = OffsetFetchRequest::new("group-a");
        fetch_req.add("topic-a", Some(tid), 1);
        assert_eq!(fetch_req.max_version(), 10);

        let fetch_frame = encode_request(&fetch_req, 10, 43, "c").unwrap();
        let mut expected_fetch = Vec::new();
        {
            let mut w = Writer::new(&mut expected_fetch, true);
            w.request_header(9, 10, 43, "c").unwrap();
            w.array_len(1).unwrap();
            w.string("group-a").unwrap();
            w.nullable_string(None).unwrap();
            w.i32(-1);
            w.array_len(1).unwrap();
            w.uuid(tid);
            w.array_len(1).unwrap();
            w.i32(1);
            w.tags();
            w.tags();
            w.bool(false);
            w.tags();
        }
        assert_eq!(&fetch_frame[4..], expected_fetch.as_slice());

        let mut fetch_resp = Vec::new();
        {
            let mut w = Writer::new(&mut fetch_resp, true);
            w.i32(43);
            w.tags();
            w.i32(0);
            w.array_len(1).unwrap();
            w.string("group-a").unwrap();
            w.array_len(1).unwrap();
            w.uuid(tid);
            w.array_len(1).unwrap();
            w.i32(1);
            w.i64(250);
            w.i32(2);
            w.nullable_string(None).unwrap();
            w.i16(0);
            w.tags();
            w.tags();
            w.i16(0);
            w.tags();
            w.tags();
        }
        let decoded_fetch = fetch_req.decode(10, fetch_resp).unwrap();
        assert_eq!(decoded_fetch.topic_partitions[0].topic, "topic-a");
        assert_eq!(decoded_fetch.topic_partitions[0].partitions[0].offset, 250);
    }
}
