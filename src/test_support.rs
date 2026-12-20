use std::io::{Read, Write};
use std::net::TcpStream;

use crate::codecs::{ToByte, Writer};
use crate::utils::TopicId;

pub(crate) struct RawRequest {
    pub api_key: i16,
    #[allow(dead_code)]
    pub api_version: i16,
    pub correlation_id: i32,
    pub body: Vec<u8>,
}

pub(crate) fn read_frame(stream: &mut TcpStream) -> Option<RawRequest> {
    let mut len_buf = [0u8; 4];
    if stream.read_exact(&mut len_buf).is_err() {
        return None;
    }
    let len = usize::try_from(i32::from_be_bytes(len_buf)).ok()?;
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body).ok()?;
    if body.len() < 8 {
        return None;
    }
    let api_key = i16::from_be_bytes([body[0], body[1]]);
    let api_version = i16::from_be_bytes([body[2], body[3]]);
    let correlation_id = i32::from_be_bytes([body[4], body[5], body[6], body[7]]);
    Some(RawRequest {
        api_key,
        api_version,
        correlation_id,
        body,
    })
}

pub(crate) fn write_frame(stream: &mut TcpStream, payload: &[u8]) {
    let len = i32::try_from(payload.len()).expect("test payload fits in i32");
    stream.write_all(&len.to_be_bytes()).unwrap();
    stream.write_all(payload).unwrap();
}

pub(crate) fn encode_api_versions_v4(correlation_id: i32) -> Vec<u8> {
    encode_api_versions_v4_ranges(
        correlation_id,
        &[
            (0, 0, 13),
            (1, 4, 18),
            (2, 1, 11),
            (3, 0, 13),
            (8, 2, 10),
            (9, 1, 10),
            (10, 0, 6),
            (17, 0, 1),
            (18, 0, 4),
            (36, 0, 2),
        ],
    )
}

pub(crate) fn encode_api_versions_v4_ranges(
    correlation_id: i32,
    keys: &[(i16, i16, i16)],
) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut w = Writer::new(&mut buf, true);
    w.i32(correlation_id); // ResponseHeader v0 (always non-flexible for ApiVersions)
    w.i16(0); // error_code
    w.array(keys, |w, &(key, min, max)| {
        w.i16(key);
        w.i16(min);
        w.i16(max);
        w.tags();
        Ok(())
    })
    .unwrap();
    w.i32(0); // throttle_time_ms
    w.tags();
    buf
}

pub(crate) fn encode_single_partition_metadata_v13(
    correlation_id: i32,
    port: i32,
    topic: &str,
    leader_id: i32,
) -> Vec<u8> {
    encode_single_partition_metadata_v13_with_id(
        correlation_id,
        port,
        topic,
        TopicId::from_bytes([1; 16]),
        leader_id,
    )
}

pub(crate) fn encode_single_partition_metadata_v13_with_id(
    correlation_id: i32,
    port: i32,
    topic: &str,
    topic_id: TopicId,
    leader_id: i32,
) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut w = Writer::new(&mut buf, true);
    w.i32(correlation_id);
    w.tags(); // ResponseHeader v1
    w.i32(0); // throttle_time_ms
    w.array_len(1).unwrap(); // brokers len
    w.i32(1); // node_id
    w.string("127.0.0.1").unwrap();
    w.i32(port);
    w.nullable_string(None).unwrap(); // rack
    w.tags();
    w.nullable_string(Some("cluster")).unwrap(); // cluster_id
    w.i32(1); // controller_id
    w.array_len(1).unwrap(); // topics len
    w.i16(0); // topic error_code
    w.nullable_string(Some(topic)).unwrap();
    w.uuid(topic_id);
    w.bool(false); // is_internal
    w.array_len(1).unwrap(); // partitions len
    w.i16(0); // partition error_code
    w.i32(0); // partition_index
    w.i32(leader_id); // leader_id
    w.i32(0); // leader_epoch
    w.array_len(0).unwrap(); // replicas len
    w.array_len(0).unwrap(); // isr len
    w.array_len(0).unwrap(); // offline_replicas len
    w.tags();
    w.i32(0); // topic_authorized_operations
    w.tags();
    w.i16(0); // v13 top-level error_code
    w.tags();
    buf
}

pub(crate) fn encode_list_offsets_v5(
    correlation_id: i32,
    topic: &str,
    partition: i32,
    offset: i64,
) -> Vec<u8> {
    let mut buf = Vec::new();
    correlation_id.encode(&mut buf).unwrap();
    (0i32).encode(&mut buf).unwrap(); // throttle_time_ms
    (1i32).encode(&mut buf).unwrap(); // topics len
    topic.encode(&mut buf).unwrap();
    (1i32).encode(&mut buf).unwrap(); // partitions len
    partition.encode(&mut buf).unwrap();
    (0i16).encode(&mut buf).unwrap(); // error_code
    (0i64).encode(&mut buf).unwrap(); // timestamp
    offset.encode(&mut buf).unwrap();
    (0i32).encode(&mut buf).unwrap(); // leader_epoch
    buf
}

pub(crate) fn encode_find_coordinator_v6(
    correlation_id: i32,
    key: &str,
    host: &str,
    port: i32,
) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut w = Writer::new(&mut buf, true);
    w.i32(correlation_id);
    w.tags(); // ResponseHeader v1
    w.i32(0); // throttle_time_ms
    w.array_len(1).unwrap(); // coordinators
    w.string(key).unwrap();
    w.i32(1); // node_id
    w.string(host).unwrap();
    w.i32(port);
    w.i16(0); // error_code
    w.nullable_string(None).unwrap(); // error_message
    w.tags();
    w.tags();
    buf
}

pub(crate) fn encode_offset_commit_v9(
    correlation_id: i32,
    topic: &str,
    partition: i32,
    err: i16,
) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut w = Writer::new(&mut buf, true);
    w.i32(correlation_id);
    w.tags(); // ResponseHeader v1
    w.i32(0); // throttle_time_ms
    w.array_len(1).unwrap(); // topics
    w.string(topic).unwrap();
    w.array_len(1).unwrap(); // partitions
    w.i32(partition);
    w.i16(err);
    w.tags();
    w.tags();
    w.tags();
    buf
}
