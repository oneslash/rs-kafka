use std::io::{Read, Write};
use std::net::TcpStream;

use crate::codecs::{ToByte, Writer};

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

pub(crate) fn encode_single_partition_metadata_v8(
    correlation_id: i32,
    port: i32,
    topic: &str,
    leader_id: i32,
) -> Vec<u8> {
    let mut buf = Vec::new();
    correlation_id.encode(&mut buf).unwrap();
    (0i32).encode(&mut buf).unwrap(); // throttle_time_ms
    (1i32).encode(&mut buf).unwrap(); // brokers len
    (1i32).encode(&mut buf).unwrap(); // node_id
    "127.0.0.1".encode(&mut buf).unwrap();
    port.encode(&mut buf).unwrap();
    "".encode(&mut buf).unwrap(); // rack
    "cluster".encode(&mut buf).unwrap(); // cluster_id
    (1i32).encode(&mut buf).unwrap(); // controller_id
    (1i32).encode(&mut buf).unwrap(); // topics len
    (0i16).encode(&mut buf).unwrap(); // topic error_code
    topic.encode(&mut buf).unwrap();
    (0i8).encode(&mut buf).unwrap(); // is_internal
    (1i32).encode(&mut buf).unwrap(); // partitions len
    (0i16).encode(&mut buf).unwrap(); // partition error_code
    (0i32).encode(&mut buf).unwrap(); // partition_index
    leader_id.encode(&mut buf).unwrap(); // leader_id
    (0i32).encode(&mut buf).unwrap(); // leader_epoch
    (0i32).encode(&mut buf).unwrap(); // replicas len
    (0i32).encode(&mut buf).unwrap(); // isr len
    (0i32).encode(&mut buf).unwrap(); // offline_replicas len
    (0i32).encode(&mut buf).unwrap(); // topic_authorized_operations
    (0i32).encode(&mut buf).unwrap(); // cluster_authorized_operations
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

pub(crate) fn encode_find_coordinator_v2(correlation_id: i32, host: &str, port: i32) -> Vec<u8> {
    let mut buf = Vec::new();
    correlation_id.encode(&mut buf).unwrap();
    (0i32).encode(&mut buf).unwrap(); // throttle_time_ms
    (0i16).encode(&mut buf).unwrap(); // error_code
    "".encode(&mut buf).unwrap(); // error_message
    (1i32).encode(&mut buf).unwrap(); // node_id
    host.encode(&mut buf).unwrap();
    port.encode(&mut buf).unwrap();
    buf
}

pub(crate) fn encode_offset_commit_v7(
    correlation_id: i32,
    topic: &str,
    partition: i32,
    err: i16,
) -> Vec<u8> {
    let mut buf = Vec::new();
    correlation_id.encode(&mut buf).unwrap();
    (0i32).encode(&mut buf).unwrap(); // throttle_time_ms
    (1i32).encode(&mut buf).unwrap(); // topics len
    topic.encode(&mut buf).unwrap();
    (1i32).encode(&mut buf).unwrap(); // partitions len
    partition.encode(&mut buf).unwrap();
    err.encode(&mut buf).unwrap();
    buf
}
