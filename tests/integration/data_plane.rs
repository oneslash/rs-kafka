use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kafkang::client::{
    FetchOffset, FetchPartition, Header, ProduceMessage, RequiredAcks, TimestampType,
};
use kafkang::consumer::Consumer;
use kafkang::error::KafkaCode;
use kafkang::producer::{Producer, Record};

use super::*;

fn now_millis() -> i64 {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is after UNIX_EPOCH");
    i64::try_from(dur.as_millis()).expect("unix millis fit in i64")
}

#[test]
fn test_data_plane_roundtrip_headers_tombstones_and_timestamps_via_client() {
    let mut client = new_ready_kafka_client();
    let base_ts = now_millis() - 5_000;

    let h_dup_and_null = [
        Header::new("dup", b"first".as_slice()),
        Header::null("nullable"),
        Header::new("empty", &[][..]),
        Header::new("dup", b"second".as_slice()),
        Header::new("utf8-\u{2713}", "val-\u{2603}".as_bytes()),
    ];
    let h_tombstone = [Header::new("event-type", b"delete".as_slice())];

    let msgs = [
        // 0: keyless tombstone + rich headers
        ProduceMessage::new(TEST_TOPIC_NAME, 0, None, None)
            .with_timestamp(base_ts)
            .with_headers(&h_dup_and_null),
        // 1: keyed compaction tombstone with earlier timestamp (negative delta)
        ProduceMessage::new(TEST_TOPIC_NAME, 0, Some(b"tombstone-key"), None)
            .with_timestamp(base_ts - 250)
            .with_headers(&h_tombstone),
        // 2: empty key + empty value (distinct from None!)
        ProduceMessage::new(TEST_TOPIC_NAME, 0, Some(&[][..]), Some(&[][..]))
            .with_timestamp(base_ts + 500),
        // 3: null key + empty value
        ProduceMessage::new(TEST_TOPIC_NAME, 0, None, Some(&[][..])).with_timestamp(base_ts + 750),
        // 4: normal key + value + headers
        ProduceMessage::new(TEST_TOPIC_NAME, 0, Some(b"k4"), Some(b"v4"))
            .with_timestamp(base_ts + 1_000)
            .with_headers(&h_tombstone),
    ];

    let confirms = client
        .produce_messages(RequiredAcks::One, Duration::from_secs(5), msgs)
        .unwrap();
    let base_offset = confirms[0].partition_confirms[0].offset.unwrap();

    let resps = client
        .fetch_messages(&[
            FetchPartition::new(TEST_TOPIC_NAME, 0, base_offset).with_max_bytes(1024 * 1024)
        ])
        .unwrap();
    let fetched: Vec<_> = resps
        .iter()
        .flat_map(|r| r.topics())
        .flat_map(|t| t.partitions())
        .flat_map(|p| p.data().as_ref().unwrap().messages())
        .filter(|m| m.offset >= base_offset && m.offset < base_offset + 5)
        .collect();
    assert_eq!(fetched.len(), 5);

    assert_eq!(fetched[0].key, None);
    assert_eq!(fetched[0].value, None);
    assert_eq!(fetched[0].timestamp, base_ts);
    assert_eq!(fetched[0].timestamp_type, TimestampType::CreateTime);
    assert_eq!(fetched[0].headers, h_dup_and_null);

    assert_eq!(fetched[1].key, Some(b"tombstone-key".as_slice()));
    assert_eq!(fetched[1].value, None);
    assert_eq!(fetched[1].timestamp, base_ts - 250);
    assert_eq!(fetched[1].timestamp_type, TimestampType::CreateTime);
    assert_eq!(fetched[1].headers, h_tombstone);

    assert_eq!(fetched[2].key, Some(&[][..]));
    assert_eq!(fetched[2].value, Some(&[][..]));
    assert_eq!(fetched[2].timestamp, base_ts + 500);
    assert_eq!(fetched[2].timestamp_type, TimestampType::CreateTime);
    assert!(fetched[2].headers.is_empty());

    assert_eq!(fetched[3].key, None);
    assert_eq!(fetched[3].value, Some(&[][..]));
    assert_eq!(fetched[3].timestamp, base_ts + 750);
    assert!(fetched[3].headers.is_empty());

    assert_eq!(fetched[4].key, Some(b"k4".as_slice()));
    assert_eq!(fetched[4].value, Some(b"v4".as_slice()));
    assert_eq!(fetched[4].timestamp, base_ts + 1_000);
    assert_eq!(fetched[4].headers, h_tombstone);
}

#[test]
fn test_data_plane_roundtrip_via_producer_and_consumer() {
    let mut producer = Producer::from_client(new_ready_kafka_client())
        .with_ack_timeout(Duration::from_secs(5))
        .with_required_acks(RequiredAcks::One)
        .create()
        .unwrap();

    let custom_ts = now_millis() - 2_000;
    let recs = [
        Record::from_key_value(TEST_TOPIC_NAME, Some("k-tomb"), None::<&[u8]>)
            .with_partition(1)
            .with_timestamp(custom_ts)
            .with_header(Header::new("source", b"producer-test".as_slice()))
            .with_header(Header::null("nullable")),
        Record::from_key_value(TEST_TOPIC_NAME, Some("k-empty"), Some(&[][..]))
            .with_partition(1)
            .with_timestamp(custom_ts + 100)
            .with_headers([
                Header::new("dup", b"a".as_slice()),
                Header::new("dup", b"b".as_slice()),
            ]),
    ];

    let confirms = producer.send_all(&recs).unwrap();
    let base_offset = confirms[0].partition_confirms[0].offset.unwrap();

    let mut consumer = Consumer::from_client(new_ready_kafka_client())
        .with_topic_partitions(TEST_TOPIC_NAME.to_owned(), &[1])
        .with_fallback_offset(FetchOffset::Earliest)
        .create()
        .unwrap();
    consumer.seek(TEST_TOPIC_NAME, 1, base_offset).unwrap();

    let mut got = Vec::new();
    for _ in 0..50 {
        let mss = consumer.poll().unwrap();
        for ms in mss.iter() {
            for m in ms.messages() {
                if m.offset >= base_offset && m.offset < base_offset + 2 {
                    got.push((
                        m.offset,
                        m.key.map(|b| b.to_vec()),
                        m.value.map(|b| b.to_vec()),
                        m.timestamp,
                        m.timestamp_type,
                        m.headers
                            .iter()
                            .cloned()
                            .map(Header::into_owned)
                            .collect::<Vec<_>>(),
                    ));
                }
            }
        }
        if got.len() >= 2 {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    assert_eq!(got.len(), 2);
    assert_eq!(got[0].0, base_offset);
    assert_eq!(got[0].1.as_deref(), Some(b"k-tomb".as_slice()));
    assert_eq!(got[0].2, None);
    assert_eq!(got[0].3, custom_ts);
    assert_eq!(got[0].4, TimestampType::CreateTime);
    assert_eq!(
        got[0].5,
        vec![
            Header::new("source", b"producer-test".as_slice()),
            Header::null("nullable"),
        ]
    );

    assert_eq!(got[1].0, base_offset + 1);
    assert_eq!(got[1].1.as_deref(), Some(b"k-empty".as_slice()));
    assert_eq!(got[1].2.as_deref(), Some(&[][..]));
    assert_eq!(got[1].3, custom_ts + 100);
    assert_eq!(got[1].4, TimestampType::CreateTime);
    assert_eq!(
        got[1].5,
        vec![
            Header::new("dup", b"a".as_slice()),
            Header::new("dup", b"b".as_slice()),
        ]
    );
}

#[test]
fn test_list_offsets_by_time_on_dedicated_topic() {
    let mut client = new_ready_kafka_client();

    // Ensure timestamps are strictly monotonic across repeated suite runs on
    // the same broker while staying safely inside the last minute.
    let latest = client
        .fetch_topic_offsets(TEST_TOPIC_NAME_BYTIME, FetchOffset::Latest)
        .unwrap()
        .into_iter()
        .find(|po| po.partition == 0)
        .unwrap()
        .offset;
    let prev_max_ts = if latest > 0 {
        client
            .fetch_messages(&[FetchPartition::new(TEST_TOPIC_NAME_BYTIME, 0, latest - 1)])
            .ok()
            .into_iter()
            .flatten()
            .flat_map(|r| {
                r.topics()
                    .iter()
                    .flat_map(|t| {
                        t.partitions()
                            .iter()
                            .filter_map(|p| p.data().ok())
                            .flat_map(|d| d.messages().iter().map(|m| m.timestamp))
                            .collect::<Vec<_>>()
                    })
                    .collect::<Vec<_>>()
            })
            .max()
    } else {
        None
    };

    let floor = now_millis() - 60_000;
    let t1 = prev_max_ts.map_or(floor, |prev| (prev + 2_000).max(floor));
    let t2 = t1 + 2_000;

    let c1 = client
        .produce_messages(
            RequiredAcks::One,
            Duration::from_secs(5),
            [
                ProduceMessage::new(TEST_TOPIC_NAME_BYTIME, 0, None, Some(b"m1"))
                    .with_timestamp(t1),
            ],
        )
        .unwrap();
    let off1 = c1[0].partition_confirms[0].offset.unwrap();

    let c2 = client
        .produce_messages(
            RequiredAcks::One,
            Duration::from_secs(5),
            [
                ProduceMessage::new(TEST_TOPIC_NAME_BYTIME, 0, None, Some(b"m2"))
                    .with_timestamp(t2),
            ],
        )
        .unwrap();
    let off2 = c2[0].partition_confirms[0].offset.unwrap();
    assert_eq!(off2, off1 + 1);

    let lookup = |client: &mut kafkang::client::KafkaClient, ts: i64| {
        let res = client
            .list_offsets(&[TEST_TOPIC_NAME_BYTIME], FetchOffset::ByTime(ts))
            .unwrap();
        res[TEST_TOPIC_NAME_BYTIME]
            .iter()
            .find(|po| po.partition == 0)
            .map(|po| po.offset)
            .unwrap()
    };

    assert_eq!(lookup(&mut client, t1), off1);
    assert_eq!(lookup(&mut client, t1 + 1), off2);
    assert_eq!(lookup(&mut client, t2), off2);
    assert_eq!(lookup(&mut client, t2 + 1), -1);
}

#[test]
fn test_future_timestamp_rejected_by_broker_with_invalid_timestamp() {
    let mut client = new_ready_kafka_client();
    // Kafka 4.x defaults `log.message.timestamp.after.max.ms` to 1 hour.
    let far_future = now_millis() + 2 * 3_600_000;

    let confirms = client
        .produce_messages(
            RequiredAcks::One,
            Duration::from_secs(5),
            [
                ProduceMessage::new(TEST_TOPIC_NAME, 0, None, Some(b"too-future"))
                    .with_timestamp(far_future),
            ],
        )
        .unwrap();
    assert_eq!(
        confirms[0].partition_confirms[0].offset,
        Err(KafkaCode::InvalidTimestamp)
    );
}

#[test]
fn test_log_append_time_topic_assigns_broker_timestamp() {
    let mut client = new_ready_kafka_client();
    let before = now_millis();
    let stale_client_ts = before - 120_000;
    let hdrs = [Header::new("mode", b"log-append".as_slice())];

    let confirms = client
        .produce_messages(
            RequiredAcks::One,
            Duration::from_secs(5),
            [
                ProduceMessage::new(TEST_TOPIC_NAME_LOGAPPEND, 0, Some(b"k"), Some(b"v"))
                    .with_timestamp(stale_client_ts)
                    .with_headers(&hdrs),
            ],
        )
        .unwrap();
    let offset = confirms[0].partition_confirms[0].offset.unwrap();

    let resps = client
        .fetch_messages(&[FetchPartition::new(TEST_TOPIC_NAME_LOGAPPEND, 0, offset)])
        .unwrap();
    let msg = resps
        .iter()
        .flat_map(|r| r.topics())
        .flat_map(|t| t.partitions())
        .flat_map(|p| p.data().as_ref().unwrap().messages())
        .find(|m| m.offset == offset)
        .expect("produced message not found on LogAppendTime topic");

    assert_eq!(msg.timestamp_type, TimestampType::LogAppendTime);
    assert!(
        msg.timestamp >= before - 5_000,
        "expected broker-assigned LogAppendTime >= {}, got {} (client sent {})",
        before - 5_000,
        msg.timestamp,
        stale_client_ts
    );
    assert_eq!(msg.key, Some(b"k".as_slice()));
    assert_eq!(msg.value, Some(b"v".as_slice()));
    assert_eq!(msg.headers, hdrs);
}
