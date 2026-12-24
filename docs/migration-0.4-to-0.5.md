# Migrating from kafkang 0.4.x to 0.5.0

`kafkang` 0.5.0 upgrades the wire protocol layer to KIP-482 flexible encoding, dynamic per-broker API version negotiation (`ApiVersions` v3–v4), KIP-516 Topic IDs (`Metadata` v12–13, `Fetch` v13–18, `OffsetCommit` / `OffsetFetch` v10, `Produce` v13), and the full Apache Kafka 4.4 error code table.

## Summary of breaking changes

1. **Minimum broker wire floor is Kafka 3.1+** (CI tested on Kafka 4.1.2, 4.2.2, 4.3.2, and 4.4.0).
2. **`GroupOffsetStorage::Zookeeper` has been removed** (KIP-896 removed ZooKeeper offset storage in Kafka 4.0).
3. **`KafkaCode` and `Error` are now `#[non_exhaustive]`**, and `KafkaCode` gained `Other(i16)` (so `code as i16` casts are replaced by `code.code()`).
4. **`fetch::Topic::topic(&self) -> &str`** now ties its returned `&str` lifetime to `&self`.

## Broker compatibility

All RPCs now negotiate the highest common version supported by each broker within `kafkang`'s flexible version ranges:

| API | Key | Versions | Notes |
| --- | --- | --- | --- |
| `ApiVersions` | 18 | 3–4 | KIP-511 v0 error fallback + same-socket retry to v3 |
| `SaslHandshake` | 17 | 1 | Classic wire format (never flexible) |
| `SaslAuthenticate` | 36 | 2 | Flexible |
| `Metadata` | 3 | 12–13 | Tracks `TopicId`, `leader_epoch`, nullable `rack`, `cluster_id`, v13 top-level error |
| `FindCoordinator` | 10 | 4–6 | Batched `CoordinatorKeys` / `Coordinators` layout |
| `OffsetCommit` | 8 | 8–10 | Uses `TopicId` on v10; caps at v9 when topic ID is absent or broker max is 9 (Kafka 4.1.x) |
| `OffsetFetch` | 9 | 8–10 | `Groups` layout; uses `TopicId` on v10; caps at v9 when topic ID is absent or broker max is 9 |
| `ListOffsets` | 2 | 6–11 | Sends `TimeoutMs` on v10+ |
| `Produce` | 0 | 9–13 | Uses `TopicId` on v13; caps at v12 when topic ID is absent or broker max < 13 |
| `Fetch` | 1 | 12–18 | Uses `TopicId` on v13+; omits `ReplicaId` on v15+; caps at v12 when topic ID is absent |

If a broker does not support the minimum version for an RPC, `kafkang` returns `Error::UnsupportedApiVersion { api_key, broker_min, broker_max }` without evicting the pooled TCP connection.

## Code migration

### 1) Remove `GroupOffsetStorage::Zookeeper`

Before (0.4.x):

```rust
client.set_group_offset_storage(Some(GroupOffsetStorage::Zookeeper));
```

After (0.5.0):

```rust
client.set_group_offset_storage(Some(GroupOffsetStorage::Kafka));
```

### 2) Update matches and numeric conversions on `KafkaCode` and `Error`

Both `KafkaCode` and `Error` are now `#[non_exhaustive]`, and `KafkaCode` includes all Apache Kafka 4.4 error codes (`-1..=136`) plus `KafkaCode::Other(i16)` for unrecognized/future codes.

- Add a wildcard arm (`_ => ...`) to any `match` over `KafkaCode` or `Error`.
- Replace `kafka_code as i16` with `kafka_code.code()`.
- Compare numeric/future error codes via `.code()` rather than matching `KafkaCode::Other(n)`: a future minor release that names code `n` will decode it into the new named variant instead of `Other(n)`, and `KafkaCode::Other(3) != KafkaCode::UnknownTopicOrPartition`.
- Use `KafkaCode::from_code(i16)`, `KafkaCode::is_retriable()`, and `KafkaCode::invalidates_metadata()` instead of custom match tables.

```rust
match err {
    kafkang::Error::Kafka(code) if code.is_retriable() => { /* retry */ }
    kafkang::Error::UnsupportedApiVersion { api_key, broker_min, broker_max } => {
        eprintln!("broker lacks support for api_key={api_key} ({broker_min}..={broker_max})");
    }
    _ => return Err(err),
}
```

### 3) `fetch::Topic::topic(&self) -> &str`

On `Fetch` v13+, Kafka brokers return a 16-byte `TopicId` instead of a topic name, so `fetch::Topic` now stores an owned `String` resolved from the request's `TopicId` mapping. `Topic::topic(&self)` returns `&str` borrowed from `&self` rather than `&'a str`. Most call sites (including iterating over `Response::topics()` and `Consumer::poll()`) continue compiling unchanged.

### 4) Consumer topic delete-and-recreate (`UNKNOWN_TOPIC_ID`)

When a subscribed topic is deleted and recreated while a `Consumer` is running, the broker returns `KafkaCode::UnknownTopicId` on `Fetch` v13+. `Consumer::poll()` refreshes metadata and compares each assigned topic's new `TopicId` against its consumer-tracked last known `TopicId` (including across an intermediate deletion or a transient `ListOffsets` failure):

- If `auto_offset_reset` is enabled (by default `auto_offset_reset` is `Some(fallback_offset)`, i.e. `Some(FetchOffset::Latest)`; `FetchOffset::ByTime(_)` defaults `auto_offset_reset` to `None`), `Consumer` atomically resets the recreated topic's partitions via `ListOffsets`, clears stale `consumed_offsets`, and resumes polling from the recreated topic.
- If `auto_offset_reset` is `None` (e.g. via `with_auto_offset_reset(None)` or `FetchOffset::ByTime(_)` without an explicit reset policy), `Consumer::poll()` returns `Err(Error::Kafka(KafkaCode::UnknownTopicId))` on every poll until the application calls `Consumer::seek(..)` for the affected partitions (which clears both the pending reset state and stale `consumed_offsets`) or recreates the `Consumer`.
- If a topic is recreated with fewer partitions than the `Consumer` was originally assigned, recreate the `Consumer` so it picks up the new partition set cleanly.

For lower-level `KafkaClient` usage:

- `KafkaClient::commit_offsets`, `fetch_group_offsets`, and `fetch_group_topic_offset` automatically refresh metadata and retry once on `UnknownTopicId` / `InconsistentTopicId`. Note: if offsets accumulated from a deleted topic are committed before `Consumer::poll()` observes the recreation, the retry can commit those old offsets against the recreated topic's new `TopicId`. Since 0.6.2 this applies only to direct `KafkaClient` calls: `Consumer::commit_consumed` returns `UnknownTopicId` instead (with brokers before Kafka 4.2 only after `Consumer::poll()` observed the recreation).
- `KafkaClient::fetch_messages` is a low-level single-shot RPC and surfaces per-partition `UnknownTopicId` directly; callers should refresh metadata with `load_metadata` before retrying.

## New metadata APIs

- `KafkaClient::cluster_id(&self) -> Option<&str>`
- `Topics::id(&self, topic: &str) -> Option<TopicId>` and `Topic::id(&self) -> Option<TopicId>`
- `Partition::leader_epoch(&self) -> i32`
- `Broker::rack(&self) -> Option<&str>`
