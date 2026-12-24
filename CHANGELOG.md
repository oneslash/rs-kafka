# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](http://keepachangelog.com/en/1.0.0/)
and this project adheres to [Semantic Versioning](http://semver.org/spec/v2.0.0.html).


## [0.6.2] 2026-12-24

### Changed

- Raised the minimum version of all dependencies to the latest stable release, and moved the `rand` dev-dependency from 0.8 to 0.10.

### Fixed

- **RecordBatch v2 decoding**: Rejected records whose `offset_delta` is greater than the batch's `last_offset_delta` with `Error::CodecError`, so a malformed batch can no longer move the consumer's fetch offset past the end of the batch and skip messages.
- **Snappy decompression**: Accepted batches whose records are one raw snappy block without the Xerial framing, as librdkafka-based producers write them. The producer still writes the Xerial framing.
- **Dead partition leader**: The client no longer stays on a dead broker after the partition gets a new leader.
  - `Consumer::poll` refreshes metadata and fetches again after an I/O error.
  - `Producer::send` / `send_all` still return the I/O error without sending the records again, because the broker may have stored them. The next send refreshes metadata first.
- **Consumer offset lookup**:
  - The consumer asks only for the offsets of its own partitions, so a problem with another partition of the topic no longer blocks `create()` and offset resets.
  - `create()` and offset resets in `poll()` refresh metadata once and try again when a partition leader moved or its broker is not reachable.
  - `FetchOffset::ByTime` no longer skips records which arrive during the lookup when no record matches the time.
- **Recreated topics**: The consumer no longer commits the offsets of a deleted topic to a new topic with the same name, which made it skip messages.
  - `Consumer::commit_consumed` returns `KafkaCode::UnknownTopicId` for them. The next `poll` continues with the new topic as before. With brokers before Kafka 4.2 this works only after `poll` noticed the new topic, because they identify the topic of a commit by its name.
  - `Consumer::consume_messageset` returns `KafkaCode::UnknownTopicId` for a message set of the old topic once the consumer noticed the new one.
- **Negative offsets**: `Consumer::seek` and `Consumer::consume_message` return `KafkaCode::OffsetOutOfRange` for a negative offset. Before, `seek` with the -1 which `list_offsets` returns for no match made the next `poll` reset the position (see `with_auto_offset_reset`).
- **`Consumer::last_consumed_message`**: Returns `None`, not `Some(-1)`, when the committed offset is 0.
- **`Producer::send_all` results**: A retry after a partition leader moved no longer hides results.
  - When the metadata refresh or the retry fails, the results of the other partitions are returned, and the failed partitions report an error. `KafkaCode::NetworkException` means that it is unknown whether the records are stored.
  - When a keyless record moves to another partition, its result no longer overwrites an error of that partition.
- **Partitions without a leader**: `KafkaClient::produce_messages` and `Producer` return `LeaderNotAvailable`, not `UnknownTopicOrPartition`, when the partition exists.
- **Broker connections**: Limited each TCP connection attempt to 10 seconds instead of the timeout of the operating system.
- **Metadata requests**: Asked already connected brokers before the bootstrap hosts, and continued with the next broker when one returns a top-level `Metadata` error.


## [0.6.1] 2026-12-20

### Added

- Re-exported `TimestampedPartitionOffset` from `kafkang::client` so callers of `KafkaClient::list_offsets` can name its return type directly.

### Fixed

- **Fetch buffer soundness**: Replaced `mem::transmute(&vec[..])` + `Vec<u8>` moves in `fetch::Response` and `MessageSet` with a raw-pointer-backed owned byte buffer (`RawOwnedBytes`) so moving decoded fetch responses never invalidates borrowed message/header slices under Rust's aliasing rules.
- **RecordBatch v2 decoding**: Rejected overflowing 10th-byte `u64` varlongs, overlong (> 5-byte) or overflowing 32-bit varints, and negative `base_offset` / `offset_delta` values with `Error::CodecError`.
- **Multi-broker `Producer::send_all` retries**: Coalesced split per-broker `ProduceConfirm` entries for the same topic during retry merges so retried partitions replace stale errors without duplicating partitions, pruned emptied confirms after repartitioning, and repartitioned unpinned keyless records whose assigned partition became leaderless.
- **Consumer startup, `poll`, and `seek`**:
  - Cleared out-of-range startup committed offsets from `consumed_offsets` on fallback in `State::new` / `load_fetch_states` so `consume_message` and `commit_consumed` are not permanently blocked after topic recreation or truncation.
  - Distinguished missing topics/partitions (`KafkaCode::UnknownTopicOrPartition`) from existing leaderless partitions (`KafkaCode::LeaderNotAvailable`) in `Consumer::poll`.
  - Separated auto-reset tracking for recreated topics (`UnknownTopicId`) and out-of-range partitions (`OffsetOutOfRange`) so both can auto-reset within a single `Consumer::poll` call.
  - Updated `Consumer::seek` to reconcile topic IDs before seeking and cleared `retry_partitions` on both `seek` and partition offset resets.
- **Client, network, TLS & compression**:
  - Preserved existing cached metadata when `KafkaClient::load_metadata_all` receives an invalid or errored `Metadata` response instead of wiping state before validation.
  - Evicted pooled broker connections in `Connections::send_receive` on `UNSUPPORTED_VERSION` responses across all RPC types (not only `Fetch`), and retried `ErrorKind::Interrupted` (`EINTR`) during socket `flush()` and `rustls` handshakes.
  - Fixed `rustls` `webpki-roots` fallback logic so disabling native roots (`with_native_roots(false)`) without custom CAs returns `TlsError::NoRootCertificates` and adding custom CAs does not suppress fallback when native roots are unavailable.
  - Validated ALPN protocol lengths (`1..=255` bytes) consistently across both `rustls` and `openssl` backends.
  - Rejected trailing garbage in zero-length Snappy chunks (`min_len == 0`), and switched GZIP decompression to `MultiGzDecoder` (with an explicit empty-stream check) so concatenated gzip members decode cleanly and trailing garbage is rejected.
- **Examples & tooling**: Fixed off-by-one default lag and `-1` uncommitted offset handling in `examples/offset-monitor.rs`, defaulted `GroupOffsetStorage::Kafka` and propagated errors in `examples/console-consumer.rs`, fixed the default TLS port (`localhost:9094`) and mismatched mTLS flags in `examples/example-ssl.rs`, and updated `.vscode/launch.json` to target package `kafkang`.

### Changed

- Relaxed `Topics::iter`, `Topics::names`, `Topics::contains`, and `Topics::partitions` receivers from `&'a self` to `&self` so returned views borrow from the underlying `ClientState` lifetime rather than the temporary `Topics` handle.
- Hardened CI and local integration tests: added a dedicated `MTLS` listener (`localhost:9095`, `ssl.client.auth=required`) to run mTLS tests in GitHub Actions and Docker, enforced `-- -D warnings` on all CI `cargo clippy` checks, fixed `set -e` suppression and PKCS12 permissions in `tests/run-all-tests`, and tightened assertions/timeouts across integration tests.
- Removed proven dead legacy files and internal-only code (`tests/kafka-rust-image/`, `test-data/fetch2.mytopic.nocompression.kafka.0900`, `src/client_internals.rs`, dead `SnappyReader` and test-only unbounded codec `uncompress()` wrappers, unused `ApiVersionRange::contains`, redundant `KafkaCode::from_protocol`, test-only `MetadataRequest::new`, and dead internal `ProduceRequest` timestamp fields) while preserving and expanding unit test coverage.


## [0.6.0] 2026-12-20

### Added

- **LZ4 & ZSTD compression codecs** (both enabled by default via Cargo features `lz4` and `zstd`):
  - Added `Compression::LZ4` (`lz4_flex`, Kafka-compatible independent 64 KiB blocks with `FLG = 0x60`, `BD = 0x40`, plus strict single-frame structural validation rejecting truncated frames, empty uncompressed blocks, concatenated frames, and trailing garbage) and `Compression::ZSTD` (`zstd`, default level 3 matching Kafka's `compression.zstd.level`).
  - Enforced the per-partition `max_decompressed_bytes` limit consistently across `GZIP`, `SNAPPY`, `LZ4`, and `ZSTD` batches (including mixed-codec record sets); `GZIP`, `LZ4`, and `ZSTD` share a bounded reader while `SNAPPY` enforces the limit in its Xerial decoder.
- **Record headers (KIP-82) on produce and consume**:
  - Added `Header<'a>` (`kafkang::client::Header`, `kafkang::client::fetch::Header`, `kafkang::consumer::Header`, `kafkang::producer::Header`) with `Header::new`, `Header::null`, and `Header::into_owned`, preserving wire order, duplicate keys, and distinguishing Kafka `null` values (`None`) from empty (`Some(&[])`) values.
  - Added `Record::headers` / `Record::with_header` / `Record::with_headers` and `ProduceMessage::headers` / `ProduceMessage::with_headers`.
  - Exposed `headers: Vec<Header<'a>>` on `fetch::Message<'a>`, decoding invalid UTF-8 header keys lossily (matching Apache Kafka's Java client) so invalid UTF-8 header keys never stall partition consumption, bounding materialized header memory against `max_decompressed_bytes` with fallible allocation, and skipping header allocations for records filtered out by `req_offset`.
- **Per-record timestamps on produce and consume**:
  - Added `#[non_exhaustive]` `TimestampType` (`CreateTime` / `LogAppendTime`) and exposed `timestamp: i64` and `timestamp_type: TimestampType` on `fetch::Message<'a>` (using batch `max_timestamp` for `LogAppendTime` and `base_timestamp.wrapping_add(timestamp_delta)` for `CreateTime`).
  - Added `Record::timestamp` / `Record::with_timestamp` and `ProduceMessage::timestamp` / `ProduceMessage::with_timestamp`, supporting negative/positive per-record timestamp deltas and accurate batch `max_timestamp`.
  - Both `KafkaClient::produce_messages` and `Producer::send_all` reject negative timestamps upfront with `Error::Kafka(KafkaCode::InvalidTimestamp)` before dispatching requests to any broker; `Producer::send_all` assigns a single default timestamp per call so retries preserve identical timestamps and headers.

### Changed

- Removed the `rust-version` MSRV pin, unused `build.rs`, and unused `nightly` feature from `Cargo.toml`, and switched CI/release workflows to `stable` on Rust 2024 edition; modernized the codebase to Rust 2024 idioms (`let`-chains, `as_chunks`, `utf8_chunks`, `io::Error::other`, `rustls` `builder_with_provider`, explicit `tracing` imports, removing legacy `extern crate`, `lazy_static`, and `unsafe { buf.set_len(0) }`).
- Enforced batch-level trailing-byte validation after the declared `records_count` in `RecordBatch` decoding (matching Apache Kafka's `DefaultRecordBatch`).
- Deprecated the legacy `producer_timestamp` API (`ProducerTimestamp`, `KafkaClient::set_producer_timestamp`, `KafkaClient::producer_timestamp`, `producer::Builder::with_timestamp`); outgoing v2 batches are always encoded as `CreateTime` so brokers never reject batches with `InvalidTimestamp` on `LogAppendTime` topics.
- Derived `Copy`, `Clone` on `ProduceMessage`, `Clone` on `fetch::Message`, and `PartialEq`, `Eq` on `Compression`.
- Enabled `lz4` and `zstd` in the `default` and `integration_tests` Cargo features (and in `[package.metadata.docs.rs]`).

### Breaking Changes

- Changed `fetch::Message<'a>::key` and `fetch::Message<'a>::value` from `&'a [u8]` to `Option<&'a [u8]>` so Kafka `null` keys and log-compaction tombstones (`None`) are distinct from present empty payloads (`Some(&[])`). Callers that previously treated `null` and empty identically can migrate mechanically with `.unwrap_or_default()`.
- Added fields (`timestamp`, `timestamp_type`, `headers` on `fetch::Message`; `timestamp`, `headers` on `Record` and `ProduceMessage`) and marked `Compression`, `TimestampType`, `fetch::Message`, `ProduceMessage`, and `Record` as `#[non_exhaustive]`. Construct `Record` via `Record::from_value` / `Record::from_key_value` and `ProduceMessage` via `ProduceMessage::new` (plus builder methods) instead of struct literals.


## [0.5.0] 2026-12-20

### Added

- **KIP-482 flexible wire protocol & dynamic per-broker API version negotiation**:
  - Added compact varint/string/bytes/array, UUID, `TAG_BUFFER`, `RequestHeader v2`, and `ResponseHeader v1` wire codec primitives.
  - Replaced fixed single-version RPC dispatch with per-broker highest-common-version negotiation driven by `ApiVersions` v3–v4 (with KIP-511 `UNSUPPORTED_VERSION` fallback to v3 on the same socket).
  - Upgraded all client RPCs to flexible versions: `ApiVersions` v3–4, `SaslAuthenticate` v2, `Metadata` v12–13, `FindCoordinator` v4–6, `OffsetCommit` v8–10, `OffsetFetch` v8–10, `ListOffsets` v6–11, `Produce` v9–13, and `Fetch` v12–18 (`SaslHandshake` remains v1).
- **KIP-516 Topic IDs & metadata enhancements**:
  - Added `TopicId` (`kafkang::client::TopicId` / `kafkang::client::metadata::TopicId`) with base64url formatting.
  - Enabled KIP-516 topic IDs in `Fetch` v13–18, `OffsetCommit` v10, `OffsetFetch` v10, and `Produce` v13, with automatic per-request fallback to name-based flexible versions (`Fetch` v12, `OffsetCommit`/`OffsetFetch` v9, `Produce` v12) when a topic ID is unavailable or unsupported by the broker.
  - Added `Topic::id()`, `Topics::id(&str)`, `Partition::leader_epoch()`, `Broker::rack()`, and `KafkaClient::cluster_id()`.
  - Guarded metadata updates against stale `leader_epoch` regressions and handled topic delete-and-recreate (`TopicId` changes):
    - `Consumer::poll` tracks each assigned topic's last known `TopicId` across deletions and failed resets, refreshes metadata on `KafkaCode::invalidates_metadata()` errors (including `UNKNOWN_TOPIC_ID`), and resets affected partitions using `auto_offset_reset` when enabled (or keeps returning `Error::Kafka(KafkaCode::UnknownTopicId)` until `seek(...)` when disabled).
    - `KafkaClient::commit_offsets`, `fetch_group_offsets`, and `fetch_group_topic_offset` automatically refresh metadata and retry once on `UNKNOWN_TOPIC_ID` / `INCONSISTENT_TOPIC_ID`.
    - `Producer::send_all` refreshes metadata and retries on `KafkaCode::invalidates_metadata()` (including `UNKNOWN_TOPIC_ID`), re-running the partitioner for unpinned records when a recreated topic shrinks its partition count.
- **Expanded Kafka 4.4 error table & helpers**:
  - Expanded `KafkaCode` to all Apache Kafka 4.4 error codes (`-1..=136`) plus `KafkaCode::Other(i16)` for forward compatibility.
  - Added `KafkaCode::from_code`, `KafkaCode::code`, `KafkaCode::is_retriable`, `KafkaCode::invalidates_metadata`, and `Error::UnsupportedApiVersion { api_key, broker_min, broker_max }`.

### Changed

- `Metadata` v13 top-level error codes (such as `REBOOTSTRAP_REQUIRED`) now cause `load_metadata` / `load_metadata_all` to return `Err(Error::Kafka(..))` instead of applying the response.
- `Consumer::poll` and `Producer::send_all` now refresh metadata and retry on the full `KafkaCode::invalidates_metadata()` set (not only `NotLeaderForPartition` / `LeaderNotAvailable` / `UnknownTopicOrPartition`).
- `ListOffsets` v10+ sets `TimeoutMs` from the connection `rw_timeout` with headroom below the socket timeout (defaulting to `30_000` ms when `rw_timeout` is unset).
- `Consumer::poll` may return `Error::Kafka(KafkaCode::UnknownTopicId)` when a subscribed topic is recreated and `auto_offset_reset` is disabled (`None`).

### Breaking Changes

- **Minimum Kafka wire floor is now Kafka 3.1+** (flexible versions only; CI matrix covers Kafka 4.1.2, 4.2.2, 4.3.2, and 4.4.0).
- Removed `GroupOffsetStorage::Zookeeper` and legacy KIP-896-deleted protocol paths (pre-v2 `RecordBatch` magic-0 `ProtocolMessage` support). Use `GroupOffsetStorage::Kafka`.
- Marked `KafkaCode` and `Error` as `#[non_exhaustive]` and replaced `KafkaCode` `#[repr(i16)]` numeric casts with `KafkaCode::code()`.
- Changed `kafkang::client::fetch::Topic::topic(&self) -> &str` so the returned slice borrows `&self` (backing topic name resolved from `TopicId` on `Fetch` v13+).
- See `docs/migration-0.4-to-0.5.md` for full upgrade instructions.


## [0.4.0] 2026-12-19

- Allow switching between `rustls` (default, via `security`) and `openssl` TLS backends using Cargo features (`rustls` and `openssl`).
  - Added `kafkang::client::TlsBackend`, `TlsConnectorBuilder::with_backend(..)`, and `TlsConnector::backend()`.
  - Replaced unmaintained `rustls-pemfile` with `rustls-pki-types` (`PemObject`).
  - Switched optional TLS dependencies to `dep:` syntax, removing the previously implicit `rustls-native-certs`, `rustls-pemfile`, and `webpki-roots` Cargo features.
  - `integration_tests` no longer enables `security` implicitly, so OpenSSL-only and plaintext-only integration test builds do not pull in `rustls`.


## [0.2.0] 2025-12-14

- SASL Authentication implemented

## [0.1.0] 2025-12-14

- Migrate crate to Rust 2024 edition and raise the MSRV to 1.85.0 (first stable with edition 2024).
- **TLS (feature: `security`) now uses rustls by default**, and default builds no longer depend on OpenSSL.
  - `SecurityConfig::new` now takes a `TlsConnector` (built via `TlsConnector::default()` or `TlsConnector::builder()`).
  - `Error::Ssl` has been replaced by `Error::Tls`.
  - To keep hostname verification enabled (recommended), do nothing; to disable it (insecure), use `SecurityConfig::with_hostname_verification(false)`.

## [0.9.0] 2022-04-29

- Updated to support Rust 2021
- Brought all of the dependencies up to date, so this could cause **breaking changes**
- Removed the try! methods
- Updated the error mechanism to use thiserror and anyhow.
- Removed error-chain, as it is deprecated
- This is a non breaking change, but I wanted to bump the version as it has been over two years since the last release.
  Contributors:
- Thank you to midnightexigent and tshepang for your contributions
- Thank you to dead10ck for your support.

## [0.8.0] 2019-09-10

- Upgrade openssl to v0.10. This may be a **breaking change** for your
  application code, since openssl v0.10 is a breaking change. Thanks to @l4l!
- Run integration tests on various configurations with compression and
  encryption.

## [0.7.0] 2017-10-17

### Fixed

- [**BREAKING**] Fixed #101. The `Consumer` was erroneously committing the offset
  of the _last consumed message_ instead of the next offset that it should read,
  which is what [the Kafka protocol specifies it should
  be](https://kafka.apache.org/documentation.html#theconsumer). This means that:

  - When you upgrade, your consumers will read the last message it consumed again.
  - The consumers will now be committing one offset past where they were before.
    If you've come to rely on this behavior in any way, you should correct it.
