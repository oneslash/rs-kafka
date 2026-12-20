# Kafkang – Kafka Rust Client

## Project Status

**kafkang** is an actively maintained fork of the original `kafka-rust` crate, modernized for **Rust 2024** and Apache Kafka 3.x–4.x clusters, hosted at https://github.com/oneslash/rs-kafka.

Key capabilities:

- **Modern Kafka wire protocol:** KIP-482 flexible encodings, KIP-516 Topic IDs, dynamic per-broker `ApiVersions` (v3–v4) negotiation, topic delete-and-recreate recovery, and the full Apache Kafka 4.4 error table.
- **Full compression codec support (`default` features):** `NONE`, `GZIP`, `SNAPPY` (Xerial), plus `LZ4` and `ZSTD` *(unreleased on `master`, coming in the next release)*, with configurable per-partition `max_decompressed_bytes` limits (default 64 MiB) to guard against decompression bombs.
- **Complete RecordBatch v2 data-plane interoperability** *(unreleased on `master`, coming in the next release)*:
  - Record headers (KIP-82) on produce and consume, preserving wire order, duplicate keys, and `null` vs empty values.
  - Per-record timestamps on produce and consume (`CreateTime` and broker-assigned `LogAppendTime`), plus `ListOffsets` timestamp queries (`FetchOffset::ByTime`).
  - Explicit `Option<&[u8]>` keys and values on consumed messages, cleanly distinguishing Kafka `null` tombstones from empty (`&[]`) payloads.
- **Flexible TLS & SASL security:** `rustls` by default (no OpenSSL build requirement) or `openssl` via Cargo features, with custom CA bundles, mTLS, hostname verification, and `SASL/PLAIN` authentication.
- **Modern Apache Kafka support:** Kafka 3.1+ wire floor, tested in CI against Apache Kafka **4.1.2, 4.2.2, 4.3.2, and 4.4.0** (KRaft mode).
- **Modern Rust ecosystem:** Rust 2024 edition (`stable` toolchain), `thiserror` error handling, and `tracing` diagnostics.

## Documentation

- API reference and usage examples are published on [docs.rs](https://docs.rs/kafkang/).
- Upgrade notes for breaking releases are in [`docs/`](docs/).
- Documentation about Apache Kafka itself is available at [kafka.apache.org](https://kafka.apache.org/).

## Installation

Add `kafkang` to your `Cargo.toml` (published on [crates.io](https://crates.io/crates/kafkang)):

```toml
# Latest released version on crates.io
[dependencies]
kafkang = "0.5.0"

# Or track unreleased features (LZ4, ZSTD, headers, timestamps, Option tombstones)
# [dependencies]
# kafkang = { git = "https://github.com/oneslash/rs-kafka" }
```

### Cargo Features

| Feature | Default | Availability | Description |
| --- | :---: | --- | --- |
| `gzip` | Yes | `0.5.0+` | GZIP compression and decompression (`flate2`) |
| `snappy` | Yes | `0.5.0+` | Snappy (Xerial) compression and decompression (`snap`) |
| `lz4` | Yes | Unreleased (`master`) | LZ4 frame compression and decompression (`lz4_flex`) |
| `zstd` | Yes | Unreleased (`master`) | Zstandard compression and decompression (`zstd`) |
| `security` | Yes | `0.5.0+` | Alias for `rustls` TLS support |
| `rustls` | via `security` | `0.5.0+` | Pure-Rust TLS backend (`rustls`, native OS roots + `webpki-roots` fallback) |
| `openssl` | No | `0.5.0+` | OpenSSL TLS backend (`openssl`), additive with `rustls` |

## Rust Edition

This crate targets the **Rust 2024** edition and is tested in CI on the current **stable** Rust toolchain.

## Compression, Headers, Timestamps & Tombstones *(Unreleased)*

Compression (`Compression::NONE`, `GZIP`, `SNAPPY`, `LZ4`, `ZSTD`) can be configured on `Producer` or `KafkaClient`. `Consumer` and `KafkaClient::fetch_messages` automatically decompress any enabled codec based on each batch's attributes while enforcing `max_decompressed_bytes` (default 64 MiB; note that `libzstd` uses its standard `2^27`-byte / 128 MiB decoder window cap to support up to compression level 22).

```rust,no_run
use std::time::Duration;
use kafkang::producer::{Compression, Header, Producer, Record, RequiredAcks};

let mut producer = Producer::from_hosts(vec!["localhost:9092".to_owned()])
    .with_ack_timeout(Duration::from_secs(5))
    .with_required_acks(RequiredAcks::One)
    .with_compression(Compression::ZSTD)
    .create()
    .unwrap();

// Record with key, value, custom CreateTime timestamp, and headers
let record = Record::from_key_value("my-topic", "user-42", b"payload".as_slice())
    .with_timestamp(1_700_000_000_000)
    .with_header(Header::new("content-type", b"application/octet-stream".as_slice()))
    .with_header(Header::null("optional-trace"));
producer.send(&record).unwrap();

// Keyed compaction tombstone (Kafka null value, distinct from empty &[])
let tombstone = Record::from_key_value("my-topic", "user-42", None::<&[u8]>);
producer.send(&tombstone).unwrap();
```

On the consume side, `fetch::Message` exposes `offset`, `key: Option<&[u8]>`, `value: Option<&[u8]>`, `timestamp: i64`, `timestamp_type: TimestampType` (`CreateTime` or `LogAppendTime`), and `headers: Vec<Header<'_>>`.

## TLS (SSL)

TLS support is enabled by default via the `security` feature, which uses `rustls` (no OpenSSL dependency in default builds). You can switch between `rustls` and `openssl` using Cargo features while keeping the same client code:

```toml
# Default: rustls (via `security`)
[dependencies]
kafkang = "0.5.0"

# OpenSSL only (without compiling rustls) on 0.5.0
# (on unreleased `master` / next release, also include "lz4", "zstd" if needed)
[dependencies]
kafkang = { version = "0.5.0", default-features = false, features = ["snappy", "gzip", "openssl"] }
```

If you need a vendored OpenSSL build, add `openssl = { version = "0.10", features = ["vendored"] }` to your manifest so Cargo enables `openssl/vendored` via feature unification.

At a high level:

- Use `KafkaClient::new_secure(..)` and pass a `SecurityConfig`.
- Construct a `TlsConnector` using `TlsConnector::default()`, or use `TlsConnector::builder()` to append a custom CA bundle and/or configure client authentication (mTLS).
- Both `rustls` and `openssl` features are additive. When both are enabled in a dependency graph, `TlsConnector` defaults to `TlsBackend::Rustls`; call `TlsConnector::builder().with_backend(TlsBackend::OpenSsl)` to select OpenSSL explicitly.
- **Root store differences**:
  - `rustls` loads native OS root CAs (`rustls-native-certs`) and falls back to `webpki-roots` if none are available.
  - `openssl` uses OpenSSL's default verify paths (`OPENSSLDIR`, `SSL_CERT_FILE`, `SSL_CERT_DIR`) and does not read the macOS Keychain or Windows Certificate Store automatically (`with_webpki_roots_fallback` applies only to `rustls`).
- Migration guide for older OpenSSL-based code: [`docs/migration-openssl-to-rustls.md`](docs/migration-openssl-to-rustls.md).

## SASL Authentication

SASL authentication is configured per broker connection via `KafkaClient::set_sasl_config(..)`.

```rust,no_run
use kafkang::client::{KafkaClient, SaslConfig};

let mut client = KafkaClient::new(vec!["localhost:9096".to_owned()]);
client.set_sasl_config(Some(SaslConfig::plain("kafkang", "kafkang-secret")));
client.load_metadata_all().unwrap();
```

Security note: SASL/PLAIN does not encrypt credentials; combine it with TLS (`KafkaClient::new_secure`) in production. See [`docs/sasl.md`](docs/sasl.md).

## Supported Kafka Versions

`kafkang` 0.5+ speaks KIP-482 flexible protocol versions and negotiates per-broker API versions up to Kafka 4.4 (minimum broker wire floor: **Kafka 3.1+**). See [`docs/migration-0.4-to-0.5.md`](docs/migration-0.4-to-0.5.md) when upgrading from 0.4.x.

`kafkang` is tested in CI against the following Apache Kafka releases:

- 4.4.0 (full matrix: `NONE`, `GZIP`, `SNAPPY`, `LZ4`, `ZSTD`, TLS via `rustls` & `openssl`, `SASL/PLAIN`, plus Java console-consumer cross-client verification)
- 4.3.2
- 4.2.2
- 4.1.2

## API Overview

### Consumer (`kafkang::consumer`)

Higher-level consumer API providing partition offset tracking, configurable `FetchOffset` fallbacks, automatic topic delete-and-recreate handling, and Kafka-backed consumer group offset commits (`GroupOffsetStorage::Kafka`).

### Producer (`kafkang::producer`)

Higher-level synchronous producer API supporting single and batched sends (`send` / `send_all`), pluggable `Partitioner`s (`DefaultPartitioner` hashes keys with **xxHash32** and distributes keyless records round-robin), headers, per-record timestamps, compression, and automatic metadata refresh and retry on stale leader or `TopicId` errors.

### KafkaClient (`kafkang::client`)

Mid-level client providing direct control over:

- Loading cluster and topic metadata (including `TopicId`, `cluster_id`, broker `rack`, and `leader_epoch`)
- Listing and fetching partition offsets (`Earliest`, `Latest`, `ByTime`)
- Producing and fetching message batches
- Committing and fetching consumer group offsets

### Examples

Standalone, compilable example programs are provided in the [`examples/`](examples/) directory (`example-produce`, `example-consume`, `example-fetch`, `console-producer`, `console-consumer`).

## Testing & Contributing

Issues and pull requests are welcome at https://github.com/oneslash/rs-kafka.

To run the local integration test suite against containerized Apache Kafka releases, see [`tests/run-all-tests`](tests/run-all-tests) (requires Docker and `docker compose`).

## Alternative / Related Projects

- [rust-rdkafka](https://github.com/fede1024/rust-rdkafka) — Rust bindings to `librdkafka`.
- [kafka-rust](https://github.com/kafka-rust/kafka-rust) — Original upstream project this fork is based on.
