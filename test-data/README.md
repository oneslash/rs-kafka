# Index

- `fetch1.txt`
  - sample input records (one message per line) used by snappy decompression tests
- `fetch1.snappy.chunked.4k`
  - snappy compressed `fetch1.txt` using `SnappyOutputStream` (`snappy-java`), chunk size 4096
- `k4/` — golden Kafka 4.x wire response payloads (excluding the 4-byte length prefix) captured from real Apache Kafka KRaft brokers:
  - `api_versions_v4_k440.bin` — `ApiVersions` v4 response from Kafka 4.4.0
  - `api_versions_v4_k412.bin` — `ApiVersions` v4 response from Kafka 4.1.2
  - `metadata_v13_k440.bin` — `Metadata` v13 response for `kafka-rust-test` from Kafka 4.4.0
  - `fetch_v12_k440.bin` — `Fetch` v12 (name-based) response with a single uncompressed record batch from Kafka 4.4.0
  - `fetch_v18_k440.bin` — `Fetch` v18 (`TopicId`-based) response with the same record batch from Kafka 4.4.0
  - `offset_fetch_v10_k440.bin` — `OffsetFetch` v10 (`TopicId`-based) response for `kafka-rust-tester` from Kafka 4.4.0
  - `offset_fetch_v9_k412.bin` — `OffsetFetch` v9 (name-based) response for `kafka-rust-tester` from Kafka 4.1.2
