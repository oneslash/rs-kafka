use std::borrow::Cow;
use std::io::{Cursor, Read};
use std::time::{SystemTime, UNIX_EPOCH};

use byteorder::{BigEndian, ReadBytesExt};
use crc::Crc;

use super::fetch::Message;
use crate::compression::Compression;
#[cfg(feature = "gzip")]
use crate::compression::gzip;
#[cfg(feature = "lz4")]
use crate::compression::lz4;
#[cfg(feature = "snappy")]
use crate::compression::snappy;
#[cfg(feature = "zstd")]
use crate::compression::zstd;
use crate::error::{Error, KafkaCode, Result};
use crate::utils::{Header, TimestampType};

const RECORD_BATCH_MAGIC: i8 = 2;
const RECORD_BATCH_TIMESTAMP_TYPE_FLAG: i16 = 1 << 3;
const RECORD_BATCH_CONTROL_FLAG: i16 = 1 << 5;

/// Fixed prefix that precedes every record batch in a record set: an `i64` base
/// offset followed by an `i32` batch length (Kafka's `LOG_OVERHEAD`).
///
/// A fetched record set may end with a *partial* batch. The broker serves the
/// partition log sliced at byte boundaries bounded by the requested fetch size
/// (`partition_max_bytes`), so the trailing batch is routinely truncated. The
/// protocol requires clients to ignore an incomplete trailing batch rather than
/// fail the response — mirroring the Java client's `ByteBufferLogInputStream`,
/// which stops once fewer than `LOG_OVERHEAD` bytes remain or the declared
/// batch length runs past the buffer.
const RECORD_BATCH_OVERHEAD: usize = 12;

pub(crate) struct DecodedRecordSet<'a> {
    pub messages: Vec<Message<'a>>,
    pub next_offset: i64,
}

#[inline]
fn crc32c(data: &[u8]) -> u32 {
    Crc::<u32>::new(&crc::CRC_32_ISCSI).checksum(data)
}

#[inline]
fn extend_with_len(dst: &mut Vec<u8>, src: &[u8]) -> Result<()> {
    let _ = dst.len().checked_add(src.len()).ok_or(Error::CodecError)?;
    dst.extend_from_slice(src);
    Ok(())
}

pub(crate) fn now_millis() -> Result<i64> {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::InvalidDuration)?;
    let ms = dur
        .as_secs()
        .saturating_mul(1_000)
        .saturating_add(u64::from(dur.subsec_millis()));
    Ok(ms.min(i64::MAX as u64) as i64)
}

#[inline]
fn zigzag_encode_i32(v: i32) -> u32 {
    ((v << 1) ^ (v >> 31)) as u32
}

#[inline]
fn zigzag_decode_i32(v: u32) -> i32 {
    ((v >> 1) as i32) ^ (-((v & 1) as i32))
}

#[inline]
fn zigzag_encode_i64(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

#[inline]
fn zigzag_decode_i64(v: u64) -> i64 {
    ((v >> 1) as i64) ^ (-((v & 1) as i64))
}

fn write_uvarint(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7f) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn write_varint_i32(v: i32, out: &mut Vec<u8>) {
    write_uvarint(u64::from(zigzag_encode_i32(v)), out);
}

fn write_varlong_i64(v: i64, out: &mut Vec<u8>) {
    write_uvarint(zigzag_encode_i64(v), out);
}

fn read_uvarint<R: Read>(r: &mut R) -> Result<u64> {
    let mut x: u64 = 0;
    let mut shift: u32 = 0;
    for _ in 0..10 {
        let b = r.read_u8().map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                Error::UnexpectedEOF
            } else {
                Error::Io(e)
            }
        })?;
        // The 10th byte (`shift == 63`) can carry at most 1 bit (0x00 or 0x01)
        // without overflowing `u64` (including continuation bit 0x80).
        if shift == 63 && b > 0x01 {
            return Err(Error::CodecError);
        }
        x |= u64::from(b & 0x7f) << shift;
        if (b & 0x80) == 0 {
            return Ok(x);
        }
        shift += 7;
    }
    Err(Error::CodecError)
}

fn read_uvarint32<R: Read>(r: &mut R) -> Result<u32> {
    let mut x: u32 = 0;
    let mut shift: u32 = 0;
    for _ in 0..5 {
        let b = r.read_u8().map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                Error::UnexpectedEOF
            } else {
                Error::Io(e)
            }
        })?;
        // The 5th byte (`shift == 28`) can carry at most 4 bits (0x00..=0x0f)
        // without overflowing `u32` (including continuation bit 0x80).
        if shift == 28 && b >= 0x10 {
            return Err(Error::CodecError);
        }
        x |= u32::from(b & 0x7f) << shift;
        if (b & 0x80) == 0 {
            return Ok(x);
        }
        shift += 7;
    }
    Err(Error::CodecError)
}

fn read_varint_i32<R: Read>(r: &mut R) -> Result<i32> {
    let u = read_uvarint32(r)?;
    Ok(zigzag_decode_i32(u))
}

fn read_varlong_i64<R: Read>(r: &mut R) -> Result<i64> {
    let u = read_uvarint(r)?;
    Ok(zigzag_decode_i64(u))
}

fn encode_record(
    key: Option<&[u8]>,
    value: Option<&[u8]>,
    headers: &[Header<'_>],
    offset_delta: i32,
    timestamp_delta: i64,
    out: &mut Vec<u8>,
) -> Result<()> {
    let mut body = Vec::new();

    // attributes
    body.push(0);
    write_varlong_i64(timestamp_delta, &mut body);
    write_varint_i32(offset_delta, &mut body);

    match key {
        None => write_varint_i32(-1, &mut body),
        Some(k) => {
            let len = i32::try_from(k.len()).map_err(|_| Error::CodecError)?;
            write_varint_i32(len, &mut body);
            body.extend_from_slice(k);
        }
    }
    match value {
        None => write_varint_i32(-1, &mut body),
        Some(v) => {
            let len = i32::try_from(v.len()).map_err(|_| Error::CodecError)?;
            write_varint_i32(len, &mut body);
            body.extend_from_slice(v);
        }
    }

    let headers_count = i32::try_from(headers.len()).map_err(|_| Error::CodecError)?;
    write_varint_i32(headers_count, &mut body);
    for header in headers {
        let key_bytes = header.key.as_bytes();
        let key_len = i32::try_from(key_bytes.len()).map_err(|_| Error::CodecError)?;
        write_varint_i32(key_len, &mut body);
        body.extend_from_slice(key_bytes);
        match header.value.as_deref() {
            None => write_varint_i32(-1, &mut body),
            Some(val) => {
                let val_len = i32::try_from(val.len()).map_err(|_| Error::CodecError)?;
                write_varint_i32(val_len, &mut body);
                body.extend_from_slice(val);
            }
        }
    }

    let body_len = i32::try_from(body.len()).map_err(|_| Error::CodecError)?;
    write_varint_i32(body_len, out);
    out.extend_from_slice(&body);
    Ok(())
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct RecordInput<'a> {
    pub key: Option<&'a [u8]>,
    pub value: Option<&'a [u8]>,
    pub timestamp: Option<i64>,
    pub headers: &'a [Header<'a>],
}

#[cfg(test)]
pub(crate) type TestRecordKv<'a> = (Option<&'a [u8]>, Option<&'a [u8]>);

#[cfg(test)]
pub(crate) fn encode_kv_record_batch(
    messages: &[TestRecordKv<'_>],
    compression: Compression,
) -> Result<Vec<u8>> {
    let inputs: Vec<RecordInput<'_>> = messages
        .iter()
        .map(|&(key, value)| RecordInput {
            key,
            value,
            timestamp: None,
            headers: &[],
        })
        .collect();
    encode_record_batch(&inputs, compression)
}

/// Encodes a RecordBatch (magic=2) containing one record per provided input.
///
/// The returned bytes are the raw RecordBatch bytes (i.e., without the
/// surrounding Kafka `BYTES` length prefix used in requests). Outgoing batches
/// always carry `CreateTime` (attribute bit 3 = 0).
pub(crate) fn encode_record_batch(
    messages: &[RecordInput<'_>],
    compression: Compression,
) -> Result<Vec<u8>> {
    let default_ts = if messages.iter().any(|rec| rec.timestamp.is_none()) {
        Some(now_millis()?)
    } else {
        None
    };

    let mut base_timestamp: Option<i64> = None;
    let mut max_timestamp: i64 = 0;
    let mut records = Vec::new();
    for (idx, rec) in messages.iter().enumerate() {
        let ts = match rec.timestamp {
            Some(ts) if ts < 0 => return Err(Error::Kafka(KafkaCode::InvalidTimestamp)),
            Some(ts) => ts,
            None => default_ts.expect("default_ts computed when any record lacks timestamp"),
        };
        let base = *base_timestamp.get_or_insert(ts);
        if ts > max_timestamp {
            max_timestamp = ts;
        }
        // Both `ts` and `base` are in `0..=i64::MAX`, so `ts - base` cannot overflow.
        let timestamp_delta = ts - base;
        let offset_delta = i32::try_from(idx).map_err(|_| Error::CodecError)?;
        encode_record(
            rec.key,
            rec.value,
            rec.headers,
            offset_delta,
            timestamp_delta,
            &mut records,
        )?;
    }
    let base_timestamp = base_timestamp.unwrap_or(0);

    let (compression_attr, records) = match compression {
        Compression::NONE => (0i16, records),
        #[cfg(feature = "gzip")]
        Compression::GZIP => (Compression::GZIP as i16, gzip::compress(&records)?),
        #[cfg(feature = "snappy")]
        Compression::SNAPPY => (
            Compression::SNAPPY as i16,
            snappy::compress_xerial(&records)?,
        ),
        #[cfg(feature = "lz4")]
        Compression::LZ4 => (Compression::LZ4 as i16, lz4::compress(&records)?),
        #[cfg(feature = "zstd")]
        Compression::ZSTD => (Compression::ZSTD as i16, zstd::compress(&records)?),
    };
    let attributes = compression_attr;

    let mut batch = Vec::new();

    // BaseOffset
    batch.extend_from_slice(&0i64.to_be_bytes());

    // BatchLength (placeholder)
    let batch_len_pos = batch.len();
    batch.extend_from_slice(&0i32.to_be_bytes());

    // PartitionLeaderEpoch
    batch.extend_from_slice(&(-1i32).to_be_bytes());
    // Magic
    batch.push(RECORD_BATCH_MAGIC as u8);

    // CRC (placeholder)
    let crc_pos = batch.len();
    batch.extend_from_slice(&0i32.to_be_bytes());

    // Attributes (compression + timestamp type)
    batch.extend_from_slice(&attributes.to_be_bytes());

    // LastOffsetDelta
    let last_offset_delta = i32::try_from(messages.len().saturating_sub(1)).unwrap_or(0);
    batch.extend_from_slice(&last_offset_delta.to_be_bytes());

    // BaseTimestamp / MaxTimestamp
    batch.extend_from_slice(&base_timestamp.to_be_bytes());
    batch.extend_from_slice(&max_timestamp.to_be_bytes());

    // ProducerId / ProducerEpoch / BaseSequence (non-idempotent)
    batch.extend_from_slice(&(-1i64).to_be_bytes());
    batch.extend_from_slice(&(-1i16).to_be_bytes());
    batch.extend_from_slice(&(-1i32).to_be_bytes());

    // RecordsCount
    let records_count = i32::try_from(messages.len()).map_err(|_| Error::CodecError)?;
    batch.extend_from_slice(&records_count.to_be_bytes());

    // Records
    batch.extend_from_slice(&records);

    // Fill BatchLength: bytes following the BatchLength field
    let batch_length =
        i32::try_from(batch.len().saturating_sub(12)).map_err(|_| Error::CodecError)?;
    batch[batch_len_pos..batch_len_pos + 4].copy_from_slice(&batch_length.to_be_bytes());

    // Fill CRC32C over bytes from Attributes to end
    let crc_start = crc_pos + 4;
    let crc = crc32c(&batch[crc_start..]);
    batch[crc_pos..crc_pos + 4].copy_from_slice(&(crc as i32).to_be_bytes());

    Ok(batch)
}

pub(crate) fn record_set_has_compressed_batches(record_set: &[u8]) -> Result<bool> {
    let mut r = Cursor::new(record_set);

    while (r.position() as usize) < record_set.len() {
        // Stop at an incomplete trailing batch (see RECORD_BATCH_OVERHEAD).
        if record_set.len() - (r.position() as usize) < RECORD_BATCH_OVERHEAD {
            break;
        }
        let base_offset = r.read_i64::<BigEndian>().map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                Error::UnexpectedEOF
            } else {
                Error::Io(e)
            }
        })?;
        let batch_length = r.read_i32::<BigEndian>().map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                Error::UnexpectedEOF
            } else {
                Error::Io(e)
            }
        })?;

        if base_offset < 0 || batch_length < 0 {
            return Err(Error::CodecError);
        }

        let batch_start = r.position() as usize;
        let batch_end = batch_start
            .checked_add(batch_length as usize)
            .ok_or(Error::CodecError)?;
        if batch_end > record_set.len() {
            // Truncated trailing batch; ignore it and return what we have.
            break;
        }
        let batch_bytes = &record_set[batch_start..batch_end];
        r.set_position(batch_end as u64);

        let mut br = Cursor::new(batch_bytes);
        let _ = br
            .read_i32::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        let magic = br.read_i8().map_err(|_| Error::UnexpectedEOF)?;
        if magic != RECORD_BATCH_MAGIC {
            return Err(Error::UnsupportedProtocol);
        }
        let _ = br
            .read_i32::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        let attributes = br
            .read_i16::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        if (attributes & 0x07) != 0 {
            return Ok(true);
        }
    }

    Ok(false)
}

pub(crate) fn decompress_record_set(
    record_set: &[u8],
    validate_crc: bool,
    max_decompressed_bytes: usize,
) -> Result<Vec<u8>> {
    #[cfg(any(
        feature = "gzip",
        feature = "snappy",
        feature = "lz4",
        feature = "zstd"
    ))]
    let mut remaining_budget = max_decompressed_bytes;
    #[cfg(not(any(
        feature = "gzip",
        feature = "snappy",
        feature = "lz4",
        feature = "zstd"
    )))]
    let _ = max_decompressed_bytes;

    let mut r = Cursor::new(record_set);
    let mut out = Vec::with_capacity(record_set.len());

    while (r.position() as usize) < record_set.len() {
        // Stop at an incomplete trailing batch (see RECORD_BATCH_OVERHEAD).
        if record_set.len() - (r.position() as usize) < RECORD_BATCH_OVERHEAD {
            break;
        }
        let base_offset = r.read_i64::<BigEndian>().map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                Error::UnexpectedEOF
            } else {
                Error::Io(e)
            }
        })?;
        let batch_length = r.read_i32::<BigEndian>().map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                Error::UnexpectedEOF
            } else {
                Error::Io(e)
            }
        })?;

        if base_offset < 0 || batch_length < 0 {
            return Err(Error::CodecError);
        }

        let batch_start = r.position() as usize;
        let batch_end = batch_start
            .checked_add(batch_length as usize)
            .ok_or(Error::CodecError)?;
        if batch_end > record_set.len() {
            // Truncated trailing batch; ignore it and return what we have.
            break;
        }
        let batch_bytes = &record_set[batch_start..batch_end];
        r.set_position(batch_end as u64);

        let mut br = Cursor::new(batch_bytes);
        let _partition_leader_epoch = br
            .read_i32::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        let magic = br.read_i8().map_err(|_| Error::UnexpectedEOF)?;
        if magic != RECORD_BATCH_MAGIC {
            return Err(Error::UnsupportedProtocol);
        }

        let crc_wire = br
            .read_i32::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        let attrs_pos = br.position() as usize;
        let attributes = br
            .read_i16::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        let compression = attributes & 0x07;

        let _ = br
            .read_i32::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?; // last_offset_delta
        let _ = br
            .read_i64::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?; // base_timestamp
        let _ = br
            .read_i64::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?; // max_timestamp
        let _ = br
            .read_i64::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?; // producer_id
        let _ = br
            .read_i16::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?; // producer_epoch
        let _ = br
            .read_i32::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?; // base_sequence
        let _ = br
            .read_i32::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?; // records_count

        #[cfg(any(
            feature = "gzip",
            feature = "snappy",
            feature = "lz4",
            feature = "zstd"
        ))]
        let records_start = br.position() as usize;
        #[cfg(any(
            feature = "gzip",
            feature = "snappy",
            feature = "lz4",
            feature = "zstd"
        ))]
        let records_bytes = &batch_bytes[records_start..];

        if validate_crc {
            let crc_calc = crc32c(&batch_bytes[attrs_pos..]);
            if crc_calc as i32 != crc_wire {
                return Err(Error::Kafka(KafkaCode::CorruptMessage));
            }
        }

        if compression == 0 {
            extend_with_len(&mut out, &base_offset.to_be_bytes())?;
            extend_with_len(&mut out, &batch_length.to_be_bytes())?;
            extend_with_len(&mut out, batch_bytes)?;
            continue;
        }

        #[cfg(any(
            feature = "gzip",
            feature = "snappy",
            feature = "lz4",
            feature = "zstd"
        ))]
        {
            let batch_budget = remaining_budget;
            let map_limit = |err| match err {
                Error::DecompressionLimitExceeded { .. } => Error::DecompressionLimitExceeded {
                    limit: max_decompressed_bytes,
                },
                other => other,
            };
            let records: Vec<u8> = match compression {
                #[cfg(feature = "gzip")]
                1 => gzip::uncompress_limited(records_bytes, batch_budget).map_err(map_limit)?,
                #[cfg(feature = "snappy")]
                2 => snappy::uncompress_limited(records_bytes, batch_budget).map_err(map_limit)?,
                #[cfg(feature = "lz4")]
                3 => lz4::uncompress_limited(records_bytes, batch_budget).map_err(map_limit)?,
                #[cfg(feature = "zstd")]
                4 => zstd::uncompress_limited(Cursor::new(records_bytes), batch_budget)
                    .map_err(map_limit)?,
                _ => return Err(Error::UnsupportedCompression),
            };
            remaining_budget = remaining_budget.checked_sub(records.len()).ok_or(
                Error::DecompressionLimitExceeded {
                    limit: max_decompressed_bytes,
                },
            )?;

            let new_batch_len = records_start.checked_add(records.len()).ok_or(
                Error::DecompressionLimitExceeded {
                    limit: max_decompressed_bytes,
                },
            )?;

            let mut new_batch = Vec::with_capacity(new_batch_len);
            new_batch.extend_from_slice(&batch_bytes[..records_start]);
            let new_attributes = attributes & !0x07;
            new_batch[attrs_pos..attrs_pos + 2].copy_from_slice(&new_attributes.to_be_bytes());
            new_batch.extend_from_slice(&records);

            let crc_calc = crc32c(&new_batch[attrs_pos..]) as i32;
            new_batch[5..9].copy_from_slice(&crc_calc.to_be_bytes());

            let new_batch_length = i32::try_from(new_batch_len).map_err(|_| Error::CodecError)?;
            extend_with_len(&mut out, &base_offset.to_be_bytes())?;
            extend_with_len(&mut out, &new_batch_length.to_be_bytes())?;
            extend_with_len(&mut out, &new_batch)?;
        }

        #[cfg(not(any(
            feature = "gzip",
            feature = "snappy",
            feature = "lz4",
            feature = "zstd"
        )))]
        return Err(Error::UnsupportedCompression);
    }

    Ok(out)
}

/// Decodes an uncompressed record set (Kafka `RECORDS`) into individual
/// messages. Only RecordBatch magic=2 is supported.
#[cfg(test)]
pub(crate) fn decode_uncompressed_record_set(
    record_set: &[u8],
    req_offset: i64,
    validate_crc: bool,
) -> Result<Vec<Message<'_>>> {
    Ok(decode_uncompressed_record_set_with_next_offset(
        record_set,
        req_offset,
        validate_crc,
        usize::MAX,
    )?
    .messages)
}

/// Decodes a record header key as UTF-8, borrowing zero-copy when valid and
/// lossily replacing invalid UTF-8 sequences (matching Apache Kafka's Java
/// client) while charging any owned string allocation against
/// `remaining_header_bytes` using exact fallible reservation.
fn decode_header_key_limited<'a>(
    raw: &'a [u8],
    remaining_header_bytes: &mut usize,
    limit: usize,
) -> Result<Cow<'a, str>> {
    if let Ok(valid) = std::str::from_utf8(raw) {
        return Ok(Cow::Borrowed(valid));
    }

    let mut exact_len: usize = 0;
    for chunk in raw.utf8_chunks() {
        exact_len = exact_len
            .checked_add(chunk.valid().len())
            .ok_or(Error::DecompressionLimitExceeded { limit })?;
        if !chunk.invalid().is_empty() {
            exact_len = exact_len
                .checked_add('\u{FFFD}'.len_utf8())
                .ok_or(Error::DecompressionLimitExceeded { limit })?;
        }
    }
    if exact_len > *remaining_header_bytes {
        return Err(Error::DecompressionLimitExceeded { limit });
    }
    *remaining_header_bytes -= exact_len;

    let mut owned = String::new();
    owned
        .try_reserve_exact(exact_len)
        .map_err(|_| Error::DecompressionLimitExceeded { limit })?;
    for chunk in raw.utf8_chunks() {
        owned.push_str(chunk.valid());
        if !chunk.invalid().is_empty() {
            owned.push('\u{FFFD}');
        }
    }
    Ok(Cow::Owned(owned))
}

pub(crate) fn decode_uncompressed_record_set_with_next_offset(
    record_set: &[u8],
    req_offset: i64,
    validate_crc: bool,
    max_decompressed_bytes: usize,
) -> Result<DecodedRecordSet<'_>> {
    let mut r = Cursor::new(record_set);
    let mut out = Vec::new();
    let mut next_offset = req_offset;
    let mut remaining_header_bytes = max_decompressed_bytes;

    while (r.position() as usize) < record_set.len() {
        // Stop at an incomplete trailing batch (see RECORD_BATCH_OVERHEAD).
        if record_set.len() - (r.position() as usize) < RECORD_BATCH_OVERHEAD {
            break;
        }
        let base_offset = r.read_i64::<BigEndian>().map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                Error::UnexpectedEOF
            } else {
                Error::Io(e)
            }
        })?;
        let batch_length = r.read_i32::<BigEndian>().map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                Error::UnexpectedEOF
            } else {
                Error::Io(e)
            }
        })?;

        if base_offset < 0 || batch_length < 0 {
            return Err(Error::CodecError);
        }

        let batch_start = r.position() as usize;
        let batch_end = batch_start
            .checked_add(batch_length as usize)
            .ok_or(Error::CodecError)?;
        if batch_end > record_set.len() {
            // Truncated trailing batch; ignore it and return what we have.
            break;
        }
        let batch_bytes = &record_set[batch_start..batch_end];
        r.set_position(batch_end as u64);

        let mut br = Cursor::new(batch_bytes);
        let _partition_leader_epoch = br
            .read_i32::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        let magic = br.read_i8().map_err(|_| Error::UnexpectedEOF)?;
        if magic != RECORD_BATCH_MAGIC {
            return Err(Error::UnsupportedProtocol);
        }

        let crc_wire = br
            .read_i32::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        let attrs_pos = br.position() as usize;
        let attributes = br
            .read_i16::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        let compression = attributes & 0x07;
        if compression != 0 {
            return Err(Error::UnsupportedCompression);
        }

        let timestamp_type = if (attributes & RECORD_BATCH_TIMESTAMP_TYPE_FLAG) != 0 {
            TimestampType::LogAppendTime
        } else {
            TimestampType::CreateTime
        };

        let last_offset_delta = br
            .read_i32::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        if last_offset_delta < 0 {
            return Err(Error::CodecError);
        }
        let base_timestamp = br
            .read_i64::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        let max_timestamp = br
            .read_i64::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        let _producer_id = br
            .read_i64::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        let _producer_epoch = br
            .read_i16::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        let _base_sequence = br
            .read_i32::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        let records_count = br
            .read_i32::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        if records_count < 0 {
            return Err(Error::CodecError);
        }

        if validate_crc {
            let crc_calc = crc32c(&batch_bytes[attrs_pos..]);
            if crc_calc as i32 != crc_wire {
                return Err(Error::Kafka(KafkaCode::CorruptMessage));
            }
        }

        let batch_next_offset = base_offset
            .checked_add(i64::from(last_offset_delta))
            .and_then(|offset| offset.checked_add(1))
            .ok_or(Error::CodecError)?;
        next_offset = next_offset.max(batch_next_offset);

        if attributes & RECORD_BATCH_CONTROL_FLAG != 0 {
            continue;
        }

        let records_start = br.position() as usize;
        let records_bytes = &batch_bytes[records_start..];
        let mut rr = Cursor::new(records_bytes);

        for _ in 0..records_count {
            let len = read_varint_i32(&mut rr)?;
            if len < 0 {
                return Err(Error::CodecError);
            }
            let rec_start = rr.position() as usize;
            let rec_end = rec_start
                .checked_add(len as usize)
                .ok_or(Error::CodecError)?;
            if rec_end > records_bytes.len() {
                return Err(Error::UnexpectedEOF);
            }
            let rec = &records_bytes[rec_start..rec_end];
            rr.set_position(rec_end as u64);

            let mut rec_r = Cursor::new(rec);
            let _record_attributes = rec_r.read_u8().map_err(|_| Error::UnexpectedEOF)?;
            let timestamp_delta = read_varlong_i64(&mut rec_r)?;
            let offset_delta = read_varint_i32(&mut rec_r)?;
            if offset_delta < 0 || offset_delta > last_offset_delta {
                return Err(Error::CodecError);
            }

            let abs_offset = base_offset
                .checked_add(i64::from(offset_delta))
                .ok_or(Error::CodecError)?;
            let keep_record = abs_offset >= req_offset;

            let key_len = read_varint_i32(&mut rec_r)?;
            let key = if key_len < 0 {
                None
            } else {
                let key_len = key_len as usize;
                let key_start = rec_r.position() as usize;
                let key_end = key_start.checked_add(key_len).ok_or(Error::CodecError)?;
                if key_end > rec.len() {
                    return Err(Error::UnexpectedEOF);
                }
                rec_r.set_position(key_end as u64);
                Some(&rec[key_start..key_end])
            };

            let value_len = read_varint_i32(&mut rec_r)?;
            let value = if value_len < 0 {
                None
            } else {
                let value_len = value_len as usize;
                let value_start = rec_r.position() as usize;
                let value_end = value_start
                    .checked_add(value_len)
                    .ok_or(Error::CodecError)?;
                if value_end > rec.len() {
                    return Err(Error::UnexpectedEOF);
                }
                rec_r.set_position(value_end as u64);
                Some(&rec[value_start..value_end])
            };

            let headers_count = read_varint_i32(&mut rec_r)?;
            if headers_count < 0 {
                return Err(Error::CodecError);
            }
            let headers_count = headers_count as usize;
            let remaining = rec.len().saturating_sub(rec_r.position() as usize);
            // Each header encodes at least two varints (key_len + value_len).
            if headers_count > remaining / 2 {
                return Err(Error::UnexpectedEOF);
            }
            let headers = if headers_count == 0 {
                Vec::new()
            } else if !keep_record {
                // Validate wire framing of skipped records without allocating headers.
                for _ in 0..headers_count {
                    let header_key_len = read_varint_i32(&mut rec_r)?;
                    if header_key_len < 0 {
                        return Err(Error::CodecError);
                    }
                    let key_end = (rec_r.position() as usize)
                        .checked_add(header_key_len as usize)
                        .ok_or(Error::CodecError)?;
                    if key_end > rec.len() {
                        return Err(Error::UnexpectedEOF);
                    }
                    rec_r.set_position(key_end as u64);

                    let header_val_len = read_varint_i32(&mut rec_r)?;
                    if header_val_len >= 0 {
                        let val_end = (rec_r.position() as usize)
                            .checked_add(header_val_len as usize)
                            .ok_or(Error::CodecError)?;
                        if val_end > rec.len() {
                            return Err(Error::UnexpectedEOF);
                        }
                        rec_r.set_position(val_end as u64);
                    }
                }
                Vec::new()
            } else {
                let needed_header_bytes = headers_count
                    .checked_mul(std::mem::size_of::<Header<'_>>())
                    .ok_or(Error::DecompressionLimitExceeded {
                        limit: max_decompressed_bytes,
                    })?;
                if needed_header_bytes > remaining_header_bytes {
                    return Err(Error::DecompressionLimitExceeded {
                        limit: max_decompressed_bytes,
                    });
                }
                remaining_header_bytes -= needed_header_bytes;

                let mut hdrs = Vec::new();
                hdrs.try_reserve_exact(headers_count).map_err(|_| {
                    Error::DecompressionLimitExceeded {
                        limit: max_decompressed_bytes,
                    }
                })?;
                for _ in 0..headers_count {
                    let header_key_len = read_varint_i32(&mut rec_r)?;
                    if header_key_len < 0 {
                        return Err(Error::CodecError);
                    }
                    let key_start = rec_r.position() as usize;
                    let key_end = key_start
                        .checked_add(header_key_len as usize)
                        .ok_or(Error::CodecError)?;
                    if key_end > rec.len() {
                        return Err(Error::UnexpectedEOF);
                    }
                    rec_r.set_position(key_end as u64);
                    let header_key = decode_header_key_limited(
                        &rec[key_start..key_end],
                        &mut remaining_header_bytes,
                        max_decompressed_bytes,
                    )?;

                    let header_val_len = read_varint_i32(&mut rec_r)?;
                    let header_val = if header_val_len < 0 {
                        None
                    } else {
                        let val_start = rec_r.position() as usize;
                        let val_end = val_start
                            .checked_add(header_val_len as usize)
                            .ok_or(Error::CodecError)?;
                        if val_end > rec.len() {
                            return Err(Error::UnexpectedEOF);
                        }
                        rec_r.set_position(val_end as u64);
                        Some(Cow::Borrowed(&rec[val_start..val_end]))
                    };

                    hdrs.push(Header {
                        key: header_key,
                        value: header_val,
                    });
                }
                hdrs
            };

            if (rec_r.position() as usize) != rec.len() {
                return Err(Error::CodecError);
            }

            if keep_record {
                let timestamp = match timestamp_type {
                    TimestampType::LogAppendTime => max_timestamp,
                    TimestampType::CreateTime => base_timestamp.wrapping_add(timestamp_delta),
                };
                out.push(Message {
                    offset: abs_offset,
                    key,
                    value,
                    timestamp,
                    timestamp_type,
                    headers,
                });
            }
        }

        if (rr.position() as usize) != records_bytes.len() {
            return Err(Error::CodecError);
        }
    }

    Ok(DecodedRecordSet {
        messages: out,
        next_offset,
    })
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use super::{
        RecordInput, crc32c, decode_uncompressed_record_set,
        decode_uncompressed_record_set_with_next_offset,
        encode_kv_record_batch as encode_record_batch, write_varint_i32, write_varlong_i64,
    };
    #[cfg(any(
        feature = "gzip",
        feature = "snappy",
        feature = "lz4",
        feature = "zstd"
    ))]
    use super::{decompress_record_set, record_set_has_compressed_batches};
    use crate::Error;
    use crate::compression::Compression;
    use crate::utils::{Header, TimestampType};

    #[test]
    fn test_record_batch_roundtrip_single() {
        let batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::NONE).unwrap();
        let msgs = decode_uncompressed_record_set(&batch, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].offset, 0);
        assert_eq!(msgs[0].value, Some(b"hello".as_slice()));
    }

    #[test]
    fn test_decode_uncompressed_skips_control_batch() {
        let control_key = [0, 0, 0, 1]; // version 0, COMMIT marker
        let mut batch = encode_record_batch(
            &[(Some(control_key.as_slice()), Some(&[]))],
            Compression::NONE,
        )
        .unwrap();

        // RecordBatch layout: CRC starts at byte 17 and attributes at byte 21.
        // Set attributes bit 5 (isControlBatch), then update the CRC because it
        // covers the attributes and everything following them.
        let attributes = i16::from_be_bytes(batch[21..23].try_into().unwrap()) | 0x20;
        batch[21..23].copy_from_slice(&attributes.to_be_bytes());
        let crc = crc32c(&batch[21..]);
        batch[17..21].copy_from_slice(&crc.to_be_bytes());

        let decoded =
            decode_uncompressed_record_set_with_next_offset(&batch, 0, true, usize::MAX).unwrap();
        assert!(
            decoded.messages.is_empty(),
            "control records must not be exposed as application messages"
        );
        assert_eq!(decoded.next_offset, 1);
    }

    #[test]
    fn test_decode_uncompressed_tolerates_truncated_trailing_batch() {
        // Two complete batches concatenated form a valid record set.
        let first =
            encode_record_batch(&[(None, Some(b"first".as_slice()))], Compression::NONE).unwrap();
        let second =
            encode_record_batch(&[(None, Some(b"second".as_slice()))], Compression::NONE).unwrap();
        let mut full = first.clone();
        full.extend_from_slice(&second);

        // Sanity: the untruncated set decodes both records.
        let msgs = decode_uncompressed_record_set(&full, 0, true).unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].value, Some(b"first".as_slice()));
        assert_eq!(msgs[1].value, Some(b"second".as_slice()));

        // Cutting bytes off the tail leaves the second batch's 12-byte header
        // intact but makes its declared length overrun the buffer -- exactly
        // what the broker produces when it slices the log at the fetch-size
        // boundary. The complete first batch must still be delivered.
        let cut_in_body = &full[..full.len() - 3];
        let msgs = decode_uncompressed_record_set(cut_in_body, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, Some(b"first".as_slice()));

        // Fewer than a full batch header (12 bytes) of trailing data must also
        // be ignored rather than reported as a decode error.
        let mut short_tail = first.clone();
        short_tail.extend_from_slice(&[0xAA; 5]);
        let msgs = decode_uncompressed_record_set(&short_tail, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, Some(b"first".as_slice()));
    }

    #[cfg(any(
        feature = "gzip",
        feature = "snappy",
        feature = "lz4",
        feature = "zstd"
    ))]
    #[test]
    fn test_has_compressed_batches_tolerates_truncated_trailing_batch() {
        let first =
            encode_record_batch(&[(None, Some(b"first".as_slice()))], Compression::NONE).unwrap();
        let second =
            encode_record_batch(&[(None, Some(b"second".as_slice()))], Compression::NONE).unwrap();
        let mut full = first;
        full.extend_from_slice(&second);

        // A truncated trailing batch must not turn detection into an error.
        let cut = &full[..full.len() - 3];
        assert!(!record_set_has_compressed_batches(cut).unwrap());
    }

    #[cfg(feature = "gzip")]
    #[test]
    fn test_decompress_record_set_tolerates_truncation_gzip() {
        let first =
            encode_record_batch(&[(None, Some(b"first".as_slice()))], Compression::GZIP).unwrap();
        let second =
            encode_record_batch(&[(None, Some(b"second".as_slice()))], Compression::GZIP).unwrap();
        let mut full = first;
        full.extend_from_slice(&second);

        // The complete first batch is decompressed; the truncated tail is
        // dropped instead of failing the whole record set.
        let cut = &full[..full.len() - 3];
        let decompressed = decompress_record_set(cut, true, usize::MAX).unwrap();
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, Some(b"first".as_slice()));
    }

    #[cfg(feature = "snappy")]
    #[test]
    fn test_decompress_record_set_tolerates_truncation_snappy() {
        let first =
            encode_record_batch(&[(None, Some(b"first".as_slice()))], Compression::SNAPPY).unwrap();
        let second =
            encode_record_batch(&[(None, Some(b"second".as_slice()))], Compression::SNAPPY)
                .unwrap();
        let mut full = first;
        full.extend_from_slice(&second);

        let cut = &full[..full.len() - 3];
        let decompressed = decompress_record_set(cut, true, usize::MAX).unwrap();
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, Some(b"first".as_slice()));
    }

    #[cfg(feature = "gzip")]
    #[test]
    fn test_record_batch_roundtrip_gzip() {
        let batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::GZIP).unwrap();
        assert!(record_set_has_compressed_batches(&batch).unwrap());
        let decompressed = decompress_record_set(&batch, true, usize::MAX).unwrap();
        assert!(!record_set_has_compressed_batches(&decompressed).unwrap());
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, Some(b"hello".as_slice()));
    }

    #[cfg(feature = "snappy")]
    #[test]
    fn test_record_batch_roundtrip_snappy() {
        let batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::SNAPPY).unwrap();
        assert!(record_set_has_compressed_batches(&batch).unwrap());
        let decompressed = decompress_record_set(&batch, true, usize::MAX).unwrap();
        assert!(!record_set_has_compressed_batches(&decompressed).unwrap());
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, Some(b"hello".as_slice()));
    }

    #[cfg(feature = "gzip")]
    #[test]
    fn test_record_batch_gzip_respects_max_decompressed_bytes() {
        let batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::GZIP).unwrap();

        assert!(matches!(
            decompress_record_set(&batch, true, 1),
            Err(Error::DecompressionLimitExceeded { limit: 1 })
        ));
    }

    #[cfg(feature = "gzip")]
    #[test]
    fn test_record_batch_gzip_ignores_passthrough_batches_in_limit() {
        let compressed =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::GZIP).unwrap();
        let uncompressed =
            encode_record_batch(&[(None, Some(b"world".as_slice()))], Compression::NONE).unwrap();
        let compressed_only = decompress_record_set(&compressed, true, usize::MAX).unwrap();
        let limit = (0..=compressed_only.len())
            .find(|&limit| decompress_record_set(&compressed, true, limit).is_ok())
            .unwrap();
        let mut record_set = uncompressed;
        record_set.extend_from_slice(&compressed);

        let decompressed = decompress_record_set(&record_set, true, limit).unwrap();
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].value, Some(b"world".as_slice()));
        assert_eq!(msgs[1].value, Some(b"hello".as_slice()));
    }

    #[cfg(feature = "snappy")]
    #[test]
    fn test_record_batch_snappy_respects_max_decompressed_bytes() {
        let batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::SNAPPY).unwrap();

        assert!(matches!(
            decompress_record_set(&batch, true, 1),
            Err(Error::DecompressionLimitExceeded { limit: 1 })
        ));
    }

    #[cfg(feature = "snappy")]
    #[test]
    fn test_record_batch_snappy_ignores_passthrough_batches_in_limit() {
        let compressed =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::SNAPPY).unwrap();
        let uncompressed =
            encode_record_batch(&[(None, Some(b"world".as_slice()))], Compression::NONE).unwrap();
        let compressed_only = decompress_record_set(&compressed, true, usize::MAX).unwrap();
        let limit = (0..=compressed_only.len())
            .find(|&limit| decompress_record_set(&compressed, true, limit).is_ok())
            .unwrap();
        let mut record_set = uncompressed;
        record_set.extend_from_slice(&compressed);

        let decompressed = decompress_record_set(&record_set, true, limit).unwrap();
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].value, Some(b"world".as_slice()));
        assert_eq!(msgs[1].value, Some(b"hello".as_slice()));
    }

    /// librdkafka writes snappy records as one raw block, without the xerial framing.
    #[cfg(feature = "snappy")]
    #[test]
    fn test_decompress_record_set_accepts_raw_snappy_block() {
        let plain =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::NONE).unwrap();
        let records = &plain[61..];
        let raw = snap::raw::Encoder::new().compress_vec(records).unwrap();

        let mut batch = plain[..61].to_vec();
        batch.extend_from_slice(&raw);
        let batch_length = (batch.len() - 12) as i32;
        batch[8..12].copy_from_slice(&batch_length.to_be_bytes());
        batch[21..23].copy_from_slice(&(Compression::SNAPPY as i16).to_be_bytes());
        let crc = crc32c(&batch[21..]);
        batch[17..21].copy_from_slice(&crc.to_be_bytes());

        let decompressed = decompress_record_set(&batch, true, records.len()).unwrap();
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, Some(b"hello".as_slice()));

        let limit = records.len() - 1;
        assert!(matches!(
            decompress_record_set(&batch, true, limit),
            Err(Error::DecompressionLimitExceeded { limit: l }) if l == limit
        ));
    }

    #[test]
    fn test_decode_rejects_negative_last_offset_delta() {
        let mut batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::NONE).unwrap();
        batch[23..27].copy_from_slice(&(-1i32).to_be_bytes());
        let crc = crc32c(&batch[21..]);
        batch[17..21].copy_from_slice(&crc.to_be_bytes());

        assert!(matches!(
            decode_uncompressed_record_set(&batch, 0, true),
            Err(crate::Error::CodecError)
        ));
    }

    #[test]
    fn test_decode_rejects_offset_delta_after_last_offset_delta() {
        let mut batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::NONE).unwrap();
        // Record starts at 61: length, attributes, timestamp_delta, offset_delta.
        assert_eq!(batch[64], 0);
        batch[64] = 10; // zigzag varint for 5

        for (last_offset_delta, valid) in [(0i32, false), (4, false), (5, true), (9, true)] {
            batch[23..27].copy_from_slice(&last_offset_delta.to_be_bytes());
            let crc = crc32c(&batch[21..]);
            batch[17..21].copy_from_slice(&crc.to_be_bytes());

            let result = decode_uncompressed_record_set_with_next_offset(&batch, 0, true, 1024);
            if valid {
                // Compaction gaps are valid; next_offset still moves past the whole batch.
                let decoded = result.unwrap();
                assert_eq!(decoded.messages[0].offset, 5);
                assert_eq!(decoded.next_offset, i64::from(last_offset_delta) + 1);
            } else {
                assert!(
                    matches!(result, Err(crate::Error::CodecError)),
                    "last_offset_delta {last_offset_delta}: {:?}",
                    result.map(|d| d.next_offset)
                );
            }
        }
    }

    #[cfg(feature = "gzip")]
    #[test]
    fn test_decompress_record_set_enforces_remaining_budget_across_batches() {
        let payload = vec![b'x'; 200];
        let b1 =
            encode_record_batch(&[(None, Some(payload.as_slice()))], Compression::GZIP).unwrap();
        let b2 =
            encode_record_batch(&[(None, Some(payload.as_slice()))], Compression::GZIP).unwrap();
        let mut combined = b1;
        combined.extend_from_slice(&b2);

        // Enough for batch 1 (~210 bytes) but not both (~420 bytes).
        let err = decompress_record_set(&combined, true, 250).unwrap_err();
        assert!(matches!(
            err,
            Error::DecompressionLimitExceeded { limit: 250 }
        ));
    }

    #[test]
    fn test_record_batch_crc_mismatch_detected_when_validation_enabled() {
        let mut batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::NONE).unwrap();
        // Flip a bit in the CRC field (bytes 17..21 of RecordBatch).
        batch[17] ^= 0x01;

        assert!(matches!(
            decode_uncompressed_record_set(&batch, 0, true),
            Err(crate::Error::Kafka(crate::error::KafkaCode::CorruptMessage))
        ));

        // With CRC validation disabled, the payload still decodes cleanly.
        let msgs = decode_uncompressed_record_set(&batch, 0, false).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, Some(b"hello".as_slice()));
    }

    #[cfg(feature = "gzip")]
    #[test]
    fn test_compressed_record_batch_crc_mismatch_detected_when_validation_enabled() {
        let mut batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::GZIP).unwrap();
        batch[17] ^= 0x01;

        assert!(matches!(
            decompress_record_set(&batch, true, usize::MAX),
            Err(crate::Error::Kafka(crate::error::KafkaCode::CorruptMessage))
        ));

        let decompressed = decompress_record_set(&batch, false, usize::MAX).unwrap();
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, Some(b"hello".as_slice()));
    }

    #[cfg(feature = "lz4")]
    #[test]
    fn test_decompress_record_set_tolerates_truncation_lz4() {
        let first =
            encode_record_batch(&[(None, Some(b"first".as_slice()))], Compression::LZ4).unwrap();
        let second =
            encode_record_batch(&[(None, Some(b"second".as_slice()))], Compression::LZ4).unwrap();
        let mut full = first;
        full.extend_from_slice(&second);

        let cut = &full[..full.len() - 3];
        let decompressed = decompress_record_set(cut, true, usize::MAX).unwrap();
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, Some(b"first".as_slice()));
    }

    #[cfg(feature = "lz4")]
    #[test]
    fn test_record_batch_roundtrip_lz4() {
        let batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::LZ4).unwrap();
        assert!(record_set_has_compressed_batches(&batch).unwrap());
        let decompressed = decompress_record_set(&batch, true, usize::MAX).unwrap();
        assert!(!record_set_has_compressed_batches(&decompressed).unwrap());
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, Some(b"hello".as_slice()));
    }

    #[cfg(feature = "lz4")]
    #[test]
    fn test_record_batch_lz4_respects_max_decompressed_bytes() {
        let batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::LZ4).unwrap();

        assert!(matches!(
            decompress_record_set(&batch, true, 1),
            Err(Error::DecompressionLimitExceeded { limit: 1 })
        ));
    }

    #[cfg(feature = "lz4")]
    #[test]
    fn test_record_batch_lz4_ignores_passthrough_batches_in_limit() {
        let compressed =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::LZ4).unwrap();
        let uncompressed =
            encode_record_batch(&[(None, Some(b"world".as_slice()))], Compression::NONE).unwrap();
        let compressed_only = decompress_record_set(&compressed, true, usize::MAX).unwrap();
        let limit = (0..=compressed_only.len())
            .find(|&limit| decompress_record_set(&compressed, true, limit).is_ok())
            .unwrap();
        let mut record_set = uncompressed;
        record_set.extend_from_slice(&compressed);

        let decompressed = decompress_record_set(&record_set, true, limit).unwrap();
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].value, Some(b"world".as_slice()));
        assert_eq!(msgs[1].value, Some(b"hello".as_slice()));
    }

    #[cfg(feature = "lz4")]
    #[test]
    fn test_compressed_record_batch_crc_mismatch_lz4() {
        let mut batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::LZ4).unwrap();
        batch[17] ^= 0x01;

        assert!(matches!(
            decompress_record_set(&batch, true, usize::MAX),
            Err(crate::Error::Kafka(crate::error::KafkaCode::CorruptMessage))
        ));

        let decompressed = decompress_record_set(&batch, false, usize::MAX).unwrap();
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, Some(b"hello".as_slice()));
    }

    #[cfg(all(feature = "gzip", feature = "lz4"))]
    #[test]
    fn test_decompress_record_set_enforces_budget_across_mixed_codecs() {
        let payload = vec![b'x'; 200];
        let b1 =
            encode_record_batch(&[(None, Some(payload.as_slice()))], Compression::GZIP).unwrap();
        let b2 =
            encode_record_batch(&[(None, Some(payload.as_slice()))], Compression::LZ4).unwrap();
        let mut combined = b1;
        combined.extend_from_slice(&b2);

        let err = decompress_record_set(&combined, true, 250).unwrap_err();
        assert!(matches!(
            err,
            Error::DecompressionLimitExceeded { limit: 250 }
        ));
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_decompress_record_set_tolerates_truncation_zstd() {
        let first =
            encode_record_batch(&[(None, Some(b"first".as_slice()))], Compression::ZSTD).unwrap();
        let second =
            encode_record_batch(&[(None, Some(b"second".as_slice()))], Compression::ZSTD).unwrap();
        let mut full = first;
        full.extend_from_slice(&second);

        let cut = &full[..full.len() - 3];
        let decompressed = decompress_record_set(cut, true, usize::MAX).unwrap();
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, Some(b"first".as_slice()));
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_record_batch_roundtrip_zstd() {
        let batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::ZSTD).unwrap();
        assert!(record_set_has_compressed_batches(&batch).unwrap());
        let decompressed = decompress_record_set(&batch, true, usize::MAX).unwrap();
        assert!(!record_set_has_compressed_batches(&decompressed).unwrap());
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, Some(b"hello".as_slice()));
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_record_batch_zstd_respects_max_decompressed_bytes() {
        let batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::ZSTD).unwrap();

        assert!(matches!(
            decompress_record_set(&batch, true, 1),
            Err(Error::DecompressionLimitExceeded { limit: 1 })
        ));
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_record_batch_zstd_ignores_passthrough_batches_in_limit() {
        let compressed =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::ZSTD).unwrap();
        let uncompressed =
            encode_record_batch(&[(None, Some(b"world".as_slice()))], Compression::NONE).unwrap();
        let compressed_only = decompress_record_set(&compressed, true, usize::MAX).unwrap();
        let limit = (0..=compressed_only.len())
            .find(|&limit| decompress_record_set(&compressed, true, limit).is_ok())
            .unwrap();
        let mut record_set = uncompressed;
        record_set.extend_from_slice(&compressed);

        let decompressed = decompress_record_set(&record_set, true, limit).unwrap();
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].value, Some(b"world".as_slice()));
        assert_eq!(msgs[1].value, Some(b"hello".as_slice()));
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_compressed_record_batch_crc_mismatch_zstd() {
        let mut batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::ZSTD).unwrap();
        batch[17] ^= 0x01;

        assert!(matches!(
            decompress_record_set(&batch, true, usize::MAX),
            Err(crate::Error::Kafka(crate::error::KafkaCode::CorruptMessage))
        ));

        let decompressed = decompress_record_set(&batch, false, usize::MAX).unwrap();
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, Some(b"hello".as_slice()));
    }

    #[cfg(all(feature = "lz4", feature = "zstd"))]
    #[test]
    fn test_decompress_record_set_enforces_budget_across_lz4_and_zstd() {
        let payload = vec![b'x'; 200];
        let b1 =
            encode_record_batch(&[(None, Some(payload.as_slice()))], Compression::LZ4).unwrap();
        let b2 =
            encode_record_batch(&[(None, Some(payload.as_slice()))], Compression::ZSTD).unwrap();
        let mut combined = b1;
        combined.extend_from_slice(&b2);

        let err = decompress_record_set(&combined, true, 250).unwrap_err();
        assert!(matches!(
            err,
            Error::DecompressionLimitExceeded { limit: 250 }
        ));
    }

    #[test]
    fn test_record_batch_unknown_compression_returns_unsupported_compression() {
        let mut batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::NONE).unwrap();
        // Set compression codec bits (0..3) to 7 (reserved / unsupported).
        let attributes = (i16::from_be_bytes(batch[21..23].try_into().unwrap()) & !0x07) | 7;
        batch[21..23].copy_from_slice(&attributes.to_be_bytes());
        let crc = crc32c(&batch[21..]);
        batch[17..21].copy_from_slice(&crc.to_be_bytes());

        assert!(super::record_set_has_compressed_batches(&batch).unwrap());
        assert!(matches!(
            super::decompress_record_set(&batch, true, usize::MAX),
            Err(crate::Error::UnsupportedCompression)
        ));
    }

    /// Wraps raw encoded record bodies into a valid magic=2 RecordBatch with
    /// caller-chosen attributes, timestamps, and record count.
    fn wrap_raw_record_batch(
        attributes: i16,
        base_timestamp: i64,
        max_timestamp: i64,
        records_count: i32,
        records_payload: &[u8],
    ) -> Vec<u8> {
        let mut batch = Vec::new();
        batch.extend_from_slice(&0i64.to_be_bytes()); // base_offset
        let batch_len_pos = batch.len();
        batch.extend_from_slice(&0i32.to_be_bytes()); // batch_length placeholder
        batch.extend_from_slice(&(-1i32).to_be_bytes()); // partition_leader_epoch
        batch.push(2); // magic = 2
        let crc_pos = batch.len();
        batch.extend_from_slice(&0i32.to_be_bytes()); // crc placeholder
        batch.extend_from_slice(&attributes.to_be_bytes());
        batch.extend_from_slice(&records_count.saturating_sub(1).max(0).to_be_bytes());
        batch.extend_from_slice(&base_timestamp.to_be_bytes());
        batch.extend_from_slice(&max_timestamp.to_be_bytes());
        batch.extend_from_slice(&(-1i64).to_be_bytes()); // producer_id
        batch.extend_from_slice(&(-1i16).to_be_bytes()); // producer_epoch
        batch.extend_from_slice(&(-1i32).to_be_bytes()); // base_sequence
        batch.extend_from_slice(&records_count.to_be_bytes());
        batch.extend_from_slice(records_payload);

        let batch_length = i32::try_from(batch.len() - 12).unwrap();
        batch[batch_len_pos..batch_len_pos + 4].copy_from_slice(&batch_length.to_be_bytes());
        let crc = crc32c(&batch[crc_pos + 4..]);
        batch[crc_pos..crc_pos + 4].copy_from_slice(&(crc as i32).to_be_bytes());
        batch
    }

    fn encode_raw_record(body: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        write_varint_i32(i32::try_from(body.len()).unwrap(), &mut out);
        out.extend_from_slice(body);
        out
    }

    #[test]
    fn test_decode_distinguishes_null_and_empty_key_and_value() {
        let batch = encode_record_batch(
            &[
                (None, None),
                (None, Some(&[][..])),
                (Some(&[][..]), None),
                (Some(&[][..]), Some(&[][..])),
            ],
            Compression::NONE,
        )
        .unwrap();

        let msgs = decode_uncompressed_record_set(&batch, 0, true).unwrap();
        assert_eq!(msgs.len(), 4);
        assert_eq!((msgs[0].key, msgs[0].value), (None, None));
        assert_eq!((msgs[1].key, msgs[1].value), (None, Some(&[][..])));
        assert_eq!((msgs[2].key, msgs[2].value), (Some(&[][..]), None));
        assert_eq!((msgs[3].key, msgs[3].value), (Some(&[][..]), Some(&[][..])));
    }

    #[test]
    fn test_decode_treats_any_negative_key_value_or_header_value_len_as_none() {
        let mut body = Vec::new();
        body.push(0); // attributes
        write_varlong_i64(0, &mut body); // timestamp_delta
        write_varint_i32(0, &mut body); // offset_delta
        write_varint_i32(-5, &mut body); // negative key len -> None (matches Java)
        write_varint_i32(-5, &mut body); // negative value len -> None
        write_varint_i32(1, &mut body); // 1 header
        write_varint_i32(1, &mut body); // key len = 1
        body.push(b'k');
        write_varint_i32(-5, &mut body); // negative header value len -> None

        let rec = encode_raw_record(&body);
        let batch = wrap_raw_record_batch(0, 1_700_000_000_000, 1_700_000_000_000, 1, &rec);
        let msgs = decode_uncompressed_record_set(&batch, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].key, None);
        assert_eq!(msgs[0].value, None);
        assert_eq!(msgs[0].headers, vec![Header::null("k")]);
    }

    #[test]
    fn test_decode_headers_order_duplicates_null_vs_empty_and_lossy_utf8() {
        let mut body = Vec::new();
        body.push(0);
        write_varlong_i64(0, &mut body);
        write_varint_i32(0, &mut body);
        write_varint_i32(-1, &mut body); // null key
        write_varint_i32(2, &mut body);
        body.extend_from_slice(b"ok");
        write_varint_i32(5, &mut body); // 5 headers

        // 1. dup key = "dup", val = "one"
        write_varint_i32(3, &mut body);
        body.extend_from_slice(b"dup");
        write_varint_i32(3, &mut body);
        body.extend_from_slice(b"one");

        // 2. null value: key = "empty-vs-null", val = None
        write_varint_i32(13, &mut body);
        body.extend_from_slice(b"empty-vs-null");
        write_varint_i32(-1, &mut body);

        // 3. empty value: key = "empty-vs-null", val = Some(&[])
        write_varint_i32(13, &mut body);
        body.extend_from_slice(b"empty-vs-null");
        write_varint_i32(0, &mut body);

        // 4. duplicate key preserved in order: key = "dup", val = "two"
        write_varint_i32(3, &mut body);
        body.extend_from_slice(b"dup");
        write_varint_i32(3, &mut body);
        body.extend_from_slice(b"two");

        // 5. invalid UTF-8 key decoded lossily without poisoning the partition
        write_varint_i32(3, &mut body);
        body.extend_from_slice(&[b'a', 0xff, b'b']);
        write_varint_i32(1, &mut body);
        body.push(b'x');

        let rec = encode_raw_record(&body);
        let batch = wrap_raw_record_batch(0, 1_000, 1_000, 1, &rec);
        let msgs = decode_uncompressed_record_set(&batch, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        let hdrs = &msgs[0].headers;
        assert_eq!(hdrs.len(), 5);
        assert!(matches!(hdrs[0].key, Cow::Borrowed("dup")));
        assert_eq!(hdrs[0], Header::new("dup", b"one".as_slice()));
        assert_eq!(hdrs[1], Header::null("empty-vs-null"));
        assert_eq!(hdrs[2], Header::new("empty-vs-null", &[][..]));
        assert_ne!(hdrs[1], hdrs[2]);
        assert_eq!(hdrs[3], Header::new("dup", b"two".as_slice()));
        assert!(matches!(hdrs[4].key, Cow::Owned(_)));
        assert_eq!(hdrs[4].key.as_ref(), "a\u{FFFD}b");
        assert_eq!(hdrs[4].value.as_deref(), Some(b"x".as_slice()));
    }

    #[test]
    fn test_decode_rejects_malformed_headers_and_trailing_bytes() {
        // Negative headers_count -> CodecError.
        let mut body = Vec::new();
        body.push(0);
        write_varlong_i64(0, &mut body);
        write_varint_i32(0, &mut body);
        write_varint_i32(-1, &mut body);
        write_varint_i32(-1, &mut body);
        write_varint_i32(-1, &mut body); // headers_count = -1
        let batch = wrap_raw_record_batch(0, 0, 0, 1, &encode_raw_record(&body));
        assert!(matches!(
            decode_uncompressed_record_set(&batch, 0, true),
            Err(Error::CodecError)
        ));

        // Negative header_key_len -> CodecError.
        let mut body = Vec::new();
        body.push(0);
        write_varlong_i64(0, &mut body);
        write_varint_i32(0, &mut body);
        write_varint_i32(-1, &mut body);
        write_varint_i32(-1, &mut body);
        write_varint_i32(1, &mut body);
        write_varint_i32(-1, &mut body); // header_key_len = -1
        write_varint_i32(-1, &mut body);
        let batch = wrap_raw_record_batch(0, 0, 0, 1, &encode_raw_record(&body));
        assert!(matches!(
            decode_uncompressed_record_set(&batch, 0, true),
            Err(Error::CodecError)
        ));

        // Huge headers_count (i32::MAX) in a short record -> UnexpectedEOF, no OOM.
        let mut body = Vec::new();
        body.push(0);
        write_varlong_i64(0, &mut body);
        write_varint_i32(0, &mut body);
        write_varint_i32(-1, &mut body);
        write_varint_i32(-1, &mut body);
        write_varint_i32(i32::MAX, &mut body);
        let batch = wrap_raw_record_batch(0, 0, 0, 1, &encode_raw_record(&body));
        assert!(matches!(
            decode_uncompressed_record_set(&batch, 0, true),
            Err(Error::UnexpectedEOF)
        ));

        // Trailing bytes after a record -> CodecError.
        let mut body = Vec::new();
        body.push(0);
        write_varlong_i64(0, &mut body);
        write_varint_i32(0, &mut body);
        write_varint_i32(-1, &mut body);
        write_varint_i32(-1, &mut body);
        write_varint_i32(0, &mut body); // 0 headers
        body.push(0x42); // trailing garbage byte
        let batch = wrap_raw_record_batch(0, 0, 0, 1, &encode_raw_record(&body));
        assert!(matches!(
            decode_uncompressed_record_set(&batch, 0, true),
            Err(Error::CodecError)
        ));
    }

    #[test]
    fn test_decode_create_time_deltas_and_log_append_time() {
        let mut records_payload = Vec::new();
        for (offset_delta, ts_delta) in [(0, 0i64), (1, -250i64), (2, 500i64)] {
            let mut body = Vec::new();
            body.push(0);
            write_varlong_i64(ts_delta, &mut body);
            write_varint_i32(offset_delta, &mut body);
            write_varint_i32(-1, &mut body);
            write_varint_i32(1, &mut body);
            body.push(b'a' + offset_delta as u8);
            write_varint_i32(0, &mut body);
            records_payload.extend_from_slice(&encode_raw_record(&body));
        }

        // CreateTime: base_timestamp + timestamp_delta (including negative delta).
        let create_batch = wrap_raw_record_batch(0, 10_000, 10_500, 3, &records_payload);
        let msgs = decode_uncompressed_record_set(&create_batch, 0, true).unwrap();
        assert_eq!(msgs.len(), 3);
        assert_eq!(
            msgs.iter()
                .map(|m| (m.timestamp_type, m.timestamp))
                .collect::<Vec<_>>(),
            vec![
                (TimestampType::CreateTime, 10_000),
                (TimestampType::CreateTime, 9_750),
                (TimestampType::CreateTime, 10_500),
            ]
        );

        // LogAppendTime (attributes bit 0x08): every record gets max_timestamp.
        let append_batch = wrap_raw_record_batch(0x08, 10_000, 99_999, 3, &records_payload);
        let msgs = decode_uncompressed_record_set(&append_batch, 0, true).unwrap();
        assert_eq!(msgs.len(), 3);
        assert!(
            msgs.iter()
                .all(|m| m.timestamp_type == TimestampType::LogAppendTime && m.timestamp == 99_999)
        );
    }

    #[cfg(any(
        feature = "gzip",
        feature = "snappy",
        feature = "lz4",
        feature = "zstd"
    ))]
    #[test]
    fn test_log_append_time_attribute_survives_decompression() {
        let codecs = [
            #[cfg(feature = "gzip")]
            Compression::GZIP,
            #[cfg(feature = "snappy")]
            Compression::SNAPPY,
            #[cfg(feature = "lz4")]
            Compression::LZ4,
            #[cfg(feature = "zstd")]
            Compression::ZSTD,
        ];
        for codec in codecs {
            let mut batch =
                encode_record_batch(&[(None, Some(b"hello".as_slice()))], codec).unwrap();
            let attrs = i16::from_be_bytes([batch[21], batch[22]]) | 0x08;
            batch[21..23].copy_from_slice(&attrs.to_be_bytes());
            let crc = crc32c(&batch[21..]);
            batch[17..21].copy_from_slice(&crc.to_be_bytes());

            let decompressed = decompress_record_set(&batch, true, usize::MAX).unwrap();
            let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
            assert_eq!(msgs.len(), 1);
            assert_eq!(msgs[0].timestamp_type, TimestampType::LogAppendTime);
            assert_eq!(msgs[0].value, Some(b"hello".as_slice()));
        }
    }

    #[test]
    fn test_encode_record_batch_headers_and_timestamps_roundtrip() {
        let h1 = [
            Header::new("dup", b"first".as_slice()),
            Header::null("nullable"),
            Header::new("empty", &[][..]),
            Header::new("dup", b"second".as_slice()),
        ];
        let h2 = [Header::new("trace-id", b"abc-123".as_slice())];

        let batch = super::encode_record_batch(
            &[
                RecordInput {
                    key: Some(b"k0".as_slice()),
                    value: Some(b"v0".as_slice()),
                    timestamp: Some(10_000),
                    headers: &h1,
                },
                RecordInput {
                    key: None,
                    value: None, // tombstone with earlier timestamp (negative delta!)
                    timestamp: Some(9_500),
                    headers: &h2,
                },
                RecordInput {
                    key: Some(&[][..]),
                    value: Some(&[][..]),
                    timestamp: Some(12_000),
                    headers: &[],
                },
            ],
            Compression::NONE,
        )
        .unwrap();

        // RecordBatch layout: BaseTimestamp at bytes 27..35, MaxTimestamp at bytes 35..43.
        let base_ts = i64::from_be_bytes(batch[27..35].try_into().unwrap());
        let max_ts = i64::from_be_bytes(batch[35..43].try_into().unwrap());
        assert_eq!(base_ts, 10_000);
        assert_eq!(max_ts, 12_000);

        let msgs = decode_uncompressed_record_set(&batch, 0, true).unwrap();
        assert_eq!(msgs.len(), 3);

        assert_eq!(msgs[0].key, Some(b"k0".as_slice()));
        assert_eq!(msgs[0].value, Some(b"v0".as_slice()));
        assert_eq!(msgs[0].timestamp, 10_000);
        assert_eq!(msgs[0].timestamp_type, TimestampType::CreateTime);
        assert_eq!(msgs[0].headers, h1);

        assert_eq!(msgs[1].key, None);
        assert_eq!(msgs[1].value, None);
        assert_eq!(msgs[1].timestamp, 9_500);
        assert_eq!(msgs[1].timestamp_type, TimestampType::CreateTime);
        assert_eq!(msgs[1].headers, h2);

        assert_eq!(msgs[2].key, Some(&[][..]));
        assert_eq!(msgs[2].value, Some(&[][..]));
        assert_eq!(msgs[2].timestamp, 12_000);
        assert_eq!(msgs[2].timestamp_type, TimestampType::CreateTime);
        assert_eq!(msgs[2].headers, []);
    }

    #[test]
    fn test_encode_record_batch_rejects_negative_timestamp() {
        let err = super::encode_record_batch(
            &[RecordInput {
                key: None,
                value: Some(b"bad".as_slice()),
                timestamp: Some(-1),
                headers: &[],
            }],
            Compression::NONE,
        )
        .unwrap_err();
        assert!(matches!(
            err,
            Error::Kafka(crate::error::KafkaCode::InvalidTimestamp)
        ));
    }

    #[cfg(feature = "lz4")]
    #[test]
    fn test_decode_kafka_440_java_lz4_record_batch_golden() {
        // Real RecordBatch captured verbatim from Apache Kafka 4.4.0's
        // `kafka-console-producer.sh --compression-codec lz4` with headers.
        const JAVA_LZ4_BATCH: &[u8] = &[
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x88, 0x00, 0x00,
            0x00, 0x00, 0x02, 0x6d, 0x3d, 0x3e, 0x37, 0x00, 0x03, 0x00, 0x00, 0x00, 0x01, 0x00,
            0x00, 0x01, 0xa2, 0x93, 0xb6, 0x0f, 0x42, 0x00, 0x00, 0x01, 0xa2, 0x93, 0xb6, 0x0f,
            0x82, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x02, 0x04, 0x22, 0x4d, 0x18, 0x60, 0x40, 0x82, 0x48, 0x00,
            0x00, 0x00, 0xf2, 0x00, 0x58, 0x00, 0x00, 0x00, 0x14, 0x6a, 0x61, 0x76, 0x61, 0x2d,
            0x6b, 0x65, 0x79, 0x2d, 0x31, 0x0b, 0x00, 0xf1, 0x03, 0x76, 0x61, 0x6c, 0x2d, 0x31,
            0x06, 0x04, 0x68, 0x31, 0x04, 0x76, 0x31, 0x04, 0x68, 0x32, 0x04, 0x76, 0x32, 0x0c,
            0x00, 0x62, 0x33, 0x48, 0x00, 0x80, 0x01, 0x02, 0x23, 0x00, 0x00, 0x2e, 0x00, 0x12,
            0x32, 0x0b, 0x00, 0x00, 0x2e, 0x00, 0xb0, 0x32, 0x02, 0x0e, 0x65, 0x6d, 0x70, 0x74,
            0x79, 0x2d, 0x68, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        assert!(record_set_has_compressed_batches(JAVA_LZ4_BATCH).unwrap());
        let decompressed = decompress_record_set(JAVA_LZ4_BATCH, true, usize::MAX).unwrap();
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].key, Some(b"java-key-1".as_slice()));
        assert_eq!(msgs[0].value, Some(b"java-val-1".as_slice()));
        assert_eq!(msgs[0].timestamp, 0x01a2_93b6_0f42);
        assert_eq!(msgs[0].timestamp_type, TimestampType::CreateTime);
        assert_eq!(
            msgs[0].headers,
            vec![
                Header::new("h1", b"v1".as_slice()),
                Header::new("h2", b"v2".as_slice()),
                Header::new("h1", b"v3".as_slice()),
            ]
        );
        assert_eq!(msgs[1].key, Some(b"java-key-2".as_slice()));
        assert_eq!(msgs[1].value, Some(b"java-val-2".as_slice()));
        assert_eq!(msgs[1].timestamp, 0x01a2_93b6_0f82);
        assert_eq!(msgs[1].headers, vec![Header::new("empty-h", &[][..])]);
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_decode_kafka_440_java_zstd_record_batch_golden() {
        // Real RecordBatch captured verbatim from Apache Kafka 4.4.0's
        // `kafka-console-producer.sh --compression-codec zstd` with headers.
        const JAVA_ZSTD_BATCH: &[u8] = &[
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x7e, 0x00, 0x00,
            0x00, 0x00, 0x02, 0x2d, 0x3a, 0x6c, 0x5f, 0x00, 0x04, 0x00, 0x00, 0x00, 0x01, 0x00,
            0x00, 0x01, 0xa2, 0x93, 0xb6, 0x15, 0x50, 0x00, 0x00, 0x01, 0xa2, 0x93, 0xb6, 0x15,
            0x9a, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x02, 0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x58, 0x0c, 0x02, 0x00,
            0x34, 0x03, 0x58, 0x00, 0x00, 0x00, 0x14, 0x6a, 0x61, 0x76, 0x61, 0x2d, 0x6b, 0x65,
            0x79, 0x2d, 0x31, 0x76, 0x61, 0x6c, 0x2d, 0x31, 0x06, 0x04, 0x68, 0x31, 0x04, 0x76,
            0x31, 0x04, 0x68, 0x32, 0x04, 0x76, 0x32, 0x33, 0x48, 0x00, 0x94, 0x01, 0x02, 0x32,
            0x32, 0x02, 0x0e, 0x65, 0x6d, 0x70, 0x74, 0x79, 0x2d, 0x68, 0x00, 0x04, 0x00, 0x60,
            0x8b, 0xa8, 0xb6, 0x78, 0x69, 0xa1, 0xb1, 0x52, 0x07, 0x01, 0x00, 0x00,
        ];
        assert!(record_set_has_compressed_batches(JAVA_ZSTD_BATCH).unwrap());
        let decompressed = decompress_record_set(JAVA_ZSTD_BATCH, true, usize::MAX).unwrap();
        let msgs = decode_uncompressed_record_set(&decompressed, 0, true).unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].key, Some(b"java-key-1".as_slice()));
        assert_eq!(msgs[0].value, Some(b"java-val-1".as_slice()));
        assert_eq!(msgs[0].timestamp, 0x01a2_93b6_1550);
        assert_eq!(msgs[0].timestamp_type, TimestampType::CreateTime);
        assert_eq!(
            msgs[0].headers,
            vec![
                Header::new("h1", b"v1".as_slice()),
                Header::new("h2", b"v2".as_slice()),
                Header::new("h1", b"v3".as_slice()),
            ]
        );
        assert_eq!(msgs[1].key, Some(b"java-key-2".as_slice()));
        assert_eq!(msgs[1].value, Some(b"java-val-2".as_slice()));
        assert_eq!(msgs[1].timestamp, 0x01a2_93b6_159a);
        assert_eq!(msgs[1].headers, vec![Header::new("empty-h", &[][..])]);
    }

    #[test]
    fn test_decode_rejects_trailing_bytes_after_declared_record_count() {
        let mut records_payload = Vec::new();
        for offset_delta in [0, 1] {
            let mut body = Vec::new();
            body.push(0);
            write_varlong_i64(0, &mut body);
            write_varint_i32(offset_delta, &mut body);
            write_varint_i32(-1, &mut body);
            write_varint_i32(1, &mut body);
            body.push(b'x');
            write_varint_i32(0, &mut body);
            records_payload.extend_from_slice(&encode_raw_record(&body));
        }

        // Declared records_count = 1 even though 2 records exist in records_bytes.
        let batch = wrap_raw_record_batch(0, 1_000, 1_000, 1, &records_payload);
        assert!(matches!(
            decode_uncompressed_record_set(&batch, 0, true),
            Err(Error::CodecError)
        ));

        // 1 record plus 3 stray trailing bytes at end of batch.
        let mut one_with_garbage = encode_raw_record(&{
            let mut body = Vec::new();
            body.push(0);
            write_varlong_i64(0, &mut body);
            write_varint_i32(0, &mut body);
            write_varint_i32(-1, &mut body);
            write_varint_i32(-1, &mut body);
            write_varint_i32(0, &mut body);
            body
        });
        one_with_garbage.extend_from_slice(&[0x01, 0x02, 0x03]);
        let batch = wrap_raw_record_batch(0, 1_000, 1_000, 1, &one_with_garbage);
        assert!(matches!(
            decode_uncompressed_record_set(&batch, 0, true),
            Err(Error::CodecError)
        ));
    }

    #[test]
    fn test_decode_enforces_header_materialization_budget_and_skips_filtered_offsets() {
        // 30,000 empty-key/null-value headers occupy only ~60 KiB on the wire
        // (2 bytes each: 0x00 key_len, 0x01 zigzag(-1) value_len), but would
        // materialize 30,000 `Header` structs in memory.
        let header_count = 30_000usize;
        let mut body = Vec::new();
        body.push(0);
        write_varlong_i64(0, &mut body);
        write_varint_i32(0, &mut body);
        write_varint_i32(-1, &mut body);
        write_varint_i32(-1, &mut body);
        write_varint_i32(i32::try_from(header_count).unwrap(), &mut body);
        for _ in 0..header_count {
            write_varint_i32(0, &mut body);
            write_varint_i32(-1, &mut body);
        }
        let rec = encode_raw_record(&body);
        let batch = wrap_raw_record_batch(0, 1_000, 1_000, 1, &rec);

        // Derive the threshold from `size_of::<Header>()` so the test is portable
        // across 32-bit and 64-bit targets.
        let exact_bytes = header_count * std::mem::size_of::<Header<'_>>();
        let too_small = exact_bytes - 1;
        assert!(matches!(
            decode_uncompressed_record_set_with_next_offset(&batch, 0, true, too_small),
            Err(Error::DecompressionLimitExceeded { limit }) if limit == too_small
        ));

        // Exact budget succeeds.
        let decoded =
            decode_uncompressed_record_set_with_next_offset(&batch, 0, true, exact_bytes).unwrap();
        assert_eq!(decoded.messages.len(), 1);
        assert_eq!(decoded.messages[0].headers.len(), header_count);

        // When req_offset filters out offset 0, headers are validated on the wire
        // without materializing them, so a tiny budget succeeds.
        let decoded = decode_uncompressed_record_set_with_next_offset(&batch, 1, true, 64).unwrap();
        assert!(decoded.messages.is_empty());
        assert_eq!(decoded.next_offset, 1);
    }

    #[test]
    fn test_decode_charges_invalid_utf8_header_keys_against_budget_and_skips_filtered_offsets() {
        // One 4,096-byte invalid UTF-8 key expands to 4,096 * 3 = 12,288 UTF-8 bytes
        // of U+FFFD replacement characters plus one `Header` struct.
        let invalid_key = vec![0xffu8; 4096];
        let mut body = Vec::new();
        body.push(0);
        write_varlong_i64(0, &mut body);
        write_varint_i32(0, &mut body);
        write_varint_i32(-1, &mut body);
        write_varint_i32(-1, &mut body);
        write_varint_i32(1, &mut body);
        write_varint_i32(i32::try_from(invalid_key.len()).unwrap(), &mut body);
        body.extend_from_slice(&invalid_key);
        write_varint_i32(-1, &mut body);
        let rec = encode_raw_record(&body);
        let batch = wrap_raw_record_batch(0, 1_000, 1_000, 1, &rec);

        // Under an 8 KiB budget, the 12,288-byte lossy string is rejected before allocation.
        assert!(matches!(
            decode_uncompressed_record_set_with_next_offset(&batch, 0, true, 8 * 1024),
            Err(Error::DecompressionLimitExceeded { limit: 8192 })
        ));

        // Exact budget (1 Header struct + 12,288 UTF-8 bytes) succeeds without over-allocation;
        // 1 byte less fails.
        let single_cost = std::mem::size_of::<Header<'_>>() + 4096 * 3;
        assert!(matches!(
            decode_uncompressed_record_set_with_next_offset(&batch, 0, true, single_cost - 1),
            Err(Error::DecompressionLimitExceeded { limit }) if limit == single_cost - 1
        ));
        let decoded =
            decode_uncompressed_record_set_with_next_offset(&batch, 0, true, single_cost).unwrap();
        assert_eq!(decoded.messages.len(), 1);
        assert_eq!(decoded.messages[0].headers[0].key.len(), 4096 * 3);

        // Cumulative across two records: budget enough for 1 record fails on the 2nd.
        let mut body2 = Vec::new();
        body2.push(0);
        write_varlong_i64(0, &mut body2);
        write_varint_i32(1, &mut body2);
        write_varint_i32(-1, &mut body2);
        write_varint_i32(-1, &mut body2);
        write_varint_i32(1, &mut body2);
        write_varint_i32(i32::try_from(invalid_key.len()).unwrap(), &mut body2);
        body2.extend_from_slice(&invalid_key);
        write_varint_i32(-1, &mut body2);
        let mut two_recs = rec;
        two_recs.extend_from_slice(&encode_raw_record(&body2));
        let two_batch = wrap_raw_record_batch(0, 1_000, 1_000, 2, &two_recs);

        let two_cost = single_cost * 2;
        assert!(matches!(
            decode_uncompressed_record_set_with_next_offset(&two_batch, 0, true, two_cost - 1),
            Err(Error::DecompressionLimitExceeded { limit }) if limit == two_cost - 1
        ));

        // When req_offset=1 skips record 0, only record 1's invalid UTF-8 key is charged,
        // so `single_cost` suffices.
        let filtered =
            decode_uncompressed_record_set_with_next_offset(&two_batch, 1, true, single_cost)
                .unwrap();
        assert_eq!(filtered.messages.len(), 1);
        assert_eq!(filtered.messages[0].offset, 1);
        assert_eq!(filtered.messages[0].headers[0].key.len(), 4096 * 3);
    }

    #[test]
    fn test_varint_and_varlong_boundaries_and_overflow_rejection() {
        use std::io::Cursor;

        use super::{read_varint_i32, read_varlong_i64};

        for v in [0i32, 1, -1, 63, -64, 64, -65, i32::MAX, i32::MIN] {
            let mut buf = Vec::new();
            write_varint_i32(v, &mut buf);
            assert!(buf.len() <= 5);
            let mut r = Cursor::new(buf.as_slice());
            assert_eq!(read_varint_i32(&mut r).unwrap(), v);
        }

        for v in [0i64, 1, -1, 63, -64, i64::MAX, i64::MIN] {
            let mut buf = Vec::new();
            write_varlong_i64(v, &mut buf);
            assert!(buf.len() <= 10);
            let mut r = Cursor::new(buf.as_slice());
            assert_eq!(read_varlong_i64(&mut r).unwrap(), v);
        }

        // Overlong (> 5 bytes) and overflowing 5th-byte varint32 must fail.
        for bad_i32 in [
            [0x80, 0x80, 0x80, 0x80, 0x80, 0x00].as_slice(),
            [0x80, 0x80, 0x80, 0x80, 0x10].as_slice(),
            [0xff, 0xff, 0xff, 0xff, 0x7f].as_slice(),
        ] {
            let mut r = Cursor::new(bad_i32);
            assert!(
                matches!(read_varint_i32(&mut r), Err(Error::CodecError)),
                "invalid i32 varint {bad_i32:02x?} must fail"
            );
        }

        // Overflowing 10th-byte varlong64 (value >= 2^64 or continuation bit set) must fail.
        for bad_i64 in [
            [0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02].as_slice(),
            [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f].as_slice(),
            [
                0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00,
            ]
            .as_slice(),
        ] {
            let mut r = Cursor::new(bad_i64);
            assert!(
                matches!(read_varlong_i64(&mut r), Err(Error::CodecError)),
                "invalid i64 varlong {bad_i64:02x?} must fail"
            );
        }

        // Truncated varint/varlong returns UnexpectedEOF.
        assert!(matches!(
            read_varint_i32(&mut Cursor::new([0x80u8].as_slice())),
            Err(Error::UnexpectedEOF)
        ));
        assert!(matches!(
            read_varlong_i64(&mut Cursor::new([0x80u8].as_slice())),
            Err(Error::UnexpectedEOF)
        ));
    }

    #[test]
    fn test_decode_rejects_negative_base_offset_negative_offset_delta_and_bad_magic() {
        // Negative base_offset.
        let mut neg_base =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::NONE).unwrap();
        neg_base[0..8].copy_from_slice(&(-1i64).to_be_bytes());
        assert!(matches!(
            decode_uncompressed_record_set(&neg_base, 0, true),
            Err(Error::CodecError)
        ));

        // Negative offset_delta inside a record.
        let mut body = Vec::new();
        body.push(0); // attributes
        write_varlong_i64(0, &mut body); // timestamp_delta
        write_varint_i32(-1, &mut body); // invalid negative offset_delta
        write_varint_i32(-1, &mut body); // key = null
        write_varint_i32(-1, &mut body); // value = null
        write_varint_i32(0, &mut body); // headers = 0
        let rec = encode_raw_record(&body);
        let neg_delta_batch = wrap_raw_record_batch(0, 1_000, 1_000, 1, &rec);
        assert!(matches!(
            decode_uncompressed_record_set(&neg_delta_batch, 0, true),
            Err(Error::CodecError)
        ));

        // Unsupported magic bytes (0, 1, 3) return UnsupportedProtocol everywhere.
        for bad_magic in [0u8, 1, 3] {
            let mut batch =
                encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::NONE)
                    .unwrap();
            batch[16] = bad_magic;
            assert!(matches!(
                super::record_set_has_compressed_batches(&batch),
                Err(Error::UnsupportedProtocol)
            ));
            assert!(matches!(
                super::decompress_record_set(&batch, true, usize::MAX),
                Err(Error::UnsupportedProtocol)
            ));
            assert!(matches!(
                decode_uncompressed_record_set(&batch, 0, true),
                Err(Error::UnsupportedProtocol)
            ));
        }
    }

    #[cfg(feature = "snappy")]
    #[test]
    fn test_record_batch_snappy_crc_mismatch_respects_validate_crc() {
        let mut batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::SNAPPY).unwrap();
        batch[17] ^= 0x01;

        assert!(matches!(
            decompress_record_set(&batch, true, usize::MAX),
            Err(Error::Kafka(crate::error::KafkaCode::CorruptMessage))
        ));

        let decompressed = decompress_record_set(&batch, false, usize::MAX).unwrap();
        let msgs = decode_uncompressed_record_set(&decompressed, 0, false).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, Some(b"hello".as_slice()));
    }
}
