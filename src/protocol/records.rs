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

const RECORD_BATCH_MAGIC: i8 = 2;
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

fn now_millis() -> Result<i64> {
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
        x |= u64::from(b & 0x7f) << shift;
        if (b & 0x80) == 0 {
            return Ok(x);
        }
        shift += 7;
    }
    Err(Error::CodecError)
}

fn read_varint_i32<R: Read>(r: &mut R) -> Result<i32> {
    let u = read_uvarint(r)?;
    if u > u64::from(u32::MAX) {
        return Err(Error::CodecError);
    }
    Ok(zigzag_decode_i32(u as u32))
}

fn read_varlong_i64<R: Read>(r: &mut R) -> Result<i64> {
    let u = read_uvarint(r)?;
    Ok(zigzag_decode_i64(u))
}

fn encode_record(
    key: Option<&[u8]>,
    value: Option<&[u8]>,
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

    // headers (we emit none)
    write_varint_i32(0, &mut body);

    let body_len = i32::try_from(body.len()).map_err(|_| Error::CodecError)?;
    write_varint_i32(body_len, out);
    out.extend_from_slice(&body);
    Ok(())
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct RecordInput<'a> {
    pub key: Option<&'a [u8]>,
    pub value: Option<&'a [u8]>,
}

/// Encodes a RecordBatch (magic=2) containing one record per provided input.
///
/// The returned bytes are the raw RecordBatch bytes (i.e., without the
/// surrounding Kafka `BYTES` length prefix used in requests).
pub(crate) fn encode_record_batch(
    messages: &[RecordInput<'_>],
    compression: Compression,
) -> Result<Vec<u8>> {
    encode_record_batch_with_timestamp_attr(messages, compression, 0)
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
        .map(|&(key, value)| RecordInput { key, value })
        .collect();
    encode_record_batch(&inputs, compression)
}

#[cfg_attr(not(any(test, feature = "producer_timestamp")), allow(dead_code))]
pub(crate) fn encode_record_batch_with_timestamp_attr(
    messages: &[RecordInput<'_>],
    compression: Compression,
    timestamp_attr: i16,
) -> Result<Vec<u8>> {
    let ts = now_millis()?;
    let mut records = Vec::new();
    for (idx, rec) in messages.iter().enumerate() {
        let offset_delta = i32::try_from(idx).map_err(|_| Error::CodecError)?;
        encode_record(rec.key, rec.value, offset_delta, 0, &mut records)?;
    }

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
    let attributes = compression_attr | (timestamp_attr & 0x08);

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

    // Attributes (compression + CreateTime)
    batch.extend_from_slice(&attributes.to_be_bytes());

    // LastOffsetDelta
    let last_offset_delta = i32::try_from(messages.len().saturating_sub(1)).unwrap_or(0);
    batch.extend_from_slice(&last_offset_delta.to_be_bytes());

    // BaseTimestamp / MaxTimestamp
    batch.extend_from_slice(&ts.to_be_bytes());
    batch.extend_from_slice(&ts.to_be_bytes());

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
        let _base_offset = r.read_i64::<BigEndian>().map_err(|e| {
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

        if batch_length < 0 {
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

#[cfg(all(
    test,
    any(
        feature = "gzip",
        feature = "snappy",
        feature = "lz4",
        feature = "zstd"
    )
))]
pub(crate) fn decompress_record_set(
    record_set: &[u8],
    validate_crc: bool,
    max_decompressed_bytes: usize,
) -> Result<Vec<u8>> {
    let mut remaining_budget = max_decompressed_bytes;
    decompress_record_set_with_budget(
        record_set,
        validate_crc,
        max_decompressed_bytes,
        &mut remaining_budget,
    )
}

pub(crate) fn decompress_record_set_with_budget(
    record_set: &[u8],
    validate_crc: bool,
    max_decompressed_bytes: usize,
    remaining_budget: &mut usize,
) -> Result<Vec<u8>> {
    #[cfg(not(any(
        feature = "gzip",
        feature = "snappy",
        feature = "lz4",
        feature = "zstd"
    )))]
    let _ = (max_decompressed_bytes, remaining_budget);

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

        if batch_length < 0 {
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
            let batch_budget = *remaining_budget;
            let map_limit = |err| match err {
                Error::DecompressionLimitExceeded { .. } => Error::DecompressionLimitExceeded {
                    limit: max_decompressed_bytes,
                },
                other => other,
            };
            let records: Vec<u8> = match compression {
                #[cfg(feature = "gzip")]
                1 => gzip::uncompress_limited(Cursor::new(records_bytes), batch_budget)
                    .map_err(map_limit)?,
                #[cfg(feature = "snappy")]
                2 => snappy::uncompress_xerial_limited(records_bytes, batch_budget)
                    .map_err(map_limit)?,
                #[cfg(feature = "lz4")]
                3 => lz4::uncompress_limited(Cursor::new(records_bytes), batch_budget)
                    .map_err(map_limit)?,
                #[cfg(feature = "zstd")]
                4 => zstd::uncompress_limited(Cursor::new(records_bytes), batch_budget)
                    .map_err(map_limit)?,
                _ => return Err(Error::UnsupportedCompression),
            };
            *remaining_budget = remaining_budget.checked_sub(records.len()).ok_or(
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
            continue;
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
fn decode_uncompressed_record_set(
    record_set: &[u8],
    req_offset: i64,
    validate_crc: bool,
) -> Result<Vec<Message<'_>>> {
    Ok(
        decode_uncompressed_record_set_with_next_offset(record_set, req_offset, validate_crc)?
            .messages,
    )
}

pub(crate) fn decode_uncompressed_record_set_with_next_offset(
    record_set: &[u8],
    req_offset: i64,
    validate_crc: bool,
) -> Result<DecodedRecordSet<'_>> {
    let mut r = Cursor::new(record_set);
    let mut out = Vec::new();
    let mut next_offset = req_offset;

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

        if batch_length < 0 {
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

        let last_offset_delta = br
            .read_i32::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        if last_offset_delta < 0 {
            return Err(Error::CodecError);
        }
        let _base_timestamp = br
            .read_i64::<BigEndian>()
            .map_err(|_| Error::UnexpectedEOF)?;
        let _max_timestamp = br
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
            let _timestamp_delta = read_varlong_i64(&mut rec_r)?;
            let offset_delta = read_varint_i32(&mut rec_r)?;

            let key_len = read_varint_i32(&mut rec_r)?;
            let key = if key_len < 0 {
                &[][..]
            } else {
                let key_len = key_len as usize;
                let key_start = rec_r.position() as usize;
                let key_end = key_start.checked_add(key_len).ok_or(Error::CodecError)?;
                if key_end > rec.len() {
                    return Err(Error::UnexpectedEOF);
                }
                rec_r.set_position(key_end as u64);
                &rec[key_start..key_end]
            };

            let value_len = read_varint_i32(&mut rec_r)?;
            let value = if value_len < 0 {
                &[][..]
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
                &rec[value_start..value_end]
            };

            let headers_count = read_varint_i32(&mut rec_r)?;
            if headers_count < 0 {
                return Err(Error::CodecError);
            }
            if headers_count > 0 {
                // We don't support headers yet; skip by decoding them.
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

                    let header_val_len = read_varint_i32(&mut rec_r)?;
                    if header_val_len >= 0 {
                        let val_start = rec_r.position() as usize;
                        let val_end = val_start
                            .checked_add(header_val_len as usize)
                            .ok_or(Error::CodecError)?;
                        if val_end > rec.len() {
                            return Err(Error::UnexpectedEOF);
                        }
                        rec_r.set_position(val_end as u64);
                    }
                }
            }

            let abs_offset = base_offset
                .checked_add(i64::from(offset_delta))
                .ok_or(Error::CodecError)?;
            let record_next_offset = abs_offset.checked_add(1).ok_or(Error::CodecError)?;
            next_offset = next_offset.max(record_next_offset);
            if abs_offset >= req_offset {
                out.push(Message {
                    offset: abs_offset,
                    key,
                    value,
                });
            }
        }
    }

    Ok(DecodedRecordSet {
        messages: out,
        next_offset,
    })
}

#[cfg(test)]
mod tests {
    use super::{
        RecordInput, crc32c, decode_uncompressed_record_set,
        decode_uncompressed_record_set_with_next_offset,
        encode_kv_record_batch as encode_record_batch,
    };
    #[cfg(any(
        feature = "gzip",
        feature = "snappy",
        feature = "lz4",
        feature = "zstd"
    ))]
    use super::{decompress_record_set, record_set_has_compressed_batches};
    #[cfg(any(
        feature = "gzip",
        feature = "snappy",
        feature = "lz4",
        feature = "zstd"
    ))]
    use crate::Error;
    use crate::compression::Compression;

    #[test]
    fn test_record_batch_roundtrip_single() {
        let batch =
            encode_record_batch(&[(None, Some(b"hello".as_slice()))], Compression::NONE).unwrap();
        let msgs = decode_uncompressed_record_set(&batch, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].offset, 0);
        assert_eq!(msgs[0].value, b"hello");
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

        let decoded = decode_uncompressed_record_set_with_next_offset(&batch, 0, true).unwrap();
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
        assert_eq!(msgs[0].value, b"first");
        assert_eq!(msgs[1].value, b"second");

        // Cutting bytes off the tail leaves the second batch's 12-byte header
        // intact but makes its declared length overrun the buffer -- exactly
        // what the broker produces when it slices the log at the fetch-size
        // boundary. The complete first batch must still be delivered.
        let cut_in_body = &full[..full.len() - 3];
        let msgs = decode_uncompressed_record_set(cut_in_body, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, b"first");

        // Fewer than a full batch header (12 bytes) of trailing data must also
        // be ignored rather than reported as a decode error.
        let mut short_tail = first.clone();
        short_tail.extend_from_slice(&[0xAA; 5]);
        let msgs = decode_uncompressed_record_set(&short_tail, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, b"first");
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
        assert_eq!(msgs[0].value, b"first");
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
        assert_eq!(msgs[0].value, b"first");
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
        assert_eq!(msgs[0].value, b"hello");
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
        assert_eq!(msgs[0].value, b"hello");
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
        assert_eq!(msgs[0].value, b"world");
        assert_eq!(msgs[1].value, b"hello");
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
        assert_eq!(msgs[0].value, b"world");
        assert_eq!(msgs[1].value, b"hello");
    }

    #[test]
    fn test_encode_record_batch_sets_log_append_time_attribute_bit() {
        let batch = super::encode_record_batch_with_timestamp_attr(
            &[RecordInput {
                key: None,
                value: Some(b"hello".as_slice()),
            }],
            Compression::NONE,
            8,
        )
        .unwrap();
        let attrs = i16::from_be_bytes([batch[21], batch[22]]);
        assert_eq!(attrs & 0x08, 0x08);
        let msgs = decode_uncompressed_record_set(&batch, 0, true).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].value, b"hello");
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
        assert_eq!(msgs[0].value, b"hello");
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
        assert_eq!(msgs[0].value, b"hello");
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
        assert_eq!(msgs[0].value, b"first");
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
        assert_eq!(msgs[0].value, b"hello");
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
        assert_eq!(msgs[0].value, b"world");
        assert_eq!(msgs[1].value, b"hello");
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
        assert_eq!(msgs[0].value, b"hello");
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
        assert_eq!(msgs[0].value, b"first");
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
        assert_eq!(msgs[0].value, b"hello");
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
        assert_eq!(msgs[0].value, b"world");
        assert_eq!(msgs[1].value, b"hello");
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
        assert_eq!(msgs[0].value, b"hello");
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
        let mut remaining = usize::MAX;
        assert!(matches!(
            super::decompress_record_set_with_budget(&batch, true, usize::MAX, &mut remaining),
            Err(crate::Error::UnsupportedCompression)
        ));
    }
}
