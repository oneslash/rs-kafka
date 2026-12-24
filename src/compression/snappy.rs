use byteorder::{BigEndian, ByteOrder};
use snap;

use crate::{Error, Result};

fn compress(src: &[u8]) -> Result<Vec<u8>> {
    let mut buf = vec![0; snap::raw::max_compress_len(src.len())];

    let len = snap::raw::Encoder::new().compress(src, &mut buf)?;
    buf.truncate(len);
    Ok(buf)
}

/// Produces an xerial-snappy framed stream (as produced by
/// `org.xerial.snappy.SnappyOutputStream`), containing the given data as a
/// single chunk.
pub fn compress_xerial(src: &[u8]) -> Result<Vec<u8>> {
    let compressed = compress(src)?;
    let chunk_len = i32::try_from(compressed.len()).map_err(|_| Error::CodecError)?;

    let mut out = Vec::with_capacity(MAGIC.len() + 8 + 4 + compressed.len());
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&1i32.to_be_bytes()); // version
    out.extend_from_slice(&1i32.to_be_bytes()); // compat
    out.extend_from_slice(&chunk_len.to_be_bytes());
    out.extend_from_slice(&compressed);
    Ok(out)
}

fn uncompress_to_limit(src: &[u8], dst: &mut Vec<u8>, max_output_size: usize) -> Result<()> {
    let min_len = snap::raw::decompress_len(src)?;
    if min_len == 0 {
        // Still validate the raw snappy block so trailing garbage after a
        // zero-length varint (e.g. `[0x00, 0xde, 0xad]`) is rejected.
        let uncompressed_len = snap::raw::Decoder::new().decompress(src, &mut [])?;
        if uncompressed_len != 0 {
            return Err(Error::InvalidSnappy(snap::Error::Header));
        }
        return Ok(());
    }
    let off = dst.len();
    let max_len = off
        .checked_add(min_len)
        .ok_or(Error::DecompressionLimitExceeded {
            limit: max_output_size,
        })?;
    if max_len > max_output_size {
        return Err(Error::DecompressionLimitExceeded {
            limit: max_output_size,
        });
    }
    dst.resize(max_len, 0);
    let uncompressed_len = {
        let buf = &mut dst.as_mut_slice()[off..off + min_len];
        snap::raw::Decoder::new().decompress(src, buf)?
    };
    let final_len = off
        .checked_add(uncompressed_len)
        .ok_or(Error::DecompressionLimitExceeded {
            limit: max_output_size,
        })?;
    if final_len > max_output_size {
        return Err(Error::DecompressionLimitExceeded {
            limit: max_output_size,
        });
    }
    dst.truncate(final_len);
    Ok(())
}

// --------------------------------------------------------------------

const MAGIC: &[u8] = &[0x82, b'S', b'N', b'A', b'P', b'P', b'Y', 0];

// ~ reads an i32 value and "advances" the given slice by four bytes;
// assumes "slice" is a mutable reference to a &[u8].
macro_rules! next_i32 {
    ($slice:expr) => {{
        if $slice.len() < 4 {
            return Err(Error::UnexpectedEOF);
        }
        {
            let n = BigEndian::read_i32($slice);
            $slice = &$slice[4..];
            n
        }
    }};
}

/// Validates the expected header at the beginning of the
/// stream. Further, checks the version and compatibility of the
/// stream indicating we can parse the stream. Returns the rest of the
/// stream following the validated header.
fn validate_stream(mut stream: &[u8]) -> Result<&[u8]> {
    // ~ check the "header magic"
    if stream.len() < MAGIC.len() {
        return Err(Error::UnexpectedEOF);
    }
    if &stream[..MAGIC.len()] != MAGIC {
        return Err(Error::InvalidSnappy(snap::Error::Header));
    }
    stream = &stream[MAGIC.len()..];
    // ~ let's be assertive and (for the moment) restrict ourselves to
    // version == 1 and compatibility == 1.
    let version = next_i32!(stream);
    if version != 1 {
        return Err(Error::InvalidSnappy(snap::Error::Header));
    }
    let compat = next_i32!(stream);
    if compat != 1 {
        return Err(Error::InvalidSnappy(snap::Error::Header));
    }
    Ok(stream)
}

/// Decompresses the snappy records of a batch. Java clients use the xerial
/// framing; librdkafka writes a single raw snappy block without a header.
///
/// `MAGIC` cannot start a valid raw block (its first element is a copy with
/// nothing to copy from), so the two formats cannot be confused.
pub(crate) fn uncompress_limited(src: &[u8], max_output_size: usize) -> Result<Vec<u8>> {
    if src.starts_with(MAGIC) {
        return uncompress_xerial_limited(src, max_output_size);
    }
    let mut out = Vec::new();
    uncompress_to_limit(src, &mut out, max_output_size)?;
    Ok(out)
}

fn uncompress_xerial_limited(src: &[u8], max_output_size: usize) -> Result<Vec<u8>> {
    let mut stream = validate_stream(src)?;
    let mut out = Vec::new();
    while !stream.is_empty() {
        let chunk_size = next_i32!(stream);
        if chunk_size <= 0 {
            return Err(Error::InvalidSnappy(snap::Error::UnsupportedChunkLength {
                len: u64::from(chunk_size.unsigned_abs()),
                header: false,
            }));
        }
        let chunk_size = usize::try_from(chunk_size).map_err(|_| Error::CodecError)?;
        if chunk_size > stream.len() {
            return Err(Error::UnexpectedEOF);
        }
        let (chunk, rest) = stream.split_at(chunk_size);
        uncompress_to_limit(chunk, &mut out, max_output_size)?;
        stream = rest;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::str;

    use super::{
        MAGIC, compress, compress_xerial, uncompress_limited, uncompress_xerial_limited,
        validate_stream,
    };
    use crate::error::Error;

    static ORIGINAL: &str = include_str!("../../test-data/fetch1.txt");
    static COMPRESSED: &[u8] = include_bytes!("../../test-data/fetch1.snappy.chunked.4k");

    fn build_xerial_stream(chunks: &[&[u8]]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&1i32.to_be_bytes());
        out.extend_from_slice(&1i32.to_be_bytes());
        for chunk in chunks {
            out.extend_from_slice(&(chunk.len() as i32).to_be_bytes());
            out.extend_from_slice(chunk);
        }
        out
    }

    #[test]
    fn test_validate_stream() {
        let header = [
            0x82, 0x53, 0x4e, 0x41, 0x50, 0x50, 0x59, 0x00, 0, 0, 0, 1, 0, 0, 0, 1, 0x56,
        ];
        let rest = validate_stream(&header).unwrap();
        assert_eq!(rest, &[0x56]);

        // Bad magic, version, compat, and truncated headers must fail.
        let mut bad_magic = header;
        bad_magic[0] = 0x00;
        assert!(matches!(
            validate_stream(&bad_magic),
            Err(Error::InvalidSnappy(_))
        ));

        let mut bad_version = header;
        bad_version[11] = 2;
        assert!(matches!(
            validate_stream(&bad_version),
            Err(Error::InvalidSnappy(_))
        ));

        let mut bad_compat = header;
        bad_compat[15] = 2;
        assert!(matches!(
            validate_stream(&bad_compat),
            Err(Error::InvalidSnappy(_))
        ));

        for cut in 0..16 {
            assert!(matches!(
                validate_stream(&header[..cut]),
                Err(Error::UnexpectedEOF)
            ));
        }
    }

    #[test]
    fn test_compress() {
        let msg = b"This is test";
        let compressed = compress(msg).unwrap();
        let expected = &[
            12, 44, 84, 104, 105, 115, 32, 105, 115, 32, 116, 101, 115, 116,
        ];
        assert_eq!(&compressed, expected);
    }

    #[test]
    fn test_uncompress_xerial_limited_roundtrip_and_multi_chunk_fixture() {
        // Real snappy-java SnappyOutputStream fixture (4 KiB chunks).
        let decoded = uncompress_xerial_limited(COMPRESSED, ORIGINAL.len()).unwrap();
        assert_eq!(str::from_utf8(&decoded).unwrap(), ORIGINAL);

        // One byte below the fixture's uncompressed length must hit the limit.
        assert!(matches!(
            uncompress_xerial_limited(COMPRESSED, ORIGINAL.len() - 1),
            Err(Error::DecompressionLimitExceeded { limit }) if limit == ORIGINAL.len() - 1
        ));

        // Roundtrip empty and small payloads through compress_xerial.
        let empty = compress_xerial(b"").unwrap();
        assert_eq!(uncompress_xerial_limited(&empty, 0).unwrap(), b"");

        let small = compress_xerial(b"This is test").unwrap();
        assert_eq!(
            uncompress_xerial_limited(&small, 12).unwrap(),
            b"This is test"
        );
    }

    #[test]
    fn test_uncompress_xerial_limited_rejects_malformed_chunks() {
        // Invalid raw snappy payload inside a xerial chunk (second byte modified).
        let invalid_chunk = &[
            12, 42, 84, 104, 105, 115, 32, 105, 115, 32, 116, 101, 115, 116,
        ];
        let stream = build_xerial_stream(&[invalid_chunk]);
        assert!(matches!(
            uncompress_xerial_limited(&stream, 1024),
            Err(Error::InvalidSnappy(_))
        ));

        // Zero-length snappy varint followed by trailing garbage must be rejected.
        let zero_with_garbage = build_xerial_stream(&[&[0x00, 0xde, 0xad, 0xbe, 0xef]]);
        assert!(matches!(
            uncompress_xerial_limited(&zero_with_garbage, 1024),
            Err(Error::InvalidSnappy(_))
        ));

        // Truncated chunk body.
        let truncated_body = [
            0x82, b'S', b'N', b'A', b'P', b'P', b'Y', 0, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 8, 1, 2,
            3, 4,
        ];
        assert!(matches!(
            uncompress_xerial_limited(&truncated_body, 1024),
            Err(Error::UnexpectedEOF)
        ));

        // Truncated 4-byte chunk length prefix.
        let truncated_len = [
            0x82, b'S', b'N', b'A', b'P', b'P', b'Y', 0, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0,
        ];
        assert!(matches!(
            uncompress_xerial_limited(&truncated_len, 1024),
            Err(Error::UnexpectedEOF)
        ));

        // Zero and negative chunk lengths must fail.
        for bad_len in [0i32, -1i32, i32::MIN] {
            let mut bad = Vec::new();
            bad.extend_from_slice(MAGIC);
            bad.extend_from_slice(&1i32.to_be_bytes());
            bad.extend_from_slice(&1i32.to_be_bytes());
            bad.extend_from_slice(&bad_len.to_be_bytes());
            assert!(matches!(
                uncompress_xerial_limited(&bad, 1024),
                Err(Error::InvalidSnappy(_))
            ));
        }
    }

    #[test]
    fn test_uncompress_limited_accepts_raw_block_and_xerial_framing() {
        let raw = compress(ORIGINAL.as_bytes()).unwrap();
        for src in [raw.as_slice(), COMPRESSED] {
            let decoded = uncompress_limited(src, ORIGINAL.len()).unwrap();
            assert_eq!(str::from_utf8(&decoded).unwrap(), ORIGINAL);

            assert!(matches!(
                uncompress_limited(src, ORIGINAL.len() - 1),
                Err(Error::DecompressionLimitExceeded { limit }) if limit == ORIGINAL.len() - 1
            ));
        }
    }

    #[test]
    fn test_uncompress_limited_rejects_malformed_data() {
        let raw = compress(b"This is test").unwrap();
        let mut trailing_garbage = raw.clone();
        trailing_garbage.extend_from_slice(&[0xde, 0xad]);
        for bad in [&[][..], &raw[..raw.len() - 1], &trailing_garbage] {
            assert!(matches!(
                uncompress_limited(bad, 1024),
                Err(Error::InvalidSnappy(_))
            ));
        }

        // With the magic, a bad header must not fall back to the raw path.
        let framed = compress_xerial(b"This is test").unwrap();
        for cut in MAGIC.len()..16 {
            assert!(matches!(
                uncompress_limited(&framed[..cut], 1024),
                Err(Error::UnexpectedEOF)
            ));
        }
        let mut bad_version = framed.clone();
        bad_version[11] = 2;
        assert!(matches!(
            uncompress_limited(&bad_version, 1024),
            Err(Error::InvalidSnappy(snap::Error::Header))
        ));

        // A cut magic is not a valid raw block. The limit is above the length it declares.
        for cut in 0..MAGIC.len() {
            assert!(matches!(
                uncompress_limited(&framed[..cut], 64 * 1024),
                Err(Error::InvalidSnappy(_))
            ));
        }
    }

    #[test]
    fn test_uncompress_xerial_limited_rejects_oversized_output() {
        let payload = vec![b'a'; 8 * 1024];
        let compressed = compress_xerial(&payload).unwrap();
        assert!(matches!(
            uncompress_xerial_limited(&compressed, 1024),
            Err(Error::DecompressionLimitExceeded { limit: 1024 })
        ));
    }
}
