use std::io::{Cursor, ErrorKind, Read, Write};

use lz4_flex::frame::{BlockMode, BlockSize, FrameDecoder, FrameEncoder, FrameInfo};

use crate::error::{Error, Result};

const LZ4_FRAME_MAGIC: [u8; 4] = [0x04, 0x22, 0x4d, 0x18];

/// Compresses `src` into an LZ4 frame compatible with Apache Kafka's
/// `KafkaLZ4BlockInputStream`.
///
/// Kafka's Java LZ4 reader decodes each block independently without a shared
/// dictionary, so blocks must be encoded with [`BlockMode::Independent`] and
/// Kafka's standard 64 KiB block size ([`BlockSize::Max64KB`], producing
/// `FLG = 0x60` and `BD = 0x40`).
pub fn compress(src: &[u8]) -> Result<Vec<u8>> {
    let mut frame_info = FrameInfo::new();
    frame_info.block_mode = BlockMode::Independent;
    frame_info.block_size = BlockSize::Max64KB;
    frame_info.block_checksums = false;
    frame_info.content_checksum = false;

    let mut encoder = FrameEncoder::with_frame_info(frame_info, Vec::new());
    encoder.write_all(src)?;
    let compressed = encoder.finish().map_err(std::io::Error::from)?;
    Ok(compressed)
}

/// Validates that `src` consists of exactly one structurally complete standard
/// LZ4 frame terminated by an EndMark (`0x0000_0000`), with no empty
/// uncompressed blocks (`0x8000_0000`), truncated headers/blocks/checksums,
/// concatenated frames, or trailing bytes.
///
/// Kafka stores a single standard LZ4 frame per compressed `RecordBatch`.
/// Pre-validating the frame structure closes `lz4_flex::frame::FrameDecoder`
/// edge cases where `read()` returns `Ok(0)` without error on 4-byte truncated
/// inputs, missing EndMarks, empty uncompressed blocks (`0x8000_0000`), or
/// trailing data after EndMark.
fn validate_single_lz4_frame(src: &[u8]) -> std::io::Result<()> {
    if src.len() < 4 {
        return Err(std::io::Error::new(
            ErrorKind::UnexpectedEof,
            "truncated LZ4 frame magic",
        ));
    }
    if src[..4] != LZ4_FRAME_MAGIC {
        return Err(std::io::Error::new(
            ErrorKind::InvalidData,
            "invalid LZ4 frame magic",
        ));
    }
    if src.len() < 7 {
        return Err(std::io::Error::new(
            ErrorKind::UnexpectedEof,
            "truncated LZ4 frame header",
        ));
    }

    let flg = src[4];
    // Version bits (7..6) must be 01; reserved bit 1 must be 0.
    if (flg >> 6) != 0b01 || (flg & 0x02) != 0 {
        return Err(std::io::Error::new(
            ErrorKind::InvalidData,
            "unsupported LZ4 frame flags",
        ));
    }

    let has_block_checksum = (flg & 0x10) != 0;
    let has_content_size = (flg & 0x08) != 0;
    let has_content_checksum = (flg & 0x04) != 0;
    let has_dict_id = (flg & 0x01) != 0;

    // 4 magic + 1 FLG + 1 BD + optional 8 C.Size + optional 4 DictID + 1 HC
    let mut pos =
        6usize + if has_content_size { 8 } else { 0 } + if has_dict_id { 4 } else { 0 } + 1;
    if pos > src.len() {
        return Err(std::io::Error::new(
            ErrorKind::UnexpectedEof,
            "truncated LZ4 frame descriptor",
        ));
    }

    loop {
        let header_end = pos.checked_add(4).ok_or_else(|| {
            std::io::Error::new(ErrorKind::InvalidData, "LZ4 frame offset overflow")
        })?;
        if header_end > src.len() {
            return Err(std::io::Error::new(
                ErrorKind::UnexpectedEof,
                "truncated LZ4 frame (missing EndMark)",
            ));
        }
        let block_header = u32::from_le_bytes(src[pos..header_end].try_into().unwrap());
        pos = header_end;

        if block_header == 0 {
            // Reached valid EndMark.
            break;
        }

        let block_size = (block_header & 0x7fff_ffff) as usize;
        if block_size == 0 {
            return Err(std::io::Error::new(
                ErrorKind::InvalidData,
                "empty uncompressed LZ4 block is not supported",
            ));
        }

        pos = pos.checked_add(block_size).ok_or_else(|| {
            std::io::Error::new(ErrorKind::InvalidData, "LZ4 block size overflow")
        })?;
        if has_block_checksum {
            pos = pos.checked_add(4).ok_or_else(|| {
                std::io::Error::new(ErrorKind::InvalidData, "LZ4 block checksum overflow")
            })?;
        }
        if pos > src.len() {
            return Err(std::io::Error::new(
                ErrorKind::UnexpectedEof,
                "truncated LZ4 block",
            ));
        }
    }

    if has_content_checksum {
        pos = pos.checked_add(4).ok_or_else(|| {
            std::io::Error::new(ErrorKind::InvalidData, "LZ4 content checksum overflow")
        })?;
        if pos > src.len() {
            return Err(std::io::Error::new(
                ErrorKind::UnexpectedEof,
                "truncated LZ4 content checksum",
            ));
        }
    }

    if pos != src.len() {
        return Err(std::io::Error::new(
            ErrorKind::InvalidData,
            "trailing bytes after LZ4 frame EndMark",
        ));
    }

    Ok(())
}

#[cfg_attr(not(test), allow(dead_code))]
pub fn uncompress<T: Read>(mut src: T) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    src.read_to_end(&mut buf)?;
    uncompress_limited(&buf, usize::MAX)
}

pub(crate) fn uncompress_limited(src: &[u8], max_output_size: usize) -> Result<Vec<u8>> {
    validate_single_lz4_frame(src)?;
    let mut decoder = FrameDecoder::new(Cursor::new(src));
    let out = super::read_limited(&mut decoder, max_output_size)?;
    if decoder.into_inner().position() as usize != src.len() {
        return Err(Error::Io(std::io::Error::new(
            ErrorKind::InvalidData,
            "LZ4 decoder did not consume the full frame",
        )));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, Write};

    use lz4_flex::frame::{BlockMode, BlockSize, FrameEncoder, FrameInfo};

    use super::{compress, uncompress, uncompress_limited};
    use crate::error::Error;

    #[test]
    fn test_compress_header_flags_and_roundtrip() {
        let payload = b"hello kafka lz4 compression world!";
        let compressed = compress(payload).unwrap();

        // LZ4 frame magic (little-endian 0x184D2204), FLG=0x60 (version 01,
        // independent blocks, no checksums/content size), BD=0x40 (64 KiB blocks).
        assert!(compressed.len() >= 7);
        assert_eq!(&compressed[0..4], &[0x04, 0x22, 0x4d, 0x18]);
        assert_eq!(compressed[4], 0x60);
        assert_eq!(compressed[5], 0x40);

        let decompressed = uncompress(Cursor::new(&compressed)).unwrap();
        assert_eq!(decompressed, payload);

        // Empty payload and multi-block payload (> 64 KiB) also roundtrip cleanly.
        let empty = compress(b"").unwrap();
        assert_eq!(uncompress(Cursor::new(&empty)).unwrap(), b"");

        let large: Vec<u8> = (0..150_000u32).map(|i| (i % 251) as u8).collect();
        let compressed_large = compress(&large).unwrap();
        assert_eq!(uncompress(Cursor::new(&compressed_large)).unwrap(), large);
    }

    #[test]
    fn test_uncompress_with_block_and_content_checksums() {
        let mut info = FrameInfo::new();
        info.block_mode = BlockMode::Independent;
        info.block_size = BlockSize::Max64KB;
        info.block_checksums = true;
        info.content_checksum = true;
        info.content_size = Some(11);

        let mut enc = FrameEncoder::with_frame_info(info, Vec::new());
        enc.write_all(b"hello world").unwrap();
        let frame = enc.finish().unwrap();

        assert_eq!(uncompress_limited(&frame, 1024).unwrap(), b"hello world");
        // Truncating the trailing 4-byte content checksum must fail.
        assert!(matches!(
            uncompress_limited(&frame[..frame.len() - 1], 1024),
            Err(Error::Io(_))
        ));
    }

    #[test]
    fn test_uncompress_invalid_data() {
        let invalid = b"not an lz4 frame";
        assert!(matches!(
            uncompress(Cursor::new(invalid)),
            Err(Error::Io(_))
        ));
    }

    #[test]
    fn test_uncompress_truncated_frame() {
        let compressed = compress(&vec![b'a'; 1024]).unwrap();
        for cut in 0..compressed.len() {
            assert!(
                matches!(
                    uncompress_limited(&compressed[..cut], 4096),
                    Err(Error::Io(_))
                ),
                "truncated frame of length {cut} (full {}) must fail",
                compressed.len()
            );
        }
    }

    #[test]
    fn test_uncompress_rejects_empty_uncompressed_blocks_concatenation_and_trailing_garbage() {
        let frame = compress(b"hello world").unwrap();

        // Replacing EndMark (0x0000_0000) with empty uncompressed block (0x8000_0000) must fail.
        let mut bad_end = frame.clone();
        let end_pos = bad_end.len() - 4;
        bad_end[end_pos..].copy_from_slice(&0x8000_0000u32.to_le_bytes());
        assert!(matches!(
            uncompress_limited(&bad_end, 1024),
            Err(Error::Io(_))
        ));

        // Inserting an empty uncompressed block before valid block data must fail.
        let mut prefixed = Vec::new();
        prefixed.extend_from_slice(&frame[..7]);
        prefixed.extend_from_slice(&0x8000_0000u32.to_le_bytes());
        prefixed.extend_from_slice(&frame[7..]);
        assert!(matches!(
            uncompress_limited(&prefixed, 1024),
            Err(Error::Io(_))
        ));

        // Concatenated frames must be rejected under Kafka's single-frame policy.
        let mut concat = frame.clone();
        concat.extend_from_slice(&frame);
        assert!(matches!(
            uncompress_limited(&concat, 1024),
            Err(Error::Io(_))
        ));

        // Trailing garbage after EndMark must be rejected.
        let mut trailing = frame;
        trailing.extend_from_slice(&[0xde, 0xad]);
        assert!(matches!(
            uncompress_limited(&trailing, 1024),
            Err(Error::Io(_))
        ));
    }

    #[test]
    fn test_uncompress_limited_rejects_bomb() {
        // 16 MiB of zeros compresses into a few KiB of LZ4 frame data.
        let bomb = compress(&vec![0u8; 16 * 1024 * 1024]).unwrap();
        assert!(bomb.len() < 128 * 1024);

        assert!(matches!(
            uncompress_limited(&bomb, 1024 * 1024),
            Err(Error::DecompressionLimitExceeded { limit: 1_048_576 })
        ));
    }

    #[test]
    fn test_uncompress_kafka_440_java_lz4_golden_frame() {
        // Captured verbatim from Apache Kafka 4.4.0's `KafkaLZ4BlockOutputStream`
        // (`kafka-console-producer.sh --compression-codec lz4`).
        // Header: magic 04 22 4d 18, FLG 0x60, BD 0x40, HC 0x82.
        const JAVA_LZ4_FRAME: &[u8] = &[
            0x04, 0x22, 0x4d, 0x18, 0x60, 0x40, 0x82, 0x48, 0x00, 0x00, 0x00, 0xf2, 0x00, 0x58,
            0x00, 0x00, 0x00, 0x14, 0x6a, 0x61, 0x76, 0x61, 0x2d, 0x6b, 0x65, 0x79, 0x2d, 0x31,
            0x0b, 0x00, 0xf1, 0x03, 0x76, 0x61, 0x6c, 0x2d, 0x31, 0x06, 0x04, 0x68, 0x31, 0x04,
            0x76, 0x31, 0x04, 0x68, 0x32, 0x04, 0x76, 0x32, 0x0c, 0x00, 0x62, 0x33, 0x48, 0x00,
            0x80, 0x01, 0x02, 0x23, 0x00, 0x00, 0x2e, 0x00, 0x12, 0x32, 0x0b, 0x00, 0x00, 0x2e,
            0x00, 0xb0, 0x32, 0x02, 0x0e, 0x65, 0x6d, 0x70, 0x74, 0x79, 0x2d, 0x68, 0x00, 0x00,
            0x00, 0x00, 0x00,
        ];
        let decompressed = uncompress_limited(JAVA_LZ4_FRAME, 1024).unwrap();
        assert!(decompressed.windows(10).any(|w| w == b"java-key-1"));
        assert!(decompressed.windows(10).any(|w| w == b"java-val-1"));
        assert!(decompressed.windows(10).any(|w| w == b"java-key-2"));
        assert!(decompressed.windows(10).any(|w| w == b"java-val-2"));
    }
}
