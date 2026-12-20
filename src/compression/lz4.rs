use std::io::{ErrorKind, Read, Write};

use lz4_flex::frame::{BlockMode, BlockSize, FrameDecoder, FrameEncoder, FrameInfo};

use crate::error::{Error, Result};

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

/// Wraps an inner [`Read`] to detect when `lz4_flex::frame::FrameDecoder`
/// hits premature EOF instead of a frame EndMark.
///
/// `lz4_flex 0.14` returns `Ok(0)` without error when EOF occurs right after
/// the 4-byte magic number or while reading the 4-byte block-size/EndMark
/// header. A valid LZ4 frame terminates at `BlockInfo::EndMark` without ever
/// reading `Ok(0)` from the underlying stream, so observing `hit_eof` when
/// `FrameDecoder` returns `Ok(0)` unambiguously signals a truncated frame.
struct EofTrackingReader<R> {
    inner: R,
    hit_eof: bool,
}

impl<R: Read> Read for EofTrackingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        if n == 0 && !buf.is_empty() {
            self.hit_eof = true;
        }
        Ok(n)
    }
}

#[cfg_attr(not(test), allow(dead_code))]
pub fn uncompress<T: Read>(src: T) -> Result<Vec<u8>> {
    uncompress_limited(src, usize::MAX)
}

pub(crate) fn uncompress_limited<T: Read>(src: T, max_output_size: usize) -> Result<Vec<u8>> {
    let mut decoder = FrameDecoder::new(EofTrackingReader {
        inner: src,
        hit_eof: false,
    });
    let out = super::read_limited(&mut decoder, max_output_size)?;
    if decoder.get_ref().hit_eof {
        return Err(Error::Io(std::io::Error::new(
            ErrorKind::UnexpectedEof,
            "truncated LZ4 frame",
        )));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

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
                    uncompress(Cursor::new(&compressed[..cut])),
                    Err(Error::Io(_))
                ),
                "truncated frame of length {cut} (full {}) must fail",
                compressed.len()
            );
        }
    }

    #[test]
    fn test_uncompress_limited_rejects_bomb() {
        // 16 MiB of zeros compresses into a few KiB of LZ4 frame data.
        let bomb = compress(&vec![0u8; 16 * 1024 * 1024]).unwrap();
        assert!(bomb.len() < 128 * 1024);

        assert!(matches!(
            uncompress_limited(Cursor::new(bomb), 1024 * 1024),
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
        let decompressed = uncompress(Cursor::new(JAVA_LZ4_FRAME)).unwrap();
        assert!(decompressed.windows(10).any(|w| w == b"java-key-1"));
        assert!(decompressed.windows(10).any(|w| w == b"java-val-1"));
        assert!(decompressed.windows(10).any(|w| w == b"java-key-2"));
        assert!(decompressed.windows(10).any(|w| w == b"java-val-2"));
    }
}
