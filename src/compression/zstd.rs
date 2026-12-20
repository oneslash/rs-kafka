use std::io::Read;

use crate::error::Result;

/// Compresses `src` using Zstandard at the default level (`0`, equivalent to
/// zstd level 3, matching Apache Kafka's default `compression.zstd.level`).
pub fn compress(src: &[u8]) -> Result<Vec<u8>> {
    Ok(zstd::encode_all(src, 0)?)
}

/// Decompresses a Zstandard stream without an output-size cap.
///
/// Note: libzstd's default decoder window cap is `2^27` bytes (128 MiB), which
/// allows decoding frames compressed at up to level 22. A crafted frame header
/// can allocate up to that window size before producing output.
#[cfg_attr(not(test), allow(dead_code))]
pub fn uncompress<T: Read>(src: T) -> Result<Vec<u8>> {
    uncompress_limited(src, usize::MAX)
}

/// Decompresses a Zstandard stream while enforcing `max_output_size` on the
/// decompressed bytes produced.
///
/// Note: libzstd's default decoder window cap is `2^27` bytes (128 MiB), which
/// allows decoding frames compressed at up to level 22 even when
/// `max_output_size` is smaller.
pub(crate) fn uncompress_limited<T: Read>(src: T, max_output_size: usize) -> Result<Vec<u8>> {
    let decoder = zstd::stream::read::Decoder::new(src)?;
    super::read_limited(decoder, max_output_size)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::{compress, uncompress, uncompress_limited};
    use crate::error::Error;

    #[test]
    fn test_compress_and_roundtrip() {
        let payload = b"hello kafka zstd compression world!";
        let compressed = compress(payload).unwrap();

        // Standard Zstandard frame magic number: 0xFD2FB528 little-endian.
        assert!(compressed.len() >= 4);
        assert_eq!(&compressed[0..4], &[0x28, 0xb5, 0x2f, 0xfd]);

        let decompressed = uncompress(Cursor::new(&compressed)).unwrap();
        assert_eq!(decompressed, payload);

        let empty = compress(b"").unwrap();
        assert_eq!(uncompress(Cursor::new(&empty)).unwrap(), b"");

        let large: Vec<u8> = (0..150_000u32).map(|i| (i % 251) as u8).collect();
        let compressed_large = compress(&large).unwrap();
        assert_eq!(uncompress(Cursor::new(&compressed_large)).unwrap(), large);
    }

    #[test]
    fn test_uncompress_invalid_data() {
        let invalid = b"not a zstd frame";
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
        // 16 MiB of zeros compresses into a few hundred bytes of ZSTD data.
        let bomb = compress(&vec![0u8; 16 * 1024 * 1024]).unwrap();
        assert!(bomb.len() < 4 * 1024);

        assert!(matches!(
            uncompress_limited(Cursor::new(bomb), 1024 * 1024),
            Err(Error::DecompressionLimitExceeded { limit: 1_048_576 })
        ));
    }
}
