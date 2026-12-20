use std::io::{ErrorKind, Write};

use flate2::Compression;
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;

use crate::error::{Error, Result};

pub fn compress(src: &[u8]) -> Result<Vec<u8>> {
    let mut e = GzEncoder::new(Vec::new(), Compression::best());

    e.write_all(src)?;
    let compressed_bytes = e.finish()?;
    Ok(compressed_bytes)
}

pub(crate) fn uncompress_limited(src: &[u8], max_output_size: usize) -> Result<Vec<u8>> {
    if src.is_empty() {
        return Err(Error::Io(std::io::Error::new(
            ErrorKind::UnexpectedEof,
            "empty gzip stream",
        )));
    }
    super::read_limited(MultiGzDecoder::new(src), max_output_size)
}

#[cfg(test)]
mod tests {
    use super::{compress, uncompress_limited};
    use crate::error::Error;

    #[test]
    fn test_compress_and_uncompress_roundtrip() {
        // Known gzip vector for "test".
        let msg = [
            31, 139, 8, 0, 192, 248, 79, 85, 2, 255, 43, 73, 45, 46, 1, 0, 12, 126, 127, 216, 4, 0,
            0, 0,
        ];
        assert_eq!(uncompress_limited(&msg, 4).unwrap(), b"test");

        let empty = compress(b"").unwrap();
        assert_eq!(uncompress_limited(&empty, 0).unwrap(), b"");

        let large: Vec<u8> = (0..16_384u32).map(|i| (i % 251) as u8).collect();
        let compressed_large = compress(&large).unwrap();
        assert_eq!(
            uncompress_limited(&compressed_large, large.len()).unwrap(),
            large
        );
    }

    #[test]
    fn test_uncompress_multi_member_and_rejects_trailing_garbage() {
        let part1 = compress(b"hello ").unwrap();
        let part2 = compress(b"world").unwrap();
        let mut concat = part1.clone();
        concat.extend_from_slice(&part2);
        assert_eq!(uncompress_limited(&concat, 64).unwrap(), b"hello world");

        let mut trailing = part1;
        trailing.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
        assert!(matches!(
            uncompress_limited(&trailing, 64),
            Err(Error::Io(_))
        ));
    }

    #[test]
    fn test_uncompress_invalid_and_truncated_data() {
        assert!(matches!(uncompress_limited(b"", 64), Err(Error::Io(_))));

        let invalid = [
            12, 42, 84, 104, 105, 115, 32, 105, 115, 32, 116, 101, 115, 116,
        ];
        assert!(matches!(
            uncompress_limited(&invalid, 64),
            Err(Error::Io(_))
        ));

        let compressed = compress(&vec![b'a'; 1024]).unwrap();
        for cut in 0..compressed.len() {
            assert!(
                matches!(
                    uncompress_limited(&compressed[..cut], 4096),
                    Err(Error::Io(_))
                ),
                "truncated gzip stream of len {cut} (full {}) must fail",
                compressed.len()
            );
        }
    }

    #[test]
    fn test_uncompress_limited_rejects_oversized_output() {
        let payload = vec![b'a'; 8 * 1024];
        let compressed = compress(&payload).unwrap();
        assert!(matches!(
            uncompress_limited(&compressed, 1024),
            Err(Error::DecompressionLimitExceeded { limit: 1024 })
        ));
    }
}
