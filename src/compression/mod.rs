#[cfg(any(feature = "gzip", feature = "lz4", feature = "zstd"))]
use std::io::{ErrorKind, Read};

#[cfg(any(feature = "gzip", feature = "lz4", feature = "zstd"))]
use crate::error::{Error, Result};

#[cfg(feature = "gzip")]
pub mod gzip;

#[cfg(feature = "snappy")]
pub mod snappy;

#[cfg(feature = "lz4")]
pub mod lz4;

#[cfg(feature = "zstd")]
pub mod zstd;

/// Compression types supported by kafka. The numeral values of this
/// enumeration correspond to the compression encoding in the
/// attributes of a Message in the protocol.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Compression {
    #[default]
    NONE = 0,
    #[cfg(feature = "gzip")]
    GZIP = 1,
    #[cfg(feature = "snappy")]
    SNAPPY = 2,
    #[cfg(feature = "lz4")]
    LZ4 = 3,
    #[cfg(feature = "zstd")]
    ZSTD = 4,
}

#[cfg(any(feature = "gzip", feature = "lz4", feature = "zstd"))]
pub(crate) fn read_limited<R: Read>(mut reader: R, max_output_size: usize) -> Result<Vec<u8>> {
    let mut buffer: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 8 * 1024];
    loop {
        match reader.read(&mut chunk) {
            Ok(0) => return Ok(buffer),
            Ok(n) => {
                let new_len =
                    buffer
                        .len()
                        .checked_add(n)
                        .ok_or(Error::DecompressionLimitExceeded {
                            limit: max_output_size,
                        })?;
                if new_len > max_output_size {
                    return Err(Error::DecompressionLimitExceeded {
                        limit: max_output_size,
                    });
                }
                buffer.extend_from_slice(&chunk[..n]);
            }
            Err(ref err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(err) => return Err(From::from(err)),
        }
    }
}
