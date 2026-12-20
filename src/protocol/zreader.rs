use std::str;

use crate::utils::TopicId;
use crate::{Error, error::Result};
use byteorder::{BigEndian, ByteOrder};

const MAX_PREALLOC_ELEMS: usize = 1024;
static EMPTY_STR: &str = "";

/// Zero-copy slice-backed Kafka wire protocol decoder supporting both classic
/// and KIP-482 flexible encodings.
#[allow(dead_code)]
pub(crate) struct Reader<'a> {
    data: &'a [u8],
    flexible: bool,
}

#[allow(dead_code)]
impl<'a> Reader<'a> {
    #[inline]
    pub(crate) fn new(data: &'a [u8], flexible: bool) -> Self {
        Self { data, flexible }
    }

    #[inline]
    pub(crate) fn set_flexible(&mut self, flexible: bool) {
        self.flexible = flexible;
    }

    #[inline]
    pub(crate) fn is_flexible(&self) -> bool {
        self.flexible
    }

    #[inline]
    pub(crate) fn rest(&self) -> &'a [u8] {
        self.data
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    pub(crate) fn read_exact(&mut self, n_bytes: usize) -> Result<&'a [u8]> {
        if n_bytes > self.data.len() {
            Err(Error::UnexpectedEOF)
        } else {
            let (head, rest) = self.data.split_at(n_bytes);
            self.data = rest;
            Ok(head)
        }
    }

    #[inline]
    pub(crate) fn i8(&mut self) -> Result<i8> {
        self.read_exact(1).map(|x| x[0] as i8)
    }

    #[inline]
    pub(crate) fn bool(&mut self) -> Result<bool> {
        self.read_exact(1).map(|x| x[0] != 0)
    }

    #[inline]
    pub(crate) fn i16(&mut self) -> Result<i16> {
        self.read_exact(2).map(BigEndian::read_i16)
    }

    #[inline]
    pub(crate) fn i32(&mut self) -> Result<i32> {
        self.read_exact(4).map(BigEndian::read_i32)
    }

    #[inline]
    pub(crate) fn i64(&mut self) -> Result<i64> {
        self.read_exact(8).map(BigEndian::read_i64)
    }

    pub(crate) fn uuid(&mut self) -> Result<TopicId> {
        let slice = self.read_exact(16)?;
        let bytes: [u8; 16] = slice.try_into().expect("16-byte slice");
        Ok(TopicId::from_bytes(bytes))
    }

    /// Reads a 32-bit unsigned varint (LEB128, capped at 5 bytes).
    pub(crate) fn uvarint(&mut self) -> Result<u32> {
        let mut value: u32 = 0;
        let mut shift: u32 = 0;
        for i in 0..5 {
            let b = self.read_exact(1)?[0];
            if i == 4 && b >= 0x10 {
                return Err(Error::CodecError);
            }
            value |= u32::from(b & 0x7f) << shift;
            if (b & 0x80) == 0 {
                return Ok(value);
            }
            shift += 7;
        }
        Err(Error::CodecError)
    }

    /// Reads `ResponseHeader v0` (when `!header_flexible`) or `ResponseHeader v1`
    /// (when `header_flexible`), returning the `correlation_id`.
    pub(crate) fn response_header(&mut self, header_flexible: bool) -> Result<i32> {
        let correlation_id = self.i32()?;
        if header_flexible {
            self.skip_tags_unconditional()?;
        }
        Ok(correlation_id)
    }

    pub(crate) fn string(&mut self) -> Result<&'a str> {
        let len = if self.flexible {
            let raw = self.uvarint()?;
            if raw == 0 {
                return Err(Error::CodecError);
            }
            (raw - 1) as usize
        } else {
            let raw = self.i16()?;
            if raw < 0 {
                return Err(Error::CodecError);
            }
            raw as usize
        };
        str::from_utf8(self.read_exact(len)?).map_err(|_| Error::StringDecodeError)
    }

    pub(crate) fn nullable_string(&mut self) -> Result<Option<&'a str>> {
        let len = if self.flexible {
            let raw = self.uvarint()?;
            if raw == 0 {
                return Ok(None);
            }
            (raw - 1) as usize
        } else {
            let raw = self.i16()?;
            if raw == -1 {
                return Ok(None);
            }
            if raw < -1 {
                return Err(Error::CodecError);
            }
            raw as usize
        };
        let s = str::from_utf8(self.read_exact(len)?).map_err(|_| Error::StringDecodeError)?;
        Ok(Some(s))
    }

    pub(crate) fn bytes(&mut self) -> Result<&'a [u8]> {
        let len = if self.flexible {
            let raw = self.uvarint()?;
            if raw == 0 {
                return Err(Error::CodecError);
            }
            (raw - 1) as usize
        } else {
            let raw = self.i32()?;
            if raw < 0 {
                return Err(Error::CodecError);
            }
            raw as usize
        };
        self.read_exact(len)
    }

    pub(crate) fn nullable_bytes(&mut self) -> Result<Option<&'a [u8]>> {
        let len = if self.flexible {
            let raw = self.uvarint()?;
            if raw == 0 {
                return Ok(None);
            }
            (raw - 1) as usize
        } else {
            let raw = self.i32()?;
            if raw == -1 {
                return Ok(None);
            }
            if raw < -1 {
                return Err(Error::CodecError);
            }
            raw as usize
        };
        Ok(Some(self.read_exact(len)?))
    }

    pub(crate) fn array_len(&mut self) -> Result<usize> {
        if self.flexible {
            let raw = self.uvarint()?;
            if raw == 0 {
                return Err(Error::CodecError);
            }
            Ok((raw - 1) as usize)
        } else {
            let raw = self.i32()?;
            if raw < 0 {
                return Err(Error::CodecError);
            }
            Ok(raw as usize)
        }
    }

    pub(crate) fn nullable_array_len(&mut self) -> Result<Option<usize>> {
        if self.flexible {
            let raw = self.uvarint()?;
            if raw == 0 {
                return Ok(None);
            }
            Ok(Some((raw - 1) as usize))
        } else {
            let raw = self.i32()?;
            if raw == -1 {
                return Ok(None);
            }
            if raw < -1 {
                return Err(Error::CodecError);
            }
            Ok(Some(raw as usize))
        }
    }

    pub(crate) fn array<T, F>(&mut self, mut f: F) -> Result<Vec<T>>
    where
        F: FnMut(&mut Self) -> Result<T>,
    {
        let n = self.array_len()?;
        let cap = n.min(self.data.len()).min(MAX_PREALLOC_ELEMS);
        let mut out = Vec::with_capacity(cap);
        for _ in 0..n {
            out.push(f(self)?);
        }
        Ok(out)
    }

    pub(crate) fn nullable_array<T, F>(&mut self, mut f: F) -> Result<Option<Vec<T>>>
    where
        F: FnMut(&mut Self) -> Result<T>,
    {
        let Some(n) = self.nullable_array_len()? else {
            return Ok(None);
        };
        let cap = n.min(self.data.len()).min(MAX_PREALLOC_ELEMS);
        let mut out = Vec::with_capacity(cap);
        for _ in 0..n {
            out.push(f(self)?);
        }
        Ok(Some(out))
    }

    /// Skips a `TAG_BUFFER` when decoding a flexible version; no-op otherwise.
    pub(crate) fn skip_tags(&mut self) -> Result<()> {
        if self.flexible {
            self.skip_tags_unconditional()?;
        }
        Ok(())
    }

    fn skip_tags_unconditional(&mut self) -> Result<()> {
        let count = self.uvarint()?;
        for _ in 0..count {
            let _tag = self.uvarint()?;
            let size = self.uvarint()? as usize;
            let _ = self.read_exact(size)?;
        }
        Ok(())
    }
}

pub struct ZReader<'a> {
    data: &'a [u8],
}

// ~ a helper macro to hide away the used byte order
macro_rules! dec {
    ($method:ident, $src:expr) => {
        BigEndian::$method($src)
    };
}

impl<'a> ZReader<'a> {
    pub fn new(data: &[u8]) -> ZReader<'_> {
        ZReader { data }
    }

    /// ~ Consumes `n_bytes` from the underlying slice while returning
    /// the consumed bytes. The returned slice is guaranteed to be
    /// `n_bytes` long. This operation either succeeds or fails as a
    /// whole. Upon failure the reader will _not_ advance.
    pub fn read<'b>(&'b mut self, n_bytes: usize) -> Result<&'a [u8]> {
        if n_bytes > self.data.len() {
            Err(Error::UnexpectedEOF)
        } else {
            let (x, rest) = self.data.split_at(n_bytes);
            self.data = rest;
            Ok(x)
        }
    }

    /// ~ Retrieves the rest of the underlying slice without advancing
    /// this reader.
    pub fn rest(&self) -> &[u8] {
        self.data
    }

    /// ~ Determines whether there are still some bytes available for
    /// consumption.
    #[allow(dead_code)]
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    #[allow(dead_code)]
    pub fn read_i8(&mut self) -> Result<i8> {
        self.read(1).map(|x| unsafe { *x.get_unchecked(0) as i8 })
    }

    pub fn read_i16(&mut self) -> Result<i16> {
        self.read(2).map(|x| dec!(read_i16, x))
    }

    pub fn read_i32(&mut self) -> Result<i32> {
        self.read(4).map(|x| dec!(read_i32, x))
    }

    pub fn read_i64(&mut self) -> Result<i64> {
        self.read(8).map(|x| dec!(read_i64, x))
    }

    /// Reads a string as defined by the Kafka Protocol. The 'null'
    /// string is delivered as the empty string.
    pub fn read_str<'b>(&'b mut self) -> Result<&'a str> {
        let len = self.read_i16()?;
        if len <= 0 {
            Ok(EMPTY_STR)
        } else {
            // alternatively: str::from_utf8_unchecked(..)
            match str::from_utf8(self.read(len as usize)?) {
                Ok(s) => Ok(s),
                Err(_) => Err(Error::StringDecodeError),
            }
        }
    }

    /// Reads 'bytes' as defined by the Kafka Protocol. The 'null'
    /// bytes are delivered as an empty slice.
    pub fn read_bytes<'b>(&'b mut self) -> Result<&'a [u8]> {
        let len = self.read_i32()?;
        if len <= 0 {
            Ok(&self.data[0..0])
        } else {
            self.read(len as usize)
        }
    }

    /// Reads the size of an array as defined by the Kafka
    /// Protocol. The size of 'null' array will be returned as the
    /// size an array of an empty array.
    pub fn read_array_len(&mut self) -> Result<usize> {
        let len = self.read_i32()?;
        Ok(if len < 0 { 0 } else { len as usize })
    }
}

#[test]
fn test_read() {
    let data = &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9];

    // ~ consume the reader in small chunks
    let mut r = ZReader::new(data);
    assert_eq!(&[0, 1], r.read(2).unwrap());
    assert_eq!(&[2], r.read(1).unwrap());
    assert_eq!(&[3, 4, 5, 6, 7], r.read(5).unwrap());
    assert_eq!(&[8, 9], r.read(2).unwrap());
    assert!(r.read(1).is_err());

    // ~ consume the whole available input
    r = ZReader::new(data);
    assert_eq!(data, r.read(data.len()).unwrap());

    r = ZReader::new(data);
    // ~ consume too much
    assert!(r.read(11).is_err());
    // ~ validate that the reader did not advance in the previous
    // operation
    assert_eq!(data, r.read(10).unwrap());
}

#[test]
fn test_read_i8() {
    let data = &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
    let mut r = ZReader::new(data);
    for &i in data {
        assert_eq!(i as i8, r.read_i8().unwrap());
    }
    assert!(r.read_i8().is_err());

    let data = &[0xff, 0xfe];
    let mut r = ZReader::new(data);
    assert_eq!(-1, r.read_i8().unwrap());
    assert_eq!(-2, r.read_i8().unwrap());
    assert!(r.read_i8().is_err());
}

#[test]
fn test_read_i16() {
    let data = &[1, 2, 16, 1];
    let mut r = ZReader::new(data);
    assert_eq!(258, r.read_i16().unwrap());
    assert_eq!(4097, r.read_i16().unwrap());
    assert!(r.read_i16().is_err());

    let data = &[0xff, 0xff, 0xff, 0xfe];
    let mut r = ZReader::new(data);
    assert_eq!(-1, r.read_i16().unwrap());
    assert_eq!(-2, r.read_i16().unwrap());
    assert!(r.read_i16().is_err());
}

#[test]
fn test_read_i32() {
    let data = &[1, 2, 3, 4];
    let mut r = ZReader::new(data);
    assert_eq!(16_909_060, r.read_i32().unwrap());
    assert!(r.read_i32().is_err());

    let data = &[0xff, 0xff, 0xff, 0xfd];
    let mut r = ZReader::new(data);
    assert_eq!(-3, r.read_i32().unwrap());
    assert!(r.read_i32().is_err());
}

#[test]
fn test_read_i64() {
    let data = &[1, 2, 3, 4, 5, 6, 7, 8];
    let mut r = ZReader::new(data);
    assert_eq!(72_623_859_790_382_856, r.read_i64().unwrap());
    assert!(r.read_i64().is_err());

    let data = &[0, 0, 0, 0, 0, 0, 0, 1];
    let mut r = ZReader::new(data);
    assert_eq!(1, r.read_i64().unwrap());
    assert!(r.read_i64().is_err());

    let data = &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfd];
    let mut r = ZReader::new(data);
    assert_eq!(-3, r.read_i64().unwrap());
    assert!(r.read_i64().is_err());
}

#[test]
fn test_read_str() {
    let data = &[
        0u8, 5, b'h', b'e', b'l', b'l', b'o', 0u8, 7, b',', b' ', b'w', b'o', b'r', b'l', b'd',
        255, /* a "null" string */
        28,
    ]; // some byte

    let mut r = ZReader::new(data);
    assert_eq!("hello", r.read_str().unwrap());
    assert_eq!(", world", r.read_str().unwrap());
    assert_eq!("", r.read_str().unwrap());
    // reading the last byte (> 0) as a string is invalid as more
    // chars would be expected
    assert!(r.read_str().is_err());
}

/// Verify we can advance the reader while holding on to a previously
/// returned slice/string.
#[test]
fn test_mutability_lifetimes() {
    let data = &[0, 2, b'h', b'i', 0, 2, b'h', b'o'];

    let mut r = ZReader::new(data);
    let x = r.read_str().unwrap();
    let y = r.read_str().unwrap();

    assert_eq!("hi", x);
    assert_eq!("ho", y);
}

#[cfg(test)]
mod flexible_codec_tests {
    use super::Reader;
    use crate::codecs::Writer;
    use crate::error::Error;
    use crate::utils::TopicId;

    #[test]
    fn uvarint_boundary_vectors() {
        let cases: &[(u32, &[u8])] = &[
            (0, &[0x00]),
            (127, &[0x7f]),
            (128, &[0x80, 0x01]),
            (16_383, &[0xff, 0x7f]),
            (16_384, &[0x80, 0x80, 0x01]),
            (u32::MAX, &[0xff, 0xff, 0xff, 0xff, 0x0f]),
        ];

        for &(val, expected) in cases {
            let mut buf = Vec::new();
            let mut w = Writer::new(&mut buf, true);
            w.uvarint(val);
            assert_eq!(buf.as_slice(), expected, "encoding {val}");

            let mut r = Reader::new(&buf, true);
            assert_eq!(r.uvarint().unwrap(), val, "decoding {val}");
            assert!(r.is_empty());
        }
    }

    #[test]
    fn uvarint_rejects_overflow_and_truncated() {
        // 5th byte >= 0x10 overflows u32
        let overflow = [0xff, 0xff, 0xff, 0xff, 0x10];
        let mut r = Reader::new(&overflow, true);
        assert!(matches!(r.uvarint(), Err(Error::CodecError)));

        // Continuation bit set on truncated buffer
        let truncated = [0x80, 0x80];
        let mut r = Reader::new(&truncated, true);
        assert!(matches!(r.uvarint(), Err(Error::UnexpectedEOF)));
    }

    #[test]
    fn compact_strings_bytes_arrays_and_nulls() {
        let mut buf = Vec::new();
        {
            let mut w = Writer::new(&mut buf, true);
            w.string("abc").unwrap();
            w.nullable_string(None).unwrap();
            w.nullable_string(Some("")).unwrap();
            w.bytes(b"xy").unwrap();
            w.nullable_bytes(None).unwrap();
            w.array(&[10i32, 20i32], |w, &v| {
                w.i32(v);
                Ok(())
            })
            .unwrap();
            w.nullable_array::<i32, _>(None, |_, _| Ok(())).unwrap();
            w.tags();
        }

        // Compact "abc" is 04 61 62 63; null string is 00; empty string is 01
        assert_eq!(&buf[0..4], &[0x04, b'a', b'b', b'c']);
        assert_eq!(buf[4], 0x00);
        assert_eq!(buf[5], 0x01);

        let mut r = Reader::new(&buf, true);
        assert_eq!(r.string().unwrap(), "abc");
        assert_eq!(r.nullable_string().unwrap(), None);
        assert_eq!(r.nullable_string().unwrap(), Some(""));
        assert_eq!(r.bytes().unwrap(), b"xy");
        assert_eq!(r.nullable_bytes().unwrap(), None);
        assert_eq!(r.array(Reader::i32).unwrap(), vec![10, 20]);
        assert_eq!(r.nullable_array(Reader::i32).unwrap(), None);
        r.skip_tags().unwrap();
        assert!(r.is_empty());

        // Truncating at every single byte offset must fail cleanly without panic.
        for cut in 0..buf.len() {
            let mut r = Reader::new(&buf[..cut], true);
            let res: crate::Result<()> = (|| {
                let _ = r.string()?;
                let _ = r.nullable_string()?;
                let _ = r.nullable_string()?;
                let _ = r.bytes()?;
                let _ = r.nullable_bytes()?;
                let _ = r.array(Reader::i32)?;
                let _ = r.nullable_array(Reader::i32)?;
                r.skip_tags()?;
                Ok(())
            })();
            assert!(res.is_err(), "cut at {cut} must fail");
        }
    }

    #[test]
    fn non_nullable_compact_zero_is_codec_error() {
        let mut r = Reader::new(&[0x00], true);
        assert!(matches!(r.string(), Err(Error::CodecError)));

        let mut r = Reader::new(&[0x00], true);
        assert!(matches!(r.bytes(), Err(Error::CodecError)));

        let mut r = Reader::new(&[0x00], true);
        assert!(matches!(r.array_len(), Err(Error::CodecError)));
    }

    #[test]
    fn request_header_v2_keeps_client_id_classic() {
        let mut buf = Vec::new();
        {
            let mut w = Writer::new(&mut buf, true);
            w.request_header(3, 12, 7, "c").unwrap();
        }
        assert_eq!(
            buf,
            [
                0x00, 0x03, // api_key = 3
                0x00, 0x0c, // api_version = 12
                0x00, 0x00, 0x00, 0x07, // correlation_id = 7
                0x00, 0x01, b'c', // classic NULLABLE_STRING "c"
                0x00, // RequestHeader v2 TAG_BUFFER
            ]
        );
    }

    #[test]
    fn response_header_v1_skips_unknown_tagged_fields() {
        let frame = [
            0x00, 0x00, 0x00, 0x2a, // correlation_id = 42
            0x02, // 2 tagged fields in header
            0x00, 0x02, 0xde, 0xad, // tag 0, len 2
            0x07, 0x01, 0xff, // tag 7, len 1
            0x00, 0x05, // body i16 = 5
            0x01, // 1 tagged field in body
            0x03, 0x03, 0xaa, 0xbb, 0xcc, // tag 3, len 3
        ];

        let mut r = Reader::new(&frame, true);
        assert_eq!(r.response_header(true).unwrap(), 42);
        assert_eq!(r.i16().unwrap(), 5);
        r.skip_tags().unwrap();
        assert!(r.is_empty());
    }

    #[test]
    fn uuid_roundtrip_and_huge_compact_array_no_oom() {
        let id = TopicId::from_bytes([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]);
        let mut buf = Vec::new();
        Writer::new(&mut buf, true).uuid(id);
        let mut r = Reader::new(&buf, true);
        assert_eq!(r.uuid().unwrap(), id);

        // u32::MAX compact array length with empty body -> UnexpectedEOF, no OOM.
        let bogus = [0xff, 0xff, 0xff, 0xff, 0x0f];
        let mut r = Reader::new(&bogus, true);
        assert!(matches!(r.array(Reader::i32), Err(Error::UnexpectedEOF)));
    }
}
