use std::default::Default;
use std::io::{Read, Write};

use crate::error::{Error, Result};
use crate::utils::TopicId;
use byteorder::{BigEndian, ReadBytesExt, WriteBytesExt};

/// Slice/Vec-backed Kafka wire protocol encoder supporting both classic and
/// KIP-482 flexible encodings.
#[allow(dead_code)]
pub(crate) struct Writer<'a> {
    buf: &'a mut Vec<u8>,
    flexible: bool,
}

#[allow(dead_code)]
impl<'a> Writer<'a> {
    #[inline]
    pub(crate) fn new(buf: &'a mut Vec<u8>, flexible: bool) -> Self {
        Self { buf, flexible }
    }

    #[inline]
    pub(crate) fn is_flexible(&self) -> bool {
        self.flexible
    }

    #[inline]
    pub(crate) fn i8(&mut self, v: i8) {
        self.buf.push(v as u8);
    }

    #[inline]
    pub(crate) fn bool(&mut self, v: bool) {
        self.buf.push(u8::from(v));
    }

    #[inline]
    pub(crate) fn i16(&mut self, v: i16) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    #[inline]
    pub(crate) fn i32(&mut self, v: i32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    #[inline]
    pub(crate) fn i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    #[inline]
    pub(crate) fn uuid(&mut self, id: TopicId) {
        self.buf.extend_from_slice(id.as_bytes());
    }

    /// Encodes a 32-bit unsigned varint (LEB128, 1..=5 bytes) as used by KIP-482
    /// compact lengths and tagged fields.
    #[inline]
    pub(crate) fn uvarint(&mut self, mut v: u32) {
        while v >= 0x80 {
            self.buf.push(((v as u8) & 0x7f) | 0x80);
            v >>= 7;
        }
        self.buf.push(v as u8);
    }

    /// Writes a Kafka classic `NULLABLE_STRING` (`i16` length, `-1` for null).
    ///
    /// Per KIP-482, `RequestHeader v2` keeps `client_id` as a classic
    /// `NULLABLE_STRING` even though the request header is flexible.
    pub(crate) fn classic_nullable_string(&mut self, s: Option<&str>) -> Result<()> {
        match s {
            None => {
                self.i16(-1);
                Ok(())
            }
            Some(s) => {
                let len = i16::try_from(s.len()).map_err(|_| Error::CodecError)?;
                self.i16(len);
                self.buf.extend_from_slice(s.as_bytes());
                Ok(())
            }
        }
    }

    /// Writes `RequestHeader v1` (when `!flexible`) or `RequestHeader v2` (when `flexible`).
    pub(crate) fn request_header(
        &mut self,
        api_key: i16,
        api_version: i16,
        correlation_id: i32,
        client_id: &str,
    ) -> Result<()> {
        self.i16(api_key);
        self.i16(api_version);
        self.i32(correlation_id);
        self.classic_nullable_string(Some(client_id))?;
        self.tags();
        Ok(())
    }

    pub(crate) fn string(&mut self, s: &str) -> Result<()> {
        if self.flexible {
            let len = u32::try_from(s.len())
                .ok()
                .and_then(|n| n.checked_add(1))
                .ok_or(Error::CodecError)?;
            self.uvarint(len);
            self.buf.extend_from_slice(s.as_bytes());
        } else {
            let len = i16::try_from(s.len()).map_err(|_| Error::CodecError)?;
            self.i16(len);
            self.buf.extend_from_slice(s.as_bytes());
        }
        Ok(())
    }

    pub(crate) fn nullable_string(&mut self, s: Option<&str>) -> Result<()> {
        match s {
            None => {
                if self.flexible {
                    self.uvarint(0);
                } else {
                    self.i16(-1);
                }
                Ok(())
            }
            Some(s) => self.string(s),
        }
    }

    pub(crate) fn bytes(&mut self, b: &[u8]) -> Result<()> {
        if self.flexible {
            let len = u32::try_from(b.len())
                .ok()
                .and_then(|n| n.checked_add(1))
                .ok_or(Error::CodecError)?;
            self.uvarint(len);
            self.buf.extend_from_slice(b);
        } else {
            let len = i32::try_from(b.len()).map_err(|_| Error::CodecError)?;
            self.i32(len);
            self.buf.extend_from_slice(b);
        }
        Ok(())
    }

    pub(crate) fn nullable_bytes(&mut self, b: Option<&[u8]>) -> Result<()> {
        match b {
            None => {
                if self.flexible {
                    self.uvarint(0);
                } else {
                    self.i32(-1);
                }
                Ok(())
            }
            Some(b) => self.bytes(b),
        }
    }

    pub(crate) fn array_len(&mut self, len: usize) -> Result<()> {
        if self.flexible {
            let n = u32::try_from(len)
                .ok()
                .and_then(|n| n.checked_add(1))
                .ok_or(Error::CodecError)?;
            self.uvarint(n);
        } else {
            let n = i32::try_from(len).map_err(|_| Error::CodecError)?;
            self.i32(n);
        }
        Ok(())
    }

    pub(crate) fn nullable_array_len(&mut self, len: Option<usize>) -> Result<()> {
        match len {
            None => {
                if self.flexible {
                    self.uvarint(0);
                } else {
                    self.i32(-1);
                }
                Ok(())
            }
            Some(n) => self.array_len(n),
        }
    }

    pub(crate) fn array<T, F>(&mut self, items: &[T], mut f: F) -> Result<()>
    where
        F: FnMut(&mut Self, &T) -> Result<()>,
    {
        self.array_len(items.len())?;
        for item in items {
            f(self, item)?;
        }
        Ok(())
    }

    pub(crate) fn nullable_array<T, F>(&mut self, items: Option<&[T]>, mut f: F) -> Result<()>
    where
        F: FnMut(&mut Self, &T) -> Result<()>,
    {
        match items {
            None => self.nullable_array_len(None),
            Some(items) => self.array(items, &mut f),
        }
    }

    /// Writes an empty `TAG_BUFFER` (`0x00`) when encoding a flexible version; no-op otherwise.
    #[inline]
    pub(crate) fn tags(&mut self) {
        if self.flexible {
            self.buf.push(0);
        }
    }
}

// Helper macro to safely convert an usize expression into a signed
// integer.  If the conversion is not possible the macro issues a
// `CodecError`, otherwise returns the expression
// in the requested target type.
macro_rules! try_usize_to_int {
    // ~ $ttype should actually be a 'ty' ... but rust complains for
    // some reason :/
    ($value:expr, $ttype:ident) => {{
        let maxv = $ttype::MAX;
        let x: usize = $value;
        if (x as u64) <= (maxv as u64) {
            x as $ttype
        } else {
            return Err(Error::CodecError);
        }
    }};
}

pub trait ToByte {
    fn encode<T: Write>(&self, buffer: &mut T) -> Result<()>;
}

impl<'a, T: ToByte + 'a + ?Sized> ToByte for &'a T {
    fn encode<W: Write>(&self, buffer: &mut W) -> Result<()> {
        (*self).encode(buffer)
    }
}

impl ToByte for i8 {
    fn encode<T: Write>(&self, buffer: &mut T) -> Result<()> {
        buffer.write_i8(*self).map_err(From::from)
    }
}

impl ToByte for i16 {
    fn encode<T: Write>(&self, buffer: &mut T) -> Result<()> {
        buffer.write_i16::<BigEndian>(*self).map_err(From::from)
    }
}

impl ToByte for i32 {
    fn encode<T: Write>(&self, buffer: &mut T) -> Result<()> {
        buffer.write_i32::<BigEndian>(*self).map_err(From::from)
    }
}

impl ToByte for i64 {
    fn encode<T: Write>(&self, buffer: &mut T) -> Result<()> {
        buffer.write_i64::<BigEndian>(*self).map_err(From::from)
    }
}

impl ToByte for str {
    fn encode<T: Write>(&self, buffer: &mut T) -> Result<()> {
        let l = try_usize_to_int!(self.len(), i16);
        buffer.write_i16::<BigEndian>(l)?;
        buffer.write_all(self.as_bytes()).map_err(From::from)
    }
}

#[test]
fn test_string_too_long() {
    use std::str;

    let s = vec![b'a'; i16::MAX as usize + 1];
    let s = unsafe { str::from_utf8_unchecked(&s) };
    let mut buf = Vec::new();
    assert!(s.encode(&mut buf).is_err());
    assert!(buf.is_empty());
}

impl<V: ToByte> ToByte for [V] {
    fn encode<T: Write>(&self, buffer: &mut T) -> Result<()> {
        encode_as_array(buffer, self, |buffer, x| x.encode(buffer))
    }
}

impl ToByte for [u8] {
    fn encode<T: Write>(&self, buffer: &mut T) -> Result<()> {
        let l = try_usize_to_int!(self.len(), i32);
        buffer.write_i32::<BigEndian>(l)?;
        buffer.write_all(self).map_err(From::from)
    }
}

// ~ this allows to render a slice of various types (typically &str
// and String) as strings
pub struct AsStrings<'a, T>(pub &'a [T]);

impl<'a, T: AsRef<str> + 'a> ToByte for AsStrings<'a, T> {
    fn encode<W: Write>(&self, buffer: &mut W) -> Result<()> {
        encode_as_array(buffer, self.0, |buffer, x| x.as_ref().encode(buffer))
    }
}

/// ~ Renders the length of `xs` to `buffer` as the start of a
/// protocol array and then for each element of `xs` invokes `f`
/// assuming that function will render the element to the buffer.
pub fn encode_as_array<T, F, W>(buffer: &mut W, xs: &[T], mut f: F) -> Result<()>
where
    F: FnMut(&mut W, &T) -> Result<()>,
    W: Write,
{
    let l = try_usize_to_int!(xs.len(), i32);
    buffer.write_i32::<BigEndian>(l)?;
    for x in xs {
        f(buffer, x)?;
    }
    Ok(())
}

// --------------------------------------------------------------------

pub trait FromByte {
    type R: Default + FromByte;

    fn decode<T: Read>(&mut self, buffer: &mut T) -> Result<()>;
    fn decode_new<T: Read>(buffer: &mut T) -> Result<Self::R> {
        let mut temp: Self::R = Default::default();
        match temp.decode(buffer) {
            Ok(()) => Ok(temp),
            Err(e) => Err(e),
        }
    }
}

macro_rules! dec_helper {
    ($val: expr, $dest:expr) => {{
        match $val {
            Ok(val) => {
                *$dest = val;
                Ok(())
            }
            Err(e) => Err(Error::from(e)),
        }
    }};
}
macro_rules! decode {
    ($src:expr, $dest:expr) => {{ dec_helper!($src.read_i8(), $dest) }};
    ($src:expr, $method:ident, $dest:expr) => {{ dec_helper!($src.$method::<BigEndian>(), $dest) }};
}

impl FromByte for i8 {
    type R = i8;

    fn decode<T: Read>(&mut self, buffer: &mut T) -> Result<()> {
        decode!(buffer, self)
    }
}

impl FromByte for i16 {
    type R = i16;

    fn decode<T: Read>(&mut self, buffer: &mut T) -> Result<()> {
        decode!(buffer, read_i16, self)
    }
}

impl FromByte for i32 {
    type R = i32;

    fn decode<T: Read>(&mut self, buffer: &mut T) -> Result<()> {
        decode!(buffer, read_i32, self)
    }
}

impl FromByte for i64 {
    type R = i64;
    fn decode<T: Read>(&mut self, buffer: &mut T) -> Result<()> {
        decode!(buffer, read_i64, self)
    }
}

const MAX_PREALLOC_ELEMS: usize = 1024;
const READ_CHUNK_SIZE: usize = 8 * 1024;

fn read_exact_bounded<T: Read>(buffer: &mut T, length: usize, out: &mut Vec<u8>) -> Result<()> {
    out.reserve(length.min(READ_CHUNK_SIZE));
    let mut chunk = [0u8; READ_CHUNK_SIZE];
    let mut remaining = length;
    while remaining > 0 {
        let to_read = remaining.min(chunk.len());
        match buffer.read(&mut chunk[..to_read])? {
            0 => return Err(Error::UnexpectedEOF),
            n => {
                out.extend_from_slice(&chunk[..n]);
                remaining -= n;
            }
        }
    }
    Ok(())
}

impl FromByte for String {
    type R = String;
    fn decode<T: Read>(&mut self, buffer: &mut T) -> Result<()> {
        let mut length: i16 = 0;
        decode!(buffer, read_i16, &mut length)?;
        if length < -1 {
            return Err(Error::CodecError);
        }
        if length <= 0 {
            return Ok(());
        }
        let mut bytes = Vec::new();
        read_exact_bounded(buffer, length as usize, &mut bytes)?;
        let decoded = String::from_utf8(bytes).map_err(|_| Error::StringDecodeError)?;
        self.push_str(&decoded);
        Ok(())
    }
}

impl<V: FromByte + Default> FromByte for Vec<V> {
    type R = Vec<V>;

    fn decode<T: Read>(&mut self, buffer: &mut T) -> Result<()> {
        let mut length: i32 = 0;
        decode!(buffer, read_i32, &mut length)?;
        if length < -1 {
            return Err(Error::CodecError);
        }
        if length <= 0 {
            return Ok(());
        }
        self.reserve((length as usize).min(MAX_PREALLOC_ELEMS));
        for _ in 0..length {
            let mut e: V = Default::default();
            e.decode(buffer)?;
            self.push(e);
        }
        Ok(())
    }
}

impl FromByte for Vec<u8> {
    type R = Vec<u8>;

    fn decode<T: Read>(&mut self, buffer: &mut T) -> Result<()> {
        let mut length: i32 = 0;
        decode!(buffer, read_i32, &mut length)?;
        if length < -1 {
            return Err(Error::CodecError);
        }
        if length <= 0 {
            return Ok(());
        }
        read_exact_bounded(buffer, length as usize, self)
    }
}

#[test]
fn codec_i8() {
    use std::io::Cursor;
    let mut buf = vec![];
    let orig: i8 = 5;

    // Encode into buffer
    orig.encode(&mut buf).unwrap();
    assert_eq!(buf, [5]);

    // Read from buffer into existing variable
    let mut dec1: i8 = 0;
    dec1.decode(&mut Cursor::new(&buf[..])).unwrap();
    assert_eq!(dec1, orig);

    // Read from buffer into new variable
    let dec2 = i8::decode_new(&mut Cursor::new(&buf[..])).unwrap();
    assert_eq!(dec2, orig);
}

#[test]
fn codec_i16() {
    use std::io::Cursor;
    let mut buf = vec![];
    let orig: i16 = 5;

    // Encode into buffer
    orig.encode(&mut buf).unwrap();
    assert_eq!(buf, [0, 5]);

    // Read from buffer into existing variable
    let mut dec1: i16 = 0;
    dec1.decode(&mut Cursor::new(&buf[..])).unwrap();
    assert_eq!(dec1, orig);

    // Read from buffer into new variable
    let dec2 = i16::decode_new(&mut Cursor::new(&buf[..])).unwrap();
    assert_eq!(dec2, orig);
}

#[test]
fn codec_32() {
    use std::io::Cursor;
    let mut buf = vec![];
    let orig: i32 = 5;

    // Encode into buffer
    orig.encode(&mut buf).unwrap();
    assert_eq!(buf, [0, 0, 0, 5]);

    // Read from buffer into existing variable
    let mut dec1: i32 = 0;
    dec1.decode(&mut Cursor::new(&buf[..])).unwrap();
    assert_eq!(dec1, orig);

    // Read from buffer into new variable
    let dec2 = i32::decode_new(&mut Cursor::new(&buf[..])).unwrap();
    assert_eq!(dec2, orig);
}

#[test]
fn codec_i64() {
    use std::io::Cursor;
    let mut buf = vec![];
    let orig: i64 = 5;

    // Encode into buffer
    orig.encode(&mut buf).unwrap();
    assert_eq!(buf, [0, 0, 0, 0, 0, 0, 0, 5]);

    // Read from buffer into existing variable
    let mut dec1: i64 = 0;
    dec1.decode(&mut Cursor::new(&buf[..])).unwrap();
    assert_eq!(dec1, orig);

    // Read from buffer into new variable
    let dec2 = i64::decode_new(&mut Cursor::new(&buf[..])).unwrap();
    assert_eq!(dec2, orig);
}

#[test]
fn codec_string() {
    use std::io::Cursor;
    let mut buf = vec![];
    let orig = "test".to_owned();

    // Encode into buffer
    orig.encode(&mut buf).unwrap();
    assert_eq!(buf, [0, 4, 116, 101, 115, 116]);

    // Read from buffer into existing variable
    let mut dec1 = String::new();
    dec1.decode(&mut Cursor::new(&buf[..])).unwrap();
    assert_eq!(dec1, orig);

    // Read from buffer into new variable
    let dec2 = String::decode_new(&mut Cursor::new(&buf[..])).unwrap();
    assert_eq!(dec2, orig);
}

#[test]
fn codec_vec_u8() {
    use std::io::Cursor;
    let mut buf = vec![];
    let orig: Vec<u8> = vec![1, 2, 3];

    // Encode into buffer
    orig.encode(&mut buf).unwrap();
    assert_eq!(buf, [0, 0, 0, 3, 1, 2, 3]);

    // Read from buffer into existing variable
    let mut dec1: Vec<u8> = vec![];
    dec1.decode(&mut Cursor::new(&buf[..])).unwrap();
    assert_eq!(dec1, orig);

    // Read from buffer into new variable
    let dec2 = Vec::<u8>::decode_new(&mut Cursor::new(&buf[..])).unwrap();
    assert_eq!(dec2, orig);
}

#[test]
fn codec_as_strings() {
    macro_rules! enc_dec_cmp {
        ($orig:expr) => {{
            use std::io::Cursor;

            let orig = $orig;

            // Encode into buffer
            let mut buf = Vec::new();
            AsStrings(&orig).encode(&mut buf).unwrap();
            assert_eq!(
                buf,
                [
                    0, 0, 0, 2, 0, 3, b'a', b'b', b'c', 0, 4, b'd', b'e', b'f', b'g'
                ]
            );

            // Decode from buffer into existing value
            {
                let mut dec: Vec<String> = Vec::new();
                dec.decode(&mut Cursor::new(&buf[..])).unwrap();
                assert_eq!(dec, orig);
            }

            // Read from buffer into new variable
            {
                let dec = Vec::<String>::decode_new(&mut Cursor::new(&buf[..])).unwrap();
                assert_eq!(dec, orig);
            }
        }};
    }

    {
        // slice of &str
        let orig: &[&str] = &["abc", "defg"];
        enc_dec_cmp!(orig);
    }

    {
        // vec of &str
        let orig: Vec<&str> = vec!["abc", "defg"];
        enc_dec_cmp!(orig);
    }

    {
        // vec of String
        let orig: Vec<String> = vec!["abc".to_owned(), "defg".to_owned()];
        enc_dec_cmp!(orig);
    }
}

#[test]
fn codec_string_invalid_utf8_returns_string_decode_error() {
    use std::io::Cursor;

    let buf = [0u8, 2, 0xff, 0xfe];
    let err = String::decode_new(&mut Cursor::new(&buf[..])).unwrap_err();
    assert!(matches!(err, Error::StringDecodeError));
}

#[test]
fn codec_string_decode_into_non_empty_string() {
    use std::io::Cursor;

    let buf = [0u8, 4, b't', b'e', b's', b't'];
    let mut s = "pre-".to_owned();
    s.decode(&mut Cursor::new(&buf[..])).unwrap();
    assert_eq!(s, "pre-test");
}

#[test]
fn codec_huge_truncated_lengths_fail_without_oom() {
    use std::io::Cursor;

    let bogus = i32::MAX.to_be_bytes();
    assert!(matches!(
        Vec::<u8>::decode_new(&mut Cursor::new(&bogus[..])),
        Err(Error::UnexpectedEOF)
    ));
    assert!(Vec::<i32>::decode_new(&mut Cursor::new(&bogus[..])).is_err());
}
