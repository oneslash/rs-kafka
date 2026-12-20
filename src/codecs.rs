use std::io::Write;

use crate::error::{Error, Result};
use crate::utils::TopicId;
use byteorder::{BigEndian, WriteBytesExt};

/// Slice/Vec-backed Kafka wire protocol encoder supporting both classic and
/// KIP-482 flexible encodings.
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

// Legacy `ToByte` trait kept temporarily for `records.rs` and existing test helpers;
// removed once all RPCs are on flexible versions.
macro_rules! try_usize_to_int {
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

impl ToByte for [u8] {
    fn encode<T: Write>(&self, buffer: &mut T) -> Result<()> {
        let l = try_usize_to_int!(self.len(), i32);
        buffer.write_i32::<BigEndian>(l)?;
        buffer.write_all(self).map_err(From::from)
    }
}
