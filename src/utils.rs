//! Some utility structures
//!
//! This module is _not_ exposed to the public directly.

use std::borrow::Cow;
use std::fmt;

/// A retrieved offset for a particular partition in the context of an
/// already known topic.
#[derive(Debug, Hash, PartialEq, Eq)]
pub struct PartitionOffset {
    pub offset: i64,
    pub partition: i32,
}

/// A retrieved offset for a particular partition in the context of an
/// already known topic, specific to a timestamp.
#[derive(Debug, Hash, PartialEq, Eq)]
pub struct TimestampedPartitionOffset {
    pub offset: i64,
    pub partition: i32,
    pub time: i64,
}

/// A Kafka record header (KIP-82) carrying a UTF-8 key and an optional byte
/// value.
///
/// Duplicate header keys within a single record are allowed by Kafka and
/// preserve wire order. A `None` value represents a Kafka `null` header value,
/// distinct from `Some(&[])` (a present zero-length value).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header<'a> {
    /// The header key.
    ///
    /// On consume, invalid UTF-8 bytes from a broker are decoded lossily via
    /// [`String::from_utf8_lossy`] (matching Apache Kafka's Java client), while
    /// valid UTF-8 keys borrow directly from the fetch response buffer.
    pub key: Cow<'a, str>,
    /// The header value, or `None` if the header value is Kafka `null`.
    pub value: Option<Cow<'a, [u8]>>,
}

impl<'a> Header<'a> {
    /// Creates a header with a present value (which may be empty).
    #[inline]
    #[must_use]
    pub fn new(key: impl Into<Cow<'a, str>>, value: impl Into<Cow<'a, [u8]>>) -> Self {
        Self {
            key: key.into(),
            value: Some(value.into()),
        }
    }

    /// Creates a header with a Kafka `null` (`None`) value.
    #[inline]
    #[must_use]
    pub fn null(key: impl Into<Cow<'a, str>>) -> Self {
        Self {
            key: key.into(),
            value: None,
        }
    }

    /// Converts this header into an owned `'static` header.
    #[inline]
    #[must_use]
    pub fn into_owned(self) -> Header<'static> {
        Header {
            key: Cow::Owned(self.key.into_owned()),
            value: self.value.map(|v| Cow::Owned(v.into_owned())),
        }
    }
}

/// The timestamp semantics of a fetched Kafka record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum TimestampType {
    /// Timestamp was assigned by the producer when the record was created.
    CreateTime,
    /// Timestamp was assigned by the broker when the batch was appended to the log.
    LogAppendTime,
}

/// A 16-byte Kafka topic identifier (UUID, KIP-516).
///
/// The all-zero value (`TopicId::ZERO`) represents an absent or unknown topic ID.
/// `Display` formats the ID using Apache Kafka's URL-safe base64 representation
/// without padding, matching `kafka-topics.sh --describe`.
#[derive(Copy, Clone, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TopicId([u8; 16]);

impl TopicId {
    /// The all-zero sentinel topic ID meaning "no ID".
    pub const ZERO: Self = Self([0; 16]);

    /// Constructs a `TopicId` from its raw 16-byte big-endian UUID bytes.
    #[inline]
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// Returns the raw 16-byte big-endian UUID bytes.
    #[inline]
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    /// Returns `true` if this ID is the all-zero sentinel.
    #[inline]
    #[must_use]
    pub const fn is_zero(self) -> bool {
        let mut i = 0;
        while i < 16 {
            if self.0[i] != 0 {
                return false;
            }
            i += 1;
        }
        true
    }
}

const BASE64URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

impl fmt::Display for TopicId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut out = [0u8; 22];
        let mut o = 0;
        let b = &self.0;
        for chunk in b[..15].as_chunks::<3>().0 {
            let n = (u32::from(chunk[0]) << 16) | (u32::from(chunk[1]) << 8) | u32::from(chunk[2]);
            out[o] = BASE64URL[((n >> 18) & 0x3f) as usize];
            out[o + 1] = BASE64URL[((n >> 12) & 0x3f) as usize];
            out[o + 2] = BASE64URL[((n >> 6) & 0x3f) as usize];
            out[o + 3] = BASE64URL[(n & 0x3f) as usize];
            o += 4;
        }
        // Final byte (index 15): 6 high bits + 2 low bits shifted left by 4 (no padding).
        let last = b[15];
        out[20] = BASE64URL[(last >> 2) as usize];
        out[21] = BASE64URL[((last & 0x03) << 4) as usize];
        // SAFETY: `BASE64URL` contains only ASCII bytes.
        let s = std::str::from_utf8(&out).expect("base64url alphabet is ASCII");
        f.write_str(s)
    }
}

impl fmt::Debug for TopicId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TopicId({self})")
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use super::{Header, TopicId};

    #[test]
    fn topic_id_zero_and_base64url_display() {
        assert!(TopicId::ZERO.is_zero());
        assert_eq!(TopicId::ZERO.as_bytes(), &[0u8; 16]);
        assert_eq!(TopicId::ZERO.to_string(), "AAAAAAAAAAAAAAAAAAAAAA");
        assert_eq!(
            format!("{:?}", TopicId::ZERO),
            "TopicId(AAAAAAAAAAAAAAAAAAAAAA)"
        );

        let id = TopicId::from_bytes([
            0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d,
            0x0e, 0x0f,
        ]);
        assert!(!id.is_zero());
        assert_eq!(id.as_bytes()[15], 0x0f);
        // Standard RFC 4648 base64url(00..=0f) without trailing "==":
        assert_eq!(id.to_string(), "AAECAwQFBgcICQoLDA0ODw");

        // All 0xff exercises `_` (index 63) in the URL-safe alphabet.
        let all_ff = TopicId::from_bytes([0xff; 16]);
        assert_eq!(all_ff.to_string(), "_____________________w");

        // 0xfb 0xef 0xbe repeats 6-bit index 62 (`-`), plus final byte 0xf8 -> `-A`.
        let minus_id = TopicId::from_bytes([
            0xfb, 0xef, 0xbe, 0xfb, 0xef, 0xbe, 0xfb, 0xef, 0xbe, 0xfb, 0xef, 0xbe, 0xfb, 0xef,
            0xbe, 0xf8,
        ]);
        assert_eq!(minus_id.to_string(), "---------------------A");
    }

    #[test]
    fn header_constructors_and_into_owned() {
        let present = Header::new("k", b"v".as_slice());
        assert_eq!(present.key, "k");
        assert_eq!(present.value.as_deref(), Some(b"v".as_slice()));
        let owned = present.into_owned();
        assert!(matches!(owned.key, Cow::Owned(_)));
        assert!(matches!(owned.value, Some(Cow::Owned(_))));

        let null_hdr = Header::null("empty-val");
        assert_eq!(null_hdr.key, "empty-val");
        assert_eq!(null_hdr.value, None);
        let owned_null = null_hdr.into_owned();
        assert_eq!(owned_null.key, "empty-val");
        assert_eq!(owned_null.value, None);
    }
}
