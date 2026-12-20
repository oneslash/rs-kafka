use crate::codecs::Writer;
use crate::error::{Error, Result};

use super::zreader::Reader;
use super::{API_KEY_SASL_AUTHENTICATE, Request};

#[derive(Debug)]
pub struct SaslAuthenticateRequest<'a> {
    pub auth_bytes: &'a [u8],
}

impl<'a> SaslAuthenticateRequest<'a> {
    pub fn new(auth_bytes: &'a [u8]) -> Self {
        SaslAuthenticateRequest { auth_bytes }
    }
}

impl Request for SaslAuthenticateRequest<'_> {
    const API_KEY: i16 = API_KEY_SASL_AUTHENTICATE;
    const MIN_VERSION: i16 = 2;
    const MAX_VERSION: i16 = 2;
    const FIRST_FLEXIBLE: i16 = 2;

    type Response = SaslAuthenticateResponse;

    fn encode_body(&self, _version: i16, w: &mut Writer<'_>) -> Result<()> {
        w.bytes(self.auth_bytes)?;
        w.tags();
        Ok(())
    }

    fn decode(&self, _version: i16, frame: Vec<u8>) -> Result<Self::Response> {
        let mut r = Reader::new(&frame, true);
        let correlation = r.response_header(true)?;
        let error_code = r.i16()?;
        let error_message = r.nullable_string()?.unwrap_or_default().to_owned();
        let auth_bytes = r.bytes()?.to_vec();
        let session_lifetime_ms = r.i64()?;
        r.skip_tags()?;
        Ok(SaslAuthenticateResponse {
            correlation,
            error_code,
            error_message,
            auth_bytes,
            session_lifetime_ms,
        })
    }
}

// --------------------------------------------------------------------

#[allow(dead_code)]
#[derive(Default, Debug)]
pub struct SaslAuthenticateResponse {
    pub correlation: i32,
    pub error_code: i16,
    pub error_message: String,
    pub auth_bytes: Vec<u8>,
    pub session_lifetime_ms: i64,
}

impl SaslAuthenticateResponse {
    pub fn check_error(&self) -> Result<()> {
        match Error::from_protocol(self.error_code) {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

// --------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use crate::codecs::Writer;
    use crate::protocol::{Request, encode_request};

    use super::SaslAuthenticateRequest;

    #[test]
    fn test_sasl_authenticate_request_v2_encoding() {
        let req = SaslAuthenticateRequest::new(b"token");
        let frame = encode_request(&req, 2, 123, "test-client").unwrap();

        let mut expected_body = Vec::new();
        {
            let mut w = Writer::new(&mut expected_body, true);
            w.request_header(36, 2, 123, "test-client").unwrap();
            w.bytes(b"token").unwrap();
            w.tags();
        }
        assert_eq!(&frame[4..], expected_body.as_slice());
    }

    #[test]
    fn test_sasl_authenticate_response_v2_decoding_null_error_message() {
        let mut buf = Vec::new();
        {
            let mut w = Writer::new(&mut buf, true);
            w.i32(456);
            w.tags(); // ResponseHeader v1
            w.i16(0);
            w.nullable_string(None).unwrap();
            w.bytes(&[]).unwrap();
            w.i64(0);
            w.tags();
        }

        let resp = SaslAuthenticateRequest::new(&[]).decode(2, buf).unwrap();
        assert_eq!(resp.correlation, 456);
        assert_eq!(resp.error_code, 0);
        assert_eq!(resp.error_message, "");
        assert!(resp.auth_bytes.is_empty());
        assert_eq!(resp.session_lifetime_ms, 0);
    }

    #[test]
    fn test_sasl_authenticate_response_v2_decoding_error_message_present() {
        let mut buf = Vec::new();
        {
            let mut w = Writer::new(&mut buf, true);
            w.i32(789);
            w.tags(); // ResponseHeader v1
            w.i16(34);
            w.nullable_string(Some("Illegal state")).unwrap();
            w.bytes(&[]).unwrap();
            w.i64(3_600_000);
            w.tags();
        }

        let resp = SaslAuthenticateRequest::new(&[]).decode(2, buf).unwrap();
        assert_eq!(resp.correlation, 789);
        assert_eq!(resp.error_code, 34);
        assert_eq!(resp.error_message, "Illegal state");
        assert!(resp.auth_bytes.is_empty());
        assert_eq!(resp.session_lifetime_ms, 3_600_000);
    }
}
