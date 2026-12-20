use crate::codecs::Writer;
use crate::error::{Error, Result};

use super::zreader::Reader;
use super::{API_KEY_SASL_HANDSHAKE, Request};

#[derive(Debug)]
pub struct SaslHandshakeRequest<'a> {
    pub mechanism: &'a str,
}

impl<'a> SaslHandshakeRequest<'a> {
    pub fn new(mechanism: &'a str) -> Self {
        SaslHandshakeRequest { mechanism }
    }
}

impl Request for SaslHandshakeRequest<'_> {
    const API_KEY: i16 = API_KEY_SASL_HANDSHAKE;
    const MIN_VERSION: i16 = 1;
    const MAX_VERSION: i16 = 1;
    const FIRST_FLEXIBLE: i16 = i16::MAX;

    type Response = SaslHandshakeResponse;

    fn encode_body(&self, _version: i16, w: &mut Writer<'_>) -> Result<()> {
        w.string(self.mechanism)
    }

    fn decode(&self, _version: i16, frame: Vec<u8>) -> Result<Self::Response> {
        let mut r = Reader::new(&frame, false);
        let correlation = r.response_header(false)?;
        let error_code = r.i16()?;
        let enabled_mechanisms = r.array(|r| Ok(r.string()?.to_owned()))?;
        Ok(SaslHandshakeResponse {
            correlation,
            error_code,
            enabled_mechanisms,
        })
    }
}

// --------------------------------------------------------------------

#[allow(dead_code)]
#[derive(Default, Debug)]
pub struct SaslHandshakeResponse {
    pub correlation: i32,
    pub error_code: i16,
    pub enabled_mechanisms: Vec<String>,
}

impl SaslHandshakeResponse {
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

    use super::SaslHandshakeRequest;

    #[test]
    fn test_sasl_handshake_request_v1_encoding() {
        let req = SaslHandshakeRequest::new("PLAIN");
        let frame = encode_request(&req, 1, 123, "test-client").unwrap();

        let mut expected_body = Vec::new();
        {
            let mut w = Writer::new(&mut expected_body, false);
            w.i16(17);
            w.i16(1);
            w.i32(123);
            w.string("test-client").unwrap();
            w.string("PLAIN").unwrap();
        }
        assert_eq!(&frame[4..], expected_body.as_slice());
    }

    #[test]
    fn test_sasl_handshake_response_v1_decoding() {
        let mut buf = Vec::new();
        {
            let mut w = Writer::new(&mut buf, false);
            w.i32(456);
            w.i16(0);
            w.array(&["PLAIN", "SCRAM-SHA-256"], |w, m| w.string(m))
                .unwrap();
        }

        let resp = SaslHandshakeRequest::new("PLAIN").decode(1, buf).unwrap();
        assert_eq!(resp.correlation, 456);
        assert_eq!(resp.error_code, 0);
        assert_eq!(resp.enabled_mechanisms, ["PLAIN", "SCRAM-SHA-256"]);
    }
}
