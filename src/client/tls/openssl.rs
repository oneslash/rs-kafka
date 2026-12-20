use std::collections::HashSet;
use std::fmt;
use std::io;
use std::net::TcpStream;

use ::openssl::ec::EcKey;
use ::openssl::error::ErrorStack;
use ::openssl::pkey::{PKey, Private};
use ::openssl::rsa::Rsa;
use ::openssl::ssl::{
    ErrorCode, HandshakeError, SslConnector, SslMethod, SslStream, SslVerifyMode, SslVersion,
};
use ::openssl::x509::store::X509StoreBuilder;
use ::openssl::x509::{X509, X509VerifyResult};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tracing::warn;

use crate::error::{Result, TlsError};

pub(super) type OpenSslStream = SslStream<TcpStream>;

#[derive(Clone)]
pub(super) struct OpenSslConnector {
    connector: SslConnector,
}

pub(super) fn build_connector(
    include_native_roots: bool,
    extra_root_certs: &[CertificateDer<'static>],
    client_cert_chain: Option<Vec<CertificateDer<'static>>>,
    client_key: Option<PrivateKeyDer<'static>>,
    alpn_protocols: &[Vec<u8>],
) -> Result<OpenSslConnector> {
    let mut builder = SslConnector::builder(SslMethod::tls_client())
        .map_err(|e| crate::Error::Tls(TlsError::ClientConfigFailed(Box::new(e))))?;

    builder
        .set_min_proto_version(Some(SslVersion::TLS1_2))
        .map_err(|e| crate::Error::Tls(TlsError::ClientConfigFailed(Box::new(e))))?;
    builder.set_verify(SslVerifyMode::PEER);

    let store = build_root_store(include_native_roots, extra_root_certs)?;
    builder.set_cert_store(store);

    configure_client_auth(&mut builder, client_cert_chain, client_key)?;
    configure_alpn(&mut builder, alpn_protocols)?;

    Ok(OpenSslConnector {
        connector: builder.build(),
    })
}

fn build_root_store(
    include_native_roots: bool,
    extra_root_certs: &[CertificateDer<'static>],
) -> Result<::openssl::x509::store::X509Store> {
    let mut store_builder = X509StoreBuilder::new()
        .map_err(|e| crate::Error::Tls(TlsError::VerifierBuildFailed(Box::new(e))))?;

    if !extra_root_certs.is_empty() {
        let mut seen_der = HashSet::new();
        let mut added = 0usize;
        let mut invalid = 0usize;

        for cert_der in extra_root_certs {
            match X509::from_der(cert_der.as_ref()) {
                Ok(x509) => {
                    let canonical = x509.to_der().unwrap_or_else(|_| cert_der.as_ref().to_vec());
                    if seen_der.insert(canonical) {
                        store_builder.add_cert(x509).map_err(|e| {
                            crate::Error::Tls(TlsError::VerifierBuildFailed(Box::new(e)))
                        })?;
                    }
                    added += 1;
                }
                Err(_) => {
                    invalid += 1;
                }
            }
        }

        if invalid > 0 {
            warn!(
                "Ignored {} invalid user-provided CA certificate(s) (added={})",
                invalid, added
            );
        }
        if added == 0 {
            return Err(crate::Error::Tls(TlsError::CaCertParseFailed(
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "no valid CA certificates could be parsed from user-provided PEM",
                ),
            )));
        }
    }

    if include_native_roots {
        store_builder
            .set_default_paths()
            .map_err(|e| crate::Error::Tls(TlsError::VerifierBuildFailed(Box::new(e))))?;
    } else if extra_root_certs.is_empty() {
        return Err(crate::Error::Tls(TlsError::NoRootCertificates));
    }

    Ok(store_builder.build())
}

fn configure_client_auth(
    builder: &mut ::openssl::ssl::SslConnectorBuilder,
    client_cert_chain: Option<Vec<CertificateDer<'static>>>,
    client_key: Option<PrivateKeyDer<'static>>,
) -> Result<()> {
    match (client_cert_chain, client_key) {
        (Some(chain), Some(key)) => {
            let mut certs = Vec::with_capacity(chain.len());
            for cert_der in chain {
                let x509 = X509::from_der(cert_der.as_ref()).map_err(|e| {
                    crate::Error::Tls(TlsError::ClientAuthConfigFailed(Box::new(e)))
                })?;
                certs.push(x509);
            }

            let mut certs_iter = certs.into_iter();
            let leaf = certs_iter
                .next()
                .ok_or(crate::Error::Tls(TlsError::NoCertificatesFound))?;
            builder
                .set_certificate(&leaf)
                .map_err(|e| crate::Error::Tls(TlsError::ClientAuthConfigFailed(Box::new(e))))?;
            for intermediate in certs_iter {
                builder.add_extra_chain_cert(intermediate).map_err(|e| {
                    crate::Error::Tls(TlsError::ClientAuthConfigFailed(Box::new(e)))
                })?;
            }

            let pkey = load_private_key(&key)
                .map_err(|e| crate::Error::Tls(TlsError::ClientAuthConfigFailed(Box::new(e))))?;
            builder
                .set_private_key(&pkey)
                .map_err(|e| crate::Error::Tls(TlsError::ClientAuthConfigFailed(Box::new(e))))?;
            builder
                .check_private_key()
                .map_err(|e| crate::Error::Tls(TlsError::ClientAuthConfigFailed(Box::new(e))))?;
            Ok(())
        }
        (None, None) => Ok(()),
        _ => Err(crate::Error::Tls(TlsError::IncompleteClientAuthConfig)),
    }
}

fn load_private_key(
    key: &PrivateKeyDer<'static>,
) -> std::result::Result<PKey<Private>, ErrorStack> {
    match key {
        PrivateKeyDer::Pkcs8(k) => PKey::private_key_from_pkcs8(k.secret_pkcs8_der()),
        PrivateKeyDer::Pkcs1(k) => {
            Rsa::private_key_from_der(k.secret_pkcs1_der()).and_then(PKey::from_rsa)
        }
        PrivateKeyDer::Sec1(k) => {
            EcKey::private_key_from_der(k.secret_sec1_der()).and_then(PKey::from_ec_key)
        }
        _ => PKey::private_key_from_der(key.secret_der()),
    }
}

fn configure_alpn(
    builder: &mut ::openssl::ssl::SslConnectorBuilder,
    alpn_protocols: &[Vec<u8>],
) -> Result<()> {
    if alpn_protocols.is_empty() {
        return Ok(());
    }

    let mut wire = Vec::new();
    for proto in alpn_protocols {
        if proto.is_empty() {
            return Err(crate::Error::Tls(TlsError::ClientConfigFailed(Box::new(
                io::Error::new(io::ErrorKind::InvalidInput, "ALPN protocol cannot be empty"),
            ))));
        }
        let len = u8::try_from(proto.len()).map_err(|_| {
            crate::Error::Tls(TlsError::ClientConfigFailed(Box::new(io::Error::new(
                io::ErrorKind::InvalidInput,
                "ALPN protocol exceeds 255 bytes",
            ))))
        })?;
        wire.push(len);
        wire.extend_from_slice(proto);
    }

    builder
        .set_alpn_protos(&wire)
        .map_err(|e| crate::Error::Tls(TlsError::ClientConfigFailed(Box::new(e))))
}

#[derive(Debug)]
struct HandshakeVerifyError {
    verify_result: X509VerifyResult,
    source: ::openssl::ssl::Error,
}

impl fmt::Display for HandshakeVerifyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.source, self.verify_result)
    }
}

impl std::error::Error for HandshakeVerifyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

pub(super) fn connect(
    connector: &OpenSslConnector,
    server_name: &ServerName<'static>,
    tcp: TcpStream,
    verify_hostname: bool,
) -> Result<OpenSslStream> {
    let mut config = connector
        .connector
        .configure()
        .map_err(|e| crate::Error::Tls(TlsError::ClientConfigFailed(Box::new(e))))?;
    config.set_verify_hostname(verify_hostname);

    let domain = server_name.to_str();
    match config.connect(&domain, tcp) {
        Ok(stream) => Ok(stream),
        Err(HandshakeError::SetupFailure(err)) => Err(crate::Error::Tls(
            TlsError::ClientConfigFailed(Box::new(err)),
        )),
        Err(HandshakeError::Failure(mid)) => {
            let verify_result = mid.ssl().verify_result();
            match mid.into_error().into_io_error() {
                Ok(io_err) => Err(crate::Error::Io(io_err)),
                Err(ssl_err) if is_unexpected_eof(&ssl_err) => Err(crate::Error::Io(
                    io::Error::new(io::ErrorKind::UnexpectedEof, ssl_err),
                )),
                Err(ssl_err) if verify_result != X509VerifyResult::OK => Err(crate::Error::Tls(
                    TlsError::HandshakeFailed(Box::new(HandshakeVerifyError {
                        verify_result,
                        source: ssl_err,
                    })),
                )),
                Err(ssl_err) => Err(crate::Error::Tls(TlsError::HandshakeFailed(Box::new(
                    ssl_err,
                )))),
            }
        }
        Err(HandshakeError::WouldBlock(mid)) => {
            let io_err = match mid.into_error().into_io_error() {
                Ok(io_err) => io_err,
                Err(ssl_err) => io::Error::new(io::ErrorKind::WouldBlock, ssl_err),
            };
            Err(crate::Error::Io(io_err))
        }
    }
}

pub(super) fn try_map_io_error(err: io::Error) -> std::result::Result<crate::Error, io::Error> {
    let is_ssl_err = err.kind() == io::ErrorKind::Other
        && matches!(err.get_ref(), Some(inner) if inner.is::<::openssl::ssl::Error>());
    if is_ssl_err {
        let ssl_err = err
            .into_inner()
            .and_then(|inner| inner.downcast::<::openssl::ssl::Error>().ok())
            .expect("inner error type verified above");
        if is_unexpected_eof(&ssl_err) {
            return Ok(crate::Error::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                ssl_err,
            )));
        }
        return Ok(crate::Error::Tls(TlsError::HandshakeFailed(ssl_err)));
    }
    Err(err)
}

fn is_unexpected_eof(err: &::openssl::ssl::Error) -> bool {
    // OpenSSL 3.x reports a TCP EOF during handshake as SSL_ERROR_SYSCALL with no inner io::Error.
    if err.code() == ErrorCode::SYSCALL && err.io_error().is_none() {
        return true;
    }

    err.ssl_error().is_some_and(|stack| {
        stack.errors().iter().any(|e| {
            // OpenSSL 3+ reports peer disconnect without close_notify as
            // ERR_LIB_SSL (20) / SSL_R_UNEXPECTED_EOF_WHILE_READING (294).
            e.reason() == Some("unexpected eof while reading")
                || (e.library_code() == 20 && e.reason_code() == 294)
        })
    })
}
