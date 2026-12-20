use std::io;
use std::net::TcpStream;
use std::sync::Arc;

use ::rustls::client::WebPkiServerVerifier;
use ::rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use ::rustls::crypto::CryptoProvider;
use ::rustls::{ClientConfig, RootCertStore};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use tracing::{debug, warn};

use crate::error::{Result, TlsError};

pub(super) type RustlsStream = ::rustls::StreamOwned<::rustls::ClientConnection, TcpStream>;

#[derive(Clone)]
pub(super) struct RustlsConnector {
    config_verify_hostname: Arc<ClientConfig>,
    config_no_hostname_verification: Arc<ClientConfig>,
}

impl RustlsConnector {
    fn client_config(&self, verify_hostname: bool) -> Arc<ClientConfig> {
        if verify_hostname {
            self.config_verify_hostname.clone()
        } else {
            self.config_no_hostname_verification.clone()
        }
    }
}

#[derive(Debug)]
struct NoHostnameVerification {
    inner: Arc<WebPkiServerVerifier>,
}

impl ServerCertVerifier for NoHostnameVerification {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, ::rustls::Error> {
        match self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        ) {
            Ok(v) => Ok(v),
            Err(::rustls::Error::InvalidCertificate(
                ::rustls::CertificateError::NotValidForName
                | ::rustls::CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            Err(e) => Err(e),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &::rustls::DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, ::rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &::rustls::DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, ::rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<::rustls::SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

pub(super) fn build_connector(
    include_native_roots: bool,
    include_webpki_roots_if_no_native_roots: bool,
    extra_root_certs: &[CertificateDer<'static>],
    client_cert_chain: Option<Vec<CertificateDer<'static>>>,
    client_key: Option<PrivateKeyDer<'static>>,
    alpn_protocols: Vec<Vec<u8>>,
) -> Result<RustlsConnector> {
    let roots = build_root_store(
        include_native_roots,
        include_webpki_roots_if_no_native_roots,
        extra_root_certs,
    )?;

    let roots = Arc::new(roots);
    let provider = CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(::rustls::crypto::aws_lc_rs::default_provider()));

    let webpki_verifier = WebPkiServerVerifier::builder_with_provider(roots, Arc::clone(&provider))
        .build()
        .map_err(|e| crate::Error::Tls(TlsError::VerifierBuildFailed(Box::new(e))))?;

    let client_key_for_verify = client_key.as_ref().map(PrivateKeyDer::clone_key);

    let mut config_verify_hostname = finish_client_config(
        ClientConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .map_err(|e| crate::Error::Tls(TlsError::ClientConfigFailed(Box::new(e))))?
            .with_webpki_verifier(webpki_verifier.clone()),
        client_cert_chain.clone(),
        client_key_for_verify,
    )?;

    let mut config_no_hostname_verification = finish_client_config(
        ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| crate::Error::Tls(TlsError::ClientConfigFailed(Box::new(e))))?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoHostnameVerification {
                inner: webpki_verifier,
            })),
        client_cert_chain,
        client_key,
    )?;

    config_verify_hostname
        .alpn_protocols
        .clone_from(&alpn_protocols);
    config_no_hostname_verification.alpn_protocols = alpn_protocols;

    Ok(RustlsConnector {
        config_verify_hostname: Arc::new(config_verify_hostname),
        config_no_hostname_verification: Arc::new(config_no_hostname_verification),
    })
}

fn build_root_store(
    include_native_roots: bool,
    include_webpki_roots_if_no_native_roots: bool,
    extra_root_certs: &[CertificateDer<'static>],
) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();

    // Precedence:
    // 1) User-provided roots (append).
    // 2) Native roots (default).
    // 3) webpki-roots fallback if native roots are unavailable.
    if !extra_root_certs.is_empty() {
        let (added, invalid) = roots.add_parsable_certificates(extra_root_certs.iter().cloned());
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
        let rustls_native_certs::CertificateResult { certs, errors, .. } =
            rustls_native_certs::load_native_certs();

        let (added, invalid) = roots.add_parsable_certificates(certs);
        debug!(
            "Loaded native root certificates: added={}, ignored_invalid={}",
            added, invalid
        );

        if !errors.is_empty() {
            debug!(
                "Errors while loading native root certificates: {}",
                errors.len()
            );
        }
    }

    if roots.is_empty() && include_webpki_roots_if_no_native_roots {
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }

    if roots.is_empty() {
        return Err(crate::Error::Tls(TlsError::NoRootCertificates));
    }

    Ok(roots)
}

fn finish_client_config(
    builder: ::rustls::ConfigBuilder<ClientConfig, ::rustls::client::WantsClientCert>,
    client_cert_chain: Option<Vec<CertificateDer<'static>>>,
    client_key: Option<PrivateKeyDer<'static>>,
) -> Result<ClientConfig> {
    let mut config = match (client_cert_chain, client_key) {
        (Some(chain), Some(key)) => builder
            .with_client_auth_cert(chain, key)
            .map_err(|e| crate::Error::Tls(TlsError::ClientAuthConfigFailed(Box::new(e))))?,
        (None, None) => builder.with_no_client_auth(),
        _ => return Err(crate::Error::Tls(TlsError::IncompleteClientAuthConfig)),
    };
    config.enable_sni = true;
    Ok(config)
}

pub(super) fn connect(
    connector: &RustlsConnector,
    server_name: ServerName<'static>,
    tcp: TcpStream,
    verify_hostname: bool,
) -> Result<RustlsStream> {
    let config = connector.client_config(verify_hostname);

    let conn = ::rustls::ClientConnection::new(config, server_name)
        .map_err(|e| crate::Error::Tls(TlsError::ClientConfigFailed(Box::new(e))))?;

    let mut tls_stream = ::rustls::StreamOwned::new(conn, tcp);

    // Force the handshake now so errors are surfaced during connection establishment.
    while tls_stream.conn.is_handshaking() {
        match tls_stream.conn.complete_io(&mut tls_stream.sock) {
            Ok(_) => {}
            Err(io_err) => {
                return Err(match try_map_io_error(io_err) {
                    Ok(mapped) => mapped,
                    Err(io_err) => crate::Error::Io(io_err),
                });
            }
        }
    }

    Ok(tls_stream)
}

pub(super) fn try_map_io_error(err: io::Error) -> std::result::Result<crate::Error, io::Error> {
    let is_rustls_err = err.kind() == io::ErrorKind::InvalidData
        && matches!(err.get_ref(), Some(inner) if inner.is::<::rustls::Error>());
    if is_rustls_err {
        let rustls_err = err
            .into_inner()
            .and_then(|inner| inner.downcast::<::rustls::Error>().ok())
            .expect("inner error type verified above");
        return Ok(crate::Error::Tls(TlsError::HandshakeFailed(rustls_err)));
    }
    Err(err)
}
