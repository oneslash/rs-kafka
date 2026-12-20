//! TLS (Transport Layer Security) configuration and stream setup for the synchronous client.
//!
//! This module is compiled when either the `rustls` (enabled by default via `security`) or
//! `openssl` feature is enabled.

use std::fmt;
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::path::Path;

use rustls_pki_types::pem::{self, PemObject};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tracing::debug;

use crate::error::{Result, TlsError};

#[cfg(feature = "openssl")]
mod openssl;
#[cfg(feature = "rustls")]
mod rustls;

/// The TLS implementation used by a [`TlsConnector`].
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TlsBackend {
    /// Pure-Rust TLS backend powered by `rustls`.
    #[cfg(feature = "rustls")]
    Rustls,
    /// OpenSSL TLS backend powered by `openssl`.
    #[cfg(feature = "openssl")]
    OpenSsl,
}

impl Default for TlsBackend {
    /// Returns the default TLS backend for the enabled crate features.
    ///
    /// Uses [`TlsBackend::Rustls`] whenever the `rustls` feature is enabled (including when both
    /// `rustls` and `openssl` are enabled), otherwise [`TlsBackend::OpenSsl`].
    fn default() -> Self {
        #[cfg(feature = "rustls")]
        {
            Self::Rustls
        }
        #[cfg(all(not(feature = "rustls"), feature = "openssl"))]
        {
            Self::OpenSsl
        }
    }
}

pub(crate) enum TlsStream {
    #[cfg(feature = "rustls")]
    Rustls(Box<self::rustls::RustlsStream>),
    #[cfg(feature = "openssl")]
    OpenSsl(self::openssl::OpenSslStream),
}

impl TlsStream {
    pub(crate) fn get_ref(&self) -> &TcpStream {
        match self {
            #[cfg(feature = "rustls")]
            Self::Rustls(stream) => stream.get_ref(),
            #[cfg(feature = "openssl")]
            Self::OpenSsl(stream) => stream.get_ref(),
        }
    }
}

impl Read for TlsStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            #[cfg(feature = "rustls")]
            Self::Rustls(stream) => stream.read(buf),
            #[cfg(feature = "openssl")]
            Self::OpenSsl(stream) => stream.read(buf),
        }
    }
}

impl Write for TlsStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            #[cfg(feature = "rustls")]
            Self::Rustls(stream) => stream.write(buf),
            #[cfg(feature = "openssl")]
            Self::OpenSsl(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            #[cfg(feature = "rustls")]
            Self::Rustls(stream) => stream.flush(),
            #[cfg(feature = "openssl")]
            Self::OpenSsl(stream) => stream.flush(),
        }
    }
}

/// A TLS connector configuration.
///
/// This type is intentionally backend-agnostic: callers configure the expected trust roots,
/// optional client authentication (mTLS), and other knobs without interacting with `rustls` or
/// `openssl` types directly.
#[derive(Clone)]
pub struct TlsConnector {
    inner: TlsConnectorInner,
}

#[derive(Clone)]
enum TlsConnectorInner {
    #[cfg(feature = "rustls")]
    Rustls(self::rustls::RustlsConnector),
    #[cfg(feature = "openssl")]
    OpenSsl(self::openssl::OpenSslConnector),
}

impl fmt::Debug for TlsConnector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TlsConnector {{ backend: {:?} }}", self.backend())
    }
}

impl Default for TlsConnector {
    fn default() -> Self {
        // Default configuration: trust native/default roots (with a `webpki-roots` fallback on
        // `rustls` when system roots are unavailable).
        //
        // Any failure is treated as a hard error in the builder; here we choose a configuration
        // that should always be buildable.
        TlsConnectorBuilder::new()
            .build()
            .expect("default TLS connector must be buildable")
    }
}

impl TlsConnector {
    #[must_use]
    pub fn builder() -> TlsConnectorBuilder {
        TlsConnectorBuilder::new()
    }

    /// Returns the TLS backend used by this connector.
    #[must_use]
    pub fn backend(&self) -> TlsBackend {
        match &self.inner {
            #[cfg(feature = "rustls")]
            TlsConnectorInner::Rustls(_) => TlsBackend::Rustls,
            #[cfg(feature = "openssl")]
            TlsConnectorInner::OpenSsl(_) => TlsBackend::OpenSsl,
        }
    }
}

#[derive(Debug)]
pub(super) struct ClientAuth {
    pub(super) cert_chain: Vec<CertificateDer<'static>>,
    pub(super) key: PrivateKeyDer<'static>,
}

/// Builder for [`TlsConnector`].
#[derive(Debug)]
pub struct TlsConnectorBuilder {
    backend: TlsBackend,
    include_native_roots: bool,
    #[cfg_attr(not(feature = "rustls"), allow(dead_code))]
    include_webpki_roots_if_no_native_roots: bool,
    extra_root_certs: Vec<CertificateDer<'static>>,
    client_auth: Option<ClientAuth>,
    alpn_protocols: Vec<Vec<u8>>,
}

impl Default for TlsConnectorBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl TlsConnectorBuilder {
    #[must_use]
    pub fn new() -> Self {
        Self {
            backend: TlsBackend::default(),
            include_native_roots: true,
            include_webpki_roots_if_no_native_roots: true,
            extra_root_certs: Vec::new(),
            client_auth: None,
            alpn_protocols: Vec::new(),
        }
    }

    /// Selects the TLS backend to use when building this connector.
    ///
    /// Defaults to [`TlsBackend::default()`] (`Rustls` when the `rustls` feature is enabled,
    /// otherwise `OpenSsl`). Calling this method is particularly useful when both `rustls` and
    /// `openssl` features are active due to Cargo feature unification.
    #[must_use]
    pub fn with_backend(mut self, backend: TlsBackend) -> Self {
        self.backend = backend;
        self
    }

    /// Whether to include system/default root CAs. Defaults to `true`.
    ///
    /// # Backend differences
    ///
    /// - **`rustls`**: Loads OS trust store certificates via `rustls-native-certs`.
    /// - **`openssl`**: Loads OpenSSL's default verify paths (`OPENSSLDIR`, `SSL_CERT_FILE`,
    ///   `SSL_CERT_DIR`). OpenSSL does not automatically read the macOS Keychain or Windows
    ///   Certificate Store, and `build()` cannot detect an empty system store (missing roots will
    ///   instead fail during the TLS handshake).
    #[must_use]
    pub fn with_native_roots(mut self, include: bool) -> Self {
        self.include_native_roots = include;
        self
    }

    /// Whether to fall back to the Mozilla root set (`webpki-roots`) when system roots cannot be
    /// loaded (or are empty). Defaults to `true`.
    ///
    /// This setting only applies to the `rustls` backend and has no effect when using `openssl`.
    #[must_use]
    pub fn with_webpki_roots_fallback(mut self, include: bool) -> Self {
        self.include_webpki_roots_if_no_native_roots = include;
        self
    }

    /// Append one or more PEM-encoded CA certificates to the trust store.
    ///
    /// Note: OpenSSL requires a root trust anchor (a full chain up to a trusted root CA), whereas
    /// `rustls` also accepts intermediate CA certificates as trust anchors.
    pub fn add_ca_certs_pem(mut self, pem: &[u8]) -> Result<Self> {
        let certs = load_certs_from_pem(pem)
            .map_err(|e| crate::Error::Tls(TlsError::CaCertParseFailed(e)))?;
        if certs.is_empty() {
            return Err(crate::Error::Tls(TlsError::NoCertificatesFound));
        }
        self.extra_root_certs.extend(certs);
        Ok(self)
    }

    /// Append PEM-encoded CA certificates from a file path to the trust store.
    pub fn add_ca_certs_pem_file(mut self, path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let certs = load_certs_from_pem_file(path)
            .map_err(|e| crate::Error::Tls(TlsError::CaCertReadFailed(path.to_owned(), e)))?;
        if certs.is_empty() {
            return Err(crate::Error::Tls(TlsError::NoCertificatesFound));
        }
        self.extra_root_certs.extend(certs);
        Ok(self)
    }

    /// Configure a client certificate chain and private key for mutual TLS (mTLS).
    pub fn with_client_auth_pem(mut self, cert_pem: &[u8], key_pem: &[u8]) -> Result<Self> {
        let certs = load_certs_from_pem(cert_pem)
            .map_err(|e| crate::Error::Tls(TlsError::ClientCertParseFailed(e)))?;
        if certs.is_empty() {
            return Err(crate::Error::Tls(TlsError::NoCertificatesFound));
        }

        let key = load_private_key_from_pem(key_pem)
            .map_err(|e| crate::Error::Tls(TlsError::ClientKeyParseFailed(e)))?
            .ok_or(crate::Error::Tls(TlsError::NoPrivateKeyFound))?;

        self.client_auth = Some(ClientAuth {
            cert_chain: certs,
            key,
        });
        Ok(self)
    }

    /// Configure a client certificate chain and private key from file paths for mutual TLS (mTLS).
    pub fn with_client_auth_pem_files(
        mut self,
        cert_path: impl AsRef<Path>,
        key_path: impl AsRef<Path>,
    ) -> Result<Self> {
        let cert_path = cert_path.as_ref();
        let key_path = key_path.as_ref();

        let certs = load_certs_from_pem_file(cert_path).map_err(|e| {
            crate::Error::Tls(TlsError::ClientCertReadFailed(cert_path.to_owned(), e))
        })?;
        if certs.is_empty() {
            return Err(crate::Error::Tls(TlsError::NoCertificatesFound));
        }

        let key = load_private_key_from_pem_file(key_path)
            .map_err(|e| crate::Error::Tls(TlsError::ClientKeyReadFailed(key_path.to_owned(), e)))?
            .ok_or(crate::Error::Tls(TlsError::NoPrivateKeyFound))?;

        self.client_auth = Some(ClientAuth {
            cert_chain: certs,
            key,
        });
        Ok(self)
    }

    /// Configure ALPN protocols to advertise.
    ///
    /// Kafka does not require ALPN today, but this can be useful if brokers/proxies introduce it.
    #[must_use]
    pub fn with_alpn_protocols(mut self, protocols: Vec<Vec<u8>>) -> Self {
        self.alpn_protocols = protocols;
        self
    }

    pub fn build(self) -> Result<TlsConnector> {
        debug!("Building TLS connector with backend {:?}", self.backend);

        for proto in &self.alpn_protocols {
            if proto.is_empty() {
                return Err(crate::Error::Tls(TlsError::ClientConfigFailed(Box::new(
                    io::Error::new(io::ErrorKind::InvalidInput, "ALPN protocol cannot be empty"),
                ))));
            }
            if proto.len() > usize::from(u8::MAX) {
                return Err(crate::Error::Tls(TlsError::ClientConfigFailed(Box::new(
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "ALPN protocol exceeds 255 bytes",
                    ),
                ))));
            }
        }

        let inner = match self.backend {
            #[cfg(feature = "rustls")]
            TlsBackend::Rustls => TlsConnectorInner::Rustls(self::rustls::build_connector(
                self.include_native_roots,
                self.include_webpki_roots_if_no_native_roots,
                &self.extra_root_certs,
                self.client_auth,
                self.alpn_protocols,
            )?),
            #[cfg(feature = "openssl")]
            TlsBackend::OpenSsl => TlsConnectorInner::OpenSsl(self::openssl::build_connector(
                self.include_native_roots,
                &self.extra_root_certs,
                self.client_auth,
                &self.alpn_protocols,
            )?),
        };

        Ok(TlsConnector { inner })
    }
}

fn pem_error_to_io(err: pem::Error) -> io::Error {
    match err {
        pem::Error::Io(io_err) => io_err,
        other => io::Error::new(io::ErrorKind::InvalidData, other),
    }
}

fn load_certs_from_pem_file(path: &Path) -> io::Result<Vec<CertificateDer<'static>>> {
    let iter = CertificateDer::pem_file_iter(path).map_err(pem_error_to_io)?;
    iter.map(|r| r.map_err(pem_error_to_io)).collect()
}

fn load_private_key_from_pem_file(path: &Path) -> io::Result<Option<PrivateKeyDer<'static>>> {
    match PrivateKeyDer::from_pem_file(path) {
        Ok(key) => Ok(Some(key)),
        Err(pem::Error::NoItemsFound) => Ok(None),
        Err(err) => Err(pem_error_to_io(err)),
    }
}

fn load_certs_from_pem(pem: &[u8]) -> io::Result<Vec<CertificateDer<'static>>> {
    CertificateDer::pem_slice_iter(pem)
        .map(|r| r.map_err(pem_error_to_io))
        .collect()
}

fn load_private_key_from_pem(pem: &[u8]) -> io::Result<Option<PrivateKeyDer<'static>>> {
    match PrivateKeyDer::from_pem_slice(pem) {
        Ok(key) => Ok(Some(key)),
        Err(pem::Error::NoItemsFound) => Ok(None),
        Err(err) => Err(pem_error_to_io(err)),
    }
}

/// Security relevant configuration options for `KafkaClient`.
#[derive(Clone)]
pub struct SecurityConfig {
    connector: TlsConnector,
    verify_hostname: bool,
    server_name_override: Option<String>,
}

impl SecurityConfig {
    #[must_use]
    pub fn new(connector: TlsConnector) -> Self {
        SecurityConfig {
            connector,
            verify_hostname: true,
            server_name_override: None,
        }
    }

    /// Initiates a client-side TLS session with/without performing hostname verification.
    #[must_use]
    pub fn with_hostname_verification(self, verify_hostname: bool) -> SecurityConfig {
        SecurityConfig {
            verify_hostname,
            ..self
        }
    }

    /// Overrides the server name used for SNI and hostname verification.
    ///
    /// This is useful when connecting to an IP address but verifying a DNS name.
    #[must_use]
    pub fn with_server_name(self, server_name: impl Into<String>) -> SecurityConfig {
        SecurityConfig {
            server_name_override: Some(server_name.into()),
            ..self
        }
    }

    pub(crate) fn connector(&self) -> &TlsConnector {
        &self.connector
    }

    pub(crate) fn verify_hostname(&self) -> bool {
        self.verify_hostname
    }

    pub(crate) fn server_name_override(&self) -> Option<&str> {
        self.server_name_override.as_deref()
    }
}

impl fmt::Debug for SecurityConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SecurityConfig {{ backend: {:?}, verify_hostname: {}, server_name_override: {} }}",
            self.connector.backend(),
            self.verify_hostname,
            self.server_name_override.as_deref().unwrap_or("<none>")
        )
    }
}

pub(crate) fn connect(
    host: &str,
    tcp: TcpStream,
    rw_timeout: Option<std::time::Duration>,
    security: &SecurityConfig,
) -> Result<TlsStream> {
    if let Some(timeout) = rw_timeout {
        // Ensure the handshake inherits the same timeouts as the rest of the connection.
        tcp.set_read_timeout(Some(timeout))?;
        tcp.set_write_timeout(Some(timeout))?;
    }

    let server_name = security
        .server_name_override()
        .map_or_else(|| extract_host(host).to_owned(), ToOwned::to_owned);

    let server_name = ServerName::try_from(server_name)
        .map_err(|_| crate::Error::Tls(TlsError::InvalidServerName))?;

    match &security.connector().inner {
        #[cfg(feature = "rustls")]
        TlsConnectorInner::Rustls(connector) => Ok(TlsStream::Rustls(Box::new(
            self::rustls::connect(connector, server_name, tcp, security.verify_hostname())?,
        ))),
        #[cfg(feature = "openssl")]
        TlsConnectorInner::OpenSsl(connector) => Ok(TlsStream::OpenSsl(self::openssl::connect(
            connector,
            &server_name,
            tcp,
            security.verify_hostname(),
        )?)),
    }
}

pub(crate) fn map_io_error(err: io::Error) -> crate::Error {
    #[cfg(feature = "rustls")]
    let err = match self::rustls::try_map_io_error(err) {
        Ok(mapped) => return mapped,
        Err(err) => err,
    };

    #[cfg(feature = "openssl")]
    let err = match self::openssl::try_map_io_error(err) {
        Ok(mapped) => return mapped,
        Err(err) => err,
    };

    crate::Error::Io(err)
}

fn extract_host(host: &str) -> &str {
    // Inputs are expected to be "host:port" (or "[ipv6]:port").
    // The returned host is used for SNI and hostname verification.
    if let Some((h, _)) = host.strip_prefix('[').and_then(|rest| rest.split_once(']')) {
        return h;
    }

    match host.rsplit_once(':') {
        Some((h, p)) if !h.is_empty() && p.chars().all(|c| c.is_ascii_digit()) => h,
        _ => host,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CA_CERT_PEM: &[u8] = include_bytes!("../../../tests/fixtures/tls/ca.crt.pem");
    const CLIENT_CERT_PEM: &[u8] = include_bytes!("../../../tests/fixtures/tls/client.crt.pem");
    const CLIENT_KEY_PEM: &[u8] = include_bytes!("../../../tests/fixtures/tls/client.key.pem");
    const SERVER_CERT_PEM: &[u8] = include_bytes!("../../../tests/fixtures/tls/server.crt.pem");
    const SERVER_KEY_PEM: &[u8] = include_bytes!("../../../tests/fixtures/tls/server.key.pem");

    fn enabled_backends() -> Vec<TlsBackend> {
        vec![
            #[cfg(feature = "rustls")]
            TlsBackend::Rustls,
            #[cfg(feature = "openssl")]
            TlsBackend::OpenSsl,
        ]
    }

    fn assert_send_sync_clone<T: Send + Sync + Clone>() {}

    #[test]
    fn tls_types_are_send_sync_clone() {
        assert_send_sync_clone::<TlsConnector>();
        assert_send_sync_clone::<SecurityConfig>();
    }

    #[test]
    fn extract_host_handles_ipv4_and_ipv6() {
        assert_eq!(extract_host("localhost:9094"), "localhost");
        assert_eq!(extract_host("127.0.0.1:9094"), "127.0.0.1");
        assert_eq!(extract_host("[::1]:9094"), "::1");
    }

    #[test]
    fn tls_connector_builder_parses_ca_pem() {
        for backend in enabled_backends() {
            let connector = TlsConnector::builder()
                .with_backend(backend)
                .with_native_roots(false)
                .with_webpki_roots_fallback(false)
                .add_ca_certs_pem(CA_CERT_PEM)
                .unwrap()
                .build()
                .unwrap();
            assert_eq!(connector.backend(), backend);
        }
    }

    #[test]
    fn tls_connector_builder_parses_client_auth_pem() {
        for backend in enabled_backends() {
            let connector = TlsConnector::builder()
                .with_backend(backend)
                .with_native_roots(false)
                .with_webpki_roots_fallback(false)
                .add_ca_certs_pem(CA_CERT_PEM)
                .unwrap()
                .with_client_auth_pem(CLIENT_CERT_PEM, CLIENT_KEY_PEM)
                .unwrap()
                .build()
                .unwrap();
            assert_eq!(connector.backend(), backend);
        }
    }

    #[test]
    fn tls_connector_builder_rejects_corrupt_user_ca_cert() {
        let corrupt_pem = b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
        for backend in enabled_backends() {
            let err = TlsConnector::builder()
                .with_backend(backend)
                .add_ca_certs_pem(corrupt_pem)
                .unwrap()
                .build()
                .unwrap_err();
            assert!(
                matches!(err, crate::Error::Tls(TlsError::CaCertParseFailed(_))),
                "backend {backend:?}: expected CaCertParseFailed, got {err:?}"
            );
        }
    }

    #[test]
    fn tls_connector_builder_allows_bundle_with_valid_and_invalid_certs() {
        let mut mixed_pem = CA_CERT_PEM.to_vec();
        mixed_pem
            .extend_from_slice(b"\n-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n");
        for backend in enabled_backends() {
            let _connector = TlsConnector::builder()
                .with_backend(backend)
                .with_native_roots(false)
                .with_webpki_roots_fallback(false)
                .add_ca_certs_pem(&mixed_pem)
                .unwrap()
                .build()
                .unwrap();
        }
    }

    #[test]
    fn tls_connector_builder_allows_duplicate_ca_certs() {
        let mut dup_pem = CA_CERT_PEM.to_vec();
        dup_pem.push(b'\n');
        dup_pem.extend_from_slice(CA_CERT_PEM);
        for backend in enabled_backends() {
            let _connector = TlsConnector::builder()
                .with_backend(backend)
                .with_native_roots(false)
                .with_webpki_roots_fallback(false)
                .add_ca_certs_pem(&dup_pem)
                .unwrap()
                .build()
                .unwrap();
        }
    }

    #[test]
    fn tls_connector_builder_rejects_no_root_certificates() {
        for backend in enabled_backends() {
            let err = TlsConnector::builder()
                .with_backend(backend)
                .with_native_roots(false)
                .with_webpki_roots_fallback(false)
                .build()
                .unwrap_err();
            assert!(
                matches!(err, crate::Error::Tls(TlsError::NoRootCertificates)),
                "backend {backend:?}: expected NoRootCertificates, got {err:?}"
            );
        }
    }

    #[test]
    fn tls_connector_builder_rejects_mismatched_client_cert_and_key() {
        for backend in enabled_backends() {
            let err = TlsConnector::builder()
                .with_backend(backend)
                .with_native_roots(false)
                .with_webpki_roots_fallback(false)
                .add_ca_certs_pem(CA_CERT_PEM)
                .unwrap()
                .with_client_auth_pem(CLIENT_CERT_PEM, SERVER_KEY_PEM)
                .unwrap()
                .build()
                .unwrap_err();
            assert!(
                matches!(err, crate::Error::Tls(TlsError::ClientAuthConfigFailed(_))),
                "backend {backend:?}: expected ClientAuthConfigFailed, got {err:?}"
            );
        }
    }

    #[test]
    fn tls_connector_builder_rejects_encrypted_private_key_without_hanging() {
        let encrypted_key =
            b"-----BEGIN ENCRYPTED PRIVATE KEY-----\nAAAA\n-----END ENCRYPTED PRIVATE KEY-----\n";
        let err = TlsConnector::builder()
            .with_client_auth_pem(CLIENT_CERT_PEM, encrypted_key)
            .unwrap_err();
        assert!(matches!(
            err,
            crate::Error::Tls(TlsError::NoPrivateKeyFound)
        ));
    }

    #[test]
    fn tls_connector_builder_debug_redacts_private_key() {
        let builder = TlsConnector::builder()
            .with_client_auth_pem(CLIENT_CERT_PEM, CLIENT_KEY_PEM)
            .unwrap();
        let debug = format!("{builder:?}");
        assert!(
            debug.contains("[secret key elided]"),
            "private key must be elided in Debug output, got: {debug}"
        );
    }

    #[test]
    fn tls_connect_rejects_invalid_server_name() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        for backend in enabled_backends() {
            let connector = TlsConnector::builder()
                .with_backend(backend)
                .with_native_roots(false)
                .with_webpki_roots_fallback(false)
                .add_ca_certs_pem(CA_CERT_PEM)
                .unwrap()
                .build()
                .unwrap();

            let tcp = TcpStream::connect(addr).unwrap();
            let err = connect(
                &addr.to_string(),
                tcp,
                None,
                &SecurityConfig::new(connector).with_server_name(""),
            )
            .err()
            .expect("empty server name should fail");
            assert!(
                matches!(err, crate::Error::Tls(TlsError::InvalidServerName)),
                "backend {backend:?}: expected InvalidServerName, got {err:?}"
            );
        }
    }

    #[test]
    fn tls_connect_reports_timeout_as_io_error() {
        // Listener accepts TCP connections and never speaks TLS.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        for backend in enabled_backends() {
            let connector = TlsConnector::builder()
                .with_backend(backend)
                .with_native_roots(false)
                .with_webpki_roots_fallback(false)
                .add_ca_certs_pem(CA_CERT_PEM)
                .unwrap()
                .build()
                .unwrap();

            let tcp = TcpStream::connect(addr).unwrap();
            let _accepted = listener.accept().unwrap();

            let err = connect(
                &addr.to_string(),
                tcp,
                Some(std::time::Duration::from_millis(100)),
                &SecurityConfig::new(connector).with_server_name("localhost"),
            )
            .err()
            .expect("stalled TLS handshake should time out");

            assert!(
                matches!(err, crate::Error::Io(_)),
                "backend {backend:?}: expected Error::Io on handshake timeout, got {err:?}"
            );
        }
    }

    #[test]
    fn tls_loopback_handshake_and_edge_cases() {
        // Test our TLS glue (server_name override, verify_hostname(false) keeping chain
        // verification, mTLS success & missing client cert post-handshake alert, and abrupt EOF
        // without close_notify) against an in-process loopback server.
        use std::net::TcpListener;
        use std::thread;

        #[cfg(feature = "rustls")]
        fn spawn_server(
            require_client_auth: bool,
            abrupt_close: bool,
        ) -> (std::net::SocketAddr, thread::JoinHandle<()>) {
            use ::rustls::crypto::CryptoProvider;
            use ::rustls::server::WebPkiClientVerifier;
            use ::rustls::{RootCertStore, ServerConfig, ServerConnection, StreamOwned};

            let certs = load_certs_from_pem(SERVER_CERT_PEM).unwrap();
            let key = load_private_key_from_pem(SERVER_KEY_PEM).unwrap().unwrap();
            let provider = CryptoProvider::get_default().cloned().unwrap_or_else(|| {
                std::sync::Arc::new(::rustls::crypto::aws_lc_rs::default_provider())
            });
            let config = if require_client_auth {
                let mut roots = RootCertStore::empty();
                roots.add_parsable_certificates(load_certs_from_pem(CA_CERT_PEM).unwrap());
                let verifier = WebPkiClientVerifier::builder_with_provider(
                    std::sync::Arc::new(roots),
                    std::sync::Arc::clone(&provider),
                )
                .build()
                .unwrap();
                ServerConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_client_cert_verifier(verifier)
                    .with_single_cert(certs, key)
                    .unwrap()
            } else {
                ServerConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_no_client_auth()
                    .with_single_cert(certs, key)
                    .unwrap()
            };
            let config = std::sync::Arc::new(config);
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();

            let handle = thread::spawn(move || {
                let (tcp, _) = listener.accept().unwrap();
                let conn = ServerConnection::new(config).unwrap();
                let mut stream = StreamOwned::new(conn, tcp);
                if abrupt_close {
                    // Complete handshake, read request, then drop raw socket without close_notify.
                    let mut buf = [0u8; 4];
                    if stream.read_exact(&mut buf).is_ok() {
                        drop(stream);
                    }
                    return;
                }
                let mut buf = [0u8; 4];
                if stream.read_exact(&mut buf).is_ok() {
                    let _ = stream.write_all(&buf);
                    let _ = stream.flush();
                }
            });

            (addr, handle)
        }

        #[cfg(all(not(feature = "rustls"), feature = "openssl"))]
        fn spawn_server(
            require_client_auth: bool,
            abrupt_close: bool,
        ) -> (std::net::SocketAddr, thread::JoinHandle<()>) {
            use ::openssl::pkey::PKey;
            use ::openssl::ssl::{SslAcceptor, SslMethod, SslVerifyMode};
            use ::openssl::x509::X509;
            use ::openssl::x509::store::X509StoreBuilder;

            let mut acceptor =
                SslAcceptor::mozilla_intermediate_v5(SslMethod::tls_server()).unwrap();
            let cert = X509::from_pem(SERVER_CERT_PEM).unwrap();
            let key = PKey::private_key_from_pem(SERVER_KEY_PEM).unwrap();
            acceptor.set_certificate(&cert).unwrap();
            acceptor.set_private_key(&key).unwrap();
            if require_client_auth {
                let mut store = X509StoreBuilder::new().unwrap();
                store
                    .add_cert(X509::from_pem(CA_CERT_PEM).unwrap())
                    .unwrap();
                acceptor.set_cert_store(store.build());
                acceptor.set_verify(SslVerifyMode::PEER | SslVerifyMode::FAIL_IF_NO_PEER_CERT);
            }
            let acceptor = acceptor.build();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();

            let handle = thread::spawn(move || {
                let (tcp, _) = listener.accept().unwrap();
                if let Ok(mut stream) = acceptor.accept(tcp) {
                    let mut buf = [0u8; 4];
                    if stream.read_exact(&mut buf).is_ok() {
                        if abrupt_close {
                            // Drop without sending TLS close_notify.
                            drop(stream);
                            return;
                        }
                        let _ = stream.write_all(&buf);
                        let _ = stream.flush();
                    }
                }
            });

            (addr, handle)
        }

        for backend in enabled_backends() {
            // 1) Server-name override allows connecting via IP against DNS:localhost cert.
            {
                let (addr, server) = spawn_server(false, false);
                let connector = TlsConnector::builder()
                    .with_backend(backend)
                    .with_native_roots(false)
                    .with_webpki_roots_fallback(false)
                    .add_ca_certs_pem(CA_CERT_PEM)
                    .unwrap()
                    .build()
                    .unwrap();
                let tcp = TcpStream::connect(addr).unwrap();
                let mut stream = connect(
                    &addr.to_string(),
                    tcp,
                    Some(std::time::Duration::from_secs(5)),
                    &SecurityConfig::new(connector).with_server_name("localhost"),
                )
                .unwrap();
                stream.write_all(b"ping").unwrap();
                stream.flush().unwrap();
                let mut reply = [0u8; 4];
                stream.read_exact(&mut reply).unwrap();
                assert_eq!(&reply, b"ping");
                server.join().unwrap();
            }

            // 2) verify_hostname(false) skips hostname check with trusted CA...
            {
                let (addr, server) = spawn_server(false, false);
                let connector = TlsConnector::builder()
                    .with_backend(backend)
                    .with_native_roots(false)
                    .with_webpki_roots_fallback(false)
                    .add_ca_certs_pem(CA_CERT_PEM)
                    .unwrap()
                    .build()
                    .unwrap();
                let tcp = TcpStream::connect(addr).unwrap();
                let mut stream = connect(
                    &addr.to_string(),
                    tcp,
                    Some(std::time::Duration::from_secs(5)),
                    &SecurityConfig::new(connector).with_hostname_verification(false),
                )
                .unwrap();
                stream.write_all(b"ping").unwrap();
                stream.flush().unwrap();
                let mut reply = [0u8; 4];
                stream.read_exact(&mut reply).unwrap();
                assert_eq!(&reply, b"ping");
                server.join().unwrap();
            }

            // 3) ...but verify_hostname(false) STILL validates the CA chain (untrusted CA fails).
            {
                let (addr, server) = spawn_server(false, false);
                let connector = TlsConnector::builder()
                    .with_backend(backend)
                    .build()
                    .unwrap();
                let tcp = TcpStream::connect(addr).unwrap();
                let err = connect(
                    &addr.to_string(),
                    tcp,
                    Some(std::time::Duration::from_secs(5)),
                    &SecurityConfig::new(connector).with_hostname_verification(false),
                )
                .err()
                .expect("untrusted CA must fail even with verify_hostname(false)");
                assert!(
                    matches!(err, crate::Error::Tls(_)),
                    "backend {backend:?}: expected Error::Tls, got {err:?}"
                );
                server.join().unwrap();
            }

            // 4) mTLS succeeds with valid client cert and key.
            {
                let (addr, server) = spawn_server(true, false);
                let connector = TlsConnector::builder()
                    .with_backend(backend)
                    .with_native_roots(false)
                    .with_webpki_roots_fallback(false)
                    .add_ca_certs_pem(CA_CERT_PEM)
                    .unwrap()
                    .with_client_auth_pem(CLIENT_CERT_PEM, CLIENT_KEY_PEM)
                    .unwrap()
                    .build()
                    .unwrap();
                let tcp = TcpStream::connect(addr).unwrap();
                let mut stream = connect(
                    &addr.to_string(),
                    tcp,
                    Some(std::time::Duration::from_secs(5)),
                    &SecurityConfig::new(connector).with_server_name("localhost"),
                )
                .unwrap();
                stream.write_all(b"mtls").unwrap();
                stream.flush().unwrap();
                let mut reply = [0u8; 4];
                stream.read_exact(&mut reply).unwrap();
                assert_eq!(&reply, b"mtls");
                server.join().unwrap();
            }

            // 5) mTLS without client cert fails with Error::Tls (even if alert arrives post-handshake in TLS 1.3).
            {
                let (addr, server) = spawn_server(true, false);
                let connector = TlsConnector::builder()
                    .with_backend(backend)
                    .with_native_roots(false)
                    .with_webpki_roots_fallback(false)
                    .add_ca_certs_pem(CA_CERT_PEM)
                    .unwrap()
                    .build()
                    .unwrap();
                let tcp = TcpStream::connect(addr).unwrap();
                let res = connect(
                    &addr.to_string(),
                    tcp,
                    Some(std::time::Duration::from_secs(5)),
                    &SecurityConfig::new(connector).with_server_name("localhost"),
                )
                .and_then(|mut stream| {
                    stream.write_all(b"mtls").map_err(map_io_error)?;
                    stream.flush().map_err(map_io_error)?;
                    let mut reply = [0u8; 4];
                    stream.read_exact(&mut reply).map_err(map_io_error)
                });
                let err = res.expect_err("missing client cert must fail mTLS");
                assert!(
                    matches!(err, crate::Error::Tls(_)),
                    "backend {backend:?}: expected Error::Tls for missing mTLS cert, got {err:?}"
                );
                server.join().unwrap();
            }

            // 6) Abrupt peer disconnect without close_notify maps to Error::Io(UnexpectedEof).
            {
                let (addr, server) = spawn_server(false, true);
                let connector = TlsConnector::builder()
                    .with_backend(backend)
                    .with_native_roots(false)
                    .with_webpki_roots_fallback(false)
                    .add_ca_certs_pem(CA_CERT_PEM)
                    .unwrap()
                    .build()
                    .unwrap();
                let tcp = TcpStream::connect(addr).unwrap();
                let mut stream = connect(
                    &addr.to_string(),
                    tcp,
                    Some(std::time::Duration::from_secs(5)),
                    &SecurityConfig::new(connector).with_server_name("localhost"),
                )
                .unwrap();
                stream.write_all(b"ping").unwrap();
                stream.flush().unwrap();
                let mut reply = [0u8; 4];
                let err = stream
                    .read_exact(&mut reply)
                    .map_err(map_io_error)
                    .unwrap_err();
                assert!(
                    matches!(&err, crate::Error::Io(io_err) if io_err.kind() == io::ErrorKind::UnexpectedEof),
                    "backend {backend:?}: expected Error::Io(UnexpectedEof), got {err:?}"
                );
                server.join().unwrap();
            }

            // 7) Wrong hostname with default verify_hostname(true) fails with Error::Tls
            //    and includes a specific verification reason.
            {
                let (addr, server) = spawn_server(false, false);
                let connector = TlsConnector::builder()
                    .with_backend(backend)
                    .with_native_roots(false)
                    .with_webpki_roots_fallback(false)
                    .add_ca_certs_pem(CA_CERT_PEM)
                    .unwrap()
                    .build()
                    .unwrap();
                let tcp = TcpStream::connect(addr).unwrap();
                let err = connect(
                    &addr.to_string(),
                    tcp,
                    Some(std::time::Duration::from_secs(5)),
                    &SecurityConfig::new(connector),
                )
                .err()
                .expect("hostname mismatch must fail when verify_hostname is true");
                match &err {
                    crate::Error::Tls(TlsError::HandshakeFailed(source)) => {
                        let msg = source.to_string().to_ascii_lowercase();
                        assert!(
                            msg.contains("ip address mismatch")
                                || msg.contains("hostname mismatch")
                                || msg.contains("not valid for name"),
                            "backend {backend:?}: expected name/IP mismatch reason, got: {msg}"
                        );
                    }
                    other => panic!(
                        "backend {backend:?}: expected TlsError::HandshakeFailed, got {other:?}"
                    ),
                }
                server.join().unwrap();
            }

            // 8) Peer closing TCP socket before TLS handshake maps to Error::Io.
            {
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                let addr = listener.local_addr().unwrap();
                let server = thread::spawn(move || {
                    let (tcp, _) = listener.accept().unwrap();
                    drop(tcp);
                });
                let connector = TlsConnector::builder()
                    .with_backend(backend)
                    .with_native_roots(false)
                    .with_webpki_roots_fallback(false)
                    .add_ca_certs_pem(CA_CERT_PEM)
                    .unwrap()
                    .build()
                    .unwrap();
                let tcp = TcpStream::connect(addr).unwrap();
                let err = connect(
                    &addr.to_string(),
                    tcp,
                    Some(std::time::Duration::from_secs(5)),
                    &SecurityConfig::new(connector).with_server_name("localhost"),
                )
                .err()
                .expect("peer closing before handshake should fail");
                assert!(
                    matches!(
                        &err,
                        crate::Error::Io(io_err)
                            if matches!(
                                io_err.kind(),
                                io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset
                            )
                    ),
                    "backend {backend:?}: expected Error::Io(UnexpectedEof|ConnectionReset), got {err:?}"
                );
                server.join().unwrap();
            }
        }
    }

    #[test]
    fn tls_connector_builder_disabling_native_roots_without_extra_cas_fails() {
        for backend in enabled_backends() {
            // Even when `webpki_roots_fallback` is left at its default (`true`),
            // explicitly disabling native roots without providing custom CAs must
            // fail with `NoRootCertificates`.
            let err = TlsConnector::builder()
                .with_backend(backend)
                .with_native_roots(false)
                .build()
                .unwrap_err();
            assert!(
                matches!(err, crate::Error::Tls(TlsError::NoRootCertificates)),
                "backend {backend:?}: expected NoRootCertificates, got {err:?}"
            );
        }
    }

    #[test]
    fn tls_connector_builder_validates_alpn_consistently_across_backends() {
        for backend in enabled_backends() {
            let empty_err = TlsConnector::builder()
                .with_backend(backend)
                .with_native_roots(false)
                .add_ca_certs_pem(CA_CERT_PEM)
                .unwrap()
                .with_alpn_protocols(vec![Vec::new()])
                .build()
                .unwrap_err();
            assert!(
                matches!(
                    empty_err,
                    crate::Error::Tls(TlsError::ClientConfigFailed(_))
                ),
                "backend {backend:?}: expected ClientConfigFailed for empty ALPN, got {empty_err:?}"
            );

            let too_long_err = TlsConnector::builder()
                .with_backend(backend)
                .with_native_roots(false)
                .add_ca_certs_pem(CA_CERT_PEM)
                .unwrap()
                .with_alpn_protocols(vec![vec![b'a'; 256]])
                .build()
                .unwrap_err();
            assert!(
                matches!(
                    too_long_err,
                    crate::Error::Tls(TlsError::ClientConfigFailed(_))
                ),
                "backend {backend:?}: expected ClientConfigFailed for >255-byte ALPN, got {too_long_err:?}"
            );

            // Valid ALPN succeeds on all enabled backends.
            TlsConnector::builder()
                .with_backend(backend)
                .with_native_roots(false)
                .add_ca_certs_pem(CA_CERT_PEM)
                .unwrap()
                .with_alpn_protocols(vec![b"kafka".to_vec()])
                .build()
                .unwrap();
        }
    }
}
