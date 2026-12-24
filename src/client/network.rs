//! Network related functionality for `KafkaClient`.
//!
//! This module is crate private and not exposed to the public except
//! through re-exports of individual items from within
//! `kafkang::client`.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fmt;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

use tracing::{debug, trace, warn};

use super::sasl::SaslConfig;
#[cfg(any(feature = "rustls", feature = "openssl"))]
use super::tls::{self, SecurityConfig};

use crate::error::{Error, KafkaCode, Result};
use crate::protocol::{
    self, ApiVersionsRequest, BrokerApiVersions, Request, SaslAuthenticateRequest,
    SaslHandshakeRequest,
};

/// The time to wait for a TCP connection to one resolved address of a broker.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Like `TcpStream::connect`, but does not wait for the much longer timeout of
/// the operating system when an address does not answer.
fn connect_tcp(host: &str) -> io::Result<TcpStream> {
    let mut last_error = None;
    for addr in host.to_socket_addrs()? {
        match TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT) {
            Ok(stream) => return Ok(stream),
            Err(e) => last_error = Some(e),
        }
    }
    Err(last_error.unwrap_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "could not resolve to any addresses",
        )
    }))
}

// --------------------------------------------------------------------

struct Pooled<T> {
    last_checkout: Instant,
    item: T,
}

impl<T> Pooled<T> {
    fn new(last_checkout: Instant, item: T) -> Self {
        Pooled {
            last_checkout,
            item,
        }
    }
}

impl<T: fmt::Debug> fmt::Debug for Pooled<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Pooled {{ last_checkout: {:?}, item: {:?} }}",
            self.last_checkout, self.item
        )
    }
}

#[derive(Debug)]
pub struct Config {
    client_id: String,
    rw_timeout: Option<Duration>,
    idle_timeout: Duration,
    sasl: Option<SaslConfig>,
    #[cfg(any(feature = "rustls", feature = "openssl"))]
    security: Option<SecurityConfig>,
}

impl Config {
    #[cfg(not(any(feature = "rustls", feature = "openssl")))]
    fn new_conn(&self, id: u32, host: &str) -> Result<KafkaConnection> {
        let mut conn = KafkaConnection::new(id, host, self.rw_timeout)?;
        // Kafka allows unauthenticated ApiVersions before SaslHandshake (KIP-35/KIP-43).
        conn.negotiate_api_versions(&self.client_id)?;
        if let Some(sasl) = self.sasl.as_ref() {
            conn.authenticate_sasl(&self.client_id, sasl)?;
        }
        debug!("Established: {:?}", conn);
        Ok(conn)
    }

    #[cfg(any(feature = "rustls", feature = "openssl"))]
    fn new_conn(&self, id: u32, host: &str) -> Result<KafkaConnection> {
        let mut conn = KafkaConnection::new(id, host, self.rw_timeout, self.security.as_ref())?;
        // Kafka allows unauthenticated ApiVersions before SaslHandshake (KIP-35/KIP-43).
        conn.negotiate_api_versions(&self.client_id)?;
        if let Some(sasl) = self.sasl.as_ref() {
            conn.authenticate_sasl(&self.client_id, sasl)?;
        }
        debug!("Established: {:?}", conn);
        Ok(conn)
    }
}

#[derive(Debug)]
struct State {
    num_conns: u32,
}

impl State {
    fn new() -> State {
        State { num_conns: 0 }
    }

    fn next_conn_id(&mut self) -> u32 {
        let c = self.num_conns;
        self.num_conns = self.num_conns.wrapping_add(1);
        c
    }
}

#[derive(Debug)]
pub struct Connections {
    conns: HashMap<String, Pooled<KafkaConnection>>,
    state: State,
    config: Config,
}

impl Connections {
    #[cfg(not(any(feature = "rustls", feature = "openssl")))]
    pub fn new(
        client_id: String,
        rw_timeout: Option<Duration>,
        idle_timeout: Duration,
    ) -> Connections {
        Connections {
            conns: HashMap::new(),
            state: State::new(),
            config: Config {
                client_id,
                rw_timeout,
                idle_timeout,
                sasl: None,
            },
        }
    }

    #[cfg(any(feature = "rustls", feature = "openssl"))]
    pub fn new(
        client_id: String,
        rw_timeout: Option<Duration>,
        idle_timeout: Duration,
    ) -> Connections {
        Self::new_with_security(client_id, rw_timeout, idle_timeout, None)
    }

    #[cfg(any(feature = "rustls", feature = "openssl"))]
    pub fn new_with_security(
        client_id: String,
        rw_timeout: Option<Duration>,
        idle_timeout: Duration,
        security: Option<SecurityConfig>,
    ) -> Connections {
        Connections {
            conns: HashMap::new(),
            state: State::new(),
            config: Config {
                client_id,
                rw_timeout,
                idle_timeout,
                sasl: None,
                security,
            },
        }
    }

    pub fn set_client_id(&mut self, client_id: String) {
        self.config.client_id = client_id;
    }

    pub fn set_idle_timeout(&mut self, idle_timeout: Duration) {
        self.config.idle_timeout = idle_timeout;
    }

    pub fn set_sasl_config(&mut self, sasl: Option<SaslConfig>) {
        for conn in self.conns.values_mut() {
            let _ = conn.item.shutdown();
        }
        self.conns.clear();
        self.config.sasl = sasl;
    }

    pub fn idle_timeout(&self) -> Duration {
        self.config.idle_timeout
    }

    pub fn rw_timeout(&self) -> Option<Duration> {
        self.config.rw_timeout
    }

    pub fn get_conn<'a>(&'a mut self, host: &str, now: Instant) -> Result<&'a mut KafkaConnection> {
        match self.conns.entry(host.to_owned()) {
            Entry::Occupied(mut entry) => {
                if now.duration_since(entry.get().last_checkout) >= self.config.idle_timeout {
                    debug!("Idle timeout reached: {:?}", entry.get().item);
                    match self.config.new_conn(self.state.next_conn_id(), host) {
                        Ok(new_conn) => {
                            let conn = entry.get_mut();
                            let _ = conn.item.shutdown();
                            conn.item = new_conn;
                        }
                        Err(e) => {
                            let mut old = entry.remove();
                            let _ = old.item.shutdown();
                            return Err(e);
                        }
                    }
                }
                let conn = entry.into_mut();
                conn.last_checkout = now;
                Ok(&mut conn.item)
            }
            Entry::Vacant(entry) => {
                let cid = self.state.next_conn_id();
                Ok(&mut entry
                    .insert(Pooled::new(now, self.config.new_conn(cid, host)?))
                    .item)
            }
        }
    }

    /// Negotiates the API version on `host`'s connection, encodes `req`, performs
    /// the wire round-trip, and decodes the response.
    ///
    /// Pre-send errors (version negotiation / request encoding) do not evict the
    /// connection. I/O errors, correlation mismatches, and `UNSUPPORTED_VERSION`
    /// responses evict the connection so the next attempt reconnects and
    /// renegotiates.
    pub(crate) fn send_receive<R: Request>(
        &mut self,
        host: &str,
        now: Instant,
        req: &R,
    ) -> Result<R::Response> {
        let client_id = self.config.client_id.clone();
        let (version, frame) = {
            let conn = self.get_conn(host, now)?;
            let version = conn.select_version::<R>(req.max_version())?;
            let corr = conn.next_correlation_id();
            let bytes = protocol::encode_request(req, version, corr, &client_id)?;
            trace!("send_receive: sending {} bytes to {}", bytes.len(), host);
            match conn.round_trip(&bytes, corr) {
                Ok(frame) => (version, frame),
                Err(e) => {
                    self.invalidate(host);
                    return Err(e);
                }
            }
        };
        match req.decode(version, frame) {
            Ok(resp) => {
                if R::is_unsupported_version(&resp) {
                    self.invalidate(host);
                }
                Ok(resp)
            }
            Err(Error::Kafka(KafkaCode::UnsupportedVersion)) => {
                self.invalidate(host);
                Err(Error::Kafka(KafkaCode::UnsupportedVersion))
            }
            Err(err) => Err(err),
        }
    }

    pub(crate) fn is_connected(&self, host: &str) -> bool {
        self.conns.contains_key(host)
    }

    /// Attempts `send_receive` across pooled hosts first, then `fallback_hosts`.
    pub(crate) fn send_receive_any<R: Request>(
        &mut self,
        fallback_hosts: &[String],
        now: Instant,
        req: &R,
    ) -> Result<R::Response> {
        let mut hosts: Vec<String> = self.conns.keys().cloned().collect();
        for host in fallback_hosts {
            if !hosts.contains(host) {
                hosts.push(host.clone());
            }
        }
        let mut last_error = None;
        for host in hosts {
            match self.send_receive(&host, now, req) {
                Ok(val) => return Ok(val),
                Err(e) => {
                    warn!("Request to {} failed: {:?}", host, e);
                    last_error = Some(e);
                }
            }
        }
        Err(last_error.unwrap_or(Error::NoHostReachable))
    }

    /// Negotiates the API version on `host`'s connection, encodes `req`, and sends
    /// it without waiting for a response (used for `RequiredAcks::None`).
    pub(crate) fn send_noack<R: Request>(
        &mut self,
        host: &str,
        now: Instant,
        req: &R,
    ) -> Result<()> {
        let client_id = self.config.client_id.clone();
        let conn = self.get_conn(host, now)?;
        let version = conn.select_version::<R>(req.max_version())?;
        let corr = conn.next_correlation_id();
        let bytes = protocol::encode_request(req, version, corr, &client_id)?;
        if let Err(e) = conn.send(&bytes) {
            self.invalidate(host);
            return Err(e);
        }
        Ok(())
    }

    pub(crate) fn invalidate(&mut self, host: &str) {
        if let Some(mut conn) = self.conns.remove(host) {
            debug!("Evicting failed connection: {:?}", conn.item);
            let _ = conn.item.shutdown();
        }
    }
}

// --------------------------------------------------------------------

trait IsSecured {
    fn is_secured(&self) -> bool;
}

#[cfg(not(any(feature = "rustls", feature = "openssl")))]
type KafkaStream = TcpStream;

#[cfg(not(any(feature = "rustls", feature = "openssl")))]
impl IsSecured for KafkaStream {
    fn is_secured(&self) -> bool {
        false
    }
}

#[cfg(any(feature = "rustls", feature = "openssl"))]
use self::tlsed::KafkaStream;

#[cfg(any(feature = "rustls", feature = "openssl"))]
mod tlsed {
    use std::io::{self, Read, Write};
    use std::net::{Shutdown, TcpStream};
    use std::time::Duration;

    use super::IsSecured;
    use crate::client::tls::TlsStream;

    pub enum KafkaStream {
        Plain(TcpStream),
        Tls(TlsStream),
    }

    impl IsSecured for KafkaStream {
        fn is_secured(&self) -> bool {
            matches!(self, KafkaStream::Tls(_))
        }
    }

    impl KafkaStream {
        fn get_ref(&self) -> &TcpStream {
            match *self {
                KafkaStream::Plain(ref s) => s,
                KafkaStream::Tls(ref s) => s.get_ref(),
            }
        }

        pub fn set_read_timeout(&self, dur: Option<Duration>) -> io::Result<()> {
            self.get_ref().set_read_timeout(dur)
        }

        pub fn set_write_timeout(&self, dur: Option<Duration>) -> io::Result<()> {
            self.get_ref().set_write_timeout(dur)
        }

        pub fn shutdown(&mut self, how: Shutdown) -> io::Result<()> {
            self.get_ref().shutdown(how)
        }
    }

    impl Read for KafkaStream {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            match *self {
                KafkaStream::Plain(ref mut s) => s.read(buf),
                KafkaStream::Tls(ref mut s) => s.read(buf),
            }
        }
    }

    impl Write for KafkaStream {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            match *self {
                KafkaStream::Plain(ref mut s) => s.write(buf),
                KafkaStream::Tls(ref mut s) => s.write(buf),
            }
        }
        fn flush(&mut self) -> io::Result<()> {
            match *self {
                KafkaStream::Plain(ref mut s) => s.flush(),
                KafkaStream::Tls(ref mut s) => s.flush(),
            }
        }
    }
}

/// A TCP stream to a remote Kafka broker.
pub struct KafkaConnection {
    // a surrogate identifier to distinguish between
    // connections to the same host in debug messages
    id: u32,
    // "host:port"
    host: String,
    // the (wrapped) tcp stream
    stream: KafkaStream,
    // per-connection correlation id counter
    correlation: i32,
    broker_api_versions: Option<BrokerApiVersions>,
}

impl fmt::Debug for KafkaConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "KafkaConnection {{ id: {}, secured: {}, host: \"{}\", api_versions: {} }}",
            self.id,
            self.stream.is_secured(),
            self.host,
            self.broker_api_versions.is_some()
        )
    }
}

impl KafkaConnection {
    pub(crate) fn next_correlation_id(&mut self) -> i32 {
        self.correlation = (self.correlation + 1) % (1i32 << 30);
        self.correlation
    }

    pub(crate) fn select_version<R: Request>(&self, req_max: i16) -> Result<i16> {
        let versions = self
            .broker_api_versions
            .as_ref()
            .ok_or(Error::UnsupportedApiVersion {
                api_key: R::API_KEY,
                broker_min: -1,
                broker_max: -1,
            })?;
        versions.select_version(R::API_KEY, R::MIN_VERSION, req_max.min(R::MAX_VERSION))
    }

    pub fn send(&mut self, msg: &[u8]) -> Result<()> {
        // `Write::write` is permitted to consume fewer bytes than provided, and
        // rustls's synchronous `Stream` does exactly that for large frames — it
        // accepts only a bounded amount of plaintext per call. Additionally,
        // rustls's `Stream::write` ignores transport errors from `complete_io`,
        // deferring them until the next read or `flush`. Calling `flush()` after
        // `write_all` guarantees the frame is flushed and surfaces write errors
        // even for fire-and-forget requests (`RequiredAcks::None`).
        let io_res = self.stream.write_all(msg).and_then(|()| {
            loop {
                match self.stream.flush() {
                    Ok(()) => return Ok(()),
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(e) => return Err(e),
                }
            }
        });
        #[cfg(any(feature = "rustls", feature = "openssl"))]
        let r = io_res.map_err(tls::map_io_error);
        #[cfg(not(any(feature = "rustls", feature = "openssl")))]
        let r = io_res.map_err(From::from);
        trace!("Sent {} bytes to: {:?} => {:?}", msg.len(), self, r);
        r
    }

    pub fn read_exact(&mut self, buf: &mut [u8]) -> Result<()> {
        #[cfg(any(feature = "rustls", feature = "openssl"))]
        let r = (self.stream).read_exact(buf).map_err(tls::map_io_error);
        #[cfg(not(any(feature = "rustls", feature = "openssl")))]
        let r = (self.stream).read_exact(buf).map_err(From::from);
        trace!("Read {} bytes from: {:?} => {:?}", buf.len(), self, r);
        r
    }

    pub fn read_exact_alloc(&mut self, size: usize) -> Result<Vec<u8>> {
        // `take(size).read_to_end()` grows incrementally as bytes arrive (so an
        // untrusted or corrupt length prefix cannot trigger a multi-GiB upfront
        // allocation) and retries `ErrorKind::Interrupted` automatically.
        const INITIAL_CAP: usize = 64 * 1024;

        let mut buffer = Vec::with_capacity(size.min(INITIAL_CAP));
        let read_res = (&mut self.stream)
            .take(size as u64)
            .read_to_end(&mut buffer);
        #[cfg(any(feature = "rustls", feature = "openssl"))]
        let n = read_res.map_err(tls::map_io_error)?;
        #[cfg(not(any(feature = "rustls", feature = "openssl")))]
        let n = read_res?;
        if n < size {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "failed to fill whole buffer",
            )));
        }
        trace!("Read {} bytes from: {:?}", buffer.len(), self);
        Ok(buffer)
    }

    pub(crate) fn round_trip(
        &mut self,
        request_bytes: &[u8],
        correlation_id: i32,
    ) -> Result<Vec<u8>> {
        self.send(request_bytes)?;
        let mut size_buf = [0u8; 4];
        self.read_exact(&mut size_buf)?;
        let size = protocol::validate_response_frame_size(i32::from_be_bytes(size_buf))?;
        let resp = self.read_exact_alloc(size)?;
        trace!("round_trip: received {} bytes from {:?}", resp.len(), self);
        protocol::validate_response_correlation(&resp, correlation_id)?;
        Ok(resp)
    }

    fn shutdown(&mut self) -> Result<()> {
        let r = self.stream.shutdown(Shutdown::Both);
        debug!("Shut down: {:?} => {:?}", self, r);
        r.map_err(From::from)
    }

    fn negotiate_api_versions(&mut self, client_id: &str) -> Result<()> {
        let req = ApiVersionsRequest::new();
        let mut version = ApiVersionsRequest::MAX_VERSION;

        let corr = self.next_correlation_id();
        let bytes = protocol::encode_request(&req, version, corr, client_id)?;
        let frame = self.round_trip(&bytes, corr)?;
        let mut resp = req.decode(version, frame)?;

        // Per KIP-511, if the broker rejects our preferred ApiVersions version
        // (e.g. v4 on a broker supporting only v3), it returns UNSUPPORTED_VERSION
        // with the v0 body containing its supported ApiVersions range. Retry once
        // on the same socket if its max version is >= MIN_VERSION.
        if resp.error_code == KafkaCode::UnsupportedVersion.code() {
            let Some(range) = resp.api_range(ApiVersionsRequest::API_KEY) else {
                return Err(Error::UnsupportedApiVersion {
                    api_key: ApiVersionsRequest::API_KEY,
                    broker_min: -1,
                    broker_max: -1,
                });
            };
            let fallback = range.max_version.min(ApiVersionsRequest::MAX_VERSION);
            if fallback < ApiVersionsRequest::MIN_VERSION || fallback == version {
                return Err(Error::UnsupportedApiVersion {
                    api_key: ApiVersionsRequest::API_KEY,
                    broker_min: range.min_version,
                    broker_max: range.max_version,
                });
            }
            version = fallback;
            let corr = self.next_correlation_id();
            let bytes = protocol::encode_request(&req, version, corr, client_id)?;
            let frame = self.round_trip(&bytes, corr)?;
            resp = req.decode(version, frame)?;
        }

        let versions = resp.into_broker_api_versions()?;
        self.broker_api_versions = Some(versions);
        Ok(())
    }

    fn authenticate_sasl(&mut self, client_id: &str, sasl: &SaslConfig) -> Result<()> {
        match sasl {
            SaslConfig::Plain(cfg) => {
                let mechanism = "PLAIN";
                let handshake_req = SaslHandshakeRequest::new(mechanism);
                let handshake_ver =
                    self.select_version::<SaslHandshakeRequest<'_>>(handshake_req.max_version())?;
                let corr = self.next_correlation_id();
                let bytes =
                    protocol::encode_request(&handshake_req, handshake_ver, corr, client_id)?;
                let frame = self.round_trip(&bytes, corr)?;
                let resp = handshake_req.decode(handshake_ver, frame)?;
                resp.check_error()?;
                if !resp.enabled_mechanisms.iter().any(|m| m == mechanism) {
                    return Err(Error::Kafka(KafkaCode::UnsupportedSaslMechanism));
                }

                let token = cfg.initial_response();
                let auth_req = SaslAuthenticateRequest::new(token.as_slice());
                let auth_ver =
                    self.select_version::<SaslAuthenticateRequest<'_>>(auth_req.max_version())?;
                let corr = self.next_correlation_id();
                let bytes = protocol::encode_request(&auth_req, auth_ver, corr, client_id)?;
                let frame = self.round_trip(&bytes, corr)?;
                let resp = auth_req.decode(auth_ver, frame)?;
                if let Err(err) = resp.check_error() {
                    if !resp.error_message.is_empty() {
                        warn!("SASL authentication failed: {}", resp.error_message);
                    }
                    return Err(err);
                }
                Ok(())
            }
        }
    }

    fn from_stream(
        stream: KafkaStream,
        id: u32,
        host: &str,
        rw_timeout: Option<Duration>,
    ) -> Result<KafkaConnection> {
        stream.set_read_timeout(rw_timeout)?;
        stream.set_write_timeout(rw_timeout)?;
        Ok(KafkaConnection {
            id,
            host: host.to_owned(),
            stream,
            correlation: 0,
            broker_api_versions: None,
        })
    }

    #[cfg(not(any(feature = "rustls", feature = "openssl")))]
    fn new(id: u32, host: &str, rw_timeout: Option<Duration>) -> Result<KafkaConnection> {
        KafkaConnection::from_stream(connect_tcp(host)?, id, host, rw_timeout)
    }

    #[cfg(any(feature = "rustls", feature = "openssl"))]
    fn new(
        id: u32,
        host: &str,
        rw_timeout: Option<Duration>,
        security: Option<&SecurityConfig>,
    ) -> Result<KafkaConnection> {
        let stream = connect_tcp(host)?;
        let stream = match security {
            Some(security) => KafkaStream::Tls(tls::connect(host, stream, rw_timeout, security)?),
            None => KafkaStream::Plain(stream),
        };
        KafkaConnection::from_stream(stream, id, host, rw_timeout)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::net::{TcpListener, TcpStream};
    use std::thread;
    use std::time::{Duration, Instant};

    #[cfg(any(feature = "rustls", feature = "openssl"))]
    use super::KafkaStream;
    use super::{Connections, KafkaConnection, Pooled};
    use crate::codecs::Writer;
    use crate::error::Error;
    use crate::protocol::{BrokerApiVersions, Request};
    use crate::test_support::{encode_api_versions_v4_ranges, read_frame, write_frame};

    const HOST: &str = "mock-broker";

    struct DummyRequest;

    impl Request for DummyRequest {
        const API_KEY: i16 = 99;
        const MIN_VERSION: i16 = 1;
        const MAX_VERSION: i16 = 3;
        const FIRST_FLEXIBLE: i16 = i16::MAX;

        type Response = (i16, i32);

        fn encode_body(&self, _version: i16, _w: &mut Writer<'_>) -> crate::Result<()> {
            Ok(())
        }

        fn decode(&self, version: i16, frame: Vec<u8>) -> crate::Result<Self::Response> {
            let corr = i32::from_be_bytes(frame[0..4].try_into().unwrap());
            Ok((version, corr))
        }
    }

    fn connected_streams() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let client = TcpStream::connect(address).unwrap();
        let (server, _) = listener.accept().unwrap();
        (client, server)
    }

    fn connections_with_stream(stream: TcpStream, versions: BrokerApiVersions) -> Connections {
        let mut connections =
            Connections::new("test-client".to_owned(), None, Duration::from_secs(60));
        #[cfg(any(feature = "rustls", feature = "openssl"))]
        let stream = KafkaStream::Plain(stream);
        let mut connection = KafkaConnection::from_stream(stream, 0, HOST, None).unwrap();
        connection.broker_api_versions = Some(versions);
        connections
            .conns
            .insert(HOST.to_owned(), Pooled::new(Instant::now(), connection));
        connections
    }

    fn dummy_versions(min: i16, max: i16) -> BrokerApiVersions {
        let mut v = BrokerApiVersions::default();
        v.insert(DummyRequest::API_KEY, min, max);
        v
    }

    #[test]
    fn matching_correlation_keeps_connection_pooled() {
        let (client, mut server) = connected_streams();
        let writer = thread::spawn(move || {
            let req = read_frame(&mut server).unwrap();
            assert_eq!(req.api_key, DummyRequest::API_KEY);
            write_frame(&mut server, &req.correlation_id.to_be_bytes());
        });
        let mut connections = connections_with_stream(client, dummy_versions(1, 3));

        let (ver, corr) = connections
            .send_receive(HOST, Instant::now(), &DummyRequest)
            .unwrap();

        writer.join().unwrap();
        assert_eq!(ver, 3);
        assert_eq!(corr, 1);
        assert!(connections.conns.contains_key(HOST));
    }

    #[test]
    fn correlation_mismatch_evicts_connection() {
        let (client, mut server) = connected_streams();
        let writer = thread::spawn(move || {
            let _ = read_frame(&mut server).unwrap();
            write_frame(&mut server, &999i32.to_be_bytes());
        });
        let mut connections = connections_with_stream(client, dummy_versions(1, 3));

        let error = connections
            .send_receive(HOST, Instant::now(), &DummyRequest)
            .unwrap_err();

        writer.join().unwrap();
        assert!(matches!(
            error,
            Error::CorrelationIdMismatch {
                expected: 1,
                actual: 999
            }
        ));
        assert!(!connections.conns.contains_key(HOST));
    }

    #[test]
    fn incomplete_response_evicts_connection() {
        let (client, mut server) = connected_streams();
        let writer = thread::spawn(move || {
            let _ = read_frame(&mut server).unwrap();
            server.write_all(&8i32.to_be_bytes()).unwrap();
            server.write_all(&[0, 0]).unwrap();
        });
        let mut connections = connections_with_stream(client, dummy_versions(1, 3));

        let error = connections
            .send_receive(HOST, Instant::now(), &DummyRequest)
            .unwrap_err();

        writer.join().unwrap();
        assert!(matches!(error, Error::Io(_)));
        assert!(!connections.conns.contains_key(HOST));
    }

    #[test]
    fn huge_truncated_frame_header_fails_without_huge_allocation() {
        let (client, mut server) = connected_streams();
        let writer = thread::spawn(move || {
            let _ = read_frame(&mut server).unwrap();
            // Bogus 2 GiB frame size followed by immediate EOF.
            server.write_all(&i32::MAX.to_be_bytes()).unwrap();
        });
        let mut connections = connections_with_stream(client, dummy_versions(1, 3));

        let error = connections
            .send_receive(HOST, Instant::now(), &DummyRequest)
            .unwrap_err();

        writer.join().unwrap();
        assert!(matches!(error, Error::Io(_)));
        assert!(!connections.conns.contains_key(HOST));
    }

    #[test]
    fn unsupported_api_version_returns_error_and_keeps_connection_pooled() {
        let (client, _server) = connected_streams();
        // Broker advertises 5..=6 while DummyRequest implements 1..=3.
        let mut connections = connections_with_stream(client, dummy_versions(5, 6));

        let error = connections
            .send_receive(HOST, Instant::now(), &DummyRequest)
            .unwrap_err();

        assert!(matches!(
            error,
            Error::UnsupportedApiVersion {
                api_key: 99,
                broker_min: 5,
                broker_max: 6,
            }
        ));
        assert!(
            connections.conns.contains_key(HOST),
            "pre-send version mismatch must not evict a healthy connection"
        );
    }

    #[test]
    fn two_brokers_with_different_version_ranges_each_receive_negotiated_version() {
        let listener_a = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr_a = listener_a.local_addr().unwrap();
        let listener_b = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr_b = listener_b.local_addr().unwrap();

        let broker_a = thread::spawn(move || {
            let (mut stream, _) = listener_a.accept().unwrap();
            let api_req = read_frame(&mut stream).unwrap();
            assert_eq!(api_req.api_key, 18);
            assert_eq!(api_req.api_version, 4);
            write_frame(
                &mut stream,
                &encode_api_versions_v4_ranges(api_req.correlation_id, &[(18, 0, 4), (99, 1, 2)]),
            );
            let req = read_frame(&mut stream).unwrap();
            write_frame(&mut stream, &req.correlation_id.to_be_bytes());
            req.api_version
        });

        let broker_b = thread::spawn(move || {
            let (mut stream, _) = listener_b.accept().unwrap();
            let api_req = read_frame(&mut stream).unwrap();
            assert_eq!(api_req.api_key, 18);
            assert_eq!(api_req.api_version, 4);
            write_frame(
                &mut stream,
                &encode_api_versions_v4_ranges(api_req.correlation_id, &[(18, 0, 4), (99, 1, 5)]),
            );
            let req = read_frame(&mut stream).unwrap();
            write_frame(&mut stream, &req.correlation_id.to_be_bytes());
            req.api_version
        });

        let mut connections =
            Connections::new("test-client".to_owned(), None, Duration::from_secs(60));
        let now = Instant::now();
        let (ver_a, _) = connections
            .send_receive(&addr_a.to_string(), now, &DummyRequest)
            .unwrap();
        let (ver_b, _) = connections
            .send_receive(&addr_b.to_string(), now, &DummyRequest)
            .unwrap();

        assert_eq!(ver_a, 2);
        assert_eq!(ver_b, 3);
        assert_eq!(broker_a.join().unwrap(), 2);
        assert_eq!(broker_b.join().unwrap(), 3);
    }

    #[test]
    fn send_receive_any_fails_over_to_healthy_pooled_host() {
        let (dead_client, dead_server) = connected_streams();
        drop(dead_server); // immediate EOF on read

        let (good_client, mut good_server) = connected_streams();
        let writer = thread::spawn(move || {
            let req = read_frame(&mut good_server).unwrap();
            write_frame(&mut good_server, &req.correlation_id.to_be_bytes());
        });

        let mut connections =
            Connections::new("test-client".to_owned(), None, Duration::from_secs(60));
        #[cfg(any(feature = "rustls", feature = "openssl"))]
        let (dead_stream, good_stream) = (
            KafkaStream::Plain(dead_client),
            KafkaStream::Plain(good_client),
        );
        #[cfg(not(any(feature = "rustls", feature = "openssl")))]
        let (dead_stream, good_stream) = (dead_client, good_client);

        let now = Instant::now();
        let mut dead_conn =
            KafkaConnection::from_stream(dead_stream, 0, "dead-broker", None).unwrap();
        dead_conn.broker_api_versions = Some(dummy_versions(1, 3));
        connections
            .conns
            .insert("dead-broker".to_owned(), Pooled::new(now, dead_conn));

        let mut good_conn =
            KafkaConnection::from_stream(good_stream, 1, "good-broker", None).unwrap();
        good_conn.broker_api_versions = Some(dummy_versions(1, 3));
        connections
            .conns
            .insert("good-broker".to_owned(), Pooled::new(now, good_conn));

        let (ver, corr) = connections
            .send_receive_any(&[], now, &DummyRequest)
            .unwrap();

        writer.join().unwrap();
        assert_eq!(ver, 3);
        assert_eq!(corr, 1);
    }

    #[test]
    fn api_versions_v4_unsupported_falls_back_to_v3_on_same_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let broker = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let first = read_frame(&mut stream).unwrap();
            assert_eq!(first.api_key, 18);
            assert_eq!(first.api_version, 4);
            let mut v0_err = Vec::new();
            {
                let mut w = Writer::new(&mut v0_err, false);
                w.i32(first.correlation_id);
                w.i16(crate::error::KafkaCode::UnsupportedVersion.code());
                w.i32(1);
                w.i16(18);
                w.i16(0);
                w.i16(3);
            }
            write_frame(&mut stream, &v0_err);

            let second = read_frame(&mut stream).unwrap();
            assert_eq!(second.api_key, 18);
            assert_eq!(second.api_version, 3);
            write_frame(
                &mut stream,
                &encode_api_versions_v4_ranges(second.correlation_id, &[(18, 0, 3), (99, 1, 3)]),
            );

            let req = read_frame(&mut stream).unwrap();
            write_frame(&mut stream, &req.correlation_id.to_be_bytes());
        });

        let mut connections =
            Connections::new("test-client".to_owned(), None, Duration::from_secs(60));
        let (ver, _) = connections
            .send_receive(&addr.to_string(), Instant::now(), &DummyRequest)
            .unwrap();
        broker.join().unwrap();
        assert_eq!(ver, 3);
    }

    #[test]
    fn api_versions_v0_fallback_below_v3_returns_unsupported_api_version() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let broker = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let first = read_frame(&mut stream).unwrap();
            let mut v0_err = Vec::new();
            {
                let mut w = Writer::new(&mut v0_err, false);
                w.i32(first.correlation_id);
                w.i16(crate::error::KafkaCode::UnsupportedVersion.code());
                w.i32(1);
                w.i16(18);
                w.i16(0);
                w.i16(2);
            }
            write_frame(&mut stream, &v0_err);
        });

        let mut connections =
            Connections::new("test-client".to_owned(), None, Duration::from_secs(60));
        let err = connections
            .send_receive(&addr.to_string(), Instant::now(), &DummyRequest)
            .unwrap_err();
        broker.join().unwrap();
        assert!(matches!(
            err,
            Error::UnsupportedApiVersion {
                api_key: 18,
                broker_min: 0,
                broker_max: 2,
            }
        ));
    }

    #[test]
    fn send_receive_evicts_connection_on_decoded_unsupported_version_response() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use crate::protocol::MetadataRequest;
        use crate::test_support::encode_api_versions_v4;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_server = Arc::clone(&accepts);

        let broker = thread::spawn(move || {
            for attempt in 0..2 {
                let (mut stream, _) = listener.accept().unwrap();
                accepts_server.fetch_add(1, Ordering::SeqCst);

                let api_req = read_frame(&mut stream).unwrap();
                assert_eq!(api_req.api_key, 18);
                write_frame(&mut stream, &encode_api_versions_v4(api_req.correlation_id));

                let md_req = read_frame(&mut stream).unwrap();
                assert_eq!(md_req.api_key, 3);
                let mut resp = Vec::new();
                {
                    let mut w = Writer::new(&mut resp, true);
                    w.i32(md_req.correlation_id);
                    w.tags();
                    w.i32(0); // throttle_time_ms
                    w.array_len(0).unwrap(); // brokers
                    w.nullable_string(None).unwrap(); // cluster_id
                    w.i32(-1); // controller_id
                    w.array_len(0).unwrap(); // topics
                    let err_code = if attempt == 0 {
                        crate::error::KafkaCode::UnsupportedVersion.code()
                    } else {
                        0
                    };
                    w.i16(err_code);
                    w.tags();
                }
                write_frame(&mut stream, &resp);
            }
        });

        let mut connections =
            Connections::new("test-client".to_owned(), None, Duration::from_secs(60));
        let topics: [&str; 0] = [];
        let req = MetadataRequest::new_with_auto_topic_creation(&topics, false);

        let first = connections
            .send_receive(&addr.to_string(), Instant::now(), &req)
            .unwrap();
        assert_eq!(
            first.error,
            crate::error::KafkaCode::UnsupportedVersion.code()
        );

        // Connection must have been evicted so the second call opens a fresh socket
        // and renegotiates ApiVersions.
        let second = connections
            .send_receive(&addr.to_string(), Instant::now(), &req)
            .unwrap();
        assert_eq!(second.error, 0);

        drop(connections);
        broker.join().unwrap();
        assert_eq!(accepts.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn sasl_plain_authentication_success_and_error_paths() {
        use crate::client::SaslConfig;

        let sasl_ranges = [(17, 0, 1), (18, 0, 4), (36, 0, 2), (99, 1, 3)];

        // 1) Successful SASL/PLAIN handshake + authenticate followed by normal RPC.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let broker = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();

            let api_req = read_frame(&mut stream).unwrap();
            assert_eq!(api_req.api_key, 18);
            write_frame(
                &mut stream,
                &encode_api_versions_v4_ranges(api_req.correlation_id, &sasl_ranges),
            );

            let hs_req = read_frame(&mut stream).unwrap();
            assert_eq!(hs_req.api_key, 17);
            let mut hs_resp = Vec::new();
            {
                let mut w = Writer::new(&mut hs_resp, false);
                w.i32(hs_req.correlation_id);
                w.i16(0); // error_code
                w.array(&["PLAIN"], |w, &m| w.string(m)).unwrap();
            }
            write_frame(&mut stream, &hs_resp);

            let auth_req = read_frame(&mut stream).unwrap();
            assert_eq!(auth_req.api_key, 36);
            assert!(auth_req.body.windows(10).any(|w| w == b"\0user\0pass"));
            let mut auth_resp = Vec::new();
            {
                let mut w = Writer::new(&mut auth_resp, true);
                w.i32(auth_req.correlation_id);
                w.tags();
                w.i16(0); // error_code
                w.nullable_string(None).unwrap();
                w.bytes(&[]).unwrap();
                w.i64(0);
                w.tags();
            }
            write_frame(&mut stream, &auth_resp);

            let dummy = read_frame(&mut stream).unwrap();
            write_frame(&mut stream, &dummy.correlation_id.to_be_bytes());
        });

        let mut connections =
            Connections::new("test-client".to_owned(), None, Duration::from_secs(60));
        connections.set_sasl_config(Some(SaslConfig::plain("user", "pass")));
        let (ver, _) = connections
            .send_receive(&addr.to_string(), Instant::now(), &DummyRequest)
            .unwrap();
        assert_eq!(ver, 3);
        drop(connections);
        broker.join().unwrap();

        // 2) SaslAuthenticate returning SaslAuthenticationFailed surfaces the Kafka error.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let broker = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();

            let api_req = read_frame(&mut stream).unwrap();
            write_frame(
                &mut stream,
                &encode_api_versions_v4_ranges(api_req.correlation_id, &sasl_ranges),
            );

            let hs_req = read_frame(&mut stream).unwrap();
            let mut hs_resp = Vec::new();
            {
                let mut w = Writer::new(&mut hs_resp, false);
                w.i32(hs_req.correlation_id);
                w.i16(0);
                w.array(&["PLAIN"], |w, &m| w.string(m)).unwrap();
            }
            write_frame(&mut stream, &hs_resp);

            let auth_req = read_frame(&mut stream).unwrap();
            let mut auth_resp = Vec::new();
            {
                let mut w = Writer::new(&mut auth_resp, true);
                w.i32(auth_req.correlation_id);
                w.tags();
                w.i16(crate::error::KafkaCode::SaslAuthenticationFailed.code());
                w.nullable_string(Some("invalid credentials")).unwrap();
                w.bytes(&[]).unwrap();
                w.i64(0);
                w.tags();
            }
            write_frame(&mut stream, &auth_resp);
        });

        let mut connections =
            Connections::new("test-client".to_owned(), None, Duration::from_secs(60));
        connections.set_sasl_config(Some(SaslConfig::plain("user", "wrong")));
        let err = connections
            .send_receive(&addr.to_string(), Instant::now(), &DummyRequest)
            .unwrap_err();
        broker.join().unwrap();
        assert!(matches!(
            err,
            Error::Kafka(crate::error::KafkaCode::SaslAuthenticationFailed)
        ));
    }
}
