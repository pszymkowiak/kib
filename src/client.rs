//! A small HTTP/1.1 client over plain TCP or rustls: enough for registries
//! (redirects to blob storage, chunked bodies) and for a Kubernetes API
//! server (bearer token, JSON, watch streams). One TLS stack for the whole
//! binary, and no URL or IDNA crates.
use serde_json::Value;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};

pub trait Stream: Read + Write + Send {}
impl<T: Read + Write + Send> Stream for T {}

/// The servers of a replicated control plane a client may use (`--server a,b,c`, and those it
/// learnt of since), and which answered last.
static SERVERS: RwLock<Vec<Url>> = RwLock::new(Vec::new());
/// Those it was given.
static GIVEN: OnceLock<Vec<Url>> = OnceLock::new();
static CURRENT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// `--server a,b,c`: the first is the client's base; the others are where it goes when one
/// does not answer.
pub fn set_servers(list: &str) -> io::Result<Url> {
    let urls: Vec<Url> = list.split(',').filter(|x| !x.trim().is_empty()).map(|x| Url::parse(x.trim())).collect::<io::Result<_>>()?;
    let first = urls.first().cloned().ok_or_else(|| io::Error::other("no server"))?;
    let _ = GIVEN.set(urls.clone());
    *SERVERS.write().unwrap_or_else(|e| e.into_inner()) = urls;
    Ok(first)
}

/// The servers a control plane has now (host:port), known besides those given (`base`, or
/// `--server a,b,c`), in place of those learnt before. Whether that changed anything.
pub fn learn_servers(base: &Url, found: &[String]) -> bool {
    let given = GIVEN.get().cloned().unwrap_or_else(|| vec![base.clone()]);
    let mut list = SERVERS.write().unwrap_or_else(|e| e.into_inner());
    let new = with_found(given, found);
    let same = |a: &Url, b: &Url| a.host == b.host && a.port == b.port;
    if new.len() == list.len().max(1) && list.iter().zip(&new).all(|(a, b)| same(a, b)) {
        return false;
    }
    // The one in use stays the one in use, wherever it is in the new list.
    let at = list.get(CURRENT.load(std::sync::atomic::Ordering::Relaxed)).and_then(|u| new.iter().position(|n| same(n, u))).unwrap_or(0);
    CURRENT.store(at, std::sync::atomic::Ordering::Relaxed);
    *list = new;
    true
}

/// Which of the servers is in use: another number once a client had to go to another.
pub fn current() -> usize {
    CURRENT.load(std::sync::atomic::Ordering::Relaxed)
}

/// The servers given, then those found (host:port, reached as the first one is), each once.
fn with_found(given: Vec<Url>, found: &[String]) -> Vec<Url> {
    let tls = given.first().is_some_and(|u| u.tls);
    let mut all = given;
    for f in found {
        let Ok(u) = Url::parse(&format!("{}://{f}", if tls { "https" } else { "http" })) else { continue };
        if !all.iter().any(|a| a.host == u.host && a.port == u.port) {
            all.push(u);
        }
    }
    all
}

/// `https://host:port/path` taken apart.
#[derive(Clone, Debug)]
pub struct Url {
    pub tls: bool,
    pub host: String,
    pub port: u16,
    pub path: String,
}

impl Url {
    pub fn parse(s: &str) -> io::Result<Url> {
        let bad = || io::Error::new(io::ErrorKind::InvalidInput, format!("not an http(s) URL: {s}"));
        let (tls, rest) = match s.split_once("://") {
            Some(("https", r)) => (true, r),
            Some(("http", r)) => (false, r),
            _ => return Err(bad()),
        };
        let (auth, path) = rest.find('/').map_or((rest, "/"), |i| (&rest[..i], &rest[i..]));
        let (host, port) = match auth.rsplit_once(':') {
            Some((h, p)) if !h.ends_with(']') || auth.starts_with('[') => match p.parse::<u16>() {
                Ok(p) => (h, p),
                Err(_) if auth.starts_with('[') && auth.ends_with(']') => (auth, if tls { 443 } else { 80 }),
                Err(_) => return Err(bad()),
            },
            _ => (auth, if tls { 443 } else { 80 }),
        };
        if host.is_empty() {
            return Err(bad());
        }
        Ok(Url { tls, host: host.trim_start_matches('[').trim_end_matches(']').to_string(), port, path: path.to_string() })
    }

    fn origin(&self) -> String {
        let host = if self.host.contains(':') { format!("[{}]", self.host) } else { self.host.clone() };
        format!("{}://{host}:{}", if self.tls { "https" } else { "http" }, self.port)
    }
}

/// The CA bundle of the host, found where the common distributions keep it.
fn system_roots() -> rustls::RootCertStore {
    use rustls::pki_types::{pem::PemObject, CertificateDer};
    let mut roots = rustls::RootCertStore::empty();
    for f in ["/etc/ssl/certs/ca-certificates.crt", "/etc/pki/tls/certs/ca-bundle.crt", "/etc/ssl/cert.pem", "/etc/ssl/ca-bundle.pem"] {
        if let Ok(iter) = CertificateDer::pem_file_iter(f) {
            for c in iter.flatten() {
                let _ = roots.add(c);
            }
            if !roots.is_empty() {
                break;
            }
        }
    }
    roots
}

pub fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    // ring without post-quantum key exchange: one small TLS stack for registries and the API.
    #[allow(deprecated)]
    Arc::new(rustls::crypto::ring::default_provider())
}

/// TLS settings: the system's CAs, or only the given CA bundle.
pub fn tls_config(ca_file: Option<&str>) -> io::Result<Arc<rustls::ClientConfig>> {
    tls_config_as(ca_file, None)
}

/// `tls_config`, with the client certificate `shown` gives at each connection.
pub fn tls_config_as(ca_file: Option<&str>, shown: Option<Arc<dyn rustls::client::ResolvesClientCert>>) -> io::Result<Arc<rustls::ClientConfig>> {
    use rustls::pki_types::{pem::PemObject, CertificateDer};
    let roots = match ca_file {
        Some(f) => {
            let mut roots = rustls::RootCertStore::empty();
            for c in CertificateDer::pem_file_iter(f).map_err(|e| io::Error::other(format!("{f}: {e:?}")))? {
                roots.add(c.map_err(|e| io::Error::other(format!("{f}: {e:?}")))?).map_err(|e| io::Error::other(format!("{f}: {e}")))?;
            }
            roots
        }
        None => system_roots(),
    };
    let config = rustls::ClientConfig::builder_with_provider(provider()).with_safe_default_protocol_versions().map_err(io::Error::other)?
        .with_root_certificates(roots);
    Ok(Arc::new(match shown {
        Some(s) => {
            let mut config = config.with_client_cert_resolver(s);
            // A session taken up again is the client it was then: without the certificate given
            // since, or with the one renewed since.
            config.resumption = rustls::client::Resumption::disabled();
            config
        }
        None => config.with_no_client_auth(),
    }))
}

/// TLS settings from PEM in memory: the CA (the system's when empty), and a client
/// certificate and key when given (kind and k3s clusters authenticate their admin so).
pub fn tls_from_pem(ca: &[u8], cert: &[u8], key: &[u8], insecure: bool) -> io::Result<Arc<rustls::ClientConfig>> {
    use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
    let builder = rustls::ClientConfig::builder_with_provider(provider()).with_safe_default_protocol_versions().map_err(io::Error::other)?;
    let builder = if insecure {
        builder.dangerous().with_custom_certificate_verifier(Arc::new(NoVerify(provider())))
    } else {
        let roots = if ca.is_empty() {
            system_roots()
        } else {
            let mut roots = rustls::RootCertStore::empty();
            for c in CertificateDer::pem_slice_iter(ca) {
                roots.add(c.map_err(|e| io::Error::other(format!("CA: {e:?}")))?).map_err(io::Error::other)?;
            }
            roots
        };
        builder.with_root_certificates(roots)
    };
    let config = if cert.is_empty() {
        builder.with_no_client_auth()
    } else {
        let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert).collect::<Result<_, _>>().map_err(|e| io::Error::other(format!("client certificate: {e:?}")))?;
        let key = PrivateKeyDer::from_pem_slice(key).map_err(|e| io::Error::other(format!("client key: {e:?}")))?;
        builder.with_client_auth_cert(chain, key).map_err(io::Error::other)?
    };
    Ok(Arc::new(config))
}

/// For HTTPS probes, whose certificate is not checked, as kubelet's. Their keys are X25519's when the
/// server has it, as kubelet's too: P-384, which rustls proposes first for what must stay secret for
/// long, takes several times the work of all the rest, and a probe has no secret nor knows whom it
/// speaks to.
pub fn tls_of_probes() -> Arc<rustls::ClientConfig> {
    static ONE: std::sync::OnceLock<Arc<rustls::ClientConfig>> = std::sync::OnceLock::new();
    ONE.get_or_init(|| {
        let mut p = rustls::crypto::CryptoProvider::clone(&provider());
        p.kx_groups.sort_by_key(|g| g.name() != rustls::NamedGroup::X25519);
        let p = Arc::new(p);
        let mut config = rustls::ClientConfig::builder_with_provider(p.clone()).with_safe_default_protocol_versions().expect("ring has TLS 1.2 and 1.3")
            .dangerous().with_custom_certificate_verifier(Arc::new(NoVerify(p))).with_no_client_auth();
        // Each from the start, as kubelet's: a session taken up again saves next to nothing.
        config.resumption = rustls::client::Resumption::disabled();
        Arc::new(config)
    }).clone()
}

/// For `insecure-skip-tls-verify`: any certificate goes.
#[derive(Debug)]
struct NoVerify(Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for NoVerify {
    fn verify_server_cert(&self, _: &rustls::pki_types::CertificateDer, _: &[rustls::pki_types::CertificateDer], _: &rustls::pki_types::ServerName,
        _: &[u8], _: rustls::pki_types::UnixTime) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(&self, m: &[u8], c: &rustls::pki_types::CertificateDer, d: &rustls::DigitallySignedStruct) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(m, c, d, &self.0.signature_verification_algorithms)
    }
    fn verify_tls13_signature(&self, m: &[u8], c: &rustls::pki_types::CertificateDer, d: &rustls::DigitallySignedStruct) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(m, c, d, &self.0.signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// One HTTPS POST to `addr`, whose certificate must be issued by `ca_pem` (or a system CA when
/// empty) for `server_name`: the API server's calls to admission webhooks. Status and body.
pub fn post_once(addr: std::net::SocketAddr, server_name: &str, ca_pem: &[u8], path: &str, body: &[u8], timeout: Duration) -> io::Result<(u16, Vec<u8>)> {
    request_once(addr, server_name, ca_pem, false, "POST", path, "application/json", body, timeout).map(|(code, _, body)| (code, body))
}

/// One HTTPS request to `addr` (its certificate issued by `ca_pem`, a system CA when empty, or
/// not checked when `insecure`) for `server_name`: status, content type and body.
#[allow(clippy::too_many_arguments)]
pub fn request_once(addr: std::net::SocketAddr, server_name: &str, ca_pem: &[u8], insecure: bool, method: &str, path: &str, ctype: &str, body: &[u8], timeout: Duration) -> io::Result<(u16, String, Vec<u8>)> {
    request_as(addr, server_name, ca_pem, insecure, None, &[], method, path, ctype, body, timeout)
}

/// `request_once`, with a client certificate (PEM certificate and key) and more headers.
#[allow(clippy::too_many_arguments)]
pub fn request_as(addr: std::net::SocketAddr, server_name: &str, ca_pem: &[u8], insecure: bool, client: Option<(&str, &str)>, headers: &[(String, String)],
    method: &str, path: &str, ctype: &str, body: &[u8], timeout: Duration) -> io::Result<(u16, String, Vec<u8>)> {
    request_warned(addr, server_name, ca_pem, insecure, client, headers, method, path, ctype, body, timeout).map(|(code, ctype, out, _)| (code, ctype, out))
}

/// `request_as`, with the warnings of the answer (its Warning headers' texts).
#[allow(clippy::too_many_arguments)]
pub fn request_warned(addr: std::net::SocketAddr, server_name: &str, ca_pem: &[u8], insecure: bool, client: Option<(&str, &str)>, headers: &[(String, String)],
    method: &str, path: &str, ctype: &str, body: &[u8], timeout: Duration) -> io::Result<(u16, String, Vec<u8>, Vec<String>)> {
    use rustls::pki_types::{pem::PemObject, CertificateDer};
    let cfg = if let Some((cert, key)) = client {
        tls_from_pem(ca_pem, cert.as_bytes(), key.as_bytes(), insecure)?
    } else if insecure {
        tls_from_pem(b"", b"", b"", true)?
    } else if ca_pem.is_empty() {
        public_tls()?
    } else {
        let mut roots = rustls::RootCertStore::empty();
        let mut listed = Vec::new();
        for c in CertificateDer::pem_slice_iter(ca_pem) {
            let c = c.map_err(|e| io::Error::other(format!("caBundle: {e:?}")))?;
            listed.push(c.as_ref().to_vec());
            // A server's own certificate in the bundle is not an authority: rustls refuses it as
            // a root, and it is accepted below as Go accepts it.
            let _ = roots.add(c);
        }
        let p = provider();
        let inner = rustls::client::WebPkiServerVerifier::builder_with_provider(Arc::new(roots), p.clone()).build();
        let verifier: Arc<dyn rustls::client::danger::ServerCertVerifier> = match inner {
            Ok(inner) => Arc::new(Bundle { inner, listed, provider: p.clone() }),
            // No authority at all in the bundle: only the certificates it lists.
            Err(_) => Arc::new(Listed { listed, provider: p.clone() }),
        };
        Arc::new(rustls::ClientConfig::builder_with_provider(p).with_safe_default_protocol_versions().map_err(io::Error::other)?
            .dangerous().with_custom_certificate_verifier(verifier).with_no_client_auth())
    };
    let tcp = TcpStream::connect_timeout(&addr, timeout)?;
    tcp.set_read_timeout(Some(timeout))?;
    tcp.set_write_timeout(Some(timeout))?;
    let name = rustls::pki_types::ServerName::try_from(server_name.to_string()).map_err(|e| io::Error::other(format!("{server_name}: {e}")))?;
    let conn = rustls::ClientConnection::new(cfg, name).map_err(io::Error::other)?;
    let mut s: Box<dyn Stream> = Box::new(rustls::StreamOwned::new(conn, tcp));
    let mut ct = if ctype.is_empty() { String::new() } else { format!("Content-Type: {ctype}\r\n") };
    for (k, v) in headers {
        ct.push_str(&format!("{k}: {v}\r\n"));
    }
    // An Accept among the headers given replaces the default.
    let accept = if headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("accept")) { "" } else { "Accept: application/json, */*\r\n" };
    let request = format!("{method} {path} HTTP/1.1\r\nHost: {server_name}\r\n{ct}{accept}Content-Length: {}\r\nConnection: close\r\n\r\n", body.len());
    s.write_all(request.as_bytes())?;
    s.write_all(body)?;
    s.flush()?;
    let mut rd = BufReader::new(s);
    let resp = head(&mut rd, method)?;
    let ctype = resp.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("content-type")).map(|(_, v)| v.clone()).unwrap_or_else(|| "application/json".into());
    let mut reader = Reader { rd, body: resp.body };
    let mut out = Vec::new();
    let _ = reader.read_to_end(&mut out);
    // `299 - "the text"`, as the API server writes them.
    let warnings = resp.headers.iter().filter(|(k, _)| k.eq_ignore_ascii_case("warning"))
        .filter_map(|(_, v)| serde_json::from_str(v.strip_prefix("299 - ")?).ok()).collect();
    Ok((resp.status, ctype, out, warnings))
}

fn public_tls() -> io::Result<Arc<rustls::ClientConfig>> {
    static CFG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    if let Some(c) = CFG.get() {
        return Ok(c.clone());
    }
    let c = tls_config(None)?;
    Ok(CFG.get_or_init(|| c).clone())
}

/// The socket, whose reads give up after `patience`, and whose reader gives its free memory back
/// when it is kept waiting (crate::heap, Linux's).
#[cfg(target_os = "linux")]
pub use crate::heap::{rest, Waiting};
#[cfg(target_os = "linux")]
pub fn waiting(tcp: TcpStream, patience: Duration) -> io::Result<Waiting> {
    Waiting::new(tcp, patience)
}
#[cfg(not(target_os = "linux"))]
pub fn waiting(tcp: TcpStream, patience: Duration) -> io::Result<TcpStream> {
    tcp.set_read_timeout(Some(patience))?;
    Ok(tcp)
}
#[cfg(not(target_os = "linux"))]
pub fn rest() {}

fn connect(u: &Url, tls: Option<&Arc<rustls::ClientConfig>>, timeout: Duration) -> io::Result<Box<dyn Stream>> {
    connect_for(u, tls, timeout, Duration::from_secs(120))
}

/// As `connect`; `silence`: how long a read waits for a server that says nothing.
fn connect_for(u: &Url, tls: Option<&Arc<rustls::ClientConfig>>, timeout: Duration, silence: Duration) -> io::Result<Box<dyn Stream>> {
    let addr = (u.host.as_str(), u.port).to_socket_addrs()?.next().ok_or_else(|| io::Error::other(format!("{}: no address", u.host)))?;
    let tcp = TcpStream::connect_timeout(&addr, timeout)?;
    tcp.set_nodelay(true)?;
    // A machine that vanished acknowledges nothing: what is asked on a connection kept to it fails
    // in ten seconds, not after `silence`.
    #[cfg(target_os = "linux")]
    unsafe {
        let ms: libc::c_uint = 10_000;
        libc::setsockopt(std::os::fd::AsRawFd::as_raw_fd(&tcp), libc::IPPROTO_TCP, libc::TCP_USER_TIMEOUT, (&raw const ms).cast(), std::mem::size_of_val(&ms) as u32);
    }
    let tcp = waiting(tcp, silence)?;
    if !u.tls {
        return Ok(Box::new(tcp));
    }
    let cfg = match tls {
        Some(c) => c.clone(),
        None => public_tls()?,
    };
    let name = rustls::pki_types::ServerName::try_from(u.host.clone()).map_err(|e| io::Error::other(format!("{}: {e}", u.host)))?;
    let conn = rustls::ClientConnection::new(cfg, name).map_err(io::Error::other)?;
    Ok(Box::new(rustls::StreamOwned::new(conn, tcp)))
}

/// A response whose body has not been read yet.
pub struct Response {
    pub status: u16,
    headers: Vec<(String, String)>,
    body: Body,
}

enum Body {
    Length(u64),
    Chunked { left: u64, done: bool },
    Close,
}

impl Response {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }
}

/// The body of a response, read as it arrives.
pub struct Reader {
    rd: BufReader<Box<dyn Stream>>,
    body: Body,
}

impl Read for Reader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match &mut self.body {
            Body::Length(0) => Ok(0),
            Body::Length(left) => {
                let n = self.rd.by_ref().take(*left).read(buf)?;
                if n == 0 {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                *left -= n as u64;
                Ok(n)
            }
            Body::Close => self.rd.read(buf),
            Body::Chunked { done: true, .. } => Ok(0),
            Body::Chunked { left, done } => {
                if *left == 0 {
                    let mut line = String::new();
                    self.rd.by_ref().take(1024).read_line(&mut line)?;
                    if line.trim().is_empty() {
                        line.clear();
                        self.rd.by_ref().take(1024).read_line(&mut line)?;
                    }
                    let size = u64::from_str_radix(line.trim().split(';').next().unwrap_or(""), 16)
                        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad chunk size"))?;
                    if size == 0 {
                        // Trailers end with an empty line.
                        loop {
                            let mut t = String::new();
                            if self.rd.by_ref().take(16 << 10).read_line(&mut t)? == 0 || t.trim().is_empty() {
                                break;
                            }
                        }
                        *done = true;
                        return Ok(0);
                    }
                    *left = size;
                }
                let n = self.rd.by_ref().take(*left).read(buf)?;
                if n == 0 {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                *left -= n as u64;
                if *left == 0 {
                    let mut crlf = [0u8; 2];
                    self.rd.read_exact(&mut crlf)?;
                }
                Ok(n)
            }
        }
    }
}

impl Reader {
    /// Reads what is left so the connection can carry the next request.
    fn finish(&mut self) -> bool {
        match self.body {
            Body::Close => false,
            _ => io::copy(self, &mut io::sink()).is_ok(),
        }
    }
}

fn head(rd: &mut BufReader<Box<dyn Stream>>, method: &str) -> io::Result<Response> {
    let mut line = String::new();
    if rd.by_ref().take(16 << 10).read_line(&mut line)? == 0 {
        return Err(io::Error::new(io::ErrorKind::ConnectionAborted, "the server closed the connection"));
    }
    let status = line.split_whitespace().nth(1).and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, format!("bad status line: {}", line.trim())))?;
    let mut headers = Vec::new();
    loop {
        let mut h = String::new();
        rd.by_ref().take(16 << 10).read_line(&mut h)?;
        let h = h.trim_end();
        if h.is_empty() {
            break;
        }
        if let Some((k, v)) = h.split_once(':') {
            headers.push((k.trim().to_string(), v.trim().to_string()));
        }
    }
    let get = |n: &str| headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(n)).map(|(_, v)| v.as_str());
    let body = if method == "HEAD" || status == 204 || status == 304 {
        Body::Length(0)
    } else if get("transfer-encoding").map_or(false, |v| v.to_ascii_lowercase().contains("chunked")) {
        Body::Chunked { left: 0, done: false }
    } else if let Some(n) = get("content-length").and_then(|v| v.parse().ok()) {
        Body::Length(n)
    } else {
        Body::Close
    };
    Ok(Response { status, headers, body })
}

fn write_request(s: &mut dyn Write, method: &str, u: &Url, headers: &[(&str, &str)], body: &[u8]) -> io::Result<()> {
    let host = if (u.tls && u.port == 443) || (!u.tls && u.port == 80) { u.host.clone() } else { format!("{}:{}", u.host, u.port) };
    let mut out = format!("{method} {} HTTP/1.1\r\nHost: {host}\r\nUser-Agent: kib/{}\r\n", u.path, env!("CARGO_PKG_VERSION"));
    for (k, v) in headers {
        out.push_str(&format!("{k}: {v}\r\n"));
    }
    if !body.is_empty() || matches!(method, "POST" | "PUT" | "PATCH") {
        out.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    out.push_str("\r\n");
    let mut bytes = out.into_bytes();
    bytes.extend_from_slice(body);
    s.write_all(&bytes)?;
    s.flush()
}

/// The buffer of a connection kept open: for heads and chunk sizes, as a larger read goes past it.
/// A buffer is written whole at the first read, and is the connection's for as long as it lasts.
const HEAD: usize = 8 << 10;
/// What one read of a TLS connection gives at most: a record.
const RECORD: usize = 16 << 10;

/// One GET, following redirects (registries send blobs to a CDN): status, headers and a body reader.
pub fn get(url: &str, headers: &[(&str, &str)]) -> io::Result<(Response, Reader)> {
    fetch("GET", url, headers)
}

/// As `get`, or a HEAD: what a GET would answer, without its body.
pub fn fetch(method: &str, url: &str, headers: &[(&str, &str)]) -> io::Result<(Response, Reader)> {
    let mut u = Url::parse(url)?;
    let mut auth = true;
    for _ in 0..8 {
        let mut s = connect(&u, None, Duration::from_secs(15))?;
        // A redirect to another host must not carry our registry token.
        let hs: Vec<(&str, &str)> = headers.iter().copied().filter(|(k, _)| auth || !k.eq_ignore_ascii_case("authorization")).collect();
        write_request(&mut *s, method, &u, &[hs.as_slice(), &[("Connection", "close")]].concat(), b"")?;
        let mut rd = BufReader::with_capacity(64 << 10, s);
        let resp = head(&mut rd, method)?;
        if matches!(resp.status, 301 | 302 | 303 | 307 | 308) {
            let loc = resp.header("location").unwrap_or("").to_string();
            let next = if loc.starts_with("http") { Url::parse(&loc)? } else { Url { path: loc, ..u.clone() } };
            // The path without its query: a CDN's carries a signature.
            debug!("client: {method} {}{} redirected ({}) to {}{}", u.host, u.path.split('?').next().unwrap_or(""), resp.status, next.host, next.path.split('?').next().unwrap_or(""));
            auth = auth && next.host == u.host;
            u = next;
            continue;
        }
        let Response { status, headers, body } = resp;
        return Ok((Response { status, headers, body: Body::Close }, Reader { rd, body }));
    }
    Err(io::Error::other(format!("{url}: too many redirects")))
}

/// One POST of a JSON body to `url` (HTTPS checked against the system's CAs, or plain HTTP),
/// no redirect followed: its status. Connecting, writing and reading each give up after
/// `timeout` (the name's lookup is the system's).
pub fn post(url: &str, body: &[u8], timeout: Duration) -> io::Result<u16> {
    let u = Url::parse(url)?;
    let addr = (u.host.as_str(), u.port).to_socket_addrs()?.next().ok_or_else(|| io::Error::other(format!("{}: no address", u.host)))?;
    let tcp = TcpStream::connect_timeout(&addr, timeout)?;
    tcp.set_read_timeout(Some(timeout))?;
    tcp.set_write_timeout(Some(timeout))?;
    let mut s: Box<dyn Stream> = if u.tls {
        let name = rustls::pki_types::ServerName::try_from(u.host.clone()).map_err(|e| io::Error::other(format!("{}: {e}", u.host)))?;
        Box::new(rustls::StreamOwned::new(rustls::ClientConnection::new(public_tls()?, name).map_err(io::Error::other)?, tcp))
    } else {
        Box::new(tcp)
    };
    write_request(&mut *s, "POST", &u, &[("Content-Type", "application/json"), ("Connection", "close")], body)?;
    Ok(head(&mut BufReader::new(s), "POST")?.status)
}

/// Where a Kubernetes API server is and how to talk to it.
#[derive(Clone)]
pub struct Api {
    pub base: Url,
    pub token: Option<String>,
    pub tls: Option<Arc<rustls::ClientConfig>>,
}

/// A client of one API server, keeping its connection open between requests.
pub struct Conn {
    api: Api,
    rd: Option<BufReader<Box<dyn Stream>>>,
}

#[derive(Debug)]
pub struct Failure {
    pub code: u16,
    pub message: String,
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{} {}", self.code, self.message)
    }
}

impl From<io::Error> for Failure {
    fn from(e: io::Error) -> Failure {
        Failure { code: 0, message: e.to_string() }
    }
}

/// Connections nobody uses now, the one used last at the end.
static KEPT: Mutex<Vec<(Conn, Instant)>> = Mutex::new(Vec::new());

/// How long a connection is kept without use: each has a thread of the server's to itself, and
/// something on the way may drop it without a word. A node's heartbeat, every ten seconds, keeps one.
const KEEP: Duration = Duration::from_secs(15);

/// A connection taken for a moment, then left to the others.
pub struct Lent(Option<Conn>);

impl std::ops::Deref for Lent {
    type Target = Conn;
    fn deref(&self) -> &Conn {
        self.0.as_ref().expect("lent")
    }
}

impl std::ops::DerefMut for Lent {
    fn deref_mut(&mut self) -> &mut Conn {
        self.0.as_mut().expect("lent")
    }
}

impl Drop for Lent {
    fn drop(&mut self) {
        let mut kept = KEPT.lock().unwrap_or_else(|e| e.into_inner());
        // Those of a busier moment, not needed since: closed once the others may go on.
        let quiet = kept.iter().take_while(|(_, used)| used.elapsed() >= KEEP).count();
        let _closed: Vec<_> = kept.drain(..quiet).collect();
        if let Some(c) = self.0.take().filter(|c| c.rd.is_some()) {
            kept.push((c, Instant::now()));
        }
        drop(kept);
    }
}

impl Api {
    pub fn conn(&self) -> Conn {
        Conn { api: self.clone(), rd: None }
    }

    /// The servers known of the control plane this one is of; itself alone when there is no other.
    fn servers(&self) -> Vec<Url> {
        let list = SERVERS.read().unwrap_or_else(|e| e.into_inner());
        if list.iter().any(|u| u.host == self.base.host && u.port == self.base.port) { list.clone() } else { vec![self.base.clone()] }
    }

    /// Whether there are several, any of which may be the next one used.
    pub fn several(&self) -> bool {
        self.servers().len() > 1
    }

    /// What each server known answers to a GET, by its origin: None from one that does not. Each
    /// is asked itself, on a connection of its own; one that is dead or stuck holds the caller up
    /// for a few seconds, no more.
    pub fn ask_each(&self, path: &str) -> Vec<(String, Option<Value>)> {
        self.servers().into_iter().map(|u| {
            let u = Url { path: path.to_string(), ..u };
            let answer = connect_for(&u, self.tls.as_ref(), Duration::from_secs(2), Duration::from_secs(2)).map_err(Failure::from).and_then(|s| self.stream_on(&u, s));
            (u.origin(), answer.ok().and_then(|r| serde_json::from_reader(r).ok()))
        }).collect()
    }

    /// A connection for a request or a few: the one used last by whoever is done with it, open
    /// already, else a new one. For the threads that have something to ask now and then.
    pub fn lent(&self) -> Lent {
        let same = |c: &Conn| {
            let tls = match (&c.api.tls, &self.tls) {
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                (a, b) => a.is_none() && b.is_none(),
            };
            tls && c.api.token == self.token && c.api.base.origin() == self.base.origin()
        };
        let mut kept = KEPT.lock().unwrap_or_else(|e| e.into_inner());
        let last = kept.iter().rposition(|(c, used)| used.elapsed() < KEEP && same(c));
        Lent(Some(last.map_or_else(|| self.conn(), |i| kept.remove(i).0)))
    }

    fn open(&self, path: &str) -> io::Result<(Url, Box<dyn Stream>)> {
        // Several servers of one control plane (`--server a,b,c`): the one that answered last
        // first, then the others in turn.
        let list = self.servers();
        if list.len() > 1 {
            let first = CURRENT.load(std::sync::atomic::Ordering::Relaxed).min(list.len() - 1);
            let mut last = None;
            for i in 0..list.len() {
                let at = (first + i) % list.len();
                let u = Url { path: path.to_string(), ..list[at].clone() };
                match connect(&u, self.tls.as_ref(), Duration::from_secs(5)) {
                    Ok(s) => {
                        if at != first {
                            info!("client: API server {}:{} now used ({} servers known)", u.host, u.port, list.len());
                        }
                        CURRENT.store(at, std::sync::atomic::Ordering::Relaxed);
                        return Ok((u, s));
                    }
                    Err(e) => {
                        debug!("client: API server {}:{}: {e}; trying the next", u.host, u.port);
                        last = Some(e)
                    }
                }
            }
            return Err(last.unwrap_or_else(|| io::Error::other("no server")));
        }
        let u = Url { path: path.to_string(), ..self.base.clone() };
        let s = connect(&u, self.tls.as_ref(), Duration::from_secs(10))?;
        Ok((u, s))
    }

    fn auth(&self) -> Option<String> {
        self.token.as_ref().map(|t| format!("Bearer {t}"))
    }

    /// A long-running GET (a watch, a followed log): the body arrives as it is written.
    pub fn stream(&self, path: &str) -> Result<Reader, Failure> {
        let (u, s) = self.open(path)?;
        self.stream_on(&u, s)
    }

    /// A GET of `u` on this connection to its server.
    fn stream_on(&self, u: &Url, mut s: Box<dyn Stream>) -> Result<Reader, Failure> {
        let path = &u.path;
        let auth = self.auth();
        let mut hs = vec![("Accept", "application/json")];
        if let Some(a) = &auth {
            hs.push(("Authorization", a));
        }
        write_request(&mut *s, "GET", u, &hs, b"")?;
        let mut rd = BufReader::with_capacity(HEAD, s);
        let resp = head(&mut rd, "GET")?;
        let mut reader = Reader { rd, body: resp.body };
        if resp.status >= 300 {
            let mut text = String::new();
            let _ = reader.by_ref().take(64 << 10).read_to_string(&mut text);
            let f = failure(resp.status, &text);
            debug!("client: stream {}: {f}", path.split('?').next().unwrap_or(""));
            return Err(f);
        }
        debug!("client: stream {} opened", path.split('?').next().unwrap_or(""));
        Ok(reader)
    }

    pub fn origin(&self) -> String {
        self.base.origin()
    }
}

/// The connections kept to that server, as if unused for a minute: false where the clock does not
/// go back that far.
#[cfg(test)]
pub fn long_unused(api: &Api) -> bool {
    let Some(then) = Instant::now().checked_sub(Duration::from_secs(60)) else { return false };
    let mut kept = KEPT.lock().unwrap_or_else(|e| e.into_inner());
    kept.iter_mut().filter(|(c, _)| c.api.base.origin() == api.base.origin()).for_each(|(_, used)| *used = then);
    kept.sort_by_key(|(_, used)| *used);
    true
}

fn failure(code: u16, body: &str) -> Failure {
    let message = serde_json::from_str::<Value>(body).ok().and_then(|v| v["message"].as_str().map(String::from)).unwrap_or_else(|| body.trim().to_string());
    Failure { code, message }
}

impl Conn {
    /// One request, retried once on a fresh connection if the kept one went stale.
    pub fn call(&mut self, method: &str, path: &str, ctype: &str, body: &[u8]) -> Result<(u16, Vec<u8>), Failure> {
        for attempt in 0..2 {
            let fresh = self.rd.is_none();
            if fresh {
                let (_, s) = self.api.open(path)?;
                self.rd = Some(BufReader::with_capacity(HEAD, s));
            }
            let rd = self.rd.as_mut().expect("connected");
            let u = Url { path: path.to_string(), ..self.api.base.clone() };
            let auth = self.api.auth();
            let mut hs = vec![("Accept", "application/json")];
            if !body.is_empty() {
                hs.push(("Content-Type", ctype));
            }
            if let Some(a) = &auth {
                hs.push(("Authorization", a));
            }
            let sent = write_request(rd.get_mut(), method, &u, &hs, body);
            let resp = sent.and_then(|_| head(rd, method));
            match resp {
                Ok(resp) => {
                    // A certificate is shown when the connection is made: once refused, the next
                    // request is on a new one, with the certificate there is then.
                    let keep = resp.status != 401 && !resp.header("connection").map_or(false, |v| v.eq_ignore_ascii_case("close"));
                    let mut reader = Reader { rd: self.rd.take().expect("connected"), body: resp.body };
                    let mut out = Vec::new();
                    reader.read_to_end(&mut out)?;
                    if keep && reader.finish() {
                        self.rd = Some(reader.rd);
                    }
                    if resp.status >= 300 {
                        return Err(failure(resp.status, &String::from_utf8_lossy(&out)));
                    }
                    return Ok((resp.status, out));
                }
                Err(e) => {
                    self.rd = None;
                    // The path without its query, which may carry a token.
                    let p = path.split('?').next().unwrap_or("");
                    if fresh || attempt == 1 {
                        debug!("client: {method} {p}: {e}");
                        return Err(e.into());
                    }
                    debug!("client: {method} {p}: the kept connection failed ({e}); again on a new one");
                }
            }
        }
        unreachable!()
    }

    pub fn json(&mut self, method: &str, path: &str, body: Option<&Value>) -> Result<Value, Failure> {
        let bytes = body.map(|b| b.to_string().into_bytes()).unwrap_or_default();
        let (_, out) = self.call(method, path, "application/json", &bytes)?;
        if out.is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_slice(&out).map_err(|e| Failure { code: 0, message: format!("{path}: {e}") })
    }

    /// A merge patch whose answer is not needed: its body is not read into JSON.
    pub fn merge_patch_quiet(&mut self, path: &str, body: &Value) -> Result<(), Failure> {
        self.call("PATCH", path, "application/merge-patch+json", body.to_string().as_bytes()).map(drop)
    }

    pub fn merge_patch(&mut self, path: &str, body: &Value) -> Result<Value, Failure> {
        self.patch(path, "application/merge-patch+json", body)
    }

    /// A patch whose lists of named things (conditions by their type) are merged, not replaced.
    pub fn strategic_patch(&mut self, path: &str, body: &Value) -> Result<Value, Failure> {
        self.patch(path, "application/strategic-merge-patch+json", body)
    }

    fn patch(&mut self, path: &str, kind: &str, body: &Value) -> Result<Value, Failure> {
        let (_, out) = self.call("PATCH", path, kind, body.to_string().as_bytes())?;
        serde_json::from_slice(&out).map_err(|e| Failure { code: 0, message: format!("{path}: {e}") })
    }
}

/// Splits a watch stream into its JSON events.
pub fn lines(r: Reader) -> impl Iterator<Item = io::Result<Value>> {
    BufReader::with_capacity(RECORD, r).lines().filter(|l| l.as_ref().map_or(true, |l| !l.trim().is_empty()))
        .map(|l| l.and_then(|l| serde_json::from_str(&l).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))))
}

/// Percent-encodes a query value.
pub fn q(s: &str) -> String {
    s.bytes().map(|b| match b {
        b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (b as char).to_string(),
        _ => format!("%{b:02X}"),
    }).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn servers_found_follow_those_given_each_once() {
        let given = vec![Url::parse("https://127.0.0.1:6443").unwrap(), Url::parse("https://10.0.0.1:6443").unwrap()];
        let all = with_found(given, &["10.0.0.1:6443".into(), "10.0.0.2:6443".into(), "[fd00::3]:6443".into(), "10.0.0.2:6443".into(), "no port?:x".into()]);
        let origins: Vec<String> = all.iter().map(Url::origin).collect();
        assert_eq!(origins, ["https://127.0.0.1:6443", "https://10.0.0.1:6443", "https://10.0.0.2:6443", "https://[fd00::3]:6443"]);
    }

    /// Each server is asked itself, whichever is in use; one that is stuck costs seconds, and
    /// neither it nor one that is gone is given another's answer.
    #[test]
    fn each_server_answers_for_itself() {
        let listen = || std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let (a, b, stuck, gone) = (listen(), listen(), listen(), listen());
        let at = |l: &std::net::TcpListener| l.local_addr().unwrap().to_string();
        let all = [at(&a), at(&b), at(&stuck), at(&gone)];
        drop(gone);
        for (l, says) in [(a, "35"), (b, "37")] {
            std::thread::spawn(move || {
                let (mut s, _) = l.accept().unwrap();
                let mut asked = [0; 1024];
                let n = s.read(&mut asked).unwrap();
                assert!(asked[..n].starts_with(b"GET /version HTTP/1.1\r\n"));
                let body = format!("{{\"minor\":\"{says}\"}}");
                write!(s, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
            });
        }
        let api = Api { base: Url::parse(&format!("http://{}", all[0])).unwrap(), token: None, tls: None };
        assert!(!api.several());
        learn_servers(&api.base, &all[1..]);
        assert!(api.several());
        let t = std::time::Instant::now();
        let said: Vec<_> = api.ask_each("/version").into_iter().map(|(at, v)| (at, v.map(|v| v["minor"].clone()))).collect();
        let want = [Some("35"), Some("37"), None, None];
        assert_eq!(said, all.iter().zip(want).map(|(a, w)| (format!("http://{a}"), w.map(Value::from))).collect::<Vec<_>>());
        assert!(t.elapsed() < Duration::from_secs(10), "{:?}", t.elapsed());
        drop(stuck);
    }

    #[test]
    fn urls() {
        let u = Url::parse("https://10.0.0.1:6443").unwrap();
        assert_eq!((u.tls, u.host.as_str(), u.port, u.path.as_str()), (true, "10.0.0.1", 6443, "/"));
        let u = Url::parse("http://h/v2/x?y=1").unwrap();
        assert_eq!((u.tls, u.host.as_str(), u.port, u.path.as_str()), (false, "h", 80, "/v2/x?y=1"));
        let u = Url::parse("https://[::1]:8443/a").unwrap();
        assert_eq!((u.host.as_str(), u.port), ("::1", 8443));
        assert!(Url::parse("ftp://x").is_err());
        assert_eq!(q("spec.nodeName=a b"), "spec.nodeName%3Da%20b");
    }
}

/// TLS to a server known by its certificate's SHA-256 (hex), not by a CA: a kib node, which
/// publishes it in its Node object. Any other certificate is refused.
pub fn pinned(sha256: &str, client: Option<(&str, &str)>) -> io::Result<Arc<rustls::ClientConfig>> {
    use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
    let want = sha256.trim().to_ascii_lowercase();
    if want.len() != 64 || !want.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(io::Error::other("not a SHA-256 fingerprint"));
    }
    let builder = rustls::ClientConfig::builder_with_provider(provider()).with_safe_default_protocol_versions().map_err(io::Error::other)?
        .dangerous().with_custom_certificate_verifier(Arc::new(Pin(want, provider())));
    Ok(Arc::new(match client {
        Some((cert, key)) => {
            let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert.as_bytes()).collect::<Result<_, _>>().map_err(|e| io::Error::other(format!("{e:?}")))?;
            let key = PrivateKeyDer::from_pem_slice(key.as_bytes()).map_err(|e| io::Error::other(format!("{e:?}")))?;
            builder.with_client_auth_cert(chain, key).map_err(io::Error::other)?
        }
        None => builder.with_no_client_auth(),
    }))
}

/// The SHA-256 of a certificate (DER), hex.
pub fn fingerprint(der: &[u8]) -> String {
    use sha2::Digest;
    crate::util::hex(&sha2::Sha256::digest(der))
}

/// A caBundle's check, as Go's: a chain to one of its authorities, or the server's own
/// certificate listed in it as it is (CloudNativePG's webhook puts its certificate there), and
/// then valid for the name asked. Unlike Go, that second path does not check the certificate's
/// validity dates: the bundle names those exact bytes.
#[derive(Debug)]
struct Bundle {
    inner: Arc<rustls::client::WebPkiServerVerifier>,
    listed: Vec<Vec<u8>>,
    provider: Arc<rustls::crypto::CryptoProvider>,
}

/// A caBundle with no authority in it: the server's certificate must be one it lists.
#[derive(Debug)]
struct Listed {
    listed: Vec<Vec<u8>>,
    provider: Arc<rustls::crypto::CryptoProvider>,
}

/// Whether `cert` is one of `listed`, for `name`.
fn listed_for(listed: &[Vec<u8>], cert: &rustls::pki_types::CertificateDer, name: &rustls::pki_types::ServerName) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
    if !listed.iter().any(|l| l.as_slice() == cert.as_ref()) {
        return Err(rustls::Error::InvalidCertificate(rustls::CertificateError::UnknownIssuer));
    }
    let ee = webpki::EndEntityCert::try_from(cert).map_err(|e| rustls::Error::General(format!("{e:?}")))?;
    ee.verify_is_valid_for_subject_name(name).map_err(|_| rustls::Error::InvalidCertificate(rustls::CertificateError::NotValidForName))?;
    Ok(rustls::client::danger::ServerCertVerified::assertion())
}

macro_rules! signatures_of {
    ($p:expr) => {
        fn verify_tls12_signature(&self, m: &[u8], c: &rustls::pki_types::CertificateDer, d: &rustls::DigitallySignedStruct) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            rustls::crypto::verify_tls12_signature(m, c, d, &$p(self).signature_verification_algorithms)
        }
        fn verify_tls13_signature(&self, m: &[u8], c: &rustls::pki_types::CertificateDer, d: &rustls::DigitallySignedStruct) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            rustls::crypto::verify_tls13_signature(m, c, d, &$p(self).signature_verification_algorithms)
        }
        fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
            $p(self).signature_verification_algorithms.supported_schemes()
        }
    };
}

impl rustls::client::danger::ServerCertVerifier for Bundle {
    fn verify_server_cert(&self, cert: &rustls::pki_types::CertificateDer, chain: &[rustls::pki_types::CertificateDer], name: &rustls::pki_types::ServerName,
        ocsp: &[u8], now: rustls::pki_types::UnixTime) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        self.inner.verify_server_cert(cert, chain, name, ocsp, now).or_else(|e| listed_for(&self.listed, cert, name).map_err(|_| e))
    }
    signatures_of!(|s: &Self| s.provider.clone());
}

impl rustls::client::danger::ServerCertVerifier for Listed {
    fn verify_server_cert(&self, cert: &rustls::pki_types::CertificateDer, _: &[rustls::pki_types::CertificateDer], name: &rustls::pki_types::ServerName,
        _: &[u8], _: rustls::pki_types::UnixTime) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        listed_for(&self.listed, cert, name)
    }
    signatures_of!(|s: &Self| s.provider.clone());
}

#[derive(Debug)]
struct Pin(String, Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for Pin {
    fn verify_server_cert(&self, cert: &rustls::pki_types::CertificateDer, _: &[rustls::pki_types::CertificateDer], _: &rustls::pki_types::ServerName,
        _: &[u8], _: rustls::pki_types::UnixTime) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        if crate::api::same(&fingerprint(cert.as_ref()), &self.0) {
            Ok(rustls::client::danger::ServerCertVerified::assertion())
        } else {
            Err(rustls::Error::General("the node's certificate is not the one its Node object names".into()))
        }
    }
    fn verify_tls12_signature(&self, m: &[u8], c: &rustls::pki_types::CertificateDer, d: &rustls::DigitallySignedStruct) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(m, c, d, &self.1.signature_verification_algorithms)
    }
    fn verify_tls13_signature(&self, m: &[u8], c: &rustls::pki_types::CertificateDer, d: &rustls::DigitallySignedStruct) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(m, c, d, &self.1.signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.1.signature_verification_algorithms.supported_schemes()
    }
}

/// A TLS connection over `tcp` turned into a plain local socket: what is written to the socket
/// returned goes out encrypted, what arrives decrypted comes out of it (a thread pumps both
/// ways). Code that streams over a TcpStream (exec's relays) then runs unchanged over TLS.
pub fn pipe(conn: impl Into<rustls::Connection>, tcp: TcpStream) -> io::Result<TcpStream> {
    let l = std::net::TcpListener::bind("127.0.0.1:0")?;
    let mine = TcpStream::connect(l.local_addr()?)?;
    let (other, _) = l.accept()?;
    let _ = mine.set_nodelay(true);
    let _ = other.set_nodelay(true);
    let _ = tcp.set_nodelay(true);
    tcp.set_read_timeout(None)?;
    let mut conn = conn.into();
    std::thread::Builder::new().name("tls-pipe".into()).stack_size(128 << 10).spawn(move || {
        let (mut tcp, mut local) = (tcp, other);
        if let Err(e) = pump(&mut conn, &mut tcp, &mut local) {
            debug!("tls pipe: {e}");
            #[cfg(test)]
            eprintln!("tls pipe: {e}");
        }
        let _ = local.shutdown(std::net::Shutdown::Both);
        let _ = tcp.shutdown(std::net::Shutdown::Both);
    })?;
    Ok(mine)
}

fn pump(conn: &mut rustls::Connection, tcp: &mut TcpStream, local: &mut TcpStream) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let mut buf = vec![0u8; 64 << 10];
    // Read from the local side but not yet taken by rustls (its buffer is bounded, and full
    // until the handshake is done): the local side is not read again before it is.
    let mut pending: Vec<u8> = Vec::new();
    let (mut local_open, mut closed) = (true, false);
    loop {
        while !pending.is_empty() {
            let w = conn.writer().write(&pending)?;
            if w == 0 {
                break;
            }
            pending.drain(..w);
        }
        if !local_open && !closed && pending.is_empty() && !conn.is_handshaking() {
            conn.send_close_notify();
            closed = true;
        }
        while conn.wants_write() {
            conn.write_tls(tcp)?;
        }
        // What is already decrypted goes out first.
        loop {
            match conn.reader().read(&mut buf) {
                Ok(0) => return Ok(()), // the peer closed (close_notify)
                Ok(n) => local.write_all(&buf[..n])?,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => return Err(e),
            }
        }
        let read_local = local_open && pending.is_empty();
        let mut fds = [libc::pollfd { fd: tcp.as_raw_fd(), events: libc::POLLIN, revents: 0 },
            // A side not to be read is left out (a negative fd), not polled into a busy loop.
            libc::pollfd { fd: if read_local { local.as_raw_fd() } else { -1 }, events: libc::POLLIN, revents: 0 }];
        if unsafe { libc::poll(fds.as_mut_ptr(), 2, -1) } < 0 {
            let e = io::Error::last_os_error();
            if e.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(e);
        }
        if fds[0].revents != 0 {
            if conn.read_tls(tcp)? == 0 {
                return Ok(());
            }
            conn.process_new_packets().map_err(io::Error::other)?;
        }
        if read_local && fds[1].revents != 0 {
            let n = local.read(&mut buf)?;
            if n == 0 {
                // Nothing more to send: close_notify once all is out, keep taking what comes.
                local_open = false;
            } else {
                pending.extend_from_slice(&buf[..n]);
            }
        }
    }
}

#[cfg(test)]
mod pin_tests {
    use super::*;
    use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};

    #[test]
    fn a_pinned_tls_pipe_carries_bytes_both_ways_and_refuses_another_certificate() {
        let ip: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        let (cert, key) = crate::pki::self_signed("system:node:n1", &[ip], &["n1".into()], 3600).unwrap();
        let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert.as_bytes()).collect::<Result<_, _>>().unwrap();
        let sha = fingerprint(chain[0].as_ref());
        let server = Arc::new(rustls::ServerConfig::builder_with_provider(provider()).with_safe_default_protocol_versions().unwrap()
            .with_no_client_auth().with_single_cert(chain, PrivateKeyDer::from_pem_slice(key.as_bytes()).unwrap()).unwrap());
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        let srv = server.clone();
        std::thread::spawn(move || {
            for tcp in l.incoming().flatten() {
                let srv = srv.clone();
                std::thread::spawn(move || {
                    let Ok(conn) = rustls::ServerConnection::new(srv) else { return };
                    // The server's side through a pipe too: an echo over plain sockets.
                    let Ok(mut local) = pipe(conn, tcp) else { return };
                    let mut buf = [0u8; 4096];
                    while let Ok(n) = local.read(&mut buf) {
                        if n == 0 || local.write_all(&buf[..n]).is_err() {
                            break;
                        }
                    }
                });
            }
        });
        let name = rustls::pki_types::ServerName::try_from("127.0.0.1").unwrap();
        let conn = rustls::ClientConnection::new(pinned(&sha, None).unwrap(), name.clone()).unwrap();
        let mut link = pipe(conn, TcpStream::connect(addr).unwrap()).unwrap();
        let big = vec![7u8; 300 << 10];
        let mut w = link.try_clone().unwrap();
        let send = big.clone();
        let writer = std::thread::spawn(move || w.write_all(&send).unwrap());
        let mut got = vec![0u8; big.len()];
        link.read_exact(&mut got).unwrap();
        writer.join().unwrap();
        assert_eq!(got, big);
        // Another fingerprint: the handshake fails, nothing comes back.
        let conn = rustls::ClientConnection::new(pinned(&"0".repeat(64), None).unwrap(), name).unwrap();
        let mut link = pipe(conn, TcpStream::connect(addr).unwrap()).unwrap();
        let _ = link.write_all(b"secret token");
        link.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut buf = [0u8; 16];
        assert!(matches!(link.read(&mut buf), Ok(0) | Err(_)));
    }
}

/// A kubeconfig's current context read into a client: server, CA, client certificate and
/// key, or token (data inline or files). For a node joining a kubeadm cluster with its
/// kubelet.conf; returns the CA too (PEM), which the node also trusts client certificates of.
pub fn from_kubeconfig(path: &str) -> Result<(Api, Vec<u8>), String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
    let cfg = crate::yaml::parse(&text).map_err(|e| format!("{path}: {e}"))?.value;
    let named = |list: &str, name: &str| cfg[list].as_array().into_iter().flatten().find(|x| x["name"] == name).cloned().unwrap_or(Value::Null);
    let ctx_name = cfg["current-context"].as_str().map(String::from)
        .or_else(|| cfg["contexts"][0]["name"].as_str().map(String::from)).unwrap_or_default();
    let ctx = &named("contexts", &ctx_name)["context"];
    let cluster = named("clusters", ctx["cluster"].as_str().unwrap_or(""))["cluster"].clone();
    let user = named("users", ctx["user"].as_str().unwrap_or(""))["user"].clone();
    let base = Url::parse(cluster["server"].as_str().unwrap_or("")).map_err(|e| format!("{path}: {e}"))?;
    let dir = std::path::Path::new(path).parent().map(std::path::Path::to_path_buf).unwrap_or_default();
    let pem = |data: &Value, file: &Value| -> Vec<u8> {
        data.as_str().and_then(crate::util::unb64).or_else(|| file.as_str().and_then(|f| std::fs::read(dir.join(f)).ok())).unwrap_or_default()
    };
    let ca = pem(&cluster["certificate-authority-data"], &cluster["certificate-authority"]);
    let tls = if base.tls {
        let cert = pem(&user["client-certificate-data"], &user["client-certificate"]);
        let key = pem(&user["client-key-data"], &user["client-key"]);
        Some(tls_from_pem(&ca, &cert, &key, cluster["insecure-skip-tls-verify"] == true).map_err(|e| format!("{path}: {e}"))?)
    } else {
        None
    };
    let token = user["token"].as_str().map(String::from)
        .or_else(|| user["tokenFile"].as_str().and_then(|f| std::fs::read_to_string(dir.join(f)).ok()).map(|t| t.trim().to_string()));
    Ok((Api { base, token, tls }, ca))
}
