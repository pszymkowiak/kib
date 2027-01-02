//! The Kubernetes API over HTTP/1.1: discovery, and create, get, list (with
//! pages), watch, update, patch (merge, strategic, JSON, apply) and delete
//! (graceful for pods, finalizers, cascading) over the kinds in `obj::RES`,
//! with the status, scale, binding, eviction and log subresources.
use crate::client;
use crate::obj::{self, key, s, Res};
use crate::store::{Event, Inner, Kind, Obj, Store, O};
use crate::table::table;
use crate::util;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

pub type Fail = (u16, Value);

pub fn fail(code: u16, reason: &str, msg: &str) -> Fail {
    let status = json!({"kind": "Status", "apiVersion": "v1", "metadata": {}, "status": "Failure",
        "message": msg, "reason": reason, "code": code});
    (code, status)
}

fn success(details: Value) -> String {
    json!({"kind": "Status", "apiVersion": "v1", "metadata": {}, "status": "Success", "details": details}).to_string()
}

/// The address ranges the API server hands out.
pub struct Net {
    /// First two octets of the pod network; every node gets one /24 of it.
    pub pods: String,
    /// First two octets of the service network, a /16.
    pub services: String,
}

static NET: OnceLock<Net> = OnceLock::new();

pub fn net() -> &'static Net {
    NET.get_or_init(|| Net { pods: "10.90".into(), services: "10.96".into() })
}

pub fn set_net(n: Net) {
    let _ = NET.set(n);
}

struct Req {
    method: String,
    path: String,
    q: HashMap<String, String>,
    ctype: String,
    table: bool,
    /// The client takes protobuf (client-go does for built-in kinds).
    proto: bool,
    /// The aggregated discovery version the client takes in JSON (v2, v2beta1), if any.
    aggregated: Option<&'static str>,
    header_if_none_match: Option<String>,
    /// The query as sent, for what is relayed (proxy).
    raw_query: String,
    body: Vec<u8>,
    /// A protobuf body, already read into JSON: taken once by `body_of`.
    parsed: std::cell::RefCell<Option<Value>>,
}

impl Req {
    fn q(&self, k: &str) -> Option<&str> {
        self.q.get(k).map(String::as_str).filter(|v| !v.is_empty())
    }

    /// A dry run, asked in the query (a delete may ask it in its body too): nothing is to be
    /// written, whatever its value.
    fn dry(&self) -> bool {
        self.q.contains_key("dryRun")
    }
}

pub struct Server {
    pub st: Arc<Store>,
    /// Serve HTTPS with this certificate; plain HTTP when absent.
    pub tls: Option<Arc<rustls::ServerConfig>>,
    /// Every request must carry this bearer token; open to all when absent.
    pub token: Option<String>,
}

trait Stream: Read + Write {}
impl<T: Read + Write> Stream for T {}

/// The store the API serves, for the checks deep in a request that need to read it.
static SERVED: std::sync::OnceLock<Arc<Store>> = std::sync::OnceLock::new();

pub fn serve(sv: Server, listener: TcpListener) -> std::io::Result<()> {
    let _ = SERVED.set(sv.st.clone());
    // Rust listens with a backlog of 128: a burst of clients connecting at once then gets
    // resets. listen() again on the same socket raises it (the kernel caps it at somaxconn).
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        unsafe { libc::listen(listener.as_raw_fd(), 4096) };
    }
    match listener.local_addr() {
        Ok(a) => debug!("api: accepting connections on {a} ({})", if sv.tls.is_some() { "https" } else { "http" }),
        Err(e) => warn!("api: listening, address unknown: {e}"),
    }
    let sv = Arc::new(sv);
    for s in listener.incoming().flatten() {
        let sv = sv.clone();
        let spawned = std::thread::Builder::new().name("http".into()).stack_size(256 << 10).spawn(move || {
            let peer = s.peer_addr().ok();
            // Connections end in errors in the ordinary course (a client that hangs up, a
            // read timeout): debug, but a failed TLS handshake is told apart only here.
            if let Err(e) = conn(s, &sv) {
                debug!("api: connection from {}: {e}", peer.map_or_else(|| "?".to_string(), |p| p.to_string()));
            }
        });
        if let Err(e) = spawned {
            warn!("api: no thread for a connection: {e}");
        }
    }
    Ok(())
}

/// The token of an `Authorization: Bearer` header: the scheme in any case, as kube-apiserver
/// reads it (the Python client sends `bearer`).
pub fn bearer_of(auth: &str) -> &str {
    match auth.split_once(' ') {
        Some((scheme, token)) if scheme.eq_ignore_ascii_case("bearer") => token.trim(),
        _ => "",
    }
}

/// What an answer is written through: its status code is kept, for the request metrics.
struct Sniff<'a> {
    w: &'a mut dyn Write,
    head: [u8; 12],
    len: usize,
}

impl Sniff<'_> {
    /// The code of `HTTP/1.1 NNN`, once written.
    fn code(&self) -> u16 {
        if self.len >= 12 {
            let (a, b, c) = (self.head[9], self.head[10], self.head[11]);
            if a.is_ascii_digit() && b.is_ascii_digit() && c.is_ascii_digit() {
                return (a - b'0') as u16 * 100 + (b - b'0') as u16 * 10 + (c - b'0') as u16;
            }
        }
        std::str::from_utf8(&self.head[9..self.len.max(9)]).ok().and_then(|c| c.parse().ok()).unwrap_or(0)
    }
}

impl Write for Sniff<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.w.write(buf)?;
        let take = (12 - self.len).min(n);
        self.head[self.len..self.len + take].copy_from_slice(&buf[..take]);
        self.len += take;
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.w.flush()
    }
}

/// The most a request's line and headers may take together.
const MAX_HEAD: usize = 1 << 20;

/// One header or request line read into `line` (the same text for every line of a connection),
/// bounded so a client cannot make us buffer without end.
fn line(rd: &mut impl BufRead, line: &mut String) -> std::io::Result<()> {
    line.clear();
    rd.take(16 << 10).read_line(line)?;
    Ok(())
}

fn conn(raw: TcpStream, sv: &Server) -> std::io::Result<()> {
    raw.set_nodelay(true)?;
    let mut sock = crate::client::waiting(raw.try_clone()?, Duration::from_secs(600))?;
    // A client certificate the TLS verified (against the client CA) authenticates its CN.
    let mut cert_user: Option<(String, Vec<String>)> = None;
    let stream: Box<dyn Stream> = match &sv.tls {
        Some(config) => {
            let mut session = rustls::ServerConnection::new(config.clone()).map_err(std::io::Error::other)?;
            while session.is_handshaking() {
                session.complete_io(&mut sock)?;
            }
            cert_user = session.peer_certificates().and_then(|c| c.first()).and_then(|c| crate::pki::cert_user(c.as_ref()));
            Box::new(rustls::StreamOwned::new(session, sock))
        }
        None => Box::new(sock),
    };
    // Not less: with 4 or 8 KiB, one full list of 10,000 pods in ten takes a quarter longer.
    let mut rd = BufReader::with_capacity(16 << 10, stream);
    let mut h = String::new();
    let (mut method_buf, mut target_buf, mut path_buf, mut ctype_buf, mut auth_buf, mut body_buf, mut q_buf) =
        (String::new(), String::new(), String::new(), String::new(), String::new(), Vec::<u8>::new(), HashMap::<String, String>::new());
    loop {
        line(&mut rd, &mut h)?;
        if h.is_empty() {
            return Ok(());
        }
        let began = Instant::now();
        let mut parts = h.split_whitespace();
        method_buf.clear();
        method_buf.push_str(parts.next().unwrap_or(""));
        target_buf.clear();
        target_buf.push_str(parts.next().unwrap_or(""));
        ctype_buf.clear();
        auth_buf.clear();
        let (mut len, mut table, mut close, mut cont, mut proto) = (0usize, false, false, false, false);
        let (mut meta, mut openapi_pb, mut chunked) = (false, false, false);
        let mut aggregated: Option<&'static str> = None;
        let mut format = crate::formats::Format::Json;
        let mut if_none_match: Option<String> = None;
        let mut agent = crate::telemetry::Agent::default();
        let (mut upgrade, mut ws_key, mut ws_proto) = (String::new(), String::new(), String::new());
        // Impersonation: the user, groups, uid and extras the request acts as.
        let (mut as_user, mut as_groups, mut as_uid, mut as_extra) = (None::<String>, Vec::<String>::new(), String::new(), Vec::<(String, String)>::new());
        let mut head = h.len();
        loop {
            line(&mut rd, &mut h)?;
            // All of it before anyone is authenticated: bounded, as Go's server bounds it.
            head += h.len();
            if head > MAX_HEAD {
                send(rd.get_mut(), 431, "application/json", fail(431, "RequestHeaderFieldsTooLarge", "the request's headers are over 1 MiB").1.to_string().as_bytes())?;
                return Ok(());
            }
            if h.trim_end().is_empty() {
                break;
            }
            let Some((k, v)) = h.trim_end().split_once(':') else { continue };
            // The name in lower case: in place here for all but the longest (an impersonated
            // extra's), not in a text of its own for each header of each request.
            let mut short = [0u8; 32];
            let long;
            let name = match short.get_mut(..k.len()) {
                Some(low) => {
                    low.copy_from_slice(k.as_bytes());
                    low.make_ascii_lowercase();
                    std::str::from_utf8(low).unwrap_or("")
                }
                None => {
                    long = k.to_ascii_lowercase();
                    &long
                }
            };
            match name {
                "content-length" => len = v.trim().parse().unwrap_or(0),
                // A body sent in chunks, its length not known ahead (kubectl create --raw -f).
                "transfer-encoding" => chunked = v.to_ascii_lowercase().contains("chunked"),
                "content-type" => {
                    ctype_buf.clear();
                    ctype_buf.push_str(v.trim());
                }
                "accept" => {
                    let vt = v.trim();
                    if vt != "application/json" && vt != "*/*" {
                        table = vt.contains("as=Table");
                        meta = vt.contains("as=PartialObjectMetadata");
                        openapi_pb = vt.contains("com.github.proto-openapi.spec.v2");
                        // Aggregated discovery, in JSON (kib has no protobuf schema for it).
                        aggregated = vt.split(',').map(str::trim).filter(|m| m.starts_with("application/json") && m.contains("g=apidiscovery.k8s.io") && m.contains("as=APIGroupDiscoveryList"))
                            .find_map(|m| if m.contains("v=v2beta1") { Some("v2beta1") } else if m.contains("v=v2") { Some("v2") } else { None });
                        proto = !table && !meta && aggregated.is_none() && vt.contains("application/vnd.kubernetes.protobuf");
                        // YAML, TOML or TOON asked for before JSON: objects are answered so.
                        if !table && !meta && aggregated.is_none() {
                            format = crate::formats::Format::of_accept(vt);
                        }
                    }
                }
                "connection" => close = v.trim().eq_ignore_ascii_case("close"),
                "if-none-match" => if_none_match = Some(v.trim().to_string()),
                // Only the client program's family (and kubectl's or helm's version) is kept.
                "user-agent" => agent = crate::telemetry::agent(v),
                "authorization" => {
                    auth_buf.clear();
                    auth_buf.push_str(v.trim());
                }
                "expect" => cont = v.trim().eq_ignore_ascii_case("100-continue"),
                "upgrade" => upgrade = v.trim().to_ascii_lowercase(),
                "sec-websocket-key" => ws_key = v.trim().to_string(),
                "sec-websocket-protocol" => ws_proto = v.trim().to_string(),
                "impersonate-user" => as_user = Some(v.trim().to_string()),
                "impersonate-group" => as_groups.push(v.trim().to_string()),
                "impersonate-uid" => as_uid = v.trim().to_string(),
                x if x.starts_with("impersonate-extra-") => as_extra.push((pct(&x["impersonate-extra-".len()..]), v.trim().to_string())),
                _ => {}
            }
        }
        if len > 16 << 20 {
            send(rd.get_mut(), 413, "application/json", fail(413, "RequestEntityTooLarge", "the body is over 16 MiB").1.to_string().as_bytes())?;
            return Ok(());
        }
        if cont {
            rd.get_mut().write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
        }
        let mut body = if chunked {
            body_buf.clear();
            match read_chunked(&mut rd, 16 << 20)? {
                Some(b) => b,
                None => {
                    send(rd.get_mut(), 413, "application/json", fail(413, "RequestEntityTooLarge", "the body is over 16 MiB").1.to_string().as_bytes())?;
                    return Ok(());
                }
            }
        } else if len == 0 {
            body_buf.clear();
            std::mem::take(&mut body_buf)
        } else {
            body_buf.resize(len, 0);
            rd.read_exact(&mut body_buf)?;
            std::mem::take(&mut body_buf)
        };
        // Protobuf bodies (the default of kubectl and client-go for built-in kinds) become JSON here.
        let (mut bad_body, mut parsed) = (None, None);
        if ctype_buf.contains("protobuf") || body.starts_with(b"k8s\x00") {
            match crate::proto::decode(&body) {
                Ok(v) => {
                    parsed = Some(v);
                    body.clear();
                    ctype_buf.clear();
                    ctype_buf.push_str("application/json");
                }
                Err(e) => bad_body = Some(e),
            }
        }
        let (raw_path, query) = target_buf.split_once('?').unwrap_or((&target_buf, ""));
        pct_into(raw_path, &mut path_buf);
        q_buf.clear();
        if !query.is_empty() {
            for p in query.split('&') {
                let (k, v) = p.split_once('=').unwrap_or((p, ""));
                if !k.is_empty() {
                    q_buf.insert(pct(k), pct(v));
                }
            }
        }
        let q = std::mem::take(&mut q_buf);
        let raw_query = if query.is_empty() { String::new() } else { query.to_string() };
        let req = Req {
            method: std::mem::take(&mut method_buf),
            path: std::mem::take(&mut path_buf),
            q,
            ctype: std::mem::take(&mut ctype_buf),
            table,
            proto,
            aggregated,
            header_if_none_match: if_none_match,
            raw_query,
            body,
            parsed: std::cell::RefCell::new(parsed),
        };
        FIELD_VALIDATION.with(|f| {
            f.set(match req.q("fieldValidation") {
                Some("Strict") => FieldValidation::Strict,
                Some("Ignore") => FieldValidation::Ignore,
                _ => FieldValidation::Warn,
            });
        });
        DUPLICATES.with(|d| d.borrow_mut().clear());
        APPLY.with(|a| a.set(req.ctype.contains("apply-patch")));
        META.with(|m| m.set(meta));
        FORMAT.with(|f| f.set(format));
        OPENAPI_PB.with(|m| m.set(openapi_pb));
        WARNINGS.with(|w| w.borrow_mut().clear());
        let s: &mut dyn Write = rd.get_mut();
        // The servers of a replicated control plane, to each other: Raft's messages, from a
        // client certificate kib-raft-<id> of the cluster CA (the member it names is checked
        // against what the batch says it is from).
        if req.path == "/raft/v1/messages" && req.method == "POST" {
            let peer = cert_user.as_ref().and_then(|(cn, _)| cn.strip_prefix("kib-raft-")?.parse::<u64>().ok());
            match (crate::replica::node(), peer) {
                (Some(n), Some(id)) => {
                    let (code, out) = n.handle_as(Some(id), &req.body);
                    trace!("raft messages from {id}: {code}, {} bytes in, {} out, {}ms", req.body.len(), out.len(), began.elapsed().as_millis());
                    send(s, code, "application/octet-stream", &out)?;
                }
                _ => {
                    warn!("api: raft messages refused from {} (not a peer of this control plane)", cert_user.as_ref().map_or("an unauthenticated client", |(cn, _)| cn.as_str()));
                    reply(s, Err(fail(403, "Forbidden", "only the servers of this control plane send here")))?;
                }
            }
            if close {
                return Ok(());
            }
            continue;
        }
        let open = matches!(req.path.as_str(), "/healthz" | "/readyz" | "/livez" | "/version" | "/.well-known/openid-configuration" | "/openid/v1/jwks");
        let bearer = bearer_of(&auth_buf);
        // Check the server's static token first so admin traffic skips JWT and join-key parsing.
        let static_admin = sv.token.as_deref().is_some_and(|t| same(bearer, t));
        // A service account's token this server signed: its signature is checked once.
        let claims = (!open && !static_admin && !bearer.is_empty() && bearer.as_bytes().iter().filter(|&&b| b == b'.').count() == 2)
            .then(|| crate::sa::verify(bearer)).flatten()
            .filter(|c| crate::sa::audiences(c).iter().any(|a| crate::sa::is_api(a)) && token_live(&sv.st, c));
        // A join key: it may ask for a node's certificate, no more (join.rs).
        let joining = (!open && !static_admin && claims.is_none() && sv.token.is_some() && !bearer.is_empty() && crate::join::parse(bearer).is_some())
            .then(|| crate::join::user(&sv.st.lock(), bearer)).flatten();
        // The server's token, a service account's, a join key, or a client certificate.
        let allowed = open || sv.token.is_none() || static_admin || claims.is_some() || joining.is_some() || (bearer.is_empty() && cert_user.is_some());
        // None: the admin, whose userInfo is made only where it is asked for (`who`).
        let mut user = if let Some(claims) = claims {
            Some(crate::sa::user(&claims))
        } else if joining.is_some() {
            joining
        } else if let (true, Some((cn, orgs))) = (bearer.is_empty() && sv.token.is_some(), &cert_user) {
            let mut groups = orgs.clone();
            groups.push("system:authenticated".into());
            Some(json!({"username": cn, "groups": groups}))
        } else {
            None
        };
        // Authorization (RBAC), after impersonation, for what is not open to all.
        let mut denied: Option<Fail> = None;
        let impersonating = as_user.is_some() || !as_groups.is_empty() || !as_uid.is_empty() || !as_extra.is_empty();
        // A member of system:masters acting as itself (the admin is one) may do all: nothing is
        // looked up for it, and the store's lock, which every writer and watcher wants, is left alone.
        if allowed && !open && (impersonating || user.as_ref().is_some_and(|u| !crate::rbac::masters(u))) {
            let g = sv.st.lock();
            let user = user.get_or_insert_with(admin);
            if impersonating {
                match as_user.as_deref() {
                    None => denied = Some(fail(400, "BadRequest", "requested impersonation without a user")),
                    Some(name) => match crate::rbac::impersonate(&g, user, name, &as_groups, &as_uid, &as_extra) {
                        Ok(u) => *user = u,
                        Err(m) => denied = Some(fail(403, "Forbidden", &m)),
                    },
                }
            }
            if denied.is_none() {
                let a = crate::rbac::attrs(&req.method, &req.path, &|k| req.q(k).map(String::from));
                match crate::rbac::authorize(&g, user, &a) {
                    Err(()) => denied = Some(fail(403, "Forbidden", &crate::rbac::forbidden(user, &a))),
                    Ok(_) => {}
                }
            }
        }
        WHO.with(|w| *w.borrow_mut() = user.unwrap_or(Value::Null));
        // A follower of a replicated control plane writes nothing itself: a write goes to the
        // leader, as the user who sent it (impersonated by this server's peer certificate).
        // A consistent read (no resourceVersion, not a watch) on a follower: what the leader had
        // committed when it was asked is applied here first, as a quorum read of etcd.
        if allowed && denied.is_none() && matches!(req.method.as_str(), "GET" | "HEAD") && !crate::replica::writable()
            && (req.path.starts_with("/api/") || req.path.starts_with("/apis/")) && req.q("resourceVersion").is_none() && req.q("watch").is_none() && !req.path.contains("/watch/") {
            // Without one (no leader: most servers down, or this one cut off), the read is
            // refused, as etcd refuses a quorum read: this server's copy may be stale (nodes
            // shown Ready that are gone), and a client must not take it for the truth. A read
            // at resourceVersion=0 still gets it.
            if let Some(n) = crate::replica::node() {
                if let Err(e) = n.read_index(Duration::from_secs(5)) {
                    warn!("api: {} {}: no read index from the leader ({e}): refused", req.method, req.path);
                    reply(s, Err(fail(503, "ServiceUnavailable", "no leader of the control plane answers (an election is under way, or most servers are down): \
                        this server's copy may be stale; a read with resourceVersion=0 gets it anyway")))?;
                    if close {
                        return Ok(());
                    }
                    continue;
                }
            }
        }
        if allowed && denied.is_none() && bad_body.is_none() && !crate::replica::writable() && !matches!(req.method.as_str(), "GET" | "HEAD")
            && (req.path.starts_with("/api/") || req.path.starts_with("/apis/") || req.path.starts_with("/raft/v1/members")) {
            let keep = forward_to_leader(s, &req, &target_buf)?;
            trace!("{} {} forwarded to the leader {}ms", req.method, req.path, began.elapsed().as_millis());
            if !keep || close {
                return Ok(());
            }
            continue;
        }
        if allowed && denied.is_none() && bad_body.is_none() && upgrade == "websocket" && req.method == "GET" && req.path.ends_with("/log") && req.path.contains("/pods/") {
            log_ws(rd.get_mut(), sv, &req, &ws_key, &ws_proto)?;
            return Ok(());
        }
        if allowed && denied.is_none() && bad_body.is_none() && (req.path.ends_with("/exec") || req.path.ends_with("/attach")) && req.path.contains("/pods/") && (upgrade == "websocket" || req.path.ends_with("/attach")) {
            let query = req.raw_query.clone();
            return exec_ws(&mut rd, &raw, sv, &req, &query, &ws_key, &ws_proto);
        }
        if allowed && denied.is_none() && bad_body.is_none() && req.path.ends_with("/portforward") && req.path.contains("/pods/") && (upgrade == "websocket" || upgrade.starts_with("spdy/3.1")) {
            return port_forward(&mut rd, &raw, sv, &req, &ws_key, &ws_proto, &upgrade);
        }
        // Counted in apiserver_current_inflight_requests while answered, but watches.
        let watch = req.q("watch").is_some_and(|w| w == "true" || w == "1") || req.path.contains("/watch/");
        let _inflight = (!watch).then(|| crate::metrics::begin(&req.method));
        let mut sn = Sniff { w: s, head: [0; 12], len: 0 };
        let keep = match (allowed, bad_body) {
            (false, _) => {
                debug!("api: {} {} unauthorized (a bearer token {}, a client certificate {})", req.method, req.path,
                    if bearer.is_empty() { "absent" } else { "not accepted" }, if cert_user.is_some() { "verified" } else { "absent" });
                reply(&mut sn, Err(fail(401, "Unauthorized", "Unauthorized")))?
            }
            (true, _) if denied.is_some() => {
                let d = denied.take().expect("checked");
                debug!("api: {} {} denied: {}", req.method, req.path, d.1["message"].as_str().unwrap_or(""));
                reply(&mut sn, Err(d))?
            }
            (true, Some(e)) => reply(&mut sn, Err(fail(415, "UnsupportedMediaType", &e)))?,
            (true, None) => route(&mut sn, sv, &raw, &req)?,
        };
        crate::metrics::record(&req.method, &req.path, &|k| req.q(k), req.ctype.contains("apply-patch"), sn.code(), began.elapsed(), agent);
        // The path only: the query may carry a token (a watch's or a proxied request's). A
        // server error is worth seeing at debug.
        match sn.code() {
            code @ 500.. => debug!("{} {} {code} {}ms", req.method, req.path, began.elapsed().as_millis()),
            code => trace!("{} {} {code} {}ms", req.method, req.path, began.elapsed().as_millis()),
        }
        if !keep || close {
            return Ok(());
        }
        method_buf = req.method;
        path_buf = req.path;
        ctype_buf = req.ctype;
        body_buf = req.body;
        q_buf = req.q;
        if q_buf.capacity() > 16 {
            q_buf = HashMap::new();
        }
        if body_buf.capacity() > 16 << 10 {
            body_buf = Vec::new();
        }
        if target_buf.capacity() > 4 << 10 {
            target_buf = String::new();
        }
        if path_buf.capacity() > 4 << 10 {
            path_buf = String::new();
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FieldValidation {
    Warn,
    Strict,
    Ignore,
}

thread_local! {
    /// The request's `fieldValidation`: Strict, Warn (the default) or Ignore.
    static FIELD_VALIDATION: std::cell::Cell<FieldValidation> = const { std::cell::Cell::new(FieldValidation::Warn) };
    /// Warnings for the answer's `Warning` headers.
    static WARNINGS: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
    /// Keys the request's body gave twice, in the decoder's words, for field validation.
    static DUPLICATES: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
    /// A server-side apply: unknown fields worded as structured-merge-diff words them.
    static APPLY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The client asked for objects' metadata only (as=PartialObjectMetadata, the metadata
    /// client of client-go and controller-runtime's caches).
    static META: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The format the client asked answers in (Accept): JSON, YAML, TOML or TOON. Errors and
    /// watches stay JSON.
    static FORMAT: std::cell::Cell<crate::formats::Format> = const { std::cell::Cell::new(crate::formats::Format::Json) };
    /// The client asked for /openapi/v2 in protobuf (gnostic's openapi_v2.Document).
    static OPENAPI_PB: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Who makes the request (a userInfo): a service account, a client certificate's user,
    /// one impersonated; null for the admin of the server's token.
    static WHO: std::cell::RefCell<Value> = const { std::cell::RefCell::new(Value::Null) };
}

/// The user making the request being served (for admission's request.userInfo).
pub fn request_user() -> Value {
    who()
}

fn admin() -> Value {
    json!({"username": "kib-admin", "groups": ["system:masters", "system:authenticated"]})
}

/// A warning for the client (a Warning header of the answer), said once: a write tried again,
/// as the object changed meanwhile, is admitted again.
pub fn warn_client(msg: String) {
    WARNINGS.with(|w| {
        let mut w = w.borrow_mut();
        if !w.contains(&msg) {
            w.push(msg);
        }
    });
}

/// The user of the request being served.
fn who() -> Value {
    let v = WHO.with(|w| w.borrow().clone());
    if v.is_object() { v } else { admin() }
}

/// The node the request is of, when a node sent it with its own certificate: what it writes is
/// looked at once more, with the object at hand (NodeRestriction, nodeauth.rs).
fn who_node() -> Option<String> {
    WHO.with(|w| crate::nodeauth::name(&w.borrow()).map(String::from))
}

/// A write refused to a node, or to a join key, in the words of the admission plugin.
fn not_its_own(res: &Res, name: &str, why: String) -> Fail {
    let group = if res.group.is_empty() { String::new() } else { format!(".{}", res.group) };
    fail(403, "Forbidden", &format!("{}{group} \"{name}\" is forbidden: {why}", res.name))
}

/// What a request makes, looked at for who makes it, before anything is filled in.
fn requester_admission(g: &Inner, res: &Res, ns: &str, o: &mut Value) -> Result<(), Fail> {
    let made = match who_node() {
        Some(node) => crate::nodeauth::create(g, &node, res.store(), ns, o),
        None => WHO.with(|w| crate::join::may_create(&w.borrow(), res.store(), o)),
    };
    made.map_err(|e| not_its_own(res, s(&o["metadata"]["name"]), e))
}

/// Unknown fields found in what was sent, by the request's field validation: an error when
/// Strict, warnings when Warn.
pub fn unknown_fields(paths: Vec<String>) -> Result<(), String> {
    let dups: Vec<String> = DUPLICATES.with(|d| d.borrow_mut().drain(..).collect());
    if paths.is_empty() && dups.is_empty() {
        return Ok(());
    }
    let apply = APPLY.with(|a| a.get());
    let mut list: Vec<String> = Vec::new();
    for p in &paths {
        let p = p.trim_start_matches('.');
        let e = if apply { format!(".{p}: field not declared in schema") } else { format!("unknown field \"{p}\"") };
        if !list.contains(&e) {
            list.push(e);
        }
    }
    list.extend(dups);
    match FIELD_VALIDATION.with(|f| f.get()) {
        FieldValidation::Strict => {
            crate::telemetry::unknown_fields(true);
            Err(format!("strict decoding error: {}", list.join(", ")))
        }
        FieldValidation::Ignore => Ok(()),
        FieldValidation::Warn => {
            crate::telemetry::unknown_fields(false);
            WARNINGS.with(|w| w.borrow_mut().extend(list));
            Ok(())
        }
    }
}

/// Compares two secrets without stopping at the first difference.
pub fn same(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0, |d, (x, y)| d | (x ^ y)) == 0
}

fn pct_into(s: &str, out: &mut String) {
    out.clear();
    if !s.bytes().any(|c| c == b'%' || c == b'+') {
        out.push_str(s);
        return;
    }
    out.push_str(&pct(s));
}

pub fn pct(s: &str) -> String {
    // Nothing encoded, as in most paths and values: as it is.
    if !s.bytes().any(|c| c == b'%' || c == b'+') {
        return s.to_string();
    }
    let (b, mut out, mut i) = (s.as_bytes(), Vec::with_capacity(s.len()), 0);
    while i < b.len() {
        let hex = b.get(i + 1..i + 3).and_then(|h| std::str::from_utf8(h).ok()).and_then(|h| u8::from_str_radix(h, 16).ok());
        match (b[i], hex) {
            (b'%', Some(c)) => {
                out.push(c);
                i += 2;
            }
            (b'+', _) => out.push(b' '),
            (c, _) => out.push(c),
        }
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}

fn not_found_path() -> Fail {
    fail(404, "NotFound", "the server could not find the requested resource")
}

/// Answers one request. `false` means the connection is finished.
fn route(s: &mut dyn Write, sv: &Server, raw: &TcpStream, r: &Req) -> std::io::Result<bool> {
    // A request's own timeout, a Go duration: refused when it is not one.
    if r.q.get("timeout").is_some_and(|t| !go_duration(t)) {
        return reply(s, Err(fail(400, "BadRequest", "invalid timeout specified in the request URL")));
    }
    let mut seg_buf = [""; 12];
    let mut seg_len = 0;
    for part in r.path.split('/').filter(|x| !x.is_empty()) {
        if seg_len < seg_buf.len() {
            seg_buf[seg_len] = part;
            seg_len += 1;
        } else {
            break;
        }
    }
    let seg = &seg_buf[..seg_len];
    let group_info = |g: &str| {
        let vs = obj::group_versions(g);
        let v = vs.first().copied().unwrap_or("v1");
        let versions: Vec<Value> = vs.iter().map(|v| json!({"groupVersion": format!("{g}/{v}"), "version": v})).collect();
        json!({"kind": "APIGroup", "apiVersion": "v1", "name": g, "versions": versions, "preferredVersion": {"groupVersion": format!("{g}/{v}"), "version": v}})
    };
    let out = match seg {
        [kind @ ("healthz" | "readyz" | "livez"), rest @ ..] if rest.len() <= 2 => {
            // kube-apiserver's checks; the store's ("etcd") fails once a write could not be made durable.
            let store_ok = sv.st.lock().failed.is_none();
            let mut checks: Vec<(String, bool)> = vec![("ping".into(), true), ("log".into(), true), ("etcd".into(), store_ok)];
            if *kind == "readyz" {
                checks.extend([("etcd-readiness".into(), store_ok), ("informer-sync".into(), true)]);
            }
            for hook in ["start-apiserver-admission-initializer", "generic-apiserver-start-informers", "start-apiextensions-informers", "start-apiextensions-controllers",
                "crd-informer-synced", "bootstrap-controller", "start-system-namespaces-controller", "start-service-ip-repair-controllers",
                "scheduling/bootstrap-system-priority-classes", "start-cluster-authentication-info-controller", "start-kube-aggregator-informers",
                "apiservice-registration-controller", "apiservice-status-local-available-controller", "apiservice-status-remote-available-controller",
                "kube-apiserver-autoregistration", "apiservice-openapi-controller", "storage-readiness"] {
                checks.push((format!("poststarthook/{hook}"), true));
            }
            checks.push(("autoregister-completion".into(), true));
            if *kind == "readyz" {
                checks.push(("shutdown".into(), true));
            }
            if !rest.is_empty() {
                // One check by name: /healthz/etcd, /readyz/poststarthook/x.
                let name = rest.join("/");
                return match checks.iter().find(|(n, _)| *n == name) {
                    Some((_, true)) => send(s, 200, "text/plain; charset=utf-8", b"ok"),
                    Some((_, false)) => send_with(s, 500, "text/plain; charset=utf-8", format!("[-]{name} failed: reason withheld\n").as_bytes(), &[]),
                    None => reply(s, Err(not_found_path())),
                };
            }
            let ok = checks.iter().all(|(_, b)| *b);
            let body = if r.q.contains_key("verbose") || !ok {
                let mut b: String = checks.iter().map(|(n, good)| if *good { format!("[+]{n} ok\n") } else { format!("[-]{n} failed: reason withheld\n") }).collect();
                b.push_str(&if ok { format!("{kind} check passed\n") } else { format!("{kind} check failed\n") });
                b
            } else {
                "ok".to_string()
            };
            return send_with(s, if ok { 200 } else { 500 }, "text/plain; charset=utf-8", body.as_bytes(), &[]);
        }
        ["metrics"] => {
            let objects: Vec<(String, usize)> = {
                let g = sv.st.lock();
                let mut seen: Vec<&str> = Vec::new();
                let mut out = Vec::new();
                for res in obj::all().filter(|r| !r.review) {
                    if seen.contains(&res.store()) {
                        continue;
                    }
                    seen.push(res.store());
                    let label = if res.custom.is_some() || res.group.is_empty() { res.store().to_string() } else { format!("{}.{}", res.name, res.group) };
                    out.push((label, g.list(&format!("{}/", res.store())).count()));
                }
                out
            };
            return send(s, 200, crate::metrics::CONTENT_TYPE, crate::metrics::apiserver(&objects).as_bytes());
        }
        [".well-known", "openid-configuration"] => crate::sa::discovery(),
        ["openid", "v1", "jwks"] => return send(s, 200, "application/jwk-set+json", crate::sa::jwks().to_string().as_bytes()),
        // The replicated control plane: term, leader, members and their progress.
        ["raft", "v1", "status"] => crate::replica::node().map(|n| n.status()).unwrap_or_else(|| json!({"members": 1, "replicated": false})),
        // A server joins the control plane, or is taken out of it. Its answer holds the keys the
        // servers share: for the administrator (the token, or a certificate of system:masters)
        // alone, whatever a role allows.
        ["raft", "v1", "members", rest @ ..] if matches!(r.method.as_str(), "POST" | "DELETE") => {
            let user = who();
            if sv.token.is_none() || !(user.is_null() || crate::rbac::masters(&user)) {
                return reply(s, Err(fail(403, "Forbidden", "only the cluster's administrator (its token, or a client certificate of system:masters) changes the servers of the control plane")));
            }
            let done = match (r.method.as_str(), rest) {
                ("POST", []) => {
                    let body: Value = serde_json::from_slice(&r.body).unwrap_or_default();
                    crate::replica::join(body["addr"].as_str().unwrap_or(""))
                }
                ("DELETE", [id]) => crate::replica::remove(id.parse().unwrap_or(0)),
                _ => return reply(s, Err(not_found_path())),
            };
            match done {
                Ok(v) => v,
                Err((code, m)) => return reply(s, Err(fail(code, if code == 503 { "ServiceUnavailable" } else if code == 409 { "Conflict" } else { "BadRequest" }, &m))),
            }
        }
        ["version"] => version(),
        ["api"] | ["apis"] if r.aggregated.is_some() => {
            let v = r.aggregated.unwrap_or("v2");
            let groups: Vec<&str> = if seg == ["api"] { vec![""] } else { obj::groups() };
            let body = aggregated(&groups, v).to_string();
            return send(s, 200, &format!("application/json;g=apidiscovery.k8s.io;v={v};as=APIGroupDiscoveryList"), body.as_bytes());
        }
        ["api"] => json!({"kind": "APIVersions", "versions": ["v1"], "serverAddressByClientCIDRs": [{"clientCIDR": "0.0.0.0/0", "serverAddress": ""}]}),
        ["apis"] => {
            let mut groups: Vec<Value> = obj::groups().iter().map(|g| group_info(g)).collect();
            groups.extend(crate::aggr::groups().iter().map(|(g, vs)| extension_group(g, vs)));
            json!({"kind": "APIGroupList", "apiVersion": "v1", "groups": groups})
        }
        ["apis", g] if obj::groups().contains(g) => group_info(g),
        ["apis", g] if crate::aggr::groups().iter().any(|(x, _)| x == g) => {
            let vs = crate::aggr::groups().into_iter().find(|(x, _)| x == g).map(|(_, v)| v).unwrap_or_default();
            extension_group(g, &vs)
        }
        ["openapi", "v3"] => {
            let mut paths = json!({"api/v1": {"serverRelativeURL": "/openapi/v3/api/v1"}});
            for g in obj::groups() {
                for v in obj::group_versions(g) {
                    paths[format!("apis/{g}/{v}")] = json!({"serverRelativeURL": format!("/openapi/v3/apis/{g}/{v}")});
                }
            }
            json!({"paths": paths})
        }
        ["openapi", "v2"] => {
            // Swagger 2.0, the custom resources' schemas: in JSON, or in protobuf as client-go's
            // discovery asks it; with an ETag.
            let doc = openapi_v2();
            let (ctype, body) = if OPENAPI_PB.with(|m| m.get()) {
                ("application/com.github.proto-openapi.spec.v2.v1.0+protobuf", crate::proto::openapi_v2(&doc))
            } else {
                ("application/json", doc.to_string().into_bytes())
            };
            let etag = format!("\"{:016X}\"", util::fnv(&body));
            if r.header_if_none_match.as_deref() == Some(etag.as_str()) {
                return send_with(s, 304, ctype, b"", &[("ETag", &etag)]);
            }
            return send_with(s, 200, ctype, &body, &[("ETag", &etag)]);
        }
        ["openapi", "v3", "api", "v1"] => openapi(""),
        ["openapi", "v3", "apis", g, v] if obj::group_versions(g).contains(v) => openapi(g),
        ["api", "v1"] => discovery("", "v1"),
        ["apis", g, v] if obj::group_versions(g).contains(v) => discovery(g, v),
        ["api", "v1", rest @ ..] => return resource(s, sv, raw, r, "", "v1", rest),
        ["apis", g, v, rest @ ..] if obj::group_versions(g).contains(v) => return resource(s, sv, raw, r, g, v, rest),
        // A group and version of an extension API server: the request goes to its service.
        // (Or one whose APIService is stored but not seen answering yet by this server's check,
        // which runs on its own every 3 s: another server may have, and sent the request here.)
        ["apis", g, v, ..] if crate::aggr::target(g, v).is_some() || stored_apiservice(&sv.st, g, v).is_some() => {
            let svc = crate::aggr::target(g, v).map(|(s, _)| s).or_else(|| stored_apiservice(&sv.st, g, v)).expect("checked");
            let body = r.parsed.borrow_mut().take().map(|v| v.to_string().into_bytes()).unwrap_or_else(|| r.body.clone());
            let pq = if r.raw_query.is_empty() { r.path.clone() } else { format!("{}?{}", r.path, r.raw_query) };
            return match crate::aggr::relay(&sv.st, &svc, &r.method, &pq, &r.ctype, &body) {
                Ok((code, ctype, out)) => send(s, code, &ctype, &out),
                Err(e) => reply(s, Err(fail(503, "ServiceUnavailable", &e))),
            };
        }
        _ => return reply(s, Err(not_found_path())),
    };
    reply(s, Ok((200, out.to_string())))
}

/// Whether a text is a Go duration: `300ms`, `1.5h`, `2h45m`, `-1s`, `0`.
fn go_duration(t: &str) -> bool {
    let t = t.strip_prefix(['-', '+']).unwrap_or(t);
    if t == "0" {
        return true;
    }
    let b = t.as_bytes();
    let mut i = 0;
    if b.is_empty() {
        return false;
    }
    while i < b.len() {
        let start = i;
        while i < b.len() && (b[i].is_ascii_digit() || b[i] == b'.') {
            i += 1;
        }
        if i == start || t[start..i].matches('.').count() > 1 || t[start..i] == *"." {
            return false;
        }
        let unit = ["ns", "us", "\u{b5}s", "\u{3bc}s", "ms", "s", "m", "h"].iter().find(|u| t[i..].starts_with(**u));
        match unit {
            Some(u) => i += u.len(),
            None => return false,
        }
    }
    true
}

/// An object as PartialObjectMetadata: its metadata only.
fn partial(v: &Value) -> Value {
    json!({"kind": "PartialObjectMetadata", "apiVersion": "meta.k8s.io/v1", "metadata": v["metadata"]})
}

/// A GET's answer as asked with as=PartialObjectMetadata: an object's metadata, or a list's
/// as a PartialObjectMetadataList.
fn metadata_view(body: &str) -> String {
    let Ok(v) = serde_json::from_str::<Value>(body) else { return body.to_string() };
    if v["kind"] == "Status" || !v["metadata"].is_object() {
        return body.to_string();
    }
    match v["items"].as_array() {
        Some(items) => json!({"kind": "PartialObjectMetadataList", "apiVersion": "meta.k8s.io/v1", "metadata": v["metadata"],
            "items": items.iter().map(partial).collect::<Vec<_>>()}).to_string(),
        None => partial(&v).to_string(),
    }
}

/// The stored APIService of a group and version that an extension API server (a service)
/// serves, marked Available by the leader.
fn stored_apiservice(st: &Store, g: &str, v: &str) -> Option<Value> {
    st.get(&key("apiservices", "", &format!("{v}.{g}"))).map(|o| o.value()).filter(|a| a["spec"]["service"].is_object() && crate::aggr::available(a))
}

/// A JSON API answer before HTTP framing: a stored object written directly from `o.raw`, a list
/// streamed with its exact Content-Length through a bounded buffer, or pre-formatted text.
enum Answer {
    Obj(u16, O),
    Text(u16, String),
    List { head: String, items: Vec<O> },
}

impl Answer {
    fn into_text(self) -> (u16, String) {
        match self {
            Answer::Obj(code, o) => (code, o.raw.to_string()),
            Answer::Text(code, s) => (code, s),
            Answer::List { head, items } => {
                let items_len: usize = items.iter().map(|o| o.raw.len()).sum::<usize>() + items.len().saturating_sub(1);
                let mut out = String::with_capacity(head.len() + items_len + 2);
                out.push_str(&head);
                for (i, o) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(&o.raw);
                }
                out.push_str("]}");
                (200, out)
            }
        }
    }
}

fn status_text(code: u16) -> &'static str {
    match code {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        301 => "Moved Permanently",
        304 => "Not Modified",
        _ => "Error",
    }
}

/// Formats the HTTP status line and headers into `buf` when there are no warnings or extra headers,
/// returning how many bytes were written (`None` if it does not fit).
fn write_plain_head(buf: &mut [u8], code: u16, ctype: &str, len: usize) -> Option<usize> {
    let mut cur = std::io::Cursor::new(buf);
    write!(cur, "HTTP/1.1 {code} {}\r\nContent-Type: {ctype}\r\nCache-Control: no-cache, private\r\nContent-Length: {len}\r\n\r\n", status_text(code)).ok()?;
    Some(cur.position() as usize)
}

fn build_head(code: u16, ctype: &str, len: usize, headers: &[(&str, &str)]) -> Vec<u8> {
    let text = status_text(code);
    let warnings: String = WARNINGS.with(|w| w.borrow_mut().drain(..).map(|m| format!("Warning: 299 - {}\r\n", Value::String(m))).collect());
    let extra: String = headers.iter().map(|(k, v)| format!("{k}: {v}\r\n")).collect();
    format!("HTTP/1.1 {code} {text}\r\nContent-Type: {ctype}\r\nCache-Control: no-cache, private\r\n{warnings}{extra}Content-Length: {len}\r\n\r\n").into_bytes()
}

fn send(s: &mut dyn Write, code: u16, ctype: &str, body: &[u8]) -> std::io::Result<bool> {
    send_with(s, code, ctype, body, &[])
}

fn send_with(s: &mut dyn Write, code: u16, ctype: &str, body: &[u8], headers: &[(&str, &str)]) -> std::io::Result<bool> {
    let plain = headers.is_empty() && WARNINGS.with(|w| w.borrow().is_empty());
    if plain {
        let mut stack = [0u8; 4096];
        if let Some(hlen) = write_plain_head(&mut stack, code, ctype, body.len()) {
            if hlen + body.len() <= stack.len() {
                stack[hlen..hlen + body.len()].copy_from_slice(body);
                s.write_all(&stack[..hlen + body.len()])?;
                s.flush()?;
                return Ok(true);
            }
            if body.len() < 64 << 10 {
                let mut out = Vec::with_capacity(hlen + body.len());
                out.extend_from_slice(&stack[..hlen]);
                out.extend_from_slice(body);
                s.write_all(&out)?;
                s.flush()?;
                return Ok(true);
            }
            s.write_all(&stack[..hlen])?;
            s.write_all(body)?;
            s.flush()?;
            return Ok(true);
        }
    }
    let mut out = build_head(code, ctype, body.len(), headers);
    if body.len() < 64 << 10 {
        // One write: on a plain connection each write is a system call.
        out.extend_from_slice(body);
        s.write_all(&out)?;
    } else {
        // A large body (a list) goes out as it is, not copied behind its head first.
        s.write_all(&out)?;
        s.write_all(body)?;
    }
    s.flush()?;
    Ok(true)
}

/// Streams a JSON list response with its exact Content-Length through a bounded buffer, avoiding
/// multi-megabyte temporary allocations and page faults on large lists.
fn send_list(s: &mut dyn Write, head: &str, items: &[O]) -> std::io::Result<bool> {
    let items_len: usize = items.iter().map(|o| o.raw.len()).sum::<usize>() + items.len().saturating_sub(1);
    let body_len = head.len() + items_len + 2;
    let plain = WARNINGS.with(|w| w.borrow().is_empty());
    // Small lists fit in one stack buffer: zero heap allocations, one syscall.
    if plain && body_len <= 3800 {
        let mut stack = [0u8; 4096];
        if let Some(mut at) = write_plain_head(&mut stack, 200, "application/json", body_len) {
            if at + body_len <= stack.len() {
                stack[at..at + head.len()].copy_from_slice(head.as_bytes());
                at += head.len();
                for (i, o) in items.iter().enumerate() {
                    if i > 0 {
                        stack[at] = b',';
                        at += 1;
                    }
                    let b = o.raw.as_bytes();
                    stack[at..at + b.len()].copy_from_slice(b);
                    at += b.len();
                }
                stack[at..at + 2].copy_from_slice(b"]}");
                at += 2;
                s.write_all(&stack[..at])?;
                s.flush()?;
                return Ok(true);
            }
        }
    }
    const BUF: usize = 64 << 10;
    let cap = (body_len + 256).min(BUF);
    let mut buf = if plain {
        let mut v = Vec::with_capacity(cap);
        let mut hdr = [0u8; 256];
        let hlen = write_plain_head(&mut hdr, 200, "application/json", body_len).unwrap_or(0);
        v.extend_from_slice(&hdr[..hlen]);
        v
    } else {
        let mut v = build_head(200, "application/json", body_len, &[]);
        v.reserve(cap.saturating_sub(v.len()));
        v
    };
    let push = |buf: &mut Vec<u8>, s: &mut dyn Write, data: &[u8]| -> std::io::Result<()> {
        if buf.len() + data.len() > BUF && !buf.is_empty() {
            s.write_all(buf)?;
            buf.clear();
        }
        if data.len() >= BUF {
            s.write_all(data)?;
        } else {
            buf.extend_from_slice(data);
        }
        Ok(())
    };
    push(&mut buf, s, head.as_bytes())?;
    for (i, o) in items.iter().enumerate() {
        if i > 0 {
            if buf.len() >= BUF {
                s.write_all(&buf)?;
                buf.clear();
            }
            buf.push(b',');
        }
        push(&mut buf, s, o.raw.as_bytes())?;
    }
    push(&mut buf, s, b"]}")?;
    if !buf.is_empty() {
        s.write_all(&buf)?;
    }
    s.flush()?;
    Ok(true)
}

fn reply_answer(s: &mut dyn Write, out: Result<Answer, Fail>) -> std::io::Result<bool> {
    if FORMAT.with(|f| f.get()) != crate::formats::Format::Json {
        return reply(s, out.map(Answer::into_text));
    }
    match out {
        Ok(Answer::Obj(code, o)) => send(s, code, "application/json", o.raw.as_bytes()),
        Ok(Answer::List { head, items }) => send_list(s, &head, &items),
        Ok(Answer::Text(code, body)) => send(s, code, "application/json", body.as_bytes()),
        Err((code, v)) => send(s, code, "application/json", v.to_string().as_bytes()),
    }
}

fn reply(s: &mut dyn Write, out: Result<(u16, String), Fail>) -> std::io::Result<bool> {
    let format = FORMAT.with(|f| f.get());
    match out {
        Ok((code, body)) if format != crate::formats::Format::Json => {
            let written = serde_json::from_str::<Value>(&body).map_err(|e| e.to_string()).and_then(|v| crate::formats::write(&v, format));
            match written {
                Ok(text) => send(s, code, format.media(), text.as_bytes()),
                Err(e) => reply_json(s, Err(fail(406, "NotAcceptable", &format!("the answer cannot be written as {}: {e}", format.media())))),
            }
        }
        out => reply_json(s, out),
    }
}

fn reply_json(s: &mut dyn Write, out: Result<(u16, String), Fail>) -> std::io::Result<bool> {
    match out {
        Ok((code, body)) => send(s, code, "application/json", body.as_bytes()),
        Err((code, v)) => send(s, code, "application/json", v.to_string().as_bytes()),
    }
}

/// Aggregated discovery (apidiscovery.k8s.io): every group's versions and their resources,
/// each with its subresources, in one answer.
fn aggregated(groups: &[&str], api_version: &str) -> Value {
    let items: Vec<Value> = groups.iter().map(|g| {
        let versions: Vec<&str> = if g.is_empty() { vec!["v1"] } else { obj::group_versions(g) };
        let versions: Vec<Value> = versions.iter().map(|v| discovery_version(g, v, &discovery(g, v))).collect();
        json!({"metadata": {"name": g, "creationTimestamp": null}, "versions": versions})
    }).collect();
    let mut items = items;
    // The groups of extension API servers, from the discovery they gave.
    if !groups.contains(&"") {
        for (g, vs) in crate::aggr::groups() {
            let versions: Vec<Value> = vs.iter().filter_map(|v| crate::aggr::target(&g, v).map(|(_, list)| discovery_version(&g, v, &list))).collect();
            items.push(json!({"metadata": {"name": g, "creationTimestamp": null}, "versions": versions}));
        }
    }
    json!({"kind": "APIGroupDiscoveryList", "apiVersion": format!("apidiscovery.k8s.io/{api_version}"), "metadata": {}, "items": items})
}

/// One version of a group in aggregated discovery, from its APIResourceList.
fn discovery_version(g: &str, v: &str, list: &Value) -> Value {
    {
        {
            let entries: Vec<&Value> = list["resources"].as_array().into_iter().flatten().collect();
            let kind_of = |e: &Value| json!({"group": e["group"].as_str().unwrap_or(g), "version": e["version"].as_str().unwrap_or(v), "kind": e["kind"]});
            let resources: Vec<Value> = entries.iter().filter(|e| !s(&e["name"]).contains('/')).map(|e| {
                let name = s(&e["name"]);
                let subs: Vec<Value> = entries.iter().filter_map(|x| s(&x["name"]).strip_prefix(&format!("{name}/")).map(|sub| (sub, x)))
                    .map(|(sub, x)| json!({"subresource": sub, "responseKind": kind_of(x), "verbs": x["verbs"]})).collect();
                let mut out = json!({"resource": name, "responseKind": kind_of(e), "scope": if e["namespaced"] == true { "Namespaced" } else { "Cluster" },
                    "singularResource": e["singularName"], "verbs": e["verbs"]});
                for f in ["shortNames", "categories"] {
                    if e[f].is_array() {
                        out[f] = e[f].clone();
                    }
                }
                if !subs.is_empty() {
                    out["subresources"] = json!(subs);
                }
                out
            }).collect();
            json!({"version": v, "resources": resources, "freshness": "Current"})
        }
    }
}

/// An extension API server's group, as /apis lists it.
fn extension_group(g: &str, vs: &[String]) -> Value {
    let versions: Vec<Value> = vs.iter().map(|v| json!({"groupVersion": format!("{g}/{v}"), "version": v})).collect();
    let v = vs.first().cloned().unwrap_or_default();
    json!({"kind": "APIGroup", "apiVersion": "v1", "name": g, "versions": versions, "preferredVersion": {"groupVersion": format!("{g}/{v}"), "version": v}})
}

fn discovery(group: &str, version: &str) -> Value {
    let verbs = json!(["create", "delete", "deletecollection", "get", "list", "patch", "update", "watch"]);
    let mut list = Vec::new();
    for r in obj::all().filter(|r| r.group == group && (r.version == version || group.is_empty())) {
        // ComponentStatuses only read (deprecated, as kube-apiserver still serves them).
        let verbs = if r.store() == "componentstatuses" { json!(["get", "list"]) } else { verbs.clone() };
        let mut e = json!({"name": r.name, "singularName": r.kind.to_lowercase(), "namespaced": r.namespaced,
            "kind": r.kind, "verbs": verbs});
        if !r.short.is_empty() {
            e["shortNames"] = json!(r.short);
        }
        if r.store() == "pods" || r.store() == "deployments" || r.store() == "replicasets" {
            e["categories"] = json!(["all"]);
        }
        if r.store() == "services" {
            e["categories"] = json!(["all"]);
        }
        list.push(e);
        if r.status {
            list.push(json!({"name": format!("{}/status", r.name), "singularName": "", "namespaced": r.namespaced, "kind": r.kind, "verbs": ["get", "patch", "update"]}));
        }
        if r.scale {
            list.push(json!({"name": format!("{}/scale", r.name), "singularName": "", "namespaced": true, "group": "autoscaling",
                "version": "v1", "kind": "Scale", "verbs": ["get", "patch", "update"]}));
        }
        if r.store() == "certificatesigningrequests" {
            list.push(json!({"name": "certificatesigningrequests/approval", "singularName": "", "namespaced": false, "kind": "CertificateSigningRequest", "verbs": ["get", "patch", "update"]}));
        }
        if r.store() == "serviceaccounts" {
            list.push(json!({"name": "serviceaccounts/token", "singularName": "", "namespaced": true, "group": "authentication.k8s.io", "version": "v1", "kind": "TokenRequest", "verbs": ["create"]}));
        }
        if r.store() == "pods" {
            list.push(json!({"name": "pods/log", "singularName": "", "namespaced": true, "kind": "Pod", "verbs": ["get"]}));
            list.push(json!({"name": "pods/binding", "singularName": "", "namespaced": true, "kind": "Binding", "verbs": ["create"]}));
            list.push(json!({"name": "pods/eviction", "singularName": "", "namespaced": true, "group": "policy", "version": "v1", "kind": "Eviction", "verbs": ["create"]}));
            for sub in ["exec", "attach", "portforward"] {
                list.push(json!({"name": format!("pods/{sub}"), "singularName": "", "namespaced": true, "kind": format!("Pod{}Options", if sub == "portforward" { "PortForward".into() } else { format!("{}{}", sub[..1].to_uppercase(), &sub[1..]) }), "verbs": ["create", "get"]}));
            }
            list.push(json!({"name": "pods/proxy", "singularName": "", "namespaced": true, "kind": "PodProxyOptions", "verbs": ["create", "delete", "get", "patch", "update"]}));
            list.push(json!({"name": "pods/ephemeralcontainers", "singularName": "", "namespaced": true, "kind": "Pod", "verbs": ["get", "patch", "update"]}));
            list.push(json!({"name": "pods/resize", "singularName": "", "namespaced": true, "kind": "Pod", "verbs": ["get", "patch", "update"]}));
        }
    }
    let gv = if group.is_empty() { "v1".to_string() } else { format!("{group}/{version}") };
    json!({"kind": "APIResourceList", "apiVersion": "v1", "groupVersion": gv, "resources": list})
}

/// Not a schema: just enough OpenAPI for `kubectl apply` to see that each
/// kind takes `fieldValidation`, so it leaves validation to the server.
/// A custom resource version's definition name: its group reversed, the version, the kind
/// (`com.example.stable.v1.CronTab`), as the API server publishes it.
fn definition_name(r: &Res) -> String {
    let mut g: Vec<&str> = r.group.split('.').collect();
    g.reverse();
    format!("{}.{}.{}", g.join("."), r.version, r.kind)
}

const OBJECT_META: &str = "io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta";

/// A custom resource's schema as published: apiVersion, kind and metadata added; for OpenAPI v2
/// what v2 cannot say (nullable, anyOf, oneOf, not) left out.
fn published_schema(r: &Res, v2: bool) -> Value {
    let mut sch = r.custom.map(|c| c.schema.clone()).filter(Value::is_object).unwrap_or_else(|| json!({"type": "object", "x-kubernetes-preserve-unknown-fields": true}));
    fn strip(v: &mut Value) {
        match v {
            Value::Object(m) => {
                if m.remove("nullable") == Some(Value::Bool(true)) {
                    m.remove("type");
                }
                for k in ["anyOf", "oneOf", "not"] {
                    m.remove(k);
                }
                if m.get("x-kubernetes-int-or-string") == Some(&Value::Bool(true)) {
                    m.remove("type");
                }
                m.values_mut().for_each(strip);
            }
            Value::Array(a) => a.iter_mut().for_each(strip),
            _ => {}
        }
    }
    if v2 {
        strip(&mut sch);
        // The schema that says nothing ({type: object} keeping every field) is published as
        // an empty one, as the API server does for CRDs without a real schema.
        if sch["properties"].as_object().map_or(true, |p| p.is_empty()) && sch.as_object().map_or(false, |m| m.keys().all(|k| k == "type" || k == "x-kubernetes-preserve-unknown-fields" || k == "properties")) {
            sch.as_object_mut().map(|m| m.remove("x-kubernetes-preserve-unknown-fields"));
        }
    }
    let what = "Standard object's metadata. More info: https://git.k8s.io/community/contributors/devel/sig-architecture/api-conventions.md#metadata";
    let meta = if v2 { json!({"$ref": format!("#/definitions/{OBJECT_META}"), "description": what}) }
        else { json!({"allOf": [{"$ref": format!("#/components/schemas/{OBJECT_META}")}], "description": what}) };
    if !sch["properties"].is_object() {
        sch["properties"] = json!({});
    }
    sch["properties"]["apiVersion"] = json!({"type": "string", "description": "APIVersion defines the versioned schema of this representation of an object."});
    sch["properties"]["kind"] = json!({"type": "string", "description": "Kind is a string value representing the REST resource this object represents."});
    sch["properties"]["metadata"] = meta;
    sch["x-kubernetes-group-version-kind"] = json!([{"group": r.group, "version": r.version, "kind": r.kind}]);
    sch
}

fn object_meta() -> Value {
    let st = |d: &str| json!({"type": "string", "description": d});
    let map = |d: &str| json!({"type": "object", "additionalProperties": {"type": "string", "default": ""}, "description": d});
    json!({"type": "object", "description": "ObjectMeta is metadata that all persisted resources must have, which includes all objects users must create.",
        "properties": {
            "annotations": map("Annotations is an unstructured key value map stored with a resource that may be set by external tools to store and retrieve arbitrary metadata."),
            "creationTimestamp": {"type": "string", "format": "date-time", "description": "CreationTimestamp is a timestamp representing the server time when this object was created. It is not guaranteed to be set in happens-before order across separate operations."},
            "deletionGracePeriodSeconds": {"type": "integer", "format": "int64", "description": "Number of seconds allowed for this object to gracefully terminate before it will be removed from the system."},
            "deletionTimestamp": {"type": "string", "format": "date-time", "description": "DeletionTimestamp is RFC 3339 date and time at which this resource will be deleted."},
            "finalizers": {"type": "array", "items": {"type": "string", "default": ""}, "description": "Must be empty before the object is deleted from the registry."},
            "generateName": st("GenerateName is an optional prefix, used by the server, to generate a unique name ONLY IF the Name field has not been provided."),
            "generation": {"type": "integer", "format": "int64", "description": "A sequence number representing a specific generation of the desired state."},
            "labels": map("Map of string keys and values that can be used to organize and categorize (scope and select) objects."),
            "managedFields": {"type": "array", "items": {"type": "object"}, "description": "ManagedFields maps workflow-id and version to the set of fields that are managed by that workflow."},
            "name": st("Name must be unique within a namespace."),
            "namespace": st("Namespace defines the space within which each name must be unique."),
            "ownerReferences": {"type": "array", "items": {"type": "object"}, "description": "List of objects depended by this object."},
            "resourceVersion": st("An opaque value that represents the internal version of this object that can be used by clients to determine when objects have changed."),
            "selfLink": st("Deprecated: selfLink is a legacy read-only field that is no longer populated by the system."),
            "uid": st("UID is the unique in time and space value for this object.")}})
}

/// What /version answers.
pub fn version() -> Value {
    json!({"major": "1", "minor": crate::k8s::MINOR.to_string(), "gitVersion": crate::k8s::server_version(),
        "gitCommit": "", "gitTreeState": "clean", "buildDate": "", "goVersion": "", "compiler": "rustc",
        "platform": format!("linux/{}", std::env::consts::ARCH)})
}

/// OpenAPI v2: the custom resources' definitions.
pub fn openapi_v2() -> Value {
    let mut defs = serde_json::Map::new();
    defs.insert(OBJECT_META.into(), object_meta());
    for r in obj::custom() {
        defs.insert(definition_name(r), published_schema(r, true));
    }
    json!({"swagger": "2.0", "info": {"title": "Kubernetes", "version": crate::k8s::server_version()}, "paths": {}, "definitions": defs})
}

fn openapi(group: &str) -> Value {
    let mut paths = serde_json::Map::new();
    for r in obj::all().filter(|r| r.group == group) {
        let base = if group.is_empty() { "/api/v1".to_string() } else { format!("/apis/{group}/{}", r.version) };
        let ns = if r.namespaced { "/namespaces/{namespace}" } else { "" };
        let op = json!({"x-kubernetes-group-version-kind": {"group": r.group, "version": r.version, "kind": r.kind},
            "parameters": [{"name": "fieldValidation", "in": "query", "schema": {"type": "string"}}], "responses": {}});
        paths.insert(format!("{base}{ns}/{}/{{name}}", r.name), json!({"patch": op}));
    }
    let mut schemas = serde_json::Map::new();
    for r in obj::custom().iter().filter(|r| r.group == group) {
        schemas.insert(definition_name(r), published_schema(r, false));
        schemas.insert(OBJECT_META.into(), object_meta());
    }
    json!({"openapi": "3.0.0", "info": {"title": "kib", "version": env!("CARGO_PKG_VERSION")}, "paths": paths, "components": {"schemas": schemas}})
}

/// What a list or watch is filtered by.
struct Filter {
    labels: Vec<obj::Req>,
    fields: Vec<(String, String, bool)>,
}

impl Filter {
    fn of(r: &Req, name: Option<&str>) -> Result<Filter, Fail> {
        let labels = obj::parse_labels(r.q("labelSelector").unwrap_or("")).map_err(|e| fail(400, "BadRequest", &e))?;
        let mut fields = obj::parse_fields(r.q("fieldSelector").unwrap_or(""));
        if let Some(n) = name {
            fields.push(("metadata.name".into(), n.into(), true));
        }
        Ok(Filter { labels, fields })
    }

    fn all(&self) -> bool {
        self.labels.is_empty() && self.fields.is_empty()
    }

    /// A positive `spec.nodeName=<non-empty>` selector, when present, for the store's node index.
    fn node_eq(&self) -> Option<&str> {
        self.fields.iter().find(|(k, v, eq)| k == "spec.nodeName" && *eq && !v.is_empty()).map(|(_, v, _)| v.as_str())
    }

    /// Whether an object matches, reading its text only when the key and the node do not settle
    /// it, and then only the fields asked for: nothing of the object is built.
    fn matches(&self, key: &str, o: &Obj) -> bool {
        use obj::Leaf;
        use std::borrow::Cow;
        // Labels alone: neither the key nor the text is looked at.
        if self.fields.is_empty() {
            return obj::req_matches(&self.labels, |k| o.label(k));
        }
        let (ns, name) = obj::split_key(key);
        let event = key.starts_with("events/");
        // What the text has for each field of the selector, then for an event's two sources.
        let mut read: Option<Vec<Leaf>> = None;
        let pluck = || {
            let sources = if event { &["source.component", "reportingComponent"][..] } else { &[] };
            obj::pluck(&o.raw, self.fields.iter().map(|(k, _, _)| k.as_str()).chain(sources.iter().copied()))
        };
        for (i, (k, v, eq)) in self.fields.iter().enumerate() {
            let got: Cow<str> = match k.as_str() {
                "metadata.name" => name.into(),
                "metadata.namespace" => ns.into(),
                "spec.nodeName" if key.starts_with("pods/") => o.node.as_deref().unwrap_or("").into(),
                // An event's source: its source component, else its reporting controller.
                "source" if event => {
                    let e = &read.get_or_insert_with(pluck)[self.fields.len()..];
                    if e[0].text().is_empty() { e[1].text().into() } else { e[0].text().into() }
                }
                _ => match &read.get_or_insert_with(pluck)[i] {
                    // As the API server's field sets: booleans as text, an absent one false.
                    Leaf::Bool(b) => if *b { "true" } else { "false" }.into(),
                    Leaf::Null if k == "spec.unschedulable" => "false".into(),
                    Leaf::Number(n) => n.to_string().into(),
                    l => l.text().into(),
                },
            };
            if (got == v.as_str()) != *eq {
                return false;
            }
        }
        obj::req_matches(&self.labels, |k| o.label(k))
    }
}

fn resource(s: &mut dyn Write, sv: &Server, raw: &TcpStream, r: &Req, group: &str, version: &str, rest: &[&str]) -> std::io::Result<bool> {
    let st = &*sv.st;
    let (ns, rest) = match rest {
        // namespaces/<name>/status and /finalize are a namespace's own subresources.
        ["namespaces", ns, tail @ ..] if !tail.is_empty() && !matches!(tail, ["status" | "finalize"]) => (*ns, tail),
        _ => ("", rest),
    };
    let Some(res) = rest.first().and_then(|p| obj::lookup(group, version, p)) else {
        return reply(s, Err(not_found_path()));
    };
    // A cluster-scoped kind has no namespaced path: checked before anything is served (RBAC
    // took the path's namespace, so its bindings must not open the node proxy or the reviews).
    if !res.namespaced && !ns.is_empty() {
        return reply(s, Err(not_found_path()));
    }
    if res.review {
        return review(s, sv, r, res, ns);
    }
    if res.store() == "componentstatuses" && r.method != "GET" {
        return reply(s, Err(fail(405, "MethodNotAllowed", &format!("{} is not supported on componentstatuses", r.method))));
    }
    if rest.get(2) == Some(&"proxy") && matches!(res.store(), "pods" | "services" | "nodes") {
        if let Some(name) = rest.get(1) {
            // Whatever follows `proxy` in the path the client sent.
            let marker = format!("/{name}/proxy");
            let tail = r.path.find(&marker).map_or("", |i| &r.path[i + marker.len()..]);
            return proxy(s, sv, r, res, ns, name, tail);
        }
    }
    if rest.len() > 3 || (!res.namespaced && !ns.is_empty()) {
        return reply(s, Err(not_found_path()));
    }
    let (name, sub) = (rest.get(1).copied(), rest.get(2).copied().unwrap_or(""));
    let watching = matches!(r.q("watch"), Some("true" | "1"));
    let prefix = if watching || name.is_none() {
        if ns.is_empty() { format!("{}/", res.store()) } else { format!("{}/{ns}/", res.store()) }
    } else {
        String::new()
    };
    if r.method == "GET" && watching && sub.is_empty() {
        return match Filter::of(r, name) {
            Ok(f) => {
                // Who watches, by name (the admin's userInfo is made only when asked for).
                let client = || {
                    let w = who();
                    let user = w["username"].as_str().unwrap_or("kib-admin").to_string();
                    format!("{user} from {}", raw.peer_addr().map_or_else(|_| "?".to_string(), |a| a.to_string()))
                };
                debug!("watch {prefix} opened by {}", client());
                let out = watch(s, raw, st, r, res, &prefix, &f);
                match &out {
                    Ok(_) => debug!("watch {prefix} closed for {}", client()),
                    Err(e) => debug!("watch {prefix} closed for {}: {e}", client()),
                }
                out
            }
            Err(e) => reply(s, Err(e)),
        };
    }
    if let (true, Some(n), "log") = (r.method == "GET", name, sub) {
        return log(s, sv, r, ns, n);
    }
    if let ("POST", Some(n), "token", "serviceaccounts") = (r.method.as_str(), name, sub, res.store()) {
        return reply(s, token_request(st, r, ns, n));
    }
    let mut out = act_answer(st, r, res, ns, name, sub, &prefix);
    if META.with(|m| m.get()) && r.method == "GET" {
        if let Ok(ans) = out {
            let (code, body) = ans.into_text();
            out = Ok(Answer::Text(code, if code == 200 { metadata_view(&body) } else { body }));
        }
    }
    if r.proto {
        if let Ok(ans) = &out {
            // One object of a kind kib can write in protobuf: answered so; lists stay JSON.
            let pair: Option<(u16, &str)> = match ans {
                Answer::Obj(code, o) => Some((*code, &o.raw)),
                Answer::Text(code, body) => Some((*code, body.as_str())),
                Answer::List { .. } => None,
            };
            if let Some((code, body)) = pair {
                #[derive(serde::Deserialize)]
                struct KindOf<'a> {
                    #[serde(borrow, default)]
                    kind: &'a str,
                    #[serde(borrow, default, rename = "apiVersion")]
                    api_version: &'a str,
                }
                // A list says its kind first, as `list` writes it: not one kib writes in protobuf,
                // and megabytes of items are not read through to learn it.
                let listed = body.strip_prefix("{\"kind\":\"").and_then(|b| b.split_once('"')).is_some_and(|(k, _)| !k.contains('\\') && !crate::proto::knows(k));
                if let Some(k) = (!listed).then(|| serde_json::from_str::<KindOf>(body).ok()).flatten().filter(|k| crate::proto::knows(k.kind)) {
                    if let Some(bytes) = crate::proto::encode_raw(body, k.kind, k.api_version) {
                        return send(s, code, "application/vnd.kubernetes.protobuf", &bytes);
                    }
                }
            }
        }
    }
    reply_answer(s, out)
}

/// How the API server reaches a node's server: over TLS to the certificate its Node object
/// names (a kib node publishes it), with the API server's own client certificate when the
/// cluster has a CA; or plain HTTP to a node that names none (kib before 0.5.51). With it, the
/// cluster's token to send: only when there is no client certificate to show. That token is the
/// administrator's, and a node writes its own Node: one that joined with a certificate would
/// take its annotation away and be handed the cluster.
fn node_tls<'a>(sv: &'a Server, node: &Value) -> (Option<Arc<rustls::ClientConfig>>, Option<&'a String>) {
    let client = crate::pki::kubelet_client().map(|(c, k)| (c.as_str(), k.as_str()));
    let tls = node["metadata"]["annotations"][crate::pki::SERVING_ANNOTATION].as_str().and_then(|sha| client::pinned(sha, client).ok());
    (tls, sv.token.as_ref().filter(|_| client.is_none()))
}

/// A pod's log stream, from the node that runs it.
fn log_stream(sv: &Server, r: &Req, ns: &str, name: &str) -> Result<Box<dyn Read>, Fail> {
    // Each taken from the store as it is, and parsed with its lock let go.
    let pod = sv.st.get(&key("pods", ns, name)).ok_or_else(|| fail(404, "NotFound", &format!("pods \"{name}\" not found")))?.value();
    let node_name = s_owned(&pod["spec"]["nodeName"]);
    let node = sv.st.get(&key("nodes", "", &node_name)).ok_or_else(|| fail(400, "BadRequest", &format!("pod {name} is not running on a node yet")))?.value();
    let container = r.q("container").map(String::from).unwrap_or_else(|| s_owned(&pod["spec"]["containers"][0]["name"]));
    let ip = node["status"]["addresses"].as_array().into_iter().flatten().find(|a| a["type"] == "InternalIP").map(|a| s_owned(&a["address"])).unwrap_or_default();
    let port = node["status"]["daemonEndpoints"]["kubeletEndpoint"]["Port"].as_u64().unwrap_or(10250);
    let mut path = format!("/containerLogs/{ns}/{name}/{container}?");
    for k in ["tailLines", "follow", "previous", "timestamps", "sinceSeconds", "limitBytes"] {
        if let Some(v) = r.q(k) {
            path.push_str(&format!("{k}={}&", client::q(v)));
        }
    }
    let host = if ip.contains(':') { format!("[{ip}]") } else { ip.clone() };
    let (tls, token) = node_tls(sv, &node);
    let scheme = if tls.is_some() { "https" } else { "http" };
    let base = client::Url::parse(&format!("{scheme}://{host}:{port}")).map_err(|e| fail(500, "InternalError", &e.to_string()))?;
    let api = client::Api { base, token: token.cloned(), tls };
    let body = api.stream(&path).map_err(|e| fail(if e.code >= 400 { e.code } else { 502 }, "BadGateway", &format!("node {node_name}: {}", e.message)))?;
    Ok(Box::new(body))
}

/// `pods/<name>/log` over WebSocket (binary.k8s.io, base64.binary.k8s.io): the log in frames.
fn log_ws(s: &mut dyn Write, sv: &Server, r: &Req, ws_key: &str, offered: &str) -> std::io::Result<()> {
    let parts: Vec<&str> = r.path.split('/').filter(|x| !x.is_empty()).collect();
    let ["api", "v1", "namespaces", ns, "pods", name, "log"] = parts.as_slice() else { return reply(s, Err(not_found_path())).map(|_| ()) };
    let mut body = match log_stream(sv, r, ns, name) {
        Ok(b) => b,
        Err(f) => return reply(s, Err(f)).map(|_| ()),
    };
    let protos: Vec<&str> = offered.split(',').map(str::trim).collect();
    let proto = ["base64.binary.k8s.io", "binary.k8s.io"].into_iter().find(|p| protos.contains(p));
    let accept = crate::util::b64(&crate::util::sha1(format!("{ws_key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11").as_bytes()));
    let proto_line = proto.map(|p| format!("Sec-WebSocket-Protocol: {p}\r\n")).unwrap_or_default();
    write!(s, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n{proto_line}\r\n")?;
    let b64 = proto == Some("base64.binary.k8s.io");
    let mut buf = vec![0u8; 32 << 10];
    loop {
        let n = match body.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        let frame = if b64 { crate::exec::ws_frame(1, crate::util::b64(&buf[..n]).as_bytes()) } else { crate::exec::ws_frame(2, &buf[..n]) };
        s.write_all(&frame)?;
        s.flush()?;
    }
    s.write_all(&crate::exec::ws_frame(8, &1000u16.to_be_bytes()))?;
    s.flush()
}

fn log(s: &mut dyn Write, sv: &Server, r: &Req, ns: &str, name: &str) -> std::io::Result<bool> {
    let mut body = match log_stream(sv, r, ns, name) {
        Ok(b) => b,
        Err(f) => return reply(s, Err(f)),
    };
    if !matches!(r.q("follow"), Some("true" | "1")) {
        let mut all = Vec::new();
        let _ = body.read_to_end(&mut all);
        return send(s, 200, "text/plain", &all);
    }
    s.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n\r\n")?;
    s.flush()?;
    let mut buf = vec![0u8; 32 << 10];
    loop {
        let n = match body.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        write!(s, "{n:x}\r\n")?;
        s.write_all(&buf[..n])?;
        s.write_all(b"\r\n")?;
        s.flush()?;
    }
    s.write_all(b"0\r\n\r\n")?;
    Ok(false)
}

/// A reader of the client's connection that also writes to it, for the exec relay.
struct Both<'a>(&'a mut BufReader<Box<dyn Stream>>);

impl Read for Both<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.0.read(buf)
    }
}

impl Write for Both<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.get_mut().write(buf)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.0.get_mut().flush()
    }
}

/// RBAC's checks of a role or binding about to be written, by any verb (create, update, patch,
/// apply): rules well formed (resources or URLs, not both; no URLs in a Role), and no escalation:
/// rules its author does not hold (without `escalate`), or a binding to a role whose rules the
/// author does not hold or that does not exist (without `bind`), are refused. A ClusterRole that
/// aggregates others (or did) takes whatever rules they have, or will: only who may do all writes it.
fn rbac_write(st: &Store, res: &Res, ns: &str, o: &Value) -> Result<(), Fail> {
    if res.group != "rbac.authorization.k8s.io" {
        return Ok(());
    }
    rbac_write_in(&st.lock(), res, ns, o)
}

/// `rbac_write` with the store's lock already held.
fn rbac_write_in(g: &crate::store::Inner, res: &Res, ns: &str, o: &Value) -> Result<(), Fail> {
    if res.group != "rbac.authorization.k8s.io" {
        return Ok(());
    }
    let name = o["metadata"]["name"].as_str().unwrap_or("").to_string();
    if res.store().ends_with("roles") {
        for (i, r) in o["rules"].as_array().into_iter().flatten().enumerate() {
            let urls = r["nonResourceURLs"].as_array().is_some_and(|u| !u.is_empty());
            let resources = r["resources"].as_array().is_some_and(|u| !u.is_empty()) || r["apiGroups"].as_array().is_some_and(|u| !u.is_empty());
            let why = if urls && res.store() == "roles" {
                "namespaced rules cannot apply to non-resource URLs"
            } else if urls && resources {
                "rules cannot apply to both regular resources and non-resource URLs"
            } else {
                continue;
            };
            return Err(fail(422, "Invalid", &format!("{} \"{name}\" is invalid: rules[{i}].nonResourceURLs: Invalid value: {}: {why}", res.kind, r["nonResourceURLs"])));
        }
    }
    let user = who();
    if crate::rbac::masters(&user) {
        return Ok(());
    }
    let ok = |verb: &str, resource: &str, name: &str| crate::rbac::authorize(g, &user, &crate::rbac::Attrs { verb: verb.into(), group: res.group.into(), resource: resource.into(), name: name.into(), ns: ns.into(), ..Default::default() }).is_ok();
    let rules = if res.store().ends_with("roles") {
        if ok("escalate", res.name, &name) {
            return Ok(());
        }
        let aggregates = |v: &Value| v["aggregationRule"]["clusterRoleSelectors"].as_array().is_some_and(|l| !l.is_empty());
        if res.store() == "clusterroles" && (aggregates(o) || g.value(&obj::key("clusterroles", "", &name)).is_some_and(|v| aggregates(&v))) {
            let all = json!([{"apiGroups": ["*"], "resources": ["*"], "verbs": ["*"]}, {"nonResourceURLs": ["*"], "verbs": ["*"]}]);
            if crate::rbac::covers(g, &user, ns, &all).is_err() {
                return Err(fail(403, "Forbidden", &format!("{}.{} \"{name}\" is forbidden: must have cluster-admin privileges to use the aggregationRule", res.name, res.group)));
            }
        }
        o["rules"].clone()
    } else {
        let (kind, role) = (o["roleRef"]["kind"].as_str().unwrap_or(""), o["roleRef"]["name"].as_str().unwrap_or(""));
        let resource = if kind == "Role" { "roles" } else { "clusterroles" };
        if ok("bind", resource, role) {
            return Ok(());
        }
        let k = if kind == "Role" { obj::key("roles", ns, role) } else { obj::key("clusterroles", "", role) };
        match g.value(&k) {
            Some(v) => v["rules"].clone(),
            None => return Err(fail(404, "NotFound", &format!("{resource}.rbac.authorization.k8s.io \"{role}\" not found"))),
        }
    };
    let Err(missing) = crate::rbac::covers(g, &user, ns, &rules) else { return Ok(()) };
    let groups: Vec<&str> = user["groups"].as_array().into_iter().flatten().filter_map(|g| g.as_str()).collect();
    Err(fail(403, "Forbidden", &format!("{}.{} \"{name}\" is forbidden: user \"{}\" (groups={:?}) is attempting to grant RBAC permissions not currently held:\n{missing}",
        res.name, res.group, user["username"].as_str().unwrap_or(""), groups)))
}

/// An apply that would create asks for the right to: its request was only allowed to patch.
fn may_create(g: &Inner, res: &Res, ns: &str, n: &str) -> Result<(), Fail> {
    let user = who();
    let a = crate::rbac::Attrs { verb: "create".into(), group: res.group.into(), resource: res.name.into(), name: n.into(), ns: ns.into(), ..Default::default() };
    crate::rbac::authorize(g, &user, &a).map(drop).map_err(|()| fail(403, "Forbidden", &crate::rbac::forbidden(&user, &a)))
}

/// Whether what a service account token is bound to still exists, as it was: its account (by
/// uid) and, if it names one, its pod or node (by uid, not past its deletion). A token
/// outlives none of them.
fn token_live(st: &Store, c: &Value) -> bool {
    let k = &c["kubernetes.io"];
    let ns = s(&k["namespace"]);
    let g = st.lock();
    let same = |key: &str, want: &Value| g.get(key).is_some_and(|o| {
        let v = o.value();
        // Valid until the deletion's deadline (a pod's grace period), as kube-apiserver has it.
        v["metadata"]["uid"] == *want && v["metadata"]["deletionTimestamp"].as_str().is_none_or(|t| util::epoch(t) > util::unix())
    });
    same(&key("serviceaccounts", ns, s(&k["serviceaccount"]["name"])), &k["serviceaccount"]["uid"])
        && k["pod"].as_object().is_none_or(|p| same(&key("pods", ns, s(&p["name"])), &p["uid"]))
        && k["secret"].as_object().is_none_or(|p| same(&key("secrets", ns, s(&p["name"])), &p["uid"]))
        && (k["pod"].is_object() || k["node"].as_object().is_none_or(|n| same(&key("nodes", "", s(&n["name"])), &n["uid"])))
}

/// A write sent to a follower, sent on to the leader: over TLS with this server's peer
/// certificate (system:masters), impersonating the user it came from; the answer passed back.
fn forward_to_leader(s: &mut dyn Write, r: &Req, target: &str) -> std::io::Result<bool> {
    let Some((node, (ca, cert, key))) = crate::replica::node().zip(crate::replica::peer_tls()) else {
        return reply(s, Err(fail(503, "ServiceUnavailable", "this server is not part of a replicated control plane")));
    };
    let user = who();
    let mut headers: Vec<(String, String)> = vec![("Impersonate-User".into(), s_owned(&user["username"]))];
    // What the client asked to get back: a Table, aggregated discovery, protobuf.
    let accept = if r.table { "application/json;as=Table;v=v1;g=meta.k8s.io" } else if r.proto { "application/vnd.kubernetes.protobuf, application/json" } else { "application/json, */*" };
    headers.push(("Accept".into(), accept.into()));
    for g in user["groups"].as_array().into_iter().flatten() {
        headers.push(("Impersonate-Group".into(), s_owned(g)));
    }
    if let Some(uid) = user["uid"].as_str().filter(|u| !u.is_empty()) {
        headers.push(("Impersonate-Uid".into(), uid.to_string()));
    }
    for (k, vs) in user["extra"].as_object().into_iter().flatten() {
        for v in vs.as_array().into_iter().flatten() {
            headers.push((format!("Impersonate-Extra-{}", util::pct_encode(k)), s_owned(v)));
        }
    }
    // A protobuf body was read into JSON here: it goes on as JSON.
    let (ctype, body) = match r.parsed.borrow().as_ref() {
        Some(v) => ("application/json".to_string(), v.to_string().into_bytes()),
        None => (r.ctype.clone(), r.body.clone()),
    };
    let (method, target, headers) = (r.method.clone(), target.to_string(), Arc::new(headers));
    let (body, ca, cert, key) = (Arc::new(body), ca.clone(), cert.clone(), key.clone());
    // What the leader warns of is said to the client too.
    let said: Arc<std::sync::Mutex<Vec<String>>> = Default::default();
    let heard = said.clone();
    let post: ToLeader = Arc::new(move |addr: String, sent: &std::sync::atomic::AtomicBool| {
        let host = addr.rsplit_once(':').map_or(addr.as_str(), |(h, _)| h).trim_matches(['[', ']']).to_string();
        let sock = std::net::ToSocketAddrs::to_socket_addrs(&addr)?.next().ok_or_else(|| std::io::Error::other(format!("{addr} does not resolve")))?;
        sent.store(true, std::sync::atomic::Ordering::SeqCst);
        let (code, ctype, out, warnings) = client::request_warned(sock, &host, &ca, false, Some((cert.as_str(), key.as_str())), &headers, &method, &target, &ctype, &body, Duration::from_secs(60))?;
        *heard.lock().unwrap_or_else(|e| e.into_inner()) = warnings;
        Ok((code, ctype, out))
    });
    // This server itself, elected but still applying what the old leader left: not yet one to
    // send to (it would only send it on again); waited for as no leader is.
    let leader = || node.leader().filter(|l| l.0 != node.id() || node.is_leader());
    match forward_with(&leader, post, Duration::from_secs(5)) {
        Ok((code, ctype, out)) => {
            // Read your writes: this server has applied the write before the client hears of it
            // (a read here right after would else not find it).
            if code < 300 {
                if let Err(e) = node.read_index(Duration::from_secs(10)) {
                    warn!("api: {} {} forwarded, but not yet applied here ({e}): a read right after may not see it", r.method, r.path);
                }
            }
            said.lock().unwrap_or_else(|e| e.into_inner()).drain(..).for_each(warn_client);
            send(s, code, &ctype, &out)
        }
        Err(f) => {
            warn!("api: {} {}: {}", r.method, r.path, f.1["message"].as_str().unwrap_or(""));
            reply(s, Err(f))
        }
    }
}

/// What sends a request to the leader at an address: it sets the flag once the request may
/// have left (its address resolved), so that a failure before is known to have changed nothing.
type ToLeader = Arc<dyn Fn(String, &std::sync::atomic::AtomicBool) -> std::io::Result<(u16, String, Vec<u8>)> + std::marker::Send + Sync>;

/// A forwarded write's way to the leader through a change of leader. Sent to the leader known
/// (`leader`), waiting `wait` at most for one; sent again when it surely did not arrive (the
/// address did not resolve, the connection was refused: a leader just killed), to the new
/// leader once there is one. Once it may have arrived, a failure, or the leader it went to
/// losing the lead while the answer is awaited (a partitioned leader's answer never comes),
/// is a Timeout whose outcome is unknown, as the API server's own when etcd does not answer:
/// never a 503 for a write that may have been made, nor a client left waiting for minutes.
fn forward_with(leader: &dyn Fn() -> Option<(u64, String)>, send: ToLeader, wait: Duration) -> Result<(u16, String, Vec<u8>), Fail> {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    let end = Instant::now() + wait;
    let mut unreached: Option<(u64, String)> = None;
    loop {
        let Some((id, addr)) = leader() else {
            if Instant::now() >= end {
                return Err(match unreached {
                    Some((_, addr)) => fail(503, "ServiceUnavailable", &format!("the leader ({addr}) cannot be reached and no other leads yet")),
                    None => fail(503, "ServiceUnavailable", "no leader of the control plane is known (an election is under way, or most servers are down)"),
                });
            }
            std::thread::sleep(Duration::from_millis(50));
            continue;
        };
        if unreached.as_ref().is_some_and(|u| u.0 == id) {
            // The leader that could not be reached, still: until another leads, or it answers.
            if Instant::now() >= end {
                return Err(fail(503, "ServiceUnavailable", &format!("the leader ({addr}) cannot be reached")));
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        let sent = Arc::new(AtomicBool::new(false));
        let (tx, rx) = std::sync::mpsc::channel();
        let (send2, sent2, addr2) = (send.clone(), sent.clone(), addr.clone());
        std::thread::spawn(move || {
            let _ = tx.send(send2(addr2, &sent2));
        });
        let unsent = |e: &std::io::Error| {
            use std::io::ErrorKind::*;
            !sent.load(SeqCst) || matches!(e.kind(), ConnectionRefused | HostUnreachable | NetworkUnreachable | AddrNotAvailable)
        };
        loop {
            match rx.recv_timeout(Duration::from_millis(100)) {
                Ok(Ok(answer)) => return Ok(answer),
                Ok(Err(e)) if unsent(&e) => {
                    debug!("api: the leader {id} ({addr}) cannot be reached: {e}; sent again to the leader, once known");
                    unreached = Some((id, addr.clone()));
                    break;
                }
                Ok(Err(e)) => return Err(fail(504, "Timeout", &format!("the leader ({addr}) failed with the request in flight ({e}): its outcome is unknown"))),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) if leader().map(|l| l.0) != Some(id) => {
                    if !sent.load(SeqCst) {
                        // Still resolving the old leader's name (a container gone): never sent.
                        unreached = Some((id, addr.clone()));
                        break;
                    }
                    return Err(fail(504, "Timeout", &format!("the leader ({addr}) lost the lead with the request in flight: its outcome is unknown")));
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return Err(fail(500, "InternalError", "the request to the leader was lost")),
            }
        }
    }
}

/// The access and token reviews: answered from what RBAC allows, nothing stored.
fn review(s: &mut dyn Write, sv: &Server, r: &Req, res: &Res, ns: &str) -> std::io::Result<bool> {
    if r.table {
        crate::telemetry::unsupported("table_conversion");
        return reply(s, Err(fail(406, "NotAcceptable", &format!("the resource {} does not support being converted to a Table", res.name))));
    }
    if r.method != "POST" {
        return reply(s, Err(fail(405, "MethodNotAllowed", &format!("{} can only be created", res.name))));
    }
    let mut o = match body_of(r) {
        Ok(o) => o,
        Err(e) => return reply(s, Err(e)),
    };
    o["apiVersion"] = json!(res.gv());
    o["kind"] = json!(res.kind);
    if !o["metadata"].is_object() {
        o["metadata"] = json!({});
    }
    if !ns.is_empty() {
        o["metadata"]["namespace"] = json!(ns);
    }
    o["metadata"]["creationTimestamp"] = Value::Null;
    let admin = admin();
    o["status"] = match res.store() {
        "tokenreviews" => {
            let token = o["spec"]["token"].as_str().unwrap_or("");
            let wanted: Vec<String> = o["spec"]["audiences"].as_array().into_iter().flatten().filter_map(|a| a.as_str().map(String::from)).collect();
            if sv.token.as_deref().map_or(true, |t| same(token, t)) {
                json!({"authenticated": true, "user": admin, "audiences": o["spec"]["audiences"]})
            } else if let Some(claims) = crate::sa::verify(token).filter(|c| token_live(&sv.st, c)) {
                // A service account's token: authenticated for the audiences asked that it carries.
                let has: Vec<String> = claims["aud"].as_array().into_iter().flatten().filter_map(|a| a.as_str().map(String::from)).collect();
                let common: Vec<String> = if wanted.is_empty() { has.clone() } else { wanted.iter().filter(|a| has.contains(a)).cloned().collect() };
                if common.is_empty() {
                    json!({"authenticated": false, "error": "token audiences don't match the requested audiences"})
                } else {
                    json!({"authenticated": true, "user": crate::sa::user(&claims), "audiences": common})
                }
            } else if let Some(user) = crate::join::user(&sv.st.lock(), token) {
                json!({"authenticated": true, "user": user, "audiences": o["spec"]["audiences"]})
            } else {
                json!({"authenticated": false, "error": "invalid bearer token"})
            }
        }
        "selfsubjectreviews" => json!({"userInfo": who()}),
        "selfsubjectrulesreviews" => crate::rbac::rules_review(&sv.st.lock(), &who(), o["spec"]["namespace"].as_str().unwrap_or("")),
        "selfsubjectaccessreviews" => crate::rbac::access_review(&sv.st.lock(), &o["spec"], &who()),
        _ => {
            // A local review is about its own namespace.
            if res.store() == "localsubjectaccessreviews" {
                let spec_ns = o["spec"]["resourceAttributes"]["namespace"].as_str().unwrap_or("");
                if !spec_ns.is_empty() && spec_ns != ns {
                    return reply(s, Err(fail(400, "BadRequest", &format!("spec.resourceAttributes.namespace must match metadata.namespace: \"{spec_ns}\" != \"{ns}\""))));
                }
                if o["spec"]["resourceAttributes"].is_object() {
                    o["spec"]["resourceAttributes"]["namespace"] = json!(ns);
                }
            }
            let sp = &o["spec"];
            let mut u = json!({"username": sp["user"], "groups": sp["groups"]});
            if u["groups"].is_null() {
                u["groups"] = json!([]);
            }
            crate::rbac::access_review(&sv.st.lock(), sp, &u)
        }
    };
    reply(s, Ok((201, o.to_string())))
}

pub const SA_MOUNT: &str = "/var/run/secrets/kubernetes.io/serviceaccount";

/// The LimitRanger admission plugin: the namespace's LimitRanges' defaults set on a new pod's
/// containers (limits, then requests), then their min, max and maxLimitRequestRatio checked,
/// per container and for the pod; a claim's storage against PersistentVolumeClaim limits.
fn limit_range_admission(ranges: &[O], res: &Res, o: &mut Value) -> Result<(), Fail> {
    if ranges.is_empty() {
        return Ok(());
    }
    let items: Vec<&Value> = ranges.iter().flat_map(|r| r.tree()["spec"]["limits"].as_array().into_iter().flatten()).collect();
    let name = s_owned(&o["metadata"]["name"]);
    let q = |v: &Value| obj::quantity(v);
    let mut errs: Vec<String> = Vec::new();
    // One set of requests and limits against an item's bounds.
    let check = |what: &str, item: &Value, req: &Value, lim: &Value, errs: &mut Vec<String>| {
        for (r, min) in item["min"].as_object().into_iter().flatten() {
            match q(&req[r]) {
                None => errs.push(format!("minimum {r} usage per {what} is {}.  No request is specified", s(min))),
                Some(v) if q(min).map_or(false, |m| v < m) => errs.push(format!("minimum {r} usage per {what} is {}, but request is {}", s(min), s(&req[r]))),
                _ => {}
            }
        }
        for (r, max) in item["max"].as_object().into_iter().flatten() {
            match q(&lim[r]) {
                None => errs.push(format!("maximum {r} usage per {what} is {}.  No limit is specified", s(max))),
                Some(v) if q(max).map_or(false, |m| v > m) => errs.push(format!("maximum {r} usage per {what} is {}, but limit is {}", s(max), s(&lim[r]))),
                _ => {}
            }
        }
        for (r, ratio) in item["maxLimitRequestRatio"].as_object().into_iter().flatten() {
            if let (Some(l), Some(rq), Some(m)) = (q(&lim[r]), q(&req[r]), q(ratio)) {
                if rq > 0.0 && l / rq > m {
                    errs.push(format!("{r} max limit to request ratio per {what} is {}, but provided ratio is {:.6}", s(ratio), l / rq));
                }
            }
        }
    };
    if res.store() == "persistentvolumeclaims" {
        for item in items.iter().filter(|i| i["type"] == "PersistentVolumeClaim") {
            let req = &o["spec"]["resources"]["requests"];
            for (r, min) in item["min"].as_object().into_iter().flatten() {
                if q(&req[r]).map_or(true, |v| q(min).map_or(false, |m| v < m)) {
                    errs.push(format!("minimum {r} usage per PersistentVolumeClaim is {}, but request is {}", s(min), s(&req[r])));
                }
            }
            for (r, max) in item["max"].as_object().into_iter().flatten() {
                if q(&req[r]).map_or(false, |v| q(max).map_or(false, |m| v > m)) {
                    errs.push(format!("maximum {r} usage per PersistentVolumeClaim is {}, but request is {}", s(max), s(&req[r])));
                }
            }
        }
    } else {
        for item in items.iter().filter(|i| i["type"] == "Container") {
            for list in ["initContainers", "containers"] {
                for c in o["spec"][list].as_array_mut().into_iter().flatten() {
                    for (field, from) in [("limits", "default"), ("requests", "defaultRequest")] {
                        for (r, v) in item[from].as_object().into_iter().flatten() {
                            if c["resources"][field][r].is_null() {
                                if !c["resources"].is_object() {
                                    c["resources"] = json!({});
                                }
                                if !c["resources"][field].is_object() {
                                    c["resources"][field] = json!({});
                                }
                                c["resources"][field][r] = v.clone();
                            }
                        }
                    }
                }
            }
        }
        // Defaults in, a request may not pass its limit (the pod's validation, after admission).
        for list in ["initContainers", "containers"] {
            for (i, c) in o["spec"][list].as_array().into_iter().flatten().enumerate() {
                for (r, lim) in c["resources"]["limits"].as_object().into_iter().flatten() {
                    let req = &c["resources"]["requests"][r];
                    if let (Some(rq), Some(l)) = (q(req), q(lim)) {
                        if rq > l {
                            return Err(fail(422, "Invalid", &format!("Pod \"{name}\" is invalid: spec.{list}[{i}].resources.requests: Invalid value: \"{}\": must be less than or equal to {r} limit of {}", s(req), s(lim))));
                        }
                    }
                }
            }
        }
        for item in items.iter().filter(|i| i["type"] == "Container") {
            for c in o["spec"]["initContainers"].as_array().into_iter().flatten().chain(o["spec"]["containers"].as_array().into_iter().flatten()) {
                check("Container", item, &c["resources"]["requests"], &c["resources"]["limits"], &mut errs);
            }
        }
        for item in items.iter().filter(|i| i["type"] == "Pod") {
            // The pod's: what it says for itself, else its containers' together.
            let spec = &o["spec"];
            let asked = |field: &str| -> Value {
                let names: std::collections::BTreeSet<&String> = ["initContainers", "containers"].iter().flat_map(|l| spec[l].as_array().into_iter().flatten()).map(|c| &c["resources"])
                    .chain(std::iter::once(&spec["resources"])).flat_map(|r| r[field].as_object().into_iter().flatten()).map(|(k, _)| k).collect();
                Value::Object(names.into_iter().filter_map(|k| Some((k.clone(), json!(obj::pod_asks(spec, field, k)?.to_string())))).collect())
            };
            check("Pod", item, &asked("requests"), &asked("limits"), &mut errs);
        }
    }
    if errs.is_empty() {
        return Ok(());
    }
    Err(fail(403, "Forbidden", &format!("{} \"{name}\" is forbidden: [{}]", res.name, errs.join(", "))))
}

/// The RuntimeClass admission plugin: the class a pod asks for must exist; its pod overhead
/// is set on the pod, and its scheduling's node selector and tolerations added.
fn runtime_class_admission(rc: Option<&O>, o: &mut Value) -> Result<(), Fail> {
    let Some(class) = o["spec"]["runtimeClassName"].as_str().filter(|c| !c.is_empty()).map(String::from) else { return Ok(()) };
    let pod = s_owned(&o["metadata"]["name"]);
    let rc = rc.map(|c| c.tree())
        .ok_or_else(|| fail(403, "Forbidden", &format!("pods \"{pod}\" is forbidden: pod rejected: RuntimeClass \"{class}\" not found")))?;
    if let Some(fixed) = rc["overhead"]["podFixed"].as_object() {
        if o["spec"]["overhead"].is_object() && o["spec"]["overhead"] != Value::Object(fixed.clone()) {
            return Err(fail(403, "Forbidden", &format!("pods \"{pod}\" is forbidden: pod rejected: Pod's Overhead doesn't match RuntimeClass's defined Overhead")));
        }
        o["spec"]["overhead"] = Value::Object(fixed.clone());
    }
    if let Some(sel) = rc["scheduling"]["nodeSelector"].as_object() {
        for (k, v) in sel {
            if o["spec"]["nodeSelector"][k].as_str().map_or(false, |cur| Some(cur) != v.as_str()) {
                return Err(fail(403, "Forbidden", &format!("pods \"{pod}\" is forbidden: conflict with RuntimeClass's nodeSelector")));
            }
            o["spec"]["nodeSelector"][k] = v.clone();
        }
    }
    for t in rc["scheduling"]["tolerations"].as_array().into_iter().flatten() {
        if !o["spec"]["tolerations"].is_array() {
            o["spec"]["tolerations"] = json!([]);
        }
        if let Some(l) = o["spec"]["tolerations"].as_array_mut().filter(|l| !l.contains(t)) {
            l.push(t.clone());
        }
    }
    Ok(())
}

/// The ServiceAccount admission plugin: a pod runs as `default` unless it names an account,
/// and gets the account's API credentials as a projected volume (kube-api-access-*):
/// a token, the cluster's CA and the namespace, unless it or its account opts out.
/// The service account a pod runs as.
fn account_of(spec: &Value) -> &str {
    let named = |f: &str| spec[f].as_str().filter(|a| !a.is_empty());
    named("serviceAccountName").or(named("serviceAccount")).unwrap_or("default")
}

fn service_account_admission(sa: Option<&O>, ns: &str, o: &mut Value) -> Result<(), Fail> {
    // The mirror of a static pod runs from its file: it is given no account, whose token and pull
    // secrets the node that writes the mirror would then have a right to.
    if o["metadata"]["annotations"]["kubernetes.io/config.mirror"].is_string() {
        return Ok(());
    }
    let spec = &mut o["spec"];
    let account = account_of(spec).to_string();
    spec["serviceAccountName"] = json!(account);
    spec["serviceAccount"] = json!(account);
    let sa = sa.map(|o| o.tree());
    if sa.is_none() && account != "default" {
        return Err(fail(403, "Forbidden", &format!("pods \"{}\" is forbidden: error looking up service account {ns}/{account}: serviceaccount \"{account}\" not found", s(&o["metadata"]["name"]))));
    }
    // The account's pull secrets, for a pod that names none.
    if spec["imagePullSecrets"].as_array().is_none_or(|l| l.is_empty()) {
        if let Some(l) = sa.and_then(|a| a["imagePullSecrets"].as_array()).filter(|l| !l.is_empty()) {
            spec["imagePullSecrets"] = json!(l);
        }
    }
    let automount = spec["automountServiceAccountToken"].as_bool()
        .or_else(|| sa.and_then(|a| a["automountServiceAccountToken"].as_bool())).unwrap_or(true);
    if !automount {
        return Ok(());
    }
    let mounted = |c: &Value| c["volumeMounts"].as_array().into_iter().flatten().any(|m| m["mountPath"] == SA_MOUNT);
    let lists = ["initContainers", "containers"];
    if lists.iter().all(|l| spec[*l].as_array().into_iter().flatten().all(|c| mounted(c))) {
        return Ok(());
    }
    let vol = format!("kube-api-access-{}", util::suffix());
    let volume = json!({"name": vol, "projected": {"defaultMode": 420, "sources": [
        {"serviceAccountToken": {"expirationSeconds": 3607, "path": "token"}},
        {"configMap": {"name": "kube-root-ca.crt", "items": [{"key": "ca.crt", "path": "ca.crt"}]}},
        {"downwardAPI": {"items": [{"path": "namespace", "fieldRef": {"apiVersion": "v1", "fieldPath": "metadata.namespace"}}]}}]}});
    if !spec["volumes"].is_array() {
        spec["volumes"] = json!([]);
    }
    if let Some(v) = spec["volumes"].as_array_mut() {
        v.push(volume);
    }
    for l in lists {
        for c in obj::items_mut(spec, l) {
            if !mounted(c) {
                if !c["volumeMounts"].is_array() {
                    c["volumeMounts"] = json!([]);
                }
                if let Some(m) = c["volumeMounts"].as_array_mut() {
                    m.push(json!({"name": vol, "readOnly": true, "mountPath": SA_MOUNT}));
                }
            }
        }
    }
    Ok(())
}

/// TokenRequest (serviceaccounts/<name>/token): a token for the account, bound to a pod,
/// a node or a secret if asked, for the audiences asked (the API server's by default).
fn token_request(st: &Store, r: &Req, ns: &str, name: &str) -> Result<(u16, String), Fail> {
    let mut b = body_of(r)?;
    let g = st.lock();
    let sa = g.value(&key("serviceaccounts", ns, name)).ok_or_else(|| fail(404, "NotFound", &format!("serviceaccounts \"{name}\" not found")))?;
    let spec = &b["spec"];
    if let Some(node) = who_node() {
        crate::nodeauth::token(&g, &node, ns, name, spec).map_err(|e| not_its_own(obj::res("serviceaccounts"), name, e))?;
    }
    let seconds = spec["expirationSeconds"].as_i64().unwrap_or(3600);
    if seconds < 600 {
        return Err(fail(422, "Invalid", "TokenRequest.authentication.k8s.io \"\" is invalid: spec.expirationSeconds: Invalid value: may not specify a duration less than 10 minutes"));
    }
    let seconds = seconds.min(1 << 32);
    let mut audiences: Vec<String> = spec["audiences"].as_array().into_iter().flatten().filter_map(|a| a.as_str().map(String::from)).collect();
    if audiences.is_empty() {
        audiences.push(crate::sa::issuer().to_string());
    }
    let bound = &spec["boundObjectRef"];
    let (mut pod, mut node) = (None, None);
    let (bk, bname) = (s(&bound["kind"]).to_string(), s(&bound["name"]).to_string());
    let bound_obj = match bk.as_str() {
        "" => None,
        "Pod" => Some(g.value(&key("pods", ns, &bname)).ok_or_else(|| fail(404, "NotFound", &format!("pods \"{bname}\" not found")))?),
        "Secret" => Some(g.value(&key("secrets", ns, &bname)).ok_or_else(|| fail(404, "NotFound", &format!("secrets \"{bname}\" not found")))?),
        "Node" => Some(g.value(&key("nodes", "", &bname)).ok_or_else(|| fail(404, "NotFound", &format!("nodes \"{bname}\" not found")))?),
        k => return Err(fail(400, "BadRequest", &format!("cannot bind token to object of type {k}"))),
    };
    drop(g);
    let uid_of = |o: &Value| s(&o["metadata"]["uid"]).to_string();
    if let Some(o) = &bound_obj {
        if let Some(want) = bound["uid"].as_str().filter(|u| !u.is_empty()) {
            if want != uid_of(o) {
                return Err(fail(409, "Conflict", &format!("the UID in the bound object reference ({want}) does not match the UID in record ({})", uid_of(o))));
            }
        }
    }
    let (pod_uid, node_uid) = (bound_obj.as_ref().filter(|_| bk == "Pod").map(uid_of), bound_obj.as_ref().filter(|_| bk == "Node").map(uid_of));
    if let Some(u) = &pod_uid {
        pod = Some((bname.as_str(), u.as_str()));
    }
    if let Some(u) = &node_uid {
        node = Some((bname.as_str(), u.as_str()));
    }
    // A pod's token names the pod's node too (its name and uid), as the API server's.
    let pod_node: Option<(String, String)> = bound_obj.as_ref().filter(|_| bk == "Pod").and_then(|p| {
        let n = s_owned(&p["spec"]["nodeName"]);
        let uid = st.lock().value(&key("nodes", "", &n)).map(|v| uid_of(&v))?;
        (!n.is_empty()).then_some((n, uid))
    });
    if let Some((n, u)) = &pod_node {
        node = Some((n.as_str(), u.as_str()));
    }
    let account_uid = s(&sa["metadata"]["uid"]).to_string();
    let binding = crate::sa::Binding { namespace: ns, account: name, account_uid: &account_uid, pod, node, secret: None };
    let (token, exp) = crate::sa::issue(&binding, &audiences, seconds).map_err(|e| fail(500, "InternalError", &e))?;
    debug!("serviceaccount {ns}/{name}: a token issued for {seconds}s, audiences {audiences:?}{}", if bk.is_empty() { String::new() } else { format!(", bound to {bk} {bname}") });
    b["apiVersion"] = json!("authentication.k8s.io/v1");
    b["kind"] = json!("TokenRequest");
    b["metadata"] = json!({"name": name, "namespace": ns, "creationTimestamp": util::now()});
    b["spec"]["audiences"] = json!(audiences);
    b["spec"]["expirationSeconds"] = json!(seconds);
    b["status"] = json!({"token": token, "expirationTimestamp": util::stamp(exp)});
    Ok((201, b.to_string()))
}

/// A pod's node, for what the API server relays to it: its address and port.
fn node_of_pod(sv: &Server, ns: &str, name: &str) -> Result<(Value, String, u16, String), Fail> {
    // Each taken from the store as it is, and parsed with its lock let go.
    let pod = sv.st.get(&key("pods", ns, name)).ok_or_else(|| fail(404, "NotFound", &format!("pods \"{name}\" not found")))?.value();
    let node_name = s_owned(&pod["spec"]["nodeName"]);
    let node = sv.st.get(&key("nodes", "", &node_name)).ok_or_else(|| fail(400, "BadRequest", &format!("pod {name} is not running on a node yet")))?.value();
    let ip = node["status"]["addresses"].as_array().into_iter().flatten().find(|a| a["type"] == "InternalIP").map(|a| s_owned(&a["address"])).unwrap_or_default();
    let port = node["status"]["daemonEndpoints"]["kubeletEndpoint"]["Port"].as_u64().unwrap_or(10250) as u16;
    Ok((pod, ip, port, node_name))
}

/// `pods/<name>/exec` over WebSocket: the handshake, then the relay to the node.
fn exec_ws(rd: &mut BufReader<Box<dyn Stream>>, raw: &TcpStream, sv: &Server, r: &Req, query: &str, key: &str, offered: &str) -> std::io::Result<()> {
    let parts: Vec<&str> = r.path.split('/').filter(|x| !x.is_empty()).collect();
    let (ns, name, sub) = match parts.as_slice() {
        ["api", "v1", "namespaces", ns, "pods", name, sub @ ("exec" | "attach")] => (*ns, *name, *sub),
        _ => return reply(rd.get_mut(), Err(not_found_path())).map(|_| ()),
    };
    // Connecting to a pod goes through the admission webhooks, as operation CONNECT.
    let mut options = json!({"kind": if sub == "exec" { "PodExecOptions" } else { "PodAttachOptions" }, "apiVersion": "v1",
        "container": r.q("container"), "stdin": r.q("stdin") == Some("true"), "stdout": r.q("stdout") == Some("true"), "tty": r.q("tty") == Some("true")});
    if let Err((code, msg)) = crate::admission::run(&sv.st, obj::res("pods"), sub, "CONNECT", ns, name, Some(&mut options), None, false) {
        return reply(rd.get_mut(), Err(fail(code, crate::admission::reason_of(code), &msg))).map(|_| ());
    }
    let (pod, ip, port, node_name) = match node_of_pod(sv, ns, name) {
        Ok(x) => x,
        Err(f) => return reply(rd.get_mut(), Err(f)).map(|_| ()),
    };
    let (command, _, _) = crate::exec::parse_query(query);
    let container = r.q("container").map(String::from).unwrap_or_else(|| s_owned(&pod["spec"]["containers"][0]["name"]));
    if command.is_empty() && sub == "exec" {
        return reply(rd.get_mut(), Err(fail(400, "BadRequest", "you must specify at least 1 command"))).map(|_| ());
    }
    let Some((accept, proto)) = crate::exec::accept(key, offered) else {
        return reply(rd.get_mut(), Err(fail(400, "BadRequest", "kib speaks the channel.k8s.io WebSocket protocols for exec: v5, v4, v1 and base64"))).map(|_| ());
    };
    // The node first: an error there is still an HTTP answer to the client.
    let link = node_link(sv, &ip, port, &node_name, &format!("/{sub}/{ns}/{name}/{}?{query}", client::q(&container)));
    let link = match link {
        Ok(l) => l,
        Err(e) => return reply(rd.get_mut(), Err(fail(400, "BadRequest", &e))).map(|_| ()),
    };
    let w = rd.get_mut();
    write!(w, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: {proto}\r\n\r\n")?;
    w.flush()?;
    crate::exec::relay(&mut Both(rd), raw, link, &command, proto)
}

/// `pods/<name>/portforward`: SPDY/3.1 after an upgrade, or tunneled in WebSocket; each
/// forwarded connection reaches the pod through a link to its node.
fn port_forward(rd: &mut BufReader<Box<dyn Stream>>, raw: &TcpStream, sv: &Server, r: &Req, key: &str, offered: &str, upgrade: &str) -> std::io::Result<()> {
    let parts: Vec<&str> = r.path.split('/').filter(|x| !x.is_empty()).collect();
    let ["api", "v1", "namespaces", ns, "pods", name, "portforward"] = parts.as_slice() else {
        return reply(rd.get_mut(), Err(not_found_path())).map(|_| ());
    };
    let ports: Vec<Value> = r.raw_query.split('&').filter_map(|p| p.strip_prefix("ports=")).flat_map(|v| pct(v).split(',').filter_map(|x| x.trim().parse::<u16>().ok()).collect::<Vec<_>>()).map(Value::from).collect();
    let mut options = json!({"kind": "PodPortForwardOptions", "apiVersion": "v1", "ports": ports});
    if let Err((code, msg)) = crate::admission::run(&sv.st, obj::res("pods"), "portforward", "CONNECT", ns, name, Some(&mut options), None, false) {
        return reply(rd.get_mut(), Err(fail(code, crate::admission::reason_of(code), &msg))).map(|_| ());
    }
    let (_, ip, port, node_name) = match node_of_pod(sv, ns, name) {
        Ok(x) => x,
        Err(f) => return reply(rd.get_mut(), Err(f)).map(|_| ()),
    };
    let tunnel = upgrade == "websocket";
    const TUNNELED: &str = "SPDY/3.1+portforward.k8s.io";
    let w = rd.get_mut();
    if tunnel {
        if !offered.split(',').any(|p| p.trim() == TUNNELED) {
            return reply(w, Err(fail(400, "BadRequest", "kib speaks SPDY/3.1+portforward.k8s.io for port-forward over WebSocket"))).map(|_| ());
        }
        write!(w, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\nSec-WebSocket-Protocol: {TUNNELED}\r\n\r\n", crate::exec::accept_key(key))?;
    } else {
        write!(w, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\nX-Stream-Protocol-Version: portforward.k8s.io\r\n\r\n")?;
    }
    w.flush()?;
    let (ns, name) = (ns.to_string(), name.to_string());
    let mut open = |p: u16| node_link(sv, &ip, port, &node_name, &format!("/portForward/{ns}/{name}?port={p}"));
    crate::forward::relay(&mut Both(rd), raw, tunnel, &mut open)
}

/// A link to the node agent that runs a pod, its request (`path`) sent and answered 200; or
/// why not, from the node when it said.
fn node_link(sv: &Server, ip: &str, port: u16, node_name: &str, path: &str) -> Result<TcpStream, String> {
    let ip = ip.to_string();
    let node_name = node_name.to_string();
    (|| -> Result<TcpStream, String> {
        let addr = format!("{}:{port}", if ip.contains(':') { format!("[{ip}]") } else { ip.clone() });
        let addr: std::net::SocketAddr = addr.parse().map_err(|e| format!("node {node_name}: {e}"))?;
        let tcp = TcpStream::connect_timeout(&addr, Duration::from_secs(5)).map_err(|e| format!("node {node_name}: {e}"))?;
        // Over TLS to the node's own certificate when it names one (see node_tls).
        let node = sv.st.get(&obj::key("nodes", "", &node_name)).map(|o| o.value()).unwrap_or(Value::Null);
        let (tls, token) = node_tls(sv, &node);
        let mut link = match tls {
            Some(cfg) => {
                let name = rustls::pki_types::ServerName::try_from(ip.clone()).map_err(|e| e.to_string())?;
                let conn = rustls::ClientConnection::new(cfg, name).map_err(|e| e.to_string())?;
                client::pipe(conn, tcp).map_err(|e| format!("node {node_name}: {e}"))?
            }
            None => tcp,
        };
        let auth = token.map(|t| format!("Authorization: Bearer {t}\r\n")).unwrap_or_default();
        write!(link, "POST {path} HTTP/1.1\r\nHost: {ip}\r\n{auth}Content-Length: 0\r\n\r\n").map_err(|e| e.to_string())?;
        // The head byte by byte, so nothing of the streams after it is read here.
        let mut head = Vec::new();
        let mut b = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") && head.len() < 16 << 10 {
            if link.read(&mut b).map_err(|e| e.to_string())? == 0 {
                break;
            }
            head.push(b[0]);
        }
        let head = String::from_utf8_lossy(&head).into_owned();
        if head.split_whitespace().nth(1) != Some("200") {
            let mut why = String::new();
            let _ = link.read_to_string(&mut why);
            return Err(if why.is_empty() { format!("node {node_name}: {}", head.lines().next().unwrap_or("no answer")) } else { why });
        }
        Ok(link)
    })()
}

/// `pods|services|nodes/<name>[:port]/proxy/<path>`: the request relayed over HTTP to the
/// pod, to a ready endpoint of the service, or to the node, and its answer back.
fn proxy(s: &mut dyn Write, sv: &Server, r: &Req, res: &Res, ns: &str, name: &str, tail: &str) -> std::io::Result<bool> {
    // `.../proxy` without a path: GET and HEAD are sent to `.../proxy/`, as the API server does.
    if tail.is_empty() && !r.path.ends_with('/') && matches!(r.method.as_str(), "GET" | "HEAD") {
        let q = if r.raw_query.is_empty() { String::new() } else { format!("?{}", r.raw_query) };
        let location = format!("{}/{q}", r.path);
        return send_with(s, 301, "text/html", format!("<a href=\"{location}\">Moved Permanently</a>.\n").as_bytes(), &[("Location", &location)]);
    }
    // [scheme:]name[:port]
    let parts: Vec<&str> = name.split(':').collect();
    let (scheme, name, port) = match parts.as_slice() {
        [n] => ("", *n, ""),
        [n, p] => ("", *n, *p),
        [sc, n, p] => (*sc, *n, *p),
        _ => return reply(s, Err(fail(400, "BadRequest", "invalid proxy target"))),
    };
    let target: Result<(String, u16), Fail> = (|| {
        let g = sv.st.lock();
        match res.store() {
            "pods" => {
                let pod = g.value(&key("pods", ns, name)).ok_or_else(|| not_found(res, name))?;
                let ip = s_owned(&pod["status"]["podIP"]);
                if ip.is_empty() {
                    return Err(fail(503, "ServiceUnavailable", &format!("pod {name} has no IP yet")));
                }
                // No port named: the first a container declares, as the API server picks.
                let first = pod["spec"]["containers"].as_array().into_iter().flatten().flat_map(|c| c["ports"].as_array().cloned().unwrap_or_default())
                    .find_map(|x| x["containerPort"].as_u64()).map(|n| n as u16);
                let p = if port.is_empty() { first.unwrap_or(80) } else {
                    port.parse::<u16>().ok().or_else(|| pod["spec"]["containers"].as_array()?.iter()
                        .flat_map(|c| c["ports"].as_array().cloned().unwrap_or_default()).find(|x| x["name"] == port)?["containerPort"].as_u64().map(|n| n as u16))
                        .ok_or_else(|| fail(400, "BadRequest", &format!("no port {port} on pod {name}")))?
                };
                Ok((ip, p))
            }
            "services" => {
                let svc = g.value(&key("services", ns, name)).ok_or_else(|| not_found(res, name))?;
                let ports = svc["spec"]["ports"].as_array().cloned().unwrap_or_default();
                let sp = ports.iter().find(|p| port.is_empty() || p["name"] == port || p["port"].as_u64().map(|n| n.to_string()).as_deref() == Some(port))
                    .ok_or_else(|| fail(503, "ServiceUnavailable", &format!("no service port {port:?} on service {name}")))?;
                let ep = g.value(&key("endpoints", ns, name)).unwrap_or(Value::Null);
                for sub in ep["subsets"].as_array().into_iter().flatten() {
                    let Some(addr) = sub["addresses"].as_array().and_then(|a| a.first()) else { continue };
                    let ep_port = sub["ports"].as_array().into_iter().flatten()
                        .find(|p| p["name"] == sp["name"] || sub["ports"].as_array().map_or(0, Vec::len) == 1).and_then(|p| p["port"].as_u64());
                    if let Some(p) = ep_port {
                        return Ok((s_owned(&addr["ip"]), p as u16));
                    }
                }
                Err(fail(503, "ServiceUnavailable", &format!("no endpoints available for service \"{name}\"")))
            }
            _ => {
                let node = g.value(&key("nodes", "", name)).ok_or_else(|| not_found(res, name))?;
                let ip = node["status"]["addresses"].as_array().into_iter().flatten().find(|a| a["type"] == "InternalIP").map(|a| s_owned(&a["address"])).unwrap_or_default();
                let p = port.parse().unwrap_or_else(|_| node["status"]["daemonEndpoints"]["kubeletEndpoint"]["Port"].as_u64().unwrap_or(10250) as u16);
                Ok((ip, p))
            }
        }
    })();
    let (ip, p) = match target {
        Ok(t) => t,
        Err(e) => return reply(s, Err(e)),
    };
    let path = if tail.is_empty() { "/".to_string() } else { tail.to_string() };
    let url = if r.raw_query.is_empty() { path } else { format!("{path}?{}", r.raw_query) };
    // A node's own server over TLS to its certificate, when its Node object names one.
    let (node_link, token) = match sv.st.get(&key("nodes", "", name)).filter(|_| res.store() == "nodes") {
        Some(o) => node_tls(sv, &o.value()),
        None => (None, None),
    };
    let answer = (|| -> std::io::Result<(u16, String, Vec<u8>)> {
        let addr: std::net::SocketAddr = format!("{}:{p}", if ip.contains(':') { format!("[{ip}]") } else { ip.clone() }).parse().map_err(std::io::Error::other)?;
        let tcp = TcpStream::connect_timeout(&addr, Duration::from_secs(10))?;
        tcp.set_read_timeout(Some(Duration::from_secs(60)))?;
        // https:...: TLS to the target, its certificate not checked, as the API server's proxy.
        let mut up: Box<dyn Stream> = if let Some(cfg) = &node_link {
            let host = rustls::pki_types::ServerName::try_from(ip.clone()).map_err(std::io::Error::other)?;
            let conn = rustls::ClientConnection::new(cfg.clone(), host).map_err(std::io::Error::other)?;
            Box::new(rustls::StreamOwned::new(conn, tcp))
        } else if scheme == "https" {
            let cfg = client::tls_from_pem(b"", b"", b"", true)?;
            let host = rustls::pki_types::ServerName::try_from(ip.clone()).map_err(std::io::Error::other)?;
            let conn = rustls::ClientConnection::new(cfg, host).map_err(std::io::Error::other)?;
            Box::new(rustls::StreamOwned::new(conn, tcp))
        } else {
            Box::new(tcp)
        };
        let body = r.parsed.borrow().as_ref().map(|v| v.to_string().into_bytes()).unwrap_or_else(|| r.body.clone());
        let ctype = if r.ctype.is_empty() { String::new() } else { format!("Content-Type: {}\r\n", r.ctype) };
        // A node's server takes the cluster's token, as kubelet takes the API server's credentials.
        let auth = token.map(|t| format!("Authorization: Bearer {t}\r\n")).unwrap_or_default();
        let head = format!("{} {url} HTTP/1.1\r\nHost: {ip}:{p}\r\nUser-Agent: kib-proxy\r\nAccept: */*\r\n{auth}{ctype}Content-Length: {}\r\nConnection: close\r\n\r\n", r.method, body.len());
        up.write_all(head.as_bytes())?;
        up.write_all(&body)?;
        let mut all = Vec::new();
        let _ = up.read_to_end(&mut all);
        let split = all.windows(4).position(|w| w == b"\r\n\r\n").ok_or_else(|| std::io::Error::other("no answer"))?;
        let head = String::from_utf8_lossy(&all[..split]).into_owned();
        let mut body = all[split + 4..].to_vec();
        let code = head.split_whitespace().nth(1).and_then(|c| c.parse().ok()).unwrap_or(502);
        let header = |k: &str| head.lines().find_map(|l| l.split_once(':').filter(|(a, _)| a.trim().eq_ignore_ascii_case(k)).map(|(_, v)| v.trim().to_string()));
        if header("transfer-encoding").map_or(false, |v| v.eq_ignore_ascii_case("chunked")) {
            body = dechunk(&body);
        }
        Ok((code, header("content-type").unwrap_or_else(|| "text/plain".into()), body))
    })();
    match answer {
        Ok((code, ctype, body)) if ctype.starts_with("text/html") => {
            // Links in HTML go back through the proxy, as the API server's proxy rewrites them.
            let prefix = r.path.strip_suffix(tail).unwrap_or(&r.path).trim_end_matches('/').to_string();
            let mut html = String::from_utf8_lossy(&body).into_owned();
            for attr in ["href", "src", "action"] {
                for q in ['"', '\''] {
                    let from = format!("{attr}={q}/");
                    html = html.replace(&from, &format!("{attr}={q}{prefix}/"));
                }
            }
            send(s, code, &ctype, html.as_bytes())
        }
        Ok((code, ctype, body)) => send(s, code, &ctype, &body),
        Err(e) => reply(s, Err(fail(503, "ServiceUnavailable", &format!("error trying to reach {}: {e}", res.kind.to_lowercase())))),
    }
}

/// A chunked HTTP body, put together.
fn dechunk(b: &[u8]) -> Vec<u8> {
    let (mut out, mut i) = (Vec::new(), 0);
    while i < b.len() {
        let Some(end) = b[i..].windows(2).position(|w| w == b"\r\n") else { break };
        let size = usize::from_str_radix(String::from_utf8_lossy(&b[i..i + end]).split(';').next().unwrap_or("").trim(), 16).unwrap_or(0);
        i += end + 2;
        if size == 0 || i + size > b.len() {
            break;
        }
        out.extend_from_slice(&b[i..i + size]);
        i += size + 2;
    }
    out
}

fn s_owned(v: &Value) -> String {
    s(v).to_string()
}

pub fn not_found(res: &Res, name: &str) -> Fail {
    let mut f = fail(404, "NotFound", &format!("{}{} \"{name}\" not found", res.name, if res.group.is_empty() { String::new() } else { format!(".{}", res.group) }));
    f.1["details"] = json!({"name": name, "kind": res.name, "group": res.group});
    f
}

fn body_of(r: &Req) -> Result<Value, Fail> {
    if let Some(v) = r.parsed.borrow_mut().take() {
        return Ok(v);
    }
    match crate::yaml::parse_json(&r.body) {
        Ok(p) if p.value.is_object() || p.value.is_array() => {
            DUPLICATES.with(|d| d.borrow_mut().extend(p.duplicates));
            Ok(p.value)
        }
        Ok(_) => Err(fail(400, "BadRequest", "the body must be a JSON object")),
        // An object written in TOML or TOON (application/toml, application/toon or text/toon).
        Err(_) if matches!(crate::formats::Format::of_media(&r.ctype), crate::formats::Format::Toml | crate::formats::Format::Toon) => {
            let f = crate::formats::Format::of_media(&r.ctype);
            let text = std::str::from_utf8(&r.body).map_err(|e| fail(400, "BadRequest", &format!("the body is not UTF-8: {e}")))?;
            let v = crate::formats::parse(text, f).map_err(|e| fail(400, "BadRequest", &format!("error converting {} to JSON: {e}", f.media())))?;
            if obj::depth(&v) > obj::MAX_DEPTH {
                return Err(fail(400, "BadRequest", &format!("the body nests deeper than {} levels", obj::MAX_DEPTH)));
            }
            if !v.is_object() {
                return Err(fail(400, "BadRequest", "the body must be an object"));
            }
            Ok(v)
        }
        Err(e) if r.ctype.contains("yaml") => {
            let text = String::from_utf8_lossy(&r.body);
            let p = crate::yaml::parse(&text).map_err(|y| fail(400, "BadRequest", &format!("error converting YAML to JSON: yaml: {y} (as JSON: {e})")))?;
            if !p.value.is_object() {
                return Err(fail(400, "BadRequest", "the body must be an object"));
            }
            DUPLICATES.with(|d| d.borrow_mut().extend(p.duplicates));
            Ok(p.value)
        }
        Err(e) => Err(fail(400, "BadRequest", &format!("the body is not JSON: {e}"))),
    }
}

/// How long a continue token holds the list's resourceVersion: after it, as the API server
/// once its storage is compacted, the token has expired (410) and an inconsistent one is given.
const TOKEN_LIFE: u64 = 150;

/// A list's continue token: the resourceVersion of the list (0: none, an inconsistent list),
/// when it was given, and the last key returned.
#[derive(Debug, PartialEq)]
struct Token {
    rv: u64,
    at: u64,
    key: String,
}

fn now_secs() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

fn token(rv: u64, k: &str) -> String {
    util::hex(format!("{rv}\n{}\n{k}", now_secs()).as_bytes())
}

fn untoken(t: &str) -> Option<Token> {
    let b: Option<Vec<u8>> = (0..t.len()).step_by(2).map(|i| t.get(i..i + 2).and_then(|h| u8::from_str_radix(h, 16).ok())).collect();
    let text = String::from_utf8(b?).ok()?;
    let mut it = text.splitn(3, '\n');
    Some(Token { rv: it.next()?.parse().ok()?, at: it.next()?.parse().ok()?, key: it.next()?.to_string() })
}

#[cfg(test)]
fn list(st: &Store, r: &Req, res: &Res, prefix: &str) -> Result<(u16, String), Fail> {
    list_answer(st, r, res, prefix).map(Answer::into_text)
}

fn list_answer(st: &Store, r: &Req, res: &Res, prefix: &str) -> Result<Answer, Fail> {
    let f = Filter::of(r, None)?;
    let limit = r.q("limit").and_then(|l| l.parse::<usize>().ok()).filter(|l| *l > 0).unwrap_or(usize::MAX);
    let given = match r.q("continue") {
        Some(t) => Some(untoken(t).filter(|t| t.key.starts_with(prefix)).ok_or_else(|| fail(400, "BadRequest", "continue key is not valid"))?),
        None => None,
    };
    // A token past its life has expired: the error carries one to go on with, inconsistently.
    if let Some(t) = given.as_ref().filter(|t| t.rv != 0 && now_secs().saturating_sub(t.at) > TOKEN_LIFE) {
        let (code, mut status) = fail(410, "Expired", "The provided continue parameter is too old to display a consistent list result. You can start a new list without the continue parameter, or use the continue token in this response to retrieve the remainder of the results. Continuing with the provided token results in an inconsistent list - objects that were created, modified, or deleted between the time the first chunk was returned and now may show up in the list.");
        status["metadata"]["continue"] = json!(token(0, &t.key));
        return Err((code, status));
    }
    let after = given.as_ref().map(|t| t.key.clone()).unwrap_or_default();
    let g = st.lock();
    // The list's resourceVersion: the first page's, for every page of a consistent list.
    let rv = given.as_ref().map(|t| t.rv).filter(|rv| *rv != 0).unwrap_or(g.rv);
    // The objects, and the key of the last one, where a next page goes on from.
    let prefix_total = if after.is_empty() { g.prefix_count(prefix) } else { None };
    let cap = if f.all() {
        prefix_total.map_or(0, |n| n.min(limit))
    } else if res.store() == "pods" && f.node_eq().is_some() {
        0
    } else {
        limit.min(64)
    };
    let mut items: Vec<O> = Vec::with_capacity(cap);
    let mut last: Option<&Arc<str>> = None;
    let mut more = false;
    let view = network_view(r, res);
    let remaining;
    if res.store() == "pods" && f.node_eq().is_some() {
        let node = f.node_eq().expect("checked");
        for (k, o) in g.pods_on_node(node, prefix, &after) {
            if !f.matches(k, o) {
                continue;
            }
            if items.len() == limit {
                more = true;
                break;
            }
            items.push(o.clone());
            last = Some(k);
        }
        remaining = None;
    } else {
        let mut rest = g.list_after(prefix, &after);
        for (k, o) in rest.by_ref() {
            if !f.matches(k, o) {
                continue;
            }
            if items.len() == limit {
                more = true;
                break;
            }
            items.push(o.clone());
            last = Some(k);
        }
        // How many follow, when nothing filters them (as the API server, which counts only then):
        // O(1) from the prefix count index when starting from the beginning, else by counting rest.
        remaining = (more && f.all()).then(|| match prefix_total {
            Some(total) => total.saturating_sub(items.len()),
            None => 1 + rest.count(),
        });
    }
    let last = last.filter(|_| more).cloned();
    drop(g);
    st.sync(rv).map_err(|e| fail(500, "InternalError", &e))?;
    // The view whatever form is asked for: a table may carry the whole objects.
    if r.table && view.is_none() {
        let vals: Vec<Value> = items.iter().map(|o| o.value()).collect();
        let mut t = table(res, &vals, rv, r.q("includeObject"));
        if let Some(k) = &last {
            t["metadata"]["continue"] = json!(token(rv, k));
        }
        return Ok(Answer::Text(200, t.to_string()));
    }
    let mut head = String::with_capacity(160);
    head.push_str(&format!("{{\"kind\":\"{}List\",\"apiVersion\":\"{}\",\"metadata\":{{\"resourceVersion\":\"{rv}\"", res.kind, res.gv()));
    if let Some(k) = &last {
        head.push_str(&format!(",\"continue\":\"{}\"", token(rv, k)));
    }
    if let Some(n) = remaining {
        head.push_str(&format!(",\"remainingItemCount\":{n}"));
    }
    head.push_str("},\"items\":[");
    if let Some(pods) = view {
        let seen: Vec<String> = items.iter().filter_map(|o| crate::podview::of(&o.raw, pods)).collect();
        head.push_str(&seen.join(","));
        head.push_str("]}");
        return Ok(Answer::Text(200, head));
    }
    Ok(Answer::List { head, items })
}

/// Pods (said true) or namespaces as network policies need them, not whole: what a node may have.
fn network_view(r: &Req, res: &Res) -> Option<bool> {
    (r.q(crate::podview::PARAMETER) == Some(crate::podview::NETWORK)).then_some(())?;
    match res.store() {
        "pods" => Some(true),
        "namespaces" => Some(false),
        _ => None,
    }
}

/// How a delete is to be done: from the query and the DeleteOptions body.
#[derive(Default, Clone)]
pub struct DelOpts {
    pub grace: Option<i64>,
    pub orphan: bool,
    pub uid: Option<String>,
    pub rv: Option<String>,
    pub dry: bool,
}

impl DelOpts {
    fn of(r: &Req) -> DelOpts {
        // A protobuf DeleteOptions (client-go's default, kwok's) was decoded on arrival.
        let b: Value = r.parsed.borrow().clone().unwrap_or_else(|| serde_json::from_slice(&r.body).unwrap_or(Value::Null));
        let grace = r.q("gracePeriodSeconds").and_then(|g| g.parse().ok()).or(b["gracePeriodSeconds"].as_i64());
        let policy = r.q("propagationPolicy").map(String::from).or(b["propagationPolicy"].as_str().map(String::from));
        let orphan = policy.as_deref() == Some("Orphan") || b["orphanDependents"] == true || r.q("orphanDependents") == Some("true");
        DelOpts { grace, orphan, uid: b["preconditions"]["uid"].as_str().map(String::from), rv: b["preconditions"]["resourceVersion"].as_str().map(String::from),
            dry: r.dry() || b["dryRun"].as_array().map_or(false, |a| !a.is_empty()) }
    }

    /// Whether the object is the one the preconditions name.
    fn hold(&self, res: &Res, name: &str, o: &Value) -> Result<(), Fail> {
        let is = |want: &Option<String>, field: &str| want.as_ref().is_none_or(|w| o["metadata"][field] == w.as_str());
        if is(&self.uid, "uid") && is(&self.rv, "resourceVersion") { Ok(()) } else { Err(fail(409, "Conflict", &format!("Precondition failed for {} \"{name}\"", res.name))) }
    }
}

/// Whether a node is ready: read from its conditions alone, not from the node parsed whole
/// (its images, its capacity...) under the store's lock for every pod deleted.
/// Whether the node is there to stop a pod and say so: a lost one (not ready) is, once back, as
/// kubelet's is; a pod deleted on it stays terminating till then, or till its node is deleted or
/// declared out of service (the pod garbage collector), never run twice for a moment.
fn node_known(g: &Inner, node: &str) -> bool {
    obj::with_key("nodes", "", node, |k| g.contains(k))
}

/// The eviction API: a pod's deletion the PodDisruptionBudgets that cover it allow (else 429),
/// recorded in them, and a DisruptionTarget condition on the pod first.
fn evict(g: &mut Inner, res: &Res, k: &str, ns: &str, name: &str, o: &DelOpts) -> Result<Value, Fail> {
    let pod = g.value(k).ok_or_else(|| not_found(res, name))?;
    o.hold(res, name, &pod)?;
    let terminal = matches!(s(&pod["status"]["phase"]), "Succeeded" | "Failed");
    let labels = |l: &str| pod["metadata"]["labels"][l].as_str().map(String::from);
    let pdbs: Vec<(String, Value)> = g.list(&format!("poddisruptionbudgets/{ns}/")).map(|(k, o)| (k.to_string(), o.value()))
        .filter(|(_, p)| obj::selector_reqs(&p["spec"]["selector"]).map_or(false, |sel| !sel.is_empty() && obj::req_matches(&sel, labels))).collect();
    if pdbs.len() > 1 && !terminal {
        crate::telemetry::unsupported("eviction_multiple_pdbs");
        return Err(fail(500, "InternalError", "This pod has more than one PodDisruptionBudget, which the eviction subresource does not support."));
    }
    if let Some((pk, mut pdb)) = pdbs.into_iter().next().filter(|_| !terminal && pod["metadata"]["deletionTimestamp"].is_null()) {
        let processed = pdb["status"]["observedGeneration"] == pdb["metadata"]["generation"];
        let allowed = pdb["status"]["disruptionsAllowed"].as_i64().unwrap_or(0);
        if !processed || allowed <= 0 {
            debug!("eviction of pod {ns}/{name} refused by the disruption budget {}", s(&pdb["metadata"]["name"]));
            let mut e = fail(429, "TooManyRequests", "Cannot evict pod as it would violate the pod's disruption budget.");
            e.1["details"] = json!({"causes": [{"reason": "DisruptionBudget", "message": format!("The disruption budget {} needs {} healthy pods and has {} currently",
                s(&pdb["metadata"]["name"]), pdb["status"]["desiredHealthy"], pdb["status"]["currentHealthy"])}]});
            return Err(e);
        }
        if !o.dry {
            pdb["status"]["disruptionsAllowed"] = json!(allowed - 1);
            pdb["status"]["disruptedPods"][name] = json!(util::now());
            g.put(&pk, pdb);
        }
    }
    // Asked only whether it could be: nothing is written of it.
    if o.dry {
        return Ok(pod);
    }
    let mut pod = pod;
    if !pod["status"]["conditions"].is_array() {
        pod["status"]["conditions"] = json!([]);
    }
    if let Some(conds) = pod["status"]["conditions"].as_array_mut().filter(|c| !c.iter().any(|c| c["type"] == "DisruptionTarget")) {
        conds.push(json!({"type": "DisruptionTarget", "status": "True", "reason": "EvictionByEvictionAPI", "message": "Eviction API: evicting", "lastTransitionTime": util::now()}));
        g.put(k, pod);
    }
    debug!("pod {ns}/{name} evicted");
    crate::telemetry::evicted("api", 1);
    // Its preconditions held above: the condition just written made it another version.
    delete(g, res, k, &DelOpts { grace: o.grace, ..Default::default() })
}

/// Deletes one object, or starts its graceful deletion. Returns the object as it now is.
pub fn delete(g: &mut Inner, res: &Res, k: &str, o: &DelOpts) -> Result<Value, Fail> {
    let (_, name) = obj::split_key(k);
    let mut cur = g.value(k).ok_or_else(|| not_found(res, name))?;
    let meta = &cur["metadata"];
    o.hold(res, name, &cur)?;
    if o.dry {
        return Ok(cur);
    }
    let finalizers = meta["finalizers"].as_array().map_or(false, |f| !f.is_empty()) && res.store() != "namespaces";
    let terminating = !meta["deletionTimestamp"].is_null();
    if res.store() == "namespaces" {
        if !terminating {
            cur["metadata"]["deletionTimestamp"] = json!(util::now());
            cur["status"]["phase"] = json!("Terminating");
            return Ok(g.put_back(k, cur).0);
        }
        return Ok(cur);
    }
    let graceful = res.store() == "pods" && {
        let node = s(&cur["spec"]["nodeName"]);
        let phase = s(&cur["status"]["phase"]);
        let grace = o.grace.unwrap_or_else(|| cur["spec"]["terminationGracePeriodSeconds"].as_i64().unwrap_or(30));
        !node.is_empty() && !matches!(phase, "Succeeded" | "Failed") && grace > 0 && node_known(g, node)
    };
    if finalizers || graceful {
        if !terminating {
            let grace = if graceful { o.grace.unwrap_or_else(|| cur["spec"]["terminationGracePeriodSeconds"].as_i64().unwrap_or(30)) } else { 0 };
            cur["metadata"]["deletionTimestamp"] = json!(util::stamp(util::unix() + grace));
            cur["metadata"]["deletionGracePeriodSeconds"] = json!(grace);
            // A pod's graceful deletion is a change of its desired state: a new generation.
            if res.store() == "pods" {
                cur["metadata"]["generation"] = json!(cur["metadata"]["generation"].as_i64().unwrap_or(1) + 1);
            }
            if o.orphan {
                g.orphans.insert(s_owned(&cur["metadata"]["uid"]));
            }
            return Ok(g.put_back(k, cur).0);
        }
        if finalizers || o.grace != Some(0) {
            return Ok(cur);
        }
    }
    if o.orphan {
        // Orphaned before it goes, in the same write, as the orphan finalizer guarantees: when the
        // owner is seen gone, its dependents no longer name it.
        let uid = s_owned(&cur["metadata"]["uid"]);
        let needle = format!("\"{uid}\"");
        let dependents: Vec<String> = g.list("").filter(|(dk, d)| &***dk != k && d.raw.contains(&needle)).map(|(dk, _)| dk.to_string()).collect();
        for dk in dependents {
            if let Some(mut d) = g.value(&dk) {
                let before = d["metadata"]["ownerReferences"].as_array().map_or(0, Vec::len);
                if let Some(refs) = d["metadata"].get_mut("ownerReferences").and_then(Value::as_array_mut) {
                    refs.retain(|r| r["uid"] != uid.as_str());
                }
                if d["metadata"]["ownerReferences"].as_array().map_or(0, Vec::len) != before {
                    if d["metadata"]["ownerReferences"].as_array().map_or(false, Vec::is_empty) {
                        d["metadata"].as_object_mut().map(|m| m.remove("ownerReferences"));
                    }
                    g.put(&dk, d);
                }
            }
        }
        g.orphans.insert(uid);
    }
    // As it was read above: not parsed once more to be removed.
    Ok(g.del_parsed(k, cur).map_or_else(|cur| cur, |(v, _)| v))
}

fn act(st: &Store, r: &Req, res: &Res, ns: &str, name: Option<&str>, sub: &str, prefix: &str) -> Result<(u16, String), Fail> {
    act_answer(st, r, res, ns, name, sub, prefix).map(Answer::into_text)
}

fn act_answer(st: &Store, r: &Req, res: &Res, ns: &str, name: Option<&str>, sub: &str, prefix: &str) -> Result<Answer, Fail> {
    if let Some((stored, to, from)) = obj::view_of(res) {
        let (code, body) = view(st, r, res, ns, name, sub, prefix, stored, to, from)?;
        return Ok(Answer::Text(code, body));
    }
    // The table of custom resources: of what is read of them, converted and defaulted.
    if r.table && r.method == "GET" && res.custom.is_some() {
        let plain = Req { method: r.method.clone(), path: r.path.clone(), q: r.q.clone(), ctype: r.ctype.clone(), table: false, proto: false,
            aggregated: None, header_if_none_match: None, raw_query: r.raw_query.clone(), body: Vec::new(), parsed: Default::default() };
        let (code, text) = act(st, &plain, res, ns, name, sub, prefix)?;
        let mut v: Value = serde_json::from_str(&text).map_err(|e| fail(500, "InternalError", &e.to_string()))?;
        if v["kind"] == "Status" {
            return Ok(Answer::Text(code, text));
        }
        let rv = s(&v["metadata"]["resourceVersion"]).parse().unwrap_or(0);
        let whole = v.get_mut("items").and_then(Value::as_array_mut).map(std::mem::take);
        let mut t = match &whole {
            Some(items) => table(res, items, rv, r.q("includeObject")),
            None => table(res, std::slice::from_ref(&v), rv, r.q("includeObject")),
        };
        for k in ["continue", "remainingItemCount"].iter().filter(|_| whole.is_some()) {
            if let Some(x) = v["metadata"].get(k) {
                t["metadata"][k] = x.clone();
            }
        }
        return Ok(Answer::Text(code, t.to_string()));
    }
    if let Some(c) = res.custom.filter(|c| !c.storage.is_empty() && (c.storage != res.version || c.versions > 1)) {
        let (code, body) = converted(st, r, res, ns, name, sub, prefix, c)?;
        return Ok(Answer::Text(code, body));
    }
    let out = act_core_answer(st, r, res, ns, name, sub, prefix)?;
    if sub.is_empty() && matches!(r.method.as_str(), "POST" | "PUT" | "PATCH") && res.store() == "networkpolicies" {
        if let Some(w) = not_enforced(&st.lock()) {
            warn_client(w);
        }
    }
    match res.custom {
        Some(c) if r.method == "GET" && c.schema.is_object() => {
            let (code, body) = out.into_text();
            Ok(Answer::Text(code, read_defaults(c, &body)))
        }
        _ => Ok(out),
    }
}

/// A custom resource read back: its schema's defaults filled in (and unknown fields pruned),
/// as the API server does on read, so a default added since it was written shows.
fn read_defaults(c: &obj::Custom, text: &str) -> String {
    let Ok(mut v) = serde_json::from_str::<Value>(text) else { return text.to_string() };
    if matches!(s(&v["kind"]), "Table" | "Status" | "PartialObjectMetadata" | "PartialObjectMetadataList") {
        return text.to_string();
    }
    let fix = |o: &mut Value| {
        let mut d = o.clone();
        if crate::schema::apply(&c.schema, &mut d).is_ok() {
            *o = d;
        }
    };
    if let Some(items) = v.get_mut("items").and_then(Value::as_array_mut) {
        items.iter_mut().for_each(fix);
    } else if v["kind"] == "Status" || !v["metadata"].is_object() {
        return text.to_string();
    } else {
        let mut o = v;
        fix(&mut o);
        return o.to_string();
    }
    v.to_string()
}

/// A custom resource asked in a version other than its storage one: what is written is
/// converted to the storage version, what is read back to the version asked.
#[allow(clippy::too_many_arguments)]
fn converted(st: &Store, r: &Req, res: &Res, ns: &str, name: Option<&str>, sub: &str, prefix: &str, c: &obj::Custom) -> Result<(u16, String), Fail> {
    let to_req = |v: Value| -> Result<Value, Fail> {
        crate::admission::convert(st, res.group, &c.conversion, vec![v], res.version).map_err(|e| fail(500, "InternalError", &e))?.pop().ok_or_else(|| fail(500, "InternalError", "conversion lost the object"))
    };
    let to_store = |v: Value| -> Result<Value, Fail> {
        crate::admission::convert(st, res.group, &c.conversion, vec![v], &c.storage).map_err(|e| fail(500, "InternalError", &e))?.pop().ok_or_else(|| fail(500, "InternalError", "conversion lost the object"))
    };
    // The text of an object or a list, as the version asked.
    let out_text = |text: &str| -> Result<String, Fail> {
        let mut v: Value = serde_json::from_str(text).map_err(|e| fail(500, "InternalError", &e.to_string()))?;
        // A Table or a metadata view is meta.k8s.io's, in no version of the resource.
        if matches!(s(&v["kind"]), "Table" | "PartialObjectMetadata" | "PartialObjectMetadataList") {
            return Ok(text.to_string());
        }
        if let Some(items) = v.get_mut("items").and_then(Value::as_array_mut) {
            let objs = std::mem::take(items);
            let conv = crate::admission::convert(st, res.group, &c.conversion, objs, res.version).map_err(|e| fail(500, "InternalError", &e))?;
            v["items"] = json!(conv);
            v["apiVersion"] = json!(res.gv());
            return Ok(v.to_string());
        }
        if v["kind"] == "Status" || !v["metadata"].is_object() {
            return Ok(text.to_string());
        }
        Ok(read_defaults(c, &to_req(v)?.to_string()))
    };
    let stored = obj::all().find(|x| x.custom.map_or(false, |cc| cc.store == c.store) && x.version == c.storage).unwrap_or(res);
    // A list selected by fields of the version asked: the selection is of the converted objects.
    if let ("GET" | "DELETE", None, Some(_), false) = (r.method.as_str(), name, r.q("fieldSelector"), r.table) {
        let f = Filter::of(r, None)?;
        let mut q = r.q.clone();
        for k in ["fieldSelector", "limit", "continue"] {
            q.remove(k);
        }
        let all = Req { method: "GET".into(), path: r.path.clone(), q, ctype: r.ctype.clone(), table: false, proto: false, aggregated: None,
            header_if_none_match: None, raw_query: String::new(), body: Vec::new(), parsed: std::cell::RefCell::new(None) };
        let (code, body) = act_core(st, &all, stored, ns, None, sub, prefix)?;
        let mut v: Value = serde_json::from_str(&out_text(&body)?).map_err(|e| fail(500, "InternalError", &e.to_string()))?;
        if let Some(items) = v.get_mut("items").and_then(Value::as_array_mut) {
            items.retain(|o| f.fields.iter().all(|(k, want, eq)| {
                let got = match obj::field(o, k) {
                    Value::Bool(b) => b.to_string(),
                    Value::Number(n) => n.to_string(),
                    x => s(x).to_string(),
                };
                (got == *want) == *eq
            }));
        }
        if r.method == "DELETE" {
            // A collection deleted by those fields: the converted objects that match go.
            let opts = DelOpts::of(r);
            let keys: Vec<String> = v["items"].as_array().into_iter().flatten().map(|o| key(c.store.as_str(), s(&o["metadata"]["namespace"]), s(&o["metadata"]["name"]))).collect();
            // Each through DELETE admission, as one by one: those refused stay.
            let keys: Vec<String> = keys.into_iter().filter(|k| st.get(k).map(|o| o.value()).is_some_and(|v| {
                crate::admission::run(st, stored, "", "DELETE", s(&v["metadata"]["namespace"]), s(&v["metadata"]["name"]), None, Some(&v), opts.dry).is_ok()
            })).collect();
            let gone = st.write(|g| keys.iter().filter_map(|k| delete(g, stored, k, &opts).ok()).collect::<Vec<Value>>()).map_err(|e| fail(500, "InternalError", &e))?;
            let gone: Vec<Value> = crate::admission::convert(st, res.group, &c.conversion, gone, res.version).unwrap_or_default();
            return Ok((200, json!({"kind": format!("{}List", res.kind), "apiVersion": res.gv(), "metadata": {}, "items": gone}).to_string()));
        }
        return Ok((code, v.to_string()));
    }
    match (r.method.as_str(), name) {
        ("POST", None) => {
            let mut b = body_of(r)?;
            if b["apiVersion"].is_null() {
                b["apiVersion"] = json!(res.gv());
            }
            // Checked against the schema of the version it was sent in, stored as the storage version.
            let unknown = crate::schema::apply(&c.schema, &mut b).map_err(|e| fail(422, "Invalid", &format!("{} is invalid: {e}", res.kind)))?;
            unknown_fields(unknown).map_err(|e| fail(400, "BadRequest", &e))?;
            crate::schema::rules(&c.schema, &b, None).map_err(|e| fail(422, "Invalid", &format!("{} is invalid: {e}", res.kind)))?;
            let b = to_store(b)?;
            let made = create_shared(st, stored, ns, b, r.dry()).map_err(|e| fail(500, "InternalError", &e))??;
            Ok((201, out_text(&made.raw)?))
        }
        ("PUT" | "PATCH", Some(n)) => {
            let mut b = body_of(r)?;
            let k = key(c.store.as_str(), ns, n);
            let Some(cur) = st.get(&k).map(|o| o.value()) else {
                // Nothing there yet (an apply makes it): what was sent, as the storage version,
                // goes the usual way.
                if b.is_object() && b["apiVersion"].is_null() {
                    b["apiVersion"] = json!(res.gv());
                }
                let b = if b.is_object() { to_store(b)? } else { b };
                *r.parsed.borrow_mut() = Some(b);
                return act_core(st, r, stored, ns, name, sub, prefix).and_then(|(code, body)| Ok((code, out_text(&body)?)));
            };
            let cur_req = to_req(cur.clone())?;
            let new_req = change(res, &cur_req, &b, r, sub, n)?;
            let mut new = to_store(new_req)?;
            if new != cur {
                crate::admission::run(st, stored, sub, "UPDATE", ns, n, Some(&mut new), Some(&cur), r.dry())
                    .map_err(|(code, msg)| fail(code, crate::admission::reason_of(code), &msg))?;
            }
            if r.dry() {
                return Ok((200, out_text(&new.to_string())?));
            }
            let out = st.write(|g| -> Result<String, Fail> {
                let now = g.value(&k).ok_or_else(|| not_found(res, n))?;
                if now["metadata"]["resourceVersion"] != cur["metadata"]["resourceVersion"] {
                    return Err(modified(res, n));
                }
                if new == now {
                    return Ok(g.get(&k).map(|o| o.raw.to_string()).unwrap_or_default());
                }
                Ok(save(g, stored, &k, new).raw.to_string())
            }).map_err(|e| fail(500, "InternalError", &e))??;
            Ok((200, out_text(&out)?))
        }
        _ => act_core(st, r, stored, ns, name, sub, prefix).and_then(|(code, body)| Ok((code, out_text(&body)?))),
    }
}

/// A kind served as a view of what is stored (events.k8s.io's Events of the core ones,
/// autoscaling/v1's HorizontalPodAutoscalers of v2's): what is written is stored in the
/// stored kind's shape, what is read is turned back.
#[allow(clippy::too_many_arguments)]
fn view(st: &Store, r: &Req, res: &Res, ns: &str, name: Option<&str>, sub: &str, prefix: &str, core: &Res, to: fn(Value) -> Value, from: fn(Value) -> Value) -> Result<(u16, String), Fail> {
    let v1_fields = |q: &str| -> String {
        // Field selectors in v1 names, for the stored fields.
        let mut q = q.to_string();
        for (from, to) in [("regarding.", "involvedObject."), ("reportingController", "reportingComponent"), ("deprecatedSource.", "source.")] {
            q = q.replace(from, to);
        }
        q
    };
    let mut r2 = Req { method: r.method.clone(), path: r.path.clone(), q: r.q.clone(), ctype: r.ctype.clone(), table: r.table, proto: false,
        aggregated: None, header_if_none_match: None, raw_query: r.raw_query.clone(), body: r.body.clone(), parsed: std::cell::RefCell::new(r.parsed.borrow().clone()) };
    if let Some(fs) = r2.q.get("fieldSelector").cloned() {
        r2.q.insert("fieldSelector".into(), v1_fields(&fs));
    }
    let to_view = |out: Result<(u16, String), Fail>| out.map(|(c, b)| (c, obj::view_text(to, &b)));
    match (r.method.as_str(), name) {
        ("POST", None) => {
            let b = from(body_of(r)?);
            let made = create_shared(st, core, ns, b, r.dry()).map_err(|e| fail(500, "InternalError", &e))??;
            Ok((201, obj::view_text(to, &made.raw)))
        }
        ("PUT" | "PATCH", Some(n)) => {
            let b = body_of(r)?;
            let k = key(core.store(), ns, n);
            for _ in 0..8 {
                let Some(cur_o) = st.get(&k) else {
                    if !r.ctype.contains("apply-patch") || !sub.is_empty() {
                        return Err(not_found(res, n));
                    }
                    match apply_new(st, res, core, ns, n, from(b.clone()), r.dry())? {
                        Some(made) => return Ok((201, obj::view_text(to, &made.raw))),
                        None => continue,
                    }
                };
                let cur = cur_o.value();
                let mut new = from(change(res, &to(cur.clone()), &b, r, sub, n)?);
                new["kind"] = json!(core.kind);
                new["apiVersion"] = json!(core.gv());
                if new != cur {
                    admit_update(st, core, sub, ns, n, &mut new, &cur, r.dry())?;
                }
                if new == cur || r.dry() {
                    return Ok((200, obj::view_text(to, &new.to_string())));
                }
                let stored = st.write(|g| match g.get(&k) {
                    Some(now) if crate::store::same(now, &cur_o) => Some(save(g, core, &k, new).raw.to_string()),
                    _ => None,
                }).map_err(|e| fail(500, "InternalError", &e))?;
                if let Some(out) = stored {
                    return Ok((200, obj::view_text(to, &out)));
                }
                // Changed while we worked: again, from the new version.
            }
            Err(modified(res, n))
        }
        _ => to_view(act_core(st, &r2, core, ns, name, sub, prefix)),
    }
}

/// An apply of what is not there: made, the way of every create (admission included), by who may
/// create it. None if it was made meanwhile. `res`: the kind asked, `core`: the one it is stored as.
fn apply_new(st: &Store, res: &Res, core: &Res, ns: &str, n: &str, mut made: Value, dry: bool) -> Result<Option<O>, Fail> {
    may_create(&st.lock(), res, ns, n)?;
    made["metadata"]["name"] = json!(n);
    if res.namespaced && made["metadata"]["namespace"].is_null() {
        made["metadata"]["namespace"] = json!(ns);
    }
    match create_shared(st, core, ns, made, dry).map_err(|e| fail(500, "InternalError", &e))? {
        Ok(o) => Ok(Some(o)),
        Err(e) if e.0 == 409 => Ok(None),
        Err(e) => Err(e),
    }
}

/// The object changed while it was being written, too often to go on.
fn modified(res: &Res, n: &str) -> Fail {
    fail(409, "Conflict", &format!("Operation cannot be fulfilled on {} \"{n}\": the object has been modified; please apply your changes to the latest version and try again", res.name))
}

/// What a client believes it has with a NetworkPolicy and has not, in the words of the answer's
/// Warning: rules kib keeps and nothing here applies.
fn not_enforced(g: &Inner) -> Option<String> {
    // A node that cannot apply policies says so. By their text: a cluster may have very many
    // nodes, and this is under the store's lock.
    let said = format!("\"{}\":\"{}\"", obj::POLICY_ANNOTATION, obj::NOT_ENFORCED);
    let (mut n, mut all) = (0, 0);
    for (_, node) in g.list("nodes//") {
        all += 1;
        n += node.raw.contains(&said) as usize;
    }
    (n > 0).then(|| format!("NetworkPolicy is not enforced on {n} of {all} nodes, those with the annotation {}={}: why is in their logs", obj::POLICY_ANNOTATION, obj::NOT_ENFORCED))
}

/// Whether a node (none: anyone else) may delete or evict what is stored under this key.
fn may_delete(g: &Inner, node: Option<&str>, res: &Res, k: &str) -> Result<(), Fail> {
    let Some(node) = node else { return Ok(()) };
    let Some(cur) = g.value(k) else { return Ok(()) }; // not found, said below
    crate::nodeauth::delete(node, res.store(), &cur).map_err(|e| not_its_own(res, obj::split_key(k).1, e))
}

/// An update through admission, and made ready to store again if something there may have changed it.
#[allow(clippy::too_many_arguments)]
fn admit_update(st: &Store, res: &Res, sub: &str, ns: &str, n: &str, new: &mut Value, cur: &Value, dry: bool) -> Result<(), Fail> {
    crate::admission::run(st, res, sub, "UPDATE", ns, n, Some(new), Some(cur), dry).map_err(|(code, msg)| fail(code, crate::admission::reason_of(code), &msg))?;
    if crate::admission::concerns(st, res, sub, "UPDATE") {
        *new = prepared(res, cur, new.take(), sub, n)?;
    }
    Ok(())
}

/// What is done to a pod by the creation of an object that is not kept (a Binding, an Eviction),
/// through admission: `b`, as sent, may leave out its kind and name.
#[allow(clippy::too_many_arguments)]
fn admit_action(st: &Store, res: &Res, sub: &str, ns: &str, n: &str, (gv, kind): (&str, &str), b: &mut Value, dry: bool) -> Result<(), Fail> {
    if !b.is_object() {
        *b = json!({});
    }
    b["kind"] = json!(kind);
    if b["apiVersion"].is_null() {
        b["apiVersion"] = json!(gv);
    }
    b["metadata"]["name"] = json!(n);
    b["metadata"]["namespace"] = json!(ns);
    crate::admission::run(st, res, sub, "CREATE", ns, n, Some(b), None, dry).map_err(|(code, msg)| fail(code, crate::admission::reason_of(code), &msg))
}

fn act_core(st: &Store, r: &Req, res: &Res, ns: &str, name: Option<&str>, sub: &str, prefix: &str) -> Result<(u16, String), Fail> {
    act_core_answer(st, r, res, ns, name, sub, prefix).map(Answer::into_text)
}

fn act_core_answer(st: &Store, r: &Req, res: &Res, ns: &str, name: Option<&str>, sub: &str, prefix: &str) -> Result<Answer, Fail> {
    let n = match (r.method.as_str(), name) {
        ("GET", None) => return list_answer(st, r, res, prefix),
        ("POST", None) => {
            let b = body_of(r)?;
            let made = create_shared(st, res, ns, b, r.dry()).map_err(|e| fail(500, "InternalError", &e))??;
            return Ok(Answer::Obj(201, made));
        }
        ("DELETE", None) => {
            let f = Filter::of(r, None)?;
            let opts = DelOpts::of(r);
            // Each object through DELETE admission, as one by one: those refused stay.
            let found: Vec<(String, Value)> = st.lock().list(prefix).filter(|(k, o)| f.matches(k, o)).map(|(k, o)| (k.to_string(), o.value())).collect();
            let keys: Vec<String> = found.into_iter().filter(|(_, v)| {
                let (ons, on) = (s(&v["metadata"]["namespace"]).to_string(), s(&v["metadata"]["name"]).to_string());
                crate::admission::run(st, res, "", "DELETE", &ons, &on, None, Some(v), opts.dry).is_ok()
            }).map(|(k, _)| k).collect();
            let out = st.write(|g| keys.iter().filter_map(|k| delete(g, res, k, &opts).ok()).collect::<Vec<Value>>()).map_err(|e| fail(500, "InternalError", &e))?;
            return Ok(Answer::Text(200, json!({"kind": format!("{}List", res.kind), "apiVersion": res.gv(), "metadata": {}, "items": out}).to_string()));
        }
        (m, None) => return Err(fail(405, "MethodNotAllowed", &format!("{m} is not allowed on a collection"))),
        (_, Some(n)) => n,
    };
    if r.method == "GET" {
        if sub == "scale" && res.scale {
            let cur = obj::with_key(res.store(), ns, n, |k| st.get(k)).ok_or_else(|| not_found(res, n))?;
            return Ok(Answer::Text(200, scale(&cur.value()).to_string()));
        }
        if matches!(sub, "" | "status" | "approval" | "ephemeralcontainers" | "resize" | "finalize") {
            let (cur, rv) = obj::with_key(res.store(), ns, n, |k| {
                let g = st.lock();
                Ok((g.get(k).cloned().ok_or_else(|| not_found(res, n))?, g.rv))
            })?;
            st.sync(rv).map_err(|e| fail(500, "InternalError", &e))?;
            if r.table {
                return Ok(Answer::Text(200, table(res, &[cur.value()], rv, r.q("includeObject")).to_string()));
            }
            return Ok(Answer::Obj(200, cur));
        }
    }
    let k = key(res.store(), ns, n);
    match (r.method.as_str(), sub) {
        ("DELETE", "") => {
            let opts = DelOpts::of(r);
            if let Some(cur) = st.get(&k).map(|o| o.value()) {
                crate::admission::run(st, res, "", "DELETE", ns, n, None, Some(&cur), opts.dry)
                    .map_err(|(code, msg)| fail(code, crate::admission::reason_of(code), &msg))?;
            }
            let node = who_node();
            let out = st.write(|g| {
                may_delete(g, node.as_deref(), res, &k)?;
                delete(g, res, &k, &opts)
            }).map_err(|e| fail(500, "InternalError", &e))??;
            Ok(Answer::Text(200, out.to_string()))
        }
        ("POST", "binding") if res.store() == "pods" => {
            let target = |b: &Value| Some(s_owned(&b["target"]["name"])).filter(|t| !t.is_empty()).ok_or_else(|| fail(422, "Invalid", "target.name: Required value"));
            let mut b = body_of(r)?;
            target(&b)?;
            admit_action(st, res, sub, ns, n, ("v1", "Binding"), &mut b, r.dry())?;
            let target = target(&b)?;
            if r.dry() {
                bindable(&st.lock(), &k)?;
            } else {
                st.write(|g| bind(g, &k, &target)).map_err(|e| fail(500, "InternalError", &e))??;
                debug!("pod {k} bound to node {target} by a binding");
            }
            Ok(Answer::Text(201, success(json!({"name": n, "kind": "pods"}))))
        }
        ("POST", "eviction") if res.store() == "pods" => {
            let mut b = body_of(r)?;
            let dry = r.dry() || b["deleteOptions"]["dryRun"].as_array().is_some_and(|a| !a.is_empty());
            admit_action(st, res, sub, ns, n, ("policy/v1", "Eviction"), &mut b, dry)?;
            let (d, pre) = (&b["deleteOptions"], &b["deleteOptions"]["preconditions"]);
            let opts = DelOpts { grace: d["gracePeriodSeconds"].as_i64(), orphan: false, uid: pre["uid"].as_str().map(String::from), rv: pre["resourceVersion"].as_str().map(String::from), dry };
            let node = who_node();
            st.write(|g| {
                may_delete(g, node.as_deref(), res, &k)?;
                evict(g, res, &k, ns, n, &opts)
            }).map_err(|e| fail(500, "InternalError", &e))??;
            Ok(Answer::Text(201, success(json!({"name": n, "kind": "pods"}))))
        }
        ("PUT" | "PATCH", "" | "status" | "scale" | "ephemeralcontainers" | "resize" | "approval" | "finalize") if (sub != "scale" || res.scale) && (!matches!(sub, "ephemeralcontainers" | "resize") || res.store() == "pods")
            && (sub != "approval" || res.store() == "certificatesigningrequests") && (sub != "finalize" || res.store() == "namespaces") => {
            if sub == "status" && !res.status {
                return Err(not_found_path());
            }
            let b = body_of(r)?;
            let apply = r.ctype.contains("apply-patch");
            // A dry run goes all the way of the write it tries, and stops where it would be stored.
            let dry = r.dry();
            // A node's status update, the commonest write of all: the patch is merged into
            // the stored status alone, and the rest of the object's text stays as it is.
            let status_only = b.as_object().map_or(false, |m| m.keys().all(|k| matches!(k.as_str(), "status" | "apiVersion" | "kind")));
            // Not those with rules of their own (who approves a certificate, a custom resource's
            // schema), nor those admission has something to say of.
            let plain = res.custom.is_none() && res.store() != "certificatesigningrequests" && !(res.store() == "persistentvolumeclaims" && who_node().is_some());
            if sub == "status" && r.ctype.contains("merge-patch") && !r.ctype.contains("strategic") && b["status"].is_object() && status_only && plain && !dry
                && !crate::admission::concerns(st, res, sub, "UPDATE") {
                for _ in 0..8 {
                    let Some(cur_o) = st.get(&k) else { break };
                    let Some(at) = cur_o.places() else { break };
                    if let Some(node) = who_node().filter(|_| res.store() == "pods") {
                        // Its labels stay as they are, so all there is to ask is whose pod it is.
                        let cur = json!({"spec": {"nodeName": cur_o.node}});
                        crate::nodeauth::update(&node, res.store(), sub, &cur, &cur).map_err(|e| not_its_own(res, n, e))?;
                    }
                    let mut status = cur_o.status_at(&at);
                    if !obj::merge_changed(&mut status, &b["status"]) {
                        return Ok(Answer::Obj(200, cur_o));
                    }
                    let ready = cur_o.with_status(&at, &status);
                    let stored = st.write(|g| match g.get(&k) {
                        Some(now) if crate::store::same(now, &cur_o) => Some(g.put_ready(&k, ready).0),
                        _ => None,
                    }).map_err(|e| fail(500, "InternalError", &e))?;
                    if let Some(o) = stored {
                        return Ok(Answer::Obj(200, o));
                    }
                }
            }
            let admit = |new: &mut Value, cur: &Value| -> Result<(), Fail> {
                if sub != "scale" {
                    return admit_update(st, res, sub, ns, n, new, cur, dry);
                }
                // Of a scale, the Scale is asked about, and what is left of it is done.
                let mut asked = scale(new);
                crate::admission::run(st, res, sub, "UPDATE", ns, n, Some(&mut asked), Some(&scale(cur)), dry)
                    .map_err(|(code, msg)| fail(code, crate::admission::reason_of(code), &msg))?;
                new["spec"]["replicas"] = json!(replicas_asked(&asked)?);
                Ok(())
            };
            let answer = |o: O| if sub == "scale" { Answer::Text(200, scale(&o.value()).to_string()) } else { Answer::Obj(200, o) };
            // A Service takes addresses from what is stored: given to it under the lock.
            let service = res.store() == "services" && sub.is_empty();
            for _ in 0..8 {
                let Some(cur_o) = st.get(&k) else { break };
                let cur = cur_o.value();
                let mut new = change(res, &cur, &b, r, sub, n)?;
                if new == cur {
                    return Ok(answer(cur_o));
                }
                if removes(res, &new) {
                    break;
                }
                if sub.is_empty() {
                    rbac_write(st, res, ns, &new)?;
                }
                admit(&mut new, &cur)?;
                if dry {
                    let new = if service { allocated(&st.lock(), res, new)? } else { new };
                    return Ok(Answer::Text(200, if sub == "scale" { scale(&new).to_string() } else { new.to_string() }));
                }
                let stored = if service {
                    st.write(|g| match g.get(&k) {
                        Some(now) if crate::store::same(now, &cur_o) => {
                            let new = allocated(g, res, new)?;
                            Ok(Some(if new == cur { cur_o.clone() } else { g.put(&k, new).0 }))
                        }
                        _ => Ok(None),
                    }).map_err(|e| fail(500, "InternalError", &e))??
                } else {
                    let ready = crate::store::ready(&k, new);
                    st.write(|g| match g.get(&k) {
                        Some(now) if crate::store::same(now, &cur_o) => Some(g.put_ready(&k, ready).0),
                        _ => None,
                    }).map_err(|e| fail(500, "InternalError", &e))?
                };
                if let Some(o) = stored {
                    return Ok(answer(o));
                }
                // Changed while we worked: again, from the new version.
            }
            // An apply that creates goes the way of every create (admission included).
            if apply && sub.is_empty() && st.get(&k).is_none() {
                if let Some(o) = apply_new(st, res, res, ns, n, b.clone(), dry)? {
                    return Ok(Answer::Obj(201, o));
                } // made meanwhile: applied as a change below
            }
            // One that never stays the same long enough, or goes with this write, is changed under
            // the lock: what admission says of it is asked first, of the object as it is now. What
            // admission changes in it would be lost there: the client is to try again.
            if let Some(cur) = st.get(&k).map(|o| o.value()) {
                let asked = change(res, &cur, &b, r, sub, n)?;
                if asked != cur {
                    let mut new = asked.clone();
                    admit(&mut new, &cur)?;
                    if new != asked && !removes(res, &asked) {
                        return Err(modified(res, n));
                    }
                }
            }
            let out = st.write(|g| -> Result<Answer, Fail> {
                let Some(cur) = g.value(&k) else {
                    if apply && sub.is_empty() && !dry {
                        may_create(g, res, ns, n)?;
                        let mut b = b.clone();
                        b["metadata"]["name"] = json!(n);
                        requester_admission(g, res, ns, &mut b)?;
                        rbac_write_in(g, res, ns, &b)?;
                        return create(g, res, ns, b).map(|o| Answer::Obj(200, o));
                    }
                    return Err(not_found(res, n));
                };
                let mut new = change(res, &cur, &b, r, sub, n)?;
                if sub.is_empty() {
                    rbac_write_in(g, res, ns, &new)?;
                }
                if res.store() == "services" && sub.is_empty() && new["spec"]["type"] != "ExternalName" {
                    new = allocated(g, res, new)?;
                }
                if new == cur {
                    return Ok(if sub == "scale" {
                        Answer::Text(200, scale(&cur).to_string())
                    } else if let Some(o) = g.get(&k).cloned() {
                        Answer::Obj(200, o)
                    } else {
                        Answer::Text(200, String::new())
                    });
                }
                if dry {
                    return Ok(Answer::Text(200, if sub == "scale" { scale(&new).to_string() } else { new.to_string() }));
                }
                if sub == "scale" {
                    return Ok(Answer::Text(200, scale(&save(g, res, &k, new).value()).to_string()));
                }
                Ok(Answer::Obj(200, save(g, res, &k, new)))
            }).map_err(|e| fail(500, "InternalError", &e))??;
            Ok(out)
        }
        (m, _) => Err(fail(405, "MethodNotAllowed", &format!("{m} is not allowed here"))),
    }
}

/// The object after an update or a patch of `cur` with body `b`.
fn change(res: &Res, cur: &Value, b: &Value, r: &Req, sub: &str, n: &str) -> Result<Value, Fail> {
    let new = change_of(res, cur, b, r, sub, n)?;
    if let Some(node) = who_node() {
        crate::nodeauth::update(&node, res.store(), sub, cur, &new).map_err(|e| not_its_own(res, n, e))?;
    }
    // Patches can build what no body could (JSON Patch moves and adds, step by step): an
    // object nesting deeper than a body may is refused, before it is stored or compared.
    if obj::depth(&new) > obj::MAX_DEPTH {
        return Err(fail(422, "Invalid", &format!("{} \"{n}\" is invalid: the object nests deeper than {} levels", res.kind, obj::MAX_DEPTH)));
    }
    Ok(new)
}

/// Applies a patch of the request's content type.
fn patched(doc: &mut Value, b: &Value, r: &Req) -> Result<(), Fail> {
    let ct = r.ctype.as_str();
    if ct.contains("json-patch") {
        obj::json_patch(doc, b).map_err(|e| fail(422, "Invalid", &e))?;
    } else if ct.contains("strategic-merge-patch") || ct.contains("apply-patch") {
        obj::merge(doc, b, true);
    } else if ct.contains("merge-patch") {
        obj::merge(doc, b, false);
    } else {
        crate::telemetry::unsupported("patch_type");
        return Err(fail(415, "UnsupportedMediaType", &format!("the patch type {ct} is not supported")));
    }
    Ok(())
}

fn change_of(res: &Res, cur: &Value, b: &Value, r: &Req, sub: &str, n: &str) -> Result<Value, Fail> {
    if res.custom.is_none() && FIELD_VALIDATION.with(|f| f.get()) != FieldValidation::Ignore {
        let unknown = if sub.is_empty() && b.is_object() { crate::proto::unknown_paths(b, &res.gv(), res.kind).unwrap_or_default() } else { Vec::new() };
        unknown_fields(unknown).map_err(|e| fail(400, "BadRequest", &e))?;
    }
    let patch = r.method == "PATCH";
    if sub == "scale" {
        let mut scale_obj = scale(cur);
        if patch {
            patched(&mut scale_obj, b, r)?;
        } else {
            scale_obj = b.clone();
        }
        let mut new = cur.clone();
        // Left out is 0, as the API server reads it: Go's clients do not write a zero (client-go's
        // UpdateScale to 0). A body that is no Scale at all stays refused.
        let of_scale = scale_obj["spec"].is_object() || scale_obj["metadata"]["name"].is_string();
        let wanted = match &scale_obj["spec"]["replicas"] {
            Value::Null if of_scale => Some(0),
            v => v.as_i64(),
        };
        new["spec"]["replicas"] = json!(wanted.filter(|n| *n >= 0).ok_or_else(not_replicas)?);
        return Ok(new);
    }
    // A patch changes a copy of what is stored; an update is what was sent, and copies nothing of it.
    let mut new;
    if patch {
        new = cur.clone();
        patched(&mut new, b, r)?;
    } else {
        let rv = &b["metadata"]["resourceVersion"];
        if rv.is_string() && *rv != cur["metadata"]["resourceVersion"] {
            return Err(modified(res, n));
        }
        new = b.clone();
    }
    prepared(res, cur, new, sub, n)
}

/// What an update makes of the object sent, or patched: what this way of writing does not change is
/// as it was (its status, or all but it; its uid), its generation follows its spec, and it is checked.
/// Done again of what admission changed in it, which has no more rights than the client.
fn prepared(res: &Res, cur: &Value, mut new: Value, sub: &str, n: &str) -> Result<Value, Fail> {
    if !new["metadata"].is_object() {
        return Err(fail(422, "Invalid", "metadata must be an object"));
    }
    // A pod's ephemeralcontainers and resize subresources change only their part of the spec.
    if res.store() == "pods" && matches!(sub, "ephemeralcontainers" | "resize") {
        let mut out = cur.clone();
        if sub == "ephemeralcontainers" {
            let old: Vec<Value> = cur["spec"]["ephemeralContainers"].as_array().cloned().unwrap_or_default();
            let want: Vec<Value> = new["spec"]["ephemeralContainers"].as_array().cloned().unwrap_or_default();
            for o in &old {
                match want.iter().find(|w| w["name"] == o["name"]) {
                    None => return Err(fail(422, "Invalid", &format!("Pod \"{n}\" is invalid: spec.ephemeralContainers: Forbidden: existing ephemeral containers \"{}\" may not be removed", s(&o["name"])))),
                    Some(w) if w != o => return Err(fail(422, "Invalid", &format!("Pod \"{n}\" is invalid: spec.ephemeralContainers: Forbidden: existing ephemeral containers \"{}\" may not be changed", s(&o["name"])))),
                    _ => {}
                }
            }
            let mut want = json!(want);
            for c in want.as_array_mut().into_iter().flatten() {
                for (k, v) in [("terminationMessagePath", json!("/dev/termination-log")), ("terminationMessagePolicy", json!("File")), ("imagePullPolicy", json!("IfNotPresent"))] {
                    if c[k].is_null() {
                        c[k] = v;
                    }
                }
            }
            out["spec"]["ephemeralContainers"] = want;
        } else {
            // The pod's own cgroup is made once, with the pod: said, rather than taken and dropped.
            if new["spec"]["resources"] != cur["spec"]["resources"] {
                return Err(fail(422, "Invalid", &format!("Pod \"{n}\" is invalid: spec.resources: Forbidden: kib does not resize a pod's own resources in place: make the pod again, or resize its containers")));
            }
            for c in obj::items_mut(&mut out["spec"], "containers") {
                if let Some(w) = new["spec"]["containers"].as_array().and_then(|l| l.iter().find(|w| w["name"] == c["name"])) {
                    c["resources"] = w["resources"].clone();
                    if !w["resizePolicy"].is_null() {
                        c["resizePolicy"] = w["resizePolicy"].clone();
                    }
                }
            }
        }
        // Ephemeral containers added, resources resized: a new generation of the pod.
        if out["spec"] != cur["spec"] {
            out["metadata"]["generation"] = json!(cur["metadata"]["generation"].as_i64().unwrap_or(1) + 1);
        }
        out["metadata"]["resourceVersion"] = cur["metadata"]["resourceVersion"].clone();
        return Ok(out);
    }
    if sub == "finalize" {
        // A namespace's finalize: its spec.finalizers, and nothing else.
        let mut out = cur.clone();
        out["spec"]["finalizers"] = new["spec"]["finalizers"].clone();
        if out["spec"]["finalizers"].is_null() {
            out["spec"].as_object_mut().map(|m| m.remove("finalizers"));
        }
        return Ok(out);
    }
    if sub == "approval" {
        // Approval sets the conditions (Approved, Denied), and the labels and annotations; who
        // approves must also be allowed to approve for the signer (verb approve on
        // signers/<signerName>, or <domain>/*), as kube-apiserver's CSR approval admission asks.
        let signer = s(&cur["spec"]["signerName"]).to_string();
        let approving = |v: &Value| v["status"]["conditions"].as_array().into_iter().flatten().filter(|c| matches!(c["type"].as_str(), Some("Approved" | "Denied"))).cloned().collect::<Vec<Value>>();
        if approving(&new) != approving(cur) {
            let user = who();
            let domain = signer.split_once('/').map(|(d, _)| format!("{d}/*")).unwrap_or_default();
            let g = SERVED.get();
            let may = [signer.as_str(), domain.as_str()].iter().filter(|n| !n.is_empty()).any(|n| {
                let a = crate::rbac::Attrs { verb: "approve".into(), group: "certificates.k8s.io".into(), resource: "signers".into(), name: n.to_string(), ..Default::default() };
                g.as_ref().map_or(true, |st| crate::rbac::authorize(&st.lock(), &user, &a).is_ok())
            });
            if !may {
                return Err(fail(403, "Forbidden", &format!("certificatesigningrequests.certificates.k8s.io \"{n}\" is forbidden: user not permitted to approve requests with signerName \"{signer}\"")));
            }
        }
        let mut out = cur.clone();
        out["status"]["conditions"] = new["status"]["conditions"].clone();
        for field in ["labels", "annotations"] {
            match &new["metadata"][field] {
                Value::Null => {
                    out["metadata"].as_object_mut().map(|m| m.remove(field));
                }
                v => out["metadata"][field] = v.clone(),
            }
        }
        return Ok(out);
    }
    if res.status {
        if sub == "status" && res.store() == "certificatesigningrequests" {
            // Approved and Denied are set through approval only: status keeps each as it was, in
            // place, and refuses adding or removing one (as the status strategy does).
            for t in ["Approved", "Denied"] {
                let old: Vec<Value> = cur["status"]["conditions"].as_array().into_iter().flatten().filter(|c| c["type"] == t).cloned().collect();
                let at: Vec<usize> = new["status"]["conditions"].as_array().into_iter().flatten().enumerate().filter(|(_, c)| c["type"] == t).map(|(i, _)| i).collect();
                if old.len() != at.len() {
                    return Err(fail(422, "Invalid", &format!("CertificateSigningRequest.certificates.k8s.io \"{n}\" is invalid: status.conditions: Forbidden: updates may not add a condition of type \"{t}\"")));
                }
                for (i, o) in at.into_iter().zip(old) {
                    new["status"]["conditions"][i] = o;
                }
            }
        }
        if sub == "status" {
            // Through the status subresource the status changes, and the metadata's
            // annotations (labels too, but for the apps group's kinds), as the API
            // server's status strategies allow: everything else is put back.
            let (labels, annotations) = (new["metadata"]["labels"].clone(), new["metadata"]["annotations"].clone());
            if let (Some(n), Some(c)) = (new.as_object_mut(), cur.as_object()) {
                n.retain(|k, _| k == "status" || c.contains_key(k));
                for (k, v) in c {
                    if k != "status" && n.get(k) != Some(v) {
                        n.insert(k.clone(), v.clone());
                    }
                }
            }
            let meta = &mut new["metadata"];
            for (field, v) in [("annotations", annotations), ("labels", labels)] {
                // A custom resource's status update keeps all of its metadata, as the
                // apiextensions status strategy does (prometheus-operator applies status
                // with no labels, which must not take its ServiceMonitors' away).
                if (field == "labels" && res.group == "apps") || res.custom.is_some() {
                    continue;
                }
                if v.is_null() {
                    meta.as_object_mut().map(|m| m.remove(field));
                } else {
                    meta[field] = v;
                }
            }
        } else {
            new["status"] = cur["status"].clone();
        }
    }
    obj::keep_meta(&mut new, cur);
    new["kind"] = json!(res.kind);
    new["apiVersion"] = json!(res.gv());
    if sub.is_empty() && (new["spec"].is_object() || res.custom.is_some()) && !obj::same_spec(&new, cur) {
        new["metadata"]["generation"] = json!(cur["metadata"]["generation"].as_i64().unwrap_or(1) + 1);
    }
    if sub.is_empty() {
        // What it was stored with is not held against a change of its metadata alone: a kib that
        // checks more than the one that took the object must not keep its finalizers from going.
        if let Err(e) = obj::validate(res, &new).or_else(|e| if obj::same_spec(&new, cur) { Ok(()) } else { Err(e) }) {
            return Err(fail(422, "Invalid", &format!("{} \"{n}\" is invalid: {e}", res.kind)));
        }
        crate::valid::immutable(if res.custom.is_none() { res.name } else { "" }, &new, cur).map_err(|e| fail(422, "Invalid", &format!("{} \"{n}\" is invalid: {e}", res.kind)))?;
    }
    if let Some(c) = res.custom {
        let unknown = crate::schema::apply(&c.schema, &mut new).map_err(|e| fail(422, "Invalid", &format!("{} \"{n}\" is invalid: {e}", res.kind)))?;
        unknown_fields(unknown).map_err(|e| fail(400, "BadRequest", &e))?;
        if sub.is_empty() || sub == "status" {
            crate::schema::rules(&c.schema, &new, Some(cur)).map_err(|e| fail(422, "Invalid", &format!("{} \"{n}\" is invalid: {e}", res.kind)))?;
        }
    }
    if res.store() == "secrets" {
        obj::string_data(&mut new, cur);
    }
    if matches!(res.store(), "configmaps" | "secrets") && cur["immutable"] == true {
        let fields: &[&str] = if res.store() == "configmaps" { &["data", "binaryData", "immutable"] } else { &["data", "immutable", "type"] };
        if let Some(f) = fields.iter().find(|f| new[**f] != cur[**f]) {
            return Err(fail(422, "Invalid", &format!("{} \"{n}\" is invalid: {f}: Forbidden: field is immutable when `immutable` is set", res.kind)));
        }
    }
    if res.store() == "priorityclasses" && new["value"] != cur["value"] {
        return Err(fail(422, "Invalid", &format!("PriorityClass.scheduling.k8s.io \"{n}\" is invalid: value: Forbidden: may not be changed in an update.")));
    }
    if res.store() == "services" && sub.is_empty() {
        if new["spec"]["type"] == "ExternalName" {
            // An ExternalName service has no address of its own.
            if let Some(spec) = new["spec"].as_object_mut() {
                spec.remove("clusterIP");
                spec.remove("clusterIPs");
            }
        } else if new["spec"]["clusterIP"].as_str().map_or(true, str::is_empty) && cur["spec"]["clusterIP"].as_str().map_or(false, |c| !c.is_empty()) {
            // The address stays (or that it wants none) when an update leaves it out.
            new["spec"]["clusterIP"] = cur["spec"]["clusterIP"].clone();
            new["spec"]["clusterIPs"] = cur["spec"]["clusterIPs"].clone();
        }
        // Only NodePort and LoadBalancer services keep node ports.
        if !matches!(new["spec"]["type"].as_str(), Some("NodePort" | "LoadBalancer")) {
            for p in obj::items_mut(&mut new["spec"], "ports") {
                p.as_object_mut().map(|m| m.remove("nodePort"));
            }
        }
    }
    if res.store() == "pods" && sub.is_empty() {
        // Only a few fields of a pod's spec change after it is made.
        let mut spec = cur["spec"].clone();
        for list in ["containers", "initContainers"] {
            for (i, c) in new["spec"][list].as_array().into_iter().flatten().enumerate() {
                if !spec[list][i].is_object() {
                    continue;
                }
                // The node starts the container again from it.
                if s(&c["image"]).is_empty() && !s(&spec[list][i]["image"]).is_empty() {
                    return Err(fail(422, "Invalid", &format!("Pod \"{n}\" is invalid: spec.{list}[{i}].image: Required value")));
                }
                spec[list][i]["image"] = c["image"].clone();
            }
        }
        spec["activeDeadlineSeconds"] = new["spec"]["activeDeadlineSeconds"].clone();
        if let Some(t) = new["spec"]["tolerations"].as_array() {
            spec["tolerations"] = json!(t);
        }
        if spec["activeDeadlineSeconds"].is_null() {
            spec.as_object_mut().map(|m| m.remove("activeDeadlineSeconds"));
        }
        new["spec"] = spec;
    }
    Ok(new)
}

/// Whether storing `new` removes it: deleted, and nothing holds it any more.
fn removes(res: &Res, new: &Value) -> bool {
    !new["metadata"]["deletionTimestamp"].is_null() && new["metadata"]["finalizers"].as_array().map_or(true, Vec::is_empty)
        && res.store() != "pods" && res.store() != "namespaces"
}

/// Stores a changed object; one being deleted goes once nothing holds it any more.
fn save(g: &mut Inner, res: &Res, k: &str, new: Value) -> O {
    if removes(res, &new) {
        let last = g.del(k).map(|(v, _)| v).unwrap_or(new);
        return Arc::new(Obj::new(last.to_string().into(), None));
    }
    g.put(k, new).0
}

/// Puts a pod on a node.
pub fn bind(g: &mut Inner, k: &str, node: &str) -> Result<(), Fail> {
    let mut p = bindable(g, k)?;
    bound(&mut p, node);
    g.put(k, p);
    Ok(())
}

/// The pod, if it may be put on a node: it has none and is not being deleted.
fn bindable(g: &Inner, k: &str) -> Result<Value, Fail> {
    let (_, name) = obj::split_key(k);
    let p = g.value(k).ok_or_else(|| not_found(obj::res("pods"), name))?;
    if let Some(cur) = p["spec"]["nodeName"].as_str().filter(|n| !n.is_empty()) {
        return Err(fail(409, "Conflict", &format!("pod {name} is already assigned to node \"{cur}\"")));
    }
    if !p["metadata"]["deletionTimestamp"].is_null() {
        return Err(fail(409, "Conflict", &format!("pod {name} is being deleted")));
    }
    Ok(p)
}

/// A pod as it is once on `node`: its nodeName, and PodScheduled true.
pub fn bound(p: &mut Value, node: &str) {
    bound_at(p, node, &util::now());
}

/// Like `bound`, reusing a caller-formatted timestamp across a scheduling batch.
pub fn bound_at(p: &mut Value, node: &str, now: &str) {
    p["spec"]["nodeName"] = json!(node);
    let mut conds: Vec<Value> = p["status"]["conditions"].as_array().cloned().unwrap_or_default();
    conds.retain(|c| c["type"] != "PodScheduled");
    conds.push(json!({"type": "PodScheduled", "status": "True", "lastProbeTime": null, "lastTransitionTime": now}));
    p["status"]["conditions"] = json!(conds);
}

/// A free address of the service network, or a node port.
fn allocate(g: &Inner, field: &str) -> Option<Value> {
    if field == "clusterIP" {
        // The addresses taken: each read from its service's text alone, and looked up, not
        // searched for, as every address before the free one is tried (the lock is held).
        let taken: std::collections::HashSet<std::borrow::Cow<str>> = g.list("services/").filter_map(|(_, o)| match obj::pluck(&o.raw, ["spec.clusterIP"].into_iter()).pop() {
            Some(obj::Leaf::Str(ip)) => Some(ip),
            _ => None,
        }).collect();
        let base = &net().services;
        return (10..65535u32).map(|i| format!("{base}.{}.{}", i >> 8, i & 255)).find(|ip| !taken.contains(ip.as_str()) && !ip.ends_with(".0") && !ip.ends_with(".255")).map(Value::String);
    }
    let used: Vec<Value> = g.list("services/").map(|(_, o)| o.value()).collect();
    let taken: Vec<u64> = used.iter().flat_map(|v| v["spec"]["ports"].as_array().into_iter().flatten()).filter_map(|p| p["nodePort"].as_u64()).collect();
    let start = 30000 + (util::random(2).iter().fold(0u64, |a, b| a * 256 + *b as u64) % 2768);
    (0..2768).map(|i| 30000 + (start - 30000 + i) % 2768).find(|p| !taken.contains(p)).map(|p| json!(p))
}

/// The next free /24 of the pod network for a new node.
fn pod_cidr(g: &Inner) -> Option<String> {
    // Read straight from each node's text: with thousands of nodes, a parse of every one for
    // each new node would be millions. There are 256 networks; past that, none to give. A text
    // that says it twice is parsed: a node may write an annotation of that name.
    const SAYS: &str = "\"podCIDR\":\"";
    let base = &net().pods;
    let (first, last) = crate::nodeauth::range(&format!("{base}.0.0/16"))?;
    let (mut taken, mut free) = ([false; 256], 256);
    for (_, o) in g.list("nodes/") {
        let mut said = o.raw.match_indices(SAYS).map(|(i, _)| i + SAYS.len());
        let cidr = match (said.next(), said.next()) {
            (Some(i), None) => o.raw[i..].split('"').next().and_then(crate::nodeauth::range),
            (Some(_), Some(_)) => crate::nodeauth::range(s(&o.value()["spec"]["podCIDR"])),
            _ => None,
        };
        // Every /24 it has a part of: a node may have given itself more than one, or less.
        let Some((from, to)) = cidr.filter(|(from, to)| *from <= last && *to >= first) else { continue };
        for t in &mut taken[((from.max(first) - first) >> 8) as usize..=((to.min(last) - first) >> 8) as usize] {
            free -= usize::from(!*t);
            *t = true;
        }
        if free == 0 {
            return None;
        }
    }
    taken.iter().position(|t| !t).map(|i| format!("{base}.{i}.0/24"))
}

/// Prepares controller-created pods outside the store write lock using one shared `Around` snapshot.
/// Returns `None` when the cluster has ResourceQuotas or PodSecurity labels so the caller falls back
/// to `create` under the write lock.
pub fn prepare_controller_pods<T: Send>(
    st: &Store,
    ns: &str,
    pods: Vec<Value>,
    extract: impl Fn(&Value) -> T + Sync,
) -> Option<Result<Vec<(String, crate::store::Ready, T)>, Fail>> {
    if pods.is_empty() {
        return Some(Ok(Vec::new()));
    }
    if st.any("resourcequotas") || st.has_podsec() {
        return None;
    }
    let res = obj::res("pods");
    let around = {
        let g = st.lock();
        Around::of(&g, res, ns, &pods[0])
    };
    let one = |pod: Value| -> Result<(String, crate::store::Ready, T), Fail> {
        let (key, ns, mut o) = prepare(res, ns, pod)?;
        builtin_admission(&around, res, &ns, &mut o)?;
        let extra = extract(&o);
        let ready = crate::store::ready(&key, o);
        Ok((key, ready, extra))
    };
    let mut it = pods.into_iter();
    let first = match one(it.next().expect("non-empty")) {
        Ok(x) => x,
        Err(e) => return Some(Err(e)),
    };
    let rest: Vec<Value> = it.collect();
    if rest.is_empty() {
        return Some(Ok(vec![first]));
    }
    let prepared = crate::util::par_map_into(rest, one);
    let mut out = Vec::with_capacity(1 + prepared.len());
    out.push(first);
    for r in prepared {
        match r {
            Ok(x) => out.push(x),
            Err(e) => return Some(Err(e)),
        }
    }
    Some(Ok(out))
}

/// Stores one pod already prepared by `prepare_controller_pods`.
pub fn put_prepared_pod(g: &mut Inner, ns: &str, key: &str, ready: crate::store::Ready) -> Result<(O, u64), Fail> {
    check_new(g, obj::res("pods"), key, ns)?;
    Ok(g.put_ready(key, ready))
}

/// Checks whether a pod deletion can be prepared outside the store write lock (graceful or with
/// finalizers, no preconditions/orphan/dry-run): returns `(ready, node_to_verify, updated_value)`.
pub fn prepare_graceful_pod_delete(old: &Obj, key: &str, known_node: bool, opts: &DelOpts, now_unix: i64) -> Option<(crate::store::Ready, Option<String>, Value)> {
    if opts.dry || opts.orphan || opts.uid.is_some() || opts.rv.is_some() {
        return None;
    }
    let mut cur = old.value();
    let meta = &cur["metadata"];
    if !meta["deletionTimestamp"].is_null() {
        return None;
    }
    let finalizers = meta["finalizers"].as_array().map_or(false, |f| !f.is_empty());
    let node = s(&cur["spec"]["nodeName"]).to_string();
    let phase = s(&cur["status"]["phase"]);
    let grace = opts.grace.unwrap_or_else(|| cur["spec"]["terminationGracePeriodSeconds"].as_i64().unwrap_or(30));
    let graceful = !node.is_empty() && !matches!(phase, "Succeeded" | "Failed") && grace > 0 && known_node;
    if !(finalizers || graceful) {
        return None;
    }
    let grace = if graceful { grace } else { 0 };
    cur["metadata"]["deletionTimestamp"] = json!(util::stamp(now_unix + grace));
    cur["metadata"]["deletionGracePeriodSeconds"] = json!(grace);
    cur["metadata"]["generation"] = json!(cur["metadata"]["generation"].as_i64().unwrap_or(1) + 1);
    let (ready, cur) = crate::store::ready_with_value(key, cur);
    Some((ready, graceful.then_some(node), cur))
}

/// Whether `node` exists in `g` (exposed for batched controller pod deletion checks).
pub fn has_node(g: &Inner, node: &str) -> bool {
    node_known(g, node)
}

/// Store a new object, with the checks and defaults of the API server. Controllers use it too.
pub fn create(g: &mut Inner, res: &Res, ns: &str, o: Value) -> Result<O, Fail> {
    let (k, ns, mut o) = prepare(res, ns, o)?;
    // What controllers make goes through the same built-in admission (a pod's token volume).
    builtin_admission(&Around::of(g, res, &ns, &o), res, &ns, &mut o)?;
    crate::podsec::admit_made(g, res, &ns, &o).map_err(|(code, msg)| fail(code, crate::admission::reason_of(code), &msg))?;
    finish(g, res, &k, &ns, o)
}

/// An Event a controller makes, ready to be stored: its checks, its defaults and its text need
/// nothing of what is stored, and are done before the store's lock is taken.
pub struct NewEvent {
    key: String,
    ns: String,
    ready: crate::store::Ready,
}

#[cfg(test)]
pub fn new_event(ns: &str, event: Value) -> Result<NewEvent, Fail> {
    let (key, ns, o) = prepare(obj::res("events"), ns, event)?;
    let ready = crate::store::ready(&key, o);
    Ok(NewEvent { key, ns, ready })
}

/// Builds a scheduler Event directly as canonical JSON without intermediate `Value` trees,
/// schema walks, or per-event clock syscalls (same fields and key order as `new_event`).
#[allow(clippy::too_many_arguments)]
pub fn new_scheduler_event(
    ns: &str,
    pod_name: &str,
    pod_uid: &str,
    warning: bool,
    reason: &str,
    message: &str,
    now: &str,
    now_micro: &str,
) -> NewEvent {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let push_str = |out: &mut String, s: &str| {
        if s.bytes().all(|b| b >= 0x20 && b != b'"' && b != b'\\') {
            out.push('"');
            out.push_str(s);
            out.push('"');
        } else {
            out.push_str(&serde_json::to_string(s).unwrap_or_else(|_| "\"\"".into()));
        }
    };
    let mut rand = [0u8; 24];
    util::random_into(&mut rand);
    // 16 hex chars from rand[0..8] for event name suffix.
    let mut sfx = [0u8; 16];
    for (i, &b) in rand[..8].iter().enumerate() {
        sfx[i * 2] = HEX[(b >> 4) as usize];
        sfx[i * 2 + 1] = HEX[(b & 0xf) as usize];
    }
    let sfx = unsafe { std::str::from_utf8_unchecked(&sfx) };
    // UUID v4-style from rand[8..24] (matches util::uid).
    let mut uid = [0u8; 36];
    let mut p = 0;
    for (i, &b) in rand[8..24].iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            uid[p] = b'-';
            p += 1;
        }
        uid[p] = HEX[(b >> 4) as usize];
        uid[p + 1] = HEX[(b & 0xf) as usize];
        p += 2;
    }
    let uid = unsafe { std::str::from_utf8_unchecked(&uid) };
    let ns_eff = if ns.is_empty() { "default" } else { ns };
    let mut ev_name = String::with_capacity(pod_name.len() + 17);
    ev_name.push_str(pod_name);
    ev_name.push('.');
    ev_name.push_str(sfx);
    let key = key("events", ns_eff, &ev_name);
    let mark = crate::store::rv_placeholder();
    let mut raw = String::with_capacity(512 + message.len());
    raw.push_str("{\"action\":\"");
    raw.push_str(if warning { "Scheduling" } else { "Binding" });
    raw.push_str("\",\"apiVersion\":\"v1\",\"count\":1,\"eventTime\":");
    push_str(&mut raw, now_micro);
    raw.push_str(",\"firstTimestamp\":");
    push_str(&mut raw, now);
    raw.push_str(",\"involvedObject\":{\"apiVersion\":\"v1\",\"kind\":\"Pod\",\"name\":");
    push_str(&mut raw, pod_name);
    raw.push_str(",\"namespace\":");
    push_str(&mut raw, ns_eff);
    raw.push_str(",\"uid\":");
    push_str(&mut raw, pod_uid);
    raw.push_str("},\"kind\":\"Event\",\"lastTimestamp\":");
    push_str(&mut raw, now);
    raw.push_str(",\"message\":");
    push_str(&mut raw, message);
    raw.push_str(",\"metadata\":{\"creationTimestamp\":");
    push_str(&mut raw, now);
    raw.push_str(",\"name\":");
    push_str(&mut raw, &ev_name);
    raw.push_str(",\"namespace\":");
    push_str(&mut raw, ns_eff);
    raw.push_str(",\"resourceVersion\":");
    let rv_start = raw.len();
    raw.push_str(mark);
    let rv_end = raw.len();
    raw.push_str(",\"uid\":\"");
    raw.push_str(uid);
    raw.push_str("\"},\"reason\":");
    push_str(&mut raw, reason);
    raw.push_str(",\"reportingComponent\":\"default-scheduler\",\"reportingInstance\":\"default-scheduler-kib\",\"source\":{\"component\":\"default-scheduler\"},\"type\":\"");
    raw.push_str(if warning { "Warning" } else { "Normal" });
    raw.push_str("\"}");
    let ready = crate::store::ready_raw(raw, Some(rv_start..rv_end), None);
    NewEvent { key, ns: ns_eff.to_string(), ready }
}

/// Stores it, unless its namespace is gone. Not for a namespace with quotas, which may count its
/// Events: `create` looks at them.
pub fn put_event(g: &mut Inner, e: NewEvent) -> Result<(), Fail> {
    check_new(g, obj::res("events"), &e.key, &e.ns)?;
    g.put_ready(&e.key, e.ready);
    Ok(())
}

/// The Priority admission plugin: a pod's priority (and preemption policy) from its
/// PriorityClass, the global default one when it names none; the two system classes built in.
fn priority_admission(classes: &[O], o: &mut Value) -> Result<(), Fail> {
    let name = s_owned(&o["spec"]["priorityClassName"]);
    let pod = s_owned(&o["metadata"]["name"]);
    let class = match name.as_str() {
        "system-node-critical" => Some(json!({"value": 2000001000})),
        "system-cluster-critical" => Some(json!({"value": 2000000000})),
        "" => classes.iter().map(|c| c.tree().clone()).find(|c| c["globalDefault"] == true),
        n => Some(classes.first().map(|c| c.tree().clone()).ok_or_else(|| fail(403, "Forbidden", &format!("pods \"{pod}\" is forbidden: no PriorityClass with name {n} was found")))?),
    };
    if let Some(c) = class {
        let value = c["value"].as_i64().unwrap_or(0);
        o["spec"]["priority"] = json!(value);
        if let Some(pc) = c["metadata"]["name"].as_str().filter(|_| name.is_empty()) {
            o["spec"]["priorityClassName"] = json!(pc);
        }
        if let Some(pp) = c["preemptionPolicy"].as_str() {
            o["spec"]["preemptionPolicy"] = json!(pp);
        }
    }
    Ok(())
}

/// The class of a claim that says none.
pub fn default_class(g: &Inner) -> Option<Value> {
    let all: Vec<Value> = g.list("storageclasses/").map(|(_, o)| o.value()).collect();
    obj::default_class(&all).cloned()
}

/// What the API server's own admission plugins look at beside the object: taken from the store at
/// once, as references, for the work to be done without its lock.
#[derive(Default)]
struct Around {
    account: Option<O>,
    runtime_class: Option<O>,
    /// The priority class the pod names; all of them when it names none.
    priority: Vec<O>,
    limits: Vec<O>,
    storage_class: Option<Value>,
}

impl Around {
    fn of(g: &Inner, res: &Res, ns: &str, o: &Value) -> Around {
        let mut a = Around::default();
        let all = |prefix: &str| -> Vec<O> { g.list(prefix).map(|(_, x)| x.clone()).collect() };
        if res.store() == "pods" {
            let spec = &o["spec"];
            a.account = obj::with_key("serviceaccounts", ns, account_of(spec), |k| g.get(k).cloned());
            a.runtime_class = spec["runtimeClassName"].as_str().filter(|c| !c.is_empty()).and_then(|c| obj::with_key("runtimeclasses", "", c, |k| g.get(k).cloned()));
            if g.any("priorityclasses") {
                a.priority = match s(&spec["priorityClassName"]) {
                    "" => all("priorityclasses/"),
                    named => obj::with_key("priorityclasses", "", named, |k| g.get(k).cloned()).into_iter().collect(),
                };
            }
        }
        if (res.store() == "pods" || res.store() == "persistentvolumeclaims") && g.any("limitranges") {
            a.limits = all(&format!("limitranges/{ns}/"));
        }
        if res.store() == "persistentvolumeclaims" && obj::class_of(o).is_none() {
            a.storage_class = default_class(g);
        }
        a
    }
}

/// The API server's own admission plugins: ServiceAccount, RuntimeClass, LimitRanger, DefaultStorageClass.
fn builtin_admission(a: &Around, res: &Res, ns: &str, o: &mut Value) -> Result<(), Fail> {
    if res.store() == "pods" {
        service_account_admission(a.account.as_ref(), ns, o)?;
        runtime_class_admission(a.runtime_class.as_ref(), o)?;
        priority_admission(&a.priority, o)?;
    }
    if res.store() == "pods" || res.store() == "persistentvolumeclaims" {
        limit_range_admission(&a.limits, res, o)?;
    }
    // DefaultStorageClass: a claim that says no class is of the default one, if there is one.
    if res.store() == "persistentvolumeclaims" && obj::class_of(o).is_none() {
        if let Some(c) = &a.storage_class {
            o["spec"]["storageClassName"] = c["metadata"]["name"].clone();
        }
    }
    // CertificateSubjectRestriction: no request for a certificate that may do all.
    if res.store() == "certificatesigningrequests" {
        let signer = s(&o["spec"]["signerName"]);
        if let Some(why) = crate::pki::requested(&o["spec"]).and_then(|(cn, orgs)| crate::pki::never_signed(signer, &cn, &orgs)) {
            return Err(fail(403, "Forbidden", &format!("certificatesigningrequests.certificates.k8s.io \"{}\" is forbidden: {why}", s(&o["metadata"]["name"]))));
        }
    }
    // StorageObjectInUseProtection: a claim stays while a pod uses it, a volume while it is bound.
    if let Some(f) = match res.store() { "persistentvolumeclaims" => Some(crate::ctl::PVC_PROTECTION), "persistentvolumes" => Some(crate::ctl::PV_PROTECTION), _ => None } {
        if !o["metadata"]["finalizers"].as_array().is_some_and(|l| l.iter().any(|x| x == f)) {
            if !o["metadata"]["finalizers"].is_array() {
                o["metadata"]["finalizers"] = json!([]);
            }
            if let Some(l) = o["metadata"]["finalizers"].as_array_mut() {
                l.push(json!(f));
            }
        }
    }
    Ok(())
}

/// The rest of a creation, under the lock.
fn finish(g: &mut Inner, res: &Res, k: &str, ns: &str, o: Value) -> Result<O, Fail> {
    let o = checked(g, res, k, ns, o)?;
    Ok(g.put(k, o).0)
}

/// A new object as it would be stored: the checks against what is, quotas, addresses.
fn checked(g: &Inner, res: &Res, k: &str, ns: &str, o: Value) -> Result<Value, Fail> {
    check_new(g, res, k, ns)?;
    if res.namespaced {
        crate::quota::admit(g, res, ns, &o).map_err(|e| fail(403, "Forbidden", &format!("{} \"{}\" is forbidden: {e}", res.name, s(&o["metadata"]["name"]))))?;
    }
    allocated(g, res, o)
}

/// `create` for the API: the object is checked, defaulted, through the admission webhooks and
/// serialized before the store's lock is taken, so requests do that work in parallel. A dry run
/// is all of it, checked against what is stored too, but for the storing.
fn create_shared(st: &Store, res: &Res, ns: &str, o: Value, dry: bool) -> Result<Result<O, Fail>, String> {
    let (k, ns, mut o) = match prepare(res, ns, o) {
        Ok(p) => p,
        Err(e) => return Ok(Err(e)),
    };
    let name = s_owned(&o["metadata"]["name"]);
    let needs_lock = matches!(res.store(), "pods" | "persistentvolumeclaims") || WHO.with(|w| !w.borrow().is_null());
    let around = if needs_lock {
        let g = st.lock();
        if let Err(e) = requester_admission(&g, res, &ns, &mut o) {
            return Ok(Err(e));
        }
        Around::of(&g, res, &ns, &o)
    } else {
        Around::default()
    };
    if let Err(e) = builtin_admission(&around, res, &ns, &mut o) {
        return Ok(Err(e));
    }
    // A request is of who sent it: the API server fills in the user, never the client. And it
    // starts unapproved: its status is the approvers' and the signer's, not the requester's.
    if res.store() == "certificatesigningrequests" {
        o["status"] = json!({});
        let u = who();
        for k in ["username", "uid", "groups", "extra"] {
            match &u[k] {
                Value::Null => drop(o["spec"].as_object_mut().map(|m| m.remove(k))),
                v => o["spec"][k] = v.clone(),
            }
        }
    }
    if let Err((code, msg)) = crate::admission::run(st, res, "", "CREATE", &ns, &name, Some(&mut o), None, dry) {
        return Ok(Err(fail(code, crate::admission::reason_of(code), &msg)));
    }
    if let Err(e) = rbac_write(st, res, &ns, &o) {
        return Ok(Err(e));
    }
    if dry {
        return Ok(checked(&st.lock(), res, &k, &ns, o).map(|o| Arc::new(Obj::new(o.to_string().into(), None))));
    }
    let quotas = res.namespaced && st.any("resourcequotas") && st.lock().list(&format!("resourcequotas/{ns}/")).next().is_some();
    if matches!(res.store(), "services" | "nodes") || quotas {
        // These take addresses from what is stored, or count against a quota: under the lock.
        return st.write(|g| finish(g, res, &k, &ns, o));
    }
    let r = crate::store::ready(&k, o);
    st.write(|g| {
        check_new(g, res, &k, &ns)?;
        Ok(g.put_ready(&k, r).0)
    })
}

/// The checks of a new object against what is stored: its namespace, and its name being free.
fn check_new(g: &Inner, res: &Res, k: &str, ns: &str) -> Result<(), Fail> {
    if res.namespaced {
        obj::with_key("namespaces", "", ns, |nk| match g.get(nk) {
            None => Err(fail(404, "NotFound", &format!("namespaces \"{ns}\" not found"))),
            Some(n) if n.raw.contains("\"deletionTimestamp\"") && !n.value()["metadata"]["deletionTimestamp"].is_null() => {
                Err(fail(403, "Forbidden", &format!("unable to create new content in namespace {ns} because it is being terminated")))
            }
            _ => Ok(()),
        })?;
    }
    if g.contains(k) {
        let (_, name) = obj::split_key(k);
        let mut f = fail(409, "AlreadyExists", &format!("{}{} \"{name}\" already exists", res.name, if res.group.is_empty() { String::new() } else { format!(".{}", res.group) }));
        f.1["details"] = json!({"name": name, "kind": res.name, "group": res.group});
        return Err(f);
    }
    Ok(())
}

/// A new object checked and defaulted, with its key and namespace; nothing stored is read.
fn prepare(res: &Res, ns: &str, mut o: Value) -> Result<(String, String, Value), Fail> {
    if !o["metadata"].is_object() {
        o["metadata"] = json!({});
    }
    if res.custom.is_none() && FIELD_VALIDATION.with(|f| f.get()) != FieldValidation::Ignore {
        let unknown = crate::proto::unknown_paths(&o, &res.gv(), res.kind).unwrap_or_default();
        unknown_fields(unknown).map_err(|e| fail(400, "BadRequest", &e))?;
    }
    // A null in metadata is an absent field, as kube-apiserver stores it.
    if let Some(m) = o["metadata"].as_object_mut() {
        m.retain(|_, v| !v.is_null());
    }
    let name = match (o["metadata"]["name"].as_str().filter(|n| !n.is_empty()), o["metadata"]["generateName"].as_str()) {
        (Some(n), _) => n.to_string(),
        (None, Some(p)) => format!("{p}{}", util::suffix()),
        _ => return Err(fail(422, "Invalid", "metadata.name: Required value: name or generateName is required")),
    };
    let label = matches!(res.store(), "namespaces" | "services");
    if res.store() == "clustertrustbundles" {
        // A bundle for a signer is named after it: the signer name, '/' as ':', then ':' and a
        // name of its own; one without a signer has no ':' at all.
        let signer = s(&o["spec"]["signerName"]);
        let ok = if signer.is_empty() {
            !name.contains(':') && obj::valid_name(&name, false)
        } else {
            name.strip_prefix(&format!("{}:", signer.replace('/', ":"))).map_or(false, |rest| !rest.is_empty() && obj::valid_name(rest, false))
        };
        if !ok {
            let why = if signer.is_empty() { "ClusterTrustBundle without signer name must not have \":\" in its name".to_string() }
                else { format!("ClusterTrustBundle for signerName {signer} must be named with prefix {}:", signer.replace('/', ":")) };
            return Err(fail(422, "Invalid", &format!("ClusterTrustBundle \"{name}\" is invalid: metadata.name: Invalid value: \"{name}\": {why}")));
        }
    } else if res.group == "rbac.authorization.k8s.io" {
        // RBAC names are path segments: anything but '/' and '%', and not '.' or '..'.
        if name.is_empty() || name == "." || name == ".." || name.contains('/') || name.contains('%') {
            return Err(fail(422, "Invalid", &format!("{} \"{name}\" is invalid: metadata.name: Invalid value: \"{name}\": may not contain '/' or '%', nor be '.' or '..'", res.kind)));
        }
    } else if res.store() == "ipaddresses" {
        if name.parse::<std::net::IpAddr>().map_or(true, |ip| ip.to_string() != name) {
            return Err(fail(422, "Invalid", &format!("IPAddress \"{name}\" is invalid: metadata.name: Invalid value: \"{name}\": must be a valid IP address in canonical form")));
        }
    } else if !obj::valid_name(&name, label) && !matches!(res.store(), "events" | "leases") {
        return Err(fail(422, "Invalid", &format!("{} \"{name}\" is invalid: metadata.name: Invalid value: a lowercase RFC 1123 {} must consist of lower case alphanumeric characters, '-' or '.'", res.kind, if label { "label" } else { "subdomain" })));
    }
    let ns = match (res.namespaced, ns, o["metadata"]["namespace"].as_str()) {
        (false, _, _) => "",
        (true, "", Some(n)) if !n.is_empty() => n,
        (true, "", _) => "default",
        (true, ns, Some(n)) if !n.is_empty() && n != ns => return Err(fail(400, "BadRequest", "the namespace of the object does not match the namespace of the request")),
        (true, ns, _) => ns,
    }.to_string();
    let k = key(res.store(), &ns, &name);
    obj::admit(res, &mut o).map_err(|e| if e.starts_with("strict decoding error") { fail(400, "BadRequest", &e) } else { fail(422, "Invalid", &format!("{} \"{name}\" is invalid: {e}", res.kind)) })?;
    o["kind"] = json!(res.kind);
    o["apiVersion"] = json!(res.gv());
    let m = &mut o["metadata"];
    for f in ["resourceVersion", "deletionTimestamp", "deletionGracePeriodSeconds", "managedFields", "selfLink"] {
        m.as_object_mut().map(|x| x.remove(f));
    }
    m["name"] = json!(name);
    if res.namespaced {
        m["namespace"] = json!(ns);
    }
    m["uid"] = json!(util::uid());
    m["creationTimestamp"] = json!(util::now());
    // A generation for what has a desired state (a spec, or a custom resource), as the API
    // server's strategies keep it; none for Events, ConfigMaps and the like.
    if o["spec"].is_object() || res.custom.is_some() {
        o["metadata"]["generation"] = json!(1);
    } else if let Some(m) = o["metadata"].as_object_mut() {
        m.remove("generation");
    }
    if res.store() == "jobs" {
        obj::job_defaults(&mut o).map_err(|e| fail(422, "Invalid", &format!("Job \"{name}\" is invalid: {e}")))?;
    }
    Ok((k, ns, o))
}

/// The address and node ports a service names itself, where they are not those it has already:
/// of the ranges services take theirs from, and no other service's. The nodes send whatever goes
/// to a service's address to its pods, so another's, or one outside, would take its traffic.
fn own_addresses(g: &Inner, o: &Value) -> Result<(), Fail> {
    let (spec, name) = (&o["spec"], s(&o["metadata"]["name"]));
    let k = key("services", s(&o["metadata"]["namespace"]), name);
    let cur = g.value(&k).map(|v| v["spec"].clone()).filter(|c| c["type"] != "ExternalName").unwrap_or_default();
    let invalid = |why: String| Err(fail(422, "Invalid", &format!("Service \"{name}\" is invalid: {why}")));
    let ip = s(&spec["clusterIP"]);
    if !ip.is_empty() && !s(&cur["clusterIP"]).is_empty() && spec["clusterIP"] != cur["clusterIP"] {
        return invalid(format!("spec.clusterIPs[0]: Invalid value: [\"{ip}\"]: may not change once set"));
    }
    if !ip.is_empty() && ip != "None" && spec["clusterIP"] != cur["clusterIP"] {
        let base = &net().services;
        let bad = |why: String| invalid(format!("spec.clusterIPs: Invalid value: [\"{ip}\"]: failed to allocate IP {ip}: {why}"));
        // As it is written: 10.96.0.012 and the like are no address.
        let within = ip.parse::<std::net::Ipv4Addr>().is_ok_and(|a| a.to_string() == ip) && ip.strip_prefix(base.as_str()).is_some_and(|r| r.starts_with('.') && r != ".0.0" && r != ".255.255");
        if !within {
            return bad(format!("the provided IP ({ip}) is not in the valid range. The range of valid IPs is {base}.0.0/16"));
        }
        if g.list("services/").any(|(other, o)| **other != *k && matches!(obj::pluck(&o.raw, ["spec.clusterIP"].into_iter()).pop(), Some(obj::Leaf::Str(x)) if x == ip)) {
            return bad("provided IP is already allocated".into());
        }
    }
    if matches!(s(&spec["type"]), "NodePort" | "LoadBalancer") {
        let ports = |spec: &Value| -> Vec<u64> { spec["ports"].as_array().into_iter().flatten().filter_map(|p| p["nodePort"].as_u64()).collect() };
        let had = ports(&cur);
        let new: Vec<(usize, u64)> = spec["ports"].as_array().into_iter().flatten().enumerate().filter_map(|(i, p)| Some((i, p["nodePort"].as_u64()?))).filter(|(_, p)| !had.contains(p)).collect();
        if !new.is_empty() {
            let taken: Vec<u64> = g.list("services/").filter(|(other, _)| ***other != *k).flat_map(|(_, o)| ports(&o.value()["spec"])).collect();
            for (i, p) in new {
                if !(30000..=32767).contains(&p) {
                    return invalid(format!("spec.ports[{i}].nodePort: Invalid value: {p}: provided port is not in the valid range. The range of valid ports is 30000-32767"));
                }
                if taken.contains(&p) {
                    return invalid(format!("spec.ports[{i}].nodePort: Invalid value: {p}: provided port is already allocated"));
                }
            }
        }
    }
    Ok(())
}

/// The addresses a new service or node takes from what is stored.
fn allocated(g: &Inner, res: &Res, mut o: Value) -> Result<Value, Fail> {
    match res.store() {
        "services" if o["spec"]["type"] != "ExternalName" => {
            own_addresses(g, &o)?;
            if o["spec"]["clusterIP"].as_str().map_or(true, |c| c.is_empty()) {
                let ip = allocate(g, "clusterIP").ok_or_else(|| fail(500, "InternalError", "the service network is full"))?;
                o["spec"]["clusterIP"] = ip.clone();
                o["spec"]["clusterIPs"] = json!([ip]);
            }
            if matches!(s(&o["spec"]["type"]), "NodePort" | "LoadBalancer") {
                let n = o["spec"]["ports"].as_array().map_or(0, Vec::len);
                for i in 0..n {
                    if o["spec"]["ports"][i]["nodePort"].is_null() {
                        let p = allocate(g, "nodePort").ok_or_else(|| fail(500, "InternalError", "no node port is free"))?;
                        o["spec"]["ports"][i]["nodePort"] = p;
                    }
                }
            }
            o["spec"]["ipFamilies"] = json!(["IPv4"]);
            o["spec"]["ipFamilyPolicy"] = json!("SingleStack");
            o["spec"]["internalTrafficPolicy"] = json!("Cluster");
        }
        "nodes" => {
            if o["spec"]["podCIDR"].as_str().map_or(true, str::is_empty) {
                if let Some(c) = pod_cidr(g) {
                    o["spec"]["podCIDR"] = json!(c);
                    o["spec"]["podCIDRs"] = json!([c]);
                }
            }
        }
        _ => {}
    }
    Ok(o)
}

fn not_replicas() -> Fail {
    fail(422, "Invalid", "spec.replicas must be a non-negative integer")
}

/// The replicas a Scale asks for, as admission left it.
fn replicas_asked(scale: &Value) -> Result<i64, Fail> {
    scale["spec"]["replicas"].as_i64().filter(|n| *n >= 0).ok_or_else(not_replicas)
}

fn scale(o: &Value) -> Value {
    let sel = obj::selector_reqs(&o["spec"]["selector"]).unwrap_or_default();
    let selector: Vec<String> = sel.iter().filter_map(|r| match r {
        obj::Req::Eq(k, v) => Some(format!("{k}={v}")),
        _ => None,
    }).collect();
    json!({"kind": "Scale", "apiVersion": "autoscaling/v1", "metadata": {"name": o["metadata"]["name"], "namespace": o["metadata"]["namespace"],
        "uid": o["metadata"]["uid"], "resourceVersion": o["metadata"]["resourceVersion"], "creationTimestamp": o["metadata"]["creationTimestamp"]},
        "spec": {"replicas": o["spec"]["replicas"].as_u64().unwrap_or(1)},
        "status": {"replicas": o["status"]["replicas"].as_u64().unwrap_or(0), "selector": selector.join(",")}})
}

/// What a watcher with filter `f` sees of one event: ADDED and DELETED when an object enters or leaves its selection.
fn seen_objs(kind: Kind, key: &str, obj: &Obj, prev: Option<&Obj>, f: &Filter) -> Option<&'static str> {
    if f.all() {
        return Some(kind.name());
    }
    let now = f.matches(key, obj);
    let before = prev.map_or(false, |p| f.matches(key, p));
    match (kind, before, now) {
        (Kind::Deleted, _, true) => Some("DELETED"),
        (Kind::Deleted, _, false) => None,
        (_, true, true) => Some(kind.name()),
        (_, false, true) => Some("ADDED"),
        (_, true, false) => Some("DELETED"),
        (_, false, false) => None,
    }
}

#[cfg(test)]
fn seen(e: &Event, f: &Filter) -> Option<&'static str> {
    seen_objs(e.kind, &e.key, &e.obj(), e.prev().as_deref(), f)
}

/// Headroom reserved at the front of a watch buffer for in-place HTTP chunk framing (`<hex>\r\n`).
const CHUNK_HEAD: usize = 18;

fn chunk_header(len: usize, buf: &mut [u8; CHUNK_HEAD]) -> usize {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    buf[CHUNK_HEAD - 1] = b'\n';
    buf[CHUNK_HEAD - 2] = b'\r';
    let mut i = CHUNK_HEAD - 2;
    let mut n = len;
    loop {
        i -= 1;
        buf[i] = HEX[n & 0xf];
        n >>= 4;
        if n == 0 {
            break;
        }
    }
    i
}

/// Writes `out[CHUNK_HEAD..]` as one HTTP chunk without copying or allocating, then resets `out`
/// to `CHUNK_HEAD` bytes.
fn flush_chunk(s: &mut dyn Write, out: &mut Vec<u8>) -> std::io::Result<()> {
    let len = out.len().saturating_sub(CHUNK_HEAD);
    if len == 0 {
        return Ok(());
    }
    let mut hdr = [0u8; CHUNK_HEAD];
    let start = chunk_header(len, &mut hdr);
    out[start..CHUNK_HEAD].copy_from_slice(&hdr[start..CHUNK_HEAD]);
    out.extend_from_slice(b"\r\n");
    let res = s.write_all(&out[start..]);
    out.truncate(CHUNK_HEAD);
    res
}

fn chunk(s: &mut dyn Write, data: &[u8]) -> std::io::Result<()> {
    if data.is_empty() {
        return Ok(());
    }
    let mut hdr = [0u8; CHUNK_HEAD];
    let start = chunk_header(data.len(), &mut hdr);
    if data.len() >= 64 << 10 {
        // Megabytes: as they are, not copied between their two ends first.
        s.write_all(&hdr[start..])?;
        s.write_all(data)?;
        return s.write_all(b"\r\n");
    }
    // One write: on a plain connection each write is a system call.
    let mut b = Vec::with_capacity(data.len() + (CHUNK_HEAD - start) + 2);
    b.extend_from_slice(&hdr[start..]);
    b.extend_from_slice(data);
    b.extend_from_slice(b"\r\n");
    s.write_all(&b)
}

/// How often a watch looks at its client and at the time, how long after sending it returns
/// its thread's free heap pages, and how far apart its bookmarks are at least.
const LOOK: Duration = Duration::from_millis(if cfg!(test) { 200 } else { 5000 });
const WATCH_REST: Duration = Duration::from_millis(if cfg!(test) { 100 } else { 500 });
const BOOKMARK: Duration = Duration::from_millis(if cfg!(test) { 300 } else { 30_000 });

/// How long a watch with nothing to send sleeps: until its next look, until it gives its buffers
/// back after a burst, or until its own time is up, whichever comes first.
fn nap(now: Instant, looked: Instant, rest_at: Option<Instant>, deadline: Option<Instant>) -> Duration {
    [Some(looked + LOOK), rest_at, deadline].into_iter().flatten().min().map_or(Duration::ZERO, |t| t.saturating_duration_since(now))
}

/// Whether a watch's client left. Nothing is due from it during a watch: anything to read says so,
/// and so does an error, told once (one that left with something unread resets the connection).
fn left(raw: &TcpStream) -> std::io::Result<bool> {
    raw.set_nonblocking(true)?;
    let got = raw.peek(&mut [0u8; 1]);
    raw.set_nonblocking(false)?;
    Ok(!matches!(got, Err(e) if e.kind() == std::io::ErrorKind::WouldBlock))
}

/// Streams changes under `prefix` as one JSON object per line until the client goes away or the timeout passes.
fn watch(s: &mut dyn Write, raw: &TcpStream, st: &Store, r: &Req, res: &Res, prefix: &str, f: &Filter) -> std::io::Result<bool> {
    let _open = crate::telemetry::watching();
    // client-go asks for protobuf; it then reads length-prefixed WatchEvents.
    let proto = r.proto && crate::proto::knows(res.kind);
    // A custom resource of several versions selected by its fields: those of the version asked,
    // matched once each object is converted, not on what is stored.
    let multi = res.custom.map_or(false, |c| !c.storage.is_empty() && (c.storage != res.version || c.versions > 1));
    let (late, early): (Vec<(String, String, bool)>, Vec<(String, String, bool)>) =
        f.fields.iter().cloned().partition(|(k, _, _)| multi && !matches!(k.as_str(), "metadata.name" | "metadata.namespace"));
    let stored_filter = Filter { labels: f.labels.clone(), fields: early };
    let matching: std::cell::RefCell<std::collections::HashSet<String>> = std::cell::RefCell::new(std::collections::HashSet::new());
    let f = &stored_filter;
    let late_ok = |v: &Value| late.iter().all(|(k, want, eq)| {
        let got = match obj::field(v, k) {
            Value::Bool(b) => b.to_string(),
            Value::Number(n) => n.to_string(),
            x => obj::s(x).to_string(),
        };
        (got == *want) == *eq
    });
    let frame = |out: &mut Vec<u8>, kind: &str, v: &Value| {
        if let Some(b) = crate::proto::encode(v) {
            crate::proto::watch_frame(kind, &b, out);
        }
    };
    // `{"type":"<kind>","object":`, what every JSON event starts with.
    let opening = |out: &mut Vec<u8>, kind: &str| {
        out.extend_from_slice(b"{\"type\":\"");
        out.extend_from_slice(kind.as_bytes());
        out.extend_from_slice(b"\",\"object\":");
    };
    let event = |out: &mut Vec<u8>, kind: &str, o: &Obj, rv: u64, cache: Option<&std::sync::OnceLock<Option<Box<[u8]>>>>| {
        if proto {
            let fresh;
            // events.k8s.io: its own view of the stored Event, not the shared encoding of the core one.
            let view = obj::view_of(res);
            let cache = if view.is_some() { None } else { cache };
            let converted = view.map(|(_, to, _)| obj::view_text(to, &o.raw));
            let text: &str = converted.as_deref().unwrap_or(&o.raw);
            let bytes = match cache {
                Some(c) => c.get_or_init(|| crate::proto::encode_raw(text, res.kind, &res.gv()).map(Into::into)).as_deref(),
                None => {
                    fresh = crate::proto::encode_raw(text, res.kind, &res.gv());
                    fresh.as_deref()
                }
            };
            if let Some(b) = bytes {
                crate::proto::watch_frame(kind, b, out);
            }
            return;
        }
        if META.with(|m| m.get()) {
            let v = o.value();
            out.extend_from_slice(json!({"type": kind, "object": partial(&v)}).to_string().as_bytes());
        } else {
            let row = |v: Value| table(res, &[v], rv, r.q("includeObject")).to_string();
            if let Some(c) = res.custom.filter(|_| multi) {
                // A custom resource watched in another version than it is stored in.
                let conv = serde_json::from_str::<Value>(&o.raw).ok()
                    .and_then(|v| crate::admission::convert(st, res.group, &c.conversion, vec![v], res.version).ok())
                    .and_then(|mut l| l.pop());
                // Selected by fields only known once converted: an object that stops matching
                // is DELETED for this watch, one that starts is ADDED.
                let mut kind = kind;
                if !late.is_empty() {
                    let id = conv.as_ref().map(|v| format!("{}/{}", obj::s(&v["metadata"]["namespace"]), obj::s(&v["metadata"]["name"]))).unwrap_or_default();
                    let now = conv.as_ref().map_or(false, |v| late_ok(v));
                    let mut seen = matching.borrow_mut();
                    let was = seen.contains(&id);
                    kind = match (kind, was, now) {
                        ("DELETED", true, _) => "DELETED",
                        ("DELETED", false, _) => return,
                        (_, false, true) => "ADDED",
                        (_, true, true) => kind,
                        (_, true, false) => "DELETED",
                        (_, false, false) => return,
                    };
                    if kind == "DELETED" {
                        seen.remove(&id);
                    } else {
                        seen.insert(id);
                    }
                }
                let text = match conv {
                    v if r.table => row(v.unwrap_or_else(|| o.value())),
                    Some(v) => v.to_string(),
                    None => o.raw.to_string(),
                };
                opening(out, kind);
                out.extend_from_slice(text.as_bytes());
                out.extend_from_slice(b"}\n");
                return;
            }
            opening(out, kind);
            if r.table {
                out.extend_from_slice(row(o.value()).as_bytes());
            } else if let Some((_, to, _)) = obj::view_of(res) {
                out.extend_from_slice(obj::view_text(to, &o.raw).as_bytes());
            } else {
                out.extend_from_slice(o.raw.as_bytes());
            }
            out.push(b'}');
        }
        out.push(b'\n');
    };
    let bookmark = |out: &mut Vec<u8>, rv: u64, end: bool| {
        let mut m = json!({"resourceVersion": rv.to_string()});
        if end {
            m["annotations"] = json!({"k8s.io/initial-events-end": "true"});
        }
        // A metadata-only watch: its bookmarks are PartialObjectMetadata too.
        let o = if META.with(|m| m.get()) {
            json!({"kind": "PartialObjectMetadata", "apiVersion": "meta.k8s.io/v1", "metadata": m})
        } else {
            json!({"kind": res.kind, "apiVersion": res.gv(), "metadata": m})
        };
        if proto {
            return frame(out, "BOOKMARK", &o);
        }
        out.extend_from_slice(json!({"type": "BOOKMARK", "object": o}).to_string().as_bytes());
        out.push(b'\n');
    };
    let view = network_view(r, res);
    let viewed = |out: &mut Vec<u8>, kind: &str, text: &str| {
        opening(out, kind);
        out.extend_from_slice(text.as_bytes());
        out.extend_from_slice(b"}\n");
    };
    let bookmarks = r.q("allowWatchBookmarks") == Some("true");
    let deadline = r.q("timeoutSeconds").and_then(|t| t.parse::<u64>().ok()).map(|t| Instant::now() + Duration::from_secs(t));
    let initial = r.q("sendInitialEvents") == Some("true");
    let sub = st.subscribe(prefix);
    let mut seen_seq = sub.seq();
    let mut seen_restore = st.restore_gen();
    let mut out = Vec::new();
    let g = st.lock();
    // From a version, or from now with the current objects first, as ADDED events: taken under
    // the lock as they are, and written (in protobuf, encoded) once it is let go, as a list's.
    let (mut cur, now): (u64, Option<Vec<O>>) = match r.q("resourceVersion").and_then(|v| v.parse::<u64>().ok()) {
        Some(v) if v > 0 && !initial => (v, None),
        _ => (g.rv, Some(g.list(prefix).filter(|(k, o)| f.matches(k, o)).map(|(_, o)| o.clone()).collect())),
    };
    drop(g);
    if let Some(now) = now {
        out.reserve(CHUNK_HEAD + now.iter().map(|o| o.raw.len() + 32).sum::<usize>() + 2);
        out.resize(CHUNK_HEAD, 0);
        for o in &now {
            match view {
                Some(pods) => crate::podview::of(&o.raw, pods).iter().for_each(|t| viewed(&mut out, "ADDED", t)),
                None => event(&mut out, "ADDED", o, cur, None),
            }
        }
        trace!("watch {prefix}: {} initial events at {cur}", now.len());
        if initial {
            bookmark(&mut out, cur, true);
        }
    }
    st.sync(cur).ok();
    let ctype = if proto { "application/vnd.kubernetes.protobuf;stream=watch" } else { "application/json" };
    write!(s, "HTTP/1.1 200 OK\r\nContent-Type: {ctype}\r\nCache-Control: no-cache, private\r\nTransfer-Encoding: chunked\r\n\r\n")?;
    flush_chunk(s, &mut out)?;
    s.flush()?;
    // The first events may be megabytes: their buffer is not kept for the life of the watch.
    out = Vec::new();
    let mut todo: Vec<(&'static str, crate::store::Stored, u64, Option<Arc<std::sync::OnceLock<Option<Box<[u8]>>>>>)> = Vec::new();
    let mut mine: Vec<Event> = Vec::new();
    let mut last_bookmark = Instant::now();
    // Events are sent at most every KIB_WATCH_BATCH_MS (default 10 ms): under load a watch then
    // writes a few large chunks instead of one per commit, each write being a system call.
    let batch = Duration::from_millis(std::env::var("KIB_WATCH_BATCH_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(10));
    let mut last_send: Option<Instant> = None;
    let mut looked = Instant::now();
    let mut rested = false;
    let mut first_pass = true;
    loop {
        // Its time is up, once it was sent what there was at its start: all up to `cur` is.
        if !first_pass && deadline.is_some_and(|d| Instant::now() >= d) {
            s.write_all(b"0\r\n\r\n")?;
            s.flush()?;
            return Ok(true);
        }
        // By this watch's own clock, not once nothing was written for a while: something always
        // is (the leader's Leases, every two seconds). All up to `cur` is sent here.
        if looked.elapsed() >= LOOK {
            looked = Instant::now();
            if bookmarks && last_bookmark.elapsed() > BOOKMARK {
                if !first_pass && cur >= sub.covered_after() {
                    let safe = st.notified_rv();
                    if sub.seq() == seen_seq && st.restore_gen() == seen_restore {
                        cur = cur.max(safe);
                    }
                }
                let mut b = Vec::new();
                bookmark(&mut b, cur, false);
                chunk(s, &b)?;
                s.flush()?;
                last_bookmark = Instant::now();
            }
            if left(raw)? {
                return Ok(false);
            }
        }
        // Nothing sent for a while: drop any burst buffer and return this thread's free heap pages.
        if !rested && last_send.map_or(true, |t| t.elapsed() >= WATCH_REST) {
            rested = true;
            out = Vec::new();
            todo = Vec::new();
            mine = Vec::new();
            crate::client::rest();
        }
        if let Some(t) = last_send {
            let since = t.elapsed();
            if since < batch {
                std::thread::sleep(batch - since);
            }
        }
        let mut need_read = first_pass || cur < sub.covered_after() || sub.seq() != seen_seq || st.restore_gen() != seen_restore;
        if !need_read {
            // Every commit up to `safe` has already notified matching channels; if ours did not
            // move, nothing under `prefix` changed in `(cur, safe]`.
            let safe = st.notified_rv();
            if sub.seq() == seen_seq && st.restore_gen() == seen_restore {
                cur = cur.max(safe);
            } else {
                need_read = true;
            }
        }
        if !need_read {
            let now = Instant::now();
            let rest = nap(now, looked, (!rested).then(|| last_send.map_or(now, |t| t + WATCH_REST)), deadline);
            if rest.is_zero() {
                continue;
            }
            sub.wait_timeout(seen_seq, rest);
            if sub.seq() == seen_seq && st.restore_gen() == seen_restore {
                let safe = st.notified_rv();
                if sub.seq() == seen_seq && st.restore_gen() == seen_restore {
                    cur = cur.max(safe);
                }
                continue;
            }
        }
        first_pass = false;
        seen_seq = sub.seq();
        seen_restore = st.restore_gen();
        let g = st.lock();
        let durable = g.durable();
        if durable <= cur {
            drop(g);
            continue;
        }
        let Some(events) = g.since_until(cur, durable) else {
            drop(g);
            debug!("watch {prefix}: resource version {cur} too old, the client must list again");
            let mut e = fail(410, "Expired", &format!("too old resource version: {cur}")).1;
            if proto {
                e["kind"] = json!("Status");
                e["apiVersion"] = json!("v1");
                let mut b = Vec::new();
                frame(&mut b, "ERROR", &e);
                chunk(s, &b)?;
            } else {
                chunk(s, format!("{}\n", json!({"type": "ERROR", "object": e})).as_bytes())?;
            }
            s.write_all(b"0\r\n\r\n")?;
            s.flush()?;
            return Ok(false);
        };
        // Under the lock only what this watch's prefix holds, as references; the selectors
        // are matched after it is let go: a dozen watches filtering every event under it
        // would hold it a good part of the time. A watch that selects nothing takes only what
        // it sends: every reference taken here is a count the other watches' threads take too.
        todo.clear();
        mine.clear();
        let all = f.all() && view.is_none();
        for e in events {
            cur = e.rv;
            if !e.key.starts_with(prefix) {
                continue;
            }
            if all {
                todo.push((e.kind.name(), e.obj.clone(), e.rv, proto.then(|| e.proto())));
            } else {
                let pc = std::sync::OnceLock::new();
                if proto {
                    let _ = pc.set(e.proto());
                }
                mine.push(Event { rv: e.rv, kind: e.kind, key: e.key.clone(), obj: e.obj.clone(), prev: e.prev.clone(), proto: pc });
            }
        }
        cur = cur.max(durable);
        drop(g);
        if out.len() < CHUNK_HEAD {
            out.resize(CHUNK_HEAD, 0);
        }
        let mut sent = false;
        if let Some(pods) = view {
            for e in mine.drain(..) {
                let o = e.obj();
                let prev = e.prev();
                if let Some((kind, text)) = crate::podview::event(e.kind, &o, prev.as_deref(), e.rv, pods).filter(|_| f.matches(&e.key, &o)) {
                    viewed(&mut out, kind, &text);
                    sent = true;
                    if out.len() >= (64 << 10) + CHUNK_HEAD {
                        flush_chunk(s, &mut out)?;
                    }
                }
            }
        } else {
            let mut send = |kind: &str, o: &Obj, rv: u64, cache: Option<&std::sync::OnceLock<Option<Box<[u8]>>>>| -> std::io::Result<()> {
                trace!("watch {prefix}: {kind} at {rv}");
                event(&mut out, kind, o, rv, cache);
                sent = true;
                if out.len() >= (64 << 10) + CHUNK_HEAD {
                    flush_chunk(s, &mut out)?;
                }
                Ok(())
            };
            for (kind, o, rv, cache) in todo.drain(..) {
                let o = o.to_obj();
                send(kind, &o, rv, cache.as_deref())?;
            }
            for e in mine.drain(..) {
                let o = e.obj();
                let prev = e.prev();
                if let Some(kind) = seen_objs(e.kind, &e.key, &o, prev.as_deref(), f) {
                    let cache = proto.then(|| e.proto());
                    send(kind, &o, e.rv, cache.as_deref())?;
                }
            }
        }
        if sent {
            last_send = Some(Instant::now());
            rested = false;
            flush_chunk(s, &mut out)?;
            s.flush()?;
        }
        if out.capacity() > 16 << 10 {
            out = Vec::new();
        } else {
            out.truncate(CHUNK_HEAD);
        }
        if todo.capacity() > 64 {
            todo = Vec::new();
        }
        if mine.capacity() > 64 {
            mine = Vec::new();
        }
    }
}

/// A request body in chunks (RFC 9112 7.1): each a hexadecimal size line, then that many bytes and
/// a line end, until a size of 0 and the trailer's lines; `None` past `max` bytes.
fn read_chunked(rd: &mut impl std::io::BufRead, max: usize) -> std::io::Result<Option<Vec<u8>>> {
    let mut body = Vec::new();
    let mut size_line = String::new();
    loop {
        line(rd, &mut size_line)?;
        if size_line.is_empty() {
            return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "the chunked body ends early"));
        }
        let hex = size_line.trim().split(';').next().unwrap_or("").trim();
        let n = usize::from_str_radix(hex, 16).map_err(|_| std::io::Error::other(format!("a bad chunk size {hex:?}")))?;
        if n == 0 {
            // The trailer: header lines up to an empty one, no more of them than of headers.
            let mut trailer = 0;
            loop {
                line(rd, &mut size_line)?;
                if size_line.trim_end().is_empty() {
                    return Ok(Some(body));
                }
                trailer += size_line.len();
                if trailer > MAX_HEAD {
                    return Err(std::io::Error::other("the trailer of a chunked body is over 1 MiB"));
                }
            }
        }
        if body.len() + n > max {
            return Ok(None);
        }
        let at = body.len();
        body.resize(at + n, 0);
        rd.read_exact(&mut body[at..])?;
        let mut end = [0u8; 2];
        rd.read_exact(&mut end)?;
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn chunked_bodies() {
        let mut r = std::io::BufReader::new(&b"4\r\n{\"a\"\r\n5;ext=1\r\n:1}\n\n\r\n0\r\nX-T: y\r\n\r\nGET / HTTP/1.1"[..]);
        assert_eq!(super::read_chunked(&mut r, 100).unwrap().unwrap(), b"{\"a\":1}\n\n");
        let mut rest = String::new();
        std::io::Read::read_to_string(&mut r, &mut rest).unwrap();
        assert_eq!(rest, "GET / HTTP/1.1", "the next request is left as it was");
        let mut big = std::io::BufReader::new(&b"10\r\n0123456789abcdef\r\n0\r\n\r\n"[..]);
        assert!(super::read_chunked(&mut big, 8).unwrap().is_none());
        assert!(super::read_chunked(&mut std::io::BufReader::new(&b"zz\r\n"[..]), 8).is_err());
        // A size line, or a trailer, that never ends is given up, not kept.
        for (byte, most) in [(b'f', 64 << 10), (b'0', 2 << 20)] {
            let mut endless = std::io::BufReader::new(std::io::Read::take(std::io::repeat(byte), 1 << 30));
            assert!(super::read_chunked(&mut endless, 8).is_err());
            assert!(endless.get_ref().limit() > (1 << 30) - most, "read on past the bound");
        }
    }

    #[test]
    fn go_durations() {
        for ok in ["32s", "0", "0s", "3m", "1h5m", "1.5h", "300ms", "-1s", "2h45m0.5s"] {
            assert!(super::go_duration(ok), "{ok}");
        }
        for bad in ["invalid", "", "5", "1x", "s", ".s", "1..2s"] {
            assert!(!super::go_duration(bad), "{bad}");
        }
    }

    #[test]
    fn a_forwarded_write_follows_a_new_leader_and_never_hangs_on_a_lost_one() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
        use std::sync::{Arc, Mutex};
        use std::time::{Duration, Instant};
        let ok = || Ok((201, "application/json".to_string(), b"{}".to_vec()));
        // The leader killed: refused, then no leader, then leader 2, which takes it.
        let calls = Arc::new(Mutex::new(Vec::<String>::new()));
        let c = calls.clone();
        let send: super::ToLeader = Arc::new(move |addr: String, sent: &AtomicBool| {
            c.lock().unwrap().push(addr.clone());
            sent.store(true, SeqCst);
            if addr == "a:1" { Err(std::io::Error::from(std::io::ErrorKind::ConnectionRefused)) } else { ok() }
        });
        let t = Instant::now();
        let leader = || match t.elapsed().as_millis() {
            0..300 => Some((1, "a:1".to_string())),
            300..600 => None,
            _ => Some((2, "b:1".to_string())),
        };
        assert_eq!(super::forward_with(&leader, send, Duration::from_secs(5)).unwrap().0, 201);
        let calls = calls.lock().unwrap();
        assert_eq!(calls.last().map(String::as_str), Some("b:1"));
        assert!(calls.len() <= 4, "the lost leader is not hammered: {calls:?}");
        // The lost leader's name never resolving (a container gone): sent to the next one.
        let send: super::ToLeader = Arc::new(move |addr: String, sent: &AtomicBool| {
            if addr == "a:1" {
                std::thread::sleep(Duration::from_secs(30));
            }
            sent.store(true, SeqCst);
            ok()
        });
        let t = Instant::now();
        let leader = || if t.elapsed() < Duration::from_millis(300) { Some((1, "a:1".to_string())) } else { Some((2, "b:1".to_string())) };
        assert_eq!(super::forward_with(&leader, send, Duration::from_secs(5)).unwrap().0, 201);
        assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
        // Sent to a leader that is then partitioned away: its outcome is unknown, said at once.
        let send: super::ToLeader = Arc::new(move |_: String, sent: &AtomicBool| {
            sent.store(true, SeqCst);
            std::thread::sleep(Duration::from_secs(30));
            ok()
        });
        let t = Instant::now();
        let leader = || if t.elapsed() < Duration::from_millis(300) { Some((1, "a:1".to_string())) } else { None };
        let e = super::forward_with(&leader, send, Duration::from_secs(5)).unwrap_err();
        assert_eq!((e.0, e.1["reason"].as_str()), (504, Some("Timeout")));
        assert!(e.1["message"].as_str().unwrap().contains("outcome is unknown"));
        assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
        // The connection broken with the request sent (the leader died answering): unknown too.
        let send: super::ToLeader = Arc::new(move |_: String, sent: &AtomicBool| {
            sent.store(true, SeqCst);
            Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof))
        });
        let e = super::forward_with(&|| Some((1, "a:1".to_string())), send, Duration::from_secs(5)).unwrap_err();
        assert_eq!(e.0, 504);
        // No leader at all: a 503 that says so, after the wait.
        let n = Arc::new(AtomicU64::new(0));
        let n2 = n.clone();
        let send: super::ToLeader = Arc::new(move |_: String, _: &AtomicBool| {
            n2.fetch_add(1, SeqCst);
            ok()
        });
        let t = Instant::now();
        let e = super::forward_with(&|| None, send, Duration::from_millis(300)).unwrap_err();
        assert_eq!(e.0, 503);
        assert!(e.1["message"].as_str().unwrap().contains("no leader"));
        assert!(t.elapsed() >= Duration::from_millis(300) && n.load(SeqCst) == 0);
    }


    #[test]
    fn aggregated_discovery() {
        let d = super::aggregated(&["apps", "admissionregistration.k8s.io"], "v2");
        assert_eq!(d["kind"], "APIGroupDiscoveryList");
        let apps = &d["items"][0]["versions"][0];
        let deploy = apps["resources"].as_array().unwrap().iter().find(|r| r["resource"] == "deployments").unwrap();
        assert_eq!(deploy["scope"], "Namespaced");
        let subs: Vec<&str> = deploy["subresources"].as_array().unwrap().iter().map(|s| s["subresource"].as_str().unwrap()).collect();
        assert!(subs.contains(&"status") && subs.contains(&"scale"));
        let scale = deploy["subresources"].as_array().unwrap().iter().find(|s| s["subresource"] == "scale").unwrap();
        assert_eq!(scale["responseKind"]["group"], "autoscaling");
        let ar = &d["items"][1]["versions"].as_array().unwrap().iter().find(|v| v["version"] == "v1").unwrap()["resources"];
        assert!(ar.as_array().unwrap().iter().any(|r| r["resource"] == "validatingwebhookconfigurations" && r["scope"] == "Cluster"));
        let core = super::aggregated(&[""], "v2");
        let pods = core["items"][0]["versions"][0]["resources"].as_array().unwrap().iter().find(|r| r["resource"] == "pods").unwrap().clone();
        assert!(pods["subresources"].as_array().unwrap().iter().any(|s| s["subresource"] == "exec"));
    }
    use super::*;

    fn store() -> (Arc<Store>, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("kib-test-{}", util::hex(&util::random(6))));
        let st = Store::open(&dir, None).unwrap();
        st.write(|g| create(g, obj::res("namespaces"), "", json!({"metadata": {"name": "default"}})).unwrap()).unwrap();
        (st, dir)
    }

    #[test]
    fn percent_decoding_and_tokens() {
        assert_eq!(pct("app%3Dweb%2Ctier+x"), "app=web,tier x");
        assert_eq!(pct("100%"), "100%");
        assert_eq!((bearer_of("Bearer abc"), bearer_of("bearer abc"), bearer_of("BEARER  abc"), bearer_of("Basic abc"), bearer_of("abc")), ("abc", "abc", "abc", "", ""));
        assert_eq!((pct(""), pct("/api/v1/pods"), pct("a+b"), pct("%zz%4"), pct("caf%C3%A9"), pct("%ff%41")), (String::new(), "/api/v1/pods".to_string(), "a b".to_string(), "%zz%4".to_string(), "café".to_string(), "\u{fffd}A".to_string()));
        assert!(same("secret", "secret"));
        assert!(!same("secret", "secreT") && !same("secret", "secret2") && !same("", "x"));
        let t = untoken(&token(7, "pods/default/a")).unwrap();
        assert_eq!((t.rv, t.key.as_str()), (7, "pods/default/a"));
    }

    #[test]
    fn create_fills_metadata_and_refuses_duplicates() {
        let (st, dir) = store();
        let pod = || json!({"metadata": {"name": "a"}, "spec": {"containers": [{"name": "c", "image": "busybox"}]}});
        let made = st.write(|g| create(g, obj::res("pods"), "", pod())).unwrap().unwrap().value();
        assert_eq!(made["metadata"]["namespace"], "default");
        assert_eq!(made["status"]["phase"], "Pending");
        assert_eq!(made["metadata"]["uid"].as_str().unwrap().len(), 36);
        assert_eq!(st.write(|g| create(g, obj::res("pods"), "", pod())).unwrap().unwrap_err().0, 409);
        assert_eq!(st.write(|g| create(g, obj::res("pods"), "", json!({"metadata": {}}))).unwrap().unwrap_err().0, 422);
        // A Node's name is a DNS one, as kube-apiserver checks it.
        for (name, ok) in [("Alex", false), ("BAD_Name", false), ("alex", true), ("node-1.home.lan", true)] {
            let made = st.write(|g| create(g, obj::res("nodes"), "", json!({"metadata": {"name": name}}))).unwrap();
            assert_eq!(made.map_err(|e| e.0).map(|_| ()), if ok { Ok(()) } else { Err(422) }, "{name}");
        }
        assert_eq!(st.write(|g| create(g, obj::res("pods"), "nope", pod())).unwrap().unwrap_err().0, 404);
        drop(st);
        let again = Store::open(&dir, None).unwrap();
        assert_eq!(again.lock().list("pods/").count(), 1);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_bound_pod_on_a_ready_node_is_deleted_gracefully() {
        let (st, dir) = store();
        st.write(|g| {
            create(g, obj::res("nodes"), "", json!({"metadata": {"name": "n1"}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}})).unwrap();
            create(g, obj::res("pods"), "", json!({"metadata": {"name": "p"}, "spec": {"containers": [{"name": "c", "image": "busybox"}]}})).unwrap();
            bind(g, "pods/default/p", "n1").unwrap();
            assert_eq!(bind(g, "pods/default/p", "n2").unwrap_err().0, 409);
            let o = delete(g, obj::res("pods"), "pods/default/p", &DelOpts::default()).unwrap();
            assert!(o["metadata"]["deletionTimestamp"].is_string());
            assert!(g.contains("pods/default/p"));
            // What a delete answers is the object as it is stored, then as it was last.
            assert_eq!(Some(&o), g.value("pods/default/p").as_ref());
            let mut last = o.clone();
            last["metadata"]["resourceVersion"] = json!((g.rv + 1).to_string());
            assert_eq!(delete(g, obj::res("pods"), "pods/default/p", &DelOpts { grace: Some(0), ..Default::default() }).unwrap(), last);
            assert!(!g.contains("pods/default/p"));
            // On a node that is not ready (lost: it may still run the pod), the pod waits for its
            // node to say it stopped, as on a ready one; on a node that is not there, it goes at once.
            create(g, obj::res("nodes"), "", json!({"metadata": {"name": "n3"}, "status": {"conditions": [{"type": "Ready", "status": "False"}, {"type": "Other", "status": "True"}]}})).unwrap();
            for (node, stays) in [("n3", true), ("n4", false)] {
                let name = format!("q-{node}");
                create(g, obj::res("pods"), "", json!({"metadata": {"name": name}, "spec": {"containers": [{"name": "c", "image": "busybox"}]}})).unwrap();
                let k = format!("pods/default/{name}");
                bind(g, &k, node).unwrap();
                let o = delete(g, obj::res("pods"), &k, &DelOpts::default()).unwrap();
                assert_eq!(g.contains(&k), stays, "{node}");
                assert_eq!(o["metadata"]["deletionTimestamp"].is_string(), stays, "{node}");
            }
            assert_eq!(g.value("nodes//n1").unwrap()["spec"]["podCIDR"], "10.90.0.0/24");
            // A network is given once: not one a node gave itself a part of, or several of at once,
            // nor one it hides behind an annotation of the same name.
            for (name, cidr) in [("n5", "10.90.3.128/25"), ("n6", "10.90.4.0/23")] {
                create(g, obj::res("nodes"), "", json!({"metadata": {"name": name, "annotations": {"podCIDR": "10.90.200.0/24"}}, "spec": {"podCIDR": cidr}})).unwrap();
            }
            let given: Vec<String> = ["n7", "n8", "n9"].iter().map(|n| {
                create(g, obj::res("nodes"), "", json!({"metadata": {"name": n}})).unwrap();
                s(&g.value(&format!("nodes//{n}")).unwrap()["spec"]["podCIDR"]).to_string()
            }).collect();
            assert_eq!(given, ["10.90.2.0/24", "10.90.6.0/24", "10.90.7.0/24"]);
        }).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// One request on a connection of its own; the answer's head and body.
    fn http(addr: std::net::SocketAddr, request: &str) -> (String, Vec<u8>) {
        let mut c = TcpStream::connect(addr).unwrap();
        c.write_all(request.as_bytes()).unwrap();
        let mut all = Vec::new();
        let mut buf = [0u8; 16 << 10];
        loop {
            let n = c.read(&mut buf).unwrap();
            assert!(n > 0, "closed after {:?}", String::from_utf8_lossy(&all));
            all.extend_from_slice(&buf[..n]);
            let Some(end) = all.windows(4).position(|w| w == b"\r\n\r\n") else { continue };
            let head = String::from_utf8_lossy(&all[..end + 4]).into_owned();
            let len: usize = head.lines().find_map(|l| l.strip_prefix("Content-Length: ")).unwrap().parse().unwrap();
            if all.len() >= end + 4 + len {
                return (head, all[end + 4..].to_vec());
            }
        }
    }

    /// A server with the bootstrap policy, whose user jane holds `rules` everywhere; what it answers
    /// her (method, path, content type, body), and the store.
    fn jane(rules: Value) -> (impl Fn(&str, &str, &str, &Value) -> (u16, Value), Arc<Store>, std::path::PathBuf) {
        let (st, dir) = store();
        st.write(|g| {
            crate::rbac::bootstrap(g);
            crate::rbac::aggregate(g);
            create(g, obj::res("clusterroles"), "", json!({"metadata": {"name": "janes"}, "rules": rules})).unwrap();
            create(g, obj::res("clusterrolebindings"), "", json!({"metadata": {"name": "janes"}, "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "janes"},
                "subjects": [{"kind": "User", "name": "jane"}]})).unwrap();
        }).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let served = st.clone();
        std::thread::spawn(move || serve(Server { st: served, tls: None, token: Some("secret".into()) }, listener));
        let ask = move |method: &str, path: &str, ctype: &str, body: &Value| {
            let body = if body.is_null() { String::new() } else { body.to_string() };
            let (head, out) = http(addr, &format!("{method} {path} HTTP/1.1\r\nAuthorization: Bearer secret\r\nImpersonate-User: jane\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()));
            (head[9..12].parse().unwrap(), serde_json::from_slice(&out).unwrap_or(Value::Null))
        };
        (ask, st, dir)
    }

    const JSON: &str = "application/json";
    const MERGE: &str = "application/merge-patch+json";
    const APPLY_YAML: &str = "application/apply-patch+yaml";

    #[test]
    fn a_role_that_aggregates_is_written_by_who_may_do_all() {
        let (ask, st, dir) = jane(json!([{"apiGroups": ["rbac.authorization.k8s.io"], "resources": ["clusterroles"], "verbs": ["create", "update", "patch", "get"]}]));
        let roles = "/apis/rbac.authorization.k8s.io/v1/clusterroles";
        let every = json!({"clusterRoleSelectors": [{"matchLabels": {"kubernetes.io/bootstrapping": "rbac-defaults"}}]});
        let role = |name: &str, more: Value| {
            let mut r = json!({"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole", "metadata": {"name": name}, "rules": []});
            r.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
            r
        };
        // Her own role given every bootstrap role's rules, cluster-admin's with them, whichever the verb.
        for (what, (code, said)) in [("create", ask("POST", roles, JSON, &role("new", json!({"aggregationRule": every})))),
            ("patch", ask("PATCH", &format!("{roles}/janes"), MERGE, &json!({"aggregationRule": every}))),
            ("apply", ask("PATCH", &format!("{roles}/applied?fieldManager=t"), APPLY_YAML, &role("applied", json!({"aggregationRule": every})))),
            // One that aggregates is not taken over either, its rule gone or not.
            ("update", ask("PATCH", &format!("{roles}/view"), MERGE, &json!({"aggregationRule": null, "rules": []})))] {
            assert_eq!(code, 403, "{what}: {said}");
            assert!(s(&said["message"]).contains("must have cluster-admin privileges to use the aggregationRule"), "{what}: {said}");
        }
        assert!(st.get("clusterroles//new").is_none() && st.get("clusterroles//applied").is_none());
        // A role that aggregates nothing is hers to make, with rules she holds.
        assert_eq!(ask("POST", roles, JSON, &role("plain", json!({"rules": [{"apiGroups": ["rbac.authorization.k8s.io"], "resources": ["clusterroles"], "verbs": ["get"]}]}))).0, 201);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_node_is_never_sent_the_administrators_token_by_a_server_with_a_ca() {
        crate::pki::tests::ca();
        let (st, dir) = store();
        let sv = Server { st, tls: None, token: Some("secret".into()) };
        // A node writes its own Node: one that takes its certificate's name away asks to be
        // spoken to as an old one, in clear and with the token.
        let (tls, token) = node_tls(&sv, &json!({"metadata": {"name": "n1", "annotations": {}}}));
        assert!(tls.is_none() && token.is_none());
        let (tls, token) = node_tls(&sv, &json!({"metadata": {"name": "n1", "annotations": {crate::pki::SERVING_ANNOTATION: "a".repeat(64)}}}));
        assert!(tls.is_some() && token.is_none());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_mirror_pod_is_given_no_account() {
        let (st, dir) = store();
        let g = st.lock();
        let mut mirror = json!({"metadata": {"name": "etcd", "annotations": {"kubernetes.io/config.mirror": "x"}}, "spec": {"containers": [{"name": "c"}]}});
        let before = mirror.clone();
        service_account_admission(g.get("serviceaccounts/default/default"), "default", &mut mirror).unwrap();
        assert_eq!(mirror, before);
        mirror["metadata"]["annotations"] = json!({});
        service_account_admission(g.get("serviceaccounts/default/default"), "default", &mut mirror).unwrap();
        assert_eq!(mirror["spec"]["serviceAccountName"], "default");
        drop(g);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_certificate_is_not_approved_through_its_status_nor_asked_for_an_admin() {
        let (ask, st, dir) = jane(json!([{"apiGroups": ["certificates.k8s.io"], "resources": ["certificatesigningrequests", "certificatesigningrequests/status"], "verbs": ["create", "get", "patch"]}]));
        let csrs = "/apis/certificates.k8s.io/v1/certificatesigningrequests";
        let csr = |name: &str, cn: &str, orgs: &[&str], signer: &str| json!({"apiVersion": "certificates.k8s.io/v1", "kind": "CertificateSigningRequest", "metadata": {"name": name},
            "spec": {"request": crate::pki::tests::request(cn, orgs), "signerName": signer, "usages": ["client auth"]}});
        let client = "kubernetes.io/kube-apiserver-client";
        assert_eq!(ask("POST", csrs, JSON, &csr("jane", "jane", &["devs"], client)).0, 201);
        let approved = json!({"status": {"conditions": [{"type": "Approved", "status": "True", "reason": "Me", "message": "me"}]}});
        for ctype in [MERGE, "application/strategic-merge-patch+json"] {
            let (code, said) = ask("PATCH", &format!("{csrs}/jane/status"), ctype, &approved);
            assert_eq!(code, 422, "{ctype}: {said}");
        }
        assert!(st.get("certificatesigningrequests//jane").unwrap().value()["status"]["conditions"].is_null());
        // The rest of the status is written there as before.
        assert_eq!(ask("PATCH", &format!("{csrs}/jane/status"), MERGE, &json!({"status": {"conditions": [{"type": "Failed", "status": "True"}]}})).0, 200);
        // Nor a certificate of system:masters, or of one of the control plane's servers.
        for (name, cn, orgs, signer) in [("a", "jane", &["devs", "system:masters"][..], client), ("b", "kib-raft-1", &[], client), ("c", "jane", &["system:masters"], "kubernetes.io/legacy-unknown")] {
            let (code, said) = ask("POST", csrs, JSON, &csr(name, cn, orgs, signer));
            assert_eq!(code, 403, "{cn} {orgs:?}: {said}");
        }
        // Another signer's CA is its own affair.
        assert_eq!(ask("POST", csrs, JSON, &csr("d", "x", &["system:masters"], "example.com/ca")).0, 201);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_service_takes_no_address_or_port_of_another() {
        let (ask, st, dir) = jane(json!([{"apiGroups": [""], "resources": ["services"], "verbs": ["create", "get", "patch", "update"]}]));
        let all = "/api/v1/namespaces/default/services";
        let svc = |name: &str, spec: Value| {
            let mut o = json!({"apiVersion": "v1", "kind": "Service", "metadata": {"name": name}, "spec": {"ports": [{"port": 80}]}});
            o["spec"].as_object_mut().unwrap().extend(spec.as_object().unwrap().clone());
            o
        };
        assert_eq!(ask("POST", all, JSON, &svc("dns", json!({"clusterIP": "10.96.0.10"}))).0, 201);
        assert_eq!(ask("POST", all, JSON, &svc("np", json!({"type": "NodePort", "ports": [{"port": 80, "nodePort": 30080}]}))).0, 201);
        let refused = |(code, said): (u16, Value), why: &str| assert!(code == 422 && s(&said["message"]).contains(why), "{why}: {code} {said}");
        refused(ask("POST", all, JSON, &svc("x", json!({"clusterIP": "10.96.0.10"}))), "provided IP is already allocated");
        // A pod's, a node's, one of the Internet, and what only looks like one of the range.
        for ip in ["10.90.0.5", "192.0.2.1", "10.96.0.0", "10.96.255.255", "10.96.0.010", "10.96.1", "10.96.0.12;x", "::1"] {
            refused(ask("POST", all, JSON, &svc("x", json!({"clusterIP": ip}))), "is not in the valid range");
        }
        refused(ask("POST", all, JSON, &svc("x", json!({"type": "NodePort", "ports": [{"port": 80, "nodePort": 30080}]}))), "provided port is already allocated");
        refused(ask("POST", all, JSON, &svc("x", json!({"type": "LoadBalancer", "ports": [{"port": 80, "nodePort": 22}]}))), "The range of valid ports is 30000-32767");
        assert!(st.get("services/default/x").is_none());
        // Nor later: an address is kept as given, headless ones without, and out of ExternalName it is checked anew.
        let own = |name: &str| st.get(&format!("services/default/{name}")).unwrap().value()["spec"].clone();
        assert_eq!(ask("POST", all, JSON, &svc("mine", json!({}))).0, 201);
        assert_eq!(ask("POST", all, JSON, &svc("headless", json!({"clusterIP": "None"}))).0, 201);
        assert_eq!(ask("POST", all, JSON, &svc("name", json!({"type": "ExternalName", "externalName": "example.com"}))).0, 201);
        let ip = own("mine")["clusterIP"].clone();
        for name in ["mine", "headless"] {
            refused(ask("PATCH", &format!("{all}/{name}"), MERGE, &json!({"spec": {"clusterIP": "10.96.7.7", "clusterIPs": ["10.96.7.7"]}})), "may not change once set");
        }
        refused(ask("PATCH", &format!("{all}/name"), MERGE, &json!({"spec": {"type": "ClusterIP", "clusterIP": "10.96.0.10"}})), "already allocated");
        refused(ask("PATCH", &format!("{all}/mine"), MERGE, &json!({"spec": {"type": "NodePort", "ports": [{"port": 80, "nodePort": 30080}]}})), "already allocated");
        // What changes nothing of them goes through, as does leaving the address out.
        assert_eq!(ask("PATCH", &format!("{all}/np"), MERGE, &json!({"spec": {"ports": [{"port": 81, "nodePort": 30080}]}})).0, 200);
        assert_eq!(ask("PUT", &format!("{all}/mine"), JSON, &svc("mine", json!({"ports": [{"port": 81}]}))).0, 200);
        assert_eq!(ask("PUT", &format!("{all}/headless"), JSON, &svc("headless", json!({"ports": [{"port": 81}]}))).0, 200);
        assert_eq!((own("mine")["clusterIP"].clone(), own("headless")["clusterIP"].clone()), (ip, json!("None")));
        assert_eq!(ask("PATCH", &format!("{all}/name"), MERGE, &json!({"spec": {"type": "ClusterIP", "externalName": null, "clusterIP": "10.96.0.200"}})).0, 200);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn an_apply_that_creates_asks_for_the_right_to() {
        let (ask, st, dir) = jane(json!([{"apiGroups": [""], "resources": ["configmaps", "secrets"], "verbs": ["patch", "get"]}, {"apiGroups": [""], "resources": ["configmaps"], "verbs": ["create"]}]));
        let of = |res: &str, kind: &str| ask("PATCH", &format!("/api/v1/namespaces/default/{res}/a?fieldManager=t"), APPLY_YAML, &json!({"apiVersion": "v1", "kind": kind, "metadata": {"name": "a"}, "data": {"k": "dg=="}}));
        let (code, said) = of("secrets", "Secret");
        assert_eq!(code, 403, "{said}");
        assert_eq!(said["message"], "secrets \"a\" is forbidden: User \"jane\" cannot create resource \"secrets\" in API group \"\" in the namespace \"default\"");
        assert!(st.get("secrets/default/a").is_none());
        assert_eq!(of("configmaps", "ConfigMap").0, 201);
        // One that is there is hers to patch.
        st.write(|g| create(g, obj::res("secrets"), "default", json!({"metadata": {"name": "a"}})).unwrap()).unwrap();
        assert_eq!(of("secrets", "Secret").0, 200);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn an_eviction_tried_or_refused_changes_nothing() {
        let (ask, st, dir) = jane(json!([{"apiGroups": [""], "resources": ["pods/eviction"], "verbs": ["create"]}]));
        let uid = st.write(|g| {
            let pod = create(g, obj::res("pods"), "default", json!({"metadata": {"name": "p", "labels": {"app": "a"}}, "spec": {"containers": [{"name": "c", "image": "busybox"}]}})).unwrap().value();
            let mut pdb = create(g, obj::res("poddisruptionbudgets"), "default", json!({"metadata": {"name": "b"}, "spec": {"minAvailable": 0, "selector": {"matchLabels": {"app": "a"}}}})).unwrap().value();
            pdb["status"] = json!({"disruptionsAllowed": 1, "observedGeneration": pdb["metadata"]["generation"]});
            g.put("poddisruptionbudgets/default/b", pdb);
            s_owned(&pod["metadata"]["uid"])
        }).unwrap();
        let evict = |query: &str, options: Value| ask("POST", &format!("/api/v1/namespaces/default/pods/p/eviction{query}"), JSON,
            &json!({"apiVersion": "policy/v1", "kind": "Eviction", "metadata": {"name": "p"}, "deleteOptions": options})).0;
        let now = || (st.get("pods/default/p").map(|o| o.raw.to_string()), st.get("poddisruptionbudgets/default/b").map(|o| o.raw.to_string()));
        let before = now();
        assert_eq!(evict("?dryRun=All", json!({})), 201);
        assert_eq!(evict("", json!({"dryRun": ["All"]})), 201);
        assert_eq!(evict("", json!({"preconditions": {"uid": "another"}})), 409);
        assert_eq!(evict("", json!({"preconditions": {"resourceVersion": "1"}})), 409);
        assert_eq!(now(), before);
        assert_eq!(evict("", json!({"preconditions": {"uid": uid, "resourceVersion": st.get("pods/default/p").unwrap().value()["metadata"]["resourceVersion"]}})), 201);
        assert_eq!(st.get("poddisruptionbudgets/default/b").unwrap().value()["status"]["disruptionsAllowed"], 0);
        assert!(st.get("pods/default/p").is_none_or(|p| p.value()["metadata"]["deletionTimestamp"].is_string()));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// What kib keeps and nothing applies is said to who writes it; and an object stored before a
    /// check was made is not held to it by a change of its metadata.
    #[test]
    fn rules_that_nothing_applies_are_said() {
        let (st, dir) = store();
        let ask = |res: &str, ns: &str, method: &str, name: Option<&str>, body: Value| {
            WARNINGS.with(|w| w.borrow_mut().clear());
            let r = Req { method: method.into(), path: String::new(), q: HashMap::new(), ctype: if method == "PATCH" { MERGE.into() } else { JSON.into() }, table: false, proto: false, aggregated: None,
                header_if_none_match: None, raw_query: String::new(), body: body.to_string().into_bytes(), parsed: std::cell::RefCell::new(None) };
            let done = act(&st, &r, obj::res(res), ns, name, "", "").map(|(code, _)| code).unwrap_or_else(|e| e.0);
            (done, WARNINGS.with(|w| w.borrow_mut().drain(..).collect::<Vec<_>>().join("|")))
        };
        let policy = |name: &str| json!({"metadata": {"name": name}, "spec": {"podSelector": {}}});
        let node = |name: &str, own: bool| {
            st.write_async(|g| drop(create(g, obj::res("nodes"), "", json!({"metadata": {"name": name, "annotations": if own { json!({obj::POLICY_ANNOTATION: obj::NOT_ENFORCED}) } else { json!({}) }}})).unwrap()));
        };
        node("n1", false);
        assert_eq!(ask("networkpolicies", "default", "POST", None, policy("a")), (201, String::new()));
        node("n2", true);
        let (code, said) = ask("networkpolicies", "default", "POST", None, policy("b"));
        assert!(code == 201 && said.starts_with("NetworkPolicy is not enforced on 1 of 2 nodes"), "{code} {said}");
        assert!(ask("networkpolicies", "default", "PATCH", Some("a"), json!({"metadata": {"labels": {"x": "y"}}})).1.contains("1 of 2 nodes"));
        // A pod taken by a kib that did not look at procMount.
        st.write_async(|g| {
            let mut p = create(g, obj::res("pods"), "default", json!({"metadata": {"name": "old", "finalizers": ["x.io/y"]}, "spec": {"containers": [{"name": "c", "image": "i"}]}})).unwrap().value();
            p["spec"]["containers"][0]["securityContext"] = json!({"procMount": "Unmasked"});
            g.put("pods/default/old", p);
        });
        assert_eq!(ask("pods", "default", "PATCH", Some("old"), json!({"metadata": {"labels": {"a": "b"}}})).0, 200);
        assert_eq!(ask("pods", "default", "PATCH", Some("old"), json!({"spec": {"activeDeadlineSeconds": 60}})).0, 422);
        assert_eq!(ask("pods", "default", "POST", None, json!({"metadata": {"name": "new"}, "spec": {"containers": [{"name": "c", "image": "i", "securityContext": {"procMount": "Unmasked"}}]}})).0, 422);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The Pod Security labels of a namespace, through the API: refused, warned about, or taken.
    #[test]
    fn a_namespace_s_pod_security_level_holds() {
        let (st, dir) = store();
        let ask = |res: &str, ns: &str, method: &str, name: Option<&str>, sub: &str, dry: bool, body: Value| -> (u16, String, String) {
            WARNINGS.with(|w| w.borrow_mut().clear());
            let r = Req { method: method.into(), path: String::new(), q: dry.then(|| ("dryRun".to_string(), "All".to_string())).into_iter().collect(), ctype: if method == "PATCH" { MERGE.into() } else { JSON.into() }, table: false, proto: false,
                aggregated: None, header_if_none_match: None, raw_query: String::new(), body: body.to_string().into_bytes(), parsed: std::cell::RefCell::new(None) };
            let (code, said) = act(&st, &r, obj::res(res), ns, name, sub, "").map(|(code, _)| (code, String::new())).unwrap_or_else(|e| (e.0, s(&e.1["message"]).to_string()));
            (code, said, WARNINGS.with(|w| w.borrow_mut().drain(..).collect::<Vec<_>>().join("|")))
        };
        let taken = |code: u16| (code, String::new(), String::new());
        let ns = |name: &str, labels: &[(&str, &str)]| json!({"metadata": {"name": name, "labels": labels.iter().map(|(k, v)| (format!("pod-security.kubernetes.io/{k}"), json!(v))).collect::<serde_json::Map<_, _>>()}});
        let spec = |privileged: bool| json!({"terminationGracePeriodSeconds": 1, "containers": [{"name": "c", "image": "i", "securityContext": {"privileged": privileged}}]});
        let pod = |name: &str, privileged: bool| json!({"metadata": {"name": name}, "spec": spec(privileged)});
        let held = "privileged (container \"c\" must not set securityContext.privileged=true)";
        // enforce: a pod is refused, tried or for good; what makes pods is warned about.
        assert_eq!(ask("namespaces", "", "POST", None, "", false, ns("held", &[("enforce", "baseline")])), taken(201));
        for dry in [true, false] {
            assert_eq!(ask("pods", "held", "POST", None, "", dry, pod("bad", true)), (403, format!("pods \"bad\" is forbidden: violates PodSecurity \"baseline:latest\": {held}"), String::new()));
            assert_eq!(ask("pods", "held", "POST", None, "", dry, pod("fine", false)), taken(201));
        }
        let warned = format!("would violate PodSecurity \"baseline:latest\": {held}");
        let t = json!({"metadata": {"labels": {"a": "b"}}, "spec": spec(true)});
        let set = |spec: Value| json!({"metadata": {"name": "w"}, "spec": spec});
        let job = |t: &Value| { let mut t = t.clone(); t["spec"]["restartPolicy"] = json!("Never"); json!({"template": t}) };
        let select = json!({"matchLabels": {"a": "b"}});
        for (res, o) in [("deployments", set(json!({"selector": select, "template": t}))), ("replicasets", set(json!({"selector": select, "template": t}))), ("statefulsets", set(json!({"selector": select, "serviceName": "w", "template": t}))),
            ("daemonsets", set(json!({"selector": select, "template": t}))), ("jobs", set(job(&t))), ("cronjobs", set(json!({"schedule": "0 0 1 1 *", "jobTemplate": {"spec": job(&t)}}))),
            ("replicationcontrollers", set(json!({"selector": {"a": "b"}, "template": t}))), ("podtemplates", json!({"metadata": {"name": "w"}, "template": t}))] {
            assert_eq!(ask(res, "held", "POST", None, "", false, o.clone()), (201, String::new(), warned.clone()), "{res}");
            // In a namespace without a label, nothing.
            assert_eq!(ask(res, "default", "POST", None, "", false, o), taken(201), "{res}");
        }
        assert_eq!(ask("deployments", "held", "PATCH", Some("w"), "", false, json!({"spec": {"replicas": 0}})), (200, String::new(), warned.clone()));
        assert_eq!(ask("deployments", "held", "PATCH", Some("w"), "scale", false, json!({"spec": {"replicas": 1}})), taken(200));
        assert_eq!(ask("pods", "default", "POST", None, "", false, pod("any", true)), taken(201));
        // What a controller makes is refused as well.
        let made = |p: Value| st.write(|g| create(g, obj::res("pods"), "held", p).map(drop).map_err(|e| (e.0, s(&e.1["message"]).to_string()))).unwrap();
        assert_eq!(made(pod("web-1", true)), Err((403, format!("pods \"web-1\" is forbidden: violates PodSecurity \"baseline:latest\": {held}"))));
        assert_eq!(made(pod("web-2", false)), Ok(()));
        // warn alone: the pod is taken.
        assert_eq!(ask("namespaces", "", "POST", None, "", false, ns("told", &[("warn", "restricted"), ("warn-version", "v1.7"), ("audit", "baseline")])), taken(201));
        let (code, _, said) = ask("pods", "told", "POST", None, "", false, pod("p", true));
        assert_eq!((code, said), (201, format!("would violate PodSecurity \"restricted:v1.7\": {held}, runAsNonRoot != true (pod or container \"c\" must set securityContext.runAsNonRoot=true)")));
        // A stricter level says which pods there break it, and a try says it without writing it.
        for n in ["r-1", "r-0"] {
            assert_eq!(ask("pods", "told", "POST", None, "", false, json!({"metadata": {"name": n, "ownerReferences": [{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "r", "uid": "u", "controller": true}]}, "spec": spec(true)})).0, 201);
        }
        assert_eq!(ask("pods", "told", "POST", None, "", false, pod("q", false)).0, 201);
        let label = |k: &str, v: &str| json!({"metadata": {"labels": {format!("pod-security.kubernetes.io/{k}"): v}}});
        let there = "existing pods in namespace \"told\" violate the new PodSecurity enforce level \"baseline:latest\"|p (and 2 other pods): privileged";
        assert_eq!(ask("namespaces", "", "PATCH", Some("told"), "", true, label("enforce", "baseline")), (200, String::new(), there.into()));
        assert!(st.get("namespaces//told").unwrap().value()["metadata"]["labels"]["pod-security.kubernetes.io/enforce"].is_null());
        assert_eq!(ask("namespaces", "", "PATCH", Some("told"), "", false, label("enforce", "baseline")), (200, String::new(), there.into()));
        // The same level again, a laxer one, another label: nothing to look at.
        assert_eq!(ask("namespaces", "", "PATCH", Some("told"), "", false, label("audit", "restricted")), taken(200));
        // Those pods stay; what does not change what they may do is taken, a new image or a debug container is not.
        assert_eq!(ask("pods", "told", "PATCH", Some("p"), "", false, json!({"metadata": {"labels": {"x": "y"}}, "spec": {"activeDeadlineSeconds": 60}})), taken(200));
        assert_eq!(ask("pods", "told", "PATCH", Some("p"), "status", false, json!({"status": {"phase": "Running"}})), taken(200));
        assert_eq!(ask("pods", "told", "PATCH", Some("p"), "", false, json!({"spec": {"containers": [{"name": "c", "image": "j", "securityContext": {"privileged": true}}]}})).0, 403);
        let debug = |sc: Value| json!({"spec": {"ephemeralContainers": [{"name": "d", "image": "i", "securityContext": sc}]}});
        assert_eq!(ask("pods", "told", "PATCH", Some("q"), "ephemeralcontainers", false, debug(json!({"privileged": true}))).0, 403);
        assert_eq!(ask("pods", "told", "PATCH", Some("q"), "ephemeralcontainers", false, debug(json!({}))).0, 200);
        assert_eq!(ask("namespaces", "", "PATCH", Some("told"), "", false, label("enforce", "privileged")), taken(200));
        // Labels nobody can read are refused, unless a kib that did not look took them: then the strictest level holds.
        let wrong = "metadata.labels[pod-security.kubernetes.io/enforce]: Invalid value: \"strict\": must be one of privileged, baseline, restricted";
        assert_eq!(ask("namespaces", "", "POST", None, "", false, ns("odd", &[("enforce", "strict")])), (422, format!("Namespace \"odd\" is invalid: {wrong}"), String::new()));
        assert_eq!(ask("namespaces", "", "PATCH", Some("told"), "", false, label("enforce", "strict")).0, 422);
        st.write_async(|g| {
            let mut old = g.value("namespaces//told").unwrap();
            old["metadata"]["labels"] = json!({"pod-security.kubernetes.io/enforce": "strict"});
            g.put("namespaces//told", old);
        });
        assert_eq!(ask("namespaces", "", "PATCH", Some("told"), "", false, json!({"metadata": {"labels": {"x": "y"}}})), taken(200));
        let (code, said, _) = ask("pods", "told", "POST", None, "", false, pod("z", false));
        assert!(code == 403 && said.contains("violates PodSecurity \"restricted:latest\": allowPrivilegeEscalation != false"), "{code} {said}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A kind asked in another version than its stored one goes through what the stored one does:
    /// a dry run writes nothing, and policies see its updates.
    #[test]
    fn another_version_of_a_kind_is_admitted_and_tried_as_the_stored_one() {
        let (st, dir) = store();
        let ver = |version: &'static str| -> &'static Res {
            let custom = obj::Custom { store: "gadgets.t.example.com".into(), schema: json!({"type": "object", "x-kubernetes-preserve-unknown-fields": true}), storage: "v1".into(), conversion: Value::Null, versions: 2, columns: crate::table::columns_of(&Value::Null) };
            Box::leak(Box::new(Res { group: "t.example.com", version, name: "gadgets", kind: "Gadget", namespaced: true, short: &[], status: true, scale: false, review: false, custom: Some(Box::leak(Box::new(custom))) }))
        };
        st.write(|g| {
            create(g, obj::res("validatingadmissionpolicies"), "", json!({"metadata": {"name": "small"}, "spec": {"failurePolicy": "Fail",
                "matchConstraints": {"resourceRules": [{"apiGroups": ["*"], "apiVersions": ["*"], "operations": ["UPDATE"], "resources": ["gadgets", "horizontalpodautoscalers"]}]},
                "validations": [{"expression": "object.spec.maxReplicas < 10"}]}})).unwrap();
            create(g, obj::res("validatingadmissionpolicybindings"), "", json!({"metadata": {"name": "small"}, "spec": {"policyName": "small", "validationActions": ["Deny"]}})).unwrap();
        }).unwrap();
        let ask = |res: &Res, method: &str, name: Option<&str>, dry: bool, body: Value| {
            let q = if dry { HashMap::from([("dryRun".to_string(), "All".to_string())]) } else { HashMap::new() };
            let r = Req { method: method.into(), path: String::new(), q, ctype: if method == "PATCH" { MERGE.into() } else { JSON.into() }, table: false, proto: false, aggregated: None,
                header_if_none_match: None, raw_query: String::new(), body: body.to_string().into_bytes(), parsed: std::cell::RefCell::new(None) };
            act(&st, &r, res, "default", name, "", "").map(|(_, b)| serde_json::from_str::<Value>(&b).unwrap()).map_err(|e| e.0)
        };
        let hpa = obj::all().find(|r| r.group == "autoscaling" && r.version == "v1" && r.name == "horizontalpodautoscalers").unwrap();
        for (res, k) in [(ver("v1beta1"), "gadgets.t.example.com/default/o"), (hpa, "horizontalpodautoscalers/default/o")] {
            let o = json!({"apiVersion": res.gv(), "kind": res.kind, "metadata": {"name": "o"}, "spec": {"maxReplicas": 3, "scaleTargetRef": {"kind": "Deployment", "name": "d", "apiVersion": "apps/v1"}}});
            let to = |n: u32| json!({"spec": {"maxReplicas": n}});
            let max = || st.get(k).map(|o| o.value()["spec"]["maxReplicas"].clone());
            assert_eq!(ask(res, "POST", None, true, o.clone()).unwrap()["apiVersion"], &*res.gv(), "{k}");
            assert_eq!(max(), None, "{k}");
            ask(res, "POST", None, false, o).unwrap();
            assert_eq!(ask(res, "PATCH", Some("o"), true, to(5)).unwrap()["spec"]["maxReplicas"], 5, "{k}");
            assert_eq!(max(), Some(json!(3)), "{k}");
            assert_eq!(ask(res, "PATCH", Some("o"), false, to(5)).unwrap()["apiVersion"], &*res.gv(), "{k}");
            assert_eq!(ask(res, "PATCH", Some("o"), false, to(50)).unwrap_err(), 422, "{k}");
            // Tried, it is refused as it would be.
            assert_eq!(ask(res, "PATCH", Some("o"), true, to(50)).unwrap_err(), 422, "{k}");
            assert_eq!(max(), Some(json!(5)), "{k}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A webhook over TLS that allows all, labels the objects it is sent and caps a Scale at 4: its
    /// URL, its CA in base64, and the requests it got (with their path), each given to `on` first.
    fn labelling_webhook(on: impl Fn(&Value) + Send + 'static) -> (String, String, Arc<std::sync::Mutex<Vec<Value>>>) {
        use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
        let ca = crate::pki::new_ca("webhooks", 3600).unwrap();
        let (cert, key) = crate::pki::issue_server(&ca.0, &ca.1, "webhook", &["127.0.0.1".parse().unwrap()], &[], 3600).unwrap();
        let chain: Vec<CertificateDer> = CertificateDer::pem_slice_iter(cert.as_bytes()).map(Result::unwrap).collect();
        let tls = Arc::new(rustls::ServerConfig::builder_with_provider(crate::client::provider()).with_safe_default_protocol_versions().unwrap()
            .with_no_client_auth().with_single_cert(chain, PrivateKeyDer::from_pem_slice(key.as_bytes()).unwrap()).unwrap());
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("https://127.0.0.1:{}", l.local_addr().unwrap().port());
        let got = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = got.clone();
        std::thread::spawn(move || {
            for sock in l.incoming().flatten() {
                let mut rd = BufReader::new(rustls::StreamOwned::new(rustls::ServerConnection::new(tls.clone()).unwrap(), sock));
                let (mut first, mut len) = (String::new(), 0);
                rd.read_line(&mut first).unwrap();
                loop {
                    let mut h = String::new();
                    if rd.read_line(&mut h).unwrap_or(0) == 0 || h.trim().is_empty() {
                        break;
                    }
                    if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                        len = v.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0u8; len];
                rd.read_exact(&mut body).unwrap();
                let mut ask = serde_json::from_slice::<Value>(&body).unwrap()["request"].take();
                ask["path"] = json!(first.split(' ').nth(1));
                on(&ask);
                let mut said = json!({"uid": ask["uid"], "allowed": true});
                if ask["path"] != "/validate" && (ask["object"].is_object() || ask["name"] == "patched") {
                    let o = &ask["object"];
                    let mut ops = if o["metadata"]["labels"].is_object() { json!([]) } else { json!([{"op": "add", "path": "/metadata/labels", "value": {}}]) };
                    ops.as_array_mut().unwrap().push(json!({"op": "add", "path": "/metadata/labels/hooked", "value": "yes"}));
                    if ask["name"] == "meddled" {
                        ops.as_array_mut().unwrap().extend([json!({"op": "add", "path": "/metadata/uid", "value": "another"}), json!({"op": "add", "path": "/metadata/generation", "value": 40})]);
                        if ask["subResource"] != "status" {
                            ops.as_array_mut().unwrap().push(json!({"op": "add", "path": "/status", "value": {"readyReplicas": 9}}));
                        }
                    }
                    if o["kind"] == "Scale" {
                        ops = json!([{"op": "replace", "path": "/spec/replicas", "value": o["spec"]["replicas"].as_u64().unwrap().min(4)}]);
                    }
                    said["patchType"] = json!("JSONPatch");
                    said["patch"] = json!(util::b64(ops.to_string().as_bytes()));
                }
                seen.lock().unwrap().push(ask);
                let out = json!({"apiVersion": "admission.k8s.io/v1", "kind": "AdmissionReview", "response": said}).to_string();
                let _ = write!(rd.get_mut(), "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{out}", out.len());
                let _ = rd.get_mut().flush();
            }
        });
        (url, util::b64(ca.0.as_bytes()), got)
    }

    /// A dry run is the write it tries but for the writing: it goes by the same webhooks, told it
    /// is one, and the same policies; it is answered or refused alike, and nothing is stored.
    #[test]
    fn a_dry_run_is_admitted_as_the_write_it_tries() {
        let (st, dir) = store();
        let (url, ca, got) = labelling_webhook(|_| {});
        let hook = |side: Value, policy: &str, conditions: Value| json!({"metadata": {"name": "h"}, "webhooks": [{"name": "h.t.io", "admissionReviewVersions": ["v1"], "sideEffects": side, "failurePolicy": policy,
            "matchConditions": conditions, "clientConfig": {"url": url, "caBundle": ca}, "rules": [{"operations": ["*"], "apiGroups": ["*"], "apiVersions": ["*"], "resources": ["*/*"]}]}]});
        let hooks = |kind: &str, v: Option<Value>| {
            st.write(|g| {
                g.del(&format!("{kind}webhookconfigurations//h"));
                if let Some(v) = v {
                    create(g, obj::res(&format!("{kind}webhookconfigurations")), "", v).unwrap();
                }
            }).unwrap();
        };
        let custom = obj::Custom { store: "gadgets.t.example.com".into(), schema: json!({"type": "object", "x-kubernetes-preserve-unknown-fields": true}), storage: "v1".into(), conversion: Value::Null, versions: 2, columns: crate::table::columns_of(&Value::Null) };
        let gadget: &'static Res = Box::leak(Box::new(Res { group: "t.example.com", version: "v1beta1", name: "gadgets", kind: "Gadget", namespaced: true, short: &[], status: true, scale: false, review: false, custom: Some(Box::leak(Box::new(custom))) }));
        let hpa = obj::all().find(|r| r.group == "autoscaling" && r.version == "v1" && r.name == "horizontalpodautoscalers").unwrap();
        st.write(|g| {
            create(g, obj::res("validatingadmissionpolicies"), "", json!({"metadata": {"name": "p"}, "spec": {"failurePolicy": "Fail",
                "matchConstraints": {"resourceRules": [{"apiGroups": ["*"], "apiVersions": ["*"], "operations": ["*"], "resources": ["*/*"]}]},
                "validations": [{"expression": "request.operation == 'DELETE' ? oldObject.metadata.name != 'kept' : !has(object.metadata.annotations) || !('bad' in object.metadata.annotations)", "message": "no"},
                    {"expression": "request.name != 'real-only' || !request.dryRun", "message": "a dry run"}]}})).unwrap();
            create(g, obj::res("validatingadmissionpolicybindings"), "", json!({"metadata": {"name": "p"}, "spec": {"policyName": "p", "validationActions": ["Deny"]}})).unwrap();
            create(g, obj::res("resourcequotas"), "default", json!({"metadata": {"name": "q"}, "spec": {"hard": {"secrets": "1"}}})).unwrap();
            for n in ["kept", "going", "one"] {
                create(g, obj::res("configmaps"), "default", json!({"metadata": {"name": n, "labels": {"set": n}}})).unwrap();
            }
            create(g, obj::res("secrets"), "default", json!({"metadata": {"name": "s"}})).unwrap();
            create(g, obj::res("services"), "default", json!({"metadata": {"name": "svc"}, "spec": {"ports": [{"port": 80}]}})).unwrap();
            create(g, obj::res("pods"), "default", json!({"metadata": {"name": "pod"}, "spec": {"containers": [{"name": "c", "image": "i"}]}})).unwrap();
            create(g, obj::res("deployments"), "default", json!({"metadata": {"name": "dep"}, "spec": {"selector": {"matchLabels": {"a": "b"}}, "template": {"metadata": {"labels": {"a": "b"}}, "spec": {"containers": [{"name": "c", "image": "i"}]}}}})).unwrap();
            create(g, obj::res("nodes"), "", json!({"metadata": {"name": "n1"}})).unwrap();
        }).unwrap();
        hooks("mutating", Some(hook(json!("None"), "Fail", Value::Null)));
        hooks("validating", Some(hook(json!("NoneOnDryRun"), "Fail", Value::Null)));

        let ask = |res: &Res, ns: &str, method: &str, name: Option<&str>, sub: &str, ctype: &str, q: &[(&str, &str)], body: &Value| -> (u16, Value) {
            let r = Req { method: method.into(), path: String::new(), q: q.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(), ctype: ctype.into(), table: false, proto: false, aggregated: None,
                header_if_none_match: None, raw_query: String::new(), body: body.to_string().into_bytes(), parsed: std::cell::RefCell::new(None) };
            act(&st, &r, res, ns, name, sub, &format!("{}/{ns}/", res.store())).map(|(c, b)| (c, serde_json::from_str(&b).unwrap())).unwrap_or_else(|e| (e.0, json!(s(&e.1["message"]))))
        };
        let wrong = std::cell::RefCell::new(Vec::<String>::new());
        let same = |what: &str, got: Value, want: Value| {
            if got != want {
                wrong.borrow_mut().push(format!("{what}:\n    got  {got}\n    want {want}"));
            }
        };
        // What an answer says but for what each write makes anew.
        let plain = |(code, mut v): (u16, Value)| {
            for o in v.get_mut("items").and_then(Value::as_array_mut).map(|l| l.iter_mut().collect::<Vec<_>>()).unwrap_or_default() {
                o["metadata"] = json!({"name": o["metadata"]["name"], "labels": o["metadata"]["labels"]});
            }
            if !v.is_object() {
                return json!([code, v]);
            }
            if v["metadata"].is_object() {
                v["metadata"] = json!({"name": v["metadata"]["name"], "labels": v["metadata"]["labels"], "generation": v["metadata"]["generation"]});
            }
            if let Some(m) = v["spec"].as_object_mut() {
                m.remove("clusterIP");
                m.remove("clusterIPs");
            }
            json!([code, v])
        };
        let (cm, svc, dep) = (obj::res("configmaps"), obj::res("services"), obj::res("deployments"));
        let named = |res: &Res, n: &str, more: Value| {
            let mut o = json!({"apiVersion": res.gv(), "kind": res.kind, "metadata": {"name": n}});
            obj::merge(&mut o, &more, false);
            o
        };
        let bad = json!({"metadata": {"annotations": {"bad": "yes"}}});
        let data = |v: &str| json!({"data": {"k": v}});
        let max = |n: u32| json!({"spec": {"maxReplicas": n, "scaleTargetRef": {"kind": "Deployment", "name": "d", "apiVersion": "apps/v1"}}});
        for (what, res, ns, method, name, sub, ctype, more, body) in [
            ("create", cm, "default", "POST", None, "", JSON, None, named(cm, "new", data("1"))),
            ("create what is there", cm, "default", "POST", None, "", JSON, None, named(cm, "one", data("1"))),
            ("create in no namespace", cm, "nowhere", "POST", None, "", JSON, None, named(cm, "new", data("1"))),
            ("create past a quota", obj::res("secrets"), "default", "POST", None, "", JSON, None, named(obj::res("secrets"), "s2", json!({}))),
            ("create what a policy refuses", cm, "default", "POST", None, "", JSON, None, named(cm, "bad", bad.clone())),
            ("create a service", svc, "default", "POST", None, "", JSON, None, named(svc, "svc2", json!({"spec": {"ports": [{"port": 80}]}}))),
            ("update", cm, "default", "PUT", Some("one"), "", JSON, None, named(cm, "one", data("2"))),
            ("update what is not there", cm, "default", "PUT", Some("none"), "", JSON, None, named(cm, "none", data("2"))),
            ("update to what a policy refuses", cm, "default", "PUT", Some("one"), "", JSON, None, named(cm, "one", bad.clone())),
            ("patch", cm, "default", "PATCH", Some("one"), "", MERGE, None, data("3")),
            ("patch that changes nothing", cm, "default", "PATCH", Some("one"), "", MERGE, None, json!({})),
            ("patch to what a policy refuses", cm, "default", "PATCH", Some("one"), "", MERGE, None, bad.clone()),
            ("patch a service", svc, "default", "PATCH", Some("svc"), "", MERGE, None, json!({"spec": {"type": "ClusterIP", "ports": [{"port": 81}]}})),
            ("patch a service to what a policy refuses", svc, "default", "PATCH", Some("svc"), "", MERGE, None, bad.clone()),
            ("patch a service to an address of nobody", svc, "default", "PATCH", Some("svc"), "", MERGE, None, json!({"spec": {"clusterIP": "8.8.8.8"}})),
            ("scale", dep, "default", "PATCH", Some("dep"), "scale", MERGE, None, json!({"spec": {"replicas": 3}})),
            ("a status", dep, "default", "PATCH", Some("dep"), "status", MERGE, None, json!({"status": {"replicas": 3}})),
            ("apply", cm, "default", "PATCH", Some("one"), "", APPLY_YAML, None, named(cm, "one", data("4"))),
            ("apply what is not there", cm, "default", "PATCH", Some("applied"), "", APPLY_YAML, None, named(cm, "applied", data("4"))),
            ("apply what is not there and a policy refuses", cm, "default", "PATCH", Some("applied-bad"), "", APPLY_YAML, None, named(cm, "applied-bad", bad.clone())),
            ("apply in no namespace", cm, "nowhere", "PATCH", Some("applied"), "", APPLY_YAML, None, named(cm, "applied", data("4"))),
            ("apply a service that is not there", svc, "default", "PATCH", Some("svc3"), "", APPLY_YAML, None, named(svc, "svc3", json!({"spec": {"ports": [{"port": 80}]}}))),
            ("create in another version", gadget, "default", "POST", None, "", JSON, None, named(gadget, "g", max(3))),
            ("patch in another version", gadget, "default", "PATCH", Some("g"), "", MERGE, None, max(4)),
            ("apply in another version what is not there", gadget, "default", "PATCH", Some("g2"), "", APPLY_YAML, None, named(gadget, "g2", max(3))),
            ("create a view", hpa, "default", "POST", None, "", JSON, None, named(hpa, "v", max(3))),
            ("patch a view", hpa, "default", "PATCH", Some("v"), "", MERGE, None, max(4)),
            ("delete", cm, "default", "DELETE", Some("one"), "", JSON, None, json!({})),
            ("delete what is not there", cm, "default", "DELETE", Some("none"), "", JSON, None, json!({})),
            ("delete what a policy keeps", cm, "default", "DELETE", Some("kept"), "", JSON, None, json!({})),
            ("delete those of a label", cm, "default", "DELETE", None, "", JSON, Some(("labelSelector", "set in (going,kept)")), json!({})),
            ("bind", obj::res("pods"), "default", "POST", Some("pod"), "binding", JSON, None, json!({"target": {"kind": "Node", "name": "n1"}})),
            ("bind again", obj::res("pods"), "default", "POST", Some("pod"), "binding", JSON, None, json!({"target": {"kind": "Node", "name": "n1"}})),
        ] {
            let mut q: Vec<(&str, &str)> = more.into_iter().collect();
            let calls = |dry: bool| -> Value {
                got.lock().unwrap().drain(..).map(|r: Value| json!([r["operation"], r["subResource"], r["dryRun"] == dry, r["options"]["dryRun"] == if dry { json!(["All"]) } else { Value::Null }])).collect()
            };
            calls(false);
            let before = st.lock().rv;
            q.push(("dryRun", "All"));
            let dry = plain(ask(res, ns, method, name, sub, ctype, &q, &body));
            let dry_calls = calls(true);
            same(&format!("{what}: writes"), json!(st.lock().rv - before), json!(0));
            if method == "DELETE" {
                // The same, asked in the body (DeleteOptions), as client-go does.
                same(&format!("{what}, asked in the body"), plain(ask(res, ns, method, name, sub, ctype, &more.into_iter().collect::<Vec<_>>(), &json!({"dryRun": ["All"]}))), dry.clone());
                same(&format!("{what}, asked in the body: webhooks"), calls(true), dry_calls.clone());
                same(&format!("{what}, asked in the body: writes"), json!(st.lock().rv - before), json!(0));
            }
            q.pop();
            let real = plain(ask(res, ns, method, name, sub, ctype, &q, &body));
            same(what, dry, real);
            same(&format!("{what}: webhooks"), dry_calls, calls(false));
        }
        // A policy, and a webhook's conditions, may tell a dry run from a write.
        let dry = [("dryRun", "All")];
        same("a policy on request.dryRun", json!(ask(cm, "default", "POST", None, "", JSON, &dry, &named(cm, "real-only", json!({}))).0), json!(422));
        same("the same, for good", json!(ask(cm, "default", "POST", None, "", JSON, &[], &named(cm, "real-only", json!({}))).0), json!(201));
        // A webhook is called for a dry run if it says it has no effect then, whatever its failurePolicy.
        for kind in ["mutating", "validating"] {
            hooks("mutating", None);
            hooks("validating", None);
            let conditions = json!([{"name": "dry", "expression": "request.dryRun"}]);
            hooks(kind, Some(hook(json!("None"), "Fail", conditions)));
            got.lock().unwrap().clear();
            for (i, q) in [&dry[..], &[]].into_iter().enumerate() {
                ask(cm, "default", "PATCH", Some("kept"), "", MERGE, q, &data(&format!("{kind}{i}")));
            }
            same(&format!("{kind}: a condition on request.dryRun"), json!(got.lock().unwrap().len()), json!(1));
            let refused = json!([400, "admission webhook \"h.t.io\" does not support dry run"]);
            let nil = json!([500, "Internal error occurred: failed calling webhook \"h.t.io\": Webhook SideEffects is nil"]);
            for (side, policy, want, calls) in [("Some", "Fail", Some(&refused), 0), ("Some", "Ignore", Some(&refused), 0), ("Unknown", "Fail", Some(&refused), 0), ("", "Fail", Some(&nil), 0), ("", "Ignore", None, 0), ("NoneOnDryRun", "Fail", None, 1)] {
                hooks(kind, Some(hook(if side.is_empty() { Value::Null } else { json!(side) }, policy, Value::Null)));
                got.lock().unwrap().clear();
                let (code, said) = ask(cm, "default", "PATCH", Some("kept"), "", MERGE, &dry, &data(&format!("{side}{policy}")));
                same(&format!("{kind}, sideEffects {side:?}, {policy}"), if code == 200 { json!(200) } else { json!([code, said]) }, want.cloned().unwrap_or(json!(200)));
                same(&format!("{kind}, sideEffects {side:?}, {policy}: calls"), json!(got.lock().unwrap().len()), json!(calls));
                same(&format!("{kind}, sideEffects {side:?}, {policy}, for good"), json!(ask(cm, "default", "PATCH", Some("kept"), "", MERGE, &[], &data(&format!("{side}{policy}"))).0), json!(200));
            }
        }
        let wrong = wrong.into_inner();
        assert!(wrong.is_empty(), "{} wrong:\n{}", wrong.len(), wrong.join("\n"));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// What admission says and changes holds, for the writes that have a way of their own: a Service
    /// (its addresses are given under the lock), a scale, a delete, a binding, an eviction, an apply
    /// that makes a kind stored as another. Who is asked, in which order, of what kind of object.
    #[test]
    fn admission_is_asked_and_heard_as_in_kubernetes() {
        let (st, dir) = store();
        let busy = st.clone();
        // A Service "busy" that changes each time the webhook is asked of it.
        let (url, ca, got) = labelling_webhook(move |ask| {
            if ask["name"] == "busy" {
                busy.write(|g| {
                    let mut o = g.value("services/default/busy").unwrap();
                    o["metadata"]["annotations"]["n"] = json!(util::hex(&util::random(4)));
                    g.put("services/default/busy", o);
                }).unwrap();
            }
        });
        let custom = obj::Custom { store: "gadgets.t.example.com".into(), schema: json!({"type": "object", "x-kubernetes-preserve-unknown-fields": true}), storage: "v1".into(), conversion: Value::Null, versions: 2, columns: crate::table::columns_of(&Value::Null) };
        let gadget: &'static Res = Box::leak(Box::new(Res { group: "t.example.com", version: "v1beta1", name: "gadgets", kind: "Gadget", namespaced: true, short: &[], status: true, scale: false, review: false, custom: Some(Box::leak(Box::new(custom))) }));
        st.write(|g| {
            let of = |ops: Value, resources: Value| json!({"resourceRules": [{"apiGroups": ["*"], "apiVersions": ["*"], "operations": ops, "resources": resources}]});
            create(g, obj::res("validatingadmissionpolicies"), "", json!({"metadata": {"name": "p"}, "spec": {"failurePolicy": "Fail", "matchConstraints": of(json!(["*"]), json!(["*/*"])),
                "validations": [{"expression": "!request.name.startsWith('kept')", "message": "no"}, {"expression": "request.subResource != 'scale' || object.kind == 'Scale' && oldObject.kind == 'Scale' && request.kind.kind == 'Scale'", "message": "not a Scale"}]}})).unwrap();
            create(g, obj::res("validatingadmissionpolicybindings"), "", json!({"metadata": {"name": "p"}, "spec": {"policyName": "p", "validationActions": ["Deny"]}})).unwrap();
            create(g, obj::res("mutatingadmissionpolicies"), "", json!({"metadata": {"name": "m"}, "spec": {"failurePolicy": "Fail", "matchConstraints": of(json!(["UPDATE"]), json!(["services", "deployments/scale"])), "reinvocationPolicy": "Never",
                "matchConditions": [{"name": "asked", "expression": "request.name.startsWith('by-policy')"}],
                "mutations": [{"patchType": "ApplyConfiguration", "applyConfiguration": {"expression": "request.subResource == 'scale' ? {'spec': {'replicas': 2}} : {'metadata': {'annotations': {'policy': 'yes'}}}"}}]}})).unwrap();
            create(g, obj::res("mutatingadmissionpolicybindings"), "", json!({"metadata": {"name": "m"}, "spec": {"policyName": "m"}})).unwrap();
            for (kind, path) in [("mutating", "mutate"), ("validating", "validate")] {
                create(g, obj::res(&format!("{kind}webhookconfigurations")), "", json!({"metadata": {"name": "h"}, "webhooks": [{"name": "h.t.io", "admissionReviewVersions": ["v1"], "sideEffects": "None",
                    "clientConfig": {"url": format!("{url}/{path}"), "caBundle": ca}, "rules": [{"operations": ["*"], "apiGroups": ["*"], "apiVersions": ["*"], "resources": ["*/*"]}]}]})).unwrap();
            }
            for n in ["svc", "other", "busy", "by-policy", "kept"] {
                create(g, obj::res("services"), "default", json!({"metadata": {"name": n, "annotations": {"n": "0"}}, "spec": {"type": if n == "other" { "NodePort" } else { "ClusterIP" }, "ports": [{"port": 80}]}})).unwrap();
            }
            for n in ["dep", "by-policy-dep"] {
                create(g, obj::res("deployments"), "default", json!({"metadata": {"name": n}, "spec": {"selector": {"matchLabels": {"a": "b"}}, "template": {"metadata": {"labels": {"a": "b"}}, "spec": {"containers": [{"name": "c", "image": "i"}]}}}})).unwrap();
            }
            for n in ["pod", "kept", "gone"] {
                create(g, obj::res("pods"), "default", json!({"metadata": {"name": n}, "spec": {"containers": [{"name": "c", "image": "i"}]}})).unwrap();
            }
            for n in ["cm", "patched", "kept"] {
                create(g, obj::res("configmaps"), "default", json!({"metadata": {"name": n}})).unwrap();
            }
            create(g, obj::res("nodes"), "", json!({"metadata": {"name": "n1"}})).unwrap();
            for n in ["g1", "g2", "kept-g"] {
                g.put(&format!("gadgets.t.example.com/default/{n}"), json!({"apiVersion": "t.example.com/v1", "kind": "Gadget", "metadata": {"name": n, "namespace": "default", "uid": n}, "spec": {"size": if n == "g2" { "s" } else { "l" }}}));
            }
        }).unwrap();
        let ask = |res: &Res, method: &str, name: Option<&str>, sub: &str, ctype: &str, q: &[(&str, &str)], body: Value| -> (u16, Value) {
            got.lock().unwrap().clear();
            let r = Req { method: method.into(), path: String::new(), q: q.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(), ctype: ctype.into(), table: false, proto: false, aggregated: None,
                header_if_none_match: None, raw_query: String::new(), body: body.to_string().into_bytes(), parsed: std::cell::RefCell::new(None) };
            act(&st, &r, res, "default", name, sub, &format!("{}/default/", res.store())).map(|(c, b)| (c, serde_json::from_str(&b).unwrap())).unwrap_or_else(|e| (e.0, json!(s(&e.1["message"]))))
        };
        // Who was asked, for what, of which kind; what the webhooks were shown.
        let asked = || -> Vec<String> {
            got.lock().unwrap().iter().map(|r| format!("{} {} {}{} {} {}/{}", s(&r["path"]), s(&r["operation"]), s(&r["resource"]["resource"]), s(&r["subResource"]), s(&r["kind"]["kind"]), s(&r["object"]["kind"]), s(&r["oldObject"]["kind"]))).collect()
        };
        let wrong = std::cell::RefCell::new(Vec::<String>::new());
        let same = |what: &str, got: Value, want: Value| {
            if got != want {
                wrong.borrow_mut().push(format!("{what}:\n    got  {got}\n    want {want}"));
            }
        };
        let both = |what: &str| json!([format!("/mutate {what}"), format!("/validate {what}")]);
        let stored = |k: &str| st.get(k).map_or(Value::Null, |o| o.value());
        let (svc, dep, pods, cm) = (obj::res("services"), obj::res("deployments"), obj::res("pods"), obj::res("configmaps"));
        let dry = [("dryRun", "All")];

        // A Service: what the webhook changed is there, with the addresses.
        let ip = stored("services/default/svc")["spec"]["clusterIP"].clone();
        let port = |p: u32| json!({"spec": {"ports": [{"port": p}]}});
        let before = st.lock().rv;
        same("a Service patched, tried", ask(svc, "PATCH", Some("svc"), "", MERGE, &dry, port(81)).1["metadata"]["labels"].clone(), json!({"hooked": "yes"}));
        same("a Service patched, tried: writes", json!(st.lock().rv - before), json!(0));
        let (code, said) = ask(svc, "PATCH", Some("svc"), "", MERGE, &[], port(81));
        same("a Service patched: asked", json!(asked()), both("UPDATE services Service Service/Service"));
        let now = stored("services/default/svc");
        same("a Service patched", json!([code, said["metadata"]["labels"], now["metadata"]["labels"], now["spec"]["ports"][0]["port"], now["spec"]["clusterIP"]]), json!([200, {"hooked": "yes"}, {"hooked": "yes"}, 81, ip]));
        let before = st.lock().rv;
        same("a Service patched with nothing", json!([ask(svc, "PATCH", Some("svc"), "", MERGE, &[], port(81)).0, st.lock().rv - before]), json!([200, 0]));
        let (code, said) = ask(svc, "PUT", Some("svc"), "", JSON, &[], json!({"apiVersion": "v1", "kind": "Service", "metadata": {"name": "svc"}, "spec": {"type": "NodePort", "ports": [{"port": 82}]}}));
        same("a Service updated", json!([code, said["metadata"]["labels"], said["spec"]["clusterIP"], said["spec"]["ports"][0]["nodePort"].as_u64().is_some_and(|p| p >= 30000)]), json!([200, {"hooked": "yes"}, ip, true]));
        let taken = stored("services/default/other")["spec"]["ports"][0]["nodePort"].clone();
        let (code, _) = ask(svc, "PATCH", Some("svc"), "", MERGE, &[], json!({"spec": {"ports": [{"port": 82, "nodePort": taken}]}}));
        same("a Service given another's port", json!([code, stored("services/default/svc")["spec"]["ports"][0]["nodePort"] == taken]), json!([422, false]));
        same("a Service changed by a policy", json!([ask(svc, "PATCH", Some("by-policy"), "", MERGE, &[], port(81)).0, stored("services/default/by-policy")["metadata"]["annotations"]]), json!([200, {"n": "0", "policy": "yes"}]));
        // Never written without what the webhook changed: the client is to try again.
        let (code, said) = ask(svc, "PATCH", Some("busy"), "", MERGE, &[], port(81));
        same("a Service that never stays the same", json!([code, s(&said).ends_with("please apply your changes to the latest version and try again"), stored("services/default/busy")["spec"]["ports"][0]["port"]]), json!([409, true, 80]));

        // A scale: a Scale is asked about, and what is left of it is done.
        let to = |n: u32| json!({"spec": {"replicas": n}});
        let replicas = |n: &str| stored(&format!("deployments/default/{n}"))["spec"]["replicas"].clone();
        same("a scale, tried", json!([ask(dep, "PATCH", Some("dep"), "scale", MERGE, &dry, to(9)).1["spec"]["replicas"], replicas("dep")]), json!([4, 1]));
        let (code, said) = ask(dep, "PATCH", Some("dep"), "scale", MERGE, &[], to(9));
        same("a scale", json!([code, said["kind"], said["spec"]["replicas"], replicas("dep")]), json!([200, "Scale", 4, 4]));
        same("a scale: asked", json!(asked()), both("UPDATE deploymentsscale Scale Scale/Scale"));
        same("a scale: the kind", got.lock().unwrap().first().map_or(Value::Null, |r| json!([r["kind"], r["resource"]["group"]])), json!([{"group": "autoscaling", "version": "v1", "kind": "Scale"}, "apps"]));
        same("a scale to 0", json!([ask(dep, "PATCH", Some("dep"), "scale", MERGE, &[], to(0)).0, replicas("dep")]), json!([200, 0]));
        same("a scale changed by a policy", json!([ask(dep, "PATCH", Some("by-policy-dep"), "scale", MERGE, &[], to(3)).0, replicas("by-policy-dep")]), json!([200, 2]));

        // A delete: all are asked, with what goes; there is nothing to change in it.
        same("a delete", json!([ask(cm, "DELETE", Some("cm"), "", JSON, &[], json!({})).0, stored("configmaps/default/cm")]), json!([200, null]));
        same("a delete: asked", json!(asked()), both("DELETE configmaps ConfigMap /ConfigMap"));
        same("a delete a webhook changes", { let (code, said) = ask(cm, "DELETE", Some("patched"), "", JSON, &[], json!({})); json!([code, said, stored("configmaps/default/patched").is_null()]) },
            json!([500, "Internal error occurred: admission webhook \"h.t.io\" attempted to modify the object, which is not supported for this operation", false]));

        // The policies speak before the validating webhooks, which are not asked of what is refused.
        same("refused by a policy", json!(ask(cm, "PATCH", Some("kept"), "", MERGE, &[], json!({"data": {"a": "b"}})).0), json!(422));
        same("refused by a policy: asked", json!(asked()), json!(["/mutate UPDATE configmaps ConfigMap ConfigMap/ConfigMap"]));

        // A binding, an eviction.
        let bind = json!({"target": {"kind": "Node", "name": "n1"}});
        same("a binding refused", json!([ask(pods, "POST", Some("kept"), "binding", JSON, &[], bind.clone()).0, stored("pods/default/kept")["spec"]["nodeName"]]), json!([422, null]));
        same("a binding", json!([ask(pods, "POST", Some("pod"), "binding", JSON, &[], bind).0, stored("pods/default/pod")["spec"]["nodeName"]]), json!([201, "n1"]));
        same("a binding: asked", json!(asked()), both("CREATE podsbinding Binding Binding/"));
        same("an eviction refused", json!([ask(pods, "POST", Some("kept"), "eviction", JSON, &[], json!({})).0, stored("pods/default/kept").is_null()]), json!([422, false]));
        same("an eviction", json!([ask(pods, "POST", Some("gone"), "eviction", JSON, &[], json!({"metadata": {"name": "gone"}})).0, stored("pods/default/gone")]), json!([201, null]));
        same("an eviction: asked", json!(asked()), both("CREATE podseviction Eviction Eviction/"));

        // Kinds stored as another: made by an apply, deleted by a field of theirs.
        for (res, o, k) in [("horizontalpodautoscalers", json!({"apiVersion": "autoscaling/v1", "kind": "HorizontalPodAutoscaler", "metadata": {"name": "a"}, "spec": {"maxReplicas": 3, "targetCPUUtilizationPercentage": 50, "scaleTargetRef": {"kind": "Deployment", "name": "d", "apiVersion": "apps/v1"}}}), "horizontalpodautoscalers/default/a"),
            ("events", json!({"apiVersion": "events.k8s.io/v1", "kind": "Event", "metadata": {"name": "a"}, "eventTime": "2026-12-30T10:00:00.000000Z", "reason": "R", "action": "A", "type": "Normal", "note": "n", "reportingController": "t.io/c", "reportingInstance": "i", "regarding": {"kind": "Pod", "namespace": "default", "name": "p"}}), "events/default/a")] {
            let view = obj::all().find(|r| r.name == res && r.gv() == s(&o["apiVersion"])).unwrap();
            let (code, said) = ask(view, "PATCH", Some("a"), "", APPLY_YAML, &dry, o.clone());
            same(&format!("{res} applied, tried"), json!([code, said["apiVersion"], stored(k)]), json!([201, o["apiVersion"], null]));
            let (code, said) = ask(view, "PATCH", Some("a"), "", APPLY_YAML, &[], o.clone());
            same(&format!("{res} applied"), json!([code, said["apiVersion"], stored(k)["metadata"]["labels"], stored(k)["metadata"]["namespace"]]), json!([201, o["apiVersion"], {"hooked": "yes"}, "default"]));
            same(&format!("{res} applied again"), json!(ask(view, "PATCH", Some("a"), "", APPLY_YAML, &[], o).0), json!(200));
            same(&format!("{res} patched, not there"), json!(ask(view, "PATCH", Some("none"), "", MERGE, &[], json!({"metadata": {"labels": {"a": "b"}}})).0), json!(404));
        }
        let left = || json!(st.lock().list("gadgets.t.example.com/").map(|(k, _)| k.to_string()).collect::<Vec<_>>());
        let (code, said) = ask(gadget, "DELETE", None, "", JSON, &[("fieldSelector", "spec.size=l")], json!({}));
        same("those of a field deleted", json!([code, said["items"].as_array().map(Vec::len), left()]), json!([200, 1, ["gadgets.t.example.com/default/g2", "gadgets.t.example.com/default/kept-g"]]));

        let wrong = wrong.into_inner();
        assert!(wrong.is_empty(), "{} wrong:\n{}", wrong.len(), wrong.join("\n"));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// What a webhook changes in an update leaves the rest of the object as any update does: its
    /// status, its uid, its generation but for a new spec.
    #[test]
    fn a_webhook_that_changes_an_update_keeps_the_rest_of_the_object() {
        let (st, dir) = store();
        let (url, ca, _) = labelling_webhook(|_| {});
        let running = json!({"phase": "Running", "podIP": "10.0.0.9", "conditions": [{"type": "Ready", "status": "True"}]});
        let ready = json!({"readyReplicas": 1, "replicas": 1, "observedGeneration": 1});
        let objects = [("pods", "web", json!({"containers": [{"name": "c", "image": "i"}]}), running),
            ("deployments", "web", json!({"replicas": 1, "selector": {"matchLabels": {"a": "b"}}, "template": {"metadata": {"labels": {"a": "b"}}, "spec": {"containers": [{"name": "c", "image": "i"}]}}}), ready.clone()),
            ("deployments", "meddled", json!({"replicas": 1, "selector": {"matchLabels": {"a": "b"}}, "template": {"metadata": {"labels": {"a": "b"}}, "spec": {"containers": [{"name": "c", "image": "i"}]}}}), ready),
            ("services", "web", json!({"type": "LoadBalancer", "ports": [{"port": 80}]}), json!({"loadBalancer": {"ingress": [{"ip": "192.0.2.1"}]}}))];
        st.write(|g| {
            create(g, obj::res("mutatingwebhookconfigurations"), "", json!({"metadata": {"name": "h"}, "webhooks": [{"name": "h.t.io", "admissionReviewVersions": ["v1"], "sideEffects": "None",
                "clientConfig": {"url": format!("{url}/mutate"), "caBundle": ca}, "rules": [{"operations": ["*"], "apiGroups": ["*"], "apiVersions": ["*"], "resources": ["*/*"]}]}]})).unwrap();
            for (res, n, spec, status) in &objects {
                create(g, obj::res(res), "default", json!({"metadata": {"name": n}, "spec": spec})).unwrap();
                let k = format!("{res}/default/{n}");
                let mut o = g.value(&k).unwrap();
                o["status"] = status.clone();
                g.put(&k, o);
            }
        }).unwrap();
        let ask = |res: &str, n: &str, sub: &str, body: Value| -> Value {
            let r = Req { method: "PATCH".into(), path: String::new(), q: Default::default(), ctype: MERGE.into(), table: false, proto: false, aggregated: None,
                header_if_none_match: None, raw_query: String::new(), body: body.to_string().into_bytes(), parsed: std::cell::RefCell::new(None) };
            let k = format!("{res}/default/{n}");
            act(&st, &r, obj::res(res), "default", Some(n), sub, &format!("{res}/default/")).unwrap_or_else(|e| panic!("{k} {sub}: {} {}", e.0, e.1));
            st.get(&k).unwrap().value()
        };
        let mut wrong = Vec::new();
        for (res, n, _, status) in &objects {
            let was = st.get(&format!("{res}/default/{n}")).unwrap().value();
            let mut same = |what: &str, now: &Value, status: &Value, generation: i64| {
                let (got, want) = (json!([now["metadata"]["labels"]["hooked"], now["metadata"]["uid"], now["metadata"]["generation"], now["status"]]), json!(["yes", was["metadata"]["uid"], generation, status]));
                if got != want {
                    wrong.push(format!("{res} {n}, {what}:\n    got  {got}\n    want {want}"));
                }
            };
            same("annotated", &ask(res, n, "", json!({"metadata": {"annotations": {"a": "b"}}})), status, 1);
            if *res == "deployments" {
                same("given another spec", &ask(res, n, "", json!({"spec": {"paused": true}})), status, 2);
            }
            let mut other = status.clone();
            other["conditions"] = json!([{"type": "Other", "status": "True"}]);
            same("given another status", &ask(res, n, "status", json!({"status": other})), &other, if *res == "deployments" { 2 } else { 1 });
        }
        assert!(wrong.is_empty(), "{} wrong:\n{}", wrong.len(), wrong.join("\n"));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// What anyone can send is bounded before it is read whole: a request's headers, and how deep
    /// a body nests (the thread that reads it has a small stack, and its overflow ends the server).
    #[test]
    fn headers_and_nesting_are_bounded() {
        let (st, dir) = store();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || serve(Server { st, tls: None, token: None }, listener));
        // Groups without end, to the byte that passes the bound.
        let start = "GET /version HTTP/1.1\r\n";
        let group = format!("Impersonate-Group: {}\r\n", "g".repeat(8000));
        let head = format!("{start}{}", group.repeat(MAX_HEAD / group.len() + 1));
        let (answer, body) = http(addr, &head);
        assert!(answer.starts_with("HTTP/1.1 431 "), "{answer}");
        assert!(String::from_utf8_lossy(&body).contains("over 1 MiB"));
        // The most Kubernetes clients send is far below.
        assert!(http(addr, &format!("{start}{}\r\n", group.repeat(20))).0.starts_with("HTTP/1.1 200 "));
        let toon: String = (0..500).map(|i| format!("{}a:\n", "  ".repeat(i))).collect();
        for (ctype, body) in [("application/toml", format!("spec.{}a = 1", "a.".repeat(5000))), ("application/toon", toon)] {
            let (answer, said) = http(addr, &format!("POST /apis/authorization.k8s.io/v1/selfsubjectaccessreviews HTTP/1.1\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\n\r\n{body}", body.len()));
            assert!(answer.starts_with("HTTP/1.1 400 "), "{ctype}: {answer}");
            assert!(String::from_utf8_lossy(&said).contains("max depth"), "{ctype}");
        }
        assert!(http(addr, "GET /version HTTP/1.1\r\n\r\n").0.starts_with("HTTP/1.1 200 "), "the server goes on");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Objects sent in YAML, TOML and TOON become what JSON would have made; answers come in
    /// the format the client accepts first; errors and watches stay JSON.
    #[test]
    fn bodies_and_answers_in_each_format() {
        use crate::formats::Format;
        let (st, dir) = store();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || serve(Server { st, tls: None, token: None }, listener));
        let send = |method: &str, path: &str, headers: &str, body: &str| {
            let (head, body) = http(addr, &format!("{method} {path} HTTP/1.1\r\nHost: kib\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()));
            (head.lines().next().unwrap_or("").to_string(), head.lines().find_map(|l| l.strip_prefix("Content-Type: ")).unwrap_or("").to_string(), String::from_utf8(body).unwrap())
        };
        let cm = |name: &str| json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name, "labels": {"app": "web"}},
            "data": {"port": "8080", "script": "echo one\necho two\n"}, "binaryData": {}});
        for (f, ctype) in [(Format::Yaml, "application/yaml"), (Format::Toml, "application/toml"), (Format::Toon, "application/toon"), (Format::Toon, "text/toon")] {
            let name = format!("cm-{}", ctype.replace('/', "-"));
            let text = crate::formats::write(&cm(&name), f).unwrap();
            let (status, ctype_back, body) = send("POST", "/api/v1/namespaces/default/configmaps", &format!("Content-Type: {ctype}\r\n"), &text);
            assert_eq!((status.as_str(), ctype_back.as_str()), ("HTTP/1.1 201 Created", "application/json"), "{body}");
            let made: Value = serde_json::from_str(&body).unwrap();
            assert_eq!((&made["data"], &made["metadata"]["labels"]), (&cm(&name)["data"], &cm(&name)["metadata"]["labels"]), "{ctype}");
            // An update in the format, by PUT.
            let mut changed = made.clone();
            changed["data"]["port"] = json!("9090");
            let (status, _, body) = send("PUT", &format!("/api/v1/namespaces/default/configmaps/{name}"), &format!("Content-Type: {ctype}\r\n"), &crate::formats::write(&changed, f).unwrap());
            assert_eq!(status, "HTTP/1.1 200 OK", "{body}");
            assert_eq!(serde_json::from_str::<Value>(&body).unwrap()["data"]["port"], "9090");
        }
        // A body that is not what it says: 400, in JSON.
        let (status, ctype, body) = send("POST", "/api/v1/namespaces/default/configmaps", "Content-Type: application/toml\r\n", "a = \nb");
        assert_eq!((status.as_str(), ctype.as_str()), ("HTTP/1.1 400 Error", "application/json"));
        assert!(body.contains("error converting application/toml to JSON: line 1: expected a value"), "{body}");
        // Answers in the format asked for: one object, a list; JSON by default and for errors.
        let one = "/api/v1/namespaces/default/configmaps/cm-application-yaml";
        let (_, _, json_text) = send("GET", one, "", "");
        let stored: Value = serde_json::from_str(&json_text).unwrap();
        for (accept, f) in [("application/yaml", Format::Yaml), ("application/toml", Format::Toml), ("application/toon", Format::Toon), ("text/toon, application/json", Format::Toon)] {
            let (status, ctype, body) = send("GET", one, &format!("Accept: {accept}\r\n"), "");
            assert_eq!((status.as_str(), ctype.as_str()), ("HTTP/1.1 200 OK", f.media()));
            assert_eq!(crate::formats::parse(&body, f).unwrap(), stored, "{accept}:\n{body}");
            let (_, ctype, body) = send("GET", "/api/v1/namespaces/default/configmaps", &format!("Accept: {accept}\r\n"), "");
            assert_eq!(ctype, f.media());
            assert_eq!(crate::formats::objects(&body, f).unwrap().len(), 4, "{body}");
            let (status, ctype, _) = send("GET", "/api/v1/namespaces/default/configmaps/none", &format!("Accept: {accept}\r\n"), "");
            assert_eq!((status.as_str(), ctype.as_str()), ("HTTP/1.1 404 Error", "application/json"));
        }
        assert!(send("GET", one, "Accept: application/yaml\r\n", "").2.starts_with("apiVersion: v1\nbinaryData: {}\ndata:\n  port: \"9090\"\n  script: |\n    echo one\n    echo two\nkind: ConfigMap\n"));
        assert_eq!(send("GET", one, "Accept: application/json, application/yaml\r\n", "").1, "application/json");
        // Server-side apply in YAML, as kubectl apply --server-side sends it.
        let (status, _, body) = send("PATCH", "/api/v1/namespaces/default/configmaps/applied?fieldManager=kib", "Content-Type: application/apply-patch+yaml\r\n",
            "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: applied\ndata:\n  k: v\n");
        assert_eq!(status, "HTTP/1.1 201 Created", "{body}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The API over a real connection, byte for byte: who is let in, what they may do, and the
    /// answers in JSON and protobuf, small and large.
    #[test]
    fn requests_are_answered_to_the_byte() {
        let (st, dir) = store();
        crate::sa::init(&dir).unwrap();
        let pod = |name: &str| json!({"metadata": {"name": name, "labels": {"app": if name == "p3" { "db" } else { "web" }}, "annotations": {"pad": "x".repeat(3000)}}, "spec": {"containers": [{"name": "c", "image": "busybox"}], "automountServiceAccountToken": false}});
        let raws: Vec<O> = st.write(|g| {
            crate::rbac::bootstrap(g);
            let role = json!({"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "view"});
            create(g, obj::res("rolebindings"), "default", json!({"metadata": {"name": "view"}, "roleRef": role, "subjects": [{"kind": "ServiceAccount", "name": "reader"}]})).unwrap();
            // The accounts the tokens are of, with the uid they carry (a token outlives no account).
            for account in ["reader", "other"] {
                create(g, obj::res("serviceaccounts"), "default", json!({"metadata": {"name": account}})).unwrap();
                let k = key("serviceaccounts", "default", account);
                let mut sa = g.value(&k).unwrap();
                sa["metadata"]["uid"] = json!("u");
                g.put(&k, sa);
            }
            (0..30).map(|i| create(g, obj::res("pods"), "", pod(&format!("p{i}"))).unwrap()).collect()
        }).unwrap();
        // view takes its rules from the roles aggregated into it.
        st.write(crate::rbac::aggregate).unwrap();
        let rv = st.lock().rv;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let sv = Server { st: st.clone(), tls: None, token: Some("secret".into()) };
        std::thread::spawn(move || serve(sv, listener));
        let token = |account: &str| crate::sa::issue(&crate::sa::Binding { namespace: "default", account, account_uid: "u", pod: None, node: None, secret: None }, &[crate::sa::issuer().to_string()], 3600).unwrap().0;
        let get = |path: &str, headers: &str| http(addr, &format!("GET {path} HTTP/1.1\r\nHost: kib\r\n{headers}Connection: close\r\n\r\n"));
        let head = |code: &str, ctype: &str, len: usize| format!("HTTP/1.1 {code}\r\nContent-Type: {ctype}\r\nCache-Control: no-cache, private\r\nContent-Length: {len}\r\n\r\n");
        let admin = "Authorization: Bearer secret\r\n";
        let proto = "Accept: application/vnd.kubernetes.protobuf,application/json\r\n";
        let status = |code: u16, reason: &str, msg: &str| fail(code, reason, msg).1.to_string();

        // One object: its text as stored; in protobuf for a client that takes it.
        let raw = &raws[3].raw;
        assert_eq!(get("/api/v1/namespaces/default/pods/p3", admin), (head("200 OK", "application/json", raw.len()), raw.as_bytes().to_vec()));
        let bytes = crate::proto::encode_raw(raw, "Pod", "v1").unwrap();
        assert_eq!(get("/api/v1/namespaces/default/pods/p3", &format!("{admin}{proto}")), (head("200 OK", "application/vnd.kubernetes.protobuf", bytes.len()), bytes));
        // Header names in any case, values trimmed, the path and the query percent-encoded.
        assert_eq!(get("/api/v1/namespaces/default/pods/p%33?pretty=", "aUTHORIZATION:   Bearer secret  \r\nX-Other: 1\r\n").1, raw.as_bytes());

        // Lists stay JSON whatever is accepted: over 64 kB of them, and a few selected by label.
        let list = |items: &[&O]| format!("{{\"kind\":\"PodList\",\"apiVersion\":\"v1\",\"metadata\":{{\"resourceVersion\":\"{rv}\"}},\"items\":[{}]}}", items.iter().map(|o| &*o.raw).collect::<Vec<_>>().join(","));
        let mut sorted: Vec<&O> = raws.iter().collect();
        sorted.sort_by_key(|o| o.value()["metadata"]["name"].as_str().unwrap().to_string());
        let all = list(&sorted);
        assert!(all.len() > 64 << 10);
        for accept in ["", proto] {
            assert_eq!(get("/api/v1/namespaces/default/pods", &format!("{admin}{accept}")), (head("200 OK", "application/json", all.len()), all.clone().into_bytes()));
            let some = list(&[&raws[3]]);
            assert_eq!(get("/api/v1/pods?labelSelector=app%3Ddb&fieldSelector=metadata.namespace%3Ddefault", &format!("{admin}{accept}")), (head("200 OK", "application/json", some.len()), some.into_bytes()));
        }

        // Who is let in: the server's token, a service account's this server signed; nobody else.
        let denied = status(401, "Unauthorized", "Unauthorized");
        for headers in ["", "Authorization: Bearer nope\r\n", "Authorization: Bearer a.b.c\r\n", "Authorization: secret\r\n"] {
            assert_eq!(get("/api/v1/namespaces/default/pods/p3", headers), (head("401 Error", "application/json", denied.len()), denied.clone().into_bytes()), "{headers}");
        }
        assert_eq!(get("/healthz", ""), (head("200 OK", "text/plain; charset=utf-8", 2), b"ok".to_vec()));
        // What a service account may do is what its bindings say.
        let reader = format!("Authorization: Bearer {}\r\n", token("reader"));
        assert_eq!(get("/api/v1/namespaces/default/pods/p3", &reader).1, raw.as_bytes());
        assert_eq!(get("/api/v1/namespaces/default/pods", &format!("{reader}{proto}")).1, all.as_bytes());
        let no = status(403, "Forbidden", "nodes is forbidden: User \"system:serviceaccount:default:reader\" cannot list resource \"nodes\" in API group \"\" at the cluster scope");
        assert_eq!(get("/api/v1/nodes", &reader), (head("403 Error", "application/json", no.len()), no.into_bytes()));
        let other = format!("Authorization: Bearer {}\r\n", token("other"));
        let no = status(403, "Forbidden", "pods \"p3\" is forbidden: User \"system:serviceaccount:default:other\" cannot get resource \"pods\" in API group \"\" in the namespace \"default\"");
        assert_eq!(get("/api/v1/namespaces/default/pods/p3", &other), (head("403 Error", "application/json", no.len()), no.into_bytes()));
        // The admin acting as another is that other; acting as itself it may do all.
        let no = status(403, "Forbidden", "pods \"p3\" is forbidden: User \"jane\" cannot get resource \"pods\" in API group \"\" in the namespace \"default\"");
        assert_eq!(get("/api/v1/namespaces/default/pods/p3", &format!("{admin}Impersonate-User: jane\r\n")).1, no.as_bytes());
        assert_eq!(get("/api/v1/namespaces/default/pods/p3", &format!("{admin}Impersonate-User: system:serviceaccount:default:reader\r\nImpersonate-Group: system:serviceaccounts\r\n")).1, raw.as_bytes());
        let no = status(400, "BadRequest", "requested impersonation without a user");
        assert_eq!(get("/api/v1/namespaces/default/pods/p3", &format!("{admin}Impersonate-Group: devs\r\n")).1, no.as_bytes());
        assert_eq!(get("/api/v1/nodes", admin).1, format!("{{\"kind\":\"NodeList\",\"apiVersion\":\"v1\",\"metadata\":{{\"resourceVersion\":\"{rv}\"}},\"items\":[]}}").as_bytes());

        // Who a request is of, as it is told when it asks: the admin too, though nothing is made of it until then.
        let me = |headers: &str| {
            let answer = http(addr, &format!("POST /apis/authentication.k8s.io/v1/selfsubjectreviews HTTP/1.1\r\n{headers}Content-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"));
            serde_json::from_slice::<Value>(&answer.1).unwrap()["status"]["userInfo"].to_string()
        };
        assert_eq!(me(admin), "{\"groups\":[\"system:masters\",\"system:authenticated\"],\"username\":\"kib-admin\"}");
        assert_eq!(me(&format!("{admin}Impersonate-User: jane\r\n")), "{\"groups\":[\"system:authenticated\"],\"username\":\"jane\"}");
        assert!(me(&reader).starts_with("{\"extra\":{\"authentication.kubernetes.io/credential-id\":[\"JTI="), "{}", me(&reader));
        assert!(me(&reader).ends_with("\"groups\":[\"system:serviceaccounts\",\"system:serviceaccounts:default\",\"system:authenticated\"],\"uid\":\"u\",\"username\":\"system:serviceaccount:default:reader\"}"));
        assert_eq!(me(admin), me("Authorization: Bearer secret\r\nImpersonate-User: kib-admin\r\nImpersonate-Group: system:masters\r\nImpersonate-Group: system:authenticated\r\n"));

        // Two requests on one connection, the second with a body announced by Expect.
        let mut c = TcpStream::connect(addr).unwrap();
        let body = "{\"metadata\":{\"name\":\"cm\"},\"data\":{\"k\":\"v\"}}";
        c.write_all(format!("GET /api/v1/namespaces/default/pods/p3 HTTP/1.1\r\n{admin}\r\nPOST /api/v1/namespaces/default/configmaps?fieldValidation=Strict HTTP/1.1\r\n{admin}Content-Type: application/json\r\nExpect: 100-continue\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).unwrap();
        let mut answers = String::new();
        c.read_to_string(&mut answers).unwrap();
        let made = st.get("configmaps/default/cm").unwrap();
        assert_eq!(answers, format!("{}{raw}HTTP/1.1 100 Continue\r\n\r\n{}{}", head("200 OK", "application/json", raw.len()), head("201 Created", "application/json", made.raw.len()), made.raw));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Watches over real connections, byte for byte: what is there first (more than 64 kB of
    /// it), then one write's changes, in JSON, selected by label, and in protobuf.
    #[test]
    fn a_watch_sends_what_is_and_what_comes() {
        let (st, dir) = store();
        let pod = |i: usize| json!({"metadata": {"name": format!("p{i:02}"), "labels": {"app": if i == 3 { "db" } else { "web" }}, "annotations": {"pad": "x".repeat(3000)}},
            "spec": {"containers": [{"name": "c", "image": "busybox"}], "automountServiceAccountToken": false}});
        let raws: Vec<O> = st.write(|g| (0..30).map(|i| create(g, obj::res("pods"), "", pod(i)).unwrap()).collect()).unwrap();
        let rv = st.lock().rv;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let sv = Server { st: st.clone(), tls: None, token: Some("secret".into()) };
        std::thread::spawn(move || serve(sv, listener));
        let open = |query: &str, accept: &str| {
            let mut c = TcpStream::connect(addr).unwrap();
            c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
            c.write_all(format!("GET /api/v1/namespaces/default/pods?watch=true{query} HTTP/1.1\r\nAuthorization: Bearer secret\r\n{accept}\r\n").as_bytes()).unwrap();
            c
        };
        let expect = |c: &mut TcpStream, what: &str, want: Vec<u8>| {
            let mut got = vec![0; want.len()];
            c.read_exact(&mut got).unwrap();
            assert!(got == want, "{what}: {:?}\ninstead of {:?}", String::from_utf8_lossy(&got[..got.len().min(300)]), String::from_utf8_lossy(&want[..want.len().min(300)]));
        };
        let head = |ctype: &str| format!("HTTP/1.1 200 OK\r\nContent-Type: {ctype}\r\nCache-Control: no-cache, private\r\nTransfer-Encoding: chunked\r\n\r\n").into_bytes();
        let chunked = |data: Vec<u8>| [format!("{:x}\r\n", data.len()).as_bytes(), &data, b"\r\n"].concat();
        let json_events = |events: &[(&str, &str)]| events.iter().map(|(kind, raw)| format!("{{\"type\":\"{kind}\",\"object\":{raw}}}\n")).collect::<String>().into_bytes();
        let frames = |events: &[(&str, &str)]| {
            let mut out = Vec::new();
            for (kind, raw) in events {
                crate::proto::watch_frame(kind, &crate::proto::encode_raw(raw, "Pod", "v1").unwrap(), &mut out);
            }
            out
        };
        let added: Vec<(&str, &str)> = raws.iter().map(|o| ("ADDED", &*o.raw)).collect();
        assert!(json_events(&added).len() > 64 << 10);

        let mut all = open("", "");
        expect(&mut all, "everything first", [head("application/json"), chunked(json_events(&added))].concat());
        let mut some = open("&labelSelector=app%3Ddb", "Accept: application/json\r\n");
        expect(&mut some, "the selected first", [head("application/json"), chunked(json_events(&added[3..4]))].concat());
        let mut one = open("&fieldSelector=metadata.name%3Dp29", "");
        expect(&mut one, "the named first", [head("application/json"), chunked(json_events(&added[29..]))].concat());
        let mut pb = open("", "Accept: application/vnd.kubernetes.protobuf;stream=watch,application/json\r\n");
        expect(&mut pb, "everything first, in protobuf", [head("application/vnd.kubernetes.protobuf;stream=watch"), chunked(frames(&added))].concat());
        let mut from = open(&format!("&resourceVersion={rv}"), "");
        expect(&mut from, "nothing first from a version", head("application/json"));

        // One write: a pod enters the selection, one leaves it, one is deleted.
        let (entered, left, gone) = st.write(|g| {
            let mut relabel = |name: &str, app: &str| {
                let mut v = g.value(&format!("pods/default/{name}")).unwrap();
                v["metadata"]["labels"]["app"] = json!(app);
                g.put(&format!("pods/default/{name}"), v).0
            };
            (relabel("p00", "db"), relabel("p03", "web"), g.del("pods/default/p29").unwrap().0.to_string())
        }).unwrap();
        let changes = [("MODIFIED", &*entered.raw), ("MODIFIED", &*left.raw), ("DELETED", gone.as_str())];
        expect(&mut all, "the changes", chunked(json_events(&changes)));
        expect(&mut from, "the changes, from a version", chunked(json_events(&changes)));
        expect(&mut some, "the selection's changes", chunked(json_events(&[("ADDED", &*entered.raw), ("DELETED", &*left.raw)])));
        expect(&mut one, "the named one's end", chunked(json_events(&changes[2..])));
        expect(&mut pb, "the changes, in protobuf", chunked(frames(&changes)));
        // A live burst larger than the 64 KiB flush threshold streams intact across chunks.
        let burst: Vec<O> = st.write(|g| (30..55).map(|i| create(g, obj::res("pods"), "", pod(i)).unwrap()).collect()).unwrap();
        let want: Vec<(&str, &str)> = burst.iter().map(|o| ("ADDED", &*o.raw)).collect();
        let want_bytes = json_events(&want);
        assert!(want_bytes.len() > 64 << 10);
        let mut rd = std::io::BufReader::new(&mut from);
        let mut got = Vec::new();
        while got.len() < want_bytes.len() {
            let mut sz = String::new();
            std::io::BufRead::read_line(&mut rd, &mut sz).unwrap();
            let n = usize::from_str_radix(sz.trim(), 16).unwrap();
            let at = got.len();
            got.resize(at + n, 0);
            std::io::Read::read_exact(&mut rd, &mut got[at..]).unwrap();
            let mut crlf = [0u8; 2];
            std::io::Read::read_exact(&mut rd, &mut crlf).unwrap();
            assert_eq!(&crlf, b"\r\n");
        }
        assert_eq!(got, want_bytes);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Runs `f` on a store at rest, then on one that never is (in a cluster the leader's Leases
    /// alone are written every two seconds), with what opens a watch of its pods: the client's
    /// end of the connection, the answer's head read, and how the watch ended, once it has.
    fn watching_pods(f: impl Fn(&Store, &dyn Fn(&[(&str, &str)]) -> (TcpStream, std::sync::mpsc::Receiver<bool>), &str)) {
        for busy in [false, true] {
            let (st, dir) = store();
            let stop = Arc::new(std::sync::atomic::AtomicBool::new(!busy));
            let (st2, stop2) = (st.clone(), stop.clone());
            let writer = std::thread::spawn(move || while !stop2.load(std::sync::atomic::Ordering::Relaxed) {
                st2.write(|g| g.put("leases/kube-system/l", json!({"metadata": {"name": "l", "namespace": "kube-system"}})).0).unwrap();
                std::thread::sleep(Duration::from_millis(20));
            });
            f(&st, &|q| {
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                let mut c = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
                c.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
                let (raw, st, (tx, ended)) = (listener.accept().unwrap().0, st.clone(), std::sync::mpsc::channel());
                let r = Req { method: "GET".into(), path: String::new(), q: q.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(), ctype: String::new(), table: false, proto: false,
                    aggregated: None, header_if_none_match: None, raw_query: String::new(), body: Vec::new(), parsed: std::cell::RefCell::new(None) };
                std::thread::spawn(move || {
                    if let Ok(kept) = watch(&mut &raw, &raw, &st, &r, obj::res("pods"), "pods/", &Filter { labels: Vec::new(), fields: Vec::new() }) {
                        let _ = tx.send(kept);
                    }
                });
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    let mut b = [0];
                    c.read_exact(&mut b).unwrap();
                    head.push(b[0]);
                }
                (c, ended)
            }, if busy { "while others write" } else { "at rest" });
            stop.store(true, std::sync::atomic::Ordering::Relaxed);
            writer.join().unwrap();
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }

    #[test]
    fn a_client_that_left_is_seen_at_the_first_look() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        for (unread, half) in [(false, false), (true, false), (false, true)] {
            let c = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let mut raw = listener.accept().unwrap().0;
            assert!(!left(&raw).unwrap());
            if unread {
                raw.write_all(b"an event").unwrap();
                c.peek(&mut [0]).unwrap();
            }
            // Closed with something unread, it is reset: an error at one look, an end at the next.
            let _open = if half { c.shutdown(std::net::Shutdown::Write).map(|_| c).ok() } else { drop(c); None };
            std::thread::sleep(Duration::from_millis(50));
            assert!(left(&raw).unwrap(), "unread: {unread}, half closed: {half}");
        }
    }

    #[test]
    fn a_watch_does_not_sleep_past_its_end() {
        let now = Instant::now();
        let ms = Duration::from_millis;
        assert_eq!(nap(now, now, None, None), LOOK);
        assert_eq!(nap(now, now, None, Some(now + ms(50))), ms(50), "its time is up before its next look");
        assert_eq!(nap(now, now, None, Some(now + LOOK * 9)), LOOK);
        assert_eq!(nap(now, now, Some(now + ms(20)), Some(now + ms(50))), ms(20));
        assert_eq!(nap(now + ms(60), now, None, Some(now + ms(50))), Duration::ZERO);
    }

    #[test]
    fn a_watch_ends_when_its_time_is_up() {
        watching_pods(|_, open, store| {
            let begun = Instant::now();
            let (mut c, ended) = open(&[("timeoutSeconds", "1")]);
            // Told so, by the last chunk: the connection serves another request.
            assert_eq!(ended.recv_timeout(Duration::from_secs(5)), Ok(true), "{store}");
            assert!(begun.elapsed() >= Duration::from_secs(1), "before its time, {store}");
            let mut last = String::new();
            c.read_to_string(&mut last).unwrap();
            assert_eq!(last, "0\r\n\r\n", "{store}");
        });
    }

    #[test]
    fn a_watch_ends_without_its_client() {
        watching_pods(|_, open, store| {
            let end = |ended: std::sync::mpsc::Receiver<bool>, what: &str| assert_eq!(ended.recv_timeout(Duration::from_secs(5)), Ok(false), "{what}, {store}");
            let (c, ended) = open(&[]);
            drop(c);
            end(ended, "gone");
            let (mut c, ended) = open(&[]);
            c.shutdown(std::net::Shutdown::Write).unwrap();
            end(ended, "half closed");
            assert_eq!(c.read(&mut [0; 9]).unwrap(), 0, "{store}");
            // Nothing is due from it before the watch's end.
            let (mut c, ended) = open(&[]);
            c.write_all(b"GET /version HTTP/1.1\r\n\r\n").unwrap();
            end(ended, "the next request sent already");
        });
    }

    /// Its bookmarks come though no event does, and none is of a version past what it was sent:
    /// a client that starts again from it would miss what lies between.
    #[test]
    fn a_watch_gets_its_bookmarks() {
        watching_pods(|st, open, store| {
            let (c, _ended) = open(&[("allowWatchBookmarks", "true")]);
            let mut lines = BufReader::new(c).lines().map(|l| l.expect("neither event nor bookmark")).filter(|l| l.starts_with('{')).map(|l| {
                let v: Value = serde_json::from_str(&l).unwrap();
                (v["type"] == "BOOKMARK", v["object"]["metadata"]["resourceVersion"].as_str().unwrap().parse::<u64>().unwrap())
            });
            for _ in 0..2 {
                assert!(lines.next().unwrap().0, "{store}");
            }
            std::thread::scope(|s| {
                let made = s.spawn(|| (0..200).map(|i| {
                    std::thread::sleep(Duration::from_millis(5));
                    let pod = json!({"metadata": {"name": format!("p{i}")}, "spec": {"containers": [{"name": "c", "image": "busybox"}], "automountServiceAccountToken": false}});
                    st.write(|g| create(g, obj::res("pods"), "", pod).unwrap()).unwrap().value()["metadata"]["resourceVersion"].as_str().unwrap().parse().unwrap()
                }).collect::<Vec<u64>>());
                let (mut at, mut marks, mut sent) = (0, 0, Vec::new());
                while sent.len() < 200 || marks < 3 {
                    let (mark, rv) = lines.next().unwrap();
                    assert!(if mark { rv >= at } else { rv > at }, "{rv} after {at} (a bookmark: {mark}), {store}");
                    at = rv;
                    if mark { marks += 1 } else { sent.push(rv) }
                }
                assert_eq!(sent, made.join().unwrap(), "{store}");
            });
        });
    }

    /// What a node may have of the other nodes' pods: where they are, whatever form it asks for.
    #[test]
    fn the_network_view_of_pods_tells_nothing_else() {
        watching_pods(|st, open, store| {
            let put = |name: &str, ip: &str, label: &str, restarts: u32| {
                st.write(|g| g.put(&format!("pods/d/{name}"), json!({"metadata": {"name": name, "namespace": "d", "labels": {"app": label}, "annotations": {"token": "s3cret"}},
                    "spec": {"nodeName": "n1", "containers": [{"name": "c", "image": "i", "env": [{"name": "KEY", "value": "s3cret"}]}]}, "status": {"phase": "Running", "podIP": ip, "containerStatuses": [{"restartCount": restarts}]}})).1).unwrap()
            };
            put("a", "10.90.1.2", "x", 0);
            put("waiting", "", "x", 0);
            let (c, _ended) = open(&[("kibView", "network")]);
            let mut lines = BufReader::new(c).lines().map(|l| l.expect("no event")).filter(|l| l.starts_with('{')).map(|l| {
                assert!(!l.contains("s3cret"), "{l}");
                let v: Value = serde_json::from_str(&l).unwrap();
                format!("{} {} {}", obj::s(&v["type"]), obj::s(&v["object"]["metadata"]["name"]), obj::s(&v["object"]["status"]["podIP"]))
            });
            assert_eq!(lines.next().unwrap(), "ADDED a 10.90.1.2", "{store}");
            // A status written again says nothing new; an address, a label, an end do.
            (1..5).for_each(|n| { put("a", "10.90.1.2", "x", n); });
            put("waiting", "10.90.1.3", "x", 0);
            put("a", "10.90.1.2", "y", 5);
            st.write(|g| g.del("pods/d/a").map(|_| ())).unwrap();
            assert_eq!([lines.next(), lines.next(), lines.next()].map(Option::unwrap), ["ADDED waiting 10.90.1.3", "MODIFIED a 10.90.1.2", "DELETED a "], "{store}");
            for table in [false, true] {
                let q = HashMap::from([("kibView".to_string(), "network".to_string()), ("includeObject".to_string(), "Object".to_string())]);
                let r = Req { method: "GET".into(), path: String::new(), q, ctype: String::new(), table, proto: false, aggregated: None, header_if_none_match: None, raw_query: String::new(), body: Vec::new(), parsed: std::cell::RefCell::new(None) };
                let (_, text) = list(st, &r, obj::res("pods"), "pods/").unwrap();
                assert!(text.contains("10.90.1.3") && !text.contains("s3cret"), "{text}");
            }
        });
    }

    /// The text of a Secret's stringData goes into its data on an update too, whatever its form:
    /// a pod reads data alone. What a kib before stored of it does not come back over newer data.
    #[test]
    fn string_data_lands_in_data_on_every_write() {
        let req = |method: &str, ctype: &str| Req { method: method.into(), path: String::new(), q: HashMap::new(), ctype: ctype.into(), table: false, proto: false, aggregated: None,
            header_if_none_match: None, raw_query: String::new(), body: Vec::new(), parsed: std::cell::RefCell::new(None) };
        let secret = |data: Value| json!({"apiVersion": "v1", "kind": "Secret", "metadata": {"name": "s", "namespace": "default"}, "type": "Opaque", "data": data});
        let cur = secret(json!({"a": "MQ==", "b": "MQ=="}));
        let sent = json!({"stringData": {"b": "2", "token": "t"}});
        let whole = json!({"apiVersion": "v1", "kind": "Secret", "metadata": {"name": "s"}, "type": "Opaque", "data": cur["data"], "stringData": sent["stringData"]});
        for (method, ctype, body) in [("PATCH", MERGE, &sent), ("PATCH", "application/strategic-merge-patch+json", &sent), ("PUT", "application/json", &whole)] {
            let new = change(obj::res("secrets"), &cur, body, &req(method, ctype), "", "s").unwrap();
            assert_eq!((&new["data"], new.get("stringData")), (&json!({"a": "MQ==", "b": "Mg==", "token": "dA=="}), None), "{method} {ctype}");
        }
        // One with a rest of 0.5.73: the key only it has is kept, the one that data has too is data's.
        let mut old = secret(json!({"a": "MQ=="}));
        old["stringData"] = json!({"a": "0", "token": "t"});
        let new = change(obj::res("secrets"), &old, &json!({"data": {"a": "Mw=="}}), &req("PATCH", MERGE), "", "s").unwrap();
        assert_eq!((&new["data"], new.get("stringData")), (&json!({"a": "Mw==", "token": "dA=="}), None));
        // One that may not change does not change so either.
        let mut fixed = cur.clone();
        fixed["immutable"] = json!(true);
        assert_eq!(change(obj::res("secrets"), &fixed, &sent, &req("PATCH", MERGE), "", "s").unwrap_err().0, 422);
    }

    #[test]
    fn an_update_is_what_was_sent_and_a_patch_changes_what_is_stored() {
        let req = |method: &str, ctype: &str| Req { method: method.into(), path: String::new(), q: HashMap::new(), ctype: ctype.into(), table: false, proto: false, aggregated: None,
            header_if_none_match: None, raw_query: String::new(), body: Vec::new(), parsed: std::cell::RefCell::new(None) };
        let (put, merge) = (req("PUT", "application/json"), req("PATCH", "application/merge-patch+json"));
        let res = obj::res("deployments");
        let cur = json!({"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "d", "namespace": "default", "uid": "u", "resourceVersion": "5", "generation": 2, "creationTimestamp": "t", "labels": {"a": "b"}},
            "spec": {"replicas": 1, "selector": {"matchLabels": {"a": "b"}}, "template": {"metadata": {"labels": {"a": "b"}}, "spec": {"containers": [{"name": "c", "image": "i"}]}}}, "status": {"replicas": 1}});
        let with = |f: &dyn Fn(&mut Value)| {
            let mut v = cur.clone();
            f(&mut v);
            v
        };
        // An update: what was sent, but for its status and what no write changes; a new generation only for a new spec.
        let sent = with(&|v| {
            v["metadata"]["labels"]["x"] = json!("y");
            v["metadata"]["uid"] = json!("other");
            v["metadata"]["generation"] = json!(9);
            v["status"] = json!({"replicas": 9});
            v["kind"] = json!("Other");
        });
        assert_eq!(change(res, &cur, &sent, &put, "", "d").unwrap(), with(&|v| v["metadata"]["labels"]["x"] = json!("y")));
        let sent = with(&|v| v["spec"]["replicas"] = json!(2));
        assert_eq!(change(res, &cur, &sent, &put, "", "d").unwrap(), with(&|v| {
            v["spec"]["replicas"] = json!(2);
            v["metadata"]["generation"] = json!(3);
        }));
        assert_eq!(change(res, &cur, &with(&|v| v["metadata"]["resourceVersion"] = json!("4")), &put, "", "d").unwrap_err().0, 409);
        assert_eq!(change(res, &cur, &json!({"metadata": "x"}), &put, "", "d").unwrap_err().0, 422);
        // Of a pod's containers their image only, an init container's too.
        let pod = |init: &str, main: &str, run: &str| json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p", "namespace": "default", "generation": 1},
            "spec": {"initContainers": [{"name": "i", "image": init}], "containers": [{"name": "c", "image": main, "command": [run]}]}});
        let changed = change(obj::res("pods"), &pod("a:1", "b:1", "x"), &pod("a:2", "b:2", "y"), &put, "", "p").unwrap();
        assert_eq!(changed["spec"], pod("a:2", "b:2", "x")["spec"]);
        assert_eq!(changed["metadata"]["generation"], 2);
        for (init, main) in [("a:1", ""), ("", "b:1")] {
            assert_eq!(change(obj::res("pods"), &pod("a:1", "b:1", "x"), &pod(init, main, "x"), &put, "", "p").unwrap_err().0, 422);
        }
        // Through the status subresource only the status changes.
        let sent = with(&|v| {
            v["status"] = json!({"replicas": 3});
            v["spec"]["replicas"] = json!(7);
            v["metadata"]["annotations"] = json!({"n": "1"});
        });
        assert_eq!(change(res, &cur, &sent, &put, "status", "d").unwrap(), with(&|v| {
            v["status"] = json!({"replicas": 3});
            v["metadata"]["annotations"] = json!({"n": "1"});
        }));
        // A patch: what is stored, changed.
        assert_eq!(change(res, &cur, &json!({"spec": {"replicas": 3}, "metadata": {"labels": {"a": null, "c": "d"}}}), &merge, "", "d").unwrap(), with(&|v| {
            v["spec"]["replicas"] = json!(3);
            v["metadata"]["labels"] = json!({"c": "d"});
            v["metadata"]["generation"] = json!(3);
        }));
        assert_eq!(change(res, &cur, &json!({"status": {"readyReplicas": 1}}), &merge, "status", "d").unwrap(), with(&|v| v["status"]["readyReplicas"] = json!(1)));
        assert_eq!(change(res, &cur, &json!({}), &merge, "", "d").unwrap(), cur);
        assert_eq!(change(res, &cur, &json!({}), &req("PATCH", "text/plain"), "", "d").unwrap_err().0, 415);
        assert_eq!(change(res, &cur, &json!([{"op": "replace", "path": "/spec/replicas", "value": 4}]), &req("PATCH", "application/json-patch+json"), "", "d").unwrap()["spec"]["replicas"], 4);
        // The scale subresource: the replicas, and nothing else.
        assert_eq!(change(res, &cur, &json!({"spec": {"replicas": 4}}), &put, "scale", "d").unwrap(), with(&|v| v["spec"]["replicas"] = json!(4)));
        assert_eq!(change(res, &cur, &json!({"spec": {"replicas": 6}}), &merge, "scale", "d").unwrap(), with(&|v| v["spec"]["replicas"] = json!(6)));
        assert_eq!(change(res, &cur, &json!({"spec": {"replicas": -1}}), &put, "scale", "d").unwrap_err().0, 422);
        assert_eq!(change(res, &cur, &json!({}), &put, "scale", "d").unwrap_err().0, 422);
        assert_eq!(change(res, &cur, &json!({"spec": {"replicas": "2"}}), &put, "scale", "d").unwrap_err().0, 422);
        // Knative scales with a JSON patch.
        let ops = json!([{"op": "replace", "path": "/spec/replicas", "value": 0}]);
        assert_eq!(change(res, &cur, &ops, &req("PATCH", "application/json-patch+json"), "scale", "d").unwrap(), with(&|v| v["spec"]["replicas"] = json!(0)));
        // Go writes a Scale to zero without its replicas.
        assert_eq!(change(res, &cur, &json!({"metadata": {"name": "d"}, "spec": {}}), &put, "scale", "d").unwrap(), with(&|v| v["spec"]["replicas"] = json!(0)));
    }

    #[test]
    fn lists_come_in_pages() {
        let (st, dir) = store();
        let raws: Vec<O> = st.write(|g| (0..5).map(|i| create(g, obj::res("configmaps"), "", json!({"metadata": {"name": format!("c{i}"), "labels": {"odd": (i % 2 == 1).to_string()}}})).unwrap()).collect()).unwrap();
        let rv = st.lock().rv;
        let req = |q: &[(&str, &str)], table: bool| Req { method: "GET".into(), path: String::new(), q: q.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(), ctype: String::new(), table, proto: false,
            aggregated: None, header_if_none_match: None, raw_query: String::new(), body: Vec::new(), parsed: std::cell::RefCell::new(None) };
        let text = |q: &[(&str, &str)]| list(&st, &req(q, false), obj::res("configmaps"), "configmaps/default/").unwrap().1;
        let page = |q: &[(&str, &str)]| serde_json::from_str::<Value>(&text(q)).unwrap();
        let names = |v: &Value| v["items"].as_array().unwrap().iter().map(|o| s(&o["metadata"]["name"])).collect::<Vec<_>>().join(",");
        let all = |items: &[O]| items.iter().map(|o| &*o.raw).collect::<Vec<_>>().join(",");
        assert_eq!(text(&[]), format!("{{\"kind\":\"ConfigMapList\",\"apiVersion\":\"v1\",\"metadata\":{{\"resourceVersion\":\"{rv}\"}},\"items\":[{}]}}", all(&raws)));
        assert_eq!(text(&[("limit", "5")]), text(&[]));
        // Two at a time: each page says where the next goes on from and how many follow; the last says neither.
        let first = text(&[("limit", "2")]);
        let token_of = |page: &str| page.split("\"continue\":\"").nth(1).unwrap().split('"').next().unwrap().to_string();
        assert_eq!(first, format!("{{\"kind\":\"ConfigMapList\",\"apiVersion\":\"v1\",\"metadata\":{{\"resourceVersion\":\"{rv}\",\"continue\":\"{}\",\"remainingItemCount\":3}},\"items\":[{}]}}", token_of(&first), all(&raws[..2])));
        assert_eq!(untoken(&token_of(&first)).map(|t| (t.rv, t.key)), Some((rv, "configmaps/default/c1".to_string())));
        let second = page(&[("limit", "2"), ("continue", &token_of(&first))]);
        assert_eq!((names(&second), &second["metadata"]["remainingItemCount"]), ("c2,c3".to_string(), &json!(1)));
        assert_eq!(untoken(s(&second["metadata"]["continue"])).map(|t| t.key), Some("configmaps/default/c3".to_string()));
        assert_eq!(text(&[("limit", "2"), ("continue", s(&second["metadata"]["continue"]))]), format!("{{\"kind\":\"ConfigMapList\",\"apiVersion\":\"v1\",\"metadata\":{{\"resourceVersion\":\"{rv}\"}},\"items\":[{}]}}", all(&raws[4..])));
        // Selected: no count of what follows.
        let odd = page(&[("limit", "1"), ("labelSelector", "odd=true")]);
        assert_eq!((names(&odd), odd["metadata"].get("remainingItemCount"), untoken(s(&odd["metadata"]["continue"])).map(|t| t.key)), ("c1".to_string(), None, Some("configmaps/default/c1".to_string())));
        assert_eq!(names(&page(&[("limit", "1"), ("labelSelector", "odd=true"), ("continue", s(&odd["metadata"]["continue"]))])), "c3");
        // As a table too.
        let table = serde_json::from_str::<Value>(&list(&st, &req(&[("limit", "4")], true), obj::res("configmaps"), "configmaps/default/").unwrap().1).unwrap();
        assert_eq!((table["rows"].as_array().unwrap().len(), untoken(s(&table["metadata"]["continue"])).map(|t| t.key)), (4, Some("configmaps/default/c3".to_string())));
        assert!(serde_json::from_str::<Value>(&list(&st, &req(&[], true), obj::res("configmaps"), "configmaps/default/").unwrap().1).unwrap()["metadata"].get("continue").is_none());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A custom resource with a built-in kind's plural (Knative's services, Volcano's jobs) gets
    /// none of its defaults, addresses, checks or columns: Knative's got a clusterIP, and none of
    /// its services ever became ready.
    #[test]
    fn a_custom_resource_is_not_the_built_in_one_of_its_name() {
        let (st, dir) = store();
        let crd = |group: &'static str, name: &'static str, kind: &'static str| -> &'static Res {
            let custom = obj::Custom { store: format!("{name}.{group}"), schema: json!({"type": "object", "x-kubernetes-preserve-unknown-fields": true}),
                storage: "v1".into(), conversion: Value::Null, versions: 1, columns: crate::table::columns_of(&Value::Null) };
            Box::leak(Box::new(Res { group, version: "v1", name, kind, namespaced: true, short: &[], status: true, scale: false, review: false, custom: Some(Box::leak(Box::new(custom))) }))
        };
        st.write(|g| {
            for (res, spec) in [(crd("serving.knative.dev", "services", "Service"), json!({"template": {"spec": {}}})), (crd("batch.volcano.sh", "jobs", "Job"), json!({"tasks": []}))] {
                let o = create(g, res, "default", json!({"apiVersion": res.gv(), "kind": res.kind, "metadata": {"name": "hello"}, "spec": spec})).unwrap().value();
                assert_eq!(o["spec"], spec, "{}", res.store());
                let t = table(res, &[o], 1, None);
                assert_eq!(t["columnDefinitions"].as_array().unwrap().len(), 2, "{t}");
            }
            let svc = create(g, obj::res("services"), "default", json!({"metadata": {"name": "hello"}, "spec": {"ports": [{"port": 80}]}})).unwrap().value();
            assert!(svc["spec"]["clusterIP"].is_string());
        }).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_service_takes_the_first_free_address() {
        let (st, dir) = store();
        st.write(|g| {
            let made = |g: &mut Inner, name: &str, spec: Value| create(g, obj::res("services"), "", json!({"metadata": {"name": name}, "spec": spec})).unwrap().value()["spec"]["clusterIP"].clone();
            let ports = || json!({"ports": [{"port": 80}]});
            assert_eq!(made(g, "a", ports()), "10.96.0.10");
            assert_eq!(made(g, "b", ports()), "10.96.0.11");
            // Addresses asked for, none wanted (headless), none had (ExternalName): the next one skips what is taken.
            assert_eq!(made(g, "c", json!({"ports": [{"port": 80}], "clusterIP": "10.96.0.12"})), "10.96.0.12");
            assert_eq!(made(g, "d", json!({"ports": [{"port": 80}], "clusterIP": "None"})), "None");
            assert_eq!(made(g, "e", json!({"type": "ExternalName", "externalName": "example.com"})), Value::Null);
            assert_eq!(made(g, "f", ports()), "10.96.0.13");
            // From .14 to .254, then past .255 and .0 to .1.1.
            for i in 14..255 {
                assert_eq!(made(g, &format!("s{i}"), ports()), format!("10.96.0.{i}"));
            }
            assert_eq!(made(g, "next", ports()), "10.96.1.1");
            // One freed is the first free again.
            g.del("services/default/b");
            assert_eq!(made(g, "again", ports()), "10.96.0.11");
        }).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn chunked_bodies_come_together() {
        assert_eq!(dechunk(b"3\r\nfoo\r\n4;x=y\r\n bar\r\n0\r\n\r\n"), b"foo bar".to_vec());
        assert_eq!(dechunk(b""), Vec::<u8>::new());
    }

    /// `Filter::matches` as it was when it parsed every object whole.
    fn matches_whole(f: &Filter, key: &str, o: &Obj) -> bool {
        let (ns, name) = obj::split_key(key);
        let e = o.value();
        for (k, v, eq) in &f.fields {
            let got = match k.as_str() {
                "metadata.name" => name.to_string(),
                "metadata.namespace" => ns.to_string(),
                "spec.nodeName" if key.starts_with("pods/") => o.node.as_deref().unwrap_or("").to_string(),
                "source" if key.starts_with("events/") => {
                    let c = s(&e["source"]["component"]);
                    if c.is_empty() { s(&e["reportingComponent"]).to_string() } else { c.to_string() }
                }
                _ => match obj::field(&e, k) {
                    Value::Bool(b) => b.to_string(),
                    Value::Null if k == "spec.unschedulable" => "false".to_string(),
                    Value::Number(n) => n.to_string(),
                    v => s(v).to_string(),
                },
            };
            if (got == *v) != *eq {
                return false;
            }
        }
        obj::req_matches(&f.labels, |k| e["metadata"]["labels"][k].as_str().map(String::from))
    }

    #[test]
    fn selectors_match_as_on_the_object_parsed_whole() {
        let objs: Vec<(&str, Value, Option<&str>)> = vec![
            ("pods/default/web", json!({"metadata": {"name": "web", "namespace": "default", "labels": {"app": "web", "tier": "front", "n": "1"}, "generation": 2},
                "spec": {"nodeName": "n1", "restartPolicy": "Always", "hostNetwork": true, "priority": 0, "containers": [{"name": "c"}]}, "status": {"phase": "Running", "podIP": "10.0.0.1", "ratio": 0.5}}), Some("n1")),
            ("pods/default/idle", json!({"metadata": {"name": "idle", "namespace": "default"}, "spec": {"nodeName": "", "containers": []}, "status": {"phase": "Pending"}}), None),
            ("pods/other/odd", json!({"metadata": {"name": "odd", "labels": {"app": "", "tier": "back"}}, "spec": "text", "status": {"phase": ["Running"]}}), Some("n2")),
            ("nodes//n1", json!({"metadata": {"name": "n1", "labels": {"kubernetes.io/hostname": "n1"}}, "spec": {"unschedulable": true}}), None),
            ("nodes//n2", json!({"metadata": {"name": "n2"}, "spec": {}}), None),
            ("nodes//n3", json!({"metadata": {"name": "n3"}, "spec": {"unschedulable": {}}}), None),
            ("events/default/web.1", json!({"metadata": {"name": "web.1", "namespace": "default"}, "involvedObject": {"kind": "Pod", "name": "web", "namespace": "default", "uid": "u1"},
                "reason": "Started", "source": {"component": "kubelet", "host": "n1"}, "reportingComponent": "other", "type": "Normal", "count": 3}), None),
            ("events/default/web.2", json!({"metadata": {"name": "web.2", "namespace": "default"}, "involvedObject": {"kind": "Pod", "name": "web", "namespace": "default", "uid": "u2"},
                "reason": "Killing", "source": {}, "reportingComponent": "kubelet", "type": "Warning"}), None),
            ("events/default/job.1", json!({"metadata": {"name": "job.1"}, "involvedObject": {"kind": "Job", "name": "web"}, "source": "kubelet", "reportingComponent": 5}), None),
            ("secrets/default/s", json!({"metadata": {"name": "s"}, "type": "kubernetes.io/tls", "source": {"component": "kubelet"}}), None),
        ];
        let fields = ["", "metadata.name=web", "metadata.name!=web", "metadata.namespace=default", "spec.nodeName=n1", "spec.nodeName=", "spec.nodeName!=n1", "status.phase=Running", "status.phase!=Running",
            "status.phase!=Succeeded,status.phase!=Failed", "status.phase==Pending,spec.nodeName=", "status.podIP=10.0.0.1", "status.ratio=0.5", "spec.restartPolicy=Always,status.phase=Running",
            "spec.hostNetwork=true", "spec.hostNetwork=false", "spec.priority=0", "metadata.generation=2", "spec.unschedulable=false", "spec.unschedulable=true", "spec.unschedulable=", "spec.unschedulable!=true",
            "spec.containers=", "spec=text", "spec=", "status=", "involvedObject.name=web", "involvedObject.kind=Pod,involvedObject.name=web,involvedObject.namespace=default,involvedObject.uid=u1",
            "involvedObject.uid!=u1", "source=kubelet", "source!=kubelet", "source=other", "source=", "source=kubelet,reason=Started", "source.component=kubelet", "reportingComponent=kubelet",
            "reportingComponent=", "type=Normal", "type!=Normal", "type=kubernetes.io/tls", "count=3", "reason=Started,type=Normal,source=kubelet,involvedObject.kind=Pod", "missing=", "missing=x", "missing!=x",
            "metadata.labels.app=web", "metadata=", "status.phase.deeper=", "status.phase=Running,status=", "status=,status.phase=Running", "metadata.name=web,missing=x"];
        let labels = ["", "app=web", "app!=web", "app", "!app", "app in (web, db)", "tier notin (front)", "app=web,tier=front", "app=", "kubernetes.io/hostname=n1", "n=1"];
        for (key, v, node) in &objs {
            let o = Obj::new(v.to_string().into(), node.map(Into::into));
            for fs in fields {
                for ls in labels {
                    let f = Filter { labels: obj::parse_labels(ls).unwrap(), fields: obj::parse_fields(fs) };
                    assert_eq!(f.matches(key, &o), matches_whole(&f, key, &o), "{key}: fields `{fs}`, labels `{ls}`");
                }
            }
        }
        // A text that is not JSON has no fields and no labels.
        let broken = Obj::new("{\"status\":{\"phase\":\"Running\"}".into(), None);
        for fs in ["status.phase=Running", "status.phase=", "spec.unschedulable=false"] {
            let f = Filter { labels: vec![], fields: obj::parse_fields(fs) };
            assert_eq!(f.matches("pods/default/broken", &broken), matches_whole(&f, "pods/default/broken", &broken), "{fs}");
        }
    }

    #[test]
    fn watch_filters_turn_into_added_and_deleted() {
        let f = Filter { labels: vec![], fields: obj::parse_fields("spec.nodeName=n1") };
        let o = |node: Option<&str>| crate::store::Stored::Live(Arc::new(Obj::new("{}".into(), node.map(Into::into))));
        let ev = |kind, prev, obj| Event { rv: 1, kind, key: Arc::from("pods/default/p"), obj, prev, proto: std::sync::OnceLock::new() };
        assert_eq!(seen(&ev(Kind::Modified, Some(o(None)), o(Some("n1"))), &f), Some("ADDED"));
        assert_eq!(seen(&ev(Kind::Modified, Some(o(Some("n1"))), o(Some("n1"))), &f), Some("MODIFIED"));
        assert_eq!(seen(&ev(Kind::Modified, Some(o(Some("n1"))), o(Some("n2"))), &f), Some("DELETED"));
        assert_eq!(seen(&ev(Kind::Added, None, o(Some("n2"))), &f), None);
    }

    #[test]
    fn new_scheduler_event_matches_new_event() {
        let (st, dir) = store();
        let now = "2027-01-01T00:00:00Z";
        let now_micro = "2027-01-01T00:00:00.123456Z";
        for (ns, pod, uid, warning, reason, msg) in [
            ("default", "web-0", "u-1", false, "Scheduled", "Successfully assigned default/web-0 to n1"),
            ("", "pod-1", "u-2", true, "FailedScheduling", "0/1 nodes are available: \"quoted\" \\ line\n2."),
        ] {
            let ns_eff = if ns.is_empty() { "default" } else { ns };
            let ev_val = json!({
                "apiVersion": "v1", "kind": "Event",
                "metadata": {"name": format!("{pod}.0123456789abcdef"), "namespace": ns_eff, "creationTimestamp": now},
                "involvedObject": {"apiVersion": "v1", "kind": "Pod", "name": pod, "namespace": ns_eff, "uid": uid},
                "reason": reason, "message": msg, "type": if warning { "Warning" } else { "Normal" },
                "action": if warning { "Scheduling" } else { "Binding" }, "eventTime": now_micro,
                "reportingComponent": "default-scheduler", "reportingInstance": "default-scheduler-kib",
                "source": {"component": "default-scheduler"}, "firstTimestamp": now, "lastTimestamp": now, "count": 1,
            });
            let slow = new_event(ns, ev_val).unwrap();
            let fast = new_scheduler_event(ns, pod, uid, warning, reason, msg, now, now_micro);
            let (raw_slow, raw_fast) = st.write(|g| {
                let s = g.put_ready(&slow.key, slow.ready).0.raw.clone();
                let f = g.put_ready(&fast.key, fast.ready).0.raw.clone();
                (s, f)
            }).unwrap();
            let mut vs: Value = serde_json::from_str(&raw_slow).unwrap();
            let mut vf: Value = serde_json::from_str(&raw_fast).unwrap();
            // Compare key order directly on serialized JSON after normalizing random name/uid/rv.
            assert_eq!(vf["metadata"]["namespace"], vs["metadata"]["namespace"]);
            assert!(vf["metadata"]["name"].as_str().unwrap().starts_with(&format!("{pod}.")));
            assert_eq!(vf["metadata"]["uid"].as_str().unwrap().len(), 36);
            assert!(vf["metadata"]["resourceVersion"].as_str().unwrap().parse::<u64>().is_ok());
            assert_eq!(vf["metadata"]["creationTimestamp"], now);
            for v in [&mut vs, &mut vf] {
                v["metadata"]["creationTimestamp"] = json!("NORM");
                v["metadata"]["name"] = json!("NORM");
                v["metadata"]["uid"] = json!("NORM");
                v["metadata"]["resourceVersion"] = json!("NORM");
            }
            assert_eq!(vf, vs);
            // Canonical JSON key ordering matches serde_json::Value serialization.
            assert_eq!(
                serde_json::from_str::<Value>(&raw_fast).unwrap().to_string(),
                &*raw_fast,
            );
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
