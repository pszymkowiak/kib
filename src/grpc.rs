//! A small blocking gRPC client and server over unix sockets, enough to talk
//! to CSI drivers and device plugins as kubelet does: HTTP/2 with prior
//! knowledge (no TLS), HPACK, flow control. The client makes one call at a
//! time, unary or server-streaming (a device plugin's ListAndWatch); the
//! server (kubelet's device plugin registration) handles each call in a
//! thread of its own. `pb` holds the protobuf wire helpers the hand-written
//! messages of `csi` and `devices` use.
#![allow(dead_code)]
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::io::{self, BufReader, Read, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// A failed call: its gRPC status code (as in google.golang.org/grpc/codes)
/// and message. Errors of the connection itself carry UNAVAILABLE, a call
/// past its deadline DEADLINE_EXCEEDED, a malformed answer INTERNAL.
#[derive(Debug, Clone, PartialEq)]
pub struct GrpcError {
    pub code: u32,
    pub message: String,
}

pub const OK: u32 = 0;
pub const CANCELLED: u32 = 1;
pub const UNKNOWN: u32 = 2;
pub const INVALID_ARGUMENT: u32 = 3;
pub const DEADLINE_EXCEEDED: u32 = 4;
pub const NOT_FOUND: u32 = 5;
pub const ALREADY_EXISTS: u32 = 6;
pub const PERMISSION_DENIED: u32 = 7;
pub const RESOURCE_EXHAUSTED: u32 = 8;
pub const FAILED_PRECONDITION: u32 = 9;
pub const ABORTED: u32 = 10;
pub const OUT_OF_RANGE: u32 = 11;
pub const UNIMPLEMENTED: u32 = 12;
pub const INTERNAL: u32 = 13;
pub const UNAVAILABLE: u32 = 14;
pub const DATA_LOSS: u32 = 15;
pub const UNAUTHENTICATED: u32 = 16;

impl GrpcError {
    pub fn new(code: u32, message: impl Into<String>) -> GrpcError {
        GrpcError { code, message: message.into() }
    }

    /// The code's name, as grpc-go prints it.
    pub fn code_name(&self) -> &'static str {
        const NAMES: [&str; 17] = [
            "OK", "Canceled", "Unknown", "InvalidArgument", "DeadlineExceeded", "NotFound",
            "AlreadyExists", "PermissionDenied", "ResourceExhausted", "FailedPrecondition",
            "Aborted", "OutOfRange", "Unimplemented", "Internal", "Unavailable", "DataLoss",
            "Unauthenticated",
        ];
        NAMES.get(self.code as usize).copied().unwrap_or("Code")
    }

    fn internal(message: impl Into<String>) -> GrpcError {
        GrpcError::new(INTERNAL, message)
    }

    fn io(e: io::Error) -> GrpcError {
        match e.kind() {
            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut => GrpcError::new(DEADLINE_EXCEEDED, "deadline exceeded"),
            _ => GrpcError::new(UNAVAILABLE, format!("connection: {e}")),
        }
    }
}

impl fmt::Display for GrpcError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "rpc error: code = {} desc = {}", self.code_name(), self.message)
    }
}

impl std::error::Error for GrpcError {}

/// Calls `method` ("/csi.v1.Node/NodeStageVolume") of the server on `socket`
/// with one request message, over a connection of its own, and gives the
/// answer message.
pub fn unary(socket: &Path, method: &str, request: &[u8], timeout: Duration) -> Result<Vec<u8>, GrpcError> {
    let mut conn = Conn::open(socket, timeout)?;
    conn.unary(method, request, timeout)
}

/// What a server answered to a call: the response headers, the trailers
/// (the same block for a trailers-only answer) and the messages of the body.
#[derive(Debug, Default)]
pub struct Response {
    pub headers: Vec<(String, String)>,
    pub trailers: Vec<(String, String)>,
    pub messages: Vec<Vec<u8>>,
}

impl Response {
    /// The first value of trailer `name`.
    pub fn trailer(&self, name: &str) -> Option<&str> {
        self.trailers.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
    }

    /// The first value of header `name`.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
    }

    /// The call's outcome: an error for an HTTP status other than 200, a
    /// content type that is not gRPC, or a grpc-status other than 0.
    pub fn status(&self) -> Result<(), GrpcError> {
        let http = self.header(":status").unwrap_or("");
        if http != "200" {
            let code = match http {
                "400" => INTERNAL,
                "401" => UNAUTHENTICATED,
                "403" => PERMISSION_DENIED,
                "404" => UNIMPLEMENTED,
                "429" | "502" | "503" | "504" => UNAVAILABLE,
                _ => UNKNOWN,
            };
            return Err(GrpcError::new(code, format!("unexpected HTTP status code {http:?}")));
        }
        let ct = self.header("content-type").unwrap_or("");
        if !(ct == "application/grpc" || ct.starts_with("application/grpc+") || ct.starts_with("application/grpc;")) {
            return Err(GrpcError::internal(format!("unexpected content-type {ct:?}")));
        }
        let Some(code) = self.trailer("grpc-status") else {
            return Err(GrpcError::internal("server closed the stream without sending trailers"));
        };
        let code: u32 = code.parse().map_err(|_| GrpcError::internal(format!("malformed grpc-status {code:?}")))?;
        if code != OK {
            return Err(GrpcError::new(code, percent_decode(self.trailer("grpc-message").unwrap_or(""))));
        }
        Ok(())
    }
}

/// `s` with each %XX replaced by its byte, as grpc-message is encoded.
pub fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            let hex = |c: u8| (c as char).to_digit(16);
            if let (Some(h), Some(l)) = (hex(b[i + 1]), hex(b[i + 2])) {
                out.push((h * 16 + l) as u8);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The time left in `t` as a grpc-timeout value: at most 8 digits and a unit.
fn grpc_timeout(t: Duration) -> String {
    let ms = t.as_millis();
    if ms < 100_000_000 {
        format!("{ms}m")
    } else {
        format!("{}S", t.as_secs().min(99_999_999))
    }
}

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

const DATA: u8 = 0;
const HEADERS: u8 = 1;
const RST_STREAM: u8 = 3;
const SETTINGS: u8 = 4;
const PUSH_PROMISE: u8 = 5;
const PING: u8 = 6;
const GOAWAY: u8 = 7;
const WINDOW_UPDATE: u8 = 8;
const CONTINUATION: u8 = 9;

const END_STREAM: u8 = 0x1;
const ACK: u8 = 0x1;
const END_HEADERS: u8 = 0x4;
const PADDED: u8 = 0x8;
const PRIORITY: u8 = 0x20;

/// The largest frame payload kib takes (the HTTP/2 default it advertises).
const MAX_FRAME: usize = 16384;
/// The receive window kib gives each stream and the connection.
const WINDOW: u32 = 16 << 20;
/// The largest answer body kib takes.
const MAX_BODY: usize = 64 << 20;
/// The largest decoded header list kib takes.
const MAX_HEADER_LIST: usize = 1 << 20;

/// One HTTP/2 frame: its type, flags, stream and payload.
#[derive(Debug, PartialEq)]
pub struct Frame {
    pub kind: u8,
    pub flags: u8,
    pub stream: u32,
    pub payload: Vec<u8>,
}

/// The 9 bytes that start a frame: payload length, type, flags, stream.
fn frame_header(kind: u8, flags: u8, stream: u32, len: usize) -> [u8; 9] {
    let l = (len as u32).to_be_bytes();
    let s = (stream & 0x7fff_ffff).to_be_bytes();
    [l[1], l[2], l[3], kind, flags, s[0], s[1], s[2], s[3]]
}

/// Reads one frame, refusing a payload larger than `max`.
pub fn read_frame(r: &mut impl Read, max: usize) -> io::Result<Frame> {
    let mut h = [0u8; 9];
    r.read_exact(&mut h)?;
    let len = u32::from_be_bytes([0, h[0], h[1], h[2]]) as usize;
    if len > max {
        return Err(io::Error::new(io::ErrorKind::InvalidData, format!("frame of {len} bytes is larger than {max}")));
    }
    let mut payload = vec![0; len];
    r.read_exact(&mut payload)?;
    Ok(Frame { kind: h[3], flags: h[4], stream: u32::from_be_bytes([h[5], h[6], h[7], h[8]]) & 0x7fff_ffff, payload })
}

/// The payload of a DATA or HEADERS frame without its padding (and, for
/// HEADERS, without its priority fields).
fn unpad(f: &Frame) -> Result<&[u8], GrpcError> {
    let mut p = &f.payload[..];
    let mut pad = 0;
    if f.flags & PADDED != 0 {
        let (&n, rest) = p.split_first().ok_or_else(|| GrpcError::internal("padded frame without a pad length"))?;
        pad = n as usize;
        p = rest;
    }
    if f.kind == HEADERS && f.flags & PRIORITY != 0 {
        p = p.get(5..).ok_or_else(|| GrpcError::internal("HEADERS frame too short for its priority"))?;
    }
    if pad > p.len() {
        return Err(GrpcError::internal("frame padding longer than its payload"));
    }
    Ok(&p[..p.len() - pad])
}

/// The first length-prefixed gRPC message of `d` and the bytes it takes, once it is whole.
fn split_message(d: &[u8]) -> Result<Option<(&[u8], usize)>, GrpcError> {
    if d.len() < 5 {
        return Ok(None);
    }
    if d[0] != 0 {
        return Err(GrpcError::new(UNIMPLEMENTED, "compressed message, kib asks for none"));
    }
    let n = u32::from_be_bytes([d[1], d[2], d[3], d[4]]) as usize;
    if n > MAX_BODY {
        return Err(GrpcError::new(RESOURCE_EXHAUSTED, "message larger than 64 MiB"));
    }
    Ok(d.get(5..5 + n).map(|m| (m, 5 + n)))
}

/// What the client knows of the stream of the call in progress.
struct Stream {
    id: u32,
    send_window: i64,
    headers: Option<Vec<(String, String)>>,
    trailers: Option<Vec<(String, String)>>,
    data: Vec<u8>,
    ended: bool,
}

/// An HTTP/2 connection to a gRPC server on a unix socket, carrying one
/// call after another.
pub struct Conn {
    r: BufReader<UnixStream>,
    w: UnixStream,
    hpack: Decoder,
    next_id: u32,
    send_window: i64,
    peer_window: i64,
    /// The last stream the server will handle, once it sent GOAWAY.
    goaway: Option<u32>,
}

impl Conn {
    /// Connects to `socket` and sends the connection preface, the client's
    /// SETTINGS and a connection window of `WINDOW`.
    pub fn open(socket: &Path, timeout: Duration) -> Result<Conn, GrpcError> {
        let s = UnixStream::connect(socket)
            .map_err(|e| GrpcError::new(UNAVAILABLE, format!("connect {}: {e}", socket.display())))?;
        s.set_write_timeout(Some(timeout.max(Duration::from_millis(1)))).map_err(GrpcError::io)?;
        let w = s.try_clone().map_err(GrpcError::io)?;
        let mut c = Conn {
            r: BufReader::with_capacity(MAX_FRAME + 9, s),
            w,
            hpack: Decoder::new(4096),
            next_id: 1,
            send_window: 65535,
            peer_window: 65535,
            goaway: None,
        };
        let mut hello = PREFACE.to_vec();
        let mut settings = Vec::new();
        for (id, v) in [(2u16, 0u32), (4, WINDOW), (6, MAX_HEADER_LIST as u32)] {
            settings.extend(id.to_be_bytes());
            settings.extend(v.to_be_bytes());
        }
        hello.extend(frame_header(SETTINGS, 0, 0, settings.len()));
        hello.extend(settings);
        hello.extend(frame_header(WINDOW_UPDATE, 0, 0, 4));
        hello.extend((WINDOW - 65535).to_be_bytes());
        c.w.write_all(&hello).map_err(GrpcError::io)?;
        trace!("grpc {}: connected", socket.display());
        Ok(c)
    }

    /// The HPACK table of the server's header blocks so far.
    pub fn hpack(&self) -> &Decoder {
        &self.hpack
    }

    fn write_frame(&mut self, kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Result<(), GrpcError> {
        let mut b = Vec::with_capacity(9 + payload.len());
        b.extend(frame_header(kind, flags, stream, payload.len()));
        b.extend(payload);
        self.w.write_all(&b).map_err(GrpcError::io)
    }

    /// Makes the socket's reads and writes give up at `deadline`.
    fn arm(&self, deadline: Instant) -> Result<(), GrpcError> {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(GrpcError::new(DEADLINE_EXCEEDED, "deadline exceeded"));
        }
        self.w.set_read_timeout(Some(left)).map_err(GrpcError::io)?;
        self.w.set_write_timeout(Some(left)).map_err(GrpcError::io)
    }

    /// Calls `method` with one request message and gives the one answer message.
    pub fn unary(&mut self, method: &str, request: &[u8], timeout: Duration) -> Result<Vec<u8>, GrpcError> {
        let resp = self.call(method, request, timeout)?;
        resp.status()?;
        let mut m = resp.messages;
        match m.len() {
            1 => Ok(m.pop().unwrap()),
            0 => Err(GrpcError::internal("server sent no response message")),
            n => Err(GrpcError::internal(format!("server sent {n} response messages to a unary call"))),
        }
    }

    /// Sends one request message to `method` and reads the whole answer,
    /// whatever its status.
    pub fn call(&mut self, method: &str, request: &[u8], timeout: Duration) -> Result<Response, GrpcError> {
        let deadline = Instant::now() + timeout;
        let mut st = self.begin(method, request, Some(deadline))?;
        while !st.ended {
            self.arm(deadline)?;
            self.handle(&mut st)?;
        }
        let headers = st.headers.take().unwrap_or_default();
        let trailers = st.trailers.take().unwrap_or_else(|| headers.clone());
        let mut messages = Vec::new();
        let mut d = &st.data[..];
        while !d.is_empty() {
            let (m, n) = split_message(d)?.ok_or_else(|| GrpcError::internal("truncated gRPC message"))?;
            messages.push(m.to_vec());
            d = &d[n..];
        }
        trace!("grpc {method}: stream {}: HTTP {}, grpc-status {}, {} messages", st.id, headers.iter().find(|(k, _)| k == ":status").map_or("", |(_, v)| v.as_str()),
            trailers.iter().find(|(k, _)| k == "grpc-status").map_or("", |(_, v)| v.as_str()), messages.len());
        Ok(Response { headers, trailers, messages })
    }

    /// Calls a server-streaming `method` (a device plugin's ListAndWatch): `on` gets each
    /// message as it comes, for as long as the server sends them and `on` says to go on.
    /// No deadline: the stream lasts as long as the server keeps it. The headers must come
    /// within `timeout`. Returns once the server ended the stream (its status), or `on`
    /// said to stop (Ok, the stream cancelled).
    pub fn stream(&mut self, method: &str, request: &[u8], timeout: Duration, mut on: impl FnMut(&[u8]) -> bool) -> Result<(), GrpcError> {
        let deadline = Instant::now() + timeout;
        let mut st = self.begin(method, request, None)?;
        while st.headers.is_none() && !st.ended {
            self.arm(deadline)?;
            self.handle(&mut st)?;
        }
        self.w.set_read_timeout(None).map_err(GrpcError::io)?;
        self.w.set_write_timeout(Some(timeout)).map_err(GrpcError::io)?;
        loop {
            while let Some((m, n)) = split_message(&st.data)? {
                if !on(m) {
                    debug!("grpc {method}: stream {} cancelled", st.id);
                    let _ = self.write_frame(RST_STREAM, 0, st.id, &8u32.to_be_bytes());
                    return Ok(());
                }
                st.data.drain(..n);
            }
            if st.ended {
                break;
            }
            self.handle(&mut st)?;
        }
        let headers = st.headers.take().unwrap_or_default();
        let trailers = st.trailers.take().unwrap_or_else(|| headers.clone());
        Response { headers, trailers, messages: Vec::new() }.status()
    }

    /// A handle on the connection's socket, to shut it down from another thread (which
    /// ends a stream that would wait for ever).
    pub fn socket(&self) -> io::Result<UnixStream> {
        self.w.try_clone()
    }

    /// Opens a stream for `method` and sends its one request message; `deadline`, when there
    /// is one, is said to the server (grpc-timeout) and bounds the sending.
    fn begin(&mut self, method: &str, request: &[u8], deadline: Option<Instant>) -> Result<Stream, GrpcError> {
        if self.goaway.is_some() || self.next_id > 0x7fff_ffff {
            debug!("grpc {method}: not sent, the connection is going away");
            return Err(GrpcError::new(UNAVAILABLE, "connection is going away"));
        }
        let id = self.next_id;
        let to = deadline.map(|d| grpc_timeout(d.saturating_duration_since(Instant::now())));
        // The request is never logged, its size only: CSI requests carry secrets.
        trace!("grpc {method}: stream {id}, {} bytes, timeout {}", request.len(), to.as_deref().unwrap_or("none"));
        self.next_id += 2;
        let deadline = deadline.unwrap_or_else(|| Instant::now() + Duration::from_secs(30));
        self.arm(deadline)?;
        let mut headers = vec![
            (":method", "POST"),
            (":scheme", "http"),
            (":path", method),
            (":authority", "localhost"),
            ("content-type", "application/grpc"),
            ("user-agent", "kib"),
            ("te", "trailers"),
        ];
        if let Some(to) = &to {
            headers.push(("grpc-timeout", to));
        }
        let block = encode_headers(&headers);
        let mut chunks = block.chunks(MAX_FRAME).peekable();
        let mut kind = HEADERS;
        while let Some(c) = chunks.next() {
            let flags = if chunks.peek().is_none() { END_HEADERS } else { 0 };
            self.write_frame(kind, flags, id, c)?;
            kind = CONTINUATION;
        }

        let mut body = Vec::with_capacity(5 + request.len());
        body.push(0);
        body.extend((request.len() as u32).to_be_bytes());
        body.extend(request);
        let mut st = Stream { id, send_window: self.peer_window, headers: None, trailers: None, data: Vec::new(), ended: false };
        let mut sent = 0;
        while sent < body.len() && !st.ended {
            let room = self.send_window.min(st.send_window).min(MAX_FRAME as i64);
            if room <= 0 {
                trace!("grpc {method}: stream {id}: waits for the server's window, {} bytes left", body.len() - sent);
                self.arm(deadline)?;
                self.handle(&mut st)?;
                continue;
            }
            let n = (room as usize).min(body.len() - sent);
            let flags = if sent + n == body.len() { END_STREAM } else { 0 };
            self.arm(deadline)?;
            self.write_frame(DATA, flags, id, &body[sent..sent + n])?;
            sent += n;
            self.send_window -= n as i64;
            st.send_window -= n as i64;
        }
        Ok(st)
    }

    /// Reads a header block: the fragment of `first` and of the CONTINUATION
    /// frames after it, decoded (always, to keep the HPACK table in step).
    fn header_block(&mut self, first: &Frame) -> Result<Vec<(String, String)>, GrpcError> {
        let mut block = unpad(first)?.to_vec();
        let mut done = first.flags & END_HEADERS != 0;
        while !done {
            let f = read_frame(&mut self.r, MAX_FRAME).map_err(GrpcError::io)?;
            if f.kind != CONTINUATION || f.stream != first.stream {
                return Err(GrpcError::internal("header block interrupted by another frame"));
            }
            block.extend(&f.payload);
            if block.len() > MAX_HEADER_LIST {
                return Err(GrpcError::internal("header block too large"));
            }
            done = f.flags & END_HEADERS != 0;
        }
        self.hpack.decode(&block).map_err(|e| GrpcError::internal(format!("hpack: {e}")))
    }

    /// Reads one frame from the server and acts on it.
    fn handle(&mut self, st: &mut Stream) -> Result<(), GrpcError> {
        let f = match read_frame(&mut self.r, MAX_FRAME) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                return Err(GrpcError::new(UNAVAILABLE, "server closed the connection"));
            }
            Err(e) => return Err(GrpcError::io(e)),
        };
        trace!("grpc: frame type {} flags {:#x} stream {} length {}", f.kind, f.flags, f.stream, f.payload.len());
        match f.kind {
            DATA => {
                if f.stream == 0 {
                    return Err(GrpcError::internal("DATA frame on stream 0"));
                }
                let n = f.payload.len() as u32;
                if n > 0 {
                    self.write_frame(WINDOW_UPDATE, 0, 0, &n.to_be_bytes())?;
                }
                if f.stream == st.id && !st.ended {
                    if st.headers.is_none() {
                        return Err(GrpcError::internal("DATA before response headers"));
                    }
                    st.data.extend(unpad(&f)?);
                    if st.data.len() > MAX_BODY {
                        return Err(GrpcError::new(RESOURCE_EXHAUSTED, "response larger than 64 MiB"));
                    }
                    if f.flags & END_STREAM != 0 {
                        st.ended = true;
                    } else if n > 0 {
                        self.write_frame(WINDOW_UPDATE, 0, st.id, &n.to_be_bytes())?;
                    }
                }
            }
            HEADERS => {
                let h = self.header_block(&f)?;
                if f.stream == st.id && !st.ended {
                    if st.headers.is_none() {
                        st.headers = Some(h);
                    } else {
                        st.trailers = Some(h);
                    }
                    if f.flags & END_STREAM != 0 {
                        st.ended = true;
                    }
                }
            }
            RST_STREAM if f.stream == st.id => {
                let code = f.payload.get(..4).map(|b| u32::from_be_bytes([b[0], b[1], b[2], b[3]])).unwrap_or(0);
                let grpc = match code {
                    7 => UNAVAILABLE,
                    8 => CANCELLED,
                    11 => RESOURCE_EXHAUSTED,
                    12 => PERMISSION_DENIED,
                    _ => INTERNAL,
                };
                debug!("grpc: stream {} reset by the server, HTTP/2 error code {code}", st.id);
                return Err(GrpcError::new(grpc, format!("stream reset by the server (HTTP/2 error code {code})")));
            }
            SETTINGS if f.flags & ACK == 0 => {
                if f.payload.len() % 6 != 0 {
                    return Err(GrpcError::internal("malformed SETTINGS frame"));
                }
                for s in f.payload.chunks(6) {
                    let v = u32::from_be_bytes([s[2], s[3], s[4], s[5]]);
                    match u16::from_be_bytes([s[0], s[1]]) {
                        4 => {
                            if v > 0x7fff_ffff {
                                return Err(GrpcError::internal("initial window size too large"));
                            }
                            st.send_window += v as i64 - self.peer_window;
                            self.peer_window = v as i64;
                        }
                        _ => {}
                    }
                }
                self.write_frame(SETTINGS, ACK, 0, &[])?;
            }
            PING if f.flags & ACK == 0 => self.write_frame(PING, ACK, 0, &f.payload)?,
            GOAWAY => {
                let b = &f.payload;
                if b.len() < 8 {
                    return Err(GrpcError::internal("malformed GOAWAY frame"));
                }
                let last = u32::from_be_bytes([b[0], b[1], b[2], b[3]]) & 0x7fff_ffff;
                let code = u32::from_be_bytes([b[4], b[5], b[6], b[7]]);
                self.goaway = Some(last);
                debug!("grpc: GOAWAY from the server, code {code}, last stream {last}");
                if last < st.id {
                    let debug = String::from_utf8_lossy(&b[8..]);
                    return Err(GrpcError::new(UNAVAILABLE, format!("server sent GOAWAY (code {code}): {debug}")));
                }
            }
            WINDOW_UPDATE => {
                let b = &f.payload;
                if b.len() != 4 {
                    return Err(GrpcError::internal("malformed WINDOW_UPDATE frame"));
                }
                let inc = (u32::from_be_bytes([b[0], b[1], b[2], b[3]]) & 0x7fff_ffff) as i64;
                if f.stream == 0 {
                    self.send_window += inc;
                } else if f.stream == st.id {
                    st.send_window += inc;
                }
            }
            PUSH_PROMISE => return Err(GrpcError::internal("server pushed a stream though push is off")),
            CONTINUATION => return Err(GrpcError::internal("CONTINUATION frame without HEADERS")),
            _ => {}
        }
        Ok(())
    }
}

/// What a server's method does with one call: given the method's path and the request
/// message, it sends its answer messages on the stream (one for a unary call, any number
/// for a server-streaming one) and says how the call ended.
pub type Handler = dyn Fn(&str, &[u8], &ServerStream) -> Result<(), GrpcError> + Send + Sync;

/// A gRPC server on a unix socket, as kubelet serves its device plugin registration:
/// HTTP/2 with prior knowledge, each call handled by a thread of its own.
pub struct Server {
    path: std::path::PathBuf,
    stopped: Arc<AtomicBool>,
    conns: Arc<Mutex<Vec<UnixStream>>>,
}

impl Server {
    /// Serves `handler` on `path`, replacing whatever file was there; the socket is the
    /// owner's only (as a plugin socket under /var/lib/kubelet is root's).
    pub fn bind(path: &Path, handler: Arc<Handler>) -> io::Result<Server> {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::remove_file(path);
        let l = UnixListener::bind(path)?;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        let stopped = Arc::new(AtomicBool::new(false));
        let conns: Arc<Mutex<Vec<UnixStream>>> = Arc::new(Mutex::new(Vec::new()));
        let (st, cs, shown) = (stopped.clone(), conns.clone(), path.display().to_string());
        std::thread::Builder::new().name("grpc-accept".into()).spawn(move || {
            for s in l.incoming() {
                if st.load(SeqCst) {
                    return;
                }
                match s {
                    Ok(s) => {
                        if let Ok(c) = s.try_clone() {
                            let mut l = cs.lock().unwrap_or_else(|e| e.into_inner());
                            l.retain(|c: &UnixStream| c.peer_addr().is_ok() && c.take_error().ok().flatten().is_none());
                            l.push(c);
                        }
                        let (h, shown) = (handler.clone(), shown.clone());
                        let _ = std::thread::Builder::new().name("grpc-conn".into()).stack_size(256 << 10).spawn(move || {
                            if let Err(e) = serve_conn(s, h) {
                                trace!("grpc server {shown}: connection ended: {e}");
                            }
                        });
                    }
                    Err(e) => {
                        warn!("grpc server {shown}: accept: {e}");
                        std::thread::sleep(Duration::from_millis(100));
                    }
                }
            }
        })?;
        debug!("grpc server: listening on {}", path.display());
        Ok(Server { path: path.to_path_buf(), stopped, conns })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Stops serving: the socket removed, its connections shut down.
    pub fn stop(&self) {
        if self.stopped.swap(true, SeqCst) {
            return;
        }
        for c in self.conns.lock().unwrap_or_else(|e| e.into_inner()).drain(..) {
            let _ = c.shutdown(std::net::Shutdown::Both);
        }
        // The accept loop wakes up to a connection of our own and sees it is over.
        let _ = UnixStream::connect(&self.path);
        let _ = std::fs::remove_file(&self.path);
    }
}

/// The writing side of a server connection, which the calls' threads share: the frames
/// waiting for the writer thread, and the peer's flow control windows (the connection's and
/// each open stream's). Nobody writes the socket but the writer: the reader must never wait on
/// a write (the client may be waiting for its WINDOW_UPDATEs to be read before it reads more).
struct Out {
    queue: VecDeque<Vec<u8>>,
    conn_window: i64,
    initial: i64,
    windows: HashMap<u32, i64>,
    dead: bool,
}

struct Shared {
    out: Mutex<Out>,
    /// Windows grew, or the connection ended.
    cv: Condvar,
    /// Frames to write.
    wake: Condvar,
}

/// The lock of a connection's writing side: frames queued under it are handed to the
/// writer when it is let go.
struct Guard<'a> {
    g: Option<std::sync::MutexGuard<'a, Out>>,
    wake: &'a Condvar,
}

impl std::ops::Deref for Guard<'_> {
    type Target = Out;
    fn deref(&self) -> &Out {
        self.g.as_ref().expect("held")
    }
}

impl std::ops::DerefMut for Guard<'_> {
    fn deref_mut(&mut self) -> &mut Out {
        self.g.as_mut().expect("held")
    }
}

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        if self.g.as_ref().is_some_and(|g| !g.queue.is_empty()) {
            self.wake.notify_one();
        }
    }
}

impl Shared {
    fn lock(&self) -> Guard<'_> {
        Guard { g: Some(self.out.lock().unwrap_or_else(|e| e.into_inner())), wake: &self.wake }
    }

    /// Waits on `cv` up to `t`, the queued frames handed to the writer first.
    fn wait<'a>(&'a self, mut o: Guard<'a>, t: Duration) -> Guard<'a> {
        if !o.queue.is_empty() {
            self.wake.notify_one();
        }
        let g = o.g.take().expect("held");
        let g = self.cv.wait_timeout(g, t).unwrap_or_else(|e| e.into_inner()).0;
        Guard { g: Some(g), wake: &self.wake }
    }

    fn end(&self) {
        self.lock().dead = true;
        self.cv.notify_all();
        self.wake.notify_all();
    }
}

impl Out {
    fn frame(&mut self, kind: u8, flags: u8, stream: u32, payload: &[u8]) -> io::Result<()> {
        if self.dead {
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, "connection ended"));
        }
        let mut b = Vec::with_capacity(9 + payload.len());
        b.extend(frame_header(kind, flags, stream, payload.len()));
        b.extend(payload);
        self.queue.push_back(b);
        Ok(())
    }
}

/// Writes the queued frames until the connection ends.
fn writer(shared: Arc<Shared>, mut w: UnixStream) {
    loop {
        let batch: Vec<Vec<u8>> = {
            let mut o = shared.lock();
            while o.queue.is_empty() && !o.dead {
                let g = o.g.take().expect("held");
                o = Guard { g: Some(shared.wake.wait(g).unwrap_or_else(|e| e.into_inner())), wake: &shared.wake };
            }
            if o.queue.is_empty() {
                return;
            }
            o.queue.drain(..).collect()
        };
        let buf: Vec<u8> = batch.concat();
        if w.write_all(&buf).is_err() {
            shared.end();
            return;
        }
    }
}

/// One call's answer, as its handler sends it.
pub struct ServerStream {
    shared: Arc<Shared>,
    id: u32,
    headers_sent: AtomicBool,
}

impl ServerStream {
    fn gone() -> GrpcError {
        GrpcError::new(CANCELLED, "the client went away")
    }

    fn headers(&self, o: &mut Out) -> Result<(), GrpcError> {
        if !self.headers_sent.swap(true, SeqCst) {
            let block = encode_headers(&[(":status", "200"), ("content-type", "application/grpc")]);
            o.frame(HEADERS, END_HEADERS, self.id, &block).map_err(|_| Self::gone())?;
        }
        Ok(())
    }

    /// Sends one message, waiting for the client's window when it is spent.
    pub fn send(&self, message: &[u8]) -> Result<(), GrpcError> {
        let mut body = Vec::with_capacity(5 + message.len());
        body.push(0);
        body.extend((message.len() as u32).to_be_bytes());
        body.extend(message);
        let mut o = self.shared.lock();
        self.headers(&mut o)?;
        let mut sent = 0;
        while sent < body.len() {
            if o.dead {
                return Err(Self::gone());
            }
            let Some(&w) = o.windows.get(&self.id) else { return Err(GrpcError::new(CANCELLED, "the client cancelled the call")) };
            let room = w.min(o.conn_window).min(MAX_FRAME as i64);
            if room <= 0 {
                o = self.shared.wait(o, Duration::from_secs(1));
                continue;
            }
            let n = (room as usize).min(body.len() - sent);
            o.frame(DATA, 0, self.id, &body[sent..sent + n]).map_err(|_| Self::gone())?;
            sent += n;
            o.conn_window -= n as i64;
            if let Some(w) = o.windows.get_mut(&self.id) {
                *w -= n as i64;
            }
        }
        Ok(())
    }

    /// Whether the client is gone, or cancelled the call.
    pub fn closed(&self) -> bool {
        let o = self.shared.lock();
        o.dead || !o.windows.contains_key(&self.id)
    }

    /// Waits up to `t` for the client to go (true) or for `t` to pass (false).
    pub fn wait_closed(&self, t: Duration) -> bool {
        let end = Instant::now() + t;
        let mut o = self.shared.lock();
        loop {
            if o.dead || !o.windows.contains_key(&self.id) {
                return true;
            }
            let left = end.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            o = self.shared.wait(o, left);
        }
    }

    /// The trailers: grpc-status, and grpc-message for an error (headers and trailers in
    /// one block when nothing was sent before).
    fn finish(&self, result: Result<(), GrpcError>) {
        let mut o = self.shared.lock();
        if o.dead || !o.windows.contains_key(&self.id) {
            return;
        }
        let (code, message) = match &result {
            Ok(()) => (OK, String::new()),
            Err(e) => (e.code, percent_encode(&e.message.chars().take(1024).collect::<String>())),
        };
        let code = code.to_string();
        let mut h: Vec<(&str, &str)> = Vec::new();
        if !self.headers_sent.swap(true, SeqCst) {
            h.extend([(":status", "200"), ("content-type", "application/grpc")]);
        }
        h.push(("grpc-status", &code));
        if !message.is_empty() {
            h.push(("grpc-message", &message));
        }
        let _ = o.frame(HEADERS, END_HEADERS | END_STREAM, self.id, &encode_headers(&h));
        o.windows.remove(&self.id);
    }
}

/// `s` as grpc-message carries it: bytes outside printable ASCII, and '%', as %XX.
pub fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if (0x20..0x7f).contains(&b) && b != b'%' {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// A request being received: its method and the body so far.
struct Incoming {
    method: String,
    data: Vec<u8>,
}

/// Serves one client connection until it ends.
fn serve_conn(s: UnixStream, handler: Arc<Handler>) -> Result<(), GrpcError> {
    let mut r = BufReader::with_capacity(MAX_FRAME + 9, s.try_clone().map_err(GrpcError::io)?);
    let shared = Arc::new(Shared {
        out: Mutex::new(Out { queue: VecDeque::new(), conn_window: 65535, initial: 65535, windows: HashMap::new(), dead: false }),
        cv: Condvar::new(),
        wake: Condvar::new(),
    });
    let w = s.try_clone().map_err(GrpcError::io)?;
    let sh = shared.clone();
    let wt = std::thread::Builder::new().name("grpc-write".into()).stack_size(128 << 10).spawn(move || writer(sh, w)).map_err(GrpcError::io)?;
    let result = serve_frames(&mut r, &shared, &handler);
    shared.end();
    let _ = wt.join();
    let _ = s.shutdown(std::net::Shutdown::Both);
    result
}

fn serve_frames(r: &mut BufReader<UnixStream>, shared: &Arc<Shared>, handler: &Arc<Handler>) -> Result<(), GrpcError> {
    let mut preface = [0u8; 24];
    r.read_exact(&mut preface).map_err(GrpcError::io)?;
    if preface != PREFACE {
        return Err(GrpcError::internal("not an HTTP/2 client preface"));
    }
    // Our SETTINGS at once: grpc-go's client waits for them before it calls.
    shared.lock().frame(SETTINGS, 0, 0, &[]).map_err(GrpcError::io)?;
    let mut hpack = Decoder::new(4096);
    let mut incoming: HashMap<u32, Incoming> = HashMap::new();
    loop {
        let f = match read_frame(r, MAX_FRAME) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(e) => return Err(GrpcError::io(e)),
        };
        let mut done = None;
        match f.kind {
            HEADERS => {
                let mut block = unpad(&f)?.to_vec();
                let mut end = f.flags & END_HEADERS != 0;
                while !end {
                    let c = read_frame(r, MAX_FRAME).map_err(GrpcError::io)?;
                    if c.kind != CONTINUATION || c.stream != f.stream {
                        return Err(GrpcError::internal("header block interrupted by another frame"));
                    }
                    block.extend(&c.payload);
                    if block.len() > MAX_HEADER_LIST {
                        return Err(GrpcError::internal("header block too large"));
                    }
                    end = c.flags & END_HEADERS != 0;
                }
                let h = hpack.decode(&block).map_err(|e| GrpcError::internal(format!("hpack: {e}")))?;
                if f.stream == 0 || f.stream % 2 == 0 {
                    return Err(GrpcError::internal("HEADERS on a stream a client cannot open"));
                }
                if !incoming.contains_key(&f.stream) {
                    let method = h.iter().find(|(k, _)| k == ":path").map(|(_, v)| v.clone()).unwrap_or_default();
                    incoming.insert(f.stream, Incoming { method, data: Vec::new() });
                    let mut o = shared.lock();
                    let initial = o.initial;
                    o.windows.insert(f.stream, initial);
                }
                if f.flags & END_STREAM != 0 {
                    done = Some(f.stream);
                }
            }
            DATA => {
                let n = f.payload.len() as u32;
                if n > 0 {
                    let mut o = shared.lock();
                    o.frame(WINDOW_UPDATE, 0, 0, &n.to_be_bytes()).map_err(GrpcError::io)?;
                    if f.flags & END_STREAM == 0 {
                        o.frame(WINDOW_UPDATE, 0, f.stream, &n.to_be_bytes()).map_err(GrpcError::io)?;
                    }
                }
                if let Some(i) = incoming.get_mut(&f.stream) {
                    i.data.extend(unpad(&f)?);
                    if i.data.len() > MAX_BODY {
                        return Err(GrpcError::new(RESOURCE_EXHAUSTED, "request larger than 64 MiB"));
                    }
                    if f.flags & END_STREAM != 0 {
                        done = Some(f.stream);
                    }
                }
            }
            SETTINGS if f.flags & ACK == 0 => {
                if f.payload.len() % 6 != 0 {
                    return Err(GrpcError::internal("malformed SETTINGS frame"));
                }
                let mut o = shared.lock();
                for s in f.payload.chunks(6) {
                    let v = u32::from_be_bytes([s[2], s[3], s[4], s[5]]);
                    if u16::from_be_bytes([s[0], s[1]]) == 4 {
                        if v > 0x7fff_ffff {
                            return Err(GrpcError::internal("initial window size too large"));
                        }
                        let delta = v as i64 - o.initial;
                        o.initial = v as i64;
                        for w in o.windows.values_mut() {
                            *w += delta;
                        }
                    }
                }
                o.frame(SETTINGS, ACK, 0, &[]).map_err(GrpcError::io)?;
                drop(o);
                shared.cv.notify_all();
            }
            PING if f.flags & ACK == 0 => shared.lock().frame(PING, ACK, 0, &f.payload).map_err(GrpcError::io)?,
            WINDOW_UPDATE => {
                let b = &f.payload;
                if b.len() != 4 {
                    return Err(GrpcError::internal("malformed WINDOW_UPDATE frame"));
                }
                let inc = (u32::from_be_bytes([b[0], b[1], b[2], b[3]]) & 0x7fff_ffff) as i64;
                let mut o = shared.lock();
                if f.stream == 0 {
                    o.conn_window += inc;
                } else if let Some(w) = o.windows.get_mut(&f.stream) {
                    *w += inc;
                }
                drop(o);
                shared.cv.notify_all();
            }
            RST_STREAM => {
                incoming.remove(&f.stream);
                shared.lock().windows.remove(&f.stream);
                shared.cv.notify_all();
            }
            GOAWAY => return Ok(()),
            PUSH_PROMISE => return Err(GrpcError::internal("a client cannot push")),
            CONTINUATION => return Err(GrpcError::internal("CONTINUATION frame without HEADERS")),
            _ => {}
        }
        let Some(id) = done else { continue };
        let Some(req) = incoming.remove(&id) else { continue };
        let stream = ServerStream { shared: shared.clone(), id, headers_sent: AtomicBool::new(false) };
        let h = handler.clone();
        let _ = std::thread::Builder::new().name("grpc-call".into()).stack_size(256 << 10).spawn(move || {
            let result = match split_message(&req.data) {
                Ok(Some((m, _))) => {
                    trace!("grpc server: {} stream {id}, {} bytes", req.method, m.len());
                    h(&req.method, m, &stream)
                }
                Ok(None) if req.data.is_empty() => h(&req.method, &[], &stream),
                Ok(None) => Err(GrpcError::internal("truncated request message")),
                Err(e) => Err(e),
            };
            if let Err(e) = &result {
                debug!("grpc server: {}: {e}", req.method);
            }
            stream.finish(result);
        });
    }
}

/// The HPACK static table (RFC 7541 Appendix A); index 1 is entry 0.
const STATIC: [(&str, &str); 61] = [
    (":authority", ""), (":method", "GET"), (":method", "POST"), (":path", "/"), (":path", "/index.html"),
    (":scheme", "http"), (":scheme", "https"), (":status", "200"), (":status", "204"), (":status", "206"),
    (":status", "304"), (":status", "400"), (":status", "404"), (":status", "500"), ("accept-charset", ""),
    ("accept-encoding", "gzip, deflate"), ("accept-language", ""), ("accept-ranges", ""), ("accept", ""),
    ("access-control-allow-origin", ""), ("age", ""), ("allow", ""), ("authorization", ""),
    ("cache-control", ""), ("content-disposition", ""), ("content-encoding", ""), ("content-language", ""),
    ("content-length", ""), ("content-location", ""), ("content-range", ""), ("content-type", ""),
    ("cookie", ""), ("date", ""), ("etag", ""), ("expect", ""), ("expires", ""), ("from", ""), ("host", ""),
    ("if-match", ""), ("if-modified-since", ""), ("if-none-match", ""), ("if-range", ""),
    ("if-unmodified-since", ""), ("last-modified", ""), ("link", ""), ("location", ""), ("max-forwards", ""),
    ("proxy-authenticate", ""), ("proxy-authorization", ""), ("range", ""), ("referer", ""), ("refresh", ""),
    ("retry-after", ""), ("server", ""), ("set-cookie", ""), ("strict-transport-security", ""),
    ("transfer-encoding", ""), ("user-agent", ""), ("vary", ""), ("via", ""), ("www-authenticate", ""),
];

/// Appends HPACK integer `v` with an `n`-bit prefix, `first` holding the bits above it.
fn put_int(b: &mut Vec<u8>, n: u8, first: u8, mut v: usize) {
    let max = (1usize << n) - 1;
    if v < max {
        b.push(first | v as u8);
        return;
    }
    b.push(first | max as u8);
    v -= max;
    while v >= 128 {
        b.push((v % 128 + 128) as u8);
        v /= 128;
    }
    b.push(v as u8);
}

/// Appends an HPACK string literal, without Huffman coding.
fn put_str(b: &mut Vec<u8>, s: &str) {
    put_int(b, 7, 0, s.len());
    b.extend(s.as_bytes());
}

/// A header block for `headers`: a static table entry where one matches
/// whole, else a literal without indexing (naming a static entry if one
/// has the name). The dynamic table is never used, so it needs no state.
pub fn encode_headers(headers: &[(&str, &str)]) -> Vec<u8> {
    let mut b = Vec::new();
    for &(name, value) in headers {
        if let Some(i) = STATIC.iter().position(|&(n, v)| n == name && v == value) {
            put_int(&mut b, 7, 0x80, i + 1);
        } else if let Some(i) = STATIC.iter().position(|&(n, _)| n == name) {
            put_int(&mut b, 4, 0, i + 1);
            put_str(&mut b, value);
        } else {
            put_int(&mut b, 4, 0, 0);
            put_str(&mut b, name);
            put_str(&mut b, value);
        }
    }
    b
}

/// An HPACK decoder: the dynamic table one connection's header blocks share.
pub struct Decoder {
    table: VecDeque<(String, String)>,
    size: usize,
    /// The table size the peer last set, at most `limit`.
    max: usize,
    /// The table size kib advertised (SETTINGS_HEADER_TABLE_SIZE).
    limit: usize,
}

impl Decoder {
    pub fn new(limit: usize) -> Decoder {
        Decoder { table: VecDeque::new(), size: 0, max: limit, limit }
    }

    fn evict(&mut self) {
        while self.size > self.max {
            let (n, v) = self.table.pop_back().unwrap();
            self.size -= n.len() + v.len() + 32;
        }
    }

    fn insert(&mut self, name: String, value: String) {
        self.size += name.len() + value.len() + 32;
        self.table.push_front((name, value));
        self.evict();
    }

    fn entry(&self, i: usize) -> Result<(String, String), String> {
        if i == 0 {
            return Err("index 0".into());
        }
        if i <= STATIC.len() {
            let (n, v) = STATIC[i - 1];
            return Ok((n.to_string(), v.to_string()));
        }
        self.table.get(i - STATIC.len() - 1).cloned().ok_or_else(|| format!("index {i} out of the table"))
    }

    /// The size of the dynamic table, as RFC 7541 counts it.
    pub fn table_size(&self) -> usize {
        self.size
    }

    /// The dynamic table, newest entry first.
    pub fn table(&self) -> impl Iterator<Item = &(String, String)> {
        self.table.iter()
    }

    /// Decodes one whole header block into its header list.
    pub fn decode(&mut self, b: &[u8]) -> Result<Vec<(String, String)>, String> {
        let mut out = Vec::new();
        let mut total = 0;
        let mut p = 0;
        let mut may_resize = true;
        while p < b.len() {
            let c = b[p];
            if c & 0x80 != 0 {
                let i = int(b, &mut p, 7)?;
                out.push(self.entry(i)?);
            } else if c & 0xe0 == 0x20 {
                if !may_resize {
                    return Err("table size update after a header".into());
                }
                let n = int(b, &mut p, 5)?;
                if n > self.limit {
                    return Err(format!("table size {n} above the {} advertised", self.limit));
                }
                self.max = n;
                self.evict();
                continue;
            } else {
                let (prefix, index) = if c & 0xc0 == 0x40 { (6, true) } else { (4, false) };
                let i = int(b, &mut p, prefix)?;
                let name = if i == 0 { string(b, &mut p)? } else { self.entry(i)?.0 };
                let value = string(b, &mut p)?;
                if index {
                    self.insert(name.clone(), value.clone());
                }
                out.push((name, value));
            }
            may_resize = false;
            let (n, v) = out.last().unwrap();
            total += n.len() + v.len() + 32;
            if total > MAX_HEADER_LIST {
                return Err("header list too large".into());
            }
        }
        Ok(out)
    }
}

/// Reads an HPACK integer with an `n`-bit prefix at `b[*p]`.
fn int(b: &[u8], p: &mut usize, n: u8) -> Result<usize, String> {
    let max = (1usize << n) - 1;
    let mut v = (*b.get(*p).ok_or("truncated integer")? as usize) & max;
    *p += 1;
    if v < max {
        return Ok(v);
    }
    let mut shift = 0;
    loop {
        let c = *b.get(*p).ok_or("truncated integer")?;
        *p += 1;
        if shift > 28 {
            return Err("integer too large".into());
        }
        v += ((c & 0x7f) as usize) << shift;
        shift += 7;
        if c & 0x80 == 0 {
            return Ok(v);
        }
    }
}

/// Reads an HPACK string literal at `b[*p]`, Huffman coded or not.
fn string(b: &[u8], p: &mut usize) -> Result<String, String> {
    let huff = *b.get(*p).ok_or("truncated string")? & 0x80 != 0;
    let n = int(b, p, 7)?;
    let s = b.get(*p..*p + n).ok_or("truncated string")?;
    *p += n;
    let raw = if huff { huffman_decode(s)? } else { s.to_vec() };
    Ok(String::from_utf8_lossy(&raw).into_owned())
}

/// Decodes a Huffman coded string (RFC 7541 5.2): EOS inside it, or padding
/// longer than 7 bits or not all ones, is an error.
pub fn huffman_decode(s: &[u8]) -> Result<Vec<u8>, String> {
    let tree = huffman_tree();
    let mut out = Vec::with_capacity(s.len() * 8 / 5);
    let mut node = 0usize;
    let mut depth = 0;
    let mut ones = true;
    for &byte in s {
        for i in (0..8).rev() {
            let bit = (byte >> i) & 1;
            ones &= bit == 1;
            depth += 1;
            let next = tree[node][bit as usize];
            if next & LEAF != 0 {
                let sym = next & !LEAF;
                if sym == 256 {
                    return Err("EOS in a Huffman string".into());
                }
                out.push(sym as u8);
                node = 0;
                depth = 0;
                ones = true;
            } else if next == 0 {
                return Err("invalid Huffman code".into());
            } else {
                node = next as usize;
            }
        }
    }
    if depth > 7 || !ones {
        return Err("invalid Huffman padding".into());
    }
    Ok(out)
}

/// Encodes `s` with the HPACK Huffman code, padding with ones.
pub fn huffman_encode(s: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut acc: u64 = 0;
    let mut bits = 0;
    for &c in s {
        let (code, len) = HUFFMAN[c as usize];
        acc = (acc << len) | code as u64;
        bits += len as u32;
        while bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    if bits > 0 {
        out.push(((acc << (8 - bits)) | (0xff >> bits)) as u8);
    }
    out
}

const LEAF: u16 = 0x8000;

/// The Huffman code as a binary tree: node 0 is the root, each node holds
/// its two children, a child with `LEAF` set is a symbol (256 being EOS).
fn huffman_tree() -> &'static Vec<[u16; 2]> {
    static TREE: OnceLock<Vec<[u16; 2]>> = OnceLock::new();
    TREE.get_or_init(|| {
        let mut t = vec![[0u16; 2]];
        let codes = HUFFMAN.iter().copied().chain([(0x3fff_ffff, 30)]);
        for (sym, (code, len)) in codes.enumerate() {
            let mut node = 0;
            for i in (0..len).rev() {
                let bit = ((code >> i) & 1) as usize;
                if i == 0 {
                    t[node][bit] = LEAF | sym as u16;
                } else {
                    if t[node][bit] == 0 {
                        t.push([0, 0]);
                        t[node][bit] = (t.len() - 1) as u16;
                    }
                    node = t[node][bit] as usize;
                }
            }
        }
        t
    })
}

/// The Huffman code of each byte (RFC 7541 Appendix B): its bits, right-aligned, and their count.
const HUFFMAN: [(u32, u8); 256] = [
    (0x1ff8, 13), (0x7fffd8, 23), (0xfffffe2, 28), (0xfffffe3, 28), (0xfffffe4, 28), (0xfffffe5, 28),
    (0xfffffe6, 28), (0xfffffe7, 28), (0xfffffe8, 28), (0xffffea, 24), (0x3ffffffc, 30), (0xfffffe9, 28),
    (0xfffffea, 28), (0x3ffffffd, 30), (0xfffffeb, 28), (0xfffffec, 28), (0xfffffed, 28), (0xfffffee, 28),
    (0xfffffef, 28), (0xffffff0, 28), (0xffffff1, 28), (0xffffff2, 28), (0x3ffffffe, 30), (0xffffff3, 28),
    (0xffffff4, 28), (0xffffff5, 28), (0xffffff6, 28), (0xffffff7, 28), (0xffffff8, 28), (0xffffff9, 28),
    (0xffffffa, 28), (0xffffffb, 28), (0x14, 6), (0x3f8, 10), (0x3f9, 10), (0xffa, 12),
    (0x1ff9, 13), (0x15, 6), (0xf8, 8), (0x7fa, 11), (0x3fa, 10), (0x3fb, 10),
    (0xf9, 8), (0x7fb, 11), (0xfa, 8), (0x16, 6), (0x17, 6), (0x18, 6),
    (0x0, 5), (0x1, 5), (0x2, 5), (0x19, 6), (0x1a, 6), (0x1b, 6),
    (0x1c, 6), (0x1d, 6), (0x1e, 6), (0x1f, 6), (0x5c, 7), (0xfb, 8),
    (0x7ffc, 15), (0x20, 6), (0xffb, 12), (0x3fc, 10), (0x1ffa, 13), (0x21, 6),
    (0x5d, 7), (0x5e, 7), (0x5f, 7), (0x60, 7), (0x61, 7), (0x62, 7),
    (0x63, 7), (0x64, 7), (0x65, 7), (0x66, 7), (0x67, 7), (0x68, 7),
    (0x69, 7), (0x6a, 7), (0x6b, 7), (0x6c, 7), (0x6d, 7), (0x6e, 7),
    (0x6f, 7), (0x70, 7), (0x71, 7), (0x72, 7), (0xfc, 8), (0x73, 7),
    (0xfd, 8), (0x1ffb, 13), (0x7fff0, 19), (0x1ffc, 13), (0x3ffc, 14), (0x22, 6),
    (0x7ffd, 15), (0x3, 5), (0x23, 6), (0x4, 5), (0x24, 6), (0x5, 5),
    (0x25, 6), (0x26, 6), (0x27, 6), (0x6, 5), (0x74, 7), (0x75, 7),
    (0x28, 6), (0x29, 6), (0x2a, 6), (0x7, 5), (0x2b, 6), (0x76, 7),
    (0x2c, 6), (0x8, 5), (0x9, 5), (0x2d, 6), (0x77, 7), (0x78, 7),
    (0x79, 7), (0x7a, 7), (0x7b, 7), (0x7ffe, 15), (0x7fc, 11), (0x3ffd, 14),
    (0x1ffd, 13), (0xffffffc, 28), (0xfffe6, 20), (0x3fffd2, 22), (0xfffe7, 20), (0xfffe8, 20),
    (0x3fffd3, 22), (0x3fffd4, 22), (0x3fffd5, 22), (0x7fffd9, 23), (0x3fffd6, 22), (0x7fffda, 23),
    (0x7fffdb, 23), (0x7fffdc, 23), (0x7fffdd, 23), (0x7fffde, 23), (0xffffeb, 24), (0x7fffdf, 23),
    (0xffffec, 24), (0xffffed, 24), (0x3fffd7, 22), (0x7fffe0, 23), (0xffffee, 24), (0x7fffe1, 23),
    (0x7fffe2, 23), (0x7fffe3, 23), (0x7fffe4, 23), (0x1fffdc, 21), (0x3fffd8, 22), (0x7fffe5, 23),
    (0x3fffd9, 22), (0x7fffe6, 23), (0x7fffe7, 23), (0xffffef, 24), (0x3fffda, 22), (0x1fffdd, 21),
    (0xfffe9, 20), (0x3fffdb, 22), (0x3fffdc, 22), (0x7fffe8, 23), (0x7fffe9, 23), (0x1fffde, 21),
    (0x7fffea, 23), (0x3fffdd, 22), (0x3fffde, 22), (0xfffff0, 24), (0x1fffdf, 21), (0x3fffdf, 22),
    (0x7fffeb, 23), (0x7fffec, 23), (0x1fffe0, 21), (0x1fffe1, 21), (0x3fffe0, 22), (0x1fffe2, 21),
    (0x7fffed, 23), (0x3fffe1, 22), (0x7fffee, 23), (0x7fffef, 23), (0xfffea, 20), (0x3fffe2, 22),
    (0x3fffe3, 22), (0x3fffe4, 22), (0x7ffff0, 23), (0x3fffe5, 22), (0x3fffe6, 22), (0x7ffff1, 23),
    (0x3ffffe0, 26), (0x3ffffe1, 26), (0xfffeb, 20), (0x7fff1, 19), (0x3fffe7, 22), (0x7ffff2, 23),
    (0x3fffe8, 22), (0x1ffffec, 25), (0x3ffffe2, 26), (0x3ffffe3, 26), (0x3ffffe4, 26), (0x7ffffde, 27),
    (0x7ffffdf, 27), (0x3ffffe5, 26), (0xfffff1, 24), (0x1ffffed, 25), (0x7fff2, 19), (0x1fffe3, 21),
    (0x3ffffe6, 26), (0x7ffffe0, 27), (0x7ffffe1, 27), (0x3ffffe7, 26), (0x7ffffe2, 27), (0xfffff2, 24),
    (0x1fffe4, 21), (0x1fffe5, 21), (0x3ffffe8, 26), (0x3ffffe9, 26), (0xffffffd, 28), (0x7ffffe3, 27),
    (0x7ffffe4, 27), (0x7ffffe5, 27), (0xfffec, 20), (0xfffff3, 24), (0xfffed, 20), (0x1fffe6, 21),
    (0x3fffe9, 22), (0x1fffe7, 21), (0x1fffe8, 21), (0x7ffff3, 23), (0x3fffea, 22), (0x3fffeb, 22),
    (0x1ffffee, 25), (0x1ffffef, 25), (0xfffff4, 24), (0xfffff5, 24), (0x3ffffea, 26), (0x7ffff4, 23),
    (0x3ffffeb, 26), (0x7ffffe6, 27), (0x3ffffec, 26), (0x3ffffed, 26), (0x7ffffe7, 27), (0x7ffffe8, 27),
    (0x7ffffe9, 27), (0x7ffffea, 27), (0x7ffffeb, 27), (0xffffffe, 28), (0x7ffffec, 27), (0x7ffffed, 27),
    (0x7ffffee, 27), (0x7ffffef, 27), (0x7fffff0, 27), (0x3ffffee, 26),
];

/// Protobuf wire format, for hand-written messages: an encoder that writes
/// fields as proto3 does (zero values left out), and a decoder that splits
/// a message into its fields.
pub mod pb {
    use super::BTreeMap;

    /// Appends varint `v`.
    pub fn put_varint(b: &mut Vec<u8>, mut v: u64) {
        while v >= 0x80 {
            b.push(v as u8 | 0x80);
            v >>= 7;
        }
        b.push(v as u8);
    }

    /// Reads a varint at `b[*p]`.
    pub fn varint(b: &[u8], p: &mut usize) -> Result<u64, String> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let c = *b.get(*p).ok_or("truncated varint")?;
            *p += 1;
            v |= ((c & 0x7f) as u64) << shift;
            if c & 0x80 == 0 {
                return Ok(v);
            }
        }
        Err("varint longer than 10 bytes".into())
    }

    /// A message being written.
    #[derive(Default)]
    pub struct Enc(pub Vec<u8>);

    impl Enc {
        pub fn new() -> Enc {
            Enc(Vec::new())
        }

        fn key(&mut self, n: u32, wire: u8) {
            put_varint(&mut self.0, ((n as u64) << 3) | wire as u64);
        }

        /// A varint field (uint32, uint64, enum), left out when 0.
        pub fn uint(&mut self, n: u32, v: u64) -> &mut Enc {
            if v != 0 {
                self.key(n, 0);
                put_varint(&mut self.0, v);
            }
            self
        }

        /// An int32/int64/enum field, left out when 0 (negative ones take 10 bytes, as protobuf writes them).
        pub fn int(&mut self, n: u32, v: i64) -> &mut Enc {
            self.uint(n, v as u64)
        }

        /// A bool field, left out when false.
        pub fn bool(&mut self, n: u32, v: bool) -> &mut Enc {
            self.uint(n, v as u64)
        }

        /// A bytes field, written even when empty.
        pub fn bytes_always(&mut self, n: u32, v: &[u8]) -> &mut Enc {
            self.key(n, 2);
            put_varint(&mut self.0, v.len() as u64);
            self.0.extend(v);
            self
        }

        /// A bytes field, left out when empty.
        pub fn bytes(&mut self, n: u32, v: &[u8]) -> &mut Enc {
            if !v.is_empty() {
                self.bytes_always(n, v);
            }
            self
        }

        /// A string field, left out when empty.
        pub fn string(&mut self, n: u32, v: &str) -> &mut Enc {
            self.bytes(n, v.as_bytes())
        }

        /// A nested message, written even when empty (its presence counts).
        pub fn message(&mut self, n: u32, m: &Enc) -> &mut Enc {
            self.bytes_always(n, &m.0)
        }

        /// A repeated string field.
        pub fn strings<S: AsRef<str>>(&mut self, n: u32, v: &[S]) -> &mut Enc {
            for s in v {
                self.bytes_always(n, s.as_ref().as_bytes());
            }
            self
        }

        /// A map<string, string> field: one entry message {1: key, 2: value} each.
        pub fn map(&mut self, n: u32, m: &BTreeMap<String, String>) -> &mut Enc {
            for (k, v) in m {
                let mut e = Enc::new();
                e.bytes_always(1, k.as_bytes()).bytes_always(2, v.as_bytes());
                self.message(n, &e);
            }
            self
        }

        pub fn finish(&mut self) -> Vec<u8> {
            std::mem::take(&mut self.0)
        }
    }

    /// The value of one field, by wire type.
    #[derive(Debug, Clone, Copy, PartialEq)]
    pub enum Val<'a> {
        Varint(u64),
        Fixed64(u64),
        Bytes(&'a [u8]),
        Fixed32(u32),
    }

    /// One field of a message: its number and value.
    #[derive(Debug, Clone, Copy, PartialEq)]
    pub struct Field<'a> {
        pub num: u32,
        pub val: Val<'a>,
    }

    impl<'a> Field<'a> {
        pub fn u64(&self) -> Result<u64, String> {
            match self.val {
                Val::Varint(v) | Val::Fixed64(v) => Ok(v),
                Val::Fixed32(v) => Ok(v as u64),
                Val::Bytes(_) => Err(format!("field {} is not a number", self.num)),
            }
        }

        pub fn i64(&self) -> Result<i64, String> {
            self.u64().map(|v| v as i64)
        }

        pub fn bool(&self) -> Result<bool, String> {
            self.u64().map(|v| v != 0)
        }

        pub fn bytes(&self) -> Result<&'a [u8], String> {
            match self.val {
                Val::Bytes(b) => Ok(b),
                _ => Err(format!("field {} is not length-delimited", self.num)),
            }
        }

        pub fn str(&self) -> Result<String, String> {
            String::from_utf8(self.bytes()?.to_vec()).map_err(|_| format!("field {} is not UTF-8", self.num))
        }

        /// The entry of a map<string, string> field.
        pub fn map_entry(&self) -> Result<(String, String), String> {
            let (mut k, mut v) = (String::new(), String::new());
            for f in parse(self.bytes()?)? {
                match f.num {
                    1 => k = f.str()?,
                    2 => v = f.str()?,
                    _ => {}
                }
            }
            Ok((k, v))
        }
    }

    /// The fields of message `b`, in order.
    pub fn parse(b: &[u8]) -> Result<Vec<Field<'_>>, String> {
        let mut out = Vec::new();
        let mut p = 0;
        while p < b.len() {
            let key = varint(b, &mut p)?;
            let num = (key >> 3) as u32;
            if num == 0 {
                return Err("field number 0".into());
            }
            let val = match key & 7 {
                0 => Val::Varint(varint(b, &mut p)?),
                1 => {
                    let s = b.get(p..p + 8).ok_or("truncated fixed64")?;
                    p += 8;
                    Val::Fixed64(u64::from_le_bytes(s.try_into().unwrap()))
                }
                2 => {
                    let n = varint(b, &mut p)? as usize;
                    let s = b.get(p..p.checked_add(n).ok_or("length overflow")?).ok_or("truncated field")?;
                    p += n;
                    Val::Bytes(s)
                }
                5 => {
                    let s = b.get(p..p + 4).ok_or("truncated fixed32")?;
                    p += 4;
                    Val::Fixed32(u32::from_le_bytes(s.try_into().unwrap()))
                }
                w => return Err(format!("unsupported wire type {w}")),
            };
            out.push(Field { num, val });
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::pb::{self, Enc, Val};
    use super::*;

    fn hex(s: &str) -> Vec<u8> {
        let s: String = s.split_whitespace().collect();
        (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
    }

    fn list(v: &[(&str, &str)]) -> Vec<(String, String)> {
        v.iter().map(|&(n, v)| (n.to_string(), v.to_string())).collect()
    }

    #[test]
    fn hpack_integers() {
        // RFC 7541 C.1
        let mut b = Vec::new();
        put_int(&mut b, 5, 0, 10);
        assert_eq!(b, [0x0a]);
        b.clear();
        put_int(&mut b, 5, 0, 1337);
        assert_eq!(b, [0x1f, 0x9a, 0x0a]);
        assert_eq!(int(&b, &mut 0, 5), Ok(1337));
        b.clear();
        put_int(&mut b, 8, 0, 42);
        assert_eq!(int(&b, &mut 0, 8), Ok(42));
        assert!(int(&[0x1f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff], &mut 0, 5).is_err());
    }

    #[test]
    fn hpack_literals() {
        // RFC 7541 C.2.1 to C.2.4
        let mut d = Decoder::new(4096);
        let b = hex("400a 6375 7374 6f6d 2d6b 6579 0d63 7573 746f 6d2d 6865 6164 6572");
        assert_eq!(d.decode(&b).unwrap(), list(&[("custom-key", "custom-header")]));
        assert_eq!(d.table_size(), 55);
        let mut d = Decoder::new(4096);
        assert_eq!(d.decode(&hex("040c 2f73 616d 706c 652f 7061 7468")).unwrap(), list(&[(":path", "/sample/path")]));
        assert_eq!(d.table_size(), 0);
        let b = hex("1008 7061 7373 776f 7264 0673 6563 7265 74");
        assert_eq!(d.decode(&b).unwrap(), list(&[("password", "secret")]));
        assert_eq!(d.table_size(), 0);
        assert_eq!(d.decode(&[0x82]).unwrap(), list(&[(":method", "GET")]));
    }

    fn requests(blocks: [&str; 3], mut d: Decoder) {
        // RFC 7541 C.3 (plain) and C.4 (Huffman): three requests on one connection.
        let first = list(&[(":method", "GET"), (":scheme", "http"), (":path", "/"), (":authority", "www.example.com")]);
        assert_eq!(d.decode(&hex(blocks[0])).unwrap(), first);
        assert_eq!(d.table_size(), 57);
        let mut second = first.clone();
        second.push(("cache-control".into(), "no-cache".into()));
        assert_eq!(d.decode(&hex(blocks[1])).unwrap(), second);
        assert_eq!(d.table_size(), 110);
        let third = list(&[
            (":method", "GET"), (":scheme", "https"), (":path", "/index.html"),
            (":authority", "www.example.com"), ("custom-key", "custom-value"),
        ]);
        assert_eq!(d.decode(&hex(blocks[2])).unwrap(), third);
        assert_eq!(d.table_size(), 164);
        let t: Vec<_> = d.table().cloned().collect();
        assert_eq!(t, list(&[("custom-key", "custom-value"), ("cache-control", "no-cache"), (":authority", "www.example.com")]));
    }

    #[test]
    fn hpack_requests() {
        requests(
            [
                "8286 8441 0f77 7777 2e65 7861 6d70 6c65 2e63 6f6d",
                "8286 84be 5808 6e6f 2d63 6163 6865",
                "8287 85bf 400a 6375 7374 6f6d 2d6b 6579 0c63 7573 746f 6d2d 7661 6c75 65",
            ],
            Decoder::new(4096),
        );
        requests(
            [
                "8286 8441 8cf1 e3c2 e5f2 3a6b a0ab 90f4 ff",
                "8286 84be 5886 a8eb 1064 9cbf",
                "8287 85bf 4088 25a8 49e9 5ba9 7d7f 8925 a849 e95b b8e8 b4bf",
            ],
            Decoder::new(4096),
        );
    }

    fn responses(blocks: [&str; 3]) {
        // RFC 7541 C.5 (plain) and C.6 (Huffman): a 256-byte table, so entries get evicted.
        let mut d = Decoder::new(256);
        let date1 = "Mon, 21 Oct 2013 20:13:21 GMT";
        let first = list(&[(":status", "302"), ("cache-control", "private"), ("date", date1), ("location", "https://www.example.com")]);
        assert_eq!(d.decode(&hex(blocks[0])).unwrap(), first);
        assert_eq!(d.table_size(), 222);
        let mut second = first.clone();
        second[0].1 = "307".into();
        assert_eq!(d.decode(&hex(blocks[1])).unwrap(), second);
        assert_eq!(d.table_size(), 222);
        let third = list(&[
            (":status", "200"), ("cache-control", "private"), ("date", "Mon, 21 Oct 2013 20:13:22 GMT"),
            ("location", "https://www.example.com"), ("content-encoding", "gzip"),
            ("set-cookie", "foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1"),
        ]);
        assert_eq!(d.decode(&hex(blocks[2])).unwrap(), third);
        assert_eq!(d.table_size(), 215);
        assert_eq!(d.table().count(), 3);
    }

    #[test]
    fn hpack_responses() {
        responses([
            "4803 3330 3258 0770 7269 7661 7465 611d 4d6f 6e2c 2032 3120 4f63 7420 3230 3133 2032 303a 3133 3a32 3120 474d 546e 1768 7474 7073 3a2f 2f77 7777 2e65 7861 6d70 6c65 2e63 6f6d",
            "4803 3330 37c1 c0bf",
            "88c1 611d 4d6f 6e2c 2032 3120 4f63 7420 3230 3133 2032 303a 3133 3a32 3220 474d 54c0 5a04 677a 6970 7738 666f 6f3d 4153 444a 4b48 514b 425a 584f 5157 454f 5049 5541 5851 5745 4f49 553b 206d 6178 2d61 6765 3d33 3630 303b 2076 6572 7369 6f6e 3d31",
        ]);
        responses([
            "4882 6402 5885 aec3 771a 4b61 96d0 7abe 9410 54d4 44a8 2005 9504 0b81 66e0 82a6 2d1b ff6e 919d 29ad 1718 63c7 8f0b 97c8 e9ae 82ae 43d3",
            "4883 640e ffc1 c0bf",
            "88c1 6196 d07a be94 1054 d444 a820 0595 040b 8166 e084 a62d 1bff c05a 839b d9ab 77ad 94e7 821d d7f2 e6c7 b335 dfdf cd5b 3960 d5af 2708 7f36 72c1 ab27 0fb5 291f 9587 3160 65c0 03ed 4ee5 b106 3d50 07",
        ]);
    }

    #[test]
    fn hpack_size_updates() {
        let mut d = Decoder::new(4096);
        d.decode(&hex("400a 6375 7374 6f6d 2d6b 6579 0d63 7573 746f 6d2d 6865 6164 6572")).unwrap();
        // An update to 0 empties the table, one back to 4096 keeps it empty.
        assert_eq!(d.decode(&[0x20, 0x3f, 0xe1, 0x1f, 0x82]).unwrap(), list(&[(":method", "GET")]));
        assert_eq!(d.table_size(), 0);
        assert!(d.decode(&[0xbe]).is_err());
        // Above the advertised size, or after a header: refused.
        assert!(d.decode(&[0x3f, 0xe2, 0x1f]).is_err());
        assert!(d.decode(&[0x82, 0x20]).is_err());
    }

    #[test]
    fn huffman() {
        let all: Vec<u8> = (0..=255).collect();
        assert_eq!(huffman_decode(&huffman_encode(&all)).unwrap(), all);
        assert_eq!(huffman_encode(b"www.example.com"), hex("f1e3 c2e5 f23a 6ba0 ab90 f4ff"));
        assert_eq!(huffman_decode(&hex("f1e3 c2e5 f23a 6ba0 ab90 f4ff")).unwrap(), b"www.example.com");
        // Padding of zeros, padding of 8 bits or more, and EOS are refused.
        assert_eq!(huffman_decode(&[0x07]).unwrap(), b"0"); // '0' is 00000, then padding 111
        assert!(huffman_decode(&[0x00]).is_err()); // padding 000
        assert!(huffman_decode(&[0xff]).is_err());
        assert!(huffman_decode(&[0xff, 0xff, 0xff, 0xff]).is_err());
    }

    #[test]
    fn header_encoding() {
        let h = [
            (":method", "POST"), (":scheme", "http"), (":path", "/csi.v1.Node/NodeGetInfo"),
            ("content-type", "application/grpc"), ("te", "trailers"), ("grpc-timeout", "1000m"),
        ];
        let b = encode_headers(&h);
        assert_eq!(&b[..2], &[0x83, 0x86]);
        let mut d = Decoder::new(4096);
        assert_eq!(d.decode(&b).unwrap(), list(&h));
        assert_eq!(d.table_size(), 0);
        let long = "x".repeat(300);
        assert_eq!(d.decode(&encode_headers(&[("x-long", &long)])).unwrap(), list(&[("x-long", &long)]));
    }

    #[test]
    fn frames() {
        let mut b = frame_header(SETTINGS, 0, 0, 6).to_vec();
        b.extend([0, 4, 0, 1, 0, 0]);
        b.extend(frame_header(DATA, END_STREAM | PADDED, 3, 5));
        b.extend([2, b'h', b'i', 0, 0]);
        b.extend(frame_header(HEADERS, END_HEADERS | PRIORITY, 0x8000_0005, 6));
        b.extend([0x80, 0, 0, 1, 16, 0x88]);
        let mut r = &b[..];
        let f = read_frame(&mut r, MAX_FRAME).unwrap();
        assert_eq!(f, Frame { kind: SETTINGS, flags: 0, stream: 0, payload: vec![0, 4, 0, 1, 0, 0] });
        let f = read_frame(&mut r, MAX_FRAME).unwrap();
        assert_eq!((f.kind, f.flags, f.stream), (DATA, END_STREAM | PADDED, 3));
        assert_eq!(unpad(&f).unwrap(), b"hi");
        let f = read_frame(&mut r, MAX_FRAME).unwrap();
        assert_eq!(f.stream, 5);
        assert_eq!(unpad(&f).unwrap(), [0x88]);
        assert!(read_frame(&mut r, MAX_FRAME).is_err());
        let big = frame_header(DATA, 0, 1, MAX_FRAME + 1);
        assert!(read_frame(&mut &big[..], MAX_FRAME).is_err());
        let bad = Frame { kind: DATA, flags: PADDED, stream: 1, payload: vec![9, 1] };
        assert!(unpad(&bad).is_err());
    }

    #[test]
    fn statuses() {
        let ok = |trailers: &[(&str, &str)]| Response {
            headers: list(&[(":status", "200"), ("content-type", "application/grpc")]),
            trailers: list(trailers),
            messages: vec![],
        };
        assert_eq!(ok(&[("grpc-status", "0")]).status(), Ok(()));
        let e = ok(&[("grpc-status", "5"), ("grpc-message", "volume %22v%22 not found: 100%25 %C3%BC")]).status().unwrap_err();
        assert_eq!(e, GrpcError::new(NOT_FOUND, "volume \"v\" not found: 100% ü"));
        assert_eq!(e.to_string(), "rpc error: code = NotFound desc = volume \"v\" not found: 100% ü");
        assert_eq!(ok(&[]).status().unwrap_err().code, INTERNAL);
        let mut r = ok(&[("grpc-status", "0")]);
        r.headers[0].1 = "503".into();
        assert_eq!(r.status().unwrap_err().code, UNAVAILABLE);
        assert_eq!(percent_decode("a%2"), "a%2");
        assert_eq!(percent_decode("%zz%41"), "%zzA");
        assert_eq!(grpc_timeout(Duration::from_secs(120)), "120000m");
        assert_eq!(grpc_timeout(Duration::from_secs(200_000)), "200000S");
    }

    #[test]
    fn protobuf() {
        let mut m = BTreeMap::new();
        m.insert("k".to_string(), "".to_string());
        m.insert("zone".to_string(), "z1".to_string());
        let mut inner = Enc::new();
        inner.string(1, "ext4").strings(2, &["ro", "noatime"]);
        let mut e = Enc::new();
        e.string(1, "vol").map(2, &m).message(4, &inner).bool(6, true).bool(7, false).int(8, -2).uint(9, 300)
            .string(10, "").message(11, &Enc::new()).bytes(12, &[0, 1]);
        let b = e.finish();
        assert_eq!(&b[..5], &[0x0a, 3, b'v', b'o', b'l']);
        let f = pb::parse(&b).unwrap();
        let nums: Vec<u32> = f.iter().map(|f| f.num).collect();
        assert_eq!(nums, [1, 2, 2, 4, 6, 8, 9, 11, 12]);
        assert_eq!(f[0].str().unwrap(), "vol");
        assert_eq!(f[1].map_entry().unwrap(), ("k".to_string(), "".to_string()));
        assert_eq!(f[2].map_entry().unwrap(), ("zone".to_string(), "z1".to_string()));
        let inner: Vec<_> = pb::parse(f[3].bytes().unwrap()).unwrap();
        assert_eq!(inner.len(), 3);
        assert_eq!(inner[2].str().unwrap(), "noatime");
        assert!(f[4].bool().unwrap());
        assert_eq!(f[5].i64().unwrap(), -2);
        assert_eq!(f[6].val, Val::Varint(300));
        assert_eq!(f[7].bytes().unwrap(), b"");
        assert_eq!(f[8].bytes().unwrap(), [0, 1]);
        // Fixed widths, and malformed messages.
        let fixed = [0x09, 1, 0, 0, 0, 0, 0, 0, 0, 0x15, 2, 0, 0, 0];
        let f = pb::parse(&fixed).unwrap();
        assert_eq!((f[0].u64().unwrap(), f[1].u64().unwrap()), (1, 2));
        assert!(pb::parse(&[0x0a, 5, 1]).is_err());
        assert!(pb::parse(&[0x0b]).is_err());
        assert!(pb::parse(&[0x08]).is_err());
        assert!(pb::parse(&[0x00, 0x00]).is_err());
        assert!(f[0].str().is_err());
    }

    #[test]
    fn server_unary_streaming_and_errors() {
        let path = std::env::temp_dir().join(format!("kib-grpc-{}.sock", std::process::id()));
        let handler: Arc<Handler> = Arc::new(|method: &str, req: &[u8], out: &ServerStream| match method {
            "/t.S/Echo" => out.send(req),
            "/t.S/Fail" => Err(GrpcError::new(NOT_FOUND, "no such thing: 100% ü")),
            "/t.S/Count" => {
                let n = req.first().copied().unwrap_or(0);
                for i in 0..n {
                    out.send(&[i])?;
                }
                Ok(())
            }
            "/t.S/Forever" => {
                let mut i = 0u8;
                while !out.wait_closed(Duration::from_millis(10)) {
                    out.send(&[i])?;
                    i = i.wrapping_add(1);
                }
                Ok(())
            }
            _ => Err(GrpcError::new(UNIMPLEMENTED, format!("unknown method {method}"))),
        });
        let server = Server::bind(&path, handler).unwrap();
        let t = Duration::from_secs(5);
        assert_eq!(unary(&path, "/t.S/Echo", b"hello", t).unwrap(), b"hello");
        assert_eq!(unary(&path, "/t.S/Echo", b"", t).unwrap(), b"");
        // Larger than the server's 64 KiB window, so the client waits for its WINDOW_UPDATEs; and
        // an answer of many frames, so the client sends many while the server writes (which
        // once stopped both, the reader waiting on the writer's lock).
        let big: Vec<u8> = (0..(3 << 20)).map(|i| i as u8).collect();
        let mut c = Conn::open(&path, t).unwrap();
        assert_eq!(c.unary("/t.S/Echo", &big, t).unwrap(), big);
        let e = c.unary("/t.S/Fail", b"", t).unwrap_err();
        assert_eq!(e, GrpcError::new(NOT_FOUND, "no such thing: 100% ü"));
        assert_eq!(c.unary("/t.S/Nope", b"", t).unwrap_err().code, UNIMPLEMENTED);
        let r = c.call("/t.S/Count", &[3], t).unwrap();
        r.status().unwrap();
        assert_eq!(r.messages, [vec![0], vec![1], vec![2]]);
        // A server stream read as it comes, then cancelled by the client.
        let mut got = Vec::new();
        c.stream("/t.S/Forever", &[], t, |m| {
            got.push(m[0]);
            got.len() < 5
        }).unwrap();
        assert_eq!(got, [0, 1, 2, 3, 4]);
        let mut c = Conn::open(&path, t).unwrap();
        let mut n = 0;
        c.stream("/t.S/Count", &[4], t, |_| {
            n += 1;
            true
        }).unwrap();
        assert_eq!(n, 4);
        assert_eq!(c.stream("/t.S/Fail", &[], t, |_| true).unwrap_err().code, NOT_FOUND);
        // Stopped: the stream of a client in progress ends, the socket is gone.
        let mut c = Conn::open(&path, t).unwrap();
        let stopper = std::thread::spawn({
            let p = path.clone();
            move || {
                std::thread::sleep(Duration::from_millis(100));
                server.stop();
                p
            }
        });
        let e = c.stream("/t.S/Forever", &[], t, |_| true).unwrap_err();
        assert_eq!(e.code, UNAVAILABLE);
        let p = stopper.join().unwrap();
        assert!(!p.exists());
        assert_eq!(percent_encode("a%b\n\u{fc}"), "a%25b%0A%C3%BC");
    }
}
