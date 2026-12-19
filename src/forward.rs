//! `kubectl port-forward`: the pod's `portforward` subresource in SPDY/3.1, straight after
//! an upgrade or tunneled in WebSocket binary messages (SPDY/3.1+portforward.k8s.io, what
//! kubectl speaks from 1.31). Each forwarded connection is two streams tied by a request
//! id, its error and its data; the data goes to the node over a link of its own, in exec's
//! frames, and from there to the port inside the pod's network namespace.
use crate::exec::{link_frame, link_parse, ws_frame, ws_parse, ReadWrite};
use flate2::{Compress, Compression, Decompress, FlushCompress, FlushDecompress};
use std::collections::HashMap;
use std::io::{self, ErrorKind, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::time::Duration;

/// The SPDY/3 header compression dictionary.
const DICT: &[u8] = include_bytes!("spdy.dict");

const SYN_STREAM: u16 = 1;
const SYN_REPLY: u16 = 2;
const RST_STREAM: u16 = 3;
const PING: u16 = 6;
const GOAWAY: u16 = 7;
const HEADERS: u16 = 8;
const FIN: u8 = 1;

/// The node link's channels: bytes for the pod (none: its end), bytes from it (none: its
/// end), and why the port could not be reached.
pub const TO_POD: u8 = 0;
pub const FROM_POD: u8 = 1;
pub const FAILED: u8 = 3;

/// Header blocks in: zlib with SPDY's dictionary, one stream over the whole session. The
/// dictionary goes first as a stored block: an inflater without dictionaries then starts
/// from it, as one with a preset dictionary would.
struct Inflate {
    z: Decompress,
    header: bool,
}

impl Inflate {
    fn new() -> Inflate {
        let mut z = Decompress::new(false);
        let n = DICT.len() as u16;
        let mut stored = vec![0u8];
        stored.extend(n.to_le_bytes());
        stored.extend((!n).to_le_bytes());
        stored.extend_from_slice(DICT);
        let mut out = Vec::with_capacity(DICT.len() + 64);
        let _ = z.decompress_vec(&stored, &mut out, FlushDecompress::Sync);
        Inflate { z, header: true }
    }

    fn block(&mut self, mut data: &[u8]) -> Result<Vec<u8>, String> {
        // The zlib header, on the first block only: two bytes, and the dictionary's id when it names one.
        if std::mem::take(&mut self.header) {
            let flags = *data.get(1).ok_or("a short header block")?;
            data = data.get(if flags & 0x20 != 0 { 6 } else { 2 }..).ok_or("a short header block")?;
        }
        let mut out = Vec::new();
        loop {
            out.reserve(4096);
            let (before, had) = (self.z.total_in(), out.len());
            self.z.decompress_vec(data, &mut out, FlushDecompress::Sync).map_err(|e| format!("a header block: {e}"))?;
            let used = (self.z.total_in() - before) as usize;
            data = &data[used..];
            if out.len() < out.capacity() && (data.is_empty() || (used == 0 && out.len() == had)) {
                return if data.is_empty() { Ok(out) } else { Err("a header block that does not inflate".into()) };
            }
        }
    }
}

/// Header blocks out: zlib (without the dictionary, which the reader then does not need).
fn deflate(z: &mut Compress, mut data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len() + 64);
    loop {
        let before = z.total_in();
        let _ = z.compress_vec(data, &mut out, FlushCompress::Sync);
        data = &data[(z.total_in() - before) as usize..];
        if data.is_empty() && out.len() < out.capacity() {
            return out;
        }
        out.reserve(4096);
    }
}

fn u32_at(b: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_be_bytes(b.get(at..at + 4)?.try_into().ok()?))
}

/// A header block: the count, then each name and value with its length.
fn encode(headers: &[(&str, &str)]) -> Vec<u8> {
    let mut out = (headers.len() as u32).to_be_bytes().to_vec();
    for (k, v) in headers {
        for x in [k, v] {
            out.extend((x.len() as u32).to_be_bytes());
            out.extend_from_slice(x.as_bytes());
        }
    }
    out
}

fn decode(b: &[u8]) -> Option<Vec<(String, String)>> {
    let n = u32_at(b, 0)? as usize;
    let (mut at, mut out) = (4, Vec::new());
    for _ in 0..n.min(1024) {
        let mut pair = [String::new(), String::new()];
        for x in &mut pair {
            let len = u32_at(b, at)? as usize;
            *x = String::from_utf8_lossy(b.get(at + 4..at + 4 + len)?).into_owned();
            at += 4 + len;
        }
        let [k, v] = pair;
        out.push((k.to_ascii_lowercase(), v));
    }
    Some(out)
}

fn control(kind: u16, flags: u8, data: &[u8]) -> Vec<u8> {
    let mut f = vec![0x80, 3];
    f.extend(kind.to_be_bytes());
    f.push(flags);
    f.extend(&(data.len() as u32).to_be_bytes()[1..]);
    f.extend_from_slice(data);
    f
}

fn data_frame(id: u32, flags: u8, data: &[u8]) -> Vec<u8> {
    let mut f = (id & 0x7fff_ffff).to_be_bytes().to_vec();
    f.push(flags);
    f.extend(&(data.len() as u32).to_be_bytes()[1..]);
    f.extend_from_slice(data);
    f
}

/// What the client's frames ask for.
#[derive(Debug, PartialEq)]
pub enum Event {
    /// A new stream: an error stream or a data stream, for a port, of one forwarded connection.
    Open { id: u32, error: bool, port: Option<u16>, request: String, kind: String },
    /// Bytes on a stream, and whether it is the client's last.
    Data(u32, Vec<u8>, bool),
    Reset(u32),
    Ping(u32),
    /// GOAWAY: the client is done.
    End,
}

/// One side of a SPDY/3.1 session, the server's: frames in as events, frames out.
pub struct Spdy {
    inflate: Inflate,
    deflate: Compress,
}

impl Spdy {
    pub fn new() -> Spdy {
        Spdy { inflate: Inflate::new(), deflate: Compress::new(Compression::fast(), true) }
    }

    /// The whole frames at the start of `buf`, taken out of it.
    pub fn read(&mut self, buf: &mut Vec<u8>) -> Result<Vec<Event>, String> {
        let mut out = Vec::new();
        let mut at = 0;
        while buf.len() >= at + 8 {
            let len = u32_at(buf, at + 4).unwrap_or(0) as usize & 0xff_ffff;
            if buf.len() < at + 8 + len {
                break;
            }
            let (head, body) = (&buf[at..at + 8], &buf[at + 8..at + 8 + len]);
            let flags = head[4];
            if head[0] & 0x80 == 0 {
                out.push(Event::Data(u32_at(head, 0).unwrap_or(0) & 0x7fff_ffff, body.to_vec(), flags & FIN != 0));
            } else {
                let id = u32_at(body, 0).unwrap_or(0) & 0x7fff_ffff;
                match u16::from_be_bytes([head[2], head[3]]) {
                    SYN_STREAM => {
                        let h = decode(&self.inflate.block(body.get(10..).ok_or("a short SYN_STREAM")?)?).ok_or("a bad header block")?;
                        let get = |k: &str| h.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
                        out.push(Event::Open { id, error: get("streamtype") == Some("error"), port: get("port").and_then(|p| p.parse().ok()), request: get("requestid").unwrap_or("").into(), kind: get("streamtype").unwrap_or("").into() });
                        if flags & FIN != 0 {
                            out.push(Event::Data(id, Vec::new(), true));
                        }
                    }
                    // Headers later on a stream: inflated, to keep the inflater in step, and left.
                    SYN_REPLY | HEADERS => drop(self.inflate.block(body.get(4..).unwrap_or(&[]))?),
                    RST_STREAM => out.push(Event::Reset(id)),
                    PING => out.push(Event::Ping(u32_at(body, 0).unwrap_or(0))),
                    GOAWAY => out.push(Event::End),
                    _ => {} // SETTINGS, WINDOW_UPDATE: spdystream keeps no windows
                }
            }
            at += 8 + len;
        }
        buf.drain(..at);
        Ok(out)
    }

    pub fn reply(&mut self, id: u32) -> Vec<u8> {
        let mut body = id.to_be_bytes().to_vec();
        body.extend(deflate(&mut self.deflate, &encode(&[])));
        control(SYN_REPLY, 0, &body)
    }

    pub fn data(&self, id: u32, data: &[u8], fin: bool) -> Vec<u8> {
        data_frame(id, if fin { FIN } else { 0 }, data)
    }

    pub fn ping(&self, id: u32) -> Vec<u8> {
        control(PING, 0, &id.to_be_bytes())
    }
}

/// One forwarded connection: its two streams and the node link of its data.
#[derive(Default)]
struct Conn {
    data: Option<u32>,
    error: Option<u32>,
    link: Option<TcpStream>,
    pending: Vec<u8>,
}

fn readable(e: &io::Error) -> bool {
    matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted)
}

/// A connection done: its data stream ended (unless the client reset it), the error, if any,
/// written on its error stream, which ends too: the client waits for that end.
fn finish(sp: &Spdy, out: &mut Vec<u8>, c: Conn, why: Option<&str>, end_data: bool) {
    if let (Some(d), true) = (c.data, end_data) {
        out.extend(sp.data(d, &[], true));
    }
    if let Some(e) = c.error {
        if let Some(w) = why.filter(|w| !w.is_empty()) {
            out.extend(sp.data(e, w.as_bytes(), false));
        }
        out.extend(sp.data(e, &[], true));
    }
}

/// Relays a session with the client (`client`, over `raw`; in WebSocket messages when
/// `tunnel`) in one thread, as exec does: the client's TLS session cannot be shared by two.
/// `open` connects a node link to a port of the pod, or says why it cannot.
pub fn relay(client: &mut dyn ReadWrite, raw: &TcpStream, tunnel: bool, open: &mut dyn FnMut(u16) -> Result<TcpStream, String>) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let mut sp = Spdy::new();
    let mut conns: HashMap<String, Conn> = HashMap::new();
    let (mut from_client, mut spdy_in) = (Vec::new(), Vec::new());
    let mut buf = vec![0u8; 64 << 10];
    raw.set_read_timeout(Some(Duration::from_millis(15)))?;
    // What came with the request may sit above the socket already, where no poll sees it.
    raw.set_nonblocking(true)?;
    let early = client.read(&mut buf);
    raw.set_nonblocking(false)?;
    match early {
        Ok(0) => {
            debug!("port-forward: the client left before it began");
            return Ok(());
        }
        Ok(n) if tunnel => from_client.extend_from_slice(&buf[..n]),
        Ok(n) => spdy_in.extend_from_slice(&buf[..n]),
        Err(e) if readable(&e) => {}
        Err(e) => {
            debug!("port-forward: the client: {e}");
            return Ok(());
        }
    }
    debug!("port-forward: relaying{}", if tunnel { " (SPDY in WebSocket)" } else { " (SPDY)" });
    let (mut first, mut more) = (true, false);
    loop {
        // Wait for a side with something: the links, the client. A wait that ends with nothing asks the client.
        let keys: Vec<String> = conns.iter().filter(|(_, c)| c.link.is_some()).map(|(k, _)| k.clone()).collect();
        let (mut ask_client, mut ready) = (true, Vec::new());
        if !first && !more {
            let mut fds: Vec<libc::pollfd> = keys.iter().map(|k| libc::pollfd { fd: conns[k].link.as_ref().map_or(-1, |l| l.as_raw_fd()), events: libc::POLLIN, revents: 0 }).collect();
            fds.push(libc::pollfd { fd: raw.as_raw_fd(), events: libc::POLLIN, revents: 0 });
            if unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, 1000) } > 0 {
                ask_client = fds[keys.len()].revents != 0;
                ready = keys.iter().zip(&fds).filter(|(_, f)| f.revents != 0).map(|(k, _)| k.clone()).collect();
            }
        }
        (first, more) = (false, false);
        let mut out = Vec::new();
        // From the pod, through the links.
        for k in ready {
            let Some(c) = conns.get_mut(&k) else { continue };
            let Some(link) = c.link.as_mut() else { continue };
            let got = match link.read(&mut buf) {
                Ok(0) => None,
                Ok(n) => Some(n),
                Err(e) if readable(&e) => continue,
                Err(_) => None,
            };
            let Some(n) = got else {
                debug!("port-forward: connection {k}: the node link closed");
                let c = conns.remove(&k).unwrap_or_default();
                finish(&sp, &mut out, c, None, true);
                continue;
            };
            c.pending.extend_from_slice(&buf[..n]);
            let mut end: Option<Option<String>> = None;
            while let Some((ch, data, used)) = link_parse(&c.pending) {
                c.pending.drain(..used);
                match ch {
                    FROM_POD if data.is_empty() => end = Some(None),
                    FROM_POD => out.extend(sp.data(c.data.unwrap_or(0), &data, false)),
                    FAILED => end = Some(Some(String::from_utf8_lossy(&data).into_owned())),
                    _ => {}
                }
                if end.is_some() {
                    break;
                }
            }
            if let Some(why) = end {
                debug!("port-forward: connection {k}: {}", why.as_deref().unwrap_or("the pod's side ended"));
                let c = conns.remove(&k).unwrap_or_default();
                finish(&sp, &mut out, c, why.as_deref(), true);
            }
        }
        // From the client.
        if ask_client {
            match client.read(&mut buf) {
                Ok(0) => {
                    debug!("port-forward: the client left, {} connections open", conns.len());
                    return Ok(());
                }
                Ok(n) => {
                    if tunnel {
                        from_client.extend_from_slice(&buf[..n]);
                    } else {
                        spdy_in.extend_from_slice(&buf[..n]);
                    }
                    more = n == buf.len();
                }
                Err(e) if readable(&e) => {}
                Err(e) => {
                    debug!("port-forward: the client: {e}");
                    return Ok(());
                }
            }
        }
        if tunnel {
            while let Some((op, data, used)) = ws_parse(&from_client) {
                from_client.drain(..used);
                match op {
                    8 => {
                        debug!("port-forward: the client closed the WebSocket");
                        let _ = client.write_all(&ws_frame(8, &1000u16.to_be_bytes()));
                        return client.flush();
                    }
                    9 => client.write_all(&ws_frame(10, &data))?,
                    2 => spdy_in.extend_from_slice(&data),
                    _ => {}
                }
            }
        }
        let events = match sp.read(&mut spdy_in) {
            Ok(ev) => ev,
            Err(e) => {
                debug!("port-forward: the client's SPDY: {e}");
                return Ok(());
            }
        };
        for ev in events {
            match ev {
                Event::Open { id, error, port, request, .. } => {
                    debug!("port-forward: connection {request}: {} stream {id} for port {port:?}", if error { "error" } else { "data" });
                    out.extend(sp.reply(id));
                    let c = conns.entry(request.clone()).or_default();
                    if error {
                        c.error = Some(id);
                        continue;
                    }
                    c.data = Some(id);
                    match port.ok_or_else(|| "a port is needed".to_string()).and_then(|p| open(p)) {
                        Ok(link) => {
                            link.set_read_timeout(Some(Duration::from_millis(15)))?;
                            c.link = Some(link);
                        }
                        Err(why) => {
                            debug!("port-forward: connection {request}: {why}");
                            let c = conns.remove(&request).unwrap_or_default();
                            finish(&sp, &mut out, c, Some(&why), true);
                        }
                    }
                }
                Event::Data(id, data, fin) => {
                    // The data itself is never logged: it may be anything, passwords too.
                    trace!("port-forward: stream {id}: {} bytes{}", data.len(), if fin { ", end" } else { "" });
                    let Some((k, c)) = conns.iter_mut().find(|(_, c)| c.data == Some(id)) else { continue };
                    let Some(link) = c.link.as_mut() else { continue };
                    let ok = (data.is_empty() || link.write_all(&link_frame(TO_POD, &data)).is_ok()) && (!fin || link.write_all(&link_frame(TO_POD, &[])).is_ok());
                    if !ok {
                        debug!("port-forward: connection {k}: the node link is gone");
                        let k = k.clone();
                        let c = conns.remove(&k).unwrap_or_default();
                        finish(&sp, &mut out, c, None, true);
                    }
                }
                Event::Reset(id) => {
                    let Some(k) = conns.iter().find(|(_, c)| c.data == Some(id) || c.error == Some(id)).map(|(k, _)| k.clone()) else { continue };
                    debug!("port-forward: connection {k}: reset by the client");
                    let mut c = conns.remove(&k).unwrap_or_default();
                    if let Some(l) = c.link.take() {
                        let _ = l.shutdown(Shutdown::Both);
                    }
                    if c.error == Some(id) {
                        c.error = None;
                    }
                    finish(&sp, &mut out, c, None, false);
                }
                Event::Ping(id) => out.extend(sp.ping(id)),
                Event::End => {
                    debug!("port-forward: the client is done (GOAWAY)");
                    return Ok(());
                }
            }
        }
        if !out.is_empty() {
            client.write_all(&if tunnel { ws_frame(2, &out) } else { out })?;
            client.flush()?;
        }
    }
}

/// The streams an exec or attach asks for, as kubelet reads them from its query (`input`,
/// `output`, `error`, `tty`, as the API server writes them, or the client's own names).
#[derive(Clone, Copy, Debug, Default)]
pub struct Want {
    pub stdin: bool,
    pub stdout: bool,
    pub stderr: bool,
    pub tty: bool,
}

impl Want {
    pub fn of(query: &str) -> Want {
        let mut w = Want::default();
        for p in query.split('&') {
            let (k, v) = p.split_once('=').unwrap_or((p, ""));
            let on = matches!(v, "1" | "true");
            match k {
                "input" | "stdin" => w.stdin = on,
                "output" | "stdout" => w.stdout = on,
                "error" | "stderr" => w.stderr = on,
                "tty" => w.tty = on,
                _ => {}
            }
        }
        w
    }
}

/// The remotecommand protocols kubelet speaks over SPDY, the newest first.
pub const EXEC_PROTOCOLS: [&str; 4] = ["v4.channel.k8s.io", "v3.channel.k8s.io", "v2.channel.k8s.io", "channel.k8s.io"];

/// kubelet's exec and attach over SPDY (what the API server opens to a node, in front of its
/// own client's WebSocket or SPDY), carried to and from the node link of kib's own exec and
/// attach: the client's streams (error, stdin, stdout, stderr, resize; one SYN_STREAM each,
/// told apart by `streamtype`) are waited for, then stdin and the sizes go to the link, the
/// output comes back on its stream, and the end on the error stream: v4 a Status, older ones
/// the text of a failure.
pub fn streams(mut client: TcpStream, link: TcpStream, proto: &str, want: Want, command: &[String]) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    use crate::exec::{ERROR, RESIZE, STDERR, STDIN, STDOUT};
    let mut sp = Spdy::new();
    let sizes = !matches!(proto, "channel.k8s.io" | "v2.channel.k8s.io");
    let expected = 1 + want.stdin as usize + want.stdout as usize + (want.stderr && !want.tty) as usize + (want.tty && sizes) as usize;
    let mut ids: HashMap<String, u32> = HashMap::new();
    let (mut spdy_in, mut from_link, mut resize) = (Vec::new(), Vec::new(), Vec::new());
    let mut buf = vec![0u8; 64 << 10];
    let (mut link_r, mut link_w) = (link.try_clone()?, link);
    client.set_read_timeout(Some(Duration::from_millis(15)))?;
    link_r.set_read_timeout(Some(Duration::from_millis(15)))?;
    // The streams have a while to come, as kubelet gives them; then what came is used.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    debug!("exec {} over SPDY ({proto}): waits for {expected} streams ({want:?})", command.first().map_or("", String::as_str));
    let mut was_ready = false;
    loop {
        let ready = ids.len() >= expected || std::time::Instant::now() > deadline;
        if ready && !was_ready {
            was_ready = true;
            if ids.len() < expected {
                debug!("exec {}: only streams {:?} came in 30 s, going on with them", command.first().map_or("", String::as_str), ids.keys().collect::<Vec<_>>());
            }
        }
        let mut fds = [libc::pollfd { fd: client.as_raw_fd(), events: libc::POLLIN, revents: 0 }, libc::pollfd { fd: if ready { link_r.as_raw_fd() } else { -1 }, events: libc::POLLIN, revents: 0 }];
        unsafe { libc::poll(fds.as_mut_ptr(), 2, 1000) };
        let mut out = Vec::new();
        if fds[0].revents != 0 {
            match client.read(&mut buf) {
                Ok(0) => {
                    debug!("exec {}: the client left", command.first().map_or("", String::as_str));
                    return Ok(());
                }
                Ok(n) => spdy_in.extend_from_slice(&buf[..n]),
                Err(e) if readable(&e) => {}
                Err(e) => {
                    debug!("exec {}: the client: {e}", command.first().map_or("", String::as_str));
                    return Ok(());
                }
            }
        }
        let events = match sp.read(&mut spdy_in) {
            Ok(ev) => ev,
            Err(e) => {
                debug!("exec {}: the client's SPDY: {e}", command.first().map_or("", String::as_str));
                return Ok(());
            }
        };
        for ev in events {
            match ev {
                Event::Open { id, kind, .. } => {
                    debug!("exec {}: stream {kind} is {id}", command.first().map_or("", String::as_str));
                    out.extend(sp.reply(id));
                    ids.insert(kind, id);
                }
                Event::Data(id, data, fin) if Some(&id) == ids.get("stdin") => {
                    trace!("exec: stdin: {} bytes{}", data.len(), if fin { ", end" } else { "" });
                    if !data.is_empty() {
                        link_w.write_all(&crate::exec::link_frame(STDIN, &data))?;
                    }
                    if fin {
                        link_w.write_all(&crate::exec::link_frame(STDIN, &[]))?;
                    }
                }
                Event::Data(id, data, _) if Some(&id) == ids.get("resize") => {
                    // One JSON object after another: each whole one is a size.
                    resize.extend_from_slice(&data);
                    let mut it = serde_json::Deserializer::from_slice(&resize).into_iter::<serde_json::Value>();
                    let mut used = 0;
                    while let Some(Ok(v)) = it.next() {
                        used = it.byte_offset();
                        link_w.write_all(&crate::exec::link_frame(RESIZE, v.to_string().as_bytes()))?;
                    }
                    resize.drain(..used);
                }
                Event::Ping(id) => out.extend(sp.ping(id)),
                Event::End => {
                    debug!("exec {}: the client is done (GOAWAY)", command.first().map_or("", String::as_str));
                    return Ok(());
                }
                _ => {}
            }
        }
        let mut end = None;
        if ready && fds[1].revents != 0 {
            match link_r.read(&mut buf) {
                Ok(0) => end = Some(1),
                Ok(n) => from_link.extend_from_slice(&buf[..n]),
                Err(e) if readable(&e) => {}
                Err(_) => end = Some(1),
            }
        }
        while let Some((ch, data, used)) = crate::exec::link_parse(&from_link) {
            from_link.drain(..used);
            let on = |k: &str| ids.get(k).copied();
            match ch {
                STDOUT => on("stdout").into_iter().for_each(|id| out.extend(sp.data(id, &data, false))),
                STDERR => on("stderr").or(on("stdout")).into_iter().for_each(|id| out.extend(sp.data(id, &data, false))),
                ERROR => {
                    end = Some(String::from_utf8_lossy(&data).trim().parse::<i32>().unwrap_or(1));
                    break;
                }
                _ => {}
            }
        }
        if let Some(code) = end {
            debug!("exec {}: exited with code {code}", command.first().map_or("", String::as_str));
            let text = if proto.starts_with("v4") { crate::exec::status(code, command) } else if code == 0 { String::new() } else { format!("command terminated with non-zero exit code: {code}") };
            for k in ["stdout", "stderr"] {
                if let Some(id) = ids.get(k) {
                    out.extend(sp.data(*id, &[], true));
                }
            }
            if let Some(id) = ids.get("error") {
                if !text.is_empty() {
                    out.extend(sp.data(*id, text.as_bytes(), false));
                }
                out.extend(sp.data(*id, &[], true));
            }
            client.write_all(&out)?;
            return client.flush();
        }
        if !out.is_empty() {
            client.write_all(&out)?;
        }
    }
}

/// On the node: carries a link's bytes to the pod's port and the port's back, each way to its end.
pub fn serve(link: TcpStream, pod: TcpStream) -> io::Result<()> {
    let (mut pod_r, mut link_w) = (pod.try_clone()?, link.try_clone()?);
    let up = std::thread::spawn(move || {
        let mut buf = vec![0u8; 32 << 10];
        loop {
            match pod_r.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if link_w.write_all(&link_frame(FROM_POD, &buf[..n])).is_err() {
                        return;
                    }
                }
            }
        }
        let _ = link_w.write_all(&link_frame(FROM_POD, &[]));
    });
    let (mut link_r, mut pod_w) = (link, pod);
    let (mut pending, mut buf) = (Vec::new(), vec![0u8; 32 << 10]);
    'link: loop {
        match link_r.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => pending.extend_from_slice(&buf[..n]),
        }
        while let Some((ch, data, used)) = link_parse(&pending) {
            pending.drain(..used);
            if ch != TO_POD {
                continue;
            }
            if data.is_empty() {
                let _ = pod_w.shutdown(Shutdown::Write);
            } else if pod_w.write_all(&data).is_err() {
                break 'link;
            }
        }
    }
    // The link is gone: so is the pod's side.
    debug!("port-forward: link to {:?} closed", pod_w.peer_addr().ok());
    let _ = pod_w.shutdown(Shutdown::Both);
    let _ = up.join();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A client's SPDY: header blocks compressed with the dictionary set, as spdystream does.
    struct Client {
        z: Compress,
    }

    impl Client {
        fn syn(&mut self, id: u32, headers: &[(&str, &str)], fin: bool) -> Vec<u8> {
            let mut body = id.to_be_bytes().to_vec();
            body.extend([0, 0, 0, 0, 0, 0]);
            body.extend(deflate(&mut self.z, &encode(headers)));
            control(SYN_STREAM, if fin { FIN } else { 0 }, &body)
        }
    }

    #[test]
    fn frames_and_header_blocks() {
        // zlib with a preset dictionary is not in flate2's default backend: the client's
        // stream is made by hand, the dictionary's id in its header and the data (stored
        // blocks) after it, then compressed blocks that reach back into the dictionary are
        // not made. What counts is that the header and the id are taken off.
        let mut sp = Spdy::new();
        let block = encode(&[("streamType", "error"), ("port", "8080"), ("requestID", "0")]);
        let mut z = vec![0x78, 0xbb];
        z.extend(adler(DICT).to_be_bytes());
        let mut c = Compress::new(Compression::fast(), false);
        z.extend(deflate(&mut c, &block));
        let mut body = 1u32.to_be_bytes().to_vec();
        body.extend([0, 0, 0, 0, 0, 0]);
        body.extend(z);
        let mut buf = control(SYN_STREAM, FIN, &body);
        // Then a data stream in the same zlib stream, a ping, data, a reset: in pieces.
        let mut cl = Client { z: c };
        buf.extend(cl.syn(3, &[("streamtype", "data"), ("port", "8080"), ("requestid", "0")], false));
        buf.extend(control(PING, 0, &7u32.to_be_bytes()));
        buf.extend(data_frame(3, FIN, b"GET /"));
        buf.extend(control(RST_STREAM, 0, &[0, 0, 0, 3, 0, 0, 0, 5]));
        let (a, b) = buf.split_at(buf.len() - 9);
        let mut input = a.to_vec();
        let mut got = sp.read(&mut input).unwrap();
        input.extend_from_slice(b);
        got.extend(sp.read(&mut input).unwrap());
        assert!(input.is_empty());
        assert_eq!(got, vec![
            Event::Open { id: 1, error: true, port: Some(8080), request: "0".into(), kind: "error".into() },
            Event::Data(1, vec![], true),
            Event::Open { id: 3, error: false, port: Some(8080), request: "0".into(), kind: "data".into() },
            Event::Ping(7),
            Event::Data(3, b"GET /".to_vec(), true),
            Event::Reset(3),
        ]);
        // The replies inflate, one zlib stream, as the client reads them.
        let (r1, r2) = (sp.reply(1), sp.reply(3));
        let mut d = Decompress::new(true);
        for (r, id) in [(r1, 1u32), (r2, 3)] {
            assert_eq!((&r[..4], u32_at(&r, 8)), (&[0x80, 3, 0, 2][..], Some(id)));
            let mut out = Vec::with_capacity(64);
            d.decompress_vec(&r[12..], &mut out, FlushDecompress::Sync).unwrap();
            assert_eq!(out, encode(&[]));
        }
    }

    fn adler(b: &[u8]) -> u32 {
        let (mut a, mut s) = (1u32, 0u32);
        for x in b {
            a = (a + *x as u32) % 65521;
            s = (s + a) % 65521;
        }
        (s << 16) | a
    }

    /// A client's streams through `streams` to a node that answers on its link: its input in
    /// capitals on stdout, a word on stderr, the sizes counted; the exit code at the end of input.
    fn exec_through(want: Want, streams_of: &[(&str, u32)], sizes: &[&[u8]], code: &str) -> (HashMap<u32, Vec<u8>>, Vec<u32>, usize) {
        use crate::exec::{link_frame, link_parse, ERROR, RESIZE, STDERR, STDIN, STDOUT};
        let (node_end, link) = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let a = TcpStream::connect(l.local_addr().unwrap()).unwrap();
            (a, l.accept().unwrap().0)
        };
        let code = code.to_string();
        let node = std::thread::spawn(move || {
            let (mut r, mut w) = (node_end.try_clone().unwrap(), node_end);
            let (mut pending, mut buf, mut resized) = (Vec::new(), vec![0u8; 4096], 0);
            loop {
                let n = r.read(&mut buf).unwrap();
                pending.extend_from_slice(&buf[..n]);
                while let Some((ch, data, used)) = link_parse(&pending) {
                    pending.drain(..used);
                    match ch {
                        STDIN if data.is_empty() => {
                            w.write_all(&link_frame(STDERR, b"warn")).unwrap();
                            w.write_all(&link_frame(ERROR, code.as_bytes())).unwrap();
                            return resized;
                        }
                        STDIN => w.write_all(&link_frame(STDOUT, &data.to_ascii_uppercase())).unwrap(),
                        RESIZE => {
                            let v: serde_json::Value = serde_json::from_slice(&data).unwrap();
                            assert!(v["Width"].is_u64() && v["Height"].is_u64());
                            resized += 1;
                        }
                        _ => {}
                    }
                }
            }
        });
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut cl = TcpStream::connect(l.local_addr().unwrap()).unwrap();
        let sv = l.accept().unwrap().0;
        std::thread::spawn(move || streams(sv, link, "v4.channel.k8s.io", want, &["sh".to_string()]));
        let mut c = Client { z: Compress::new(Compression::fast(), true) };
        let mut w = Vec::new();
        for (kind, id) in streams_of {
            w.extend(c.syn(*id, &[("streamtype", kind)], false));
        }
        let id = |k: &str| streams_of.iter().find(|s| s.0 == k).unwrap().1;
        if let Some((_, r)) = streams_of.iter().find(|s| s.0 == "resize") {
            for piece in sizes {
                w.extend(data_frame(*r, 0, piece));
            }
        }
        w.extend(data_frame(id("stdin"), 0, b"hello "));
        // In two writes: the input after the streams are there, and its end.
        cl.write_all(&w).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        cl.write_all(&data_frame(id("stdin"), FIN, b"node")).unwrap();
        cl.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let (mut got, mut buf, mut on, mut fins) = (Vec::new(), vec![0u8; 4096], HashMap::<u32, Vec<u8>>::new(), Vec::new());
        while !fins.contains(&id("error")) {
            let n = cl.read(&mut buf).unwrap_or_else(|e| panic!("{e}: {on:?}"));
            assert!(n > 0, "ended early: {on:?}");
            got.extend_from_slice(&buf[..n]);
            while got.len() >= 8 {
                let len = u32_at(&got, 4).unwrap() as usize & 0xff_ffff;
                if got.len() < 8 + len {
                    break;
                }
                if got[0] & 0x80 == 0 {
                    let sid = u32_at(&got, 0).unwrap();
                    on.entry(sid).or_default().extend_from_slice(&got[8..8 + len]);
                    if got[4] & FIN != 0 {
                        fins.push(sid);
                    }
                }
                got.drain(..8 + len);
            }
        }
        (on, fins, node.join().unwrap())
    }

    #[test]
    fn exec_streams_as_kubelet_has_them() {
        let want = Want::of("command=sh&input=1&output=1&error=1");
        assert!(want.stdin && want.stdout && want.stderr && !want.tty);
        let (on, fins, _) = exec_through(want, &[("error", 1), ("stdin", 3), ("stdout", 5), ("stderr", 7)], &[], "3");
        assert_eq!(on[&5], b"HELLO NODE");
        assert_eq!(on[&7], b"warn");
        let st: serde_json::Value = serde_json::from_slice(&on[&1]).unwrap();
        assert_eq!((st["status"].as_str(), st["details"]["causes"][0]["message"].as_str()), (Some("Failure"), Some("3")));
        assert!(fins.contains(&5) && fins.contains(&7));
        // On a terminal: no stderr stream (its output on stdout), sizes in pieces, success.
        let want = Want::of("input=1&output=1&tty=1");
        let (on, _, resized) = exec_through(want, &[("error", 1), ("stdin", 3), ("stdout", 5), ("resize", 7)], &[br#"{"Width":80,"Height":24}{"Wid"#, br#"th":120,"Height":40}"#], "0");
        assert_eq!(on[&5], b"HELLO NODEwarn");
        assert_eq!(on[&1], br#"{"metadata":{},"status":"Success"}"#);
        assert_eq!(resized, 2);
    }

    #[test]
    fn a_pod_port_through_the_relay() {
        use std::net::TcpListener;
        // The pod: echoes in capitals, until its input ends.
        let pod = TcpListener::bind("127.0.0.1:0").unwrap();
        let pod_port = pod.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for s in pod.incoming().flatten() {
                let mut s = s;
                let mut all = Vec::new();
                let _ = s.read_to_end(&mut all);
                let _ = s.write_all(&all.to_ascii_uppercase());
            }
        });
        // The node: a link served per connection.
        let node = TcpListener::bind("127.0.0.1:0").unwrap();
        let node_addr = node.local_addr().unwrap();
        std::thread::spawn(move || {
            for link in node.incoming().flatten() {
                let to = TcpStream::connect(("127.0.0.1", pod_port)).unwrap();
                std::thread::spawn(move || serve(link, to));
            }
        });
        // The client, over a socket pair; plain SPDY, no tunnel.
        let front = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut cl = TcpStream::connect(front.local_addr().unwrap()).unwrap();
        let (sv, _) = front.accept().unwrap();
        let raw = sv.try_clone().unwrap();
        std::thread::spawn(move || {
            let mut s = sv;
            let mut open = |p: u16| if p == 80 { Ok(TcpStream::connect(node_addr).unwrap()) } else { Err(format!("nothing on port {p}")) };
            let _ = relay(&mut s, &raw, false, &mut open);
        });
        let mut c = Client { z: Compress::new(Compression::fast(), true) };
        let mut w = c.syn(1, &[("streamtype", "error"), ("port", "80"), ("requestid", "0")], true);
        w.extend(c.syn(3, &[("streamtype", "data"), ("port", "80"), ("requestid", "0")], false));
        w.extend(data_frame(3, 0, b"hello "));
        w.extend(data_frame(3, FIN, b"pod"));
        // A port with nothing: its error comes back on its error stream.
        w.extend(c.syn(5, &[("streamtype", "error"), ("port", "81"), ("requestid", "1")], true));
        w.extend(c.syn(7, &[("streamtype", "data"), ("port", "81"), ("requestid", "1")], false));
        cl.write_all(&w).unwrap();
        // What comes back, frame by frame, until both error streams end.
        cl.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let (mut got, mut buf) = (Vec::new(), vec![0u8; 4096]);
        let mut frames: Vec<(bool, u32, u8, Vec<u8>)> = Vec::new();
        while frames.iter().filter(|f| !f.0 && (f.1 == 1 || f.1 == 5) && f.2 & FIN != 0).count() < 2 {
            let n = cl.read(&mut buf).unwrap_or_else(|e| panic!("{e}: {frames:?}"));
            assert!(n > 0, "the relay ended early: {frames:?}");
            got.extend_from_slice(&buf[..n]);
            while got.len() >= 8 {
                let len = u32_at(&got, 4).unwrap() as usize & 0xff_ffff;
                if got.len() < 8 + len {
                    break;
                }
                let ctl = got[0] & 0x80 != 0;
                let id = if ctl { u32_at(&got, 8).unwrap() } else { u32_at(&got, 0).unwrap() };
                frames.push((ctl, id, got[4], got[8..8 + len].to_vec()));
                got.drain(..8 + len);
            }
        }
        let on = |id: u32| frames.iter().filter(|f| !f.0 && f.1 == id).flat_map(|f| f.3.clone()).collect::<Vec<u8>>();
        assert_eq!(frames.iter().filter(|f| f.0).map(|f| f.1).collect::<Vec<_>>(), [1, 3, 5, 7]);
        assert_eq!(on(3), b"HELLO POD");
        assert_eq!((on(1), String::from_utf8(on(5)).unwrap()), (vec![], "nothing on port 81".to_string()));
        assert!(frames.iter().any(|f| !f.0 && f.1 == 3 && f.2 & FIN != 0) && frames.iter().any(|f| !f.0 && f.1 == 7 && f.2 & FIN != 0));
    }
}
