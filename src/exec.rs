//! `kubectl exec` (and client-go's remotecommand): the pod's `exec` subresource
//! over WebSocket, channel protocol v4/v5.channel.k8s.io, relayed to the node
//! that runs the pod. Between the API server and the node the streams travel
//! in frames of their own: one byte of channel, four of length, the bytes.
use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;
use std::time::Duration;

/// The channels of the protocol.
pub const STDIN: u8 = 0;
pub const STDOUT: u8 = 1;
pub const STDERR: u8 = 2;
/// The end: the exit code as text on the node link, a Status on the WebSocket.
pub const ERROR: u8 = 3;
/// The terminal's size, `{"Width":..,"Height":..}`, with a TTY.
pub const RESIZE: u8 = 4;
/// v5: the client closes one of its streams (stdin).
pub const CLOSE: u8 = 255;

const GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// The handshake answer: which subprotocol, and the accept key.
pub fn accept(key: &str, offered: &str) -> Option<(String, &'static str)> {
    let protos: Vec<&str> = offered.split(',').map(str::trim).collect();
    let proto = ["v5.channel.k8s.io", "v4.channel.k8s.io", "channel.k8s.io", "base64.channel.k8s.io"].into_iter().find(|p| protos.contains(p))?;
    Some((accept_key(key), proto))
}

/// The Sec-WebSocket-Accept of a key.
pub fn accept_key(key: &str) -> String {
    crate::util::b64(&crate::util::sha1(format!("{key}{GUID}").as_bytes()))
}

/// One frame from server to client: never masked, never fragmented.
pub fn ws_frame(opcode: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![0x80 | opcode];
    match payload.len() {
        n if n < 126 => out.push(n as u8),
        n if n < 65536 => {
            out.push(126);
            out.extend_from_slice(&(n as u16).to_be_bytes());
        }
        n => {
            out.push(127);
            out.extend_from_slice(&(n as u64).to_be_bytes());
        }
    }
    out.extend_from_slice(payload);
    out
}

/// A whole message from the client at the start of `buf`: (opcode, payload, bytes used).
/// Fragments are put together; `None` until all of it is there.
pub fn ws_parse(buf: &[u8]) -> Option<(u8, Vec<u8>, usize)> {
    let (mut at, mut opcode, mut data) = (0usize, None, Vec::new());
    loop {
        let b0 = *buf.get(at)?;
        let b1 = *buf.get(at + 1)?;
        let (fin, op, masked) = (b0 & 0x80 != 0, b0 & 0x0f, b1 & 0x80 != 0);
        let mut len = (b1 & 0x7f) as usize;
        let mut p = at + 2;
        if len == 126 {
            len = u16::from_be_bytes(buf.get(p..p + 2)?.try_into().ok()?) as usize;
            p += 2;
        } else if len == 127 {
            len = u64::from_be_bytes(buf.get(p..p + 8)?.try_into().ok()?) as usize;
            p += 8;
        }
        let mask: Option<[u8; 4]> = if masked {
            let m = buf.get(p..p + 4)?.try_into().ok()?;
            p += 4;
            Some(m)
        } else {
            None
        };
        let body = buf.get(p..p + len)?;
        if op >= 8 {
            // A control frame comes whole, even between fragments.
            let mut b = body.to_vec();
            if let Some(m) = mask {
                b.iter_mut().enumerate().for_each(|(i, x)| *x ^= m[i % 4]);
            }
            return Some((op, b, p + len));
        }
        let start = data.len();
        data.extend_from_slice(body);
        if let Some(m) = mask {
            data[start..].iter_mut().enumerate().for_each(|(i, x)| *x ^= m[i % 4]);
        }
        if opcode.is_none() {
            opcode = Some(op);
        }
        at = p + len;
        if fin {
            return Some((opcode.unwrap_or(2), data, at));
        }
    }
}

/// A frame of the node link.
pub fn link_frame(channel: u8, data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + data.len());
    out.push(channel);
    out.extend_from_slice(&(data.len() as u32).to_be_bytes());
    out.extend_from_slice(data);
    out
}

/// A whole frame of the node link at the start of `buf`: (channel, data, bytes used).
pub fn link_parse(buf: &[u8]) -> Option<(u8, Vec<u8>, usize)> {
    let len = u32::from_be_bytes(buf.get(1..5)?.try_into().ok()?) as usize;
    let data = buf.get(5..5 + len)?;
    Some((buf[0], data.to_vec(), 5 + len))
}

/// The Status the error channel carries at the end, from the exit code.
pub fn status(code: i32, command: &[String]) -> String {
    if code == 0 {
        return r#"{"metadata":{},"status":"Success"}"#.into();
    }
    serde_json::json!({"metadata": {}, "status": "Failure", "reason": "NonZeroExitCode",
        "message": format!("command terminated with non-zero exit code: error executing command [{}], exit code {code}", command.join(" ")),
        "details": {"causes": [{"reason": "ExitCode", "message": code.to_string()}]}}).to_string()
}

/// The repeated `command` and the flags of an exec query.
pub fn parse_query(query: &str) -> (Vec<String>, bool, bool) {
    let mut command = Vec::new();
    let (mut stdin, mut tty) = (false, false);
    for p in query.split('&') {
        let (k, v) = p.split_once('=').unwrap_or((p, ""));
        let v = crate::api::pct(&v.replace('+', " "));
        match k {
            "command" => command.push(v),
            // `input`: kubelet's name, as the API server asks a node.
            "stdin" | "input" => stdin = matches!(v.as_str(), "true" | "1"),
            "tty" => tty = matches!(v.as_str(), "true" | "1"),
            _ => {}
        }
    }
    (command, stdin, tty)
}

fn readable(e: &std::io::Error) -> bool {
    matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted)
}

/// Relays between the client's WebSocket (`client`, over `raw`) and the node link,
/// in one thread: the TLS session of the client cannot be read and written from two.
/// `proto`: the subprotocol agreed. v4 and v5 end with a JSON status on the error channel;
/// channel.k8s.io (v1) writes there only an error's text; base64.channel.k8s.io is v1 in
/// text frames, the channel as a digit and the data in base64.
pub fn relay(client: &mut dyn ReadWrite, raw: &TcpStream, node: TcpStream, command: &[String], proto: &str) -> std::io::Result<()> {
    let v5 = proto.starts_with("v5");
    let b64 = proto.starts_with("base64");
    let json_status = proto.starts_with("v4") || v5;
    let frame = |ch: u8, data: &[u8]| -> Vec<u8> {
        if b64 {
            ws_frame(1, format!("{}{}", (b'0' + ch) as char, crate::util::b64(data)).as_bytes())
        } else {
            let mut msg = vec![ch];
            msg.extend_from_slice(data);
            ws_frame(2, &msg)
        }
    };
    raw.set_read_timeout(Some(Duration::from_millis(15)))?;
    node.set_read_timeout(Some(Duration::from_millis(15)))?;
    let mut node_r = node.try_clone()?;
    let mut node_w = node;
    let (mut from_client, mut from_node) = (Vec::new(), Vec::new());
    let mut buf = vec![0u8; 64 << 10];
    // What the client sent along with its request may have been read from its socket
    // already, where no wait on the socket would see it: it is taken first, without waiting.
    raw.set_nonblocking(true)?;
    let early = client.read(&mut buf);
    raw.set_nonblocking(false)?;
    match early {
        Ok(0) => {
            debug!("exec {}: the client left before it began", command.first().map_or("", String::as_str));
            return Ok(());
        }
        Ok(n) => from_client.extend_from_slice(&buf[..n]),
        Err(e) if readable(&e) => {}
        Err(e) => {
            debug!("exec {}: the client: {e}", command.first().map_or("", String::as_str));
            return Ok(());
        }
    }
    debug!("exec {}: relaying ({proto})", command.first().map_or("", String::as_str));
    // Each round waits until one side has something, then reads that side: asking each in
    // turn for 15 ms left the other's bytes waiting meanwhile. Not on the first round (the
    // early bytes are dealt with), nor after a read that filled the buffer (more may be held
    // above the socket). A wait that ends with nothing asks both, as a round always did.
    let (mut waits, mut more) = (false, false);
    let result = loop {
        let (mut ask_node, mut ask_client) = (waits, waits);
        if waits && !more {
            use std::os::fd::AsRawFd;
            let mut fds = [libc::pollfd { fd: node_r.as_raw_fd(), events: libc::POLLIN, revents: 0 }, libc::pollfd { fd: raw.as_raw_fd(), events: libc::POLLIN, revents: 0 }];
            if unsafe { libc::poll(fds.as_mut_ptr(), 2, 1000) } > 0 {
                (ask_node, ask_client) = (fds[0].revents != 0, fds[1].revents != 0);
            }
        }
        (waits, more) = (true, false);
        // From the node: output, then the end.
        if ask_node {
            match node_r.read(&mut buf) {
                Ok(0) => {
                    debug!("exec {}: the node closed the link without an exit code", command.first().map_or("", String::as_str));
                    break status(1, command);
                }
                Ok(n) => from_node.extend_from_slice(&buf[..n]),
                Err(e) if readable(&e) => {}
                Err(e) => {
                    debug!("exec {}: the node link: {e}", command.first().map_or("", String::as_str));
                    break status(1, command);
                }
            }
        }
        let mut end = None;
        while let Some((ch, data, used)) = link_parse(&from_node) {
            from_node.drain(..used);
            if ch == ERROR {
                end = Some(String::from_utf8_lossy(&data).trim().parse::<i32>().unwrap_or(1));
                break;
            }
            client.write_all(&frame(ch, &data))?;
        }
        client.flush()?;
        if let Some(code) = end {
            debug!("exec {}: exited with code {code}", command.first().map_or("", String::as_str));
            break if json_status { status(code, command) } else if code == 0 { String::new() } else { format!("command terminated with non-zero exit code: {code}") };
        }
        // From the client: input, its end, pings, close.
        if ask_client {
            match client.read(&mut buf) {
                Ok(0) => {
                    debug!("exec {}: the client left", command.first().map_or("", String::as_str));
                    return Ok(());
                }
                Ok(n) => {
                    from_client.extend_from_slice(&buf[..n]);
                    more = n == buf.len();
                }
                Err(e) if readable(&e) => {}
                Err(e) => {
                    debug!("exec {}: the client: {e}", command.first().map_or("", String::as_str));
                    return Ok(());
                }
            }
        }
        while let Some((op, data, used)) = ws_parse(&from_client) {
            from_client.drain(..used);
            match op {
                8 => {
                    debug!("exec {}: the client closed the WebSocket", command.first().map_or("", String::as_str));
                    let _ = client.write_all(&ws_frame(8, &1000u16.to_be_bytes()));
                    return Ok(());
                }
                9 => client.write_all(&ws_frame(10, &data))?,
                1 | 2 if !data.is_empty() => match if b64 { data[0].wrapping_sub(b'0') } else { data[0] } {
                    STDIN if b64 => node_w.write_all(&link_frame(STDIN, &crate::util::unb64(std::str::from_utf8(&data[1..]).unwrap_or("")).unwrap_or_default()))?,
                    STDIN => node_w.write_all(&link_frame(STDIN, &data[1..]))?,
                    CLOSE if v5 && data.get(1) == Some(&STDIN) => node_w.write_all(&link_frame(STDIN, &[]))?,
                    RESIZE if !b64 => node_w.write_all(&link_frame(RESIZE, &data[1..]))?,
                    _ => {}
                },
                _ => {}
            }
        }
    };
    if json_status || !result.is_empty() {
        client.write_all(&frame(ERROR, result.as_bytes()))?;
    }
    client.write_all(&ws_frame(8, &1000u16.to_be_bytes()))?;
    client.flush()
}

pub trait ReadWrite: Read + Write {}
impl<T: Read + Write + ?Sized> ReadWrite for T {}

/// On the node: runs `child` and carries its streams over `link`.
pub fn serve(link: TcpStream, mut child: std::process::Child) -> std::io::Result<()> {
    let out = std::sync::Arc::new(std::sync::Mutex::new(link.try_clone()?));
    let mut input = link;
    let mut stdin = child.stdin.take();
    let pumps: Vec<_> = [(child.stdout.take().map(|o| Box::new(o) as Box<dyn Read + Send>), STDOUT), (child.stderr.take().map(|e| Box::new(e) as Box<dyn Read + Send>), STDERR)]
        .into_iter().filter_map(|(r, ch)| r.map(|r| (r, ch))).map(|(mut r, ch)| {
            let out = out.clone();
            std::thread::spawn(move || {
                let mut buf = vec![0u8; 32 << 10];
                while let Ok(n) = r.read(&mut buf) {
                    if n == 0 {
                        break;
                    }
                    let mut o = out.lock().unwrap_or_else(|e| e.into_inner());
                    if o.write_all(&link_frame(ch, &buf[..n])).is_err() {
                        break;
                    }
                }
            })
        }).collect();
    // Input until its end or the link's; a link that closes kills the command.
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let pid = child.id();
    {
        let done = done.clone();
        std::thread::spawn(move || {
            let mut pending = Vec::new();
            let mut buf = vec![0u8; 32 << 10];
            loop {
                match input.read(&mut buf) {
                    Ok(0) | Err(_) => {
                        if !done.load(std::sync::atomic::Ordering::SeqCst) {
                            debug!("exec: the link closed: process {pid} killed");
                            unsafe { libc::kill(pid as i32, libc::SIGKILL) };
                        }
                        return;
                    }
                    Ok(n) => pending.extend_from_slice(&buf[..n]),
                }
                while let Some((ch, data, used)) = link_parse(&pending) {
                    pending.drain(..used);
                    if ch != STDIN {
                        continue;
                    }
                    if data.is_empty() {
                        stdin = None; // its end
                    } else if let Some(i) = stdin.as_mut() {
                        // A command that does not read its input: what it is sent is lost.
                        if let Err(e) = i.write_all(&data) {
                            trace!("exec: process {pid}: stdin: {e}");
                        }
                    }
                }
            }
        });
    }
    let code = child.wait().map(|s| s.code().unwrap_or(137)).unwrap_or(1);
    debug!("exec: process {pid} exited with code {code}");
    done.store(true, std::sync::atomic::Ordering::SeqCst);
    for p in pumps {
        let _ = p.join();
    }
    let mut o = out.lock().unwrap_or_else(|e| e.into_inner());
    o.write_all(&link_frame(ERROR, code.to_string().as_bytes()))
}

/// On the node: a command on a terminal (`exec -t`), `master` its side: the output (stdout
/// and stderr are the terminal's) to the link; input, its end (an EOT, as a keyboard's
/// Ctrl-D) and resizes from it. A link that closes hangs the terminal up: SIGHUP.
pub fn serve_tty(link: TcpStream, mut child: std::process::Child, master: std::fs::File) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    use std::sync::atomic::{AtomicBool, Ordering};
    let exited = std::sync::Arc::new(AtomicBool::new(false));
    let mut out = link.try_clone()?;
    let reader = {
        let (mut m, exited) = (master.try_clone()?, exited.clone());
        let mut out = out.try_clone()?;
        std::thread::spawn(move || {
            let mut buf = vec![0u8; 32 << 10];
            loop {
                // Once the command is done, what it left is read, and nothing more waited for:
                // something it started in the background may hold the terminal open.
                let mut fd = libc::pollfd { fd: m.as_raw_fd(), events: libc::POLLIN, revents: 0 };
                if unsafe { libc::poll(&mut fd, 1, 100) } == 0 {
                    if exited.load(Ordering::SeqCst) {
                        break;
                    }
                    continue;
                }
                match m.read(&mut buf) {
                    Ok(0) | Err(_) => break, // EIO: no one has the terminal open any more
                    Ok(n) => {
                        if out.write_all(&link_frame(STDOUT, &buf[..n])).is_err() {
                            break;
                        }
                    }
                }
            }
        })
    };
    {
        let (mut m, exited) = (master, exited.clone());
        let mut input = link;
        std::thread::spawn(move || {
            let (mut pending, mut buf) = (Vec::new(), vec![0u8; 32 << 10]);
            loop {
                match input.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => pending.extend_from_slice(&buf[..n]),
                }
                while let Some((ch, data, used)) = link_parse(&pending) {
                    pending.drain(..used);
                    match ch {
                        STDIN if data.is_empty() => drop(m.write_all(&[4])),
                        STDIN => drop(m.write_all(&data)),
                        RESIZE => {
                            let v: serde_json::Value = serde_json::from_slice(&data).unwrap_or_default();
                            let (w, h) = (v["Width"].as_u64().unwrap_or(0), v["Height"].as_u64().unwrap_or(0));
                            if w > 0 && h > 0 {
                                let ws = libc::winsize { ws_row: h.min(u16::MAX as u64) as u16, ws_col: w.min(u16::MAX as u64) as u16, ws_xpixel: 0, ws_ypixel: 0 };
                                unsafe { libc::ioctl(m.as_raw_fd(), libc::TIOCSWINSZ, &ws) };
                            }
                        }
                        _ => {}
                    }
                }
            }
            if !exited.load(Ordering::SeqCst) {
                debug!("exec: the link closed: the terminal hung up");
                hang_up(&m);
            }
        });
    }
    let code = child.wait().map(|s| s.code().unwrap_or(137)).unwrap_or(1);
    debug!("exec: process {} on a terminal exited with code {code}", child.id());
    exited.store(true, Ordering::SeqCst);
    let _ = reader.join();
    out.write_all(&link_frame(ERROR, code.to_string().as_bytes()))
}

/// SIGHUP to a terminal's session and its foreground group, as a terminal that goes away sends.
fn hang_up(master: &std::fs::File) {
    use std::os::fd::AsRawFd;
    #[cfg(target_os = "linux")]
    let requests = [libc::TIOCGPGRP, libc::TIOCGSID];
    #[cfg(not(target_os = "linux"))]
    let requests = [libc::TIOCGPGRP];
    for req in requests {
        let mut pgrp: libc::pid_t = 0;
        if unsafe { libc::ioctl(master.as_raw_fd(), req, &mut pgrp) } == 0 && pgrp > 1 {
            unsafe { libc::kill(-pgrp, libc::SIGHUP) };
        }
    }
}

/// On the node: attached to a running container, its output from now on (its log as it grows;
/// stdout and stderr share it) and, when it has a stdin, the client's input into that, until
/// the container's run ends or the link closes.
/// A terminal's size from the client (`{"Width":..,"Height":..}`) to the FIFO of a container's
/// init, as `columns rows`. The container can put anything at that path: it is opened without
/// following a link, without waiting, and written only when it is a FIFO.
fn send_size(fifo: &std::path::Path, data: &[u8]) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::OpenOptionsExt;
    let v: serde_json::Value = serde_json::from_slice(data).map_err(std::io::Error::other)?;
    let (Some(w), Some(h)) = (v["Width"].as_u64(), v["Height"].as_u64()) else { return Ok(()) };
    let mut f = std::fs::OpenOptions::new().write(true).custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK).open(fifo)?;
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(f.as_raw_fd(), &mut st) } != 0 || st.st_mode & libc::S_IFMT != libc::S_IFIFO {
        return Err(std::io::Error::other("not a FIFO"));
    }
    f.write_all(format!("{} {}\n", w.min(u16::MAX as u64), h.min(u16::MAX as u64)).as_bytes())
}

#[cfg(target_os = "linux")]
pub fn attach(link: TcpStream, a: crate::node::Attach) -> std::io::Result<()> {
    use std::io::{Seek, SeekFrom};
    use std::sync::atomic::{AtomicBool, Ordering};
    let gone = std::sync::Arc::new(AtomicBool::new(false));
    let mut out = link.try_clone()?;
    {
        let (gone, fifo, resize, mut done) = (gone.clone(), a.stdin.clone(), a.resize.clone(), Some(a.done));
        let mut input = link;
        std::thread::spawn(move || {
            let (mut pending, mut buf) = (Vec::new(), vec![0u8; 32 << 10]);
            // Opened at the first input: the open does not wait, the container holds the read end.
            let mut w: Option<std::fs::File> = None;
            // The end of the client's input ends stdin only: the output goes on.
            loop {
                match input.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => pending.extend_from_slice(&buf[..n]),
                }
                while let Some((ch, data, used)) = link_parse(&pending) {
                    pending.drain(..used);
                    match (ch, &fifo) {
                        (STDIN, Some(_)) if data.is_empty() => {
                            w = None;
                            done.take().map(|d| d());
                        }
                        (STDIN, Some(f)) => {
                            if w.is_none() {
                                w = std::fs::OpenOptions::new().write(true).open(f).inspect_err(|e| debug!("attach: stdin {}: {e}", f.display())).ok();
                            }
                            if w.as_mut().is_some_and(|w| w.write_all(&data).inspect_err(|e| debug!("attach: stdin: {e}")).is_err()) {
                                w = None;
                            }
                        }
                        (RESIZE, _) => {
                            if let Some(r) = &resize {
                                if let Err(e) = send_size(r, &data) {
                                    debug!("attach: terminal size to {}: {e}", r.display());
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            drop(w);
            debug!("attach: the client left");
            done.take().map(|d| d());
            gone.store(true, Ordering::SeqCst);
        });
    }
    let mut log = std::fs::File::open(&a.log)?;
    let mut pos = log.seek(SeekFrom::End(0))?;
    let mut buf = vec![0u8; 32 << 10];
    // The log's lines (the CRI format: time, stream, tag, text) as the text on its stream.
    let mut partial = Vec::new();
    let send = |out: &mut TcpStream, bytes: &[u8], partial: &mut Vec<u8>| -> std::io::Result<()> {
        partial.extend_from_slice(bytes);
        let Some(end) = partial.iter().rposition(|b| *b == b'\n') else { return Ok(()) };
        let lines: Vec<u8> = partial.drain(..=end).collect();
        for l in lines.split_inclusive(|b| *b == b'\n') {
            let ch = if l.split(|b| *b == b' ').nth(1) == Some(b"stderr") { STDERR } else { STDOUT };
            out.write_all(&link_frame(ch, &crate::util::cri_line(l).1))?;
        }
        Ok(())
    };
    loop {
        let len = log.metadata()?.len();
        // Rotated: the log was cut in place; what is there now is ahead.
        if len < pos {
            pos = log.seek(SeekFrom::End(0))?;
        }
        if len > pos {
            let n = log.read(&mut buf)?;
            pos += n as u64;
            send(&mut out, &buf[..n], &mut partial)?;
            continue;
        }
        if gone.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(());
        }
        if !(a.running)() {
            debug!("attach {}: the container's run ended", a.log.display());
            // What it wrote last, then the end.
            while let Ok(n @ 1..) = log.read(&mut buf) {
                send(&mut out, &buf[..n], &mut partial)?;
            }
            return out.write_all(&link_frame(ERROR, b"0"));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_go_only_to_a_fifo() {
        let d = std::env::temp_dir().join(format!("kib-size-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let fifo = d.join("resize");
        let c = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
        // No reader: nothing waits.
        assert!(send_size(&fifo, br#"{"Width":120,"Height":40}"#).is_err());
        let mut r = std::fs::OpenOptions::new().read(true).write(true).open(&fifo).unwrap();
        send_size(&fifo, br#"{"Width":120,"Height":40}"#).unwrap();
        let mut got = [0u8; 7];
        r.read_exact(&mut got).unwrap();
        assert_eq!(&got, b"120 40\n");
        // A file or a link the container put there is not written.
        let (file, link) = (d.join("file"), d.join("link"));
        std::fs::write(&file, "x").unwrap();
        std::os::unix::fs::symlink(&fifo, &link).unwrap();
        assert!(send_size(&file, br#"{"Width":1,"Height":1}"#).is_err());
        assert!(send_size(&link, br#"{"Width":1,"Height":1}"#).is_err());
        assert_eq!(std::fs::read(&file).unwrap(), b"x");
        let _ = std::fs::remove_dir_all(&d);
    }

    // The node runs commands on terminals; openpty and TIOCSCTTY differ in type elsewhere.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_command_on_a_terminal() {
        use std::os::fd::FromRawFd;
        use std::os::unix::process::CommandExt;
        let (mut master, mut slave) = (0, 0);
        assert_eq!(unsafe { libc::openpty(&mut master, &mut slave, std::ptr::null_mut(), std::ptr::null(), std::ptr::null()) }, 0);
        let master = unsafe { std::fs::File::from_raw_fd(master) };
        let slave = unsafe { std::fs::File::from_raw_fd(slave) };
        // The command, its terminal its controlling one, as the runtime makes it.
        let mut cmd = std::process::Command::new("sh");
        cmd.args(["-c", "stty size; read x; echo got $x; exit 3"]).stdin(slave.try_clone().unwrap()).stdout(slave.try_clone().unwrap()).stderr(slave.try_clone().unwrap());
        unsafe {
            cmd.pre_exec(|| {
                libc::setsid();
                libc::ioctl(0, libc::TIOCSCTTY, 0);
                Ok(())
            });
        }
        // The size first, then the command, as kubectl sends the size before anything.
        let ws = libc::winsize { ws_row: 30, ws_col: 100, ws_xpixel: 0, ws_ypixel: 0 };
        unsafe { libc::ioctl(std::os::fd::AsRawFd::as_raw_fd(&master), libc::TIOCSWINSZ, &ws) };
        let child = cmd.spawn().unwrap();
        drop(slave);
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut api = TcpStream::connect(l.local_addr().unwrap()).unwrap();
        let (node, _) = l.accept().unwrap();
        std::thread::spawn(move || serve_tty(node, child, master));
        api.write_all(&link_frame(RESIZE, br#"{"Width":100,"Height":30}"#)).unwrap();
        std::thread::sleep(Duration::from_millis(300));
        api.write_all(&link_frame(STDIN, b"hi\n")).unwrap();
        api.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let (mut got, mut out, mut buf) = (Vec::new(), Vec::new(), [0u8; 4096]);
        let code = loop {
            let n = api.read(&mut buf).unwrap();
            assert!(n > 0, "the link ended: {}", String::from_utf8_lossy(&out));
            got.extend_from_slice(&buf[..n]);
            let mut end = None;
            while let Some((ch, data, used)) = link_parse(&got) {
                got.drain(..used);
                match ch {
                    STDOUT => out.extend(data),
                    ERROR => end = Some(String::from_utf8(data).unwrap()),
                    _ => {}
                }
            }
            if let Some(c) = end {
                break c;
            }
        };
        let out = String::from_utf8_lossy(&out).replace('\r', "");
        assert!(out.contains("30 100\n") && out.contains("got hi\n"), "{out:?}");
        assert_eq!(code, "3");
    }

    /// A client's WebSocket frame, masked as clients must.
    pub(super) fn client_frame(payload: &[u8]) -> Vec<u8> {
        let mut f = vec![0x82, 0x80 | payload.len() as u8, 1, 2, 3, 4];
        f.extend(payload.iter().enumerate().map(|(i, b)| b ^ [1u8, 2, 3, 4][i % 4]));
        f
    }

    /// The client's side of an API server as it hands it to `relay`: read through a buffer,
    /// written straight.
    struct Both(std::io::BufReader<TcpStream>);
    impl Read for Both {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            self.0.read(buf)
        }
    }
    impl Write for Both {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.get_mut().write(buf)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            self.0.get_mut().flush()
        }
    }

    #[test]
    fn relay_carries_input_output_and_the_end() {
        use std::io::BufRead;
        use std::net::TcpListener;
        // The node: what comes in goes back as output; the end of the input ends it, code 3.
        let node_l = TcpListener::bind("127.0.0.1:0").unwrap();
        let node_addr = node_l.local_addr().unwrap();
        std::thread::spawn(move || {
            let (mut c, _) = node_l.accept().unwrap();
            let (mut pending, mut buf) = (Vec::new(), vec![0u8; 4096]);
            loop {
                let n = c.read(&mut buf).unwrap_or(0);
                if n == 0 {
                    return;
                }
                pending.extend_from_slice(&buf[..n]);
                while let Some((ch, data, used)) = link_parse(&pending) {
                    pending.drain(..used);
                    assert_eq!(ch, STDIN);
                    if data.is_empty() {
                        let _ = c.write_all(&link_frame(STDERR, b"bye"));
                        let _ = c.write_all(&link_frame(ERROR, b"3"));
                        return;
                    }
                    let _ = c.write_all(&link_frame(STDOUT, &data));
                }
            }
        });
        // The API server: a request line read through the buffer, then the relay.
        let api_l = TcpListener::bind("127.0.0.1:0").unwrap();
        let api_addr = api_l.local_addr().unwrap();
        std::thread::spawn(move || {
            let (raw, _) = api_l.accept().unwrap();
            let mut client = Both(std::io::BufReader::new(raw.try_clone().unwrap()));
            let mut line = String::new();
            client.0.read_line(&mut line).unwrap();
            let node = TcpStream::connect(node_addr).unwrap();
            let _ = relay(&mut client, &raw, node, &["cat".into()], "v5.channel.k8s.io");
        });
        let mut c = TcpStream::connect(api_addr).unwrap();
        c.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        // Input sent with the request, so that the server has read it before it relays.
        let mut first = b"GET /exec HTTP/1.1\r\n".to_vec();
        first.extend(client_frame(b"\x00early"));
        c.write_all(&first).unwrap();
        let mut rd = c.try_clone().unwrap();
        let mut expect = |want: &[u8]| {
            let mut got = vec![0u8; want.len()];
            rd.read_exact(&mut got).unwrap();
            assert_eq!(got, want);
        };
        expect(&ws_frame(2, b"\x01early"));
        // Input, a ping, and input again once the first has come back.
        c.write_all(&client_frame(b"\x00one")).unwrap();
        expect(&ws_frame(2, b"\x01one"));
        c.write_all(&[0x89, 0x80, 1, 2, 3, 4]).unwrap();
        expect(&ws_frame(10, b""));
        c.write_all(&client_frame(b"\x00two")).unwrap();
        expect(&ws_frame(2, b"\x01two"));
        // The input's end (v5): what the command still writes, its exit code as a Status, the close.
        c.write_all(&client_frame(&[CLOSE, STDIN])).unwrap();
        expect(&ws_frame(2, b"\x02bye"));
        let mut end = vec![ERROR];
        end.extend_from_slice(status(3, &["cat".into()]).as_bytes());
        expect(&ws_frame(2, &end));
        expect(&ws_frame(8, &1000u16.to_be_bytes()));
    }

    #[test]
    fn handshake_and_frames() {
        let (key, proto) = accept("dGhlIHNhbXBsZSBub25jZQ==", "channel.k8s.io, v5.channel.k8s.io").unwrap();
        assert_eq!((key.as_str(), proto), ("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=", "v5.channel.k8s.io"));
        assert_eq!(accept("k", "base64.channel.k8s.io").unwrap().1, "base64.channel.k8s.io");
        assert!(accept("k", "v3.channel.k8s.io").is_none());
        // A masked client frame, in two fragments.
        let mask = [1u8, 2, 3, 4];
        let mut buf = Vec::new();
        for (fin, op, part) in [(false, 2u8, &b"\x00he"[..]), (true, 0u8, &b"llo"[..])] {
            buf.push(if fin { 0x80 } else { 0 } | op);
            buf.push(0x80 | part.len() as u8);
            buf.extend_from_slice(&mask);
            buf.extend(part.iter().enumerate().map(|(i, b)| b ^ mask[i % 4]));
        }
        let (op, data, used) = ws_parse(&buf).unwrap();
        assert_eq!((op, data.as_slice(), used), (2, &b"\x00hello"[..], buf.len()));
        assert!(ws_parse(&buf[..buf.len() - 1]).is_none());
        let f = ws_frame(2, &[7; 300]);
        assert_eq!((f[0], f[1], f.len()), (0x82, 126, 304));
        let l = link_frame(STDOUT, b"out");
        assert_eq!(link_parse(&l), Some((STDOUT, b"out".to_vec(), 8)));
        assert_eq!(parse_query("command=sh&command=-c&command=echo+hi%21&stdin=true&stdout=true"), (vec!["sh".into(), "-c".into(), "echo hi!".into()], true, false));
        assert!(status(3, &["false".into()]).contains("exit code 3"));
    }
}

