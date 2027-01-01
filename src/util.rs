//! Time, randomness and hex helpers, so the binary needs no crate for them.
use std::io::Read;
use std::time::{SystemTime, UNIX_EPOCH};

pub fn unix() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs() as i64)
}

/// The current time as Kubernetes writes it: `2026-12-10T08:30:00Z`.
pub fn now() -> String {
    stamp(unix())
}

/// A MicroTime, as leases carry: `2026-12-10T08:30:00.123456Z`.
pub fn now_micro() -> String {
    let d = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let base = stamp(d.as_secs() as i64);
    format!("{}.{:06}Z", &base[..base.len() - 1], d.subsec_micros())
}

/// Seconds since the epoch as a timestamp.
pub fn stamp(s: i64) -> String {
    let (d, r) = (s.div_euclid(86400), s.rem_euclid(86400));
    let z = d + 719468;
    let (era, doe) = (z.div_euclid(146097), z.rem_euclid(146097));
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let (day, m) = (doy - (153 * mp + 2) / 5 + 1, if mp < 10 { mp + 3 } else { mp - 9 });
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    if (0..=9999).contains(&y) {
        let (h, min, sec) = (r / 3600, r % 3600 / 60, r % 60);
        let d2 = |n: i64| (b'0' + (n / 10) as u8, b'0' + (n % 10) as u8);
        let (y0, y1) = d2(y / 100);
        let (y2, y3) = d2(y % 100);
        let (m0, m1) = d2(m);
        let (d0, d1) = d2(day);
        let (h0, h1) = d2(h);
        let (n0, n1) = d2(min);
        let (s0, s1) = d2(sec);
        let buf = [y0, y1, y2, y3, b'-', m0, m1, b'-', d0, d1, b'T', h0, h1, b':', n0, n1, b':', s0, s1, b'Z'];
        // SAFETY: all bytes are ASCII digits/separators.
        return unsafe { String::from_utf8_unchecked(buf.to_vec()) };
    }
    format!("{y:04}-{m:02}-{day:02}T{:02}:{:02}:{:02}Z", r / 3600, r % 3600 / 60, r % 60)
}

/// One line of a container log as kib writes it, in the CRI format
/// (`2026-12-10T08:30:00.123456Z stdout F text`): its time, and its text with the newline it
/// ends with (none for a part, P, of a longer line). A line in no such format (an older log)
/// is all text, of no time.
pub fn cri_line(line: &[u8]) -> (Option<&str>, std::borrow::Cow<'_, [u8]>) {
    let parsed = (|| {
        let sp1 = line.iter().position(|b| *b == b' ')?;
        let ts = std::str::from_utf8(&line[..sp1]).ok().filter(|t| t.len() >= 20 && t.as_bytes()[4] == b'-' && t.ends_with('Z'))?;
        let rest = &line[sp1 + 1..];
        let sp2 = rest.iter().position(|b| *b == b' ')?;
        let stream = &rest[..sp2];
        if stream != b"stdout" && stream != b"stderr" {
            return None;
        }
        let rest = &rest[sp2 + 1..];
        let (tag, text) = (rest.first()?, rest.get(2..).unwrap_or(b""));
        let body = text.strip_suffix(b"\n").unwrap_or(text);
        let mut out = body.to_vec();
        if *tag == b'F' {
            out.push(b'\n');
        }
        Some((ts, out))
    })();
    match parsed {
        Some((ts, out)) => (Some(ts), std::borrow::Cow::Owned(out)),
        None => (None, std::borrow::Cow::Borrowed(line)),
    }
}

/// A container log's text, without the CRI framing.
pub fn log_text(data: &[u8]) -> Vec<u8> {
    data.split_inclusive(|b| *b == b'\n').flat_map(|l| cri_line(l).1.into_owned()).collect()
}

/// Seconds since the epoch for a timestamp written by `now`.
pub fn epoch(ts: &str) -> i64 {
    let n = |a: usize, b: usize| ts.get(a..b).and_then(|x| x.parse::<i64>().ok()).unwrap_or(0);
    let (y, m, d) = (n(0, 4), n(5, 7), n(8, 10));
    let y = if m <= 2 { y - 1 } else { y };
    let (era, yoe) = (y.div_euclid(400), y.rem_euclid(400));
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    (era * 146097 + doe - 719468) * 86400 + n(11, 13) * 3600 + n(14, 16) * 60 + n(17, 19)
}

/// How long ago a timestamp was, the way `kubectl get` prints AGE.
pub fn age(ts: &str) -> String {
    match (unix() - epoch(ts)).max(0) {
        s @ 0..=119 => format!("{s}s"),
        s @ 120..=7199 => format!("{}m", s / 60),
        s @ 7200..=172799 => format!("{}h", s / 3600),
        s => format!("{}d", s / 86400),
    }
}

/// Standard base64, with padding.
pub fn b64(data: &[u8]) -> String {
    const A: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for c in data.chunks(3) {
        let n = (c[0] as u32) << 16 | (*c.get(1).unwrap_or(&0) as u32) << 8 | *c.get(2).unwrap_or(&0) as u32;
        for i in 0..4 {
            out.push(if i <= c.len() { A[(n >> (18 - 6 * i) & 63) as usize] as char } else { '=' });
        }
    }
    out
}

/// Standard base64 back to bytes; `None` when it is not base64.
pub fn unb64(text: &str) -> Option<Vec<u8>> {
    let val = |c: u8| -> Option<u32> {
        Some(match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        } as u32)
    };
    let clean: Vec<u8> = text.bytes().filter(|c| !c.is_ascii_whitespace()).collect();
    let body = clean.strip_suffix(b"==").or_else(|| clean.strip_suffix(b"=")).unwrap_or(&clean);
    let mut out = Vec::with_capacity(body.len() * 3 / 4);
    for chunk in body.chunks(4) {
        let mut n = 0u32;
        for (i, c) in chunk.iter().enumerate() {
            n |= val(*c)? << (18 - 6 * i);
        }
        out.push((n >> 16) as u8);
        if chunk.len() > 2 {
            out.push((n >> 8) as u8);
        }
        if chunk.len() > 3 {
            out.push(n as u8);
        }
        if chunk.len() == 1 {
            return None;
        }
    }
    Some(out)
}

/// SHA-1, for the WebSocket handshake only (RFC 6455 asks for it; nothing secret rests on it).
pub fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    let mut msg = data.to_vec();
    let bits = (data.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bits.to_be_bytes());
    for block in msg.chunks(64) {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([block[4 * i], block[4 * i + 1], block[4 * i + 2], block[4 * i + 3]]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (i, wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | (!b & d), 0x5A827999),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDC),
                _ => (b ^ c ^ d, 0xCA62C1D6),
            };
            let t = a.rotate_left(5).wrapping_add(f).wrapping_add(e).wrapping_add(k).wrapping_add(*wi);
            (e, d, c, b, a) = (d, c, b.rotate_left(30), a, t);
        }
        for (x, y) in h.iter_mut().zip([a, b, c, d, e]) {
            *x = x.wrapping_add(y);
        }
    }
    let mut out = [0u8; 20];
    for (i, x) in h.iter().enumerate() {
        out[4 * i..4 * i + 4].copy_from_slice(&x.to_be_bytes());
    }
    out
}

/// Fills `b` with random bytes from the kernel: getrandom(2), which needs no file descriptor
/// (a server out of them must still make uids), falling back to /dev/urandom on old kernels.
pub fn random_into(b: &mut [u8]) {
    #[cfg(windows)]
    {
        let _ = ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), b);
        return;
    }
    #[cfg(unix)]
    {
        let n = b.len();
        let mut got = 0;
        #[cfg(target_os = "linux")]
        while got < n {
            let r = unsafe { libc::getrandom(b[got..].as_mut_ptr() as *mut libc::c_void, n - got, 0) };
            if r > 0 {
                got += r as usize;
            } else if std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
                break;
            }
        }
        // macOS has no getrandom(2); getentropy(2) is its kind, at most 256 bytes a call.
        #[cfg(not(target_os = "linux"))]
        while got < n {
            let k = (n - got).min(256);
            if unsafe { libc::getentropy(b[got..].as_mut_ptr() as *mut libc::c_void, k) } != 0 {
                break;
            }
            got += k;
        }
        if got < n {
            let _ = std::fs::File::open("/dev/urandom").and_then(|mut f| f.read_exact(b));
        }
    }
}

pub fn random(n: usize) -> Vec<u8> {
    let mut b = vec![0u8; n];
    random_into(&mut b);
    b
}

/// Raises the soft limit of open files to the hard one: a server holds a file per
/// connection and watch, and containers often start with 1024.
pub fn raise_nofile() {
    #[cfg(unix)]
    {
        let mut l = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        unsafe {
            if libc::getrlimit(libc::RLIMIT_NOFILE, &mut l) == 0 && l.rlim_cur < l.rlim_max {
                l.rlim_cur = l.rlim_max;
                // macOS's hard limit is unlimited, but a soft one past OPEN_MAX is refused.
                #[cfg(target_os = "macos")]
                {
                    l.rlim_cur = l.rlim_cur.min(10240);
                }
                libc::setrlimit(libc::RLIMIT_NOFILE, &l);
            }
        }
    }
}

/// The address this host uses toward `host:port`: the node's InternalIP.
pub fn local_address(host: &str, port: u16) -> String {
    use std::net::{ToSocketAddrs, UdpSocket};
    let target = (host, port).to_socket_addrs().ok().and_then(|mut a| a.next());
    target.and_then(|t| {
        let sock = UdpSocket::bind("0.0.0.0:0").ok()?;
        sock.connect(t).ok()?;
        let ip = sock.local_addr().ok()?.ip();
        (!ip.is_loopback()).then(|| ip.to_string())
    }).unwrap_or_else(|| {
        // Talking to ourselves over loopback: the first address of a real interface.
        let out = std::process::Command::new("hostname").arg("-i").output().ok();
        out.and_then(|o| String::from_utf8(o.stdout).ok()).and_then(|s| s.split_whitespace().find(|a| !a.starts_with("127.")).map(String::from)).unwrap_or("127.0.0.1".into())
    })
}

/// The cluster's domain unless `--cluster-domain` (kubelet's clusterDomain) gives another.
pub const DOMAIN: &str = "cluster.local";
static CLUSTER_DOMAIN: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// The DNS domain the cluster's names are under: `<service>.<namespace>.svc.<domain>`.
pub fn cluster_domain() -> &'static str {
    CLUSTER_DOMAIN.get().map_or(DOMAIN, String::as_str)
}

pub fn set_cluster_domain(d: &str) -> Result<(), String> {
    let d = d.trim_end_matches('.');
    if !crate::obj::valid_name(d, false) || d.split('.').any(|l| l.is_empty() || l.len() > 63) {
        return Err(format!("{d:?}: a DNS domain in lower case expected, as {DOMAIN}"));
    }
    let _ = CLUSTER_DOMAIN.set(d.to_string());
    Ok(())
}

/// The names of the `kubernetes` Service, by which pods reach the API server, for its certificate.
pub fn api_names(domain: &str) -> Vec<String> {
    ["localhost", "kubernetes", "kubernetes.default", "kubernetes.default.svc"].iter().map(|n| n.to_string()).chain([format!("kubernetes.default.svc.{domain}")]).collect()
}

pub fn hex(b: &[u8]) -> String {
    const D: &[u8] = b"0123456789abcdef";
    b.iter().flat_map(|x| [D[(x >> 4) as usize] as char, D[(x & 15) as usize] as char]).collect()
}

pub fn uid() -> String {
    const D: &[u8; 16] = b"0123456789abcdef";
    let mut r = [0u8; 16];
    random_into(&mut r);
    let mut out = [0u8; 36];
    let mut j = 0;
    for (i, &b) in r.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            out[j] = b'-';
            j += 1;
        }
        out[j] = D[(b >> 4) as usize];
        out[j + 1] = D[(b & 15) as usize];
        j += 2;
    }
    // SAFETY: hex digits and '-' are valid ASCII/UTF-8.
    unsafe { String::from_utf8_unchecked(out.to_vec()) }
}

/// Five characters for generated pod names, from the alphabet Kubernetes uses.
pub fn suffix() -> String {
    const A: &[u8] = b"bcdfghjklmnpqrstvwxz2456789";
    let mut r = [0u8; 5];
    random_into(&mut r);
    let mut out = [0u8; 5];
    for i in 0..5 {
        out[i] = A[r[i] as usize % A.len()];
    }
    // SAFETY: alphabet bytes are valid ASCII/UTF-8.
    unsafe { String::from_utf8_unchecked(out.to_vec()) }
}

/// Writes a file whole or not at all: beside it, on the disk, then under its name.
pub fn write_atomic(path: &std::path::Path, data: &[u8], mode: u32) -> std::io::Result<()> {
    use std::io::Write;
    if let Some(d) = path.parent() {
        std::fs::create_dir_all(d)?;
    }
    let tmp = path.with_extension(format!("tmp{}", std::process::id()));
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(mode);
    }
    #[cfg(not(unix))]
    let _ = mode;
    let mut f = opts.open(&tmp)?;
    f.write_all(data)?;
    f.sync_all()?;
    drop(f);
    std::fs::rename(&tmp, path)?;
    // The name too: else a crash may leave the file under neither.
    #[cfg(unix)]
    path.parent().map_or(Ok(()), |d| std::fs::File::open(if d.as_os_str().is_empty() { std::path::Path::new(".") } else { d })?.sync_all())?;
    Ok(())
}

/// Writes `buf` whole at byte offset `off` in `f` without changing its seek cursor on Unix.
pub fn write_all_at(f: &std::fs::File, buf: &[u8], off: u64) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        f.write_all_at(buf, off)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let (mut slice, mut at) = (buf, off);
        while !slice.is_empty() {
            let n = f.seek_write(slice, at)?;
            if n == 0 {
                return Err(std::io::Error::from(std::io::ErrorKind::WriteZero));
            }
            slice = &slice[n..];
            at += n as u64;
        }
        Ok(())
    }
}

/// Takes an exclusive advisory lock on `f`, waiting when `wait`, else returning `WouldBlock`.
pub fn lock_exclusive(f: &std::fs::File, wait: bool) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | if wait { 0 } else { libc::LOCK_NB }) } == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    }
    #[cfg(windows)]
    {
        if wait {
            f.lock()
        } else {
            f.try_lock().map_err(|e| match e {
                std::fs::TryLockError::WouldBlock => std::io::Error::from(std::io::ErrorKind::WouldBlock),
                std::fs::TryLockError::Error(e) => e,
            })
        }
    }
}

/// Waits up to `timeout_ms` (-1: forever) for any of `socks` to be readable (or closed/errored).
/// Returns how many sockets are ready, setting `ready[i]` for each.
pub fn poll_sockets(socks: &[Option<&std::net::TcpStream>], ready: &mut [bool], timeout_ms: i32) -> std::io::Result<usize> {
    debug_assert_eq!(socks.len(), ready.len());
    ready.fill(false);
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        let mut fds: Vec<libc::pollfd> = socks.iter().map(|s| libc::pollfd { fd: s.map_or(-1, |s| s.as_raw_fd()), events: libc::POLLIN, revents: 0 }).collect();
        let n = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, timeout_ms) };
        if n < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let mut count = 0;
        for (r, f) in ready.iter_mut().zip(&fds) {
            if f.revents != 0 {
                *r = true;
                count += 1;
            }
        }
        Ok(count)
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawSocket;
        #[repr(C)]
        struct WsaPollFd {
            fd: usize,
            events: i16,
            revents: i16,
        }
        #[link(name = "ws2_32")]
        extern "system" {
            fn WSAPoll(fds: *mut WsaPollFd, nfds: u32, timeout: i32) -> i32;
        }
        const POLLRDNORM: i16 = 0x0100;
        let mut fds: Vec<WsaPollFd> = socks.iter().map(|s| WsaPollFd { fd: s.map_or(usize::MAX, |s| s.as_raw_socket() as usize), events: POLLRDNORM, revents: 0 }).collect();
        let n = unsafe { WSAPoll(fds.as_mut_ptr(), fds.len() as u32, timeout_ms) };
        if n < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let mut count = 0;
        for (r, f) in ready.iter_mut().zip(&fds) {
            if f.revents != 0 {
                *r = true;
                count += 1;
            }
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha1_vectors() {
        assert_eq!(hex(&sha1(b"abc")), "a9993e364706816aba3e25717850c26c9cd0d89d");
        assert_eq!(hex(&sha1(b"")), "da39a3ee5e6b4b0d3255bfef95601890afd80709");
        // RFC 6455's example handshake.
        assert_eq!(b64(&sha1(b"dGhlIHNhbXBsZSBub25jZQ==258EAFA5-E914-47DA-95CA-C5AB0DC85B11")), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
    }

    #[test]
    fn base64_round_trip() {
        for data in [&b""[..], b"a", b"ab", b"abc", b"hello world\n", &[0, 255, 128, 7]] {
            assert_eq!(unb64(&b64(data)).as_deref(), Some(data));
        }
        assert_eq!(unb64("bad!"), None);
    }

    #[test]
    fn timestamps_round_trip() {
        assert_eq!(epoch("1970-01-01T00:00:00Z"), 0);
        assert_eq!(epoch("2026-12-11T16:54:03Z"), 1797008043);
        assert_eq!(epoch("2024-02-29T23:59:59Z"), 1709251199);
        let t = now();
        assert_eq!(t.len(), 20);
        assert!((unix() - epoch(&t)).abs() <= 1);
    }

    #[test]
    fn ages() {
        assert_eq!(age(&now()), "0s");
        assert!(age("2020-01-01T00:00:00Z").ends_with('d'));
        assert_eq!(age("2999-01-01T00:00:00Z"), "0s");
    }

    #[test]
    fn ids() {
        assert_eq!(uid().len(), 36);
        assert_eq!(suffix().len(), 5);
        assert_ne!(uid(), uid());
        assert_eq!(hex(&[0, 255, 16]), "00ff10");
        assert_eq!(b64(b"kib"), "a2li");
        assert_eq!(b64(b"ki"), "a2k=");
        assert_eq!(b64(b"k"), "aw==");
        assert_eq!(now_micro().len(), 27);
    }

    #[test]
    fn random_bytes_past_a_call_of_the_kernel() {
        // More than getentropy's 256 bytes a call (macOS): the tail is filled too.
        let (a, b) = (random(600), random(600));
        assert_eq!(a.len(), 600);
        assert_ne!(a, b);
        assert!(a[512..].iter().any(|x| *x != 0));
    }
}

/// How many threads share `n` pieces of work: 1 below `least`, else one per CPU, 8 at most. The
/// CPUs are asked for only when there is work for them: it reads the cgroup's files each time.
pub fn threads_for(n: usize, least: usize) -> usize {
    if n < least { 1 } else { std::thread::available_parallelism().map_or(1, |n| n.get()).min(8) }
}

/// `f` over `items` on a few threads when there are many, in order: for the
/// controllers' JSON work, which would otherwise run on their one thread.
pub fn par_map<T: Sync, U: Send>(items: &[T], f: impl Fn(&T) -> U + Sync) -> Vec<U> {
    let threads = threads_for(items.len(), 512);
    if threads < 2 {
        return items.iter().map(f).collect();
    }
    let size = items.len().div_ceil(threads);
    std::thread::scope(|sc| {
        let parts: Vec<_> = items.chunks(size).map(|c| sc.spawn(|| c.iter().map(&f).collect::<Vec<U>>())).collect();
        parts.into_iter().flat_map(|h| h.join().unwrap_or_default()).collect()
    })
}

/// `par_map` taking the items, for work that consumes them.
pub fn par_map_into<T: Send, U: Send>(mut items: Vec<T>, f: impl Fn(T) -> U + Sync) -> Vec<U> {
    let threads = threads_for(items.len(), 512);
    if threads < 2 {
        return items.into_iter().map(f).collect();
    }
    let size = items.len().div_ceil(threads);
    let mut chunks = Vec::new();
    while items.len() > size {
        let rest = items.split_off(size);
        chunks.push(std::mem::replace(&mut items, rest));
    }
    chunks.push(items);
    std::thread::scope(|sc| {
        let parts: Vec<_> = chunks.into_iter().map(|c| sc.spawn(|| c.into_iter().map(&f).collect::<Vec<U>>())).collect();
        parts.into_iter().flat_map(|h| h.join().unwrap_or_default()).collect()
    })
}

/// FNV-1a, 64 bits: a quick fingerprint (ETags), not for anything secret.
pub fn fnv(b: &[u8]) -> u64 {
    b.iter().fold(0xcbf29ce484222325u64, |h, x| (h ^ *x as u64).wrapping_mul(0x100000001b3))
}

/// Percent-encoding of everything but unreserved characters (RFC 3986).
pub fn pct_encode(s: &str) -> String {
    s.bytes().map(|b| if b.is_ascii_alphanumeric() || b"-._~".contains(&b) { (b as char).to_string() } else { format!("%{b:02X}") }).collect()
}

/// A duration as `90`, `500ms`, `30s`, `5m` or `2h` (seconds when no unit).
pub fn duration(s: &str) -> Option<std::time::Duration> {
    let s = s.trim();
    let (n, unit) = s.find(|c: char| !c.is_ascii_digit() && c != '.').map_or((s, ""), |i| s.split_at(i));
    let n: f64 = n.parse().ok()?;
    let secs = match unit {
        "" | "s" => n,
        "ms" => n / 1000.0,
        "m" => n * 60.0,
        "h" => n * 3600.0,
        _ => return None,
    };
    (secs >= 0.0).then(|| std::time::Duration::from_secs_f64(secs))
}

/// `f` on a thread of its own, waited for at most `limit`: its result, or `None` when it is
/// still at work then. It carries on alone (a call stuck in the kernel, an unmount of a server
/// that is gone, cannot be stopped); the caller goes on without it.
pub fn bounded<T: Send + 'static>(limit: std::time::Duration, f: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::Builder::new().stack_size(256 << 10).spawn(move || {
        let _ = tx.send(f());
    }).ok()?;
    rx.recv_timeout(limit).ok()
}

/// A child waited for at most `limit`, its output read meanwhile: past it, the child is
/// killed and reaped, and the error says so. Its status may be lost to a reaper of orphans:
/// then it counts as a failure.
pub fn output_within(mut child: std::process::Child, limit: std::time::Duration) -> Result<std::process::Output, String> {
    // No thread for what is not a pipe: nothing is to be read then.
    let read = |r: Option<Box<dyn Read + Send>>| r.map(|mut r| {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = r.read_to_end(&mut buf);
            let _ = tx.send(buf);
        });
        rx
    });
    let out = read(child.stdout.take().map(|r| Box::new(r) as Box<dyn Read + Send>));
    let err = read(child.stderr.take().map(|r| Box::new(r) as Box<dyn Read + Send>));
    let deadline = std::time::Instant::now() + limit;
    // Most take a few milliseconds: looked at often at first.
    let mut pause = std::time::Duration::from_millis(1);
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break st,
            Ok(None) if std::time::Instant::now() < deadline => {
                std::thread::sleep(pause);
                pause = (pause * 2).min(std::time::Duration::from_millis(20));
            }
            Ok(None) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("killed: no answer within {}s", limit.as_secs()));
            }
            Err(e) => return Err(format!("its status is lost: {e}")),
        }
    };
    // What it wrote, unless something it started still holds its pipes.
    let wrote = |r: Option<std::sync::mpsc::Receiver<Vec<u8>>>| r.and_then(|r| r.recv_timeout(std::time::Duration::from_secs(2)).ok()).unwrap_or_default();
    Ok(std::process::Output { status, stdout: wrote(out), stderr: wrote(err) })
}

/// A directory of kib's state that only root may enter, made or, from a kib before, closed: a
/// file in it that is open to all (a Secret's, 0644 by default) is then no other user's to read.
pub fn private_dir(p: &std::path::Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
        std::fs::DirBuilder::new().recursive(true).mode(0o700).create(p)?;
        if std::fs::metadata(p)?.permissions().mode() & 0o777 != 0o700 {
            std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o700))?;
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir_all(p)
    }
}

#[cfg(test)]
mod bounded_tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[cfg(unix)]
    #[test]
    fn a_private_directory_is_made_closed_or_closed_later() {
        use std::os::unix::fs::PermissionsExt;
        let d = std::env::temp_dir().join(format!("kib-private-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        private_dir(&d.join("new")).unwrap();
        assert_eq!(mode(&d.join("new")), 0o700);
        // One an earlier kib left open to all, with what is in it.
        std::fs::create_dir(d.join("old")).unwrap();
        std::fs::write(d.join("old/token"), "x").unwrap();
        std::fs::set_permissions(d.join("old"), std::fs::Permissions::from_mode(0o755)).unwrap();
        private_dir(&d.join("old")).unwrap();
        assert_eq!(mode(&d.join("old")), 0o700);
        assert_eq!(std::fs::read_to_string(d.join("old/token")).unwrap(), "x");
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn what_takes_too_long_is_not_waited_for() {
        assert_eq!(bounded(Duration::from_secs(5), || 7), Some(7));
        let t = Instant::now();
        assert_eq!(bounded(Duration::from_millis(100), || std::thread::sleep(Duration::from_secs(5))), None);
        assert!(t.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn a_child_past_its_time_is_killed() {
        use std::process::{Command, Stdio};
        let ok = Command::new("sh").args(["-c", "echo out; echo err >&2"]).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
        let o = output_within(ok, Duration::from_secs(10)).unwrap();
        assert!(o.status.success());
        assert_eq!((o.stdout.as_slice(), o.stderr.as_slice()), (&b"out\n"[..], &b"err\n"[..]));
        // Nothing is read of one that has no pipes.
        let o = output_within(Command::new("false").spawn().unwrap(), Duration::from_secs(10)).unwrap();
        assert!(o.status.code() == Some(1) && o.stdout.is_empty() && o.stderr.is_empty());
        let t = Instant::now();
        let slow = Command::new("sleep").arg("30").stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
        let e = output_within(slow, Duration::from_millis(200)).unwrap_err();
        assert!(e.contains("killed"), "{e}");
        assert!(t.elapsed() < Duration::from_secs(5));
    }
}
