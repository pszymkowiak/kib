//! The sockets of the Services' proxies, all waited for by one thread: a port that nobody asks
//! costs its socket, a connection its two, and neither a thread. What arrives goes through one
//! buffer, the same for all; what the other side does not take at once waits in a connection's own.
use std::collections::{HashMap, VecDeque};
use std::io::{self, ErrorKind::{Interrupted, WouldBlock}, Read, Write};
use std::net::{IpAddr, Shutdown, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

/// How long a backend may take to answer a connection before the next is tried.
const CONNECT: Duration = Duration::from_secs(2);
/// How long a UDP client and its backend may both stay quiet before the two are forgotten.
const FLOW_TTL: Duration = Duration::from_secs(60);
/// How often the quiet ones are looked for, while there are clients.
const SWEEP: Duration = Duration::from_secs(10);
const BUFFER: usize = 64 << 10;
/// Reads of one connection, or datagrams of one port, before the others have their turn.
const TURN: usize = 8;

const IN: u32 = libc::EPOLLIN as u32;
const OUT: u32 = libc::EPOLLOUT as u32;

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

enum Sock {
    Tcp(TcpListener),
    Udp(UdpSocket),
}

/// A port of a Service on this node, and where its clients go.
pub struct Front {
    id: u64,
    sock: Sock,
    pub port: u16,
    choice: Mutex<Choice>,
}

#[derive(Default)]
struct Choice {
    backends: Vec<SocketAddr>,
    next: usize,
    /// ClientIP session affinity: for how long a client keeps its backend; the choices.
    affinity: Option<Duration>,
    sticky: HashMap<IpAddr, (SocketAddr, Instant)>,
}

impl Choice {
    /// The backend for a client: its own while affinity holds, else the next in turn; after one
    /// that refused it, the one that follows.
    fn pick(&mut self, client: IpAddr, refused: Option<SocketAddr>) -> Option<SocketAddr> {
        if self.backends.is_empty() {
            return None;
        }
        let now = Instant::now();
        let its = self.affinity.filter(|_| refused.is_none()).and_then(|ttl| self.sticky.get(&client).filter(|(b, at)| now.duration_since(*at) < ttl && self.backends.contains(b)));
        let b = its.map(|(b, _)| *b).unwrap_or_else(|| {
            let after = refused.and_then(|r| self.backends.iter().position(|b| *b == r));
            self.next = after.unwrap_or(self.next).wrapping_add(1);
            self.backends[self.next % self.backends.len()]
        });
        if let Some(ttl) = self.affinity {
            // Before it grows: those whose time is over leave their place.
            if self.sticky.len() == self.sticky.capacity() {
                self.sticky.retain(|_, (_, at)| now.duration_since(*at) < ttl);
            }
            self.sticky.insert(client, (b, now));
        }
        Some(b)
    }
}

impl Front {
    pub fn udp(&self) -> bool {
        matches!(self.sock, Sock::Udp(_))
    }

    /// Whether the backends changed.
    pub fn leads_to(&self, backends: &[SocketAddr], affinity: Option<Duration>) -> bool {
        let mut c = locked(&self.choice);
        c.affinity = affinity;
        if affinity.is_none() {
            c.sticky = HashMap::new();
        }
        let other = c.backends != backends;
        if other {
            c.backends = backends.to_vec();
        }
        other
    }
}

/// What a client says to its backend, or the other way.
#[derive(Default)]
struct Way {
    /// Read, and not taken by the other side yet.
    left: Vec<u8>,
    /// Nothing more comes.
    over: bool,
}

enum Conn {
    /// A client whose backend has not answered yet, given up `until` then.
    Connecting { client: TcpStream, from: IpAddr, front: Weak<Front>, tried: usize, backend: SocketAddr, to: TcpStream, until: Instant },
    /// The client and its backend; what each says to the other; what epoll was asked of each.
    Open { ends: [TcpStream; 2], ways: [Way; 2], asked: [u32; 2] },
}

/// A UDP client, with a socket of its own to its backend.
struct Flow {
    front: Weak<Front>,
    client: SocketAddr,
    backend: SocketAddr,
    up: UdpSocket,
    at: Instant,
}

pub struct Relay {
    poll: OwnedFd,
    fronts: Mutex<HashMap<u64, Arc<Front>>>,
    ids: AtomicU64,
}

/// In an event: the number of what it is about, and which of its sockets.
fn token(id: u64, side: usize) -> u64 {
    id << 2 | side as u64
}
const FRONT: usize = 2;
const FLOW: usize = 3;

impl Relay {
    pub fn start() -> io::Result<Arc<Relay>> {
        let poll = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        if poll < 0 {
            return Err(io::Error::last_os_error());
        }
        let r = Arc::new(Relay { poll: unsafe { OwnedFd::from_raw_fd(poll) }, fronts: Mutex::default(), ids: AtomicU64::new(0) });
        let it = r.clone();
        std::thread::Builder::new().name("services".into()).stack_size(128 << 10).spawn(move || {
            let mut w = Work { r: it, conns: HashMap::new(), connecting: VecDeque::new(), flows: HashMap::new(), clients: HashMap::new(), sweep: Instant::now(), buf: vec![0; BUFFER] };
            while catch_unwind(AssertUnwindSafe(|| w.serve())).is_err() {
                error!("services: a fault in kib stopped the proxies: they start over");
                std::thread::sleep(Duration::from_secs(1));
            }
        })?;
        Ok(r)
    }

    /// Listens on this port of the node, any that is free if 0, until `close`.
    pub fn open(&self, udp: bool, port: u16) -> io::Result<Arc<Front>> {
        let any = ("0.0.0.0", port);
        let (sock, at) = if udp {
            let u = UdpSocket::bind(any)?;
            u.set_nonblocking(true)?;
            let at = u.local_addr()?;
            (Sock::Udp(u), at)
        } else {
            let l = TcpListener::bind(any)?;
            l.set_nonblocking(true)?;
            // Its connections have it from their start.
            nodelay(&l);
            let at = l.local_addr()?;
            (Sock::Tcp(l), at)
        };
        let front = Arc::new(Front { id: self.id(), sock, port: at.port(), choice: Mutex::default() });
        locked(&self.fronts).insert(front.id, front.clone());
        if let Err(e) = self.ask(libc::EPOLL_CTL_ADD, front.fd(), token(front.id, FRONT), IN) {
            locked(&self.fronts).remove(&front.id);
            return Err(e);
        }
        Ok(front)
    }

    /// No new client from here on; the connections there are go on.
    pub fn close(&self, front: &Front) {
        let _ = self.ask(libc::EPOLL_CTL_DEL, front.fd(), 0, 0);
        locked(&self.fronts).remove(&front.id);
    }

    fn id(&self) -> u64 {
        self.ids.fetch_add(1, SeqCst)
    }

    fn ask(&self, op: i32, fd: RawFd, token: u64, events: u32) -> io::Result<()> {
        let mut e = libc::epoll_event { events, u64: token };
        match unsafe { libc::epoll_ctl(self.poll.as_raw_fd(), op, fd, &mut e) } {
            0 => Ok(()),
            _ => Err(io::Error::last_os_error()),
        }
    }
}

impl Front {
    fn fd(&self) -> RawFd {
        match &self.sock {
            Sock::Tcp(l) => l.as_raw_fd(),
            Sock::Udp(u) => u.as_raw_fd(),
        }
    }
}

fn nodelay(s: &impl AsRawFd) {
    let on: libc::c_int = 1;
    unsafe { libc::setsockopt(s.as_raw_fd(), libc::IPPROTO_TCP, libc::TCP_NODELAY, (&raw const on).cast(), size_of_val(&on) as u32) };
}

/// A connection on its way, and whether it is made already.
fn connect(to: &SocketAddr) -> io::Result<(TcpStream, bool)> {
    let (mut v4, mut v6): (libc::sockaddr_in, libc::sockaddr_in6) = unsafe { std::mem::zeroed() };
    let (family, at, len) = match to {
        SocketAddr::V4(a) => {
            v4.sin_family = libc::AF_INET as _;
            v4.sin_port = a.port().to_be();
            v4.sin_addr.s_addr = u32::from(*a.ip()).to_be();
            (libc::AF_INET, (&raw const v4).cast(), size_of_val(&v4))
        }
        SocketAddr::V6(a) => {
            v6.sin6_family = libc::AF_INET6 as _;
            v6.sin6_port = a.port().to_be();
            v6.sin6_addr.s6_addr = a.ip().octets();
            (libc::AF_INET6, (&raw const v6).cast(), size_of_val(&v6))
        }
    };
    let fd = unsafe { libc::socket(family, libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let s = unsafe { TcpStream::from_raw_fd(fd) };
    nodelay(&s);
    if unsafe { libc::connect(fd, at, len as u32) } == 0 {
        return Ok((s, true));
    }
    match io::Error::last_os_error() {
        e if e.raw_os_error() == Some(libc::EINPROGRESS) => Ok((s, false)),
        e => Err(e),
    }
}

/// What the thread of the proxies works on.
struct Work {
    r: Arc<Relay>,
    conns: HashMap<u64, Conn>,
    /// Those that wait for their backend, the first to be given up first.
    connecting: VecDeque<(Instant, u64)>,
    flows: HashMap<u64, Flow>,
    /// The flow of each client of a port.
    clients: HashMap<(u64, SocketAddr), u64>,
    sweep: Instant,
    buf: Vec<u8>,
}

impl Work {
    fn serve(&mut self) {
        let mut events = [libc::epoll_event { events: 0, u64: 0 }; 64];
        loop {
            let sweep = (!self.flows.is_empty()).then_some(self.sweep + SWEEP);
            let next = self.connecting.front().map(|c| c.0).into_iter().chain(sweep).min();
            // Rounded up: a wait of less than a millisecond is one.
            let wait = next.map_or(-1, |t| t.saturating_duration_since(Instant::now()).as_micros().div_ceil(1000) as i32);
            let n = unsafe { libc::epoll_wait(self.r.poll.as_raw_fd(), events.as_mut_ptr(), events.len() as i32, wait) };
            for e in &events[..n.max(0) as usize] {
                let (id, side) = (e.u64 >> 2, (e.u64 & 3) as usize);
                match side {
                    FRONT => {
                        let front = locked(&self.r.fronts).get(&id).cloned();
                        match front.as_ref().map(|f| (f, &f.sock)) {
                            Some((f, Sock::Tcp(l))) => self.accept(f, l),
                            Some((f, Sock::Udp(u))) => self.asked(f, u),
                            None => {}
                        }
                    }
                    FLOW => self.answered(id),
                    _ => self.moved(id, side),
                }
            }
            if next.is_some_and(|t| t <= Instant::now()) {
                self.late();
            }
        }
    }

    /// What has taken too long.
    fn late(&mut self) {
        let now = Instant::now();
        while let Some((_, id)) = self.connecting.pop_front_if(|(at, _)| *at <= now) {
            if matches!(self.conns.get(&id), Some(Conn::Connecting { until, .. }) if *until <= now) {
                self.refused(id);
            }
        }
        if now.duration_since(self.sweep) >= SWEEP {
            self.sweep = now;
            self.flows.retain(|_, f| now.duration_since(f.at) < FLOW_TTL && f.front.strong_count() > 0);
            self.clients.retain(|_, id| self.flows.contains_key(id));
            if self.flows.is_empty() {
                (self.flows, self.clients) = Default::default();
            }
        }
    }

    fn accept(&mut self, front: &Arc<Front>, l: &TcpListener) {
        match l.accept() {
            Ok((client, from)) => {
                if client.set_nonblocking(true).is_ok() {
                    let id = self.r.id();
                    self.connect(id, client, from.ip(), front, 0, None);
                }
            }
            Err(e) if matches!(e.kind(), WouldBlock | Interrupted | io::ErrorKind::ConnectionAborted) => {}
            // No descriptor or memory left: it would be asked again at once.
            Err(e) => {
                debug!("services: no connection taken on :{}: {e}", front.port);
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }

    /// To the client's own backend, or the next in turn, skipping any that refuse.
    fn connect(&mut self, id: u64, client: TcpStream, from: IpAddr, front: &Arc<Front>, tried: usize, mut refused: Option<SocketAddr>) {
        for tried in tried.. {
            let to = {
                let mut c = locked(&front.choice);
                if tried >= c.backends.len() { None } else { c.pick(from, refused) }
            };
            let Some(backend) = to else {
                debug!("services: a connection from {from} to :{}: no backend answered", front.port);
                return;
            };
            match connect(&backend) {
                Ok((to, true)) => return self.joined(id, client, to, libc::EPOLL_CTL_ADD),
                Ok((to, false)) => {
                    if self.r.ask(libc::EPOLL_CTL_ADD, to.as_raw_fd(), token(id, 1), OUT).is_ok() {
                        let until = Instant::now() + CONNECT;
                        self.connecting.push_back((until, id));
                        self.conns.insert(id, Conn::Connecting { client, from, front: Arc::downgrade(front), tried, backend, to, until });
                    }
                    return;
                }
                Err(_) => refused = Some(backend),
            }
        }
    }

    /// The backend did not take the connection: the next one.
    fn refused(&mut self, id: u64) {
        if let Some(Conn::Connecting { client, from, front, tried, backend, .. }) = self.conns.remove(&id) {
            if let Some(front) = front.upgrade() {
                self.connect(id, client, from, &front, tried + 1, Some(backend));
            }
        }
    }

    fn joined(&mut self, id: u64, client: TcpStream, to: TcpStream, op: i32) {
        if self.r.ask(op, to.as_raw_fd(), token(id, 1), IN).and_then(|()| self.r.ask(libc::EPOLL_CTL_ADD, client.as_raw_fd(), token(id, 0), IN)).is_ok() {
            self.conns.insert(id, Conn::Open { ends: [client, to], ways: Default::default(), asked: [IN; 2] });
        }
    }

    /// One of a connection's sockets has something to read, takes more, or failed.
    fn moved(&mut self, id: u64, side: usize) {
        match self.conns.get_mut(&id) {
            None => {}
            Some(Conn::Connecting { to, .. }) => {
                if !matches!(to.take_error(), Ok(None)) {
                    return self.refused(id);
                }
                if let Some(Conn::Connecting { client, to, .. }) = self.conns.remove(&id) {
                    self.joined(id, client, to, libc::EPOLL_CTL_MOD);
                    // Most often no other waits, and there is nothing to wake for.
                    self.connecting.pop_front_if(|(_, i)| *i == id);
                }
            }
            Some(Conn::Open { ends, ways, asked }) => {
                // What the socket waited to take first, then what it says.
                if asked[side] & OUT != 0 {
                    pump(&ends[1 - side], &ends[side], &mut ways[1 - side], &mut self.buf);
                }
                if asked[side] & IN != 0 {
                    pump(&ends[side], &ends[1 - side], &mut ways[side], &mut self.buf);
                }
                if ways[0].over && ways[1].over {
                    self.conns.remove(&id);
                    if self.conns.is_empty() {
                        self.conns = HashMap::new();
                    }
                    return;
                }
                for i in [0, 1] {
                    let want = if ways[i].over || !ways[i].left.is_empty() { 0 } else { IN } | if ways[1 - i].left.is_empty() { 0 } else { OUT };
                    // One of which nothing is awaited is not in the list: its end would be told without end.
                    let op = match (asked[i], want) {
                        (a, w) if a == w => continue,
                        (0, _) => libc::EPOLL_CTL_ADD,
                        (_, 0) => libc::EPOLL_CTL_DEL,
                        _ => libc::EPOLL_CTL_MOD,
                    };
                    if let Err(e) = self.r.ask(op, ends[i].as_raw_fd(), token(id, i), want) {
                        debug!("services: a connection given up: {e}");
                        self.conns.remove(&id);
                        return;
                    }
                    asked[i] = want;
                }
            }
        }
    }

    /// UDP: each client gets a socket to its backend, by which the replies come back to it.
    fn asked(&mut self, front: &Arc<Front>, sock: &UdpSocket) {
        let now = Instant::now();
        for _ in 0..TURN {
            let Ok((n, client)) = sock.recv_from(&mut self.buf) else { return };
            let known = self.clients.get(&(front.id, client)).copied();
            let kept = known.and_then(|id| self.flows.get_mut(&id)).filter(|f| now.duration_since(f.at) < FLOW_TTL && locked(&front.choice).backends.contains(&f.backend));
            if let Some(f) = kept {
                f.at = now;
                let _ = f.up.send(&self.buf[..n]);
                continue;
            }
            if let Some(id) = known {
                self.flows.remove(&id);
            }
            let made = locked(&front.choice).pick(client.ip(), None).and_then(|backend| {
                let up = UdpSocket::bind("0.0.0.0:0").ok()?;
                up.connect(backend).ok()?;
                up.set_nonblocking(true).ok()?;
                Some(Flow { front: Arc::downgrade(front), client, backend, up, at: now })
            });
            let id = self.r.id();
            let Some(f) = made.filter(|f| self.r.ask(libc::EPOLL_CTL_ADD, f.up.as_raw_fd(), token(id, FLOW), IN).is_ok()) else {
                self.clients.remove(&(front.id, client));
                continue;
            };
            let _ = f.up.send(&self.buf[..n]);
            if self.flows.is_empty() {
                self.sweep = now;
            }
            self.flows.insert(id, f);
            self.clients.insert((front.id, client), id);
        }
    }

    fn answered(&mut self, id: u64) {
        for _ in 0..TURN {
            let Some(f) = self.flows.get_mut(&id) else { return };
            match (f.up.recv(&mut self.buf), f.front.upgrade().as_deref()) {
                (Ok(n), Some(Front { sock: Sock::Udp(back), .. })) => {
                    f.at = Instant::now();
                    let _ = back.send_to(&self.buf[..n], f.client);
                }
                (Err(e), Some(_)) if matches!(e.kind(), WouldBlock | Interrupted) => return,
                // Nobody listens there, or the Service is gone.
                _ => {
                    if let Some(f) = self.flows.remove(&id) {
                        if let Some(front) = f.front.upgrade() {
                            self.clients.remove(&(front.id, f.client));
                        }
                    }
                    return;
                }
            }
        }
    }
}

/// Copies what there is, one way, as much as the other side takes. At the end of `from`, or when
/// `to` takes no more, `to` is told that nothing follows.
fn pump(mut from: &TcpStream, mut to: &TcpStream, way: &mut Way, buf: &mut [u8]) {
    for _ in 0..TURN {
        let fresh = way.left.is_empty();
        let n = if way.over {
            return;
        } else if fresh {
            match from.read(buf) {
                Ok(n) => n,
                Err(e) if e.kind() == Interrupted => continue,
                Err(e) if e.kind() == WouldBlock => return,
                Err(_) => 0,
            }
        } else {
            way.left.len()
        };
        let what = if fresh { &buf[..n] } else { &way.left[..] };
        let mut done = 0;
        while done < n {
            match to.write(&what[done..]) {
                Ok(k) => done += k,
                Err(e) if e.kind() == Interrupted => {}
                Err(e) if e.kind() == WouldBlock => {
                    way.left = what[done..].to_vec();
                    return;
                }
                Err(_) => break,
            }
        }
        way.left = Vec::new();
        if n == 0 || done < n {
            way.over = true;
            let _ = to.shutdown(Shutdown::Write);
            return;
        }
        // Less than there was room for: that was all.
        if fresh && n < buf.len() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn to(front: &Front, backends: &[SocketAddr]) -> SocketAddr {
        front.leads_to(backends, None);
        SocketAddr::from(([127, 0, 0, 1], front.port))
    }

    fn soon(s: TcpStream) -> TcpStream {
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s
    }

    fn all(mut s: &TcpStream) -> Vec<u8> {
        let mut b = Vec::new();
        s.read_to_end(&mut b).unwrap();
        b
    }

    /// A backend that says its name, once it is asked, and ends.
    fn named(name: &'static str) -> SocketAddr {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let at = l.local_addr().unwrap();
        std::thread::spawn(move || for c in l.incoming().flatten() {
            let _ = (&c).read(&mut [0; 1]);
            let _ = (&c).write_all(name.as_bytes());
        });
        at
    }

    /// Where nobody listens.
    fn nobody() -> SocketAddr {
        TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap()
    }

    fn ask(at: SocketAddr) -> String {
        let c = soon(TcpStream::connect(at).unwrap());
        (&c).write_all(b"?").unwrap();
        String::from_utf8(all(&c)).unwrap()
    }

    #[test]
    fn affinity_keeps_a_client_on_its_backend() {
        let mut c = Choice { backends: vec!["10.0.0.1:80".parse().unwrap(), "10.0.0.2:80".parse().unwrap()], affinity: Some(Duration::from_secs(60)), ..Default::default() };
        let (a, b) = (IpAddr::from([10, 90, 0, 5]), IpAddr::from([10, 90, 0, 6]));
        let first = c.pick(a, None);
        assert!((0..10).all(|_| c.pick(a, None) == first));
        assert_ne!(c.pick(b, None), first);
        // Its backend refused it: another, which is its own from there on.
        let second = c.pick(a, first);
        assert!(second != first && c.pick(a, None) == second);
        // One that is gone is nobody's.
        c.backends.retain(|b| Some(*b) == first);
        assert_eq!(c.pick(a, None), first);
        c.affinity = None;
        c.backends.push("10.0.0.3:80".parse().unwrap());
        assert_ne!(c.pick(a, None), c.pick(a, None));
    }

    /// The choices whose time is over do not pile up.
    #[test]
    fn affinity_forgets_who_does_not_come_back() {
        let mut c = Choice { backends: vec!["10.0.0.1:80".parse().unwrap()], affinity: Some(Duration::ZERO), ..Default::default() };
        for i in 0..10_000u32 {
            c.pick(IpAddr::from(i.to_be_bytes()), None);
        }
        assert!(c.sticky.capacity() < 100, "{}", c.sticky.capacity());
    }

    #[test]
    fn a_connection_carries_both_ways_and_passes_the_end_on() {
        let r = Relay::start().unwrap();
        let back = TcpListener::bind("127.0.0.1:0").unwrap();
        let front = r.open(false, 0).unwrap();
        let at = to(&front, &[back.local_addr().unwrap()]);
        // The backend answers only once the client's end has come through: all it got, twice.
        std::thread::spawn(move || {
            let (mut c, _) = back.accept().unwrap();
            let got = all(&c);
            c.write_all(&got).unwrap();
            c.write_all(&got).unwrap();
        });
        // More than the sockets hold, so that each side is kept waiting by the other.
        let sent: Vec<u8> = (0..(24 << 20) + 123).map(|i| (i * 31 % 251) as u8).collect();
        let mut c = soon(TcpStream::connect(at).unwrap());
        c.write_all(&sent).unwrap();
        c.shutdown(Shutdown::Write).unwrap();
        std::thread::sleep(Duration::from_millis(200));
        let got = all(&c);
        assert_eq!(got.len(), 2 * sent.len());
        assert!(got[..sent.len()] == sent[..] && got[sent.len()..] == sent[..]);
    }

    /// One that does not read holds up no other, nor does it keep the thread at work.
    #[test]
    fn one_that_does_not_read_holds_up_no_other() {
        let r = Relay::start().unwrap();
        let back = TcpListener::bind("127.0.0.1:0").unwrap();
        let (slow, quick) = (r.open(false, 0).unwrap(), r.open(false, 0).unwrap());
        let mut c = TcpStream::connect(to(&slow, &[back.local_addr().unwrap()])).unwrap();
        let (deaf, _) = back.accept().unwrap();
        c.set_nonblocking(true).unwrap();
        let block = vec![7u8; 1 << 20];
        let mut sent = 0;
        let mut quiet = Instant::now();
        while quiet.elapsed() < Duration::from_millis(100) {
            if let Ok(n) = c.write(&block) {
                sent += n;
                quiet = Instant::now();
            }
        }
        let at = to(&quick, &[named("quick")]);
        assert_eq!(ask(at), "quick");
        // The client is gone, what it said is not lost.
        drop(c);
        assert_eq!(all(&soon(deaf)).len(), sent);
        assert_eq!(ask(at), "quick");
    }

    #[test]
    fn a_backend_that_refuses_is_passed_over_and_without_any_the_client_is_told() {
        let r = Relay::start().unwrap();
        let front = r.open(false, 0).unwrap();
        let at = to(&front, &[nobody(), named("a"), nobody(), named("b")]);
        let mut got: Vec<String> = (0..8).map(|_| ask(at)).collect();
        got.sort();
        got.dedup();
        assert_eq!(got, ["a", "b"]);
        for none in [vec![], vec![nobody(), nobody()]] {
            to(&front, &none);
            let begun = Instant::now();
            assert!(all(&soon(TcpStream::connect(at).unwrap())).is_empty());
            assert!(begun.elapsed() < Duration::from_secs(1));
        }
    }

    /// A Service that goes: no new client, those there are go on.
    #[test]
    fn a_port_closed_leaves_its_connections() {
        let r = Relay::start().unwrap();
        let front = r.open(false, 0).unwrap();
        let at = to(&front, &[named("still")]);
        let c = soon(TcpStream::connect(at).unwrap());
        // Until it is the backend's.
        std::thread::sleep(Duration::from_millis(100));
        r.close(&front);
        let port = front.port;
        drop(front);
        std::thread::sleep(Duration::from_millis(100));
        assert!(TcpStream::connect(at).is_err());
        (&c).write_all(b"?").unwrap();
        assert_eq!(all(&c), b"still");
        r.open(false, port).unwrap();
    }

    #[test]
    fn udp_clients_get_their_own_replies() {
        let r = Relay::start().unwrap();
        // The backend answers each datagram with it and the port it came from: one per client.
        let answers = |tag: &'static str| {
            let back = UdpSocket::bind("127.0.0.1:0").unwrap();
            let at = back.local_addr().unwrap();
            std::thread::spawn(move || {
                let mut b = [0u8; 64];
                while let Ok((n, from)) = back.recv_from(&mut b) {
                    let _ = back.send_to(format!("{tag} {} {}", String::from_utf8_lossy(&b[..n]), from.port()).as_bytes(), from);
                }
            });
            at
        };
        let front = r.open(true, 0).unwrap();
        let at = to(&front, &[answers("a")]);
        let ask = |c: &UdpSocket, text: &str| {
            let mut b = [0u8; 64];
            c.send_to(text.as_bytes(), at).unwrap();
            let (n, from) = c.recv_from(&mut b).unwrap();
            assert_eq!(from, at);
            String::from_utf8_lossy(&b[..n]).into_owned()
        };
        let (c1, c2) = (UdpSocket::bind("127.0.0.1:0").unwrap(), UdpSocket::bind("127.0.0.1:0").unwrap());
        for c in [&c1, &c2] {
            c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        }
        let (a1, a2) = (ask(&c1, "one"), ask(&c2, "two"));
        assert!(a1.starts_with("a one ") && a2.starts_with("a two "));
        // Each client keeps its socket to the backend, and the two differ.
        assert_ne!(a1.split(' ').nth(2), a2.split(' ').nth(2));
        assert_eq!(ask(&c1, "one"), a1);
        assert_eq!(ask(&c2, "two"), a2);
        // Their backend gone, they are another's.
        front.leads_to(&[answers("b")], None);
        assert!(ask(&c1, "one").starts_with("b one "));
    }
}
