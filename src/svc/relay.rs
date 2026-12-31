//! The sockets of the Services' proxies, all waited for by one thread: a port that nobody asks
//! costs its socket, a connection its two, and neither a thread. What arrives goes through one
//! buffer, the same for all; what the other side does not take at once waits in a connection's own.
//! A connection that brings more than its turn carries goes to another thread, that ends with the
//! last it has: the others do not wait for it, and several of the kind have a processor each. There
//! it goes through a pipe, which the kernel fills and empties without a copy.
use std::collections::{HashMap, VecDeque};
use std::io::{self, ErrorKind::{Interrupted, WouldBlock}, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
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
    /// In order.
    backends: Arc<[SocketAddr]>,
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
        let its = self.affinity.filter(|_| refused.is_none()).and_then(|ttl| self.sticky.get(&client).filter(|(b, at)| now.duration_since(*at) < ttl && self.backends.binary_search(b).is_ok()));
        let b = its.map(|(b, _)| *b).unwrap_or_else(|| {
            let after = refused.and_then(|r| self.backends.binary_search(&r).ok());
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
    /// To these from here on, which are in order.
    pub fn leads_to(&self, backends: &Arc<[SocketAddr]>, affinity: Option<Duration>) {
        let mut c = locked(&self.choice);
        c.affinity = affinity;
        if affinity.is_none() {
            c.sticky = HashMap::new();
        }
        c.backends = backends.clone();
    }
}

/// What a client says to its backend, or the other way.
#[derive(Default)]
struct Way {
    /// Read, and not taken by the other side yet: here, or in a pipe.
    left: Vec<u8>,
    pipe: Option<Pipe>,
    /// Nothing more comes.
    over: bool,
}

impl Way {
    fn waits(&self) -> bool {
        !self.left.is_empty() || self.pipe.is_some()
    }
}

/// Its two ends, and how much is in it.
struct Pipe(OwnedFd, OwnedFd, usize);

impl Pipe {
    fn new() -> Option<Pipe> {
        let mut p = [0; 2];
        let made = unsafe { libc::pipe2(p.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) } == 0;
        made.then(|| unsafe { Pipe(OwnedFd::from_raw_fd(p[0]), OwnedFd::from_raw_fd(p[1]), 0) })
    }
}

fn splice(from: &impl AsRawFd, to: &impl AsRawFd, n: usize) -> io::Result<usize> {
    match unsafe { libc::splice(from.as_raw_fd(), std::ptr::null_mut(), to.as_raw_fd(), std::ptr::null_mut(), n, libc::SPLICE_F_MOVE | libc::SPLICE_F_NONBLOCK) } {
        n if n >= 0 => Ok(n as usize),
        _ => Err(io::Error::last_os_error()),
    }
}

enum Conn {
    /// A client whose backend has not answered yet, given up `until` then.
    Connecting { client: TcpStream, from: IpAddr, front: Weak<Front>, tried: usize, backend: SocketAddr, to: TcpStream, until: Instant },
    /// The client and its backend; what each says to the other; what epoll was asked of each.
    Open { ends: [TcpStream; 2], ways: [Way; 2], asked: [u32; 2] },
}

/// A UDP client, with a socket of its own to its backend; the address of this node it asked.
struct Flow {
    front: Weak<Front>,
    client: SocketAddr,
    here: Ipv4Addr,
    backend: SocketAddr,
    up: UdpSocket,
    at: Instant,
}

/// What a thread waits for.
struct Poll {
    fd: OwnedFd,
    /// The connections another thread gave it, that it has not seen yet.
    given: Mutex<Vec<(u64, Conn)>>,
    /// How many it has, these too.
    load: AtomicUsize,
}

impl Poll {
    fn new() -> io::Result<Arc<Poll>> {
        match unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) } {
            fd if fd >= 0 => Ok(Arc::new(Poll { fd: unsafe { OwnedFd::from_raw_fd(fd) }, given: Mutex::default(), load: AtomicUsize::new(0) })),
            _ => Err(io::Error::last_os_error()),
        }
    }

    fn ask(&self, op: i32, fd: RawFd, token: u64, events: u32) -> io::Result<()> {
        let mut e = libc::epoll_event { events, u64: token };
        match unsafe { libc::epoll_ctl(self.fd.as_raw_fd(), op, fd, &mut e) } {
            0 => Ok(()),
            _ => Err(io::Error::last_os_error()),
        }
    }
}

pub struct Relay {
    poll: Arc<Poll>,
    fronts: Mutex<HashMap<u64, Arc<Front>>>,
    ids: AtomicU64,
    /// Those of the threads for the connections that carry much.
    others: Mutex<Vec<Arc<Poll>>>,
}

/// In an event: the number of what it is about, and which of its sockets.
fn token(id: u64, side: usize) -> u64 {
    id << 2 | side as u64
}
const FRONT: usize = 2;
const FLOW: usize = 3;

impl Relay {
    pub fn start() -> io::Result<Arc<Relay>> {
        let r = Arc::new(Relay { poll: Poll::new()?, fronts: Mutex::default(), ids: AtomicU64::new(0), others: Mutex::default() });
        r.clone().thread(r.poll.clone())?;
        Ok(r)
    }

    fn thread(self: Arc<Self>, poll: Arc<Poll>) -> io::Result<()> {
        std::thread::Builder::new().name("services".into()).stack_size(128 << 10).spawn(move || {
            let mut w = Work { r: self, poll, conns: HashMap::new(), connecting: VecDeque::new(), flows: HashMap::new(), clients: HashMap::new(), sweep: Instant::now(), buf: vec![0; BUFFER], pipe: None };
            while catch_unwind(AssertUnwindSafe(|| w.serve())).is_err() {
                error!("services: a fault in kib stopped the proxies: they start over");
                std::thread::sleep(Duration::from_secs(1));
            }
        }).map(drop)
    }

    /// Listens on this port of the node, any that is free if 0, until `close`.
    pub fn open(&self, udp: bool, port: u16) -> io::Result<Arc<Front>> {
        let any = ("0.0.0.0", port);
        let (sock, at) = if udp {
            let u = UdpSocket::bind(any)?;
            u.set_nonblocking(true)?;
            let on: libc::c_int = 1;
            if unsafe { libc::setsockopt(u.as_raw_fd(), libc::IPPROTO_IP, libc::IP_PKTINFO, (&raw const on).cast(), size_of_val(&on) as u32) } != 0 {
                return Err(io::Error::last_os_error());
            }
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
        if let Err(e) = self.poll.ask(libc::EPOLL_CTL_ADD, front.fd(), token(front.id, FRONT), IN) {
            locked(&self.fronts).remove(&front.id);
            return Err(e);
        }
        Ok(front)
    }

    /// No new client from here on; the connections there are go on.
    pub fn close(&self, front: &Front) {
        let _ = self.poll.ask(libc::EPOLL_CTL_DEL, front.fd(), 0, 0);
        locked(&self.fronts).remove(&front.id);
    }

    fn id(&self) -> u64 {
        self.ids.fetch_add(1, SeqCst)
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

/// Room for one address of this node beside a datagram, aligned as the kernel wants it.
type Beside = [u64; 8];

/// A datagram, who sent it, and the address of this node it was sent to.
fn receive(sock: &UdpSocket, buf: &mut [u8]) -> io::Result<(usize, SocketAddr, Ipv4Addr)> {
    let (mut from, mut msg): (libc::sockaddr_in, libc::msghdr) = unsafe { std::mem::zeroed() };
    let (mut beside, mut data) = (Beside::default(), libc::iovec { iov_base: buf.as_mut_ptr().cast(), iov_len: buf.len() });
    (msg.msg_name, msg.msg_namelen) = ((&raw mut from).cast(), size_of_val(&from) as _);
    (msg.msg_iov, msg.msg_iovlen) = (&raw mut data, 1);
    (msg.msg_control, msg.msg_controllen) = (beside.as_mut_ptr().cast(), size_of_val(&beside) as _);
    let n = unsafe { libc::recvmsg(sock.as_raw_fd(), &mut msg, 0) };
    if n < 0 {
        return Err(io::Error::last_os_error());
    }
    let mut here = Ipv4Addr::UNSPECIFIED;
    let mut c = unsafe { libc::CMSG_FIRSTHDR(&msg) };
    while let Some(h) = unsafe { c.as_ref() } {
        if (h.cmsg_level, h.cmsg_type) == (libc::IPPROTO_IP, libc::IP_PKTINFO) {
            let i: libc::in_pktinfo = unsafe { std::ptr::read_unaligned(libc::CMSG_DATA(c).cast()) };
            here = u32::from_be(i.ipi_spec_dst.s_addr).into();
        }
        c = unsafe { libc::CMSG_NXTHDR(&msg, c) };
    }
    Ok((n as usize, (Ipv4Addr::from(u32::from_be(from.sin_addr.s_addr)), u16::from_be(from.sin_port)).into(), here))
}

/// Answers from the address that was asked. Left to the routes it could be another of this node's:
/// no answer to who asked, nor to the kernel, that gives a Service's address back to its answers.
fn answer(sock: &UdpSocket, data: &[u8], to: SocketAddr, here: Ipv4Addr) -> io::Result<()> {
    let SocketAddr::V4(to) = to else { return Err(io::ErrorKind::Unsupported.into()) };
    let (mut at, mut msg, mut i): (libc::sockaddr_in, libc::msghdr, libc::in_pktinfo) = unsafe { std::mem::zeroed() };
    (at.sin_family, at.sin_port, at.sin_addr.s_addr) = (libc::AF_INET as _, to.port().to_be(), u32::from(*to.ip()).to_be());
    i.ipi_spec_dst.s_addr = u32::from(here).to_be();
    let (mut beside, mut data) = (Beside::default(), libc::iovec { iov_base: data.as_ptr().cast_mut().cast(), iov_len: data.len() });
    (msg.msg_name, msg.msg_namelen) = ((&raw mut at).cast(), size_of_val(&at) as _);
    (msg.msg_iov, msg.msg_iovlen) = (&raw mut data, 1);
    (msg.msg_control, msg.msg_controllen) = (beside.as_mut_ptr().cast(), unsafe { libc::CMSG_SPACE(size_of_val(&i) as u32) } as _);
    unsafe {
        let c = libc::CMSG_FIRSTHDR(&msg);
        ((*c).cmsg_level, (*c).cmsg_type, (*c).cmsg_len) = (libc::IPPROTO_IP, libc::IP_PKTINFO, libc::CMSG_LEN(size_of_val(&i) as u32) as _);
        std::ptr::write_unaligned(libc::CMSG_DATA(c).cast(), i);
        if libc::sendmsg(sock.as_raw_fd(), &msg, libc::MSG_NOSIGNAL) < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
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

/// What a thread of the proxies works on.
struct Work {
    r: Arc<Relay>,
    poll: Arc<Poll>,
    conns: HashMap<u64, Conn>,
    /// Those that wait for their backend, the first to be given up first.
    connecting: VecDeque<(Instant, u64)>,
    flows: HashMap<u64, Flow>,
    /// The flow of each client of a port, at the address of this node it asked.
    clients: HashMap<(u64, SocketAddr, Ipv4Addr), u64>,
    sweep: Instant,
    buf: Vec<u8>,
    /// An empty one, for the next to need it.
    pipe: Option<Pipe>,
}

impl Work {
    fn serve(&mut self) {
        let mut events = [libc::epoll_event { events: 0, u64: 0 }; 64];
        loop {
            let sweep = (!self.flows.is_empty()).then_some(self.sweep + SWEEP);
            let next = self.connecting.front().map(|c| c.0).into_iter().chain(sweep).min();
            // Rounded up: a wait of less than a millisecond is one.
            let wait = next.map_or(-1, |t| t.saturating_duration_since(Instant::now()).as_micros().div_ceil(1000) as i32);
            let n = unsafe { libc::epoll_wait(self.poll.fd.as_raw_fd(), events.as_mut_ptr(), events.len() as i32, wait) };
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
            if self.conns.is_empty() && self.is_done() {
                return;
            }
        }
    }

    /// Whether this was a thread for connections that are all over.
    fn is_done(&mut self) -> bool {
        let mut others = locked(&self.r.others);
        let i = others.iter().position(|p| Arc::ptr_eq(p, &self.poll)).filter(|_| self.poll.load.load(SeqCst) == 0);
        i.map(|i| others.swap_remove(i)).is_some()
    }

    /// A connection goes to the least busy of the other threads, a new one while there are
    /// processors for more.
    fn hand_over(&mut self, id: u64) {
        let most = std::thread::available_parallelism().map_or(1, |n| n.get());
        let mut others = locked(&self.r.others);
        // One that has none is about to end, and takes this one instead: a new one would then be
        // given nothing, and wait for ever.
        if others.len() < most && others.iter().all(|p| p.load.load(SeqCst) > 0) {
            if let Ok(p) = Poll::new().and_then(|p| self.r.clone().thread(p.clone()).map(|()| p)) {
                others.push(p);
            }
        }
        let Some(p) = others.iter().min_by_key(|p| p.load.load(SeqCst)) else { return };
        let Some(c) = self.conns.remove(&id) else { return };
        let Conn::Open { ends, asked, .. } = &c else { return };
        let (fds, asked) = (ends.each_ref().map(|s| s.as_raw_fd()), *asked);
        self.poll.load.fetch_sub(1, SeqCst);
        p.load.fetch_add(1, SeqCst);
        // Locked until both are asked for: the other thread may be told of one before.
        let mut given = locked(&p.given);
        given.push((id, c));
        for i in [0, 1].into_iter().filter(|i| asked[*i] != 0) {
            let _ = self.poll.ask(libc::EPOLL_CTL_DEL, fds[i], 0, 0);
            let _ = p.ask(libc::EPOLL_CTL_ADD, fds[i], token(id, i), asked[i]);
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
                    if self.poll.ask(libc::EPOLL_CTL_ADD, to.as_raw_fd(), token(id, 1), OUT).is_ok() {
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
        if self.poll.ask(op, to.as_raw_fd(), token(id, 1), IN).and_then(|()| self.poll.ask(libc::EPOLL_CTL_ADD, client.as_raw_fd(), token(id, 0), IN)).is_ok() {
            self.conns.insert(id, Conn::Open { ends: [client, to], ways: Default::default(), asked: [IN; 2] });
            self.poll.load.fetch_add(1, SeqCst);
        }
    }

    fn over(&mut self, id: u64) {
        self.conns.remove(&id);
        self.poll.load.fetch_sub(1, SeqCst);
        if self.conns.is_empty() {
            self.conns = HashMap::new();
        }
    }

    /// One of a connection's sockets has something to read, takes more, or failed.
    fn moved(&mut self, id: u64, side: usize) {
        if !self.conns.contains_key(&id) {
            self.conns.extend(locked(&self.poll.given).drain(..));
        }
        let first = Arc::ptr_eq(&self.poll, &self.r.poll);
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
                let mut more = false;
                for (i, on) in [(1 - side, OUT), (side, IN)] {
                    if asked[side] & on != 0 {
                        more |= pump(&ends[i], &ends[1 - i], &mut ways[i], &mut self.buf, (!first).then_some(&mut self.pipe));
                    }
                }
                if ways[0].over && ways[1].over {
                    return self.over(id);
                }
                for i in [0, 1] {
                    let want = if ways[i].over || ways[i].waits() { 0 } else { IN } | if ways[1 - i].waits() { OUT } else { 0 };
                    // One of which nothing is awaited is not in the list: its end would be told without end.
                    let op = match (asked[i], want) {
                        (a, w) if a == w => continue,
                        (0, _) => libc::EPOLL_CTL_ADD,
                        (_, 0) => libc::EPOLL_CTL_DEL,
                        _ => libc::EPOLL_CTL_MOD,
                    };
                    if let Err(e) = self.poll.ask(op, ends[i].as_raw_fd(), token(id, i), want) {
                        debug!("services: a connection given up: {e}");
                        return self.over(id);
                    }
                    asked[i] = want;
                }
                if more && first {
                    self.hand_over(id);
                }
            }
        }
    }

    /// UDP: each client gets a socket to its backend, by which the replies come back to it.
    fn asked(&mut self, front: &Arc<Front>, sock: &UdpSocket) {
        let now = Instant::now();
        for _ in 0..TURN {
            let Ok((n, client, here)) = receive(sock, &mut self.buf) else { return };
            let known = self.clients.get(&(front.id, client, here)).copied();
            let kept = known.and_then(|id| self.flows.get_mut(&id)).filter(|f| now.duration_since(f.at) < FLOW_TTL && locked(&front.choice).backends.binary_search(&f.backend).is_ok());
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
                Some(Flow { front: Arc::downgrade(front), client, here, backend, up, at: now })
            });
            let id = self.r.id();
            let Some(f) = made.filter(|f| self.poll.ask(libc::EPOLL_CTL_ADD, f.up.as_raw_fd(), token(id, FLOW), IN).is_ok()) else {
                self.clients.remove(&(front.id, client, here));
                continue;
            };
            let _ = f.up.send(&self.buf[..n]);
            if self.flows.is_empty() {
                self.sweep = now;
            }
            self.flows.insert(id, f);
            self.clients.insert((front.id, client, here), id);
        }
    }

    fn answered(&mut self, id: u64) {
        for _ in 0..TURN {
            let Some(f) = self.flows.get_mut(&id) else { return };
            match (f.up.recv(&mut self.buf), f.front.upgrade().as_deref()) {
                (Ok(n), Some(Front { sock: Sock::Udp(back), .. })) => {
                    f.at = Instant::now();
                    let _ = answer(back, &self.buf[..n], f.client, f.here);
                }
                (Err(e), Some(_)) if matches!(e.kind(), WouldBlock | Interrupted) => return,
                // Nobody listens there, or the Service is gone.
                _ => {
                    if let Some(f) = self.flows.remove(&id) {
                        if let Some(front) = f.front.upgrade() {
                            self.clients.remove(&(front.id, f.client, f.here));
                        }
                    }
                    return;
                }
            }
        }
    }
}

/// Carries what there is, one way, as much as the other side takes: by a pipe, the spare one if it
/// is free, or else by `buf`. At the end of `from`, or when `to` takes no more, `to` is told that
/// nothing follows. Whether its turn was not enough.
fn pump(from: &TcpStream, to: &TcpStream, way: &mut Way, buf: &mut [u8], mut pipe: Option<&mut Option<Pipe>>) -> bool {
    for _ in 0..TURN {
        match step(from, to, way, buf, pipe.as_deref_mut()) {
            Ok(true) => {}
            Ok(false) => return false,
            Err(e) if e.kind() == Interrupted => {}
            Err(e) if e.kind() == WouldBlock => return false,
            Err(_) => {
                *way = Way { over: true, ..Way::default() };
                let _ = to.shutdown(Shutdown::Write);
                return false;
            }
        }
    }
    true
}

/// What waits goes, or else some more comes and goes: whether there may be more.
fn step(from: &TcpStream, mut to: &TcpStream, way: &mut Way, buf: &mut [u8], mut spare: Option<&mut Option<Pipe>>) -> io::Result<bool> {
    if way.over {
        return Ok(false);
    }
    let mut came = Ok(BUFFER);
    if !way.waits() {
        let Some(mut p) = spare.as_mut().and_then(|s| s.take().or_else(Pipe::new)) else {
            return copy(from, to, way, buf);
        };
        came = splice(from, &p.1, 1 << 20);
        p.2 = *came.as_ref().unwrap_or(&0);
        way.pipe = Some(p);
    }
    while !way.left.is_empty() {
        let n = to.write(&way.left)?;
        way.left.drain(..n);
    }
    way.left = Vec::new();
    if let (Some(p), Some(spare)) = (&mut way.pipe, spare) {
        while p.2 > 0 {
            p.2 -= splice(&p.0, to, p.2)?;
        }
        *spare = way.pipe.take();
    }
    match came? {
        0 => Err(io::ErrorKind::UnexpectedEof.into()),
        n => Ok(n >= BUFFER / 4),
    }
}

fn copy(mut from: &TcpStream, mut to: &TcpStream, way: &mut Way, buf: &mut [u8]) -> io::Result<bool> {
    let n = from.read(buf)?;
    if n == 0 {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    let mut done = 0;
    while done < n {
        match to.write(&buf[done..n]) {
            Ok(k) => done += k,
            Err(e) if e.kind() == Interrupted => {}
            Err(e) => {
                way.left = buf[done..n].to_vec();
                return Err(e);
            }
        }
    }
    // Less than there was room for: that was all.
    Ok(n == buf.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn to(front: &Front, backends: &[SocketAddr]) -> SocketAddr {
        let mut l = backends.to_vec();
        l.sort();
        front.leads_to(&l.into(), None);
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
        let mut c = Choice { backends: ["10.0.0.1:80", "10.0.0.2:80"].map(|b| b.parse().unwrap()).into(), affinity: Some(Duration::from_secs(60)), ..Default::default() };
        let (a, b) = (IpAddr::from([10, 90, 0, 5]), IpAddr::from([10, 90, 0, 6]));
        let first = c.pick(a, None);
        assert!((0..10).all(|_| c.pick(a, None) == first));
        assert_ne!(c.pick(b, None), first);
        // Its backend refused it: another, which is its own from there on.
        let second = c.pick(a, first);
        assert!(second != first && c.pick(a, None) == second);
        // One that is gone is nobody's.
        c.backends = [first.unwrap()].into();
        assert_eq!(c.pick(a, None), first);
        c.affinity = None;
        c.backends = [first.unwrap(), "10.0.0.3:80".parse().unwrap()].into();
        assert_ne!(c.pick(a, None), c.pick(a, None));
    }

    /// The choices whose time is over do not pile up.
    #[test]
    fn affinity_forgets_who_does_not_come_back() {
        let mut c = Choice { backends: ["10.0.0.1:80".parse().unwrap()].into(), affinity: Some(Duration::ZERO), ..Default::default() };
        for i in 0..10_000u32 {
            c.pick(IpAddr::from(i.to_be_bytes()), None);
        }
        assert!(c.sticky.capacity() < 100, "{}", c.sticky.capacity());
    }

    /// Several at once that carry much: each to a thread of its own, which ends with it.
    #[test]
    fn a_connection_carries_both_ways_and_passes_the_end_on() {
        let r = Relay::start().unwrap();
        let back = TcpListener::bind("127.0.0.1:0").unwrap();
        let front = r.open(false, 0).unwrap();
        let at = to(&front, &[back.local_addr().unwrap()]);
        // The backend answers only once the client's end has come through: all it got, twice.
        std::thread::spawn(move || for mut c in back.incoming().flatten() {
            std::thread::spawn(move || {
                let got = all(&c);
                c.write_all(&got).unwrap();
                c.write_all(&got).unwrap();
            });
        });
        let clients: Vec<_> = (0..4usize).map(|k| std::thread::spawn(move || {
            // More than the sockets hold, so that each side is kept waiting by the other.
            let sent: Vec<u8> = (0..(24 << 20) + 123).map(|i| ((i + k) * 31 % 251) as u8).collect();
            let mut c = soon(TcpStream::connect(at).unwrap());
            c.write_all(&sent).unwrap();
            c.shutdown(Shutdown::Write).unwrap();
            std::thread::sleep(Duration::from_millis(200));
            let got = all(&c);
            assert_eq!(got.len(), 2 * sent.len());
            assert!(got[..sent.len()] == sent[..] && got[sent.len()..] == sent[..]);
        })).collect();
        clients.into_iter().for_each(|c| c.join().unwrap());
        assert!(alone(&r));
    }

    /// Whether its other threads end, and its own has no connection any more.
    fn alone(r: &Relay) -> bool {
        (0..500).any(|_| {
            std::thread::sleep(Duration::from_millis(10));
            locked(&r.others).is_empty() && r.poll.load.load(SeqCst) == 0
        })
    }

    /// One comes while a thread has just carried its last: that one takes it, and none is left
    /// that waits for ever.
    #[test]
    fn a_thread_about_to_end_takes_the_next() {
        let r = Relay::start().unwrap();
        let idle = Poll::new().unwrap();
        r.clone().thread(idle.clone()).unwrap();
        locked(&r.others).push(idle);
        let back = TcpListener::bind("127.0.0.1:0").unwrap();
        let front = r.open(false, 0).unwrap();
        let at = to(&front, &[back.local_addr().unwrap()]);
        std::thread::spawn(move || for c in back.incoming().flatten() {
            all(&c);
        });
        // One whose reader keeps up may stay where it is: until one was handed over.
        let ended = (0..100).any(|_| {
            let mut c = soon(TcpStream::connect(at).unwrap());
            c.write_all(&vec![7; 8 << 20]).unwrap();
            c.shutdown(Shutdown::Write).unwrap();
            all(&c);
            std::thread::sleep(Duration::from_millis(20));
            locked(&r.others).is_empty()
        });
        assert!(ended && alone(&r));
    }

    /// A thread that was given a connection serves it, whatever it was at.
    #[test]
    fn a_connection_handed_over_goes_on() {
        let r = Relay::start().unwrap();
        let front = r.open(false, 0).unwrap();
        // A backend that answers with as many bytes as it is asked, of 64 KiB each time.
        let back = TcpListener::bind("127.0.0.1:0").unwrap();
        let at = to(&front, &[back.local_addr().unwrap()]);
        std::thread::spawn(move || {
            let (mut c, _) = back.accept().unwrap();
            let mut n = [0u8; 2];
            while c.read_exact(&mut n).is_ok() {
                c.write_all(&vec![n[0]; usize::from(n[1]) << 16]).unwrap();
            }
        });
        let mut c = soon(TcpStream::connect(at).unwrap());
        for (n, blocks) in [(1u8, 1u8), (2, 200), (3, 1), (4, 255), (5, 0), (6, 2)] {
            c.write_all(&[n, blocks]).unwrap();
            let mut got = vec![0; usize::from(blocks) << 16];
            c.read_exact(&mut got).unwrap();
            assert!(got.iter().all(|b| *b == n), "{n}");
        }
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
        // Asked at another address of the node: the answer comes from that one, or the client,
        // which takes answers of whom it asked alone, has none.
        let c3 = UdpSocket::bind("0.0.0.0:0").unwrap();
        c3.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        for here in ["127.0.0.7", "127.0.0.8"] {
            c3.connect((here, front.port)).unwrap();
            c3.send(b"three").unwrap();
            let mut b = [0u8; 64];
            let n = c3.recv(&mut b).unwrap();
            assert!(b[..n].starts_with(b"a three "), "{here}");
        }
        // Their backend gone, they are another's.
        front.leads_to(&[answers("b")].into(), None);
        assert!(ask(&c1, "one").starts_with("b one "));
    }
}
