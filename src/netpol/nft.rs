//! The rules in the kernel: nftables, spoken to directly (netlink), with no `nft` to install.
//! `nft list table ip kib` and `nft list table netdev kib` show them where that is.
//!
//! Pods of a node reach each other on the bus their macvlans share, without going through the
//! node's network stack, where connections are followed and forwarded packets filtered. But the
//! kernel hands each such frame to the bus's device first, in the node's own namespace: a hook
//! there (table `netdev kib`) sends those from and to the pods that policies select to the node
//! instead, by their destination MAC address. The rest is done once, in the node (table `ip kib`):
//! what leaves a pod, then what enters one, each by a map from the pod's address to its chain.
//! No pod can take that away, whatever its capabilities, and those that no policy selects go on
//! talking to each other directly.
//!
//! Broadcasts are given to every pod of the bus without that hook: a selected pod gets a small
//! table of its own, in its namespace, that refuses them.
//!
//! Services: a policy tells pods by their addresses, which kib's proxy (svc.rs) replaces with the
//! node's. So with policies the kernel sends the connections to a Service's backends itself, for
//! pods and for clients outside; the proxy keeps those of the node's own processes.
use super::rules::{End, Line, Model, On, TCP};
use crate::link::put;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

const TABLE: &str = "kib";
/// In a packet's mark, on the bus: it comes from the node. In a connection's: a Service's, that
/// the kernel took to a backend.
pub const MARK: u32 = 0x0400_0000;

const INET: u8 = 1;
const IPV4: u8 = 2;
const NETDEV: u8 = 5;

// linux/netfilter/nf_tables.h
const NEWTABLE: u16 = 0;
const GETTABLE: u16 = 1;
const DELTABLE: u16 = 2;
const NEWCHAIN: u16 = 3;
const DELCHAIN: u16 = 5;
const NEWRULE: u16 = 6;
const NEWSET: u16 = 9;
const DELSET: u16 = 11;
const NEWSETELEM: u16 = 12;
const DELSETELEM: u16 = 14;
const NESTED: u16 = 1 << 15;
const VERDICT: u32 = 0xffff_ff00;
const ACCEPT: i32 = 1;
const DROP: i32 = 0;
const JUMP: i32 = -3;
const GOTO: i32 = -4;
const EQ: u32 = 0;
const NE: u32 = 1;
const LTE: u32 = 3;
const GTE: u32 = 5;

const PREROUTING: u32 = 0;
const INPUT: u32 = 1;
const FORWARD: u32 = 2;
const OUTPUT: u32 = 3;
const POSTROUTING: u32 = 4;

/// The types of a set's keys, as `nft` numbers them to show them.
const T_ADDR: u32 = 7;
const T_ETHER: u32 = 9;
const T_PROTO: u32 = 12;
const T_PORT: u32 = 13;
const T_NUMBER: u32 = 4;

fn number(b: &mut Vec<u8>, attribute: u16, n: u32) {
    put(b, attribute, |b| b.extend_from_slice(&n.to_be_bytes()));
}

fn text(b: &mut Vec<u8>, attribute: u16, t: &str) {
    put(b, attribute, |b| {
        b.extend_from_slice(t.as_bytes());
        b.push(0);
    });
}

fn nest(b: &mut Vec<u8>, attribute: u16, value: impl FnOnce(&mut Vec<u8>)) {
    put(b, attribute | NESTED, value);
}

fn verdict(b: &mut Vec<u8>, attribute: u16, code: i32, chain: Option<&str>) {
    nest(b, attribute, |b| nest(b, 2, |b| {
        number(b, 1, code as u32);
        if let Some(c) = chain {
            text(b, 2, c);
        }
    }));
}

/// A rule, as the kernel's list of expressions. Registers are the 4-byte ones, from 0.
#[derive(Default)]
struct Rule(Vec<u8>);

impl Rule {
    fn expr(mut self, name: &str, data: impl FnOnce(&mut Vec<u8>)) -> Rule {
        nest(&mut self.0, 1, |b| {
            text(b, 1, name);
            nest(b, 2, data);
        });
        self
    }

    fn cmp(self, reg: u32, op: u32, value: &[u8]) -> Rule {
        self.expr("cmp", |b| {
            number(b, 1, 8 + reg);
            number(b, 2, op);
            nest(b, 3, |b| put(b, 1, |b| b.extend_from_slice(value)));
        })
    }

    fn meta(self, key: u32, reg: u32) -> Rule {
        self.expr("meta", |b| {
            number(b, 2, key);
            number(b, 1, 8 + reg);
        })
    }

    /// Bytes of the packet: `base` 0 its link header, 1 its network's, 2 its transport's.
    fn load(self, base: u32, offset: u32, len: u32, reg: u32) -> Rule {
        self.expr("payload", |b| {
            number(b, 1, 8 + reg);
            number(b, 2, base);
            number(b, 3, offset);
            number(b, 4, len);
        })
    }

    fn source(self, reg: u32) -> Rule {
        self.load(1, 12, 4, reg)
    }

    fn dest(self, reg: u32) -> Rule {
        self.load(1, 16, 4, reg)
    }

    /// The protocol, and the destination port in the next register.
    fn port(self, reg: u32) -> Rule {
        self.meta(16, reg).load(2, 2, 2, reg + 1)
    }

    fn interface(self, incoming: bool, op: u32, name: &str) -> Rule {
        let mut n = [0u8; 16];
        n[..name.len()].copy_from_slice(name.as_bytes());
        self.meta(if incoming { 6 } else { 7 }, 0).cmp(0, op, &n)
    }

    fn protocol_is(self, op: u32, ethertype: u16) -> Rule {
        self.meta(1, 0).cmp(0, op, &ethertype.to_be_bytes())
    }

    fn within(self, reg: u32, (a, b): (u32, u32)) -> Rule {
        self.cmp(reg, GTE, &a.to_be_bytes()).cmp(reg, LTE, &b.to_be_bytes())
    }

    fn bits(self, reg: u32, mask: u32, xor: u32) -> Rule {
        self.expr("bitwise", |b| {
            number(b, 1, 8 + reg);
            number(b, 2, 8 + reg);
            number(b, 3, 4);
            nest(b, 4, |b| put(b, 1, |b| b.extend_from_slice(&mask.to_ne_bytes())));
            nest(b, 5, |b| put(b, 1, |b| b.extend_from_slice(&xor.to_ne_bytes())));
        })
    }

    fn ct(self, key: u32, reg: u32) -> Rule {
        self.expr("ct", |b| {
            number(b, 2, key);
            number(b, 1, 8 + reg);
        })
    }

    /// A connection already let through, and what belongs to one (an ICMP error).
    fn known(self) -> Rule {
        self.ct(0, 0).bits(0, 2 | 4, 0).cmp(0, NE, &0u32.to_ne_bytes()).end(ACCEPT, None)
    }

    /// The connection is a Service's that the kernel took to a backend.
    fn of_service(self) -> Rule {
        self.ct(3, 0).bits(0, MARK, 0).cmp(0, NE, &0u32.to_ne_bytes())
    }

    fn lookup(self, set: &str, reg: u32, into: Option<u32>, absent: bool) -> Rule {
        self.expr("lookup", |b| {
            text(b, 1, set);
            number(b, 2, 8 + reg);
            if let Some(r) = into {
                number(b, 3, r);
            }
            if absent {
                number(b, 5, 1);
            }
        })
    }

    fn among(self, set: &str, reg: u32) -> Rule {
        self.lookup(set, reg, None, false)
    }

    /// Goes where a map says for the key, if it does.
    fn follow(self, map: &str, reg: u32) -> Rule {
        self.lookup(map, reg, Some(0), false)
    }

    fn value(self, reg: u32, v: &[u8]) -> Rule {
        self.expr("immediate", |b| {
            number(b, 1, 8 + reg);
            nest(b, 2, |b| put(b, 1, |b| b.extend_from_slice(v)));
        })
    }

    fn end(self, code: i32, chain: Option<&str>) -> Rule {
        self.expr("immediate", |b| {
            number(b, 1, 0);
            verdict(b, 2, code, chain);
        })
    }

    /// To the address in `reg` and the port in the next, the connection marked.
    fn dnat(self, reg: u32) -> Rule {
        self.ct(3, 8).bits(8, !MARK, MARK).expr("ct", |b| {
            number(b, 2, 3);
            number(b, 4, 8 + 8);
        }).expr("nat", |b| {
            number(b, 1, 1);
            number(b, 2, IPV4 as u32);
            number(b, 3, 8 + reg);
            number(b, 5, 8 + reg + 1);
        })
    }

    fn dynset(self, map: &str, op: u32, key: u32, data: u32, seconds: u32) -> Rule {
        self.expr("dynset", |b| {
            text(b, 1, map);
            number(b, 3, op);
            number(b, 4, 8 + key);
            number(b, 5, 8 + data);
            if seconds > 0 {
                put(b, 6, |b| b.extend_from_slice(&(u64::from(seconds) * 1000).to_be_bytes()));
            }
        })
    }
}

/// An element of a set, or of a map with what it leads to.
enum Data<'a> {
    None,
    Value(Vec<u8>),
    Goto(&'a str),
}

/// What a set's keys are, for the kernel their size.
struct Kind {
    types: &'static [u32],
    len: u32,
    flags: u32,
    /// Of a map: `VERDICT`, or the size of its values.
    data: Option<u32>,
}

const INTERVAL: u32 = 4;
const MAP: u32 = 8;
const TIMEOUT: u32 = 16;
const EVAL: u32 = 32;

const ADDRESSES: Kind = Kind { types: &[T_ADDR], len: 4, flags: 0, data: None };
const RANGES: Kind = Kind { types: &[T_ADDR], len: 4, flags: INTERVAL, data: None };
const PAIRS: Kind = Kind { types: &[T_ADDR, T_ADDR], len: 8, flags: 0, data: None };
const ENDPOINTS: Kind = Kind { types: &[T_ADDR, T_PROTO, T_PORT], len: 12, flags: 0, data: None };
const PORTS: Kind = Kind { types: &[T_PROTO, T_PORT], len: 8, flags: 0, data: None };
const TO_CHAINS: Kind = Kind { types: &[T_ADDR], len: 4, flags: MAP, data: Some(VERDICT) };
const VIPS: Kind = Kind { types: &[T_ADDR, T_PROTO, T_PORT], len: 12, flags: MAP, data: Some(VERDICT) };
const NODE_PORTS: Kind = Kind { types: &[T_PROTO, T_PORT], len: 8, flags: MAP, data: Some(VERDICT) };
const BACKENDS: Kind = Kind { types: &[T_NUMBER], len: 4, flags: MAP, data: Some(8) };
const AFFINE: Kind = Kind { types: &[T_ADDR, T_NUMBER], len: 8, flags: MAP | TIMEOUT | EVAL, data: Some(8) };
const VALID: Kind = Kind { types: &[T_NUMBER, T_ADDR, T_PORT], len: 12, flags: 0, data: None };
const MACS: Kind = Kind { types: &[T_ETHER], len: 6, flags: 0, data: None };
const MAC_PAIRS: Kind = Kind { types: &[T_ETHER, T_ADDR], len: 12, flags: 0, data: None };

/// Several changes made at once, or none of them.
struct Batch {
    table: &'static str,
    /// Tables no packet goes through.
    asleep: bool,
    b: Vec<u8>,
    seq: u32,
    /// Where the last message starts.
    last: usize,
}

impl Batch {
    fn new(table: &'static str) -> Batch {
        let mut b = Batch { table, asleep: false, b: Vec::new(), seq: 0, last: 0 };
        b.message(0x10, 0, 0, 10, |_| {});
        b
    }

    fn message(&mut self, kind: u16, flags: i32, family: u8, res: u16, body: impl FnOnce(&mut Vec<u8>)) {
        self.last = self.b.len();
        self.seq += 1;
        self.b.extend_from_slice(&[0; 4]);
        self.b.extend_from_slice(&kind.to_ne_bytes());
        self.b.extend_from_slice(&((libc::NLM_F_REQUEST | flags) as u16).to_ne_bytes());
        self.b.extend_from_slice(&self.seq.to_ne_bytes());
        self.b.extend_from_slice(&[0, 0, 0, 0, family, 0]);
        self.b.extend_from_slice(&res.to_be_bytes());
        body(&mut self.b);
        let len = ((self.b.len() - self.last) as u32).to_ne_bytes();
        self.b[self.last..self.last + 4].copy_from_slice(&len);
    }

    fn nft(&mut self, what: u16, flags: i32, family: u8, body: impl FnOnce(&mut Vec<u8>)) {
        let table = self.table;
        self.message(10 << 8 | what, flags, family, 0, |b| {
            text(b, 1, table);
            body(b);
        });
    }

    /// The table made anew, whether it was there or not.
    fn table(&mut self, family: u8) {
        let flags = u32::from(self.asleep);
        self.no_table(family);
        self.nft(NEWTABLE, libc::NLM_F_CREATE, family, |b| number(b, 2, flags));
    }

    fn no_table(&mut self, family: u8) {
        self.nft(NEWTABLE, libc::NLM_F_CREATE, family, |_| {});
        self.nft(DELTABLE, 0, family, |_| {});
    }

    fn chain(&mut self, family: u8, name: &str, rules: Vec<Rule>) {
        self.nft(NEWCHAIN, libc::NLM_F_CREATE, family, |b| text(b, 3, name));
        self.rules(family, name, rules);
    }

    fn base(&mut self, family: u8, name: &str, kind: &str, hook: (u32, i32, Option<&str>), rules: Vec<Rule>) {
        self.nft(NEWCHAIN, libc::NLM_F_CREATE, family, |b| {
            text(b, 3, name);
            nest(b, 4, |b| {
                number(b, 1, hook.0);
                number(b, 2, hook.1 as u32);
                if let Some(dev) = hook.2 {
                    text(b, 3, dev);
                }
            });
            number(b, 5, ACCEPT as u32);
            text(b, 7, kind);
        });
        self.rules(family, name, rules);
    }

    fn rules(&mut self, family: u8, chain: &str, rules: Vec<Rule>) {
        for r in rules {
            self.nft(NEWRULE, libc::NLM_F_CREATE | libc::NLM_F_APPEND, family, |b| {
                text(b, 2, chain);
                nest(b, 4, |b| b.extend_from_slice(&r.0));
            });
        }
    }

    fn no_chain(&mut self, name: &str) {
        self.nft(DELCHAIN, 0, IPV4, |b| text(b, 3, name));
    }

    fn set(&mut self, family: u8, name: &str, k: &Kind) {
        let id = self.seq;
        self.nft(NEWSET, libc::NLM_F_CREATE, family, |b| {
            text(b, 2, name);
            number(b, 3, k.flags);
            number(b, 4, k.types.iter().fold(0, |t, x| t << 6 | x));
            number(b, 5, k.len);
            if let Some(d) = k.data {
                number(b, 6, if d == VERDICT { VERDICT } else { T_ADDR << 6 | T_PORT });
                number(b, 7, if d == VERDICT { 0 } else { d });
            }
            if k.flags & EVAL != 0 {
                nest(b, 9, |b| number(b, 1, 65535));
            }
            number(b, 10, id);
        });
    }

    fn no_set(&mut self, name: &str) {
        self.nft(DELSET, 0, IPV4, |b| text(b, 2, name));
    }

    /// Elements added or taken off, a few hundred a message (an attribute holds 64 KiB).
    fn elements<'a>(&mut self, add: bool, family: u8, set: &str, elements: impl Iterator<Item = (Vec<u8>, Data<'a>)>) {
        let mut elements = elements.peekable();
        while elements.peek().is_some() {
            let (what, flags) = if add { (NEWSETELEM, libc::NLM_F_CREATE) } else { (DELSETELEM, 0) };
            self.nft(what, flags, family, |b| {
                text(b, 2, set);
                nest(b, 3, |b| for (key, data) in elements.by_ref().take(400) {
                    nest(b, 1, |b| {
                        nest(b, 1, |b| put(b, 1, |b| b.extend_from_slice(&key)));
                        match data {
                            Data::Value(v) if add => nest(b, 2, |b| put(b, 1, |b| b.extend_from_slice(&v))),
                            Data::Goto(c) if add => verdict(b, 2, GOTO, Some(c)),
                            _ => {}
                        }
                    });
                });
            });
        }
    }

    /// The ranges of a set: each its first address, then the one after its last.
    fn ranges(&mut self, set: &str, ranges: &[(u32, u32)]) {
        for part in ranges.chunks(200) {
            self.nft(NEWSETELEM, libc::NLM_F_CREATE, IPV4, |b| {
                text(b, 2, set);
                nest(b, 3, |b| for (first, last) in part {
                    nest(b, 1, |b| nest(b, 1, |b| put(b, 1, |b| b.extend_from_slice(&first.to_be_bytes()))));
                    if let Some(end) = last.checked_add(1) {
                        nest(b, 1, |b| {
                            nest(b, 1, |b| put(b, 1, |b| b.extend_from_slice(&end.to_be_bytes())));
                            number(b, 3, 1);
                        });
                    }
                });
            });
        }
    }

    /// Done by the kernel, in the network namespace the thread is in.
    fn send(mut self) -> Result<(), String> {
        // Nothing to change: a kernel before 6.10 would not answer a batch without a message.
        if self.last == 0 {
            return Ok(());
        }
        let at = self.last + 6;
        let flags = u16::from_ne_bytes([self.b[at], self.b[at + 1]]) | libc::NLM_F_ACK as u16;
        self.b[at..at + 2].copy_from_slice(&flags.to_ne_bytes());
        let last = self.seq;
        self.message(0x11, 0, 0, 10, |_| {});
        let s = Socket::open()?;
        s.room(self.b.len());
        s.send(&self.b)?;
        // Each message that failed is answered, then the last one, whatever became of it; a batch
        // that could not be committed is answered as a whole.
        let mut wrong = None;
        loop {
            let mut done = false;
            s.receive(|kind, seq, body| {
                if kind == libc::NLMSG_ERROR as u16 {
                    let code = body.get(..4).and_then(|c| c.try_into().ok()).map_or(-1, i32::from_ne_bytes);
                    if code != 0 {
                        wrong.get_or_insert((seq, code));
                    }
                    done |= seq == last || seq <= 1;
                }
            })?;
            if done {
                break;
            }
        }
        match wrong {
            None => Ok(()),
            Some((seq, code)) => Err(format!("nftables: {} (message {seq} of {last}{})", io::Error::from_raw_os_error(-code), self.about(seq))),
        }
    }

    /// What a message of the batch was for, for a log.
    fn about(&self, seq: u32) -> String {
        let mut at = 0;
        while let Some(h) = self.b.get(at..at + 16) {
            let (len, kind, s) = (u32::from_ne_bytes([h[0], h[1], h[2], h[3]]) as usize, u16::from_ne_bytes([h[4], h[5]]), u32::from_ne_bytes([h[8], h[9], h[10], h[11]]));
            if s == seq {
                let words: Vec<String> = self.b[at + 20..at + len].split(|b| !b.is_ascii_graphic()).filter(|w| w.len() > 2).take(6).map(|w| String::from_utf8_lossy(w).into_owned()).collect();
                return format!(", kind {}: {}", kind & 0xff, words.join(" "));
            }
            at += len.max(16);
        }
        String::new()
    }
}

/// A netlink socket to the kernel's netfilter.
struct Socket(OwnedFd);

impl Socket {
    fn open() -> Result<Socket, String> {
        let fd = unsafe { libc::socket(libc::AF_NETLINK, libc::SOCK_RAW | libc::SOCK_CLOEXEC, libc::NETLINK_NETFILTER) };
        if fd < 0 {
            return Err(format!("nftables: {}", io::Error::last_os_error()));
        }
        let s = Socket(unsafe { OwnedFd::from_raw_fd(fd) });
        // The kernel answers at once; were it not to, nobody waits for ever.
        let t = libc::timeval { tv_sec: 10, tv_usec: 0 };
        s.option(libc::SO_RCVTIMEO, &t);
        Ok(s)
    }

    fn option<T>(&self, name: i32, v: &T) -> bool {
        unsafe { libc::setsockopt(self.0.as_raw_fd(), libc::SOL_SOCKET, name, (v as *const T).cast(), std::mem::size_of::<T>() as u32) == 0 }
    }

    /// For a batch of that size, and for as many answers.
    fn room(&self, len: usize) {
        let n = (len + (64 << 10)) as i32;
        for (force, plain) in [(libc::SO_SNDBUFFORCE, libc::SO_SNDBUF), (libc::SO_RCVBUFFORCE, libc::SO_RCVBUF)] {
            if !self.option(force, &n) {
                self.option(plain, &n);
            }
        }
    }

    fn send(&self, b: &[u8]) -> Result<(), String> {
        let n = unsafe { libc::send(self.0.as_raw_fd(), b.as_ptr().cast(), b.len(), 0) };
        if n < 0 { Err(format!("nftables: {}", io::Error::last_os_error())) } else { Ok(()) }
    }

    /// The messages of one answer: their kind, their number, and what follows their header.
    fn receive(&self, mut each: impl FnMut(u16, u32, &[u8])) -> Result<(), String> {
        let mut b = vec![0u8; 32 << 10];
        let n = loop {
            let n = unsafe { libc::recv(self.0.as_raw_fd(), b.as_mut_ptr().cast(), b.len(), 0) };
            if n >= 0 {
                break n as usize;
            }
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                return Err(format!("nftables: no answer: {e}"));
            }
        };
        let mut at = 0;
        while at + 16 <= n {
            let len = u32::from_ne_bytes(b[at..at + 4].try_into().unwrap_or_default()) as usize;
            if len < 16 || at + len > n {
                break;
            }
            each(u16::from_ne_bytes([b[at + 4], b[at + 5]]), u32::from_ne_bytes(b[at + 8..at + 12].try_into().unwrap_or_default()), &b[at + 16..at + len]);
            at += len.next_multiple_of(4);
        }
        Ok(())
    }
}

/// Where the rules are: the node's end of the pods' network.
#[derive(Debug, Clone)]
pub struct Place {
    pub bridge: &'static str,
    pub mac: [u8; 6],
    /// The device the pods' macvlans, and the node's own, share.
    pub bus: &'static str,
    /// The addresses of this node's pods, and of every node's.
    pub here: (u32, u32),
    pub cluster: (u32, u32),
}

/// A port of a Service, and the pods (or nodes) behind it.
#[derive(Debug, Clone, PartialEq)]
pub struct Service {
    /// Its namespace, name and port, by which a client that keeps its backend is known.
    pub id: String,
    pub address: Option<u32>,
    pub port: u16,
    pub proto: u8,
    pub node_port: Option<u16>,
    pub backends: Vec<(u32, u16)>,
    /// For how many seconds a client keeps its backend.
    pub affinity: Option<u32>,
}

/// All that the node is to hold.
#[derive(Default)]
pub struct Wish {
    pub model: Model,
    pub services: Vec<Service>,
    /// The ports of kib's own proxies that the kernel stands in for: nobody but the node asks them.
    pub proxies: BTreeSet<(u8, u16)>,
    /// The node's pods, selected or not.
    pub pods: BTreeMap<u32, [u8; 6]>,
}

/// The chain of a Service's port.
#[derive(Debug, PartialEq)]
struct Behind {
    /// The first of its backends in the map of them all.
    first: u32,
    backends: Vec<(u32, u16)>,
    /// The Service's number in the map of who keeps what, and for how long.
    affinity: Option<(u32, u32)>,
}

#[derive(Default)]
struct Held {
    model: Model,
    behind: BTreeMap<String, Behind>,
    addresses: BTreeMap<(u32, u8, u16), String>,
    node_ports: BTreeMap<(u8, u16), String>,
    proxies: BTreeSet<(u8, u16)>,
    pods: BTreeMap<u32, [u8; 6]>,
    steered: BTreeSet<[u8; 6]>,
    /// The next backend's number.
    next: u32,
    udp: BTreeSet<(u32, u16)>,
}

pub struct Kernel {
    place: Place,
    held: Option<Held>,
}

impl Wish {
    fn udp_backends(&self) -> BTreeSet<(u32, u16)> {
        self.services.iter().filter(|s| s.proto == super::rules::UDP).flat_map(|s| s.backends.iter().copied()).collect()
    }
}

fn endpoint((ip, proto, port): (u32, u8, u16)) -> Vec<u8> {
    let mut k = ip.to_be_bytes().to_vec();
    k.extend_from_slice(&proto_port((proto, port)));
    k
}

fn proto_port((proto, port): (u8, u16)) -> Vec<u8> {
    let p = port.to_be_bytes();
    vec![proto, 0, 0, 0, p[0], p[1], 0, 0]
}

fn backend((ip, port): (u32, u16)) -> Vec<u8> {
    let (i, p) = (ip.to_be_bytes(), port.to_be_bytes());
    vec![i[0], i[1], i[2], i[3], p[0], p[1], 0, 0]
}

fn valid(service: u32, b: (u32, u16)) -> Vec<u8> {
    [service.to_ne_bytes().to_vec(), backend(b)].concat()
}

fn mac_pair(ip: u32, mac: [u8; 6]) -> Vec<u8> {
    [&mac[..], &[0, 0], &ip.to_be_bytes()].concat()
}

/// The elements of a map that go, then those that come: a changed one does both.
fn changes<K: Ord + Copy>(b: &mut Batch, family: u8, map: &str, old: &BTreeMap<K, String>, new: &BTreeMap<K, String>, key: impl Fn(K) -> Vec<u8>) {
    b.elements(false, family, map, old.iter().filter(|(k, v)| new.get(k) != Some(v)).map(|(k, _)| (key(*k), Data::None)));
    b.elements(true, family, map, new.iter().filter(|(k, v)| old.get(k) != Some(v)).map(|(k, v)| (key(*k), Data::Goto(v))));
}

fn set_changes<K: Ord + Copy>(b: &mut Batch, family: u8, set: &str, old: &BTreeSet<K>, new: &BTreeSet<K>, key: impl Fn(K) -> Vec<u8>) {
    b.elements(false, family, set, old.difference(new).map(|k| (key(*k), Data::None)));
    b.elements(true, family, set, new.difference(old).map(|k| (key(*k), Data::None)));
}

fn line(l: &Line, incoming: bool) -> Rule {
    let mut r = Rule::default();
    if let On::Of(proto, ports) = &l.port {
        r = r.meta(16, 0).cmp(0, EQ, &[*proto]);
        if let Some((a, b)) = ports {
            r = r.load(2, 2, 2, 0);
            r = if a == b { r.cmp(0, EQ, &a.to_be_bytes()) } else { r.cmp(0, GTE, &a.to_be_bytes()).cmp(0, LTE, &b.to_be_bytes()) };
        }
    }
    let other = |r: Rule| if incoming { r.source(0) } else { r.dest(0) };
    r = match &l.end {
        End::Any => r,
        End::One(ip) => other(r).cmp(0, EQ, &ip.to_be_bytes()),
        End::Pods(set) | End::Nets(set) => other(r).among(set, 0),
        End::Ports(set) => other(r).port(1).among(set, 0),
    };
    match &l.port {
        On::Chain(c) => r.end(JUMP, Some(c)),
        _ => r.end(ACCEPT, None),
    }
}

impl Behind {
    fn rules(&self) -> Vec<Rule> {
        let n = self.backends.len() as u32;
        // A backend, any of them, in registers 2 and 3.
        let any = |r: Rule| match self.backends[..] {
            [one] => r.value(2, &one.0.to_be_bytes()).value(3, &one.1.to_be_bytes()),
            _ => r.expr("numgen", |b| {
                number(b, 1, 8 + 4);
                number(b, 2, n);
                number(b, 3, 1);
                number(b, 4, self.first);
            }).lookup("backend", 4, Some(8 + 2), false),
        };
        let Some((service, seconds)) = self.affinity else { return vec![any(Rule::default()).dnat(2)] };
        // The client's own while it is one of them; else another, which becomes its own.
        let client = |r: Rule| r.source(0).value(1, &service.to_ne_bytes());
        vec![
            client(Rule::default()).lookup("client", 0, Some(8 + 2), false).among("valid", 1).dynset("client", 1, 0, 2, seconds).dnat(2),
            any(client(Rule::default())).dynset("client", 2, 0, 2, 0).dynset("client", 1, 0, 2, seconds).dnat(2),
        ]
    }
}

impl Kernel {
    pub fn new(place: Place) -> Kernel {
        Kernel { place, held: None }
    }

    /// Whether the kernel has all this needs: tables of another name, which no packet goes through,
    /// made and then taken away. In two times: what is made and unmade at once, some kernels do not
    /// look at. Those an earlier kib left go on being applied.
    pub fn usable(&self) -> Result<(), String> {
        const TRIAL: &str = "kib-try";
        let mut b = Batch::new(TRIAL);
        b.asleep = true;
        self.tables(&mut b);
        let trial = |affinity| Behind { first: 1, backends: vec![(1, 1), (2, 2)], affinity }.rules();
        b.chain(IPV4, "trial", trial(None).into_iter().chain(trial(Some((1, 1)))).collect());
        guards(&mut b, true, true);
        b.send()?;
        let mut b = Batch::new(TRIAL);
        self.no_tables(&mut b);
        b.no_table(INET);
        b.send()
    }

    fn no_tables(&self, b: &mut Batch) {
        b.no_table(IPV4);
        b.no_table(NETDEV);
    }

    /// The tables with the chains that packets come through, and the sets those read.
    fn tables(&self, b: &mut Batch) {
        let p = &self.place;
        b.table(IPV4);
        for (name, kind) in [("ingress", &TO_CHAINS), ("egress", &TO_CHAINS), ("self", &PAIRS), ("address", &VIPS), ("nodeport", &NODE_PORTS), ("proxy", &PORTS),
            ("backend", &BACKENDS), ("client", &AFFINE), ("valid", &VALID)] {
            b.set(IPV4, name, kind);
        }
        let rule = Rule::default;
        let own = || Rule::default().source(0).dest(1).among("self", 0).end(ACCEPT, None);
        // Nobody's address, or that of someone who is not on this network. Here, after conntrack and
        // before any address is changed: a kernel before 5.19 has no such question where it forwards.
        b.base(IPV4, "claims", "filter", (PREROUTING, -150, None), vec![rule().known(), rule().interface(true, EQ, p.bridge).expr("fib", |b| {
            number(b, 1, 8);
            number(b, 2, 1);
            number(b, 3, 1 | 8);
        }).cmp(0, EQ, &0u32.to_ne_bytes()).end(DROP, None)]);
        b.base(IPV4, "leaving", "filter", (FORWARD, 0, None), vec![rule().known(), own(),
            rule().interface(true, EQ, p.bridge).source(0).follow("egress", 0)]);
        b.base(IPV4, "entering", "filter", (FORWARD, 1, None), vec![rule().known(), own(), rule().interface(false, EQ, p.bridge).dest(0).follow("ingress", 0)]);
        // To the node itself: its proxies are not a way around a policy, and what a pod may not
        // reach elsewhere it may not reach here either.
        let reject = |r: Rule, kind: u32| r.expr("reject", |b| {
            number(b, 1, kind);
            put(b, 2, |b| b.push(3));
        });
        b.base(IPV4, "node", "filter", (INPUT, 0, None), vec![
            rule().known(),
            reject(rule().interface(true, NE, "lo").port(0).cmp(0, EQ, &[TCP]).among("proxy", 0), 1),
            reject(rule().interface(true, NE, "lo").port(0).among("proxy", 0), 0),
            rule().interface(true, EQ, p.bridge).source(0).follow("egress", 0),
        ]);
        // A packet that leaves by where it came is worth a redirect: the way is through the node.
        b.base(IPV4, "redirects", "filter", (OUTPUT, 0, None), vec![rule().interface(false, EQ, p.bridge).meta(16, 0).cmp(0, EQ, &[1]).load(2, 0, 1, 0).cmp(0, EQ, &[5]).end(DROP, None)]);
        // Before iptables' own chains (-100), kib's of host ports and of its proxy among them.
        b.base(IPV4, "services", "nat", (PREROUTING, -101, None), vec![
            rule().dest(0).port(1).follow("address", 0),
            rule().expr("fib", |b| {
                number(b, 1, 8);
                number(b, 2, 3);
                number(b, 3, 2);
            }).cmp(0, EQ, &2u32.to_ne_bytes()).port(0).follow("nodeport", 0),
        ]);
        // A backend answers through the node: a pod's neighbour would answer it directly, from an
        // address it did not ask; another node's pod would so answer who is not a pod here.
        b.base(IPV4, "answers", "nat", (POSTROUTING, 99, None), vec![
            rule().of_service().interface(false, EQ, p.bridge).source(0).within(0, p.here).expr("masq", |_| {}),
            rule().of_service().interface(false, NE, p.bridge).source(0).expr("range", |b| {
                number(b, 1, 8);
                number(b, 2, NE);
                nest(b, 3, |b| put(b, 1, |b| b.extend_from_slice(&p.here.0.to_be_bytes())));
                nest(b, 4, |b| put(b, 1, |b| b.extend_from_slice(&p.here.1.to_be_bytes())));
            }).expr("masq", |_| {}),
        ]);
        b.base(IPV4, "marks", "filter", (POSTROUTING, 300, None), vec![rule().interface(false, EQ, p.bridge).meta(3, 0).bits(0, !MARK, MARK).expr("meta", |b| {
            number(b, 2, 3);
            number(b, 3, 8);
        })]);
        b.table(NETDEV);
        for (name, kind) in [("pods", &MACS), ("pairs", &MAC_PAIRS), ("steered", &MACS)] {
            b.set(NETDEV, name, kind);
        }
        const IP: u16 = 0x0800;
        const ARP: u16 = 0x0806;
        let to_the_node = |r: Rule| r.value(0, &p.mac).expr("payload", |b| {
            number(b, 5, 8);
            number(b, 2, 0);
            number(b, 3, 0);
            number(b, 4, 6);
        }).end(ACCEPT, None);
        b.base(NETDEV, "bus", "filter", (0, 0, Some(p.bus)), vec![
            // From the node, whose filter it went through: no pod's frame has a mark here.
            rule().meta(3, 0).bits(0, MARK, 0).cmp(0, NE, &0u32.to_ne_bytes()).end(ACCEPT, None),
            rule().protocol_is(EQ, ARP).end(ACCEPT, None),
            // A pod speaks as itself: policies tell pods by their addresses.
            rule().load(0, 6, 6, 0).lookup("pods", 0, None, true).end(DROP, None),
            // This network is IPv4's: a selected pod has no other way in or out.
            rule().protocol_is(NE, IP).load(0, 6, 6, 0).among("steered", 0).end(DROP, None),
            rule().protocol_is(NE, IP).load(0, 0, 6, 0).among("steered", 0).end(DROP, None),
            rule().protocol_is(NE, IP).end(ACCEPT, None),
            rule().source(0).within(0, p.cluster).load(0, 6, 6, 0).source(2).lookup("pairs", 0, None, true).end(DROP, None),
            rule().load(0, 6, 6, 0).among("steered", 0).load(0, 6, 6, 0).source(2).lookup("pairs", 0, None, true).end(DROP, None),
            to_the_node(rule().load(0, 6, 6, 0).among("steered", 0)),
            to_the_node(rule().load(0, 0, 6, 0).among("steered", 0)),
        ]);
    }

    /// The kernel holds `w`: what it held before is changed into it in one go.
    pub fn apply(&mut self, w: Wish) -> Result<(), String> {
        let (batch, mut held) = self.batch(&w);
        if let Err(e) = batch.send() {
            if self.held.take().is_none() {
                return Err(e);
            }
            // Another changed the tables, or kib lost count: all of it anew.
            warn!("network policies: {e}; the rules are written anew");
            let (batch, anew) = self.batch(&w);
            batch.send()?;
            held = anew;
        }
        let udp = w.udp_backends();
        let gone: BTreeSet<(u32, u16)> = self.held.take().map(|h| h.udp).unwrap_or_default().difference(&udp).copied().collect();
        self.held = Some(Held { udp, model: w.model, ..held });
        if !gone.is_empty() {
            match forget(&gone, &BTreeSet::new()) {
                Ok(n) => debug!("services: {} UDP backends gone, {n} clients of theirs sent to others", gone.len()),
                Err(e) => warn!("services: the clients of {} UDP backends that are gone: {e}", gone.len()),
            }
        }
        Ok(())
    }

    fn batch(&self, w: &Wish) -> (Batch, Held) {
        let mut b = Batch::new(TABLE);
        let none = Held::default();
        let old = self.held.as_ref().unwrap_or(&none);
        if self.held.is_none() {
            self.tables(&mut b);
        }
        let new = &w.model;
        // What is new, from what is referred to up to what refers to it.
        for (name, l) in new.pods.iter().filter(|(n, _)| !old.model.pods.contains_key(*n)) {
            b.set(IPV4, name, &ADDRESSES);
            b.elements(true, IPV4, name, l.iter().map(|ip| (ip.to_be_bytes().to_vec(), Data::None)));
        }
        for (name, l) in new.nets.iter().filter(|(n, _)| !old.model.nets.contains_key(*n)) {
            b.set(IPV4, name, &RANGES);
            b.ranges(name, l);
        }
        for (name, l) in new.ports.iter().filter(|(n, _)| !old.model.ports.contains_key(*n)) {
            b.set(IPV4, name, &ENDPOINTS);
            b.elements(true, IPV4, name, l.iter().map(|e| (endpoint(*e), Data::None)));
        }
        for (name, l) in new.chains.iter().filter(|(n, _)| !old.model.chains.contains_key(*n)) {
            b.chain(IPV4, name, l.iter().map(|l| line(l, name.starts_with('i'))).collect());
        }
        for (name, l) in new.tops.iter().filter(|(n, _)| !old.model.tops.contains_key(*n)) {
            b.chain(IPV4, name, l.iter().map(|c| Rule::default().end(JUMP, Some(c))).chain([Rule::default().end(DROP, None)]).collect());
        }
        // The Services: those of the same backends share a chain, but where clients keep theirs.
        let mut next = old.next.max(1);
        let mut behind: BTreeMap<String, Behind> = BTreeMap::new();
        let (mut addresses, mut node_ports) = (BTreeMap::new(), BTreeMap::new());
        for s in w.services.iter().filter(|s| !s.backends.is_empty()) {
            let affinity = s.affinity.map(|t| (service_number(&s.id), t));
            let name = super::rules::named('s', &format!("{:?} {affinity:?}", s.backends));
            if !behind.contains_key(&name) {
                let first = old.behind.get(&name).map(|h| h.first).unwrap_or(next);
                let made = Behind { first, backends: s.backends.clone(), affinity };
                if first == next && !old.behind.contains_key(&name) {
                    if made.backends.len() > 1 {
                        b.elements(true, IPV4, "backend", made.backends.iter().zip(first..).map(|(x, i)| (i.to_ne_bytes().to_vec(), Data::Value(backend(*x)))));
                    }
                    b.chain(IPV4, &name, made.rules());
                    next = next.wrapping_add(made.backends.len() as u32);
                }
                behind.insert(name.clone(), made);
            }
            if let Some(ip) = s.address {
                addresses.insert((ip, s.proto, s.port), name.clone());
            }
            if let Some(port) = s.node_port {
                node_ports.insert((s.proto, port), name.clone());
            }
        }
        let kept = |l: &BTreeMap<String, Behind>| -> BTreeSet<(u32, (u32, u16))> { l.values().filter_map(|h| Some((h.affinity?.0, &h.backends))).flat_map(|(n, l)| l.iter().map(move |x| (n, *x))).collect() };
        set_changes(&mut b, IPV4, "valid", &kept(&old.behind), &kept(&behind), |(n, x)| valid(n, x));
        // What there is already.
        changes(&mut b, IPV4, "ingress", &old.model.ingress, &new.ingress, |ip| ip.to_be_bytes().to_vec());
        changes(&mut b, IPV4, "egress", &old.model.egress, &new.egress, |ip| ip.to_be_bytes().to_vec());
        changes(&mut b, IPV4, "address", &old.addresses, &addresses, endpoint);
        changes(&mut b, IPV4, "nodeport", &old.node_ports, &node_ports, proto_port);
        set_changes(&mut b, IPV4, "proxy", &old.proxies, &w.proxies, proto_port);
        let selected = |m: &Model| -> BTreeSet<u32> { m.ingress.keys().chain(m.egress.keys()).copied().collect() };
        set_changes(&mut b, IPV4, "self", &selected(&old.model), &selected(new), |ip| [ip.to_be_bytes(), ip.to_be_bytes()].concat());
        for (name, l) in &new.pods {
            if let Some(was) = old.model.pods.get(name) {
                set_changes(&mut b, IPV4, name, was, l, |ip| ip.to_be_bytes().to_vec());
            }
        }
        for (name, l) in &new.ports {
            if let Some(was) = old.model.ports.get(name) {
                set_changes(&mut b, IPV4, name, was, l, endpoint);
            }
        }
        let steered: BTreeSet<[u8; 6]> = selected(new).iter().filter_map(|ip| w.pods.get(ip)).copied().collect();
        let macs = |l: &BTreeMap<u32, [u8; 6]>| -> BTreeSet<[u8; 6]> { l.values().copied().collect() };
        let pairs = |l: &BTreeMap<u32, [u8; 6]>| -> BTreeSet<(u32, [u8; 6])> { l.iter().map(|(ip, mac)| (*ip, *mac)).collect() };
        set_changes(&mut b, NETDEV, "pods", &macs(&old.pods), &macs(&w.pods), |m| m.to_vec());
        set_changes(&mut b, NETDEV, "pairs", &pairs(&old.pods), &pairs(&w.pods), |(ip, m)| mac_pair(ip, m));
        set_changes(&mut b, NETDEV, "steered", &old.steered, &steered, |m| m.to_vec());
        // What nothing refers to any more, from what referred down to what was referred to.
        old.model.tops.keys().filter(|n| !new.tops.contains_key(*n)).for_each(|n| b.no_chain(n));
        old.model.chains.keys().rev().filter(|n| !new.chains.contains_key(*n)).for_each(|n| b.no_chain(n));
        for (name, h) in old.behind.iter().filter(|(n, _)| !behind.contains_key(*n)) {
            b.no_chain(name);
            if h.backends.len() > 1 {
                b.elements(false, IPV4, "backend", (h.first..).take(h.backends.len()).map(|i| (i.to_ne_bytes().to_vec(), Data::None)));
            }
        }
        for name in old.model.pods.keys().filter(|n| !new.pods.contains_key(*n)).chain(old.model.nets.keys().filter(|n| !new.nets.contains_key(*n)))
            .chain(old.model.ports.keys().filter(|n| !new.ports.contains_key(*n))) {
            b.no_set(name);
        }
        let held = Held { behind, addresses, node_ports, proxies: w.proxies.clone(), pods: w.pods.clone(), steered, next, ..Held::default() };
        (b, held)
    }

    /// Whether the tables are there still: another may have emptied the kernel of all rules
    /// (`nft flush ruleset`, as a restart of Debian's nftables service does). If not, the next
    /// `apply` makes them anew.
    pub fn there(&mut self) -> bool {
        let there = [IPV4, NETDEV].iter().all(|family| {
            let mut b = Batch { table: TABLE, asleep: false, b: Vec::new(), seq: 0, last: 0 };
            b.nft(GETTABLE, 0, *family, |_| {});
            let mut found = false;
            Socket::open().and_then(|s| s.send(&b.b).and_then(|()| s.receive(|kind, _, _| found |= kind == 10 << 8 | NEWTABLE))).is_ok() && found
        });
        if !there {
            self.held = None;
        }
        there
    }

    /// No table left.
    pub fn clear(&mut self) -> Result<(), String> {
        let mut b = Batch::new(TABLE);
        self.no_tables(&mut b);
        self.held = None;
        b.send()
    }
}

/// The tables of a node that applies no policy any more, taken away if they are there: what they
/// say of its Services and its pods is of another time.
pub fn forget_tables() -> bool {
    [IPV4, NETDEV].map(|family| {
        let mut b = Batch::new(TABLE);
        b.nft(DELTABLE, 0, family, |_| {});
        b.send().is_ok()
    }).contains(&true)
}

/// Broadcasts and multicasts, which the bus gives to every pod without the node seeing them:
/// refused by a pod policies select, whose namespace this is, each way (and taken back).
pub fn guard(ingress: bool, egress: bool) -> Result<(), String> {
    let mut b = Batch::new(TABLE);
    b.no_table(INET);
    if ingress || egress {
        guards(&mut b, ingress, egress);
    }
    b.send()
}

fn guards(b: &mut Batch, ingress: bool, egress: bool) {
    const HOST: u8 = 0;
    b.table(INET);
    if ingress {
        b.base(INET, "in", "filter", (INPUT, 0, None), vec![Rule::default().interface(true, EQ, "eth0").meta(19, 0).cmp(0, NE, &[HOST]).end(DROP, None)]);
    }
    if egress {
        let kind = |of: u32| Rule::default().interface(false, EQ, "eth0").expr("fib", |b| {
            number(b, 1, 8);
            number(b, 2, 3);
            number(b, 3, 2);
        }).cmp(0, EQ, &of.to_ne_bytes()).end(DROP, None);
        b.base(INET, "out", "filter", (OUTPUT, 0, None), vec![kind(3), kind(5)]);
    }
}

/// Forgets the connections to UDP backends that are gone: a client that goes on asking from the
/// same port would go on being sent there. And all those of addresses whose pod is gone: to the
/// next one that has the address they would be known already. How many there were.
pub fn forget(gone: &BTreeSet<(u32, u16)>, left: &BTreeSet<u32>) -> Result<usize, String> {
    // linux/netfilter/nfnetlink_conntrack.h
    const GET: u16 = 1 << 8 | 1;
    const DELETE: u16 = 1 << 8 | 2;
    fn attribute(b: &[u8], of: u16) -> Option<&[u8]> {
        let mut b = b;
        while b.len() >= 4 {
            let (len, kind) = (u16::from_ne_bytes([b[0], b[1]]) as usize, u16::from_ne_bytes([b[2], b[3]]) & 0x3fff);
            if len < 4 || len > b.len() {
                return None;
            }
            if kind == of {
                return Some(&b[4..len]);
            }
            b = b.get(len.next_multiple_of(4)..)?;
        }
        None
    }
    let ask = |kind: u16, flags: i32, seq: u32, body: &[u8]| {
        let mut m = ((20 + body.len()) as u32).to_ne_bytes().to_vec();
        m.extend_from_slice(&kind.to_ne_bytes());
        m.extend_from_slice(&((libc::NLM_F_REQUEST | flags) as u16).to_ne_bytes());
        m.extend_from_slice(&seq.to_ne_bytes());
        m.extend_from_slice(&[0, 0, 0, 0, libc::AF_INET as u8, 0, 0, 0]);
        m.extend_from_slice(body);
        m
    };
    let s = Socket::open()?;
    s.send(&ask(GET, libc::NLM_F_DUMP, 1, &[]))?;
    let (mut done, mut found) = (false, Vec::new());
    while !done {
        s.receive(|kind, _, body| {
            if kind == libc::NLMSG_DONE as u16 || kind == libc::NLMSG_ERROR as u16 {
                done = true;
                return;
            }
            let body = body.get(4..).unwrap_or_default();
            // Whom the answers come from: its backend.
            let from = || {
                let reply = attribute(body, 2)?;
                let (ip, proto) = (attribute(reply, 1)?, attribute(reply, 2)?);
                let port = attribute(proto, 2)?;
                (attribute(proto, 1)? == [super::rules::UDP]).then_some((u32::from_be_bytes(attribute(ip, 1)?.try_into().ok()?), u16::from_be_bytes([*port.first()?, *port.get(1)?])))
            };
            let ours = attribute(body, 8).and_then(|m| m.try_into().ok()).is_some_and(|m| u32::from_be_bytes(m) & MARK != 0);
            let one_left = || [1, 2].iter().filter_map(|way| attribute(attribute(body, *way)?, 1)).flat_map(|ips| [1, 2].map(|end| attribute(ips, end)))
                .flatten().filter_map(|ip| ip.try_into().ok()).any(|ip| left.contains(&u32::from_be_bytes(ip)));
            if ours && from().is_some_and(|b| gone.contains(&b)) || !left.is_empty() && one_left() {
                found.extend(attribute(body, 1).map(<[u8]>::to_vec));
            }
        })?;
    }
    for (i, tuple) in found.iter().enumerate() {
        let mut body = Vec::new();
        nest(&mut body, 1, |b| b.extend_from_slice(tuple));
        s.send(&ask(DELETE, libc::NLM_F_ACK, i as u32 + 2, &body))?;
        s.receive(|_, _, _| {})?;
    }
    Ok(found.len())
}

/// The number a Service's port has in the map of the clients that keep their backend.
fn service_number(id: &str) -> u32 {
    use sha2::Digest;
    let h = sha2::Sha256::digest(id.as_bytes());
    u32::from_be_bytes([h[0], h[1], h[2], h[3]])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::link;
    use crate::netpol::rules::{self, tests::ip, Pod, Policy, World};
    use serde_json::{json, Value};
    use std::collections::HashMap;
    use std::io::{Read, Write};
    use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket};
    use std::process::Command;
    use std::sync::Arc;
    use std::time::Duration;

    const SOON: Duration = Duration::from_millis(250);

    fn sh(c: &str) -> (bool, String) {
        let o = Command::new("sh").args(["-c", c]).output().unwrap();
        (o.status.success(), String::from_utf8_lossy(&o.stdout).into_owned() + &String::from_utf8_lossy(&o.stderr))
    }

    /// In the namespace of a pod (kib2, ...), or of the node ("").
    fn at<T: Send>(ns: &str, f: impl FnOnce() -> T + Send) -> T {
        let mut out = None;
        if ns.is_empty() {
            return f();
        }
        link::aside(|| {
            let _in = link::enter(ns)?;
            out = Some(f());
            Ok(())
        }).unwrap();
        out.unwrap()
    }

    fn sa(a: &str) -> SocketAddr {
        a.parse().unwrap()
    }

    /// Answers on TCP and UDP `port` with `name` and who asks.
    fn serve(ns: &str, name: &'static str, port: u16) {
        at(ns, || {
            let any = (Ipv4Addr::UNSPECIFIED, port);
            let (l, u) = (TcpListener::bind(any).unwrap(), UdpSocket::bind(any).unwrap());
            std::thread::spawn(move || for mut c in l.incoming().flatten() {
                std::thread::spawn(move || {
                    let from = c.peer_addr().unwrap().ip();
                    while c.read(&mut [0; 16]).is_ok_and(|n| n > 0) {
                        let _ = c.write_all(format!("{name} {from}").as_bytes());
                    }
                });
            });
            std::thread::spawn(move || {
                let mut b = [0; 16];
                while let Ok((_, from)) = u.recv_from(&mut b) {
                    let _ = u.send_to(format!("{name} {}", from.ip()).as_bytes(), from);
                }
            });
        });
    }

    fn say(c: &mut TcpStream) -> String {
        let mut b = [0; 64];
        let _ = c.set_read_timeout(Some(SOON));
        let _ = c.write_all(b"x");
        c.read(&mut b).map_or_else(|e| e.kind().to_string(), |n| String::from_utf8_lossy(&b[..n]).into_owned())
    }

    fn tcp(ns: &str, to: &str) -> String {
        at(ns, || TcpStream::connect_timeout(&sa(to), SOON).map_or_else(|e| e.kind().to_string(), |mut c| say(&mut c)))
    }

    fn udp(ns: &str, to: &str) -> String {
        at(ns, || {
            let u = UdpSocket::bind("0.0.0.0:0").unwrap();
            u.set_read_timeout(Some(SOON)).unwrap();
            let mut b = [0; 64];
            u.send_to(b"x", sa(to)).and_then(|_| u.recv(&mut b)).map_or_else(|e| e.kind().to_string(), |n| String::from_utf8_lossy(&b[..n]).into_owned())
        })
    }

    const SETUP: &str = "mount -t tmpfs none /run && mkdir -p /run/netns && ip link set lo up && ip link add mv8-net type dummy && ip link set mv8-net mtu 65535 up \
        && ip link add link mv8-net name mv8 address 06:00:0a:5a:00:01 type macvlan mode bridge && ip addr add 10.90.8.1/24 dev mv8 && ip link set mv8 up \
        && ip netns add far && ip link add up0 type veth peer name eth0 netns far && ip addr add 192.168.7.1/24 dev up0 && ip link set up0 up \
        && ip -n far addr add 192.168.7.2/24 dev eth0 && ip -n far addr add 10.90.9.2/32 dev eth0 && ip -n far link set lo up && ip -n far link set eth0 up \
        && ip -n far route add 10.90.8.0/24 via 192.168.7.1 && ip -n far route add 10.96.0.0/16 via 192.168.7.1 && ip route add 10.90.9.0/24 via 192.168.7.2 && echo 1 > /proc/sys/net/ipv4/ip_forward";

    /// Pods a, b and c on the bus of a node, d of another node, in namespaces made for the test:
    /// what really gets through.
    #[test]
    fn the_kernel_applies_what_the_rules_say() {
        const ME: &str = "netpol::nft::tests::the_kernel_applies_what_the_rules_say";
        if std::env::var("KIB_TEST_NFT").is_err() {
            // Root as it is: it may have the socket buffers that many addresses at once take.
            let apart = if unsafe { libc::geteuid() } == 0 { "-nm" } else { "-Urnm" };
            if !sh(&format!("unshare {apart} sh -c '{SETUP}'")).0 {
                eprintln!("no namespaces for an ordinary user here, or no ip: not tested");
                return;
            }
            let out = Command::new("unshare").args([apart, "sh", "-c", &format!("{SETUP} && exec \"$0\" --exact {ME} --nocapture")])
                .arg(std::env::current_exe().unwrap()).env("KIB_TEST_NFT", "1").output().unwrap();
            assert!(out.status.success(), "{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
            return;
        }
        let place = Place { bridge: "mv8", mac: [6, 0, 10, 90, 0, 1], bus: "mv8-net", here: (ip("10.90.8.0"), ip("10.90.8.255")), cluster: (ip("10.90.0.0"), ip("10.90.255.255")) };
        let mut k = Kernel::new(place);
        if let Err(e) = k.usable() {
            eprintln!("nftables here does not have it all: not tested: {e}");
            return;
        }
        assert!(!sh("nft list tables").1.contains("kib"));
        let mac = |n: u8| [6, 0, 10, 90, 0, n];
        let (a, b, c, d) = ("kib2", "kib3", "kib4", "far");
        for (name, n) in [(a, 2), (b, 3), (c, 4)] {
            link::wire(&link::Wire { name, bridge: "mv8", mac: mac(n), ip: [10, 90, 8, n].into(), prefix: 24, gateway: [10, 90, 8, 1].into(), mtu: 1400 }).unwrap();
        }
        for (ns, name) in [(a, "a"), (b, "b"), (c, "c"), (d, "d"), ("", "node")] {
            serve(ns, name, 80);
            serve(ns, name, 81);
        }
        let pod = |ns: &str, name: &str, at: &str| {
            let o = json!({"metadata": {"namespace": ns, "labels": {"pod": name}}});
            Pod::of(&o, ip(at), Arc::new(rules::labels(&o)))
        };
        let here = vec![pod("x", "a", "10.90.8.2"), pod("x", "b", "10.90.8.3"), pod("x", "c", "10.90.8.4")];
        let wish = |specs: &[Value], others: &[Pod], services: &[Service]| {
            let policies: Vec<Policy> = specs.iter().map(|spec| Policy::read(&json!({"metadata": {"namespace": "x"}, "spec": spec})).unwrap()).collect();
            let namespaces = HashMap::from([("x".to_string(), Arc::default()), ("y".to_string(), Arc::default())]);
            Wish {
                model: rules::model(&World { policies: policies.iter().collect(), namespaces: &namespaces, others: others.iter().collect(), here: here.iter().collect(), dns: None }),
                services: services.to_vec(),
                proxies: BTreeSet::from([(TCP, 81)]),
                pods: here.iter().zip(2..).map(|(p, n)| (p.ip, mac(n))).collect(),
            }
        };
        let (no, refused) = ("timed out", "connection refused");
        let no = |s: String| assert!(s == no || s == "operation would block" || s == "resource temporarily unavailable", "{s}");
        // Connections open before there is a policy.
        let mut early = at(b, || TcpStream::connect_timeout(&sa("10.90.8.2:80"), SOON).unwrap());
        assert_eq!(say(&mut early), "a 10.90.8.3");

        // a: from b, and from the network of d, on port 80. The others: as before.
        let policy = |from: Value| json!({"podSelector": {"matchLabels": {"pod": "a"}}, "ingress": [{"from": from, "ports": [{"port": 80}, {"port": 80, "protocol": "UDP"}]}]});
        let one = policy(json!([{"podSelector": {"matchLabels": {"pod": "b"}}}, {"ipBlock": {"cidr": "10.90.9.0/24", "except": ["10.90.9.128/25"]}}]));
        k.apply(wish(&[one.clone()], &[], &[])).unwrap();
        assert_eq!((tcp(b, "10.90.8.2:80"), udp(b, "10.90.8.2:80")), ("a 10.90.8.3".into(), "a 10.90.8.3".into()));
        no(tcp(b, "10.90.8.2:81"));
        no(udp(b, "10.90.8.2:81"));
        no(tcp(c, "10.90.8.2:80"));
        no(udp(c, "10.90.8.2:80"));
        // From the node itself, always; out of a, and between the others, as before.
        assert_eq!((tcp("", "10.90.8.2:81"), tcp(a, "10.90.8.4:81"), tcp(c, "10.90.8.3:80"), tcp(a, "10.90.9.2:80")), ("a 10.90.8.1".into(), "c 10.90.8.2".into(), "b 10.90.8.4".into(), "d 10.90.8.2".into()));
        // From another node's address: that of its node is in no block here, its pod's is.
        no(tcp(d, "10.90.8.2:80"));
        let from_d = |to: &str| at(d, || { let u = UdpSocket::bind("10.90.9.2:0").unwrap(); u.set_read_timeout(Some(SOON)).unwrap(); let mut b = [0; 64]; u.send_to(b"x", sa(to)).unwrap(); u.recv(&mut b).map(|n| String::from_utf8_lossy(&b[..n]).into_owned()).unwrap_or_default() });
        assert_eq!((from_d("10.90.8.2:80").as_str(), from_d("10.90.8.2:81").as_str()), ("a 10.90.9.2", ""));
        // The proxies of the node: itself only, whatever the pods or others outside would reach by them.
        assert_eq!((tcp(c, "10.90.8.1:81").as_str(), tcp(d, "192.168.7.1:81").as_str(), tcp("", "127.0.0.1:81").as_str(), tcp(c, "10.90.8.1:80").as_str()), (refused, refused, "node 127.0.0.1", "node 10.90.8.4"));
        // The connection of before goes on, though the frames now take another way.
        assert_eq!(say(&mut early), "a 10.90.8.3");

        // Another pod let in, then none, each by an element of the same set; the peers of a pod elsewhere.
        k.apply(wish(&[one.clone(), policy(json!([{"podSelector": {"matchLabels": {"pod": "c"}}}]))], &[], &[])).unwrap();
        assert_eq!((tcp(b, "10.90.8.2:80"), tcp(c, "10.90.8.2:80")), ("a 10.90.8.3".into(), "a 10.90.8.4".into()));
        let all = policy(json!([{"namespaceSelector": {}, "podSelector": {"matchLabels": {"pod": "d"}}}]));
        k.apply(wish(&[all.clone()], &[], &[])).unwrap();
        assert_eq!(from_d("10.90.8.2:80"), "");
        k.apply(wish(&[all.clone()], &[pod("y", "d", "10.90.9.2")], &[])).unwrap();
        assert_eq!(from_d("10.90.8.2:80"), "a 10.90.9.2");
        no(tcp(b, "10.90.8.2:80"));

        // Out of a: to b on 80 only, and to itself; not to the node either.
        let out = json!({"podSelector": {"matchLabels": {"pod": "a"}}, "policyTypes": ["Egress"], "egress": [{"to": [{"podSelector": {"matchLabels": {"pod": "b"}}}], "ports": [{"port": 80}]}]});
        k.apply(wish(&[out.clone()], &[], &[])).unwrap();
        assert_eq!((tcp(a, "10.90.8.3:80"), tcp(a, "10.90.8.2:81"), tcp(c, "10.90.8.2:81")), ("b 10.90.8.2".into(), "a 10.90.8.2".into(), "a 10.90.8.4".into()));
        for to in ["10.90.8.3:81", "10.90.8.4:80", "10.90.8.1:80", "10.90.9.2:80"] {
            no(tcp(a, to));
        }

        // Services: judged by who asks and who answers. d's node sees the client's own address.
        let service = |n: u8, backends: &[(&str, u16)], affinity| Service { id: format!("x/s{n}/80"), address: Some(ip(&format!("10.96.0.{n}"))), port: 8080, proto: TCP, node_port: Some(30000 + u16::from(n)),
            backends: backends.iter().map(|(a, p)| (ip(a), *p)).collect(), affinity };
        let l = [service(1, &[("10.90.8.2", 80)], None), service(2, &[("10.90.8.3", 80), ("10.90.8.4", 80)], None), service(3, &[("10.90.9.2", 80)], None), service(4, &[("10.90.8.3", 80), ("10.90.8.4", 80)], Some(60)), service(5, &[], None)];
        k.apply(wish(&[one.clone(), out.clone()], &[], &l)).unwrap();
        assert_eq!(tcp(b, "10.96.0.1:8080"), "a 10.90.8.1");
        no(tcp(c, "10.96.0.1:8080"));
        assert_eq!(tcp(c, "10.96.0.3:8080"), "d 10.90.8.4");
        no(tcp(a, "10.96.0.3:8080"));
        let mut seen: Vec<String> = (0..24).map(|_| tcp(c, "10.96.0.2:8080")).collect();
        let kept: BTreeSet<String> = (0..12).map(|_| tcp(c, "10.96.0.4:8080")).collect();
        seen.sort();
        seen.dedup();
        assert_eq!((seen, kept.len()), (vec!["b 10.90.8.1".to_string(), "c 10.90.8.1".into()], 1));
        // Its backend gone, the client that kept it gets the other, and keeps that.
        let left = if kept.iter().next().unwrap().starts_with('b') { ("10.90.8.4", "c 10.90.8.1") } else { ("10.90.8.3", "b 10.90.8.1") };
        k.apply(wish(&[one.clone(), out.clone()], &[], &[service(4, &[(left.0, 80)], Some(60))])).unwrap();
        assert_eq!(tcp(c, "10.96.0.4:8080"), left.1);
        k.apply(wish(&[one.clone(), out.clone()], &[], &l)).unwrap();
        assert!((0..8).all(|_| tcp(c, "10.96.0.4:8080") == left.1));
        // By a node's port, from outside: refused where the policy knows nobody by that address.
        assert_eq!(tcp(d, "192.168.7.1:30002").split(' ').nth(1), Some("192.168.7.2"));
        no(tcp(d, "192.168.7.1:30001"));

        // A pod that speaks as another is not heard, on the bus or through the node.
        assert!(sh("ip -n kib4 addr add 10.90.8.3/32 dev eth0 && ip -n kib4 addr add 10.90.9.7/32 dev eth0").0);
        for from in ["10.90.8.3", "10.90.9.7"] {
            for to in ["10.90.8.2:80", "10.90.9.2:80"] {
                let got = at(c, || { let u = UdpSocket::bind((from, 0)).unwrap(); u.set_read_timeout(Some(SOON)).unwrap(); u.send_to(b"x", sa(to)).unwrap(); u.recv(&mut [0; 64]).is_ok() });
                assert!(!got, "{from} {to}");
            }
        }

        // UDP by a Service: its backend gone, the same client (the same port) goes to the other.
        let u = |b: &str| Service { proto: rules::UDP, id: "x/u/80".into(), node_port: None, ..service(6, &[(b, 80)], None) };
        k.apply(wish(&[one.clone()], &[], &[u("10.90.8.3")])).unwrap();
        let client = at(c, || { let u = UdpSocket::bind("10.90.8.4:4000").unwrap(); u.set_read_timeout(Some(SOON)).unwrap(); u });
        let ask = || { let mut b = [0; 64]; client.send_to(b"x", sa("10.96.0.6:8080")).unwrap(); client.recv(&mut b).map(|n| String::from_utf8_lossy(&b[..n]).into_owned()).unwrap_or_default() };
        assert_eq!((ask().as_str(), ask().as_str()), ("b 10.90.8.1", "b 10.90.8.1"));
        k.apply(wish(&[one.clone()], &[], &[u("10.90.9.2")])).unwrap();
        assert_eq!(ask(), "d 10.90.8.4");

        // Broadcasts: refused in the pod.
        let shout = |ns: &str, to: &str| {
            let got = at(a, || { let u = UdpSocket::bind("0.0.0.0:99").unwrap(); u.set_read_timeout(Some(SOON)).unwrap(); u });
            at(ns, || { let u = UdpSocket::bind("0.0.0.0:0").unwrap(); u.set_broadcast(true).unwrap(); let _ = u.send_to(b"x", (to, 99)); });
            got.recv(&mut [0; 9]).is_ok()
        };
        let ways = |i, e| link::aside(|| { let _in = link::enter(a)?; guard(i, e) }).unwrap();
        assert!(shout(c, "10.90.8.255") && shout(c, "255.255.255.255"));
        ways(true, false);
        assert!(!shout(c, "10.90.8.255") && !shout(c, "255.255.255.255") && tcp(b, "10.90.8.2:80") == "a 10.90.8.3");
        ways(false, true);
        let sent = at(a, || { let u = UdpSocket::bind("0.0.0.0:0").unwrap(); u.set_broadcast(true).unwrap(); ["10.90.8.255:99", "255.255.255.255:99", "224.0.0.1:99", "10.90.8.3:99"].map(|t| u.send_to(b"x", t).is_ok()) });
        assert_eq!(sent, [false, false, false, true]);
        ways(false, false);
        assert!(shout(c, "10.90.8.255"));

        // Several peers on several ports: the ports in a chain of their own, there before what
        // refers to it and gone after. The same again is nothing to say.
        let several = |ports: Value| json!({"podSelector": {"matchLabels": {"pod": "a"}}, "ingress": [{"from": [{"podSelector": {"matchLabels": {"pod": "b"}}}, {"ipBlock": {"cidr": "10.90.9.0/24"}}], "ports": ports}]});
        let both = several(json!([{"port": 80}, {"port": 81}, {"port": 80, "protocol": "UDP"}]));
        for _ in 0..2 {
            k.apply(wish(&[both.clone()], &[], &[])).unwrap();
            assert!(k.there());
        }
        assert_eq!((tcp(b, "10.90.8.2:80"), tcp(b, "10.90.8.2:81")), ("a 10.90.8.3".into(), "a 10.90.8.3".into()));
        no(tcp(c, "10.90.8.2:80"));
        no(udp(b, "10.90.8.2:81"));
        // Who talked to a pod is known to the next one at its address, until that is forgotten.
        let talk = at(b, || UdpSocket::bind("10.90.8.3:0").unwrap());
        talk.set_read_timeout(Some(SOON)).unwrap();
        let answered = || talk.send_to(b"x", sa("10.90.8.2:80")).is_ok() && talk.recv(&mut [0; 64]).is_ok();
        assert!(answered() && answered());
        k.apply(wish(&[several(json!([{"port": 81}, {"port": 82}]))], &[], &[])).unwrap();
        assert!(answered());
        assert!(forget(&BTreeSet::new(), &BTreeSet::from([ip("10.90.8.9")])).unwrap() == 0 && answered());
        assert!(forget(&BTreeSet::new(), &BTreeSet::from([ip("10.90.8.2")])).unwrap() > 0 && !answered());

        // Someone took the tables away: written again whole. Then no policy: as if there had been none.
        let (listed, seen) = sh("nft list ruleset");
        if listed {
            assert!(seen.contains("chain leaving") && !seen.contains("kib-try"), "{seen}");
            assert!(sh("nft delete table ip kib").0);
            k.apply(wish(&[all.clone()], &[], &l)).unwrap();
            no(tcp(b, "10.90.8.2:80"));
            assert!(k.there() && sh("nft flush ruleset").0 && !k.there());
            assert_eq!(tcp(b, "10.90.8.2:80"), "a 10.90.8.3");
            k.apply(wish(&[all], &[], &l)).unwrap();
            assert!(k.there());
            no(tcp(b, "10.90.8.2:80"));
        }
        k.clear().unwrap();
        assert_eq!(tcp(c, "10.90.8.2:81"), "a 10.90.8.4");
        assert!(!sh("nft list tables").1.contains("kib"));
        // Many at once: more than one message, and one answer, can hold.
        let many: Vec<Pod> = (0..60_000u32).map(|i| pod("y", "d", &Ipv4Addr::from(ip("10.91.0.0") + i).to_string())).collect();
        let t = std::time::Instant::now();
        let open = json!({"podSelector": {}, "ingress": [{"from": [{"namespaceSelector": {}}]}]});
        match k.apply(wish(&[open.clone()], &many, &[])) {
            Err(e) if e.contains("Message too large") && !std::fs::read_to_string("/proc/self/uid_map").unwrap().contains("4294967295") => eprintln!("60,000 addresses: not for an ordinary user here: {e}"),
            r => {
                r.unwrap();
                k.apply(wish(&[open], &many[1..], &[])).unwrap();
                eprintln!("60,000 addresses written, then one taken off: {:?}", t.elapsed());
            }
        }
        assert!(forget_tables() && !forget_tables());
        k.clear().unwrap();
        k.clear().unwrap();
        for n in [a, b, c] {
            link::unwire(n, true);
        }
    }
}
