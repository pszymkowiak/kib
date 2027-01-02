//! Cluster DNS on a node, kib's CoreDNS: a server on the node's pod gateway (UDP and TCP
//! port 53) that answers the names of Kubernetes' DNS specification from the Services and
//! Endpoints it watches, and passes every other name to the node's own resolvers
//! (resolvconf.rs). The kube-dns Service's address is sent to it by an iptables rule, from
//! pods and the node.
//!
//! (cluster.local, or what --cluster-domain gives in its place)
//!   <svc>.<ns>.svc.cluster.local              A: the ClusterIP, or a headless Service's ready addresses
//!                                             CNAME: an ExternalName Service's name
//!   <host>.<svc>.<ns>.svc.cluster.local       A: an endpoint by its hostname (or dashed IP)
//!   _<port>._<proto>.<svc>.<ns>.svc.cluster.local   SRV: the named port
//!   <a-b-c-d>.<ns>.pod.cluster.local          A: that address
//!   <d>.<c>.<b>.<a>.in-addr.arpa              PTR: a Service's or a named endpoint's name
use crate::client::Api;
use crate::obj::s;
use serde_json::Value;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Duration;

const TTL: u32 = 5;

/// The cluster DNS address pods are given (the kube-dns Service's), once known.
static SERVER: RwLock<Option<String>> = RwLock::new(None);

pub fn server() -> Option<String> {
    SERVER.read().unwrap_or_else(|e| e.into_inner()).clone()
}

/// The address kib's own DNS answers pods at, when this node runs it.
static OWN: OnceLock<String> = OnceLock::new();

/// This node runs kib's DNS, on the pods' gateway: said before the first pod is made.
pub fn runs_at(gateway: String) {
    let _ = OWN.set(gateway);
}

pub fn own() -> Option<&'static str> {
    OWN.get().map(String::as_str)
}

/// The cluster's own DNS (a kubeadm cluster's CoreDNS) given to pods, kib's not run: the
/// kube-dns Service's address, or the one given (kubelet's clusterDNS), once known.
pub fn use_cluster_dns(api: Api, given: Option<String>) {
    if let Some(ip) = given {
        *SERVER.write().unwrap_or_else(|e| e.into_inner()) = Some(ip);
        return;
    }
    std::thread::spawn(move || {
        let mut c = api.conn();
        loop {
            match c.json("GET", "/api/v1/namespaces/kube-system/services/kube-dns", None) {
                Ok(v) if v["spec"]["clusterIP"].as_str().is_some_and(|i| !i.is_empty() && i != "None") => {
                    *SERVER.write().unwrap_or_else(|e| e.into_inner()) = v["spec"]["clusterIP"].as_str().map(String::from);
                }
                _ => c = api.conn(),
            }
            std::thread::sleep(Duration::from_secs(30));
        }
    });
}

struct State {
    /// The zone this server is the authority for.
    domain: &'static str,
    services: HashMap<Box<str>, Service>,
    endpoints: HashMap<Box<str>, Endpoints>,
}

/// What is answered from of a Service, and of its Endpoints: each node keeps it of all.
pub struct Service {
    address: Option<Ipv4Addr>,
    headless: bool,
    /// An ExternalName Service's name.
    external: Option<Box<str>>,
    /// Name, protocol, number.
    ports: Box<[(Box<str>, &'static str, u16)]>,
}

pub struct Endpoints {
    /// The ready ones, with their hostname.
    addresses: Box<[(Ipv4Addr, Option<Box<str>>)]>,
    ports: Box<[(Box<str>, u16)]>,
}

pub enum Kept {
    Service(Service),
    Endpoints(Endpoints),
}

impl Kept {
    pub fn of(v: &Value, endpoints: bool) -> Kept {
        if endpoints { Kept::Endpoints(Endpoints::of(v)) } else { Kept::Service(Service::of(v)) }
    }
}

impl Service {
    fn of(v: &Value) -> Service {
        let spec = &v["spec"];
        Service {
            address: s(&spec["clusterIP"]).parse().ok(),
            headless: matches!(spec["clusterIP"].as_str(), Some("None") | Some("") | None),
            external: (spec["type"] == "ExternalName").then(|| s(&spec["externalName"]).trim_end_matches('.').into()),
            ports: spec["ports"].as_array().into_iter().flatten().map(|p| {
                let proto = ["TCP", "UDP", "SCTP"].into_iter().find(|x| *x == p["protocol"].as_str().unwrap_or("TCP"));
                (s(&p["name"]).into(), proto.unwrap_or(""), p["port"].as_u64().unwrap_or(0) as u16)
            }).collect(),
        }
    }
}

impl Endpoints {
    fn of(v: &Value) -> Endpoints {
        let each = |field: &'static str| v["subsets"].as_array().into_iter().flatten().flat_map(move |ss| ss[field].as_array().into_iter().flatten());
        Endpoints {
            addresses: each("addresses").filter_map(|a| Some((s(&a["ip"]).parse().ok()?, a["hostname"].as_str().filter(|h| !h.is_empty()).map(Into::into)))).collect(),
            ports: each("ports").filter_map(|p| Some((s(&p["name"]).into(), p["port"].as_u64()? as u16))).collect(),
        }
    }
}

impl Default for State {
    fn default() -> State {
        State { domain: crate::util::cluster_domain(), services: HashMap::new(), endpoints: HashMap::new() }
    }
}

type Shared = Arc<Mutex<State>>;

/// What the DNS answers from, kept by the one watch of the Services and Endpoints (svc::run).
pub struct Names {
    st: Shared,
    gateway: String,
}

impl Names {
    pub fn new(gateway: String) -> Names {
        Names { st: Arc::default(), gateway }
    }

    /// Watches them itself, on a node whose service proxy is not kib's.
    pub fn follow(self: Arc<Names>, api: &Api) {
        for (path, endpoints) in [("/api/v1/services", false), ("/api/v1/endpoints", true)] {
            let (api, names) = (api.clone(), self.clone());
            std::thread::spawn(move || crate::svc::follow(&api, path, None, &|v| (crate::svc::key(v), Kept::of(v, endpoints)),
                &mut |all| names.listed(endpoints, all), &mut |gone, (key, v)| names.changed(gone, key, v)));
        }
    }

    /// All the Services, or all the Endpoints, in the place of those known.
    pub fn listed(&self, endpoints: bool, all: Vec<(String, Kept)>) {
        let mut now = State::default();
        for (key, v) in all {
            now.keep(key, v);
        }
        let mut g = self.st.lock().unwrap_or_else(|e| e.into_inner());
        if endpoints {
            g.endpoints = now.endpoints;
        } else {
            g.services = now.services;
            redirect(&g, &self.gateway);
        }
    }

    /// One that came, changed, or is gone.
    pub fn changed(&self, gone: bool, key: String, v: Kept) {
        let mut g = self.st.lock().unwrap_or_else(|e| e.into_inner());
        let service = matches!(v, Kept::Service(_));
        match gone {
            false => g.keep(key, v),
            true if service => drop(g.services.remove(key.as_str())),
            true => drop(g.endpoints.remove(key.as_str())),
        }
        if service {
            redirect(&g, &self.gateway);
        }
    }
}

impl State {
    fn keep(&mut self, key: String, v: Kept) {
        match v {
            Kept::Service(v) => drop(self.services.insert(key.into(), v)),
            Kept::Endpoints(v) => drop(self.endpoints.insert(key.into(), v)),
        }
    }
}

pub fn run(names: &Names) {
    let (st, gateway) = (&names.st, &names.gateway);
    let addr: SocketAddr = match format!("{gateway}:53").parse() {
        Ok(a) => a,
        Err(e) => return error!("dns: {gateway}: {e}"),
    };
    match TcpListener::bind(addr) {
        Ok(l) => {
            let st = st.clone();
            std::thread::spawn(move || {
                for c in l.incoming().flatten() {
                    let st = st.clone();
                    std::thread::spawn(move || tcp(c, &st, addr.ip()));
                }
            });
        }
        Err(e) => warn!("dns: no TCP on {addr}: {e}"),
    }
    let sock = match UdpSocket::bind(addr) {
        Ok(s) => Arc::new(s),
        Err(e) => return error!("dns: cannot listen on {addr}: {e}"),
    };
    info!("cluster DNS on {addr}");
    // Read now, for the log to say where the other names go, or that they go nowhere.
    crate::resolvconf::upstreams();
    let mut buf = [0u8; 4096];
    loop {
        let Ok((n, from)) = sock.recv_from(&mut buf) else { continue };
        let q = &buf[..n];
        let local = answer(q, &st.lock().unwrap_or_else(|e| e.into_inner()));
        match local {
            Some(r) => {
                let r = if r.len() > 512 { truncated(q) } else { r };
                let _ = sock.send_to(&r, from);
            }
            None => {
                let (sock, q) = (sock.clone(), q.to_vec());
                std::thread::spawn(move || {
                    if let Some(r) = pass_on(&q, &others(addr.ip()), forward_udp) {
                        let _ = sock.send_to(&r, from);
                    }
                });
            }
        }
    }
}

/// The kube-dns Service's address to this server, for pods (from the bridge) and the node.
fn redirect(g: &State, gateway: &str) {
    let Some(ip) = g.services.get("kube-system/kube-dns").and_then(|v| v.address).map(|ip| ip.to_string()) else { return };
    if server().as_deref() == Some(&ip) {
        return;
    }
    let mut rules = String::from("*nat\n:KIB-DNS - [0:0]\n");
    for proto in ["udp", "tcp"] {
        rules.push_str(&format!("-A KIB-DNS -d {ip}/32 -p {proto} -m {proto} --dport 53 -j DNAT --to-destination {gateway}:53\n"));
    }
    rules.push_str("COMMIT\n");
    let ok = restore(&rules);
    for chain in ["PREROUTING", "OUTPUT"] {
        let present = std::process::Command::new("iptables").args(["-t", "nat", "-C", chain, "-j", "KIB-DNS"]).stderr(std::process::Stdio::null()).status().map_or(false, |s| s.success());
        if !present {
            match std::process::Command::new("iptables").args(["-t", "nat", "-I", chain, "1", "-j", "KIB-DNS"]).status() {
                Ok(s) if s.success() => {}
                Ok(s) => warn!("dns: the KIB-DNS chain not hooked into {chain}: iptables {s}"),
                Err(e) => warn!("dns: the KIB-DNS chain not hooked into {chain}: {e}"),
            }
        }
    }
    if ok {
        info!("cluster DNS: {ip} to {gateway}:53");
        *SERVER.write().unwrap_or_else(|e| e.into_inner()) = Some(ip);
    }
}

/// Replaces the KIB-DNS chain's rules, the other chains left alone.
fn restore(rules: &str) -> bool {
    use std::process::{Command, Stdio};
    let mut child = match Command::new("iptables-restore").arg("--noflush").stdin(Stdio::piped()).stderr(Stdio::piped()).spawn() {
        Ok(c) => c,
        Err(e) => {
            warn!("dns: iptables-restore: {e}");
            return false;
        }
    };
    if let Some(mut i) = child.stdin.take() {
        let _ = i.write_all(rules.as_bytes());
    }
    match child.wait_with_output() {
        Ok(o) if o.status.success() => true,
        Ok(o) => {
            warn!("dns: iptables-restore: {}", String::from_utf8_lossy(&o.stderr).trim());
            false
        }
        Err(e) => {
            warn!("dns: iptables-restore: {e}");
            false
        }
    }
}

/// The resolvers of the node, but this server (`me`) and the address it has in the cluster: a
/// node may be set to resolve the cluster's names too, and would ask itself without end.
fn others(me: IpAddr) -> Vec<SocketAddr> {
    let cluster: Option<IpAddr> = server().and_then(|s| s.parse().ok());
    crate::resolvconf::upstreams().into_iter().filter(|a| a.ip() != me && Some(a.ip()) != cluster).collect()
}

/// The answer to a query of a name outside the cluster: the first of the node's resolvers to
/// give one, asked in turn; SERVFAIL at once when it has none. No answer from any: none.
fn pass_on(q: &[u8], to: &[SocketAddr], ask: fn(&[u8], SocketAddr) -> Option<Vec<u8>>) -> Option<Vec<u8>> {
    if to.is_empty() {
        return parse(q).map(|qn| {
            let mut out = Vec::with_capacity(12 + qn.raw.len());
            header(&mut out, qn.id, qn.flags, 2, 0, 0);
            out[2] &= !0x04; // not this server's to say
            out.extend_from_slice(qn.raw);
            out
        });
    }
    let r = to.iter().find_map(|u| ask(q, *u));
    if r.is_none() {
        let what = parse(q).map_or_else(|| "a query".to_string(), |qn| format!("{} (type {})", qn.name, qn.qtype));
        debug!("dns: {what}: no answer from {to:?}");
        // Once in ten minutes: resolvers that are down leave every name unanswered.
        static TOLD: Mutex<Option<std::time::Instant>> = Mutex::new(None);
        let mut told = TOLD.lock().unwrap_or_else(|e| e.into_inner());
        if told.is_none_or(|t| t.elapsed() > Duration::from_secs(600)) {
            *told = Some(std::time::Instant::now());
            warn!("dns: {what}: no answer from the node's resolvers, {}", to.iter().map(|a| a.ip().to_string()).collect::<Vec<_>>().join(", "));
        }
    }
    r
}

fn tcp(mut c: TcpStream, st: &Shared, me: IpAddr) {
    let _ = c.set_read_timeout(Some(Duration::from_secs(10)));
    loop {
        let mut len = [0u8; 2];
        if c.read_exact(&mut len).is_err() {
            return;
        }
        let mut q = vec![0u8; u16::from_be_bytes(len) as usize];
        if c.read_exact(&mut q).is_err() {
            return;
        }
        let local = answer(&q, &st.lock().unwrap_or_else(|e| e.into_inner()));
        let Some(r) = local.or_else(|| pass_on(&q, &others(me), forward_tcp)) else { return };
        let mut out = (r.len() as u16).to_be_bytes().to_vec();
        out.extend_from_slice(&r);
        if c.write_all(&out).is_err() {
            return;
        }
    }
}

fn forward_udp(q: &[u8], upstream: SocketAddr) -> Option<Vec<u8>> {
    let s = UdpSocket::bind(if upstream.is_ipv6() { "[::]:0" } else { "0.0.0.0:0" }).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(3))).ok()?;
    // Connected: the answer is that resolver's, and one that does not listen is known at once.
    s.connect(upstream).ok()?;
    s.send(q).ok()?;
    let mut buf = [0u8; 4096];
    let n = s.recv(&mut buf).ok()?;
    Some(buf[..n].to_vec())
}

fn forward_tcp(q: &[u8], upstream: SocketAddr) -> Option<Vec<u8>> {
    let mut c = TcpStream::connect_timeout(&upstream, Duration::from_secs(3)).ok()?;
    c.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    let mut out = (q.len() as u16).to_be_bytes().to_vec();
    out.extend_from_slice(q);
    c.write_all(&out).ok()?;
    let mut len = [0u8; 2];
    c.read_exact(&mut len).ok()?;
    let mut r = vec![0u8; u16::from_be_bytes(len) as usize];
    c.read_exact(&mut r).ok()?;
    Some(r)
}

// ---- the protocol ----

const A: u16 = 1;
const CNAME: u16 = 5;
const SOA: u16 = 6;
const PTR: u16 = 12;
#[cfg(test)]
const AAAA: u16 = 28;
const SRV: u16 = 33;
const ANY: u16 = 255;

struct Question<'a> {
    id: u16,
    flags: u16,
    name: String,
    qtype: u16,
    /// The question's bytes as sent (name, type, class), copied into the answer.
    raw: &'a [u8],
}

fn parse(q: &[u8]) -> Option<Question<'_>> {
    if q.len() < 12 || u16::from_be_bytes([q[4], q[5]]) != 1 {
        return None;
    }
    let mut i = 12;
    // The labels in lower case, joined by dots.
    let mut name = String::with_capacity(q.len() - 12);
    loop {
        let n = *q.get(i)? as usize;
        if n == 0 {
            i += 1;
            break;
        }
        if n & 0xc0 != 0 {
            return None;
        }
        if i > 12 {
            name.push('.');
        }
        name.push_str(&String::from_utf8_lossy(q.get(i + 1..i + 1 + n)?));
        i += 1 + n;
    }
    name.make_ascii_lowercase();
    let qtype = u16::from_be_bytes([*q.get(i)?, *q.get(i + 1)?]);
    Some(Question { id: u16::from_be_bytes([q[0], q[1]]), flags: u16::from_be_bytes([q[2], q[3]]), name, qtype, raw: q.get(12..i + 4)? })
}

enum Rec {
    A(Ipv4Addr),
    Cname(String),
    Ptr(String),
    Srv { port: u16, target: String },
}

impl Rec {
    fn kind(&self) -> u16 {
        match self {
            Rec::A(_) => A,
            Rec::Cname(_) => CNAME,
            Rec::Ptr(_) => PTR,
            Rec::Srv { .. } => SRV,
        }
    }
}

enum Found {
    /// Records of the name (of any type: the asked ones are picked).
    Name(Vec<Rec>),
    NoName,
}

fn encode_name(out: &mut Vec<u8>, name: &str) {
    labels(out, name);
    out.push(0);
}

/// The labels of a name, without the root that ends it.
fn labels(out: &mut Vec<u8>, name: &str) {
    for l in name.trim_end_matches('.').split('.').filter(|l| !l.is_empty()) {
        out.push(l.len().min(63) as u8);
        out.extend_from_slice(&l.as_bytes()[..l.len().min(63)]);
    }
}

fn header(out: &mut Vec<u8>, id: u16, flags: u16, rcode: u16, an: u16, ns: u16) {
    // A response, authoritative, recursion desired copied, recursion available.
    let f = 0x8000 | 0x0400 | (flags & 0x7900) | 0x0080 | rcode;
    for v in [id, f, 1, an, ns, 0] {
        out.extend_from_slice(&v.to_be_bytes());
    }
}

/// A record of the question's name: `data` writes its contents, whose length is filled in after.
fn rr(out: &mut Vec<u8>, kind: u16, data: impl FnOnce(&mut Vec<u8>)) {
    out.extend_from_slice(&[0xc0, 0x0c]); // the question's name
    out.extend_from_slice(&kind.to_be_bytes());
    out.extend_from_slice(&1u16.to_be_bytes());
    out.extend_from_slice(&TTL.to_be_bytes());
    let at = out.len();
    out.extend_from_slice(&[0, 0]);
    data(out);
    let len = (out.len() - at - 2) as u16;
    out[at..at + 2].copy_from_slice(&len.to_be_bytes());
}

fn soa(out: &mut Vec<u8>, domain: &str) {
    rr(out, SOA, |d| {
        // ns.dns.<domain> and hostmaster.<domain>.
        labels(d, "ns.dns");
        encode_name(d, domain);
        labels(d, "hostmaster");
        encode_name(d, domain);
        for v in [1u32, 7200, 1800, 86400, TTL] {
            d.extend_from_slice(&v.to_be_bytes());
        }
    });
}

/// The answer to a query this server is the authority for; None to pass it on.
fn answer(q: &[u8], g: &State) -> Option<Vec<u8>> {
    let qn = parse(q)?;
    let found = lookup(&qn.name, g)?;
    let (rcode, recs) = match &found {
        Found::NoName => {
            debug!("dns: {} (type {}): no such name", qn.name, qn.qtype);
            (3, &[][..])
        }
        Found::Name(recs) => (0, &recs[..]),
    };
    // A CNAME answers every type; otherwise the records of the type asked.
    let asked = |r: &&Rec| r.kind() == CNAME || qn.qtype == ANY || r.kind() == qn.qtype;
    let an = recs.iter().filter(asked).count();
    // Without an answer, the zone's SOA says for how long there is none.
    let mut out = Vec::with_capacity(12 + qn.raw.len() + if an == 0 { 80 } else { an * 32 });
    header(&mut out, qn.id, qn.flags, rcode, an as u16, (an == 0) as u16);
    out.extend_from_slice(qn.raw);
    for r in recs.iter().filter(asked) {
        rr(&mut out, r.kind(), |d| match r {
            Rec::A(ip) => d.extend_from_slice(&ip.octets()),
            Rec::Cname(n) | Rec::Ptr(n) => encode_name(d, n),
            Rec::Srv { port, target } => {
                d.extend_from_slice(&0u16.to_be_bytes());
                d.extend_from_slice(&100u16.to_be_bytes());
                d.extend_from_slice(&port.to_be_bytes());
                encode_name(d, target);
            }
        });
    }
    if an == 0 {
        if rcode == 0 {
            trace!("dns: {} (type {}): no record of that type", qn.name, qn.qtype);
        }
        soa(&mut out, g.domain);
    } else {
        trace!("dns: {} (type {}): {an} records", qn.name, qn.qtype);
    }
    Some(out)
}

/// A reply too long for UDP: empty, with the truncated bit, for the client to ask over TCP.
fn truncated(q: &[u8]) -> Vec<u8> {
    let Some(qn) = parse(q) else { return Vec::new() };
    let mut out = Vec::with_capacity(12 + qn.raw.len());
    header(&mut out, qn.id, qn.flags | 0x0200, 0, 0, 0);
    out[2] |= 0x02;
    out.extend_from_slice(qn.raw);
    out
}

fn dashed(ip: &str) -> String {
    ip.replace('.', "-")
}

fn undashed(label: &str) -> Option<Ipv4Addr> {
    label.replace('-', ".").parse().ok()
}

/// The ready addresses of a Service's Endpoints: (ip, hostname).
fn addresses<'a>(g: &'a State, key: &str) -> impl Iterator<Item = (Ipv4Addr, Option<&'a str>)> {
    g.endpoints.get(key).into_iter().flat_map(|e| e.addresses.iter()).map(|(ip, h)| (*ip, h.as_deref()))
}

fn lookup(name: &str, g: &State) -> Option<Found> {
    if let Some(rev) = name.strip_suffix(".in-addr.arpa") {
        return reverse(rev, g);
    }
    // The zone itself, or a name under it.
    let rel = name.strip_suffix(g.domain)?;
    if !rel.is_empty() && !rel.ends_with('.') {
        return None;
    }
    let rel = rel.trim_end_matches('.');
    let l: Vec<&str> = if rel.is_empty() { Vec::new() } else { rel.split('.').collect() };
    let n = l.len();
    let has_ns = |ns: &str| g.services.keys().any(|k| k.strip_prefix(ns).map_or(false, |rest| rest.starts_with('/')));
    Some(match l.as_slice() {
        [] | ["svc"] | ["pod"] => Found::Name(Vec::new()),
        [ip, _ns, "pod"] => match undashed(ip) {
            Some(ip) => Found::Name(vec![Rec::A(ip)]),
            None => Found::NoName,
        },
        [ns, "svc"] if has_ns(ns) => Found::Name(Vec::new()),
        _ if n >= 3 && l[n - 1] == "svc" => {
            let (svc, ns) = (l[n - 3], l[n - 2]);
            let key = format!("{ns}/{svc}");
            let Some(sv) = g.services.get(key.as_str()) else { return Some(Found::NoName) };
            match &l[..n - 3] {
                [] => {
                    if let Some(name) = &sv.external {
                        Found::Name(vec![Rec::Cname(name.to_string())])
                    } else if sv.headless {
                        Found::Name(addresses(g, &key).map(|(ip, _)| Rec::A(ip)).collect())
                    } else {
                        Found::Name(sv.address.map(Rec::A).into_iter().collect())
                    }
                }
                [host] if sv.headless => {
                    // By its hostname, or by its address with dashes, written as the address prints.
                    let by_ip = undashed(host).filter(|ip| dashed(&ip.to_string()) == *host);
                    let ips: Vec<Rec> = addresses(g, &key).filter(|(ip, h)| *h == Some(*host) || Some(*ip) == by_ip).map(|(ip, _)| Rec::A(ip)).collect();
                    if ips.is_empty() { Found::NoName } else { Found::Name(ips) }
                }
                [port, proto] if port.starts_with('_') && proto.starts_with('_') => {
                    let (port, proto) = (&port[1..], proto[1..].to_ascii_uppercase());
                    let Some((name, _, number)) = sv.ports.iter().find(|p| p.0.eq_ignore_ascii_case(port) && p.1 == proto) else { return Some(Found::NoName) };
                    let fq = format!("{svc}.{ns}.svc.{}", g.domain);
                    if sv.headless {
                        // Each endpoint by its name, on the port of its Endpoints of that name.
                        let target_port = g.endpoints.get(key.as_str()).and_then(|e| e.ports.iter().find(|p| p.0 == *name)).map_or(*number, |p| p.1);
                        Found::Name(addresses(g, &key).map(|(ip, h)| Rec::Srv { port: target_port, target: match h {
                            Some(h) => format!("{h}.{fq}"),
                            None => format!("{}.{fq}", dashed(&ip.to_string())),
                        } }).collect())
                    } else {
                        Found::Name(vec![Rec::Srv { port: *number, target: fq }])
                    }
                }
                _ => Found::NoName,
            }
        }
        _ => Found::NoName,
    })
}

/// PTR: a Service's address to its name, a named endpoint's to its name; others pass on.
fn reverse(rev: &str, g: &State) -> Option<Found> {
    let mut o: Vec<&str> = rev.split('.').collect();
    if o.len() != 4 {
        return None;
    }
    o.reverse();
    let ip = o.join(".");
    // An address matches when the name spells it the way it prints.
    let addr = ip.parse::<Ipv4Addr>().ok().filter(|a| a.to_string() == ip)?;
    for (k, v) in &g.services {
        let (ns, name) = k.split_once('/')?;
        if v.address == Some(addr) {
            return Some(Found::Name(vec![Rec::Ptr(format!("{name}.{ns}.svc.{}", g.domain))]));
        }
        if v.headless {
            if let Some((_, h)) = addresses(g, k).find(|(a, _)| *a == addr) {
                return Some(Found::Name(vec![Rec::Ptr(match h {
                    Some(h) => format!("{h}.{name}.{ns}.svc.{}", g.domain),
                    None => format!("{}.{name}.{ns}.svc.{}", dashed(&ip), g.domain),
                })]));
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn query(name: &str, qtype: u16) -> Vec<u8> {
        let mut q = vec![0x12, 0x34, 0x01, 0x00, 0, 1, 0, 0, 0, 0, 0, 0];
        encode_name(&mut q, name);
        q.extend_from_slice(&qtype.to_be_bytes());
        q.extend_from_slice(&1u16.to_be_bytes());
        q
    }

    fn state() -> State {
        let mut g = State::default();
        g.keep("default/web".into(), Kept::of(&json!({"metadata": {"name": "web", "namespace": "default"}, "spec": {"clusterIP": "10.96.0.20", "ports": [{"name": "http", "port": 80, "protocol": "TCP"}]}}), false));
        g.keep("db/pg".into(), Kept::of(&json!({"metadata": {"name": "pg", "namespace": "db"}, "spec": {"clusterIP": "None", "ports": [{"name": "sql", "port": 5432}]}}), false));
        g.keep("default/ext".into(), Kept::of(&json!({"spec": {"type": "ExternalName", "externalName": "example.com"}}), false));
        g.keep("db/pg".into(), Kept::of(&json!({"subsets": [{"addresses": [{"ip": "10.90.1.5", "hostname": "pg-0"}, {"ip": "10.90.2.7"}], "ports": [{"name": "sql", "port": 5432}]}]}), true));
        g
    }

    fn ancount(r: &[u8]) -> u16 { u16::from_be_bytes([r[6], r[7]]) }
    fn rcode(r: &[u8]) -> u8 { r[3] & 0x0f }

    /// Told by the services' watch: a whole list replaces what was known, a change adds or removes.
    #[test]
    fn what_the_services_watch_says_is_answered() {
        let names = Names::new("10.90.0.1".into());
        let known = |name: &str| answer(&query(name, A), &names.st.lock().unwrap()).map(|r| (rcode(&r), ancount(&r)));
        let (web, pg) = ("web.default.svc.cluster.local", "pg.db.svc.cluster.local");
        assert_eq!(known(web), Some((3, 0)));
        let services = || { let g = state(); g.services.into_iter().map(|(k, v)| (k.into(), Kept::Service(v))).collect::<Vec<(String, Kept)>>() };
        let the_web = || services().into_iter().find(|(k, _)| k == "default/web").unwrap().1;
        names.listed(false, services());
        names.listed(true, state().endpoints.into_iter().map(|(k, v)| (k.into(), Kept::Endpoints(v))).collect());
        assert_eq!((known(web), known(pg)), (Some((0, 1)), Some((0, 2))));
        names.changed(true, "default/web".into(), the_web());
        assert_eq!(known(web), Some((3, 0)));
        names.changed(false, "default/web".into(), the_web());
        names.changed(false, "db/pg".into(), Kept::of(&json!({"subsets": [{"addresses": [{"ip": "10.90.1.5"}]}]}), true));
        assert_eq!((known(web), known(pg)), (Some((0, 1)), Some((0, 1))));
        names.changed(true, "db/pg".into(), Kept::of(&json!({}), true));
        assert_eq!((known(web), known(pg)), (Some((0, 1)), Some((0, 0))));
        // In a cluster of another domain too, which a new list does not change.
        names.st.lock().unwrap().domain = "k8s.corp";
        names.listed(false, services());
        assert_eq!((known("web.default.svc.k8s.corp"), known(web)), (Some((0, 1)), None));
        names.listed(false, Vec::new());
        assert_eq!(known("web.default.svc.k8s.corp"), Some((3, 0)));
    }

    #[test]
    fn names() {
        let g = state();
        let r = answer(&query("web.default.svc.cluster.local", A), &g).unwrap();
        assert_eq!((rcode(&r), ancount(&r)), (0, 1));
        assert_eq!(&r[r.len() - 4..], &[10, 96, 0, 20]);
        assert_eq!(ancount(&answer(&query("pg.db.svc.cluster.local", A), &g).unwrap()), 2);
        assert_eq!(ancount(&answer(&query("pg-0.pg.db.svc.cluster.local", A), &g).unwrap()), 1);
        assert_eq!(ancount(&answer(&query("10-90-2-7.pg.db.svc.cluster.local", A), &g).unwrap()), 1);
        assert_eq!(ancount(&answer(&query("_http._tcp.web.default.svc.cluster.local", SRV), &g).unwrap()), 1);
        assert_eq!(ancount(&answer(&query("_sql._tcp.pg.db.svc.cluster.local", SRV), &g).unwrap()), 2);
        assert_eq!(ancount(&answer(&query("ext.default.svc.cluster.local", A), &g).unwrap()), 1);
        assert_eq!(ancount(&answer(&query("10-1-2-3.default.pod.cluster.local", A), &g).unwrap()), 1);
        assert_eq!(rcode(&answer(&query("nope.default.svc.cluster.local", A), &g).unwrap()), 3);
        // A name of the zone without records of the type asked: no error, no answer.
        let r = answer(&query("web.default.svc.cluster.local", AAAA), &g).unwrap();
        assert_eq!((rcode(&r), ancount(&r)), (0, 0));
        assert_eq!(ancount(&answer(&query("20.0.96.10.in-addr.arpa", PTR), &g).unwrap()), 1);
        // Not ours: passed on.
        assert!(answer(&query("example.com", A), &g).is_none());
        assert!(answer(&query("web.default.svc.cluster.local.example.com", A), &g).is_none());
    }

    #[test]
    fn another_domain() {
        let mut g = state();
        g.domain = "k8s.corp.example";
        assert_eq!(ancount(&answer(&query("web.default.svc.k8s.corp.example", A), &g).unwrap()), 1);
        // The rest of that company's names, and the usual domain, are not this server's.
        for other in ["www.corp.example", "web.default.svc.cluster.local", "xk8s.corp.example"] {
            assert!(answer(&query(other, A), &g).is_none(), "{other}");
        }
        let mut name = Vec::new();
        encode_name(&mut name, "web.default.svc.k8s.corp.example");
        assert!(answer(&query("20.0.96.10.in-addr.arpa", PTR), &g).unwrap().ends_with(&name));
        assert!(answer(&query("_http._tcp.web.default.svc.k8s.corp.example", SRV), &g).unwrap().ends_with(&name));
    }

    /// The named port of its protocol, and the endpoints' own number of it for a headless Service.
    #[test]
    fn ports_by_name_and_protocol() {
        let mut g = state();
        let ports = json!([{"name": "dns", "port": 53, "protocol": "UDP"}, {"name": "dns-tcp", "port": 54}]);
        g.keep("default/ns".into(), Kept::of(&json!({"spec": {"clusterIP": "10.96.0.9", "ports": ports}}), false));
        g.keep("default/each".into(), Kept::of(&json!({"spec": {"clusterIP": "None", "ports": ports}}), false));
        g.keep("default/each".into(), Kept::of(&json!({"subsets": [{"addresses": [{"ip": "10.90.1.8", "hostname": ""}], "ports": [{"name": "dns-tcp", "port": 5354}, {"name": "dns", "port": 5353, "protocol": "UDP"}]}]}), true));
        let port = |name: &str| match lookup(&format!("{name}.default.svc.cluster.local"), &g) {
            Some(Found::Name(r)) => r.iter().map(|r| match r { Rec::Srv { port, target } => (*port, target.clone()), _ => panic!() }).next(),
            _ => None,
        };
        let at = |n: u16, host: &str| Some((n, format!("{host}.default.svc.cluster.local")));
        assert_eq!((port("_dns._udp.ns"), port("_DNS-tcp._tcp.ns")), (at(53, "ns"), at(54, "ns")));
        assert_eq!((port("_dns._tcp.ns"), port("_dns._sctp.ns"), port("_other._udp.ns")), (None, None, None));
        assert_eq!((port("_dns._udp.each"), port("_dns-tcp._tcp.each")), (at(5353, "10-90-1-8.each"), at(5354, "10-90-1-8.each")));
    }

    /// The answers on the wire, byte for byte.
    #[test]
    fn wire_format() {
        let g = state();
        let hex = |r: Vec<u8>| crate::util::hex(&r);
        let question = "037765620764656661756c740373766307636c7573746572056c6f63616c00";
        // One A record of the question's name, five seconds to live; in any case of letters.
        let a = format!("123485800001000100000000{question}00010001c00c000100010000000500040a600014");
        assert_eq!(hex(answer(&query("web.default.svc.cluster.local", A), &g).unwrap()), a);
        assert_eq!(parse(&query("WEB.Default.svc.CLUSTER.local", A)).unwrap().name, "web.default.svc.cluster.local");
        // No record of the type, and no such name: the zone's SOA, the second with NXDOMAIN.
        let soa = "c00c00060001000000050044026e7303646e7307636c7573746572056c6f63616c000a686f73746d617374657207636c7573746572056c6f63616c000000000100001c20000007080001518000000005";
        assert_eq!(hex(answer(&query("web.default.svc.cluster.local", AAAA), &g).unwrap()), format!("123485800001000000010000{question}001c0001{soa}"));
        assert_eq!(hex(answer(&query("nope.default.svc.cluster.local", A), &g).unwrap()),
            format!("123485830001000000010000046e6f70650764656661756c740373766307636c7573746572056c6f63616c0000010001{soa}"));
        // SRV of a headless Service: each endpoint by its hostname or its dashed address.
        assert_eq!(hex(answer(&query("_sql._tcp.pg.db.svc.cluster.local", SRV), &g).unwrap()), concat!("123485800001000200000000045f73716c045f7463700270670264620373766307636c7573746572056c6f63616c0000210001",
            "c00c002100010000000500240000006415380470672d300270670264620373766307636c7573746572056c6f63616c00",
            "c00c002100010000000500290000006415380931302d39302d322d370270670264620373766307636c7573746572056c6f63616c00"));
        assert_eq!(hex(answer(&query("ext.default.svc.cluster.local", A), &g).unwrap()),
            "123485800001000100000000036578740764656661756c740373766307636c7573746572056c6f63616c0000010001c00c0005000100000005000d076578616d706c6503636f6d00");
        assert_eq!(hex(answer(&query("20.0.96.10.in-addr.arpa", PTR), &g).unwrap()),
            "123485800001000100000000023230013002393602313007696e2d61646472046172706100000c0001c00c000c000100000005001f037765620764656661756c740373766307636c7573746572056c6f63616c00");
        // An endpoint by its address: only as the address prints, under its hostname when it has one.
        assert_eq!(ancount(&answer(&query("7.2.90.10.in-addr.arpa", PTR), &g).unwrap()), 1);
        assert!(answer(&query("07.2.90.10.in-addr.arpa", PTR), &g).is_none());
        assert_eq!(rcode(&answer(&query("10-90-02-7.pg.db.svc.cluster.local", A), &g).unwrap()), 3);
        assert_eq!(rcode(&answer(&query("10-90-1-5.pg.db.svc.cluster.local", A), &g).unwrap()), 0);
        // Too long for UDP: the question back, truncated.
        assert_eq!(hex(truncated(&query("web.default.svc.cluster.local", A))), format!("123487800001000000000000{question}00010001"));
        // Names beside the zone are not ours.
        assert!(answer(&query("xcluster.local", A), &g).is_none());
        assert_eq!(rcode(&answer(&query("cluster.local", A), &g).unwrap()), 0);
    }

    /// A resolver on this address that answers `n` queries with themselves, as responses.
    fn resolver(at: &str, n: usize) -> SocketAddr {
        let s = UdpSocket::bind(at).unwrap();
        let to = s.local_addr().unwrap();
        std::thread::spawn(move || for _ in 0..n {
            let mut buf = [0u8; 512];
            let (len, from) = s.recv_from(&mut buf).unwrap();
            buf[2] |= 0x80;
            s.send_to(&buf[..len], from).unwrap();
        });
        to
    }

    #[test]
    fn other_names_go_to_the_nodes_resolvers_only() {
        let q = query("example.com", A);
        let mut want = q.clone();
        want[2] |= 0x80;
        // One on loopback, and by IPv6 where the machine has it.
        assert_eq!(pass_on(&q, &[resolver("127.0.0.1:0", 1)], forward_udp), Some(want.clone()));
        if UdpSocket::bind("[::1]:0").is_ok() {
            assert_eq!(pass_on(&q, &[resolver("[::1]:0", 1)], forward_udp), Some(want.clone()));
        }
        // The first does not listen: the second is asked, at once.
        let gone = UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let t = std::time::Instant::now();
        assert_eq!(pass_on(&q, &[gone, resolver("127.0.0.1:0", 1)], forward_udp), Some(want));
        assert!(t.elapsed() < Duration::from_secs(2));
        // None at all: nobody is asked, and the pod is told so without waiting.
        let r = pass_on(&q, &[], |_, to| panic!("{to} was asked")).unwrap();
        assert_eq!((rcode(&r), ancount(&r), r[2] & 0x84), (2, 0, 0x80));
        assert_eq!(&r[12..], &q[12..]);
    }
}
