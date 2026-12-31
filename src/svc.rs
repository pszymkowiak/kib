//! Services on a node, kib's kube-proxy. Every TCP and UDP port of every Service
//! gets a listener on the node that spreads connections (UDP: clients) over the
//! ready addresses of its Endpoints, or keeps a client on one with ClientIP
//! affinity; an iptables DNAT rule sends the Service's ClusterIP and port to
//! that listener, from pods and from the node alike. NodePort and LoadBalancer
//! ports listen on their node port too.
use crate::client::Api;
use crate::node::follow;
use crate::obj::s;
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use std::io::{self, Write};
use std::net::{IpAddr, Shutdown, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

struct Proxy {
    stop: AtomicBool,
    backends: Mutex<Vec<SocketAddr>>,
    next: AtomicUsize,
    /// The port the listener got.
    port: u16,
    udp: bool,
    /// ClientIP session affinity: for how long a client keeps its backend; the choices.
    affinity: Mutex<Option<Duration>>,
    sticky: Mutex<HashMap<IpAddr, (SocketAddr, Instant)>>,
}

impl Proxy {
    /// The backend for a client: its own while affinity holds, else the next in turn.
    fn pick(&self, client: IpAddr, skip: usize) -> Option<SocketAddr> {
        let all = self.backends.lock().unwrap_or_else(|e| e.into_inner());
        if all.is_empty() {
            return None;
        }
        let affinity = *self.affinity.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ttl) = affinity {
            let mut st = self.sticky.lock().unwrap_or_else(|e| e.into_inner());
            if skip == 0 {
                if let Some((b, at)) = st.get(&client) {
                    if at.elapsed() < ttl && all.contains(b) {
                        let b = *b;
                        st.insert(client, (b, Instant::now()));
                        return Some(b);
                    }
                }
            }
            let b = all[self.next.fetch_add(1, SeqCst) % all.len()];
            st.insert(client, (b, Instant::now()));
            return Some(b);
        }
        Some(all[self.next.fetch_add(1, SeqCst) % all.len()])
    }

    /// Whether `backend` is still one of the ready addresses.
    fn has(&self, backend: &SocketAddr) -> bool {
        self.backends.lock().unwrap_or_else(|e| e.into_inner()).contains(backend)
    }
}

#[derive(Default)]
struct State {
    services: HashMap<String, Arc<Value>>,
    endpoints: HashMap<String, Arc<Value>>,
    /// EndpointSlices by their service (namespace/service-name), then by slice name.
    slices: HashMap<String, HashMap<String, Value>>,
    /// Keyed by service key and port name or number.
    live: HashMap<(String, String), Arc<Proxy>>,
    rules: String,
    /// The Services, the Endpoints and the EndpointSlices have each been listed.
    listed: [bool; 3],
    /// When the KIB-SERVICES chain was last seen hooked into the nat table, or hooked in.
    hooked: Option<Instant>,
}

/// Another who needs the Services and the Endpoints, told of each change (DELETED or not) and of
/// each whole list: one watch, and one copy, for both.
pub trait Also: Send + Sync {
    fn listed(&self, endpoints: bool, all: &HashMap<String, Arc<Value>>);
    fn changed(&self, endpoints: bool, ty: &str, key: &str, v: &Arc<Value>);
}

pub fn run(api: Api, gateway: String, also: Option<Arc<dyn Also>>) {
    let st = Arc::new(Mutex::new(State::default()));
    let _ = PROXY.set(Some(st.clone()));
    let (a, s1) = (api.clone(), st.clone());
    let (gw, also1) = (gateway.clone(), also.clone());
    std::thread::spawn(move || {
        follow(&a, "/api/v1/endpoints", |items| {
            let all = items.into_iter().map(|(_, v)| (key(&v), Arc::new(v))).collect();
            if let Some(also) = &also1 {
                also.listed(true, &all);
            }
            let mut g = s1.lock().unwrap_or_else(|e| e.into_inner());
            g.endpoints = all;
            g.listed[1] = true;
            sync(&mut g, &gw);
        }, |ty, _, v| {
            let (k, v) = (key(&v), Arc::new(v));
            if let Some(also) = &also1 {
                also.changed(true, ty, &k, &v);
            }
            let mut g = s1.lock().unwrap_or_else(|e| e.into_inner());
            if ty == "DELETED" {
                g.endpoints.remove(&k);
            } else {
                g.endpoints.insert(k, v);
            }
            sync(&mut g, &gw);
        });
    });
    let (a, s2) = (api.clone(), st.clone());
    let gw2 = gateway.clone();
    std::thread::spawn(move || {
        let svc_of = |v: &Value| format!("{}/{}", s(&v["metadata"]["namespace"]), s(&v["metadata"]["labels"]["kubernetes.io/service-name"]));
        follow(&a, "/apis/discovery.k8s.io/v1/endpointslices", |items| {
            let mut g = s2.lock().unwrap_or_else(|e| e.into_inner());
            g.slices.clear();
            g.listed[2] = true;
            for (_, v) in items {
                g.slices.entry(svc_of(&v)).or_default().insert(s(&v["metadata"]["name"]).to_string(), v);
            }
            sync(&mut g, &gw2);
        }, |ty, _, v| {
            let mut g = s2.lock().unwrap_or_else(|e| e.into_inner());
            let (svc, name) = (svc_of(&v), s(&v["metadata"]["name"]).to_string());
            if ty == "DELETED" {
                if let Some(m) = g.slices.get_mut(&svc) {
                    m.remove(&name);
                }
            } else {
                g.slices.entry(svc).or_default().insert(name, v);
            }
            sync(&mut g, &gw2);
        });
    });
    follow(&api, "/api/v1/services", |items| {
        let all = items.into_iter().map(|(_, v)| (key(&v), Arc::new(v))).collect();
        if let Some(also) = &also {
            also.listed(false, &all);
        }
        let mut g = st.lock().unwrap_or_else(|e| e.into_inner());
        g.services = all;
        g.listed[0] = true;
        sync(&mut g, &gateway);
    }, |ty, _, v| {
        let (k, v) = (key(&v), Arc::new(v));
        if let Some(also) = &also {
            also.changed(false, ty, &k, &v);
        }
        let mut g = st.lock().unwrap_or_else(|e| e.into_inner());
        if ty == "DELETED" {
            g.services.remove(&k);
        } else {
            g.services.insert(k, v);
        }
        sync(&mut g, &gateway);
    });
}

pub fn key(v: &Value) -> String {
    format!("{}/{}", s(&v["metadata"]["namespace"]), s(&v["metadata"]["name"]))
}

/// The ready addresses of a Service port, from its Endpoints.
fn backends(ep: Option<&Value>, port: &Value, single: bool) -> Vec<SocketAddr> {
    let mut out = Vec::new();
    for sub in ep.and_then(|e| e["subsets"].as_array()).into_iter().flatten() {
        let ports: Vec<&Value> = sub["ports"].as_array().into_iter().flatten().collect();
        let p = ports.iter().find(|p| (single && ports.len() == 1) || p["name"] == port["name"] || (p["name"].is_null() && port["name"].is_null()));
        let Some(n) = p.and_then(|p| p["port"].as_u64()) else { continue };
        for a in sub["addresses"].as_array().into_iter().flatten() {
            if let Ok(addr) = format!("{}:{n}", s(&a["ip"])).parse() {
                out.push(addr);
            }
        }
    }
    out
}

/// The ready addresses of a Service port, from its EndpointSlices.
fn slice_backends(slices: &HashMap<String, Value>, port: &Value, single: bool) -> Vec<SocketAddr> {
    let mut out = Vec::new();
    for sl in slices.values() {
        let ports: Vec<&Value> = sl["ports"].as_array().into_iter().flatten().collect();
        let p = ports.iter().find(|p| (single && ports.len() == 1) || p["name"] == port["name"] || (p["name"].is_null() && port["name"].is_null()) || (p["name"] == "" && port["name"].is_null()));
        let Some(n) = p.and_then(|p| p["port"].as_u64()) else { continue };
        for e in sl["endpoints"].as_array().into_iter().flatten().filter(|e| e["conditions"]["ready"] != false) {
            for a in e["addresses"].as_array().into_iter().flatten() {
                let ip = s(a);
                let text = if ip.contains(':') { format!("[{ip}]:{n}") } else { format!("{ip}:{n}") };
                if let Ok(addr) = text.parse::<SocketAddr>() {
                    if !out.contains(&addr) {
                        out.push(addr);
                    }
                }
            }
        }
    }
    out
}

/// What one Service port needs.
struct Want {
    backends: Vec<SocketAddr>,
    node_port: Option<u16>,
    address: std::net::Ipv4Addr,
    port: u16,
    /// As its number: 6, 17 or 132 (SCTP: the kernel's alone, no proxy here relays it).
    proto: u8,
    affinity: Option<Duration>,
}

/// Every port of every Service of this proxy, by the Service's key and the port's name.
fn wants(g: &State) -> HashMap<(String, String), Want> {
    let mut want = HashMap::new();
    for (k, svc) in &g.services {
        let spec = &svc["spec"];
        // An address only: what goes into iptables-restore's input is parsed, never copied as sent.
        let Ok(address) = s(&spec["clusterIP"]).parse::<std::net::Ipv4Addr>() else { continue };
        // The cluster DNS address is sent to this node's DNS server (dns.rs), not proxied.
        if spec["type"] == "ExternalName" || k == "kube-system/kube-dns" {
            continue;
        }
        let affinity = (spec["sessionAffinity"] == "ClientIP")
            .then(|| Duration::from_secs(spec["sessionAffinityConfig"]["clientIP"]["timeoutSeconds"].as_u64().unwrap_or(10800)));
        let all: Vec<&Value> = spec["ports"].as_array().into_iter().flatten().collect();
        for p in &all {
            let Some(proto) = crate::netpol::protocol(&p["protocol"]) else { continue };
            let id = format!("{}/{}", p["name"].as_str().map(String::from).unwrap_or_else(|| p["port"].to_string()), p["protocol"].as_str().unwrap_or("TCP"));
            let node_port = p["nodePort"].as_u64().filter(|_| spec["type"] != "ClusterIP").map(|n| n as u16);
            // The service's EndpointSlices, else (none yet) its Endpoints.
            let backends = match g.slices.get(k).filter(|m| !m.is_empty()) {
                Some(m) => slice_backends(m, p, all.len() == 1),
                None => backends(g.endpoints.get(k).map(|e| &**e), p, all.len() == 1),
            };
            want.insert((k.clone(), id), Want { backends, node_port, address, port: p["port"].as_u64().unwrap_or(0) as u16, proto, affinity });
        }
    }
    want
}

/// The proxy of this node, for the network policies: `None` inside when it is another's.
static PROXY: OnceLock<Option<Arc<Mutex<State>>>> = OnceLock::new();

/// The Services are proxied here by another than kib (kube-proxy).
pub fn another_does_it() {
    let _ = PROXY.set(None);
}

/// Every Service's port with its backends, for the kernel to take connections there itself, and the
/// ports of the proxies it stands in for (protocol, port). None until they are known.
pub fn wanted() -> Option<(Vec<crate::netpol::Service>, BTreeSet<(u8, u16)>)> {
    let Some(st) = PROXY.get()? else { return Some(Default::default()) };
    let g = st.lock().unwrap_or_else(|e| e.into_inner());
    if g.listed != [true; 3] {
        return None;
    }
    let mut l: Vec<crate::netpol::Service> = wants(&g).into_iter().map(|((k, id), w)| crate::netpol::Service {
        id: format!("{k}/{id}"), address: Some(w.address.into()), port: w.port, proto: w.proto, node_port: w.node_port, affinity: w.affinity.map(|t| t.as_secs().clamp(1, 86400) as u32),
        backends: {
            let mut b: Vec<(u32, u16)> = w.backends.iter().filter_map(|b| match b {
                SocketAddr::V4(b) => Some((u32::from(*b.ip()), b.port())),
                SocketAddr::V6(_) => None,
            }).collect();
            b.sort();
            b.dedup();
            b
        },
    }).collect();
    l.sort_by(|a, b| a.id.cmp(&b.id));
    Some((l, g.live.values().map(|p| (if p.udp { 17 } else { 6 }, p.port)).collect()))
}

fn sync(g: &mut State, gateway: &str) {
    let mut want = wants(g);
    want.retain(|_, w| w.proto != 132);
    g.live.retain(|id, proxy| {
        let keep = want.get(id).is_some_and(|w| (w.proto == 17) == proxy.udp && w.node_port.is_none_or(|n| n == proxy.port));
        if !keep {
            debug!("service {} port {}: the proxy on :{} stopped", id.0, id.1, proxy.port);
            proxy.stop.store(true, SeqCst);
            // Wakes the accept or receive loop so it can leave.
            if proxy.udp {
                let _ = UdpSocket::bind("127.0.0.1:0").and_then(|u| u.send_to(b"", ("127.0.0.1", proxy.port)));
            } else {
                let _ = TcpStream::connect(("127.0.0.1", proxy.port));
            }
        }
        keep
    });
    let mut rules = String::new();
    let mut ids: Vec<&(String, String)> = want.keys().collect();
    ids.sort();
    for id in ids {
        let Want { backends: be, node_port, address: cip, port, proto, affinity } = &want[id];
        let udp = &(*proto == 17);
        let proxy = match g.live.get(id) {
            Some(p) => p.clone(),
            None => {
                let made = if *udp {
                    UdpSocket::bind(("0.0.0.0", node_port.unwrap_or(0))).map(|u| (u.local_addr().map(|a| a.port()).unwrap_or(0), Err(u)))
                } else {
                    TcpListener::bind(("0.0.0.0", node_port.unwrap_or(0))).map(|l| (l.local_addr().map(|a| a.port()).unwrap_or(0), Ok(l)))
                };
                let (got, listener) = match made {
                    Ok(m) => m,
                    Err(e) => {
                        error!("service {} port {}: cannot listen: {e}", id.0, id.1);
                        continue;
                    }
                };
                let p = Arc::new(Proxy { stop: AtomicBool::new(false), backends: Mutex::new(Vec::new()), next: AtomicUsize::new(0), port: got, udp: *udp,
                    affinity: Mutex::new(None), sticky: Mutex::new(HashMap::new()) });
                let pc = p.clone();
                match listener {
                    Ok(l) => drop(std::thread::spawn(move || accept(l, &pc))),
                    Err(u) => drop(std::thread::spawn(move || udp_relay(u, &pc))),
                }
                debug!("service {} port {}: a proxy on :{got} for {cip}:{port}", id.0, id.1);
                g.live.insert(id.clone(), p.clone());
                p
            }
        };
        {
            let mut cur = proxy.backends.lock().unwrap_or_else(|e| e.into_inner());
            if *cur != *be {
                debug!("service {} port {}: {} backends {be:?}", id.0, id.1, be.len());
            }
            *cur = be.clone();
        }
        *proxy.affinity.lock().unwrap_or_else(|e| e.into_inner()) = *affinity;
        let proto = if *udp { "udp" } else { "tcp" };
        rules.push_str(&format!("-A KIB-SERVICES -d {cip}/32 -p {proto} -m {proto} --dport {port} -j DNAT --to-destination {gateway}:{}\n", proxy.port));
    }
    crate::netpol::services_changed();
    if rules != g.rules {
        let hook = hook_due(g.hooked, Instant::now());
        match iptables(&rules, hook) {
            Ok(()) => {
                debug!("services: {} iptables rules applied", rules.lines().count());
                g.rules = rules;
                if hook {
                    g.hooked = Some(Instant::now());
                }
            }
            Err(e) => warn!("services: {e}"),
        }
    }
}

/// Whether to look that the chain is hooked in: the first time, and again with a change of
/// the rules a minute or more after the last look, should something have unhooked it since.
/// Not with every change: each look is two runs of iptables.
fn hook_due(last: Option<Instant>, now: Instant) -> bool {
    last.map_or(true, |at| now.duration_since(at) >= Duration::from_secs(60))
}

/// Replaces the rules of the KIB-SERVICES chain at once and, with `hook`, hooks the chain in
/// where it is not.
fn iptables(rules: &str, hook: bool) -> Result<(), String> {
    let input = format!("*nat\n:KIB-SERVICES - [0:0]\n{rules}COMMIT\n");
    let mut child = Command::new("iptables-restore").arg("--noflush").stdin(Stdio::piped()).stderr(Stdio::piped()).spawn().map_err(|e| format!("iptables-restore: {e}"))?;
    child.stdin.take().map(|mut i| i.write_all(input.as_bytes()));
    let out = child.wait_with_output().map_err(|e| e.to_string())?;
    if !out.status.success() {
        return Err(format!("iptables-restore: {}", String::from_utf8_lossy(&out.stderr).trim()));
    }
    for chain in ["PREROUTING", "OUTPUT"].into_iter().filter(|_| hook) {
        let has = Command::new("iptables").args(["-t", "nat", "-C", chain, "-j", "KIB-SERVICES"]).stderr(Stdio::null()).status().map_or(false, |s| s.success());
        if !has {
            match Command::new("iptables").args(["-t", "nat", "-I", chain, "-j", "KIB-SERVICES"]).status() {
                Ok(s) if s.success() => info!("services: the KIB-SERVICES chain hooked into {chain}"),
                Ok(s) => warn!("services: the KIB-SERVICES chain not hooked into {chain}: iptables {s}"),
                Err(e) => warn!("services: the KIB-SERVICES chain not hooked into {chain}: {e}"),
            }
        }
    }
    Ok(())
}

fn accept(listener: TcpListener, proxy: &Arc<Proxy>) {
    for client in listener.incoming().flatten() {
        if proxy.stop.load(SeqCst) {
            return;
        }
        let proxy = proxy.clone();
        let _ = std::thread::Builder::new().stack_size(128 << 10).spawn(move || {
            let from = client.peer_addr().map(|a| a.ip()).unwrap_or(IpAddr::from([0, 0, 0, 0]));
            match connect(&proxy, from) {
                Some(backend) => relay(client, backend),
                None => debug!("services: a connection from {from} to :{}: no backend answered", proxy.port),
            }
        });
    }
}

/// A connection to one backend: the client's own, or the next in turn, skipping any that refuse.
fn connect(proxy: &Proxy, client: IpAddr) -> Option<TcpStream> {
    let n = proxy.backends.lock().unwrap_or_else(|e| e.into_inner()).len();
    (0..n).find_map(|i| TcpStream::connect_timeout(&proxy.pick(client, i)?, Duration::from_secs(2)).ok())
}

/// How long a UDP client may stay quiet before it is forgotten.
const FLOW_TTL: Duration = Duration::from_secs(60);

/// UDP: each client gets a socket to its backend, which relays the replies back to it;
/// a client quiet for a minute is forgotten.
fn udp_relay(sock: UdpSocket, proxy: &Arc<Proxy>) {
    let sock = Arc::new(sock);
    let flows: Arc<Mutex<HashMap<SocketAddr, (Arc<UdpSocket>, SocketAddr, Instant)>>> = Arc::default();
    let mut buf = vec![0u8; 65536];
    let mut swept = Instant::now();
    loop {
        let Ok((n, client)) = sock.recv_from(&mut buf) else { continue };
        if proxy.stop.load(SeqCst) {
            return;
        }
        let now = Instant::now();
        let mut f = flows.lock().unwrap_or_else(|e| e.into_inner());
        // The quiet clients go: all are looked at once a second, the one of this packet now.
        if now.duration_since(swept) >= Duration::from_secs(1) {
            swept = now;
            f.retain(|_, (_, _, at)| now.duration_since(*at) < FLOW_TTL);
        }
        let flow = match f.get_mut(&client) {
            Some(flow) if now.duration_since(flow.2) < FLOW_TTL && proxy.has(&flow.1) => {
                flow.2 = now;
                Some(flow.0.clone())
            }
            _ => proxy.pick(client.ip(), 0).and_then(|backend| {
                let up = Arc::new(UdpSocket::bind("0.0.0.0:0").ok()?);
                up.connect(backend).ok()?;
                let _ = up.set_read_timeout(Some(FLOW_TTL));
                f.insert(client, (up.clone(), backend, Instant::now()));
                let (up2, back, flows2) = (up.clone(), sock.clone(), flows.clone());
                let _ = std::thread::Builder::new().stack_size(128 << 10).spawn(move || {
                    let mut b = vec![0u8; 65536];
                    while let Ok(n) = up2.recv(&mut b) {
                        let _ = back.send_to(&b[..n], client);
                    }
                    flows2.lock().unwrap_or_else(|e| e.into_inner()).remove(&client);
                });
                Some(up)
            }),
        };
        drop(f);
        if let Some(up) = flow {
            let _ = up.send(&buf[..n]);
        }
    }
}

fn relay(client: TcpStream, backend: TcpStream) {
    let _ = (client.set_nodelay(true), backend.set_nodelay(true));
    let (client, backend) = (Arc::new(client), Arc::new(backend));
    let (c2, b2) = (client.clone(), backend.clone());
    let _ = std::thread::Builder::new().stack_size(128 << 10).spawn(move || {
        pump(&c2, &b2);
        let _ = b2.shutdown(Shutdown::Write);
    });
    pump(&backend, &client);
    let _ = client.shutdown(Shutdown::Write);
}

/// Copies one way until the end of `from`. The buffer starts small, as most connections
/// carry little, and grows with reads that fill it, so that a bulk transfer moves 64 KiB
/// per pair of system calls.
fn pump(mut from: &TcpStream, mut to: &TcpStream) {
    use std::io::Read;
    let mut buf = vec![0u8; PUMP_MIN];
    loop {
        match from.read(&mut buf) {
            Ok(0) => return,
            Ok(n) => {
                if to.write_all(&buf[..n]).is_err() {
                    return;
                }
                if n == buf.len() && n < PUMP_MAX {
                    buf = vec![0u8; n * 2];
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(_) => return,
        }
    }
}

const PUMP_MIN: usize = 8 << 10;
const PUMP_MAX: usize = 64 << 10;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn affinity_keeps_a_client_on_its_backend() {
        let p = Proxy { stop: AtomicBool::new(false), backends: Mutex::new(vec!["10.0.0.1:80".parse().unwrap(), "10.0.0.2:80".parse().unwrap()]),
            next: AtomicUsize::new(0), port: 0, udp: false, affinity: Mutex::new(Some(Duration::from_secs(60))), sticky: Mutex::new(HashMap::new()) };
        let (a, b) = (IpAddr::from([10, 90, 0, 5]), IpAddr::from([10, 90, 0, 6]));
        let first = p.pick(a, 0);
        assert!((0..10).all(|_| p.pick(a, 0) == first));
        assert_ne!(p.pick(b, 0), first);
        *p.affinity.lock().unwrap() = None;
        assert_ne!(p.pick(a, 0), p.pick(a, 0));
    }

    #[test]
    fn backends_follow_port_names() {
        let ep = json!({"subsets": [{"addresses": [{"ip": "10.90.0.2"}, {"ip": "10.90.1.2"}], "ports": [{"name": "http", "port": 80}, {"name": "m", "port": 9090}]}]});
        let got = backends(Some(&ep), &json!({"name": "m", "port": 90}), false);
        assert_eq!(got, vec!["10.90.0.2:9090".parse().unwrap(), "10.90.1.2:9090".parse().unwrap()]);
        let single = json!({"subsets": [{"addresses": [{"ip": "10.90.0.2"}], "ports": [{"port": 8080}]}]});
        assert_eq!(backends(Some(&single), &json!({"port": 80}), true), vec!["10.90.0.2:8080".parse().unwrap()]);
        assert!(backends(None, &json!({"port": 80}), true).is_empty());
    }

    #[test]
    fn relay_carries_both_ways_and_passes_the_end_on() {
        use std::io::Read;
        let front = TcpListener::bind("127.0.0.1:0").unwrap();
        let back = TcpListener::bind("127.0.0.1:0").unwrap();
        let (fa, ba) = (front.local_addr().unwrap(), back.local_addr().unwrap());
        std::thread::spawn(move || {
            let (c, _) = front.accept().unwrap();
            relay(c, TcpStream::connect(ba).unwrap());
        });
        // The backend answers only once the client's end has come through: all it got, twice.
        std::thread::spawn(move || {
            let (mut c, _) = back.accept().unwrap();
            let mut all = Vec::new();
            c.read_to_end(&mut all).unwrap();
            c.write_all(&all).unwrap();
            c.write_all(&all).unwrap();
        });
        // More than the largest buffer, so that every size of it is gone through.
        let sent: Vec<u8> = (0..5 * PUMP_MAX + 123).map(|i| (i * 31 % 251) as u8).collect();
        let mut c = TcpStream::connect(fa).unwrap();
        c.write_all(&sent).unwrap();
        c.shutdown(Shutdown::Write).unwrap();
        let mut got = Vec::new();
        c.read_to_end(&mut got).unwrap();
        assert_eq!(got.len(), 2 * sent.len());
        assert!(got[..sent.len()] == sent[..] && got[sent.len()..] == sent[..]);
    }

    #[test]
    fn udp_clients_get_their_own_replies() {
        let back = UdpSocket::bind("127.0.0.1:0").unwrap();
        let ba = back.local_addr().unwrap();
        // The backend answers each datagram with it and the port it came from: one per client.
        std::thread::spawn(move || {
            let mut b = [0u8; 64];
            while let Ok((n, from)) = back.recv_from(&mut b) {
                let _ = back.send_to(format!("{} {}", String::from_utf8_lossy(&b[..n]), from.port()).as_bytes(), from);
            }
        });
        let sock = UdpSocket::bind("127.0.0.1:0").unwrap();
        let fa = sock.local_addr().unwrap();
        let proxy = Arc::new(Proxy { stop: AtomicBool::new(false), backends: Mutex::new(vec![ba]), next: AtomicUsize::new(0), port: fa.port(), udp: true,
            affinity: Mutex::new(None), sticky: Mutex::new(HashMap::new()) });
        std::thread::spawn(move || udp_relay(sock, &proxy));
        let ask = |c: &UdpSocket, text: &str| {
            let mut b = [0u8; 64];
            c.send_to(text.as_bytes(), fa).unwrap();
            let (n, from) = c.recv_from(&mut b).unwrap();
            assert_eq!(from, fa);
            String::from_utf8_lossy(&b[..n]).into_owned()
        };
        let (c1, c2) = (UdpSocket::bind("127.0.0.1:0").unwrap(), UdpSocket::bind("127.0.0.1:0").unwrap());
        for c in [&c1, &c2] {
            c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        }
        let (a1, a2) = (ask(&c1, "one"), ask(&c2, "two"));
        assert!(a1.starts_with("one ") && a2.starts_with("two "));
        // Each client keeps its socket to the backend, and the two differ.
        assert_ne!(a1.split(' ').nth(1), a2.split(' ').nth(1));
        assert_eq!(ask(&c1, "one"), a1);
        assert_eq!(ask(&c2, "two"), a2);
    }

    #[test]
    fn the_chain_is_looked_for_once_then_once_a_minute() {
        let now = Instant::now();
        assert!(hook_due(None, now));
        assert!(!hook_due(Some(now), now) && !hook_due(Some(now), now + Duration::from_secs(59)));
        assert!(hook_due(Some(now), now + Duration::from_secs(60)));
    }

}
