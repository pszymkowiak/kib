//! Services on a node, kib's kube-proxy. Every TCP and UDP port of every Service
//! gets a listener on the node that spreads connections (UDP: clients) over the
//! ready addresses of its Endpoints, or keeps a client on one with ClientIP
//! affinity; an iptables DNAT rule sends the Service's ClusterIP and port to
//! that listener, from pods and from the node alike. NodePort and LoadBalancer
//! ports listen on their node port too. `relay.rs` has the listeners and the connections; here is
//! which there are to be, and where they lead.
//!
//! A node knows all of the cluster's Services: of each only what this needs is kept, and a change
//! is worked out for the Service it is of alone.
mod relay;

use crate::client::Api;
use crate::netpol::protocol;
use crate::node::follow_pages;
use crate::obj::s;
use relay::{Front, Relay};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::Write;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

const UDP: u8 = 17;
/// The kernel's alone (see netpol.rs): no proxy here relays it.
const SCTP: u8 = 132;

/// A Service, and what is behind it.
#[derive(Default)]
struct Known {
    /// Its ClusterIP; None when it is not this proxy's, or not known yet.
    address: Option<Ipv4Addr>,
    affinity: Option<Duration>,
    ports: Vec<Port>,
    endpoints: Vec<Group>,
    /// Its EndpointSlices, by their names.
    slices: Vec<(Box<str>, Group)>,
}

/// One of its ports.
struct Port {
    /// Empty for the only one of a Service that does not name it.
    name: Box<str>,
    port: u16,
    /// As its number: 6, 17 or 132.
    proto: u8,
    node_port: Option<u16>,
    /// The ready ones, in order.
    backends: Arc<[SocketAddr]>,
    front: Option<Arc<Front>>,
}

/// Ready addresses that all listen on the same ports: an EndpointSlice, or a subset of Endpoints.
struct Group {
    ports: Box<[(Box<str>, u16)]>,
    addresses: Box<[IpAddr]>,
}

impl Known {
    /// Of that name, instead of the one it had.
    fn has_slice(&mut self, name: Box<str>, now: Option<Group>) {
        self.slices.retain(|(n, _)| *n != name);
        self.slices.extend(now.map(|g| (name, g)));
    }
}

impl Port {
    /// Its name or number, and its protocol: another port of that is the same one, changed.
    fn id(&self) -> String {
        let proto = match self.proto {
            UDP => "UDP",
            SCTP => "SCTP",
            _ => "TCP",
        };
        if self.name.is_empty() { format!("{}/{proto}", self.port) } else { format!("{}/{proto}", self.name) }
    }
}

struct State {
    /// The pod network's address of this node, where the listeners are reached.
    gateway: String,
    relay: Arc<Relay>,
    /// By namespace/name.
    known: BTreeMap<String, Known>,
    /// The Services, the Endpoints and the EndpointSlices have each been listed.
    listed: [bool; 3],
    /// Those with a port that could not be listened on: tried again at the next change.
    unheard: BTreeSet<String>,
    /// Something changed for the network policies; the iptables rules are of other listeners.
    changed: bool,
    stale: bool,
    /// When the KIB-SERVICES chain was last seen hooked into the nat table, or hooked in.
    hooked: Option<Instant>,
}

/// Another who needs the Services and the Endpoints, told of each change (DELETED or not) and of
/// each whole list: one watch for both.
pub trait Also: Send + Sync {
    fn listed(&self, endpoints: bool, all: &HashMap<String, Arc<Value>>);
    fn changed(&self, endpoints: bool, ty: &str, key: &str, v: &Arc<Value>);
}

pub fn run(api: Api, gateway: String, also: Option<Arc<dyn Also>>) {
    let relay = loop {
        match Relay::start() {
            Ok(r) => break r,
            Err(e) => error!("services: no proxy: {e}; tried again in 5 s"),
        }
        std::thread::sleep(Duration::from_secs(5));
    };
    let st = Arc::new(Mutex::new(State::new(gateway, relay)));
    let _ = PROXY.set(Some(st.clone()));
    let (a, s1, also1) = (api.clone(), st.clone(), also.clone());
    std::thread::spawn(move || follow(&a, "/api/v1/endpoints", also1.as_deref().map(|a| (a, true)), &|v| (key(v), subsets(v)), &mut |all| change(&s1, |g| {
        g.known.values_mut().for_each(|k| k.endpoints = Vec::new());
        for (key, l) in all {
            g.known.entry(key).or_default().endpoints = l;
        }
        g.listed(1);
    }), &mut |gone, (key, l)| change(&s1, |g| {
        g.known.entry(key.clone()).or_default().endpoints = if gone { Vec::new() } else { l };
        g.settle(&key);
    })));
    let (a, s2) = (api.clone(), st.clone());
    std::thread::spawn(move || follow(&a, "/apis/discovery.k8s.io/v1/endpointslices", None, &slice, &mut |all| change(&s2, |g| {
        g.known.values_mut().for_each(|k| k.slices = Vec::new());
        for (key, name, l) in all {
            g.known.entry(key).or_default().has_slice(name, Some(l));
        }
        g.listed(2);
    }), &mut |gone, (key, name, l)| change(&s2, |g| {
        g.known.entry(key.clone()).or_default().has_slice(name, Some(l).filter(|_| !gone));
        g.settle(&key);
    })));
    follow(&api, "/api/v1/services", also.as_deref().map(|a| (a, false)), &|v| (key(v), service(v)), &mut |all| change(&st, |g| {
        let mut all: HashMap<String, Known> = all.into_iter().collect();
        let keys: BTreeSet<String> = g.known.keys().chain(all.keys()).cloned().collect();
        for key in keys {
            let now = all.remove(&key).unwrap_or_default();
            g.is_now(&key, now);
        }
        g.listed(0);
    }), &mut |gone, (key, now)| change(&st, |g| {
        g.is_now(&key, if gone { Known::default() } else { now });
        g.settle(&key);
    }));
}

/// Lists, then watches, what `read` keeps of the objects at `path`: `listed` gets it whole, `changed`
/// each one that comes, or is gone. `also` is told first.
fn follow<T>(api: &Api, path: &str, also: Option<(&dyn Also, bool)>, read: &dyn Fn(&Value) -> T, listed: &mut dyn FnMut(Vec<T>), changed: &mut dyn FnMut(bool, T)) {
    let (mut all, mut told) = (Vec::new(), HashMap::new());
    follow_pages(api, path, |page, last| {
        for (_, v) in page {
            all.push(read(&v));
            if let Some((_, endpoints)) = also {
                told.insert(key(&v), Arc::new(for_names(&v, endpoints)));
            }
        }
        if last {
            let told = std::mem::take(&mut told);
            if let Some((also, endpoints)) = also {
                also.listed(endpoints, &told);
            }
            listed(std::mem::take(&mut all));
        }
    }, |ty, _, v| {
        if let Some((also, endpoints)) = also {
            also.changed(endpoints, ty, &key(&v), &Arc::new(for_names(&v, endpoints)));
        }
        changed(ty == "DELETED", read(&v));
    });
}

/// Changes what is known, and has the kernel follow.
fn change(st: &Mutex<State>, f: impl FnOnce(&mut State)) {
    let mut g = st.lock().unwrap_or_else(|e| e.into_inner());
    let unheard = std::mem::take(&mut g.unheard);
    f(&mut g);
    for key in unheard {
        g.settle(&key);
    }
    if std::mem::take(&mut g.changed) {
        crate::netpol::services_changed();
    }
    if g.stale {
        g.apply();
    }
}

pub fn key(v: &Value) -> String {
    format!("{}/{}", s(&v["metadata"]["namespace"]), s(&v["metadata"]["name"]))
}

/// What names are answered from (dns.rs) of a Service or its Endpoints: each node keeps it of all.
fn for_names(v: &Value, endpoints: bool) -> Value {
    let only = |v: &Value, fields: &[&str]| Value::Object(fields.iter().filter_map(|f| Some((f.to_string(), v.get(*f)?.clone()))).collect());
    let each = |l: &Value, fields: &[&str]| Value::Array(l.as_array().into_iter().flatten().map(|v| only(v, fields)).collect());
    if endpoints {
        let group = |l: &Value| json!({"addresses": each(&l["addresses"], &["ip", "hostname"]), "ports": each(&l["ports"], &["name", "port"])});
        return json!({"subsets": v["subsets"].as_array().into_iter().flatten().map(group).collect::<Vec<_>>()});
    }
    let mut spec = only(&v["spec"], &["type", "clusterIP", "externalName"]);
    spec["ports"] = each(&v["spec"]["ports"], &["name", "port", "protocol"]);
    json!({"spec": spec})
}

/// A Service as the API has it, nothing behind it yet.
fn service(v: &Value) -> Known {
    let spec = &v["spec"];
    // An address only: what goes into iptables-restore's input is parsed, never copied as sent.
    let address = s(&spec["clusterIP"]).parse().ok()
        // The cluster DNS address is sent to this node's DNS server (dns.rs), not proxied.
        .filter(|_| spec["type"] != "ExternalName" && !(v["metadata"]["namespace"] == "kube-system" && v["metadata"]["name"] == "kube-dns"));
    if address.is_none() {
        return Known::default();
    }
    let affinity = (spec["sessionAffinity"] == "ClientIP")
        .then(|| Duration::from_secs(spec["sessionAffinityConfig"]["clientIP"]["timeoutSeconds"].as_u64().unwrap_or(10800)));
    let ports = spec["ports"].as_array().into_iter().flatten().filter_map(|p| Some(Port {
        name: s(&p["name"]).into(),
        port: p["port"].as_u64().unwrap_or(0) as u16,
        proto: protocol(&p["protocol"])?,
        node_port: p["nodePort"].as_u64().filter(|_| spec["type"] != "ClusterIP").map(|n| n as u16),
        backends: Arc::default(),
        front: None,
    })).collect();
    Known { address, affinity, ports, ..Default::default() }
}

fn ports(l: &Value) -> Box<[(Box<str>, u16)]> {
    l.as_array().into_iter().flatten().filter_map(|p| Some((s(&p["name"]).into(), p["port"].as_u64()? as u16))).collect()
}

/// The ready addresses of Endpoints.
fn subsets(v: &Value) -> Vec<Group> {
    v["subsets"].as_array().into_iter().flatten().map(|l| Group {
        ports: ports(&l["ports"]),
        addresses: l["addresses"].as_array().into_iter().flatten().filter_map(|a| s(&a["ip"]).parse().ok()).collect(),
    }).collect()
}

/// Those of an EndpointSlice, with its Service and its name.
fn slice(v: &Value) -> (String, Box<str>, Group) {
    let ready = v["endpoints"].as_array().into_iter().flatten().filter(|e| e["conditions"]["ready"] != false);
    let addresses = ready.flat_map(|e| e["addresses"].as_array().into_iter().flatten()).filter_map(|a| s(a).parse().ok()).collect();
    (format!("{}/{}", s(&v["metadata"]["namespace"]), s(&v["metadata"]["labels"]["kubernetes.io/service-name"])), s(&v["metadata"]["name"]).into(), Group { ports: ports(&v["ports"]), addresses })
}

/// The ready addresses of a Service's port, in order; `single` when it is its only one.
fn backends<'a>(groups: impl Iterator<Item = &'a Group>, name: &str, single: bool) -> Vec<SocketAddr> {
    let mut out = Vec::new();
    for g in groups {
        let port = g.ports.iter().find(|(n, _)| single && g.ports.len() == 1 || **n == *name);
        out.extend(port.into_iter().flat_map(|(_, port)| g.addresses.iter().map(|a| SocketAddr::new(*a, *port))));
    }
    out.sort_unstable();
    out.dedup();
    out
}

impl State {
    fn new(gateway: String, relay: Arc<Relay>) -> State {
        State { gateway, relay, known: BTreeMap::new(), listed: [false; 3], unheard: BTreeSet::new(), changed: false, stale: false, hooked: None }
    }

    /// A Service is what `now` says, the listeners of the ports it still has kept.
    fn is_now(&mut self, key: &str, mut now: Known) {
        let k = self.known.entry(key.to_string()).or_default();
        let moved = k.address != now.address;
        self.changed |= moved || k.affinity != now.affinity || k.ports.len() != now.ports.len();
        for p in &mut now.ports {
            let Some(was) = k.ports.iter_mut().find(|w| w.name == p.name && w.proto == p.proto && (!p.name.is_empty() || w.port == p.port)) else {
                self.changed = true;
                continue;
            };
            p.backends = was.backends.clone();
            // On its node port, or on any if it has none now nor had one: that one is closed.
            p.front = was.front.take_if(|f| p.node_port.map_or(was.node_port.is_none(), |n| n == f.port));
            self.changed |= was.port != p.port || was.node_port != p.node_port;
            self.stale |= p.front.is_some() && (moved || was.port != p.port);
        }
        (k.address, k.affinity) = (now.address, now.affinity);
        for was in std::mem::replace(&mut k.ports, now.ports) {
            if let Some(f) = &was.front {
                debug!("service {key} port {}: the proxy on :{} stopped", was.id(), f.port);
                self.relay.close(f);
                (self.changed, self.stale) = (true, true);
            }
        }
    }

    /// Each port of a Service has a listener, which leads to its backends.
    fn settle(&mut self, key: &str) {
        let Some(k) = self.known.get_mut(key) else { return };
        let single = k.ports.len() == 1;
        for p in &mut k.ports {
            // The Service's EndpointSlices, else (none yet) its Endpoints.
            let ready = if k.slices.is_empty() { backends(k.endpoints.iter(), &p.name, single) } else { backends(k.slices.iter().map(|(_, g)| g), &p.name, single) };
            if *p.backends != *ready {
                debug!("service {key} port {}: {} backends {ready:?}", p.id(), ready.len());
                p.backends = ready.into();
                self.changed = true;
            }
            if p.front.is_none() && p.proto != SCTP {
                match self.relay.open(p.proto == UDP, p.node_port.unwrap_or(0)) {
                    Ok(f) => {
                        debug!("service {key} port {}: a proxy on :{} for {:?}:{}", p.id(), f.port, k.address, p.port);
                        p.front = Some(f);
                        (self.changed, self.stale) = (true, true);
                    }
                    Err(e) => {
                        error!("service {key} port {}: cannot listen: {e}", p.id());
                        self.unheard.insert(key.to_string());
                    }
                }
            }
            if let Some(f) = &p.front {
                f.leads_to(&p.backends, k.affinity);
            }
        }
        if k.address.is_none() && k.endpoints.is_empty() && k.slices.is_empty() {
            self.known.remove(key);
        }
    }

    /// All the Services, their Endpoints or their EndpointSlices are known now.
    fn listed(&mut self, which: usize) {
        self.listed[which] = true;
        // Who waits for all three goes on, even if this one says nothing new.
        self.changed = true;
        for key in self.known.keys().cloned().collect::<Vec<_>>() {
            self.settle(&key);
        }
    }

    /// The iptables rules that send each Service's address and port to its listener.
    fn rules(&self) -> String {
        let mut rules = String::new();
        for k in self.known.values() {
            let Some(address) = k.address else { continue };
            for (p, f) in k.ports.iter().filter_map(|p| Some((p, p.front.as_ref()?))) {
                let proto = if p.proto == UDP { "udp" } else { "tcp" };
                rules.push_str(&format!("-A KIB-SERVICES -d {address}/32 -p {proto} -m {proto} --dport {} -j DNAT --to-destination {}:{}\n", p.port, self.gateway, f.port));
            }
        }
        rules
    }

    fn apply(&mut self) {
        let (rules, hook) = (self.rules(), hook_due(self.hooked, Instant::now()));
        match iptables(&rules, hook) {
            Ok(()) => {
                debug!("services: {} iptables rules applied", rules.lines().count());
                self.stale = false;
                if hook {
                    self.hooked = Some(Instant::now());
                }
            }
            Err(e) => warn!("services: {e}"),
        }
    }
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
    let (mut l, mut proxies) = (Vec::new(), BTreeSet::new());
    for (key, k) in &g.known {
        let Some(address) = k.address else { continue };
        for p in &k.ports {
            l.push(crate::netpol::Service {
                id: format!("{key}/{}", p.id()), address: Some(address.into()), port: p.port, proto: p.proto, node_port: p.node_port, affinity: k.affinity.map(|t| t.as_secs().clamp(1, 86400) as u32),
                backends: p.backends.iter().filter_map(|b| match b {
                    SocketAddr::V4(b) => Some((u32::from(*b.ip()), b.port())),
                    SocketAddr::V6(_) => None,
                }).collect(),
            });
            proxies.extend(p.front.as_ref().map(|f| (p.proto, f.port)));
        }
    }
    l.sort_by(|a, b| a.id.cmp(&b.id));
    Some((l, proxies))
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

#[cfg(test)]
mod tests {
    use super::*;

    fn at(a: &str) -> SocketAddr {
        a.parse().unwrap()
    }

    #[test]
    fn backends_follow_port_names() {
        let ep = subsets(&json!({"subsets": [{"addresses": [{"ip": "10.90.1.2"}, {"ip": "10.90.0.2"}], "ports": [{"name": "http", "port": 80}, {"name": "m", "port": 9090}]}]}));
        assert_eq!(backends(ep.iter(), "m", false), [at("10.90.0.2:9090"), at("10.90.1.2:9090")]);
        assert!(backends(ep.iter(), "other", false).is_empty());
        // The only port of a Service is the only port of its pods, whatever their names.
        let single = subsets(&json!({"subsets": [{"addresses": [{"ip": "10.90.0.2"}], "ports": [{"port": 8080}]}]}));
        assert_eq!(backends(single.iter(), "http", true), [at("10.90.0.2:8080")]);
        assert!(backends([].iter(), "", true).is_empty());
        // Of slices: the ready ones, each once.
        let of = |ips: Value, ready: Value| slice(&json!({"metadata": {"namespace": "a", "name": "s", "labels": {"kubernetes.io/service-name": "web"}}, "ports": [{"name": "", "port": 80}], "endpoints": [{"addresses": ips, "conditions": ready}]}));
        let l = [of(json!(["10.90.0.3", "fd00::1"]), json!({})), of(json!(["10.90.0.3"]), json!({"ready": true})), of(json!(["10.90.0.4"]), json!({"ready": false}))];
        assert_eq!((l[0].0.as_str(), &*l[0].1), ("a/web", "s"));
        assert_eq!(backends(l.iter().map(|l| &l.2), "", false), [at("10.90.0.3:80"), at("[fd00::1]:80")]);
    }

    fn web(more: Value) -> Value {
        let mut spec = json!({"type": "NodePort", "clusterIP": "10.96.0.9", "ports": [{"name": "http", "port": 80}, {"name": "dns", "port": 53, "protocol": "UDP"}, {"name": "s", "port": 9, "protocol": "SCTP"}]});
        spec.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        json!({"metadata": {"namespace": "a", "name": "web"}, "spec": spec})
    }

    /// Only what changed of a Service is done anew: its listeners outlive its other changes.
    #[test]
    fn a_change_is_worked_out_for_its_service_alone() {
        let mut g = State::new("10.90.0.1".into(), Relay::start().unwrap());
        fn seen(g: &mut State) -> (bool, bool) {
            (std::mem::take(&mut g.changed), std::mem::take(&mut g.stale))
        }
        let fronts = |g: &State| -> Vec<u16> { g.known["a/web"].ports.iter().filter_map(|p| Some(p.front.as_ref()?.port)).collect() };
        let is = |g: &mut State, v: &Value| {
            g.is_now("a/web", service(v));
            g.settle("a/web");
        };
        // What is behind it may be known first.
        g.known.entry("a/web".into()).or_default().endpoints = subsets(&json!({"subsets": [{"addresses": [{"ip": "10.90.0.2"}], "ports": [{"name": "http", "port": 8080}]}]}));
        g.settle("a/web");
        assert_eq!(seen(&mut g), (false, false));
        is(&mut g, &web(json!({})));
        assert_eq!(seen(&mut g), (true, true));
        let had = fronts(&g);
        assert_eq!(had.len(), 2, "none for SCTP");
        assert_eq!(*g.known["a/web"].ports[0].backends, [at("10.90.0.2:8080")]);
        assert_eq!(g.rules(), format!("-A KIB-SERVICES -d 10.96.0.9/32 -p tcp -m tcp --dport 80 -j DNAT --to-destination 10.90.0.1:{}\n-A KIB-SERVICES -d 10.96.0.9/32 -p udp -m udp --dport 53 -j DNAT --to-destination 10.90.0.1:{}\n", had[0], had[1]));
        // The same again; its backends in slices; it keeps its clients: no rule changes.
        is(&mut g, &web(json!({})));
        assert_eq!(seen(&mut g), (false, false));
        g.known.get_mut("a/web").unwrap().has_slice("s".into(), Some(Group { ports: [("http".into(), 81)].into(), addresses: ["10.90.0.7".parse().unwrap()].into() }));
        g.settle("a/web");
        assert_eq!((seen(&mut g), &*g.known["a/web"].ports[0].backends), ((true, false), &[at("10.90.0.7:81")][..]));
        is(&mut g, &web(json!({"sessionAffinity": "ClientIP"})));
        assert_eq!((seen(&mut g), fronts(&g)), ((true, false), had.clone()));
        // Another port number: the listener stays, its rule changes. Another node port: another listener.
        is(&mut g, &web(json!({"ports": [{"name": "http", "port": 8080}, {"name": "dns", "port": 53, "protocol": "UDP"}]})));
        assert_eq!((seen(&mut g), fronts(&g)), ((true, true), had.clone()));
        let free = std::net::TcpListener::bind("0.0.0.0:0").unwrap().local_addr().unwrap().port();
        is(&mut g, &web(json!({"ports": [{"name": "http", "port": 8080, "nodePort": free}]})));
        assert_eq!((seen(&mut g), fronts(&g)), ((true, true), vec![free]));
        // No node port any more: that one is given up, and nobody is answered there.
        is(&mut g, &web(json!({"type": "ClusterIP", "ports": [{"name": "http", "port": 8080}]})));
        assert_eq!((seen(&mut g), fronts(&g).len()), ((true, true), 1));
        assert!(fronts(&g) != [free] && std::net::TcpListener::bind(("0.0.0.0", free)).is_ok());
        // A port that another program has is asked for again later.
        let taken = std::net::TcpListener::bind("0.0.0.0:0").unwrap();
        is(&mut g, &web(json!({"ports": [{"name": "http", "port": 8080, "nodePort": taken.local_addr().unwrap().port()}]})));
        assert_eq!((g.unheard.len(), fronts(&g).len()), (1, 0));
        // Gone, and nothing behind it either: forgotten.
        is(&mut g, &web(json!({"type": "ExternalName"})));
        assert!(g.rules().is_empty() && g.known.contains_key("a/web"));
        let k = g.known.get_mut("a/web").unwrap();
        (k.endpoints, k.slices) = Default::default();
        g.settle("a/web");
        assert!(g.known.is_empty());
    }

    #[test]
    fn some_services_are_not_the_proxys() {
        let none = |more: Value| service(&web(more)).address.is_none();
        assert!(!none(json!({})) && none(json!({"clusterIP": "None"})) && none(json!({"clusterIP": "fd00::9"})) && none(json!({"type": "ExternalName"})));
        let mut dns = web(json!({}));
        dns["metadata"] = json!({"namespace": "kube-system", "name": "kube-dns"});
        assert!(service(&dns).ports.is_empty());
    }

    /// What dns.rs reads is there, and no more.
    #[test]
    fn names_are_answered_from_less() {
        assert_eq!(for_names(&web(json!({"clusterIP": "None", "ports": [{"name": "http", "port": 80, "targetPort": "x"}], "selector": {"a": "b"}})), false),
            json!({"spec": {"type": "NodePort", "clusterIP": "None", "ports": [{"name": "http", "port": 80}]}}));
        assert_eq!(for_names(&json!({"metadata": {"name": "web"}, "subsets": [{"addresses": [{"ip": "10.90.0.2", "hostname": "web-0", "targetRef": {}}], "ports": [{"name": "http", "port": 80, "protocol": "TCP"}]}]}), true),
            json!({"subsets": [{"addresses": [{"ip": "10.90.0.2", "hostname": "web-0"}], "ports": [{"name": "http", "port": 80}]}]}));
    }

    #[test]
    fn the_chain_is_looked_for_once_then_once_a_minute() {
        let now = Instant::now();
        assert!(hook_due(None, now));
        assert!(!hook_due(Some(now), now) && !hook_due(Some(now), now + Duration::from_secs(59)));
        assert!(hook_due(Some(now), now + Duration::from_secs(60)));
    }
}
