//! Services on a node, kib's kube-proxy. Every TCP and UDP port of every Service
//! gets a listener on the node that spreads connections (UDP: clients) over the
//! ready addresses of its Endpoints, or keeps a client on one with ClientIP
//! affinity; an iptables DNAT rule sends the Service's ClusterIP and port to
//! that listener, from pods and from the node alike. NodePort and LoadBalancer
//! ports listen on their node port too. `relay.rs` has the listeners and the connections; here is
//! which there are to be, and where they lead.
mod relay;

use crate::client::Api;
use crate::node::follow;
use crate::obj::s;
use relay::{Front, Relay};
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use std::io::Write;
use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

struct State {
    /// The pod network's address of this node, where the listeners are reached.
    gateway: String,
    relay: Arc<Relay>,
    services: HashMap<String, Arc<Value>>,
    endpoints: HashMap<String, Arc<Value>>,
    /// EndpointSlices by their service (namespace/service-name), then by slice name.
    slices: HashMap<String, HashMap<String, Value>>,
    /// Keyed by service key and port name or number.
    live: HashMap<(String, String), Arc<Front>>,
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
    let relay = loop {
        match Relay::start() {
            Ok(r) => break r,
            Err(e) => error!("services: no proxy: {e}; tried again in 5 s"),
        }
        std::thread::sleep(Duration::from_secs(5));
    };
    let st = Arc::new(Mutex::new(State { gateway, relay, services: HashMap::new(), endpoints: HashMap::new(), slices: HashMap::new(), live: HashMap::new(),
        rules: String::new(), listed: [false; 3], hooked: None }));
    let _ = PROXY.set(Some(st.clone()));
    let (a, s1) = (api.clone(), st.clone());
    let also1 = also.clone();
    std::thread::spawn(move || {
        follow(&a, "/api/v1/endpoints", |items| {
            let all = items.into_iter().map(|(_, v)| (key(&v), Arc::new(v))).collect();
            if let Some(also) = &also1 {
                also.listed(true, &all);
            }
            let mut g = s1.lock().unwrap_or_else(|e| e.into_inner());
            g.endpoints = all;
            g.listed[1] = true;
            sync(&mut g);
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
            sync(&mut g);
        });
    });
    let (a, s2) = (api.clone(), st.clone());
    std::thread::spawn(move || {
        let svc_of = |v: &Value| format!("{}/{}", s(&v["metadata"]["namespace"]), s(&v["metadata"]["labels"]["kubernetes.io/service-name"]));
        follow(&a, "/apis/discovery.k8s.io/v1/endpointslices", |items| {
            let mut g = s2.lock().unwrap_or_else(|e| e.into_inner());
            g.slices.clear();
            g.listed[2] = true;
            for (_, v) in items {
                g.slices.entry(svc_of(&v)).or_default().insert(s(&v["metadata"]["name"]).to_string(), v);
            }
            sync(&mut g);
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
            sync(&mut g);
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
        sync(&mut g);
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
        sync(&mut g);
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
    Some((l, g.live.values().map(|p| (if p.udp() { 17 } else { 6 }, p.port)).collect()))
}

fn sync(g: &mut State) {
    let mut want = wants(g);
    want.retain(|_, w| w.proto != 132);
    let relay = g.relay.clone();
    g.live.retain(|id, proxy| {
        let keep = want.get(id).is_some_and(|w| (w.proto == 17) == proxy.udp() && w.node_port.is_none_or(|n| n == proxy.port));
        if !keep {
            debug!("service {} port {}: the proxy on :{} stopped", id.0, id.1, proxy.port);
            relay.close(proxy);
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
            None => match relay.open(*udp, node_port.unwrap_or(0)) {
                Ok(p) => {
                    debug!("service {} port {}: a proxy on :{} for {cip}:{port}", id.0, id.1, p.port);
                    g.live.insert(id.clone(), p.clone());
                    p
                }
                Err(e) => {
                    error!("service {} port {}: cannot listen: {e}", id.0, id.1);
                    continue;
                }
            },
        };
        if proxy.leads_to(be, *affinity) {
            debug!("service {} port {}: {} backends {be:?}", id.0, id.1, be.len());
        }
        let proto = if *udp { "udp" } else { "tcp" };
        rules.push_str(&format!("-A KIB-SERVICES -d {cip}/32 -p {proto} -m {proto} --dport {port} -j DNAT --to-destination {}:{}\n", g.gateway, proxy.port));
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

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
    fn the_chain_is_looked_for_once_then_once_a_minute() {
        let now = Instant::now();
        assert!(hook_due(None, now));
        assert!(!hook_due(Some(now), now) && !hook_due(Some(now), now + Duration::from_secs(59)));
        assert!(hook_due(Some(now), now + Duration::from_secs(60)));
    }

}
