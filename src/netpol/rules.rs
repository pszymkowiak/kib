//! What the cluster's NetworkPolicies let in and out of this node's pods, worked out from the
//! policies, the namespaces' labels and the pods' addresses and labels. Nothing here touches the
//! node: `nft.rs` writes the outcome (`Model`) in the kernel.
//!
//! What pods share is made once: a selector's addresses are one set however many policies have
//! it, a policy is one chain however many pods it selects. Sets, chains are named by what they
//! are (their selector, their lines), so that two models are told apart by names, and a pod that
//! comes or goes changes elements of sets, not rules.
use crate::nodeauth::range;
use crate::obj::{self, s, Req};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

pub const TCP: u8 = 6;
pub const UDP: u8 = 17;
pub const SCTP: u8 = 132;

pub fn protocol(p: &Value) -> Option<u8> {
    match p.as_str().unwrap_or("TCP") {
        "TCP" => Some(TCP),
        "UDP" => Some(UDP),
        "SCTP" => Some(SCTP),
        _ => None,
    }
}

pub type Labels = Arc<BTreeMap<String, String>>;

pub fn labels(o: &Value) -> BTreeMap<String, String> {
    o["metadata"]["labels"].as_object().into_iter().flatten().map(|(k, v)| (k.clone(), s(v).to_string())).collect()
}

fn matches(reqs: &[Req], labels: &Labels) -> bool {
    obj::req_matches(reqs, |k| labels.get(k))
}

/// A pod as the rules see it: where it is, what it is called by, and its named ports.
#[derive(Debug, Clone, PartialEq)]
pub struct Pod {
    pub ns: Box<str>,
    pub labels: Labels,
    pub ip: u32,
    pub ports: Box<[(Box<str>, u8, u16)]>,
}

impl Pod {
    /// Whether a pod has an address of its own on the pods' network: not one of its node's
    /// network, nor one that is over, whose address may be another's by now. kib's API server gives a
    /// node no other; another's gives them all.
    pub fn there(o: &Value) -> bool {
        o["spec"]["hostNetwork"] != true && !matches!(s(&o["status"]["phase"]), "Succeeded" | "Failed")
    }

    pub fn of(o: &Value, ip: u32, labels: Labels) -> Pod {
        let ports = ["initContainers", "containers"].iter().flat_map(|l| o["spec"][*l].as_array().into_iter().flatten())
            .flat_map(|c| c["ports"].as_array().into_iter().flatten())
            .filter_map(|p| Some((p["name"].as_str()?.into(), protocol(&p["protocol"])?, p["containerPort"].as_u64()? as u16))).collect();
        Pod { ns: s(&o["metadata"]["namespace"]).into(), labels, ip, ports }
    }
}

/// A NetworkPolicy, read once.
#[derive(Debug, Clone)]
pub struct Policy {
    ns: String,
    pods: Vec<Req>,
    /// Its rules each way; none when it is not a policy of that way.
    ingress: Option<Vec<Rule>>,
    egress: Option<Vec<Rule>>,
}

#[derive(Debug, Clone)]
struct Rule {
    /// Any peer, for a rule that names none.
    any: bool,
    /// The addresses of its `ipBlock`s, their `except`s taken off.
    nets: Vec<(u32, u32)>,
    pods: Vec<Select>,
    /// Empty: every port of every protocol.
    ports: Vec<Port>,
    every_port: bool,
}

/// The pods a peer names: those of some namespaces (its policy's own, when it names none).
#[derive(Debug, Clone)]
struct Select {
    id: String,
    namespaces: Option<Vec<Req>>,
    pods: Vec<Req>,
}

#[derive(Debug, Clone)]
enum Port {
    All(u8),
    Range(u8, u16, u16),
    Named(u8, String),
}

/// A label selector; one that cannot be read selects nothing.
fn selector(sel: &Value) -> Option<Vec<Req>> {
    let part = |k: &str, none: Value| if sel[k].is_null() { none } else { sel[k].clone() };
    obj::selector_reqs(&json!({"matchLabels": part("matchLabels", json!({})), "matchExpressions": part("matchExpressions", json!([]))}))
}

impl Policy {
    pub fn read(o: &Value) -> Option<Policy> {
        let spec = &o["spec"];
        let ns = s(&o["metadata"]["namespace"]).to_string();
        let given: Vec<&str> = spec["policyTypes"].as_array().into_iter().flatten().map(s).collect();
        let list = |k: &str| spec[k].as_array().map(Vec::as_slice).unwrap_or_default();
        let is = |way: &str, unsaid: bool| if given.is_empty() { unsaid } else { given.contains(&way) };
        let rules = |k: &str, peers: &str| list(k).iter().map(|r| Rule::read(r, peers, &ns)).collect();
        Some(Policy {
            pods: selector(&spec["podSelector"])?,
            ingress: is("Ingress", true).then(|| rules("ingress", "from")),
            egress: is("Egress", !list("egress").is_empty()).then(|| rules("egress", "to")),
            ns,
        })
    }

    fn selects(&self, p: &Pod) -> bool {
        *self.ns == *p.ns && matches(&self.pods, &p.labels)
    }

    /// Whether other pods' addresses are needed: it names some, or a port only pods have a name for.
    fn names_pods(&self) -> bool {
        self.ingress.iter().chain(&self.egress).flatten().any(|r| !r.pods.is_empty())
            || self.egress.iter().flatten().flat_map(|r| &r.ports).any(|p| matches!(p, Port::Named(..)))
    }
}

impl Rule {
    fn read(r: &Value, peers: &str, ns: &str) -> Rule {
        let list = |v: &Value| v.as_array().cloned().unwrap_or_default();
        let (peers, ports) = (list(&r[peers]), list(&r["ports"]));
        let mut nets = Vec::new();
        let mut pods = Vec::new();
        for p in &peers {
            if p["ipBlock"].is_object() {
                // An IPv6 block is no pod's here, nor of anyone they reach: this network is IPv4.
                if let Some(block) = range(s(&p["ipBlock"]["cidr"])) {
                    nets.extend(without(block, p["ipBlock"]["except"].as_array().into_iter().flatten().filter_map(|e| range(s(e))).collect()));
                }
                continue;
            }
            let of = |k: &str| if p[k].is_null() { Some(None) } else { selector(&p[k]).map(Some) };
            if let (Some(namespaces), Some(selected), false) = (of("namespaceSelector"), of("podSelector"), p["namespaceSelector"].is_null() && p["podSelector"].is_null()) {
                let place = if namespaces.is_some() { p["namespaceSelector"].to_string() } else { format!("in {ns}") };
                pods.push(Select { id: format!("{place} {}", p["podSelector"]), namespaces, pods: selected.unwrap_or_default() });
            }
        }
        let every_port = ports.is_empty();
        let ports = ports.iter().filter_map(|p| {
            let proto = protocol(&p["protocol"])?;
            Some(match &p["port"] {
                Value::Null => Port::All(proto),
                Value::String(n) if n.parse::<u16>().is_err() => Port::Named(proto, n.clone()),
                n => {
                    let first = n.as_u64().or_else(|| s(n).parse().ok()).and_then(|n| u16::try_from(n).ok())?;
                    Port::Range(proto, first, p["endPort"].as_u64().and_then(|n| u16::try_from(n).ok()).unwrap_or(first))
                }
            })
        }).collect();
        Rule { any: peers.is_empty(), nets: merged(nets), pods, ports, every_port }
    }
}

/// `block` but for what is in `except`.
fn without(block: (u32, u32), mut except: Vec<(u32, u32)>) -> Vec<(u32, u32)> {
    except.sort();
    let (mut out, mut from) = (Vec::new(), u64::from(block.0));
    for (a, b) in except {
        if u64::from(a) > from && from <= u64::from(block.1) {
            out.push((from as u32, (a - 1).min(block.1)));
        }
        from = from.max(u64::from(b) + 1);
    }
    if from <= u64::from(block.1) {
        out.push((from as u32, block.1));
    }
    out
}

/// The same addresses in order, no two ranges touching.
fn merged(mut l: Vec<(u32, u32)>) -> Vec<(u32, u32)> {
    l.sort();
    let mut out: Vec<(u32, u32)> = Vec::new();
    for (a, b) in l {
        match out.last_mut() {
            Some(last) if u64::from(a) <= u64::from(last.1) + 1 => last.1 = last.1.max(b),
            _ => out.push((a, b)),
        }
    }
    out
}

/// The other end of what a line lets through. A set is said by its name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum End {
    Any,
    One(u32),
    /// In `Model::pods`.
    Pods(String),
    /// In `Model::nets`.
    Nets(String),
    /// Its address, protocol and port together, in `Model::ports`.
    Ports(String),
}

/// What one rule of a chain lets through.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Line {
    pub end: End,
    pub port: On,
}

/// On which ports.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum On {
    Every,
    /// Of a protocol: all, or a range.
    Of(u8, Option<(u16, u16)>),
    /// Those of the lines of another chain, in `Model::chains`.
    Chain(String),
}

/// What the kernel is to hold for this node's pods.
#[derive(Debug, Default, PartialEq)]
pub struct Model {
    /// The pods here that policies select, each way: their address, and their chain in `tops`.
    pub ingress: BTreeMap<u32, String>,
    pub egress: BTreeMap<u32, String>,
    /// A pod's chain: its policies' chains, each tried, then refused.
    pub tops: BTreeMap<String, Vec<String>>,
    /// A policy's chain: what it lets through. One that another refers to has a name before its.
    pub chains: BTreeMap<String, Vec<Line>>,
    pub pods: BTreeMap<String, BTreeSet<u32>>,
    pub nets: BTreeMap<String, Vec<(u32, u32)>>,
    pub ports: BTreeMap<String, BTreeSet<(u32, u8, u16)>>,
}

pub fn named(kind: char, what: &str) -> String {
    use sha2::Digest;
    let h = sha2::Sha256::digest(what.as_bytes());
    std::iter::once(kind.to_string()).chain(h[..8].iter().map(|b| format!("{b:02x}"))).collect()
}

/// What the rules are worked out from.
pub struct World<'a> {
    pub policies: Vec<&'a Policy>,
    pub namespaces: &'a HashMap<String, Labels>,
    /// The pods elsewhere, and those of this node.
    pub others: Vec<&'a Pod>,
    pub here: Vec<&'a Pod>,
    /// kib's own DNS, on the pods' gateway: what kube-dns' pods are to a policy.
    pub dns: Option<(u32, Labels)>,
}

pub const DNS_NAMESPACE: &str = "kube-system";

/// The labels of the cluster DNS's pods, which policies that let DNS through name.
pub fn dns_labels() -> Labels {
    Arc::new(BTreeMap::from([("k8s-app".to_string(), "kube-dns".to_string())]))
}

/// Whether a policy that selects a pod here names other pods: their addresses are then needed.
pub fn names_pods<'a>(policies: impl IntoIterator<Item = &'a Policy>, here: &[&Pod]) -> bool {
    policies.into_iter().any(|p| p.names_pods() && here.iter().any(|l| p.selects(l)))
}

struct Maker<'a> {
    w: &'a World<'a>,
    by_ns: HashMap<&'a str, Vec<&'a Pod>>,
    m: Model,
}

impl<'a> Maker<'a> {
    fn selected(&self, sel: &Select, ns: &str) -> Vec<&'a Pod> {
        let places: Vec<&str> = match &sel.namespaces {
            None => vec![ns],
            Some(reqs) => self.w.namespaces.iter().filter(|(_, l)| matches(reqs, l)).map(|(n, _)| n.as_str()).collect(),
        };
        places.iter().filter_map(|n| self.by_ns.get(n)).flatten().filter(|p| matches(&sel.pods, &p.labels)).copied().collect()
    }

    fn selects_dns(&self, sel: &Select, ns: &str) -> bool {
        let Some((_, labels)) = &self.w.dns else { return false };
        matches(&sel.pods, labels) && match &sel.namespaces {
            None => ns == DNS_NAMESPACE,
            Some(reqs) => self.w.namespaces.get(DNS_NAMESPACE).is_some_and(|l| matches(reqs, l)),
        }
    }

    /// The set of the addresses a peer selects.
    fn pods(&mut self, sel: &Select, ns: &str) -> String {
        let name = named('p', &sel.id);
        if !self.m.pods.contains_key(&name) {
            let all = self.selected(sel, ns).iter().map(|p| p.ip).collect();
            self.m.pods.insert(name.clone(), all);
        }
        name
    }

    /// The set of what those pods have under the names of some ports.
    fn ports(&mut self, sel: &Select, ns: &str, names: &BTreeSet<(u8, &str)>) -> String {
        let name = named('n', &format!("{} {names:?}", sel.id));
        if !self.m.ports.contains_key(&name) {
            let all = self.selected(sel, ns).iter().flat_map(|p| p.ports.iter().filter(|(n, t, _)| names.contains(&(*t, &**n))).map(|(_, t, n)| (p.ip, *t, *n))).collect();
            self.m.ports.insert(name.clone(), all);
        }
        name
    }

    /// The lines of a rule: each of its peers on each of its ports, which have a chain of their own
    /// when there are several of both, or a thousand of each would be a million lines. `subject`:
    /// the pod that is let in, whose ports a rule may name; none for what goes out, where the
    /// names are those of the pods it goes to.
    fn lines(&mut self, r: &Rule, ns: &str, subject: Option<&Pod>, out: &mut Vec<Line>) {
        let mut ends = Vec::new();
        let anyone = r.any || r.nets == [(0, u32::MAX)];
        if anyone {
            ends.push(End::Any);
        } else {
            if !r.nets.is_empty() {
                let name = named('c', &format!("{:?}", r.nets));
                self.m.nets.entry(name.clone()).or_insert_with(|| r.nets.clone());
                ends.push(End::Nets(name));
            }
            for sel in &r.pods {
                ends.push(End::Pods(self.pods(sel, ns)));
            }
        }
        let mut ports = BTreeSet::new();
        let mut names = BTreeSet::new();
        for p in &r.ports {
            match (p, subject) {
                (Port::All(t), _) => drop(ports.insert((*t, None))),
                (Port::Range(t, a, b), _) => drop(ports.insert((*t, Some((*a, *b))))),
                (Port::Named(t, n), Some(pod)) => ports.extend(pod.ports.iter().filter(|(m, u, _)| **m == **n && u == t).map(|(_, _, p)| (*t, Some((*p, *p))))),
                (Port::Named(t, n), None) => drop(names.insert((*t, n.as_str()))),
            }
        }
        let ports: Vec<On> = if r.every_port { vec![On::Every] } else { ports.into_iter().map(|(t, p)| On::Of(t, p)).collect() };
        if ends.len() > 1 && ports.len() > 1 {
            let lines: Vec<Line> = ports.into_iter().map(|port| Line { end: End::Any, port }).collect();
            // Its letter is before those of the chains that refer to it: made first, gone last.
            let name = named('a', &format!("{lines:?}"));
            self.m.chains.entry(name.clone()).or_insert(lines);
            out.extend(ends.into_iter().map(|end| Line { end, port: On::Chain(name.clone()) }));
        } else {
            out.extend(ends.iter().flat_map(|e| ports.iter().map(|p| Line { end: e.clone(), port: p.clone() })));
        }
        if subject.is_some() {
            return;
        }
        if !names.is_empty() {
            if anyone {
                // To anyone, on a port only pods have a name for.
                let every = Select { id: "{} everywhere".into(), namespaces: Some(Vec::new()), pods: Vec::new() };
                out.push(Line { end: End::Ports(self.ports(&every, ns, &names)), port: On::Every });
            }
            for sel in &r.pods {
                out.push(Line { end: End::Ports(self.ports(sel, ns, &names)), port: On::Every });
            }
        }
        // The cluster DNS: where a policy lets its pods be asked, the node's own is, on its port.
        let Some(at) = self.w.dns.as_ref().map(|(at, _)| *at) else { return };
        if anyone || r.pods.iter().any(|sel| self.selects_dns(sel, ns)) {
            for (proto, named) in [(UDP, "dns"), (TCP, "dns-tcp")] {
                // Anyone may be asked: it too, but for a port by its name.
                let open = !anyone && r.every_port || r.ports.iter().any(|p| match p {
                    Port::All(t) => !anyone && *t == proto,
                    Port::Range(t, a, b) => !anyone && *t == proto && (*a..=*b).contains(&53),
                    Port::Named(t, n) => *t == proto && n == named,
                });
                if open {
                    out.push(Line { end: End::One(at), port: On::Of(proto, Some((53, 53))) });
                }
            }
        }
    }

    fn chain(&mut self, kind: char, rules: &[Rule], ns: &str, subject: Option<&Pod>) -> String {
        let mut lines = Vec::new();
        for r in rules {
            self.lines(r, ns, subject, &mut lines);
        }
        let mut seen = HashSet::new();
        lines.retain(|l| seen.insert(l.clone()));
        let name = named(kind, &format!("{lines:?}"));
        self.m.chains.entry(name.clone()).or_insert(lines);
        name
    }
}

/// The rules of this node's pods.
pub fn model(w: &World) -> Model {
    let selecting: Vec<&&Policy> = w.policies.iter().filter(|p| w.here.iter().any(|l| p.selects(l))).collect();
    let mut by_ns: HashMap<&str, Vec<&Pod>> = HashMap::new();
    if selecting.iter().any(|p| p.names_pods()) {
        for p in w.others.iter().chain(&w.here) {
            by_ns.entry(&p.ns).or_default().push(p);
        }
    }
    let mut mk = Maker { w, by_ns, m: Model::default() };
    // A policy's chain is the same for every pod it selects, but where it lets in a port by its
    // name: each pod says which that is.
    let mut made: HashMap<(usize, bool, &[(Box<str>, u8, u16)]), String> = HashMap::new();
    for pod in &w.here {
        let (mut ingress, mut egress) = (None::<BTreeSet<String>>, None::<BTreeSet<String>>);
        for (i, p) in selecting.iter().enumerate().filter(|(_, p)| p.selects(pod)) {
            if let Some(rules) = &p.ingress {
                let by_name = rules.iter().flat_map(|r| &r.ports).any(|p| matches!(p, Port::Named(..)));
                let key = (i, true, if by_name { &*pod.ports } else { &[][..] });
                let name = made.get(&key).cloned().unwrap_or_else(|| mk.chain('i', rules, &p.ns, Some(pod)));
                made.insert(key, name.clone());
                ingress.get_or_insert_default().insert(name);
            }
            if let Some(rules) = &p.egress {
                let key = (i, false, &[][..]);
                let name = made.get(&key).cloned().unwrap_or_else(|| mk.chain('e', rules, &p.ns, None));
                made.insert(key, name.clone());
                egress.get_or_insert_default().insert(name);
            }
        }
        for (policies, to) in [(ingress, &mut mk.m.ingress), (egress, &mut mk.m.egress)] {
            if let Some(l) = policies {
                let l: Vec<String> = l.into_iter().collect();
                let name = named('t', &l.join(" "));
                mk.m.tops.entry(name.clone()).or_insert(l);
                to.insert(pod.ip, name);
            }
        }
    }
    mk.m
}

/// Every pod's labels are kept once however many pods have them, as those of one Deployment do.
#[derive(Default)]
pub struct Shared(HashSet<Labels>);

impl Shared {
    pub fn of(&mut self, l: BTreeMap<String, String>) -> Labels {
        if let Some(l) = self.0.get(&l) {
            return l.clone();
        }
        // Those no pod has any more go when there are twice as many as when last looked at.
        if self.0.len() == self.0.capacity() {
            self.0.retain(|l| Arc::strong_count(l) > 1);
        }
        let l = Arc::new(l);
        self.0.insert(l.clone());
        l
    }

    /// A pod's labels copied, unless others have the same: where they are is then not this pod's matter.
    pub fn gather(&mut self, l: &mut Labels) {
        if Arc::strong_count(l) == 2 && self.0.remove(l) {
            *l = Arc::new((**l).clone());
            self.0.insert(l.clone());
        }
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;

    pub fn ip(t: &str) -> u32 {
        t.parse::<std::net::Ipv4Addr>().unwrap().into()
    }

    fn pod(ns: &str, name: &str, at: &str) -> Pod {
        let o = json!({"metadata": {"namespace": ns, "labels": {"pod": name}}, "spec": {"containers": [{"ports": [
            {"name": "serve-80", "containerPort": if name == "b" { 8080 } else { 80 }}, {"name": "dns", "containerPort": 53, "protocol": "UDP"}, {"containerPort": 81}]}]}});
        Pod::of(&o, ip(at), Arc::new(labels(&o)))
    }

    /// What a model lets through, read as the kernel does: whether `from` may open a connection to
    /// `to`, by the ways out of `from` and into `to`, each looked at where the pod is.
    fn opens(m: &Model, from: u32, to: u32, proto: u8, port: u16) -> bool {
        let lets = |top: Option<&String>, other: u32| top.is_none_or(|t| m.tops[t].iter().flat_map(|c| &m.chains[c]).any(|l| {
            let end = match &l.end {
                End::Any => true,
                End::One(a) => *a == other,
                End::Pods(s) => m.pods[s].contains(&other),
                End::Nets(s) => m.nets[s].iter().any(|(a, b)| (*a..=*b).contains(&other)),
                End::Ports(s) => m.ports[s].contains(&(other, proto, port)),
            };
            let on = |p: &On| match p {
                On::Every => true,
                On::Of(t, r) => *t == proto && r.is_none_or(|(a, b)| (a..=b).contains(&port)),
                On::Chain(_) => false,
            };
            end && match &l.port {
                On::Chain(c) => m.chains[c].iter().any(|l| l.end == End::Any && on(&l.port)),
                p => on(p),
            }
        }));
        lets(m.egress.get(&from), to) && lets(m.ingress.get(&to), from)
    }

    /// Three namespaces of three pods, as upstream's tests, those of x on this node; the policies
    /// of `specs`, in x. What they let through: `from>to:port`, those opened, sorted.
    struct Lab {
        namespaces: HashMap<String, Labels>,
        here: Vec<Pod>,
        others: Vec<Pod>,
    }

    fn lab() -> Lab {
        let (mut here, mut others) = (Vec::new(), Vec::new());
        for (i, ns) in ["x", "y", "z"].iter().enumerate() {
            for (j, name) in ["a", "b", "c"].iter().enumerate() {
                let p = pod(ns, name, &format!("10.90.{i}.{}", j + 2));
                if i == 0 { here.push(p) } else { others.push(p) }
            }
        }
        let names = ["x", "y", "z", "kube-system"].iter().map(|n| (n.to_string(), Arc::new(BTreeMap::from([("ns".to_string(), n.to_string()), ("kubernetes.io/metadata.name".to_string(), n.to_string())])))).collect();
        Lab { namespaces: names, here, others }
    }

    impl Lab {
        fn model(&self, specs: &[Value]) -> Model {
            let policies: Vec<Policy> = specs.iter().map(|spec| Policy::read(&json!({"metadata": {"namespace": "x"}, "spec": spec})).unwrap()).collect();
            model(&World { policies: policies.iter().collect(), namespaces: &self.namespaces, others: self.others.iter().collect(), here: self.here.iter().collect(), dns: Some((ip("10.90.0.1"), dns_labels())) })
        }

        fn at(&self, name: &str) -> &Pod {
            let (ns, pod) = name.split_once('/').unwrap();
            self.here.iter().chain(&self.others).find(|p| *p.ns == *ns && p.labels["pod"] == pod).unwrap()
        }

        /// Who, of all nine, reaches `to` on a TCP port.
        fn who(&self, m: &Model, to: &str, port: u16) -> String {
            self.here.iter().chain(&self.others).filter(|p| opens(m, p.ip, self.at(to).ip, TCP, port)).map(|p| format!("{}/{}", p.ns, p.labels["pod"])).collect::<Vec<_>>().join(" ")
        }

        /// Whom, of all nine, `from` reaches on a TCP port.
        fn whom(&self, m: &Model, from: &str, port: u16) -> String {
            self.here.iter().chain(&self.others).filter(|p| opens(m, self.at(from).ip, p.ip, TCP, port)).map(|p| format!("{}/{}", p.ns, p.labels["pod"])).collect::<Vec<_>>().join(" ")
        }
    }

    const ALL: &str = "x/a x/b x/c y/a y/b y/c z/a z/b z/c";

    #[test]
    fn a_policy_isolates_the_ways_it_says() {
        let l = lab();
        assert_eq!(l.model(&[]), Model::default());
        // Of a policy that says no type: in, and out only when it has rules for it.
        let m = l.model(&[json!({"podSelector": {"matchLabels": {"pod": "a"}}})]);
        assert_eq!((l.who(&m, "x/a", 80).as_str(), l.who(&m, "x/b", 80).as_str(), l.whom(&m, "x/a", 80).as_str()), ("", ALL, "x/b x/c y/a y/b y/c z/a z/b z/c"));
        let m = l.model(&[json!({"podSelector": {}, "egress": [{"to": [{"podSelector": {}}]}]})]);
        assert_eq!((l.who(&m, "x/a", 80).as_str(), l.whom(&m, "x/a", 80).as_str()), ("", ""));
        let m = l.model(&[json!({"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"to": [{"podSelector": {}}]}]})]);
        assert_eq!((l.who(&m, "x/a", 80).as_str(), l.whom(&m, "x/a", 80).as_str()), (ALL, "x/a x/b x/c"));
        // Refused both ways; a rule that says nothing lets all through.
        let m = l.model(&[json!({"podSelector": {}, "policyTypes": ["Ingress", "Egress"]})]);
        assert_eq!((l.who(&m, "x/b", 80), l.whom(&m, "x/b", 80), l.who(&m, "y/a", 80).as_str()), (String::new(), String::new(), "y/a y/b y/c z/a z/b z/c"));
        let m = l.model(&[json!({"podSelector": {}, "policyTypes": ["Ingress"], "ingress": [{}]})]);
        assert_eq!((l.who(&m, "x/b", 80).as_str(), m.chains.values().next().unwrap().clone()), (ALL, vec![Line { end: End::Any, port: On::Every }]));
        // Of another namespace: nothing here.
        let other = Policy::read(&json!({"metadata": {"namespace": "y"}, "spec": {"podSelector": {}}})).unwrap();
        assert_eq!(model(&World { policies: vec![&other], namespaces: &l.namespaces, others: vec![], here: l.here.iter().collect(), dns: None }), Model::default());
    }

    #[test]
    fn peers_are_pods_namespaces_both_and_blocks() {
        let l = lab();
        let from = |peers: Value| l.who(&l.model(&[json!({"podSelector": {"matchLabels": {"pod": "a"}}, "ingress": [{"from": peers}]})]), "x/a", 80);
        assert_eq!(from(json!([{"podSelector": {"matchLabels": {"pod": "b"}}}])), "x/b");
        assert_eq!(from(json!([{"namespaceSelector": {}}])), ALL);
        assert_eq!(from(json!([{"namespaceSelector": {"matchLabels": {"ns": "y"}}}])), "y/a y/b y/c");
        // Both in one peer: the pods of those namespaces; in two: either.
        assert_eq!(from(json!([{"namespaceSelector": {"matchExpressions": [{"key": "ns", "operator": "NotIn", "values": ["x"]}]}, "podSelector": {"matchExpressions": [{"key": "pod", "operator": "In", "values": ["b", "c"]}]}}])), "y/b y/c z/b z/c");
        assert_eq!(from(json!([{"namespaceSelector": {"matchLabels": {"ns": "z"}}}, {"podSelector": {"matchLabels": {"pod": "c"}}}])), "x/c z/a z/b z/c");
        assert_eq!(from(json!([{"ipBlock": {"cidr": "10.90.1.0/24", "except": ["10.90.1.3/32"]}}])), "y/a y/c");
        // An address one block leaves out and another has.
        assert_eq!(from(json!([{"ipBlock": {"cidr": "10.90.1.0/24", "except": ["10.90.1.3/32"]}}, {"ipBlock": {"cidr": "10.90.1.3/32"}}])), "y/a y/b y/c");
        // What cannot be read, or is not this network's, lets nobody in.
        assert_eq!(from(json!([{"ipBlock": {"cidr": "fd00::/8"}}, {"podSelector": {"matchExpressions": [{"key": "pod", "operator": "Near"}]}}, {}])), "");
    }

    #[test]
    fn ports_by_number_range_name_and_protocol() {
        let l = lab();
        let m = |ports: Value| l.model(&[json!({"podSelector": {"matchExpressions": [{"key": "pod", "operator": "In", "values": ["a", "b"]}]}, "ingress": [{"ports": ports}]})]);
        let open = |m: &Model, to: &str, proto: u8, port: u16| opens(m, ip("10.90.1.2"), l.at(to).ip, proto, port);
        let n = m(json!([{"port": 80}]));
        assert_eq!([open(&n, "x/a", TCP, 80), open(&n, "x/a", TCP, 81), open(&n, "x/a", UDP, 80)], [true, false, false]);
        let n = m(json!([{"port": 80, "endPort": 82, "protocol": "TCP"}, {"protocol": "SCTP"}]));
        assert_eq!([open(&n, "x/a", TCP, 82), open(&n, "x/a", TCP, 83), open(&n, "x/a", SCTP, 9), open(&n, "x/a", UDP, 81)], [true, false, true, false]);
        // By its name: each pod's own port of that name.
        let n = m(json!([{"port": "serve-80"}]));
        assert_eq!([open(&n, "x/a", TCP, 80), open(&n, "x/a", TCP, 8080), open(&n, "x/b", TCP, 8080), open(&n, "x/b", TCP, 80)], [true, false, true, false]);
        assert_eq!(n.chains.len(), 2);
        // No such name, or of another protocol: nothing, rather than every port.
        for none in [json!([{"port": "no-such-port"}]), json!([{"port": "dns"}])] {
            assert_eq!(l.who(&m(none), "x/a", 80), "");
        }
        // Out, a port's name is that of the pods it goes to.
        let m = l.model(&[json!({"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"ports": [{"port": "serve-80"}]}]})]);
        assert_eq!((l.whom(&m, "x/a", 80).as_str(), l.whom(&m, "x/a", 8080).as_str()), ("x/a x/c y/a y/c z/a z/c", "x/b y/b z/b"));
        let m = l.model(&[json!({"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"to": [{"namespaceSelector": {"matchLabels": {"ns": "y"}}}], "ports": [{"port": "serve-80"}]}]})]);
        assert_eq!((l.whom(&m, "x/a", 80).as_str(), l.whom(&m, "x/a", 8080).as_str()), ("y/a y/c", "y/b"));
    }

    #[test]
    fn policies_add_up_and_share_what_they_have_in_common() {
        let l = lab();
        let one = json!({"podSelector": {"matchLabels": {"pod": "a"}}, "ingress": [{"from": [{"podSelector": {"matchLabels": {"pod": "b"}}}], "ports": [{"port": 80}]}]});
        let two = json!({"podSelector": {}, "ingress": [{"from": [{"podSelector": {"matchLabels": {"pod": "b"}}}], "ports": [{"port": 81}]}, {"from": [{"namespaceSelector": {"matchLabels": {"ns": "z"}}}]}]});
        let m = l.model(&[one, two.clone(), two]);
        assert_eq!((l.who(&m, "x/a", 80).as_str(), l.who(&m, "x/a", 81).as_str(), l.who(&m, "x/c", 80).as_str()), ("x/b z/a z/b z/c", "x/b z/a z/b z/c", "z/a z/b z/c"));
        // Two chains of three policies, two sets of three selectors, and one chain for b and c.
        assert_eq!((m.chains.len(), m.pods.len(), m.tops.len(), m.ingress.len(), m.egress.len()), (2, 2, 2, 3, 0));
        assert_eq!(m.ingress[&l.at("x/b").ip], m.ingress[&l.at("x/c").ip]);
    }

    /// A rule's peers and ports add up: as many lines as it has of both, not as their product.
    #[test]
    fn a_long_rule_stays_a_short_chain() {
        let l = lab();
        let peers: Vec<Value> = (0..2000).map(|i| json!({"podSelector": {"matchLabels": {"pod": if i == 1500 { "b".to_string() } else { format!("p{i}") }}}})).collect();
        let ports: Vec<Value> = (1..=2000).map(|p| json!({"port": p})).chain([json!({"port": "serve-80"}), json!({"port": "no-such-port"})]).collect();
        let t = std::time::Instant::now();
        let m = l.model(&[json!({"podSelector": {"matchLabels": {"pod": "a"}}, "policyTypes": ["Ingress", "Egress"], "ingress": [{"from": peers, "ports": ports}], "egress": [{"to": peers, "ports": ports}]})]);
        assert!(m.chains.values().map(Vec::len).sum::<usize>() <= 10_000 && t.elapsed().as_secs() < 5, "{:?}", t.elapsed());
        assert_eq!((l.who(&m, "x/a", 1999).as_str(), l.who(&m, "x/a", 2001).as_str(), l.whom(&m, "x/a", 1999).as_str(), l.whom(&m, "x/a", 8080).as_str()), ("x/b", "", "x/b", "x/b"));
        // Made before what refers to it: by its name.
        assert!(m.chains.iter().all(|(name, l)| l.iter().all(|l| !matches!(&l.port, On::Chain(c) if c >= name || !m.chains.contains_key(c)))));
    }

    /// Only an address that is a pod's own, now: an API server that is not kib's gives them all.
    #[test]
    fn a_pod_that_is_over_or_on_its_nodes_network_has_no_address_here() {
        let there = |phase: &str, host: bool| Pod::there(&json!({"spec": {"hostNetwork": host}, "status": {"phase": phase, "podIP": "10.90.1.2"}}));
        assert_eq!([there("Running", false), there("Pending", false), there("Succeeded", false), there("Failed", false), there("Running", true)], [true, true, false, false, false]);
        assert!(Pod::there(&json!({"spec": {"nodeName": "n"}, "status": {"podIP": "10.90.1.2"}})));
    }

    /// kib's DNS is on the node: a policy that lets the cluster's DNS pods be asked opens it.
    #[test]
    fn the_nodes_dns_is_what_kube_dns_is_to_a_policy() {
        let l = lab();
        let open = |rule: Value| {
            let m = l.model(&[json!({"podSelector": {}, "policyTypes": ["Egress"], "egress": [rule]})]);
            [(UDP, 53), (TCP, 53), (TCP, 6443)].map(|(t, p)| opens(&m, l.at("x/a").ip, ip("10.90.0.1"), t, p))
        };
        let to = json!([{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}}, "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}}}]);
        assert_eq!(open(json!({"to": to, "ports": [{"port": 53, "protocol": "UDP"}]})), [true, false, false]);
        assert_eq!(open(json!({"to": to, "ports": [{"port": "dns", "protocol": "UDP"}, {"port": "dns-tcp"}]})), [true, true, false]);
        // Its DNS only, not what else listens on the node.
        assert_eq!(open(json!({"to": to})), [true, true, false]);
        assert_eq!(open(json!({"to": [{"namespaceSelector": {}}]})), [true, true, false]);
        assert_eq!(open(json!({"to": [{"podSelector": {}}]})), [false, false, false]);
        assert_eq!(open(json!({"ports": [{"port": 53, "protocol": "UDP"}]})), [true, false, false]);
        assert_eq!(open(json!({"ports": [{"port": "dns", "protocol": "UDP"}]})), [true, false, false]);
        assert_eq!(open(json!({"to": [{"ipBlock": {"cidr": "0.0.0.0/0", "except": ["10.0.0.0/8"]}}]})), [false, false, false]);
    }

    #[test]
    fn blocks_lose_what_is_left_out_of_them() {
        let r = |c: &str| range(c).unwrap();
        assert_eq!(without(r("0.0.0.0/0"), vec![]), [(0, u32::MAX)]);
        assert_eq!(without(r("10.0.0.0/8"), vec![r("10.255.0.0/16"), r("10.0.0.0/16")]), [(ip("10.1.0.0"), ip("10.254.255.255"))]);
        assert_eq!(without(r("10.0.0.0/30"), vec![r("10.0.0.0/30")]), []);
        assert_eq!(without(r("0.0.0.0/0"), vec![r("128.0.0.0/1"), r("192.0.0.0/2")]), [(0, ip("127.255.255.255"))]);
        assert_eq!(without(r("10.0.0.0/24"), vec![r("10.0.0.16/28"), r("10.0.0.16/30")]), [(ip("10.0.0.0"), ip("10.0.0.15")), (ip("10.0.0.32"), ip("10.0.0.255"))]);
        assert_eq!(merged(vec![(5, 9), (0, 4), (20, u32::MAX), (30, 40)]), [(0, 9), (20, u32::MAX)]);
    }

    #[test]
    fn labels_are_kept_once() {
        let mut shared = Shared::default();
        let l = |v: &str| BTreeMap::from([("a".to_string(), v.to_string())]);
        let (one, two) = (shared.of(l("1")), shared.of(l("1")));
        assert!(Arc::ptr_eq(&one, &two) && !Arc::ptr_eq(&one, &shared.of(l("2"))));
        // Copied when a single pod has them, and still found by the next.
        let (mut mine, held) = (one.clone(), one);
        shared.gather(&mut mine);
        assert!(Arc::ptr_eq(&mine, &held));
        drop((two, held));
        let was = Arc::as_ptr(&mine);
        shared.gather(&mut mine);
        assert!(was != Arc::as_ptr(&mine) && Arc::ptr_eq(&mine, &shared.of(l("1"))) && *mine == l("1"));
        (0..1000).for_each(|i| drop(shared.of(l(&i.to_string()))));
        assert!(shared.0.len() < 50, "{}", shared.0.len());
    }
}
