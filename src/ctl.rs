//! The controllers of the control plane, in one loop driven by the store's
//! events: the scheduler, ReplicaSets, Deployments, the garbage collector,
//! Endpoints, namespaces and the lifecycle of nodes. Each keeps an index of
//! what it needs, updated from the events and from its own writes at once,
//! so it never acts twice on a change it has not seen come back yet.
use crate::api::{self, DelOpts};
use crate::obj::{self, key, s, Req};
use crate::store::{Kind, Store};
use crate::util;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

mod apps;
mod batch;
mod claims;
mod config;
mod heal;
pub(crate) use heal::{PVC_PROTECTION, PV_PROTECTION};
pub(crate) mod crd;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Phase {
    Pending,
    Running,
    Done,
}

/// Rarely-set fields of an indexed `Pod`, allocated only when at least one is present.
#[derive(Clone, PartialEq)]
#[cfg_attr(test, derive(Debug))]
struct PodExtra {
    /// The uid of the controller that owns it, and of every owner.
    owner: Option<Box<str>>,
    owners: Box<[Box<str>]>,
    /// Its containers' declared ports: (name, port, protocol), for named target ports.
    ports: Box<[(Box<str>, u16, Box<str>)]>,
    /// An indexed Job's completion index.
    index: Option<u32>,
    /// spec.hostname and spec.subdomain: its DNS name behind a headless Service of that name.
    hostname: Option<Box<str>>,
    subdomain: Option<Box<str>>,
    /// The host ports it takes on its node: (protocol, port, hostIP).
    host_ports: Box<[(Box<str>, u16, Box<str>)]>,
    /// Extended resources it asks for (example.com/foo), in thousandths.
    ext: Box<[(Box<str>, u64)]>,
    /// The node a preemption made room on for it, while it waits to be scheduled.
    nominated: Option<Box<str>>,
    /// spec.schedulingGroup.podGroupName: the PodGroup (of its namespace) it is scheduled with.
    group: Option<Box<str>>,
}

/// What the controllers remember of one pod.
#[derive(Clone, PartialEq)]
#[cfg_attr(test, derive(Debug))]
struct Pod {
    uid: Box<str>,
    node: Option<Box<str>>,
    ip: Option<Box<str>>,
    /// Its labels packed as `key\0value\0...` in one flat allocation.
    labels: Box<str>,
    extra: Option<Box<PodExtra>>,
    cpu: u64,
    mem: u64,
    created: i64,
    /// When it last became Ready (epoch seconds), for minReadySeconds.
    ready_at: i64,
    /// Its priority, and whether it may preempt others (preemptionPolicy not Never).
    priority: i64,
    phase: Phase,
    ready: bool,
    deleting: bool,
    /// Ended with phase Succeeded (Done covers Failed too).
    succeeded: bool,
    preempts: bool,
}

impl Pod {
    fn of(v: &Value) -> Pod {
        let m = &v["metadata"];
        let (cpu, mem) = obj::requests(&v["spec"]);
        let phase = match s(&v["status"]["phase"]) {
            "Succeeded" | "Failed" => Phase::Done,
            "Running" => Phase::Running,
            _ => Phase::Pending,
        };
        let owner: Option<Box<str>> = m["ownerReferences"].as_array().into_iter().flatten().find(|o| o["controller"] == true).map(|o| s(&o["uid"]).into());
        let owners = owner_uids(v).into_iter().map(Into::into).collect::<Vec<Box<str>>>().into_boxed_slice();
        let mut labels = String::new();
        for (k, lv) in m["labels"].as_object().into_iter().flatten() {
            labels.push_str(k);
            labels.push('\0');
            labels.push_str(s(lv));
            labels.push('\0');
        }
        let index: Option<u32> = m["annotations"]["batch.kubernetes.io/job-completion-index"].as_str().and_then(|i| i.parse().ok());
        let ports: Box<[(Box<str>, u16, Box<str>)]> = v["spec"]["containers"].as_array().into_iter().flatten().flat_map(|c| c["ports"].as_array().cloned().unwrap_or_default())
            .filter_map(|p| Some((s(&p["name"]).into(), p["containerPort"].as_u64()? as u16, p["protocol"].as_str().unwrap_or("TCP").into()))).collect();
        let hostname: Option<Box<str>> = v["spec"]["hostname"].as_str().filter(|h| !h.is_empty()).map(Into::into);
        let subdomain: Option<Box<str>> = v["spec"]["subdomain"].as_str().filter(|h| !h.is_empty()).map(Into::into);
        let host_ports = host_ports(v).into_boxed_slice();
        let ext = extended(&v["spec"]).into_boxed_slice();
        let nominated: Option<Box<str>> = v["status"]["nominatedNodeName"].as_str().filter(|n| !n.is_empty()).map(Into::into);
        let group: Option<Box<str>> = v["spec"]["schedulingGroup"]["podGroupName"].as_str().filter(|n| !n.is_empty()).map(Into::into);
        let has_extra = owner.is_some() || !owners.is_empty() || !ports.is_empty() || index.is_some()
            || hostname.is_some() || subdomain.is_some() || !host_ports.is_empty() || !ext.is_empty()
            || nominated.is_some() || group.is_some();
        let extra = has_extra.then(|| Box::new(PodExtra { owner, owners, ports, index, hostname, subdomain, host_ports, ext, nominated, group }));
        Pod {
            uid: s(&m["uid"]).into(),
            node: v["spec"]["nodeName"].as_str().filter(|n| !n.is_empty()).map(Into::into),
            ip: v["status"]["podIP"].as_str().filter(|i| !i.is_empty()).map(Into::into),
            labels: labels.into_boxed_str(),
            extra,
            cpu,
            mem,
            created: util::epoch(s(&m["creationTimestamp"])),
            ready_at: v["status"]["conditions"].as_array().into_iter().flatten().find(|c| c["type"] == "Ready" && c["status"] == "True")
                .and_then(|c| c["lastTransitionTime"].as_str()).map(util::epoch).unwrap_or(0),
            priority: v["spec"]["priority"].as_i64().unwrap_or(0),
            phase,
            ready: v["status"]["conditions"].as_array().into_iter().flatten().any(|c| c["type"] == "Ready" && c["status"] == "True"),
            deleting: !m["deletionTimestamp"].is_null(),
            succeeded: s(&v["status"]["phase"]) == "Succeeded",
            preempts: v["spec"]["preemptionPolicy"] != "Never",
        }
    }

    fn owner(&self) -> Option<&str> {
        self.extra.as_deref().and_then(|e| e.owner.as_deref())
    }
    fn owners(&self) -> &[Box<str>] {
        self.extra.as_deref().map_or(&[], |e| &e.owners)
    }
    fn ports(&self) -> &[(Box<str>, u16, Box<str>)] {
        self.extra.as_deref().map_or(&[], |e| &e.ports)
    }
    pub(super) fn index(&self) -> Option<u32> {
        self.extra.as_deref().and_then(|e| e.index)
    }
    fn hostname(&self) -> Option<&str> {
        self.extra.as_deref().and_then(|e| e.hostname.as_deref())
    }
    fn subdomain(&self) -> Option<&str> {
        self.extra.as_deref().and_then(|e| e.subdomain.as_deref())
    }
    fn host_ports(&self) -> &[(Box<str>, u16, Box<str>)] {
        self.extra.as_deref().map_or(&[], |e| &e.host_ports)
    }
    fn ext(&self) -> &[(Box<str>, u64)] {
        self.extra.as_deref().map_or(&[], |e| &e.ext)
    }
    fn nominated(&self) -> Option<&str> {
        self.extra.as_deref().and_then(|e| e.nominated.as_deref())
    }
    fn group(&self) -> Option<&str> {
        self.extra.as_deref().and_then(|e| e.group.as_deref())
    }
    pub(super) fn label(&self, key: &str) -> Option<&str> {
        flat_label(&self.labels, key)
    }

    /// Counts against its node's capacity.
    fn holds(&self) -> bool {
        self.node.is_some() && self.phase != Phase::Done
    }

    fn active(&self) -> bool {
        !self.deleting && self.phase != Phase::Done
    }
}

fn flat_label<'a>(labels: &'a str, key: &str) -> Option<&'a str> {
    let mut it = labels.split('\0');
    while let (Some(k), Some(v)) = (it.next(), it.next()) {
        if k == key {
            return Some(v);
        }
    }
    None
}

/// An event as the loop takes it from the store: its version, what it is, its key, its object.
type Event = (u64, Kind, Arc<str>, crate::store::O);

/// An event's object as the controllers take it in: a pod as their index keeps it, made
/// from its text in the parallel part of a round; anything else whole.
enum Seen {
    /// A pod's change the index has already: the controllers' own write, or one before it.
    Known,
    Pod(Pod),
    /// An Event no object owns, as most of what a busy cluster writes is: the controllers keep
    /// nothing of it, and read only its uid (what it would be an owner by).
    Bare(Box<str>),
    Other(Value),
}

impl Seen {
    fn of(k: &str, o: &crate::store::Obj) -> Seen {
        if k.starts_with("pods/") {
            return Seen::Pod(Pod::of_raw(&o.raw));
        }
        if k.starts_with("events/") && !o.raw.contains("\"ownerReferences\"") {
            if let Some(uid) = event_uid_fast(&o.raw) {
                return Seen::Bare(uid);
            }
        }
        // Endpoints and EndpointSlices: `observe` reads their metadata only (their labels,
        // owners and version), and a large Service's are large: their addresses are passed over.
        if k.starts_with("endpoints/") || k.starts_with("endpointslices/") {
            if let Some(meta) = metadata_fast(&o.raw) {
                return Seen::Other(Value::Object([("metadata".to_string(), meta)].into_iter().collect()));
            }
        }
        Seen::Other(o.value())
    }
}

#[derive(Default, Clone)]
struct Node {
    ready: bool,
    unschedulable: bool,
    labels: HashMap<String, String>,
    taints: Vec<Value>,
    pods: u64,
    cpu: u64,
    mem: u64,
    max_pods: u64,
    max_cpu: u64,
    max_mem: u64,
    /// The last sign of life: the lease's renewal or the Ready condition's heartbeat.
    seen: i64,
    /// The host ports its pods hold: (protocol, port, hostIP).
    host_ports: Vec<(Box<str>, u16, Box<str>)>,
    /// Extended resources: what it has and what its pods use, in thousandths.
    ext_cap: HashMap<String, u64>,
    ext_used: HashMap<String, u64>,
    /// It gives each volume a directory of its own, and removes it (voldata::knows_own_dirs).
    own_dirs: bool,
}

/// The pods a ReplicaSet owns, counted (`Ctl::count_owned`).
#[derive(Default)]
struct Owned {
    /// Those that count: neither ended nor being deleted; of them, the Ready ones, and those
    /// Ready for minReadySeconds.
    active: usize,
    ready: usize,
    available: usize,
    /// One at least has labels the selector does not match.
    strays: bool,
}

struct Svc {
    selector: Vec<Req>,
    /// The pods of its namespace its selector matches, kept from the pods' events: its
    /// endpoints are made from these, not from a search through the namespace.
    pods: HashSet<Arc<str>>,
}

pub struct Ctl {
    /// Where the next scheduling round's search through the nodes starts.
    next_node: usize,
    /// A node changed in a way that may let unschedulable pods fit.
    retry_unschedulable: bool,
    /// The CRDs whose kinds, status or cleanup were last seen to.
    crds: crd::Seen,
    /// Pods and ReplicaSets/ReplicationControllers by namespace, for adoption.
    pods_by_ns: HashMap<String, HashSet<Arc<str>>>,
    /// The pods no controller owns, by namespace: the only ones a controller may adopt.
    loose: HashMap<String, HashSet<Arc<str>>>,
    /// The pods a preemption named a node for: the scheduler keeps their room there.
    nominated: HashSet<Arc<str>>,
    /// ResourceQuotas by namespace: counted again when anything there changes.
    quotas_by_ns: HashMap<String, HashSet<String>>,
    /// PodDisruptionBudgets by namespace: their status follows the pods.
    pdbs_by_ns: HashMap<String, HashSet<String>>,
    /// ReplicaSets with pods ready but not yet for minReadySeconds: looked at again on the tick.
    recheck: HashSet<String>,
    rs_by_ns: HashMap<String, HashSet<String>>,
    st: Arc<Store>,
    sub: crate::store::WatchSub,
    cursor: u64,
    pods: HashMap<Arc<str>, Pod>,
    /// The pods the index has as the controllers wrote them, their events still to come: the
    /// version of each. An event older than that is of a pod as it was before (`observe_a_pod`).
    ahead: HashMap<Arc<str>, u64>,
    /// Owner uid to the keys of its dependents, of every kind; and the owners of what is not a pod.
    deps: HashMap<Box<str>, HashSet<Arc<str>>>,
    owners_of: HashMap<Arc<str>, Vec<String>>,
    /// ReplicaSet uid to its key.
    rs_by_uid: HashMap<String, String>,
    nodes: HashMap<String, Node>,
    /// Services by namespace, then by key: a pod's change looks at its namespace's only.
    services: HashMap<String, HashMap<String, Svc>>,
    /// The Services each EndpointSlice's text names as its own (`slice_services`), read once
    /// per stored object: the weak reference tells the object read from one put in its place.
    slice_names: HashMap<Arc<str>, (std::sync::Weak<crate::store::Obj>, Box<[Box<str>]>)>,
    /// The version of each EndpointSlice as the controller last wrote (or removed) it: the
    /// event of its own write is not a change by another to look into.
    own_slices: HashMap<String, u64>,
    pending: VecDeque<Arc<str>>,
    queued: HashSet<Arc<str>>,
    unschedulable: HashSet<Arc<str>>,
    dirty_rs: HashSet<String>,
    dirty_deploy: HashSet<String>,
    dirty_svc: HashSet<String>,
    /// Last publish time and deferred deadline for large Services (>= 256 pods) in `Ctl::run`.
    svc_pub: HashMap<String, Instant>,
    svc_deferred: HashMap<String, Instant>,
    dirty_ns: HashSet<String>,
    /// Namespaces still emptying: looked at again on the tick.
    dirty_ns_later: HashSet<String>,
    /// StatefulSets that could not make a pod whose name another pod still has.
    retry_ss: HashSet<String>,
    /// The workloads whose last pod was refused (Pod Security, a quota), and how many times in a row.
    refused: HashMap<String, u32>,
    /// The workloads that roll out on a change of their configuration, by key; the keys of
    /// those that refer to each ConfigMap and Secret; those to hash again.
    cfg_users: HashMap<String, config::User>,
    cfg_index: HashMap<String, HashSet<String>>,
    dirty_cfg: HashSet<String>,
    /// The pod garbage collector's memory, and the volume controllers'.
    gc: heal::Gc,
    vols: heal::Storage,
    /// The volumes and claims not bound yet.
    unbound: claims::Unbound,
    /// The pods of each PodGroup (`namespace/name`) that some pod names in spec.schedulingGroup:
    /// empty but for gang scheduling, which nothing else pays for.
    groups: HashMap<Box<str>, HashSet<Arc<str>>>,
    /// Jobs waiting out the backoff after a failed pod: when (epoch seconds) to look again.
    job_backoff: HashMap<String, i64>,
}

/// The CEL type of a field path in an OpenAPI v3 schema (a CRD's): dyn when it says nothing.
fn schema_type(sch: &Value, path: &[String]) -> Result<crate::cel::Ty, String> {
    use crate::cel::Ty;
    let mut cur = sch;
    for (i, name) in path.iter().enumerate() {
        // apiVersion, kind and metadata are every object's, the schema says it or not.
        if i == 0 && matches!(name.as_str(), "apiVersion" | "kind" | "metadata") && !cur["properties"][name].is_object() {
            return Ok(if name == "metadata" { Ty::Map } else { Ty::Str });
        }
        let next = if cur["properties"][name].is_object() {
            &cur["properties"][name]
        } else if cur["additionalProperties"].is_object() {
            &cur["additionalProperties"]
        } else if cur["properties"].is_object() && cur["x-kubernetes-preserve-unknown-fields"] != true && cur["additionalProperties"] != true {
            return Err(format!("undefined field '{name}'"));
        } else {
            return Ok(Ty::Dyn);
        };
        cur = next;
    }
    if cur["x-kubernetes-int-or-string"] == true || cur["x-kubernetes-preserve-unknown-fields"] == true {
        return Ok(Ty::Dyn);
    }
    Ok(match s(&cur["type"]) {
        "integer" => Ty::Int,
        "number" => Ty::Double,
        "string" if cur["format"].is_null() || cur["format"] == "" => Ty::Str,
        "boolean" => Ty::Bool,
        "object" => Ty::Map,
        "array" => Ty::List,
        _ => Ty::Dyn,
    })
}

/// The cluster's CA certificate, published in every namespace.
static ROOT_CA: std::sync::OnceLock<String> = std::sync::OnceLock::new();

pub fn set_root_ca(pem: String) {
    let _ = ROOT_CA.set(pem);
}

/// `--claims-dir`: where the nodes keep the volumes of the `standard` class made from now on.
static CLAIMS_DIR: std::sync::OnceLock<String> = std::sync::OnceLock::new();

pub fn set_claims_dir(dir: &str) -> Result<(), String> {
    let d = dir.trim_end_matches('/');
    if !d.starts_with('/') || d.split('/').any(|c| c == "..") {
        return Err(format!("{dir}: an absolute path expected, without '..', other than /"));
    }
    let _ = CLAIMS_DIR.set(d.to_string());
    Ok(())
}

pub fn claims_dir() -> Option<&'static str> {
    CLAIMS_DIR.get().map(String::as_str)
}

/// The class's parameter that says so: a node finds in it where a claim not bound yet will be.
pub const CLAIMS_PARAM: &str = "claims-dir";

/// The `standard` class says where its volumes go (`dir`), or nothing: in each node's `--dir`.
fn claims_in(st: &Store, dir: Option<&str>) {
    let k = key("storageclasses", "", "standard");
    let done = st.write(|g| {
        let Some(mut sc) = g.value(&k).filter(|c| c["provisioner"] == "kib.io/local" && c["parameters"][CLAIMS_PARAM].as_str() != dir) else { return };
        match dir {
            Some(d) => sc["parameters"][CLAIMS_PARAM] = json!(d),
            None => drop(sc["parameters"].as_object_mut().and_then(|p| p.remove(CLAIMS_PARAM))),
        }
        g.put(&k, sc);
        info!("storage class standard: volumes made from now on are in {} of their node", dir.unwrap_or("the --dir"));
    });
    if let Err(e) = done {
        warn!("storage class standard: its {CLAIMS_PARAM} not on disk: {e}");
    }
}

pub fn start(st: Arc<Store>, advertise: Option<(String, u16)>) {
    bootstrap(&st, advertise);
    claims_in(&st, claims_dir());
    info!("controllers: starting");
    let st2 = st.clone();
    let spawned = std::thread::Builder::new().name("controllers".into()).spawn(move || loop {
        // A bug that panics here must not leave the cluster without controllers: they start
        // again from the store, which their indexes are rebuilt from anyway.
        let st = st.clone();
        let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            Ctl::new(st).run()
        }));
        if run.is_err() {
            error!("the controllers stopped on an error; starting them again");
            std::thread::sleep(Duration::from_secs(1));
        }
    });
    if let Err(e) = spawned {
        error!("controllers: cannot start their thread: {e}; nothing is scheduled nor reconciled");
    }
    let me = format!("{}_{}", std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap_or_default().trim(), util::hex(&util::random(8)));
    let spawned = std::thread::Builder::new().name("leader-leases".into()).spawn(move || loop {
        let _ = st2.write(|g| leader_leases(g, &me, &util::now_micro()));
        std::thread::sleep(Duration::from_secs(2));
    });
    if let Err(e) = spawned {
        error!("controllers: cannot start the leader leases' thread: {e}");
    }
}

/// The scheduler's and the controller manager's leader Leases (kube-system/kube-scheduler and
/// kube-controller-manager), held by the server that runs them (`me`: its host name and an id of
/// this process, as kube-scheduler names itself) and renewed every 2 s as theirs are: tools that
/// read them to find the active one (and the conformance tests) see which server leads.
fn leader_leases(g: &mut crate::store::Inner, me: &str, now: &str) {
    for name in ["kube-scheduler", "kube-controller-manager"] {
        let k = key("leases", "kube-system", name);
        match g.value(&k) {
            Some(mut l) => {
                if l["spec"]["holderIdentity"] != me {
                    // Taken over from a server that no longer leads.
                    l["spec"]["holderIdentity"] = json!(me);
                    l["spec"]["acquireTime"] = json!(now);
                    l["spec"]["leaseTransitions"] = json!(l["spec"]["leaseTransitions"].as_i64().unwrap_or(0) + 1);
                }
                l["spec"]["renewTime"] = json!(now);
                l["spec"]["leaseDurationSeconds"] = json!(15);
                g.put(&k, l);
            }
            None => {
                let l = json!({"apiVersion": "coordination.k8s.io/v1", "kind": "Lease", "metadata": {"name": name, "namespace": "kube-system"},
                    "spec": {"holderIdentity": me, "leaseDurationSeconds": 15, "acquireTime": now, "renewTime": now, "leaseTransitions": 0}});
                if let Err(e) = api::create(g, obj::res("leases"), "kube-system", l) {
                    warn!("lease kube-system/{name}: {}", e.1["message"]);
                }
            }
        }
    }
}

/// A service account token Secret, filled: its token (bound to the account and the Secret,
/// with no end but theirs), the cluster's CA and the namespace. Left as it is while its
/// account does not exist.
fn token_secret(g: &mut crate::store::Inner, k: &str) {
    let Some(mut sec) = g.value(k) else { return };
    if !sec["data"]["token"].is_null() || !sec["metadata"]["deletionTimestamp"].is_null() {
        return;
    }
    let ns = s(&sec["metadata"]["namespace"]).to_string();
    let account = s(&sec["metadata"]["annotations"]["kubernetes.io/service-account.name"]).to_string();
    let Some(sa) = g.value(&key("serviceaccounts", &ns, &account)) else { return };
    let (name, uid) = (s(&sec["metadata"]["name"]).to_string(), s(&sec["metadata"]["uid"]).to_string());
    let binding = crate::sa::Binding { namespace: &ns, account: &account, account_uid: s(&sa["metadata"]["uid"]), pod: None, node: None, secret: Some((&name, &uid)) };
    let (token, _) = match crate::sa::issue(&binding, &[crate::sa::issuer().to_string()], 100 * 365 * 86400) {
        Ok(t) => t,
        Err(e) => return warn!("secret {ns}/{name}: no token for serviceaccount {account}: {e}"),
    };
    debug!("secret {ns}/{name}: a token for serviceaccount {account}");
    if !sec["data"].is_object() {
        sec["data"] = json!({});
    }
    sec["data"]["token"] = json!(util::b64(token.as_bytes()));
    sec["data"]["namespace"] = json!(util::b64(ns.as_bytes()));
    if let Some(ca) = ROOT_CA.get() {
        sec["data"]["ca.crt"] = json!(util::b64(ca.as_bytes()));
    }
    sec["metadata"]["annotations"]["kubernetes.io/service-account.uid"] = sa["metadata"]["uid"].clone();
    g.put(k, sec);
}

/// The namespaces every cluster has.
/// The `kubernetes` Service's Endpoints and EndpointSlice: the API servers' addresses, as the
/// API server's endpoint reconciler keeps them (written only when they change).
fn kubernetes_endpoints(g: &mut crate::store::Inner, ips: &[String], port: u16) {
    let subsets = json!([{"addresses": ips.iter().map(|ip| json!({"ip": ip})).collect::<Vec<_>>(), "ports": [{"name": "https", "port": port, "protocol": "TCP"}]}]);
    match g.value("endpoints/default/kubernetes") {
        Some(mut e) => {
            if e["subsets"] != subsets {
                info!("service default/kubernetes: the API servers are {ips:?}");
                e["subsets"] = subsets;
                g.put("endpoints/default/kubernetes", e);
            }
        }
        None => {
            let e = json!({"metadata": {"name": "kubernetes", "namespace": "default", "labels": {"endpointslice.kubernetes.io/skip-mirror": "true"}}, "subsets": subsets});
            let _ = api::create(g, obj::res("endpoints"), "default", e);
        }
    }
    let family = if ips.first().is_some_and(|ip| ip.contains(':')) { "IPv6" } else { "IPv4" };
    let slice_endpoints = json!(ips.iter().map(|ip| json!({"addresses": [ip], "conditions": {"ready": true}})).collect::<Vec<_>>());
    let slice_ports = json!([{"name": "https", "port": port, "protocol": "TCP"}]);
    let sk = "endpointslices/default/kubernetes";
    match g.value(sk) {
        Some(mut e) => {
            if e["endpoints"] != slice_endpoints || e["ports"] != slice_ports {
                e["endpoints"] = slice_endpoints;
                e["ports"] = slice_ports;
                g.put(sk, e);
            }
        }
        None => {
            let e = json!({"metadata": {"name": "kubernetes", "namespace": "default", "labels": {"kubernetes.io/service-name": "kubernetes", "endpointslice.kubernetes.io/managed-by": "endpointslice-controller.k8s.io"}},
                "addressType": family, "endpoints": slice_endpoints, "ports": slice_ports});
            let _ = api::create(g, obj::res("endpointslices"), "default", e);
        }
    }
}

fn bootstrap(st: &Store, advertise: Option<(String, u16)>) {
    let done = st.write(|g| {
        for ns in ["default", "kube-system", "kube-public", "kube-node-lease"] {
            if !g.contains(&key("namespaces", "", ns)) {
                match api::create(g, obj::res("namespaces"), "", json!({"metadata": {"name": ns}})) {
                    Ok(_) => info!("namespace {ns} created"),
                    Err((_, e)) => warn!("namespace {ns}: {}", e["message"]),
                }
            }
        }
        // RBAC's bootstrap policy: the default roles and bindings.
        crate::rbac::bootstrap(g);
        // The control plane's components, as `kubectl get componentstatuses` lists them.
        for (name, message) in [("scheduler", "ok"), ("controller-manager", "ok"), ("etcd-0", "{\"health\":\"true\",\"reason\":\"\"}")] {
            if !g.contains(&key("componentstatuses", "", name)) {
                let cs = json!({"metadata": {"name": name}, "conditions": [{"type": "Healthy", "status": "True", "message": message, "error": null}]});
                let _ = api::create(g, obj::res("componentstatuses"), "", cs);
            }
        }
        // The StorageClass of kib's local claims: the default one, unless another is already
        // (it comes back at each start when someone took it off).
        if !g.contains("storageclasses//standard") {
            let default = api::default_class(g).is_none().to_string();
            let sc = json!({"metadata": {"name": "standard", "annotations": {"storageclass.kubernetes.io/is-default-class": default}},
                "provisioner": "kib.io/local", "reclaimPolicy": "Delete", "volumeBindingMode": "Immediate"});
            let _ = api::create(g, obj::res("storageclasses"), "", sc);
        }
        // kube-dns, the cluster DNS every node serves (dns.rs): the tenth address.
        if !g.contains("services/kube-system/kube-dns") {
            let ip = format!("{}.0.10", api::net().services);
            let svc = json!({"metadata": {"name": "kube-dns", "namespace": "kube-system", "labels": {"k8s-app": "kube-dns", "kubernetes.io/name": "CoreDNS"}},
                "spec": {"type": "ClusterIP", "clusterIP": ip, "clusterIPs": [ip], "sessionAffinity": "None",
                    "ports": [{"name": "dns", "port": 53, "protocol": "UDP", "targetPort": 53}, {"name": "dns-tcp", "port": 53, "protocol": "TCP", "targetPort": 53}]}});
            if let Err((_, e)) = api::create(g, obj::res("services"), "kube-system", svc) {
                warn!("service kube-system/kube-dns: {}", e["message"]);
            }
        }
        // The `kubernetes` service every cluster has: the first address of the service
        // network, to the API server's own address (set again at every start).
        let Some((ip, port)) = &advertise else { return };
        if !g.contains("services/default/kubernetes") {
            let cluster_ip = format!("{}.0.1", api::net().services);
            let svc = json!({"metadata": {"name": "kubernetes", "namespace": "default", "labels": {"component": "apiserver", "provider": "kubernetes"}},
                "spec": {"type": "ClusterIP", "clusterIP": cluster_ip, "clusterIPs": [cluster_ip], "sessionAffinity": "None",
                    "ports": [{"name": "https", "port": 443, "protocol": "TCP", "targetPort": *port}]}});
            if let Err((_, e)) = api::create(g, obj::res("services"), "default", svc) {
                warn!("service default/kubernetes: {}", e["message"]);
            }
        }
        // Every API server's address in a replicated control plane, else this one's.
        let ips = crate::replica::api_ips().filter(|l| !l.is_empty()).unwrap_or_else(|| vec![ip.clone()]);
        kubernetes_endpoints(g, &ips, *port);
        // The service network as a ServiceCIDR named kubernetes, Ready.
        if g.value("servicecidrs/kubernetes").is_none() {
            let cidr = json!({"metadata": {"name": "kubernetes"}, "spec": {"cidrs": [format!("{}.0.0/16", api::net().services)]},
                "status": {"conditions": [{"type": "Ready", "status": "True", "reason": "", "message": "Kubernetes Service CIDR is ready", "lastTransitionTime": util::now()}]}});
            let _ = api::create(g, obj::res("servicecidrs"), "", cidr);
        }
    });
    if let Err(e) = done {
        warn!("controllers: the cluster's first objects not all on disk: {e}");
    }
}

/// Early-exit JSON reader for top-level `metadata` (skips trailing multi-MB `subsets` in Endpoints).
fn metadata_fast(raw: &str) -> Option<Value> {
    struct MetaOf<'a>(&'a mut Option<Value>);
    impl<'de> serde::de::DeserializeSeed<'de> for MetaOf<'_> {
        type Value = ();
        fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
            d.deserialize_any(self)
        }
    }
    impl<'de> serde::de::Visitor<'de> for MetaOf<'_> {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("an object")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
            while let Some(k) = map.next_key_seed(obj::Text)? {
                if k == "metadata" {
                    *self.0 = Some(map.next_value::<Value>()?);
                    return Ok(());
                }
                map.next_value::<serde::de::IgnoredAny>()?;
            }
            *self.0 = Some(Value::Null);
            Ok(())
        }
    }
    let mut found = None;
    let _ = serde::de::DeserializeSeed::deserialize(MetaOf(&mut found), &mut serde_json::Deserializer::from_str(raw));
    found
}

enum OwnerState {
    Leave,
    StripGone,
    Delete,
}

/// Re-reads `k`'s stored `metadata.ownerReferences` under the store write lock `g` immediately
/// before GC deletion: leaves the object untouched if `gone` is no longer listed (owner changed or
/// disowned), strips `gone` if another owner is still alive, or allows deletion otherwise.
fn check_stored_owners(g: &crate::store::Inner, k: &str, gone: &str) -> OwnerState {
    let Some(o) = g.get(k) else {
        return OwnerState::Leave;
    };
    if !o.raw.contains("\"ownerReferences\"") {
        return OwnerState::Leave;
    }
    let meta = metadata_fast(&o.raw).unwrap_or(Value::Null);
    let Some(owners) = meta["ownerReferences"].as_array() else {
        return OwnerState::Leave;
    };
    if !owners.iter().any(|r| r["uid"] == gone) {
        return OwnerState::Leave;
    }
    let ns = obj::split_key(k).0;
    let other_alive = owners.iter().filter(|r| r["uid"] != gone).any(|r| {
        let Some(res) = obj::all().find(|x| x.kind == s(&r["kind"]) && x.gv() == s(&r["apiVersion"])) else { return false };
        let ok = key(res.store(), if res.namespaced { ns } else { "" }, s(&r["name"]));
        g.get(&ok).and_then(|ow| metadata_fast(&ow.raw)).is_some_and(|m| m["uid"] == r["uid"] && m["deletionTimestamp"].is_null())
    });
    if other_alive { OwnerState::StripGone } else { OwnerState::Delete }
}

/// Early-exit JSON reader for `metadata.uid` on unowned Events without building a `Value` tree.
fn event_uid_fast(raw: &str) -> Option<Box<str>> {
    struct MetaUid<'a>(&'a mut Option<Box<str>>);
    impl<'de> serde::de::DeserializeSeed<'de> for MetaUid<'_> {
        type Value = ();
        fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
            d.deserialize_any(self)
        }
    }
    impl<'de> serde::de::Visitor<'de> for MetaUid<'_> {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("metadata object")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
            while let Some(k) = map.next_key_seed(obj::Text)? {
                if k == "uid" {
                    if let Some(u) = map.next_value_seed(OptStr)? {
                        *self.0 = Some(u.as_ref().into());
                        return Ok(());
                    }
                    return Ok(());
                }
                map.next_value::<serde::de::IgnoredAny>()?;
            }
            *self.0 = Some(Box::from(""));
            Ok(())
        }
    }
    struct Top<'a>(&'a mut Option<Box<str>>);
    impl<'de> serde::de::DeserializeSeed<'de> for Top<'_> {
        type Value = ();
        fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
            d.deserialize_any(self)
        }
    }
    impl<'de> serde::de::Visitor<'de> for Top<'_> {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("event object")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
            while let Some(k) = map.next_key_seed(obj::Text)? {
                if k == "metadata" {
                    let _ = map.next_value_seed(MetaUid(self.0));
                    return Ok(());
                }
                map.next_value::<serde::de::IgnoredAny>()?;
            }
            *self.0 = Some(Box::from(""));
            Ok(())
        }
    }
    let mut found = None;
    let _ = serde::de::DeserializeSeed::deserialize(Top(&mut found), &mut serde_json::Deserializer::from_str(raw));
    found
}

/// Lenient JSON scalar seeds that silently ignore unexpected types (matching `serde_json::Value`
/// accessors such as `.as_str()`, `.as_i64()`, `.as_u64()`, `obj::quantity`, and `!is_null()`).
struct OptStr;
impl<'de> serde::de::DeserializeSeed<'de> for OptStr {
    type Value = Option<std::borrow::Cow<'de, str>>;
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        d.deserialize_any(self)
    }
}
impl<'de> serde::de::Visitor<'de> for OptStr {
    type Value = Option<std::borrow::Cow<'de, str>>;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("any") }
    fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Self::Value, E> { Ok(Some(std::borrow::Cow::Borrowed(v))) }
    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> { Ok(Some(std::borrow::Cow::Owned(v.to_string()))) }
    fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> { Ok(None) }
    fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> { Ok(None) }
    fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> { Ok(None) }
    fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> { Ok(None) }
    fn visit_unit<E>(self) -> Result<Self::Value, E> { Ok(None) }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
        Ok(None)
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        while map.next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

struct OptI64;
impl<'de> serde::de::DeserializeSeed<'de> for OptI64 {
    type Value = Option<i64>;
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> { d.deserialize_any(self) }
}
impl<'de> serde::de::Visitor<'de> for OptI64 {
    type Value = Option<i64>;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("any") }
    fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> { Ok(Some(v)) }
    fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> { Ok(i64::try_from(v).ok()) }
    fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> { Ok(None) }
    fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> { Ok(None) }
    fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> { Ok(None) }
    fn visit_unit<E>(self) -> Result<Self::Value, E> { Ok(None) }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
        Ok(None)
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        while map.next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

struct OptU64;
impl<'de> serde::de::DeserializeSeed<'de> for OptU64 {
    type Value = Option<u64>;
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> { d.deserialize_any(self) }
}
impl<'de> serde::de::Visitor<'de> for OptU64 {
    type Value = Option<u64>;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("any") }
    fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> { Ok(Some(v)) }
    fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> { Ok(u64::try_from(v).ok()) }
    fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> { Ok(None) }
    fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> { Ok(None) }
    fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> { Ok(None) }
    fn visit_unit<E>(self) -> Result<Self::Value, E> { Ok(None) }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
        Ok(None)
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        while map.next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

struct OptBool;
impl<'de> serde::de::DeserializeSeed<'de> for OptBool {
    type Value = Option<bool>;
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> { d.deserialize_any(self) }
}
impl<'de> serde::de::Visitor<'de> for OptBool {
    type Value = Option<bool>;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("any") }
    fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> { Ok(Some(v)) }
    fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> { Ok(None) }
    fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> { Ok(None) }
    fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> { Ok(None) }
    fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> { Ok(None) }
    fn visit_unit<E>(self) -> Result<Self::Value, E> { Ok(None) }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
        Ok(None)
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        while map.next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

struct OptQty;
impl<'de> serde::de::DeserializeSeed<'de> for OptQty {
    type Value = Option<f64>;
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> { d.deserialize_any(self) }
}
impl<'de> serde::de::Visitor<'de> for OptQty {
    type Value = Option<f64>;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("any") }
    fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E> { Ok(Some(v)) }
    fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> { Ok(Some(v as f64)) }
    fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> { Ok(Some(v as f64)) }
    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> { Ok(obj::quantity_str(v)) }
    fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> { Ok(None) }
    fn visit_unit<E>(self) -> Result<Self::Value, E> { Ok(None) }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
        Ok(None)
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        while map.next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

struct IsNonNull;
impl<'de> serde::de::DeserializeSeed<'de> for IsNonNull {
    type Value = bool;
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<bool, D::Error> { d.deserialize_any(self) }
}
impl<'de> serde::de::Visitor<'de> for IsNonNull {
    type Value = bool;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("any") }
    fn visit_unit<E>(self) -> Result<bool, E> { Ok(false) }
    fn visit_bool<E>(self, _: bool) -> Result<bool, E> { Ok(true) }
    fn visit_i64<E>(self, _: i64) -> Result<bool, E> { Ok(true) }
    fn visit_u64<E>(self, _: u64) -> Result<bool, E> { Ok(true) }
    fn visit_f64<E>(self, _: f64) -> Result<bool, E> { Ok(true) }
    fn visit_str<E>(self, _: &str) -> Result<bool, E> { Ok(true) }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<bool, A::Error> {
        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
        Ok(true)
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<bool, A::Error> {
        while map.next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?.is_some() {}
        Ok(true)
    }
}

impl Pod {
    /// Parses a stored pod's JSON directly into an indexed `Pod` in a single streaming pass with
    /// zero intermediate `serde_json::Value` trees.
    fn of_raw(raw: &str) -> Pod {
        #[derive(Default)]
        struct ResMap {
            cpu: Option<f64>,
            mem: Option<f64>,
            ext: Vec<(Box<str>, Option<f64>)>,
        }
        #[derive(Default)]
        struct ResPair {
            req: ResMap,
            lim: ResMap,
        }
        struct RawPod {
            uid: Box<str>,
            node: Option<Box<str>>,
            ip: Option<Box<str>>,
            labels: Box<str>,
            owner: Option<Box<str>>,
            owners: Vec<Box<str>>,
            ports: Vec<(Box<str>, u16, Box<str>)>,
            host_ports: Vec<(Box<str>, u16, Box<str>)>,
            index: Option<u32>,
            hostname: Option<Box<str>>,
            subdomain: Option<Box<str>>,
            nominated: Option<Box<str>>,
            group: Option<Box<str>>,
            created: i64,
            ready_at: i64,
            priority: i64,
            phase: Phase,
            ready: bool,
            deleting: bool,
            succeeded: bool,
            preempts: bool,
            // Pod-level resources and RuntimeClass overhead (cpu, mem only).
            pod_req_cpu: Option<f64>,
            pod_req_mem: Option<f64>,
            pod_lim_cpu: Option<f64>,
            pod_lim_mem: Option<f64>,
            over_cpu: Option<f64>,
            over_mem: Option<f64>,
            // Regular containers' accumulated cpu/mem requests.
            c_cpu_any: bool,
            c_cpu_sum: f64,
            c_mem_any: bool,
            c_mem_sum: f64,
            // Init containers' accumulated sidecar/peak cpu/mem requests.
            i_cpu_any: bool,
            i_cpu_sidecars: f64,
            i_cpu_peak: f64,
            i_mem_any: bool,
            i_mem_sidecars: f64,
            i_mem_peak: f64,
            // Extended resources (empty = 0 allocs on normal pods).
            c_ext: Vec<(Vec<(Box<str>, Option<f64>)>, Vec<(Box<str>, Option<f64>)>)>,
            init_ext: Vec<(bool, Vec<(Box<str>, Option<f64>)>, Vec<(Box<str>, Option<f64>)>)>,
        }
        impl Default for RawPod {
            fn default() -> Self {
                RawPod {
                    uid: Box::from(""),
                    node: None,
                    ip: None,
                    labels: Box::from(""),
                    owner: None,
                    owners: Vec::new(),
                    ports: Vec::new(),
                    host_ports: Vec::new(),
                    index: None,
                    hostname: None,
                    subdomain: None,
                    nominated: None,
                    group: None,
                    created: util::epoch(""),
                    ready_at: 0,
                    priority: 0,
                    phase: Phase::Pending,
                    ready: false,
                    deleting: false,
                    succeeded: false,
                    preempts: true,
                    pod_req_cpu: None,
                    pod_req_mem: None,
                    pod_lim_cpu: None,
                    pod_lim_mem: None,
                    over_cpu: None,
                    over_mem: None,
                    c_cpu_any: false,
                    c_cpu_sum: 0.0,
                    c_mem_any: false,
                    c_mem_sum: 0.0,
                    i_cpu_any: false,
                    i_cpu_sidecars: 0.0,
                    i_cpu_peak: 0.0,
                    i_mem_any: false,
                    i_mem_sidecars: 0.0,
                    i_mem_peak: 0.0,
                    c_ext: Vec::new(),
                    init_ext: Vec::new(),
                }
            }
        }

        struct LabelsSeed;
        impl<'de> serde::de::DeserializeSeed<'de> for LabelsSeed {
            type Value = Box<str>;
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<Box<str>, D::Error> { d.deserialize_any(self) }
        }
        impl<'de> serde::de::Visitor<'de> for LabelsSeed {
            type Value = Box<str>;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("labels") }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Box<str>, A::Error> {
                let mut buf = String::new();
                let mut prev = (0usize, 0usize);
                let mut has_prev = false;
                let mut sorted = true;
                let mut pairs: Vec<(String, String)> = Vec::new();
                while let Some(k) = map.next_key_seed(obj::Text)? {
                    let v = map.next_value_seed(OptStr)?.unwrap_or(std::borrow::Cow::Borrowed(""));
                    if sorted {
                        if has_prev && k.as_ref() <= &buf[prev.0..prev.1] {
                            sorted = false;
                            let mut it = buf.split('\0');
                            while let (Some(ek), Some(ev)) = (it.next(), it.next()) {
                                pairs.push((ek.to_string(), ev.to_string()));
                            }
                            buf.clear();
                            pairs.push((k.into_owned(), v.into_owned()));
                        } else {
                            let s = buf.len();
                            buf.push_str(&k);
                            prev = (s, buf.len());
                            buf.push('\0');
                            buf.push_str(&v);
                            buf.push('\0');
                            has_prev = true;
                        }
                    } else {
                        pairs.push((k.into_owned(), v.into_owned()));
                    }
                }
                if !sorted {
                    let mut ordered = std::collections::BTreeMap::new();
                    for (k, v) in pairs {
                        ordered.insert(k, v);
                    }
                    for (k, v) in ordered {
                        buf.push_str(&k);
                        buf.push('\0');
                        buf.push_str(&v);
                        buf.push('\0');
                    }
                }
                Ok(buf.into_boxed_str())
            }
            fn visit_bool<E>(self, _: bool) -> Result<Box<str>, E> { Ok(Box::from("")) }
            fn visit_i64<E>(self, _: i64) -> Result<Box<str>, E> { Ok(Box::from("")) }
            fn visit_u64<E>(self, _: u64) -> Result<Box<str>, E> { Ok(Box::from("")) }
            fn visit_f64<E>(self, _: f64) -> Result<Box<str>, E> { Ok(Box::from("")) }
            fn visit_str<E>(self, _: &str) -> Result<Box<str>, E> { Ok(Box::from("")) }
            fn visit_unit<E>(self) -> Result<Box<str>, E> { Ok(Box::from("")) }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Box<str>, A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(Box::from(""))
            }
        }

        struct OwnerOne<'a>(&'a mut Option<Box<str>>, &'a mut Vec<Box<str>>);
        impl<'de> serde::de::DeserializeSeed<'de> for OwnerOne<'_> {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> { d.deserialize_any(self) }
        }
        impl<'de> serde::de::Visitor<'de> for OwnerOne<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("ownerRef") }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                let mut controller = false;
                let mut uid: Option<Box<str>> = None;
                while let Some(k) = map.next_key_seed(obj::Text)? {
                    match &*k {
                        "controller" => controller = map.next_value_seed(OptBool)? == Some(true),
                        "uid" => uid = map.next_value_seed(OptStr)?.map(|s| s.as_ref().into()),
                        _ => drop(map.next_value::<serde::de::IgnoredAny>()?),
                    }
                }
                if controller && self.0.is_none() {
                    *self.0 = Some(uid.clone().unwrap_or_else(|| Box::from("")));
                }
                if let Some(u) = uid.filter(|u| !u.is_empty()) {
                    self.1.push(u);
                }
                Ok(())
            }
            fn visit_bool<E>(self, _: bool) -> Result<(), E> { Ok(()) }
            fn visit_i64<E>(self, _: i64) -> Result<(), E> { Ok(()) }
            fn visit_u64<E>(self, _: u64) -> Result<(), E> { Ok(()) }
            fn visit_f64<E>(self, _: f64) -> Result<(), E> { Ok(()) }
            fn visit_str<E>(self, _: &str) -> Result<(), E> { Ok(()) }
            fn visit_unit<E>(self) -> Result<(), E> { Ok(()) }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(())
            }
        }

        struct OwnersSeed<'a>(&'a mut Option<Box<str>>, &'a mut Vec<Box<str>>);
        impl<'de> serde::de::DeserializeSeed<'de> for OwnersSeed<'_> {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> { d.deserialize_any(self) }
        }
        impl<'de> serde::de::Visitor<'de> for OwnersSeed<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("ownerReferences") }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while seq.next_element_seed(OwnerOne(self.0, self.1))?.is_some() {}
                Ok(())
            }
            fn visit_bool<E>(self, _: bool) -> Result<(), E> { Ok(()) }
            fn visit_i64<E>(self, _: i64) -> Result<(), E> { Ok(()) }
            fn visit_u64<E>(self, _: u64) -> Result<(), E> { Ok(()) }
            fn visit_f64<E>(self, _: f64) -> Result<(), E> { Ok(()) }
            fn visit_str<E>(self, _: &str) -> Result<(), E> { Ok(()) }
            fn visit_unit<E>(self) -> Result<(), E> { Ok(()) }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                while map.next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?.is_some() {}
                Ok(())
            }
        }

        struct AnnSeed<'a>(&'a mut Option<u32>);
        impl<'de> serde::de::DeserializeSeed<'de> for AnnSeed<'_> {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> { d.deserialize_any(self) }
        }
        impl<'de> serde::de::Visitor<'de> for AnnSeed<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("annotations") }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                while let Some(k) = map.next_key_seed(obj::Text)? {
                    if k == "batch.kubernetes.io/job-completion-index" {
                        *self.0 = map.next_value_seed(OptStr)?.and_then(|s| s.parse().ok());
                    } else {
                        map.next_value::<serde::de::IgnoredAny>()?;
                    }
                }
                Ok(())
            }
            fn visit_bool<E>(self, _: bool) -> Result<(), E> { Ok(()) }
            fn visit_i64<E>(self, _: i64) -> Result<(), E> { Ok(()) }
            fn visit_u64<E>(self, _: u64) -> Result<(), E> { Ok(()) }
            fn visit_f64<E>(self, _: f64) -> Result<(), E> { Ok(()) }
            fn visit_str<E>(self, _: &str) -> Result<(), E> { Ok(()) }
            fn visit_unit<E>(self) -> Result<(), E> { Ok(()) }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(())
            }
        }

        struct MetaSeed<'a>(&'a mut RawPod);
        impl<'de> serde::de::DeserializeSeed<'de> for MetaSeed<'_> {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> { d.deserialize_any(self) }
        }
        impl<'de> serde::de::Visitor<'de> for MetaSeed<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("metadata") }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                while let Some(k) = map.next_key_seed(obj::Text)? {
                    match &*k {
                        "uid" => {
                            if let Some(u) = map.next_value_seed(OptStr)? {
                                self.0.uid = u.as_ref().into();
                            }
                        }
                        "labels" => self.0.labels = map.next_value_seed(LabelsSeed)?,
                        "ownerReferences" => map.next_value_seed(OwnersSeed(&mut self.0.owner, &mut self.0.owners))?,
                        "deletionTimestamp" => self.0.deleting = map.next_value_seed(IsNonNull)?,
                        "creationTimestamp" => {
                            if let Some(t) = map.next_value_seed(OptStr)? {
                                self.0.created = util::epoch(&t);
                            }
                        }
                        "annotations" => map.next_value_seed(AnnSeed(&mut self.0.index))?,
                        _ => drop(map.next_value::<serde::de::IgnoredAny>()?),
                    }
                }
                Ok(())
            }
            fn visit_bool<E>(self, _: bool) -> Result<(), E> { Ok(()) }
            fn visit_i64<E>(self, _: i64) -> Result<(), E> { Ok(()) }
            fn visit_u64<E>(self, _: u64) -> Result<(), E> { Ok(()) }
            fn visit_f64<E>(self, _: f64) -> Result<(), E> { Ok(()) }
            fn visit_str<E>(self, _: &str) -> Result<(), E> { Ok(()) }
            fn visit_unit<E>(self) -> Result<(), E> { Ok(()) }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(())
            }
        }

        struct ResMapSeed {
            want_ext: bool,
        }
        impl<'de> serde::de::DeserializeSeed<'de> for ResMapSeed {
            type Value = ResMap;
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<ResMap, D::Error> { d.deserialize_any(self) }
        }
        impl<'de> serde::de::Visitor<'de> for ResMapSeed {
            type Value = ResMap;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("resMap") }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<ResMap, A::Error> {
                let mut out = ResMap::default();
                while let Some(k) = map.next_key_seed(obj::Text)? {
                    match &*k {
                        "cpu" => out.cpu = map.next_value_seed(OptQty)?,
                        "memory" => out.mem = map.next_value_seed(OptQty)?,
                        _ if self.want_ext && is_extended(&k) => {
                            let q = map.next_value_seed(OptQty)?;
                            if let Some((_, slot)) = out.ext.iter_mut().find(|(x, _)| &**x == &*k) {
                                *slot = q;
                            } else {
                                out.ext.push((k.as_ref().into(), q));
                            }
                        }
                        _ => drop(map.next_value::<serde::de::IgnoredAny>()?),
                    }
                }
                if out.ext.len() > 1 {
                    out.ext.sort_by(|a, b| a.0.cmp(&b.0));
                }
                Ok(out)
            }
            fn visit_bool<E>(self, _: bool) -> Result<ResMap, E> { Ok(ResMap::default()) }
            fn visit_i64<E>(self, _: i64) -> Result<ResMap, E> { Ok(ResMap::default()) }
            fn visit_u64<E>(self, _: u64) -> Result<ResMap, E> { Ok(ResMap::default()) }
            fn visit_f64<E>(self, _: f64) -> Result<ResMap, E> { Ok(ResMap::default()) }
            fn visit_str<E>(self, _: &str) -> Result<ResMap, E> { Ok(ResMap::default()) }
            fn visit_unit<E>(self) -> Result<ResMap, E> { Ok(ResMap::default()) }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<ResMap, A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(ResMap::default())
            }
        }

        struct ResPairSeed {
            want_ext: bool,
        }
        impl<'de> serde::de::DeserializeSeed<'de> for ResPairSeed {
            type Value = ResPair;
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<ResPair, D::Error> { d.deserialize_any(self) }
        }
        impl<'de> serde::de::Visitor<'de> for ResPairSeed {
            type Value = ResPair;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("resources") }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<ResPair, A::Error> {
                let mut out = ResPair::default();
                while let Some(k) = map.next_key_seed(obj::Text)? {
                    match &*k {
                        "requests" => out.req = map.next_value_seed(ResMapSeed { want_ext: self.want_ext })?,
                        "limits" => out.lim = map.next_value_seed(ResMapSeed { want_ext: self.want_ext })?,
                        _ => drop(map.next_value::<serde::de::IgnoredAny>()?),
                    }
                }
                Ok(out)
            }
            fn visit_bool<E>(self, _: bool) -> Result<ResPair, E> { Ok(ResPair::default()) }
            fn visit_i64<E>(self, _: i64) -> Result<ResPair, E> { Ok(ResPair::default()) }
            fn visit_u64<E>(self, _: u64) -> Result<ResPair, E> { Ok(ResPair::default()) }
            fn visit_f64<E>(self, _: f64) -> Result<ResPair, E> { Ok(ResPair::default()) }
            fn visit_str<E>(self, _: &str) -> Result<ResPair, E> { Ok(ResPair::default()) }
            fn visit_unit<E>(self) -> Result<ResPair, E> { Ok(ResPair::default()) }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<ResPair, A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(ResPair::default())
            }
        }

        struct PortOne<'a>(&'a mut Vec<(Box<str>, u16, Box<str>)>, &'a mut Vec<(Box<str>, u16, Box<str>)>);
        impl<'de> serde::de::DeserializeSeed<'de> for PortOne<'_> {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> { d.deserialize_any(self) }
        }
        impl<'de> serde::de::Visitor<'de> for PortOne<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("port") }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                let mut name: Option<Box<str>> = None;
                let mut protocol: Option<Box<str>> = None;
                let mut host_ip: Option<Box<str>> = None;
                let mut cport: Option<u64> = None;
                let mut hport: Option<u64> = None;
                while let Some(k) = map.next_key_seed(obj::Text)? {
                    match &*k {
                        "name" => name = map.next_value_seed(OptStr)?.map(|s| s.as_ref().into()),
                        "protocol" => protocol = map.next_value_seed(OptStr)?.map(|s| s.as_ref().into()),
                        "hostIP" => host_ip = map.next_value_seed(OptStr)?.map(|s| s.as_ref().into()),
                        "containerPort" => cport = map.next_value_seed(OptU64)?,
                        "hostPort" => hport = map.next_value_seed(OptU64)?,
                        _ => drop(map.next_value::<serde::de::IgnoredAny>()?),
                    }
                }
                if let Some(cp) = cport {
                    let proto = protocol.clone().unwrap_or_else(|| Box::from("TCP"));
                    self.0.push((name.unwrap_or_else(|| Box::from("")), cp as u16, proto));
                }
                if let Some(hp) = hport.filter(|h| *h > 0) {
                    let proto = protocol.unwrap_or_else(|| Box::from("TCP"));
                    self.1.push((proto, hp as u16, host_ip.unwrap_or_else(|| Box::from(""))));
                }
                Ok(())
            }
            fn visit_bool<E>(self, _: bool) -> Result<(), E> { Ok(()) }
            fn visit_i64<E>(self, _: i64) -> Result<(), E> { Ok(()) }
            fn visit_u64<E>(self, _: u64) -> Result<(), E> { Ok(()) }
            fn visit_f64<E>(self, _: f64) -> Result<(), E> { Ok(()) }
            fn visit_str<E>(self, _: &str) -> Result<(), E> { Ok(()) }
            fn visit_unit<E>(self) -> Result<(), E> { Ok(()) }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(())
            }
        }

        struct PortsSeed<'a>(&'a mut Vec<(Box<str>, u16, Box<str>)>, &'a mut Vec<(Box<str>, u16, Box<str>)>);
        impl<'de> serde::de::DeserializeSeed<'de> for PortsSeed<'_> {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> { d.deserialize_any(self) }
        }
        impl<'de> serde::de::Visitor<'de> for PortsSeed<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("ports") }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while seq.next_element_seed(PortOne(self.0, self.1))?.is_some() {}
                Ok(())
            }
            fn visit_bool<E>(self, _: bool) -> Result<(), E> { Ok(()) }
            fn visit_i64<E>(self, _: i64) -> Result<(), E> { Ok(()) }
            fn visit_u64<E>(self, _: u64) -> Result<(), E> { Ok(()) }
            fn visit_f64<E>(self, _: f64) -> Result<(), E> { Ok(()) }
            fn visit_str<E>(self, _: &str) -> Result<(), E> { Ok(()) }
            fn visit_unit<E>(self) -> Result<(), E> { Ok(()) }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                while map.next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?.is_some() {}
                Ok(())
            }
        }

        struct ContainerOne<'a> {
            pod: &'a mut RawPod,
            init: bool,
        }
        impl<'de> serde::de::DeserializeSeed<'de> for ContainerOne<'_> {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> { d.deserialize_any(self) }
        }
        impl<'de> serde::de::Visitor<'de> for ContainerOne<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("container") }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                let mut res = ResPair::default();
                let mut sidecar = false;
                while let Some(k) = map.next_key_seed(obj::Text)? {
                    match &*k {
                        "resources" => res = map.next_value_seed(ResPairSeed { want_ext: true })?,
                        "ports" if !self.init => map.next_value_seed(PortsSeed(&mut self.pod.ports, &mut self.pod.host_ports))?,
                        "restartPolicy" if self.init => {
                            sidecar = map.next_value_seed(OptStr)?.as_deref() == Some("Always");
                        }
                        _ => drop(map.next_value::<serde::de::IgnoredAny>()?),
                    }
                }
                let cpu = res.req.cpu.or(res.lim.cpu);
                let mem = res.req.mem.or(res.lim.mem);
                if self.init {
                    if let Some(q) = cpu {
                        self.pod.i_cpu_any = true;
                        if sidecar {
                            self.pod.i_cpu_sidecars += q;
                            self.pod.i_cpu_peak = self.pod.i_cpu_peak.max(self.pod.i_cpu_sidecars);
                        } else {
                            self.pod.i_cpu_peak = self.pod.i_cpu_peak.max(self.pod.i_cpu_sidecars + q);
                        }
                    } else if sidecar {
                        self.pod.i_cpu_peak = self.pod.i_cpu_peak.max(self.pod.i_cpu_sidecars);
                    } else {
                        self.pod.i_cpu_peak = self.pod.i_cpu_peak.max(self.pod.i_cpu_sidecars);
                    }
                    if let Some(q) = mem {
                        self.pod.i_mem_any = true;
                        if sidecar {
                            self.pod.i_mem_sidecars += q;
                            self.pod.i_mem_peak = self.pod.i_mem_peak.max(self.pod.i_mem_sidecars);
                        } else {
                            self.pod.i_mem_peak = self.pod.i_mem_peak.max(self.pod.i_mem_sidecars + q);
                        }
                    }
                    if !res.req.ext.is_empty() || !res.lim.ext.is_empty() {
                        self.pod.init_ext.push((sidecar, res.req.ext, res.lim.ext));
                    }
                } else {
                    if let Some(q) = cpu {
                        self.pod.c_cpu_any = true;
                        self.pod.c_cpu_sum += q;
                    }
                    if let Some(q) = mem {
                        self.pod.c_mem_any = true;
                        self.pod.c_mem_sum += q;
                    }
                    if !res.req.ext.is_empty() || !res.lim.ext.is_empty() {
                        self.pod.c_ext.push((res.req.ext, res.lim.ext));
                    }
                }
                Ok(())
            }
            fn visit_bool<E>(self, _: bool) -> Result<(), E> { Ok(()) }
            fn visit_i64<E>(self, _: i64) -> Result<(), E> { Ok(()) }
            fn visit_u64<E>(self, _: u64) -> Result<(), E> { Ok(()) }
            fn visit_f64<E>(self, _: f64) -> Result<(), E> { Ok(()) }
            fn visit_str<E>(self, _: &str) -> Result<(), E> { Ok(()) }
            fn visit_unit<E>(self) -> Result<(), E> { Ok(()) }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(())
            }
        }

        struct ContainersSeed<'a> {
            pod: &'a mut RawPod,
            init: bool,
        }
        impl<'de> serde::de::DeserializeSeed<'de> for ContainersSeed<'_> {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> { d.deserialize_any(self) }
        }
        impl<'de> serde::de::Visitor<'de> for ContainersSeed<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("containers") }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while seq.next_element_seed(ContainerOne { pod: self.pod, init: self.init })?.is_some() {}
                Ok(())
            }
            fn visit_bool<E>(self, _: bool) -> Result<(), E> { Ok(()) }
            fn visit_i64<E>(self, _: i64) -> Result<(), E> { Ok(()) }
            fn visit_u64<E>(self, _: u64) -> Result<(), E> { Ok(()) }
            fn visit_f64<E>(self, _: f64) -> Result<(), E> { Ok(()) }
            fn visit_str<E>(self, _: &str) -> Result<(), E> { Ok(()) }
            fn visit_unit<E>(self) -> Result<(), E> { Ok(()) }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                while map.next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?.is_some() {}
                Ok(())
            }
        }

        struct SchedGroupSeed<'a>(&'a mut Option<Box<str>>);
        impl<'de> serde::de::DeserializeSeed<'de> for SchedGroupSeed<'_> {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> { d.deserialize_any(self) }
        }
        impl<'de> serde::de::Visitor<'de> for SchedGroupSeed<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("schedulingGroup") }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                while let Some(k) = map.next_key_seed(obj::Text)? {
                    if k == "podGroupName" {
                        *self.0 = map.next_value_seed(OptStr)?.filter(|s| !s.is_empty()).map(|s| s.as_ref().into());
                    } else {
                        map.next_value::<serde::de::IgnoredAny>()?;
                    }
                }
                Ok(())
            }
            fn visit_bool<E>(self, _: bool) -> Result<(), E> { Ok(()) }
            fn visit_i64<E>(self, _: i64) -> Result<(), E> { Ok(()) }
            fn visit_u64<E>(self, _: u64) -> Result<(), E> { Ok(()) }
            fn visit_f64<E>(self, _: f64) -> Result<(), E> { Ok(()) }
            fn visit_str<E>(self, _: &str) -> Result<(), E> { Ok(()) }
            fn visit_unit<E>(self) -> Result<(), E> { Ok(()) }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(())
            }
        }

        struct SpecSeed<'a>(&'a mut RawPod);
        impl<'de> serde::de::DeserializeSeed<'de> for SpecSeed<'_> {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> { d.deserialize_any(self) }
        }
        impl<'de> serde::de::Visitor<'de> for SpecSeed<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("spec") }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                while let Some(k) = map.next_key_seed(obj::Text)? {
                    match &*k {
                        "priority" => self.0.priority = map.next_value_seed(OptI64)?.unwrap_or(0),
                        "preemptionPolicy" => {
                            self.0.preempts = map.next_value_seed(OptStr)?.as_deref() != Some("Never");
                        }
                        "nodeName" => {
                            self.0.node = map.next_value_seed(OptStr)?.filter(|s| !s.is_empty()).map(|s| s.as_ref().into());
                        }
                        "hostname" => {
                            self.0.hostname = map.next_value_seed(OptStr)?.filter(|s| !s.is_empty()).map(|s| s.as_ref().into());
                        }
                        "subdomain" => {
                            self.0.subdomain = map.next_value_seed(OptStr)?.filter(|s| !s.is_empty()).map(|s| s.as_ref().into());
                        }
                        "schedulingGroup" => map.next_value_seed(SchedGroupSeed(&mut self.0.group))?,
                        "resources" => {
                            let r = map.next_value_seed(ResPairSeed { want_ext: false })?;
                            self.0.pod_req_cpu = r.req.cpu;
                            self.0.pod_req_mem = r.req.mem;
                            self.0.pod_lim_cpu = r.lim.cpu;
                            self.0.pod_lim_mem = r.lim.mem;
                        }
                        "overhead" => {
                            let o = map.next_value_seed(ResMapSeed { want_ext: false })?;
                            self.0.over_cpu = o.cpu;
                            self.0.over_mem = o.mem;
                        }
                        "containers" => map.next_value_seed(ContainersSeed { pod: self.0, init: false })?,
                        "initContainers" => map.next_value_seed(ContainersSeed { pod: self.0, init: true })?,
                        _ => drop(map.next_value::<serde::de::IgnoredAny>()?),
                    }
                }
                Ok(())
            }
            fn visit_bool<E>(self, _: bool) -> Result<(), E> { Ok(()) }
            fn visit_i64<E>(self, _: i64) -> Result<(), E> { Ok(()) }
            fn visit_u64<E>(self, _: u64) -> Result<(), E> { Ok(()) }
            fn visit_f64<E>(self, _: f64) -> Result<(), E> { Ok(()) }
            fn visit_str<E>(self, _: &str) -> Result<(), E> { Ok(()) }
            fn visit_unit<E>(self) -> Result<(), E> { Ok(()) }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(())
            }
        }

        struct CondOne<'a>(&'a mut bool, &'a mut i64);
        impl<'de> serde::de::DeserializeSeed<'de> for CondOne<'_> {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> { d.deserialize_any(self) }
        }
        impl<'de> serde::de::Visitor<'de> for CondOne<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("condition") }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                let mut is_ready_type = false;
                let mut is_true = false;
                let mut trans: i64 = 0;
                while let Some(k) = map.next_key_seed(obj::Text)? {
                    match &*k {
                        "type" => is_ready_type = map.next_value_seed(OptStr)?.as_deref() == Some("Ready"),
                        "status" => is_true = map.next_value_seed(OptStr)?.as_deref() == Some("True"),
                        "lastTransitionTime" => {
                            if let Some(t) = map.next_value_seed(OptStr)? {
                                trans = util::epoch(&t);
                            }
                        }
                        _ => drop(map.next_value::<serde::de::IgnoredAny>()?),
                    }
                }
                if is_ready_type && is_true && !*self.0 {
                    *self.0 = true;
                    *self.1 = trans;
                }
                Ok(())
            }
            fn visit_bool<E>(self, _: bool) -> Result<(), E> { Ok(()) }
            fn visit_i64<E>(self, _: i64) -> Result<(), E> { Ok(()) }
            fn visit_u64<E>(self, _: u64) -> Result<(), E> { Ok(()) }
            fn visit_f64<E>(self, _: f64) -> Result<(), E> { Ok(()) }
            fn visit_str<E>(self, _: &str) -> Result<(), E> { Ok(()) }
            fn visit_unit<E>(self) -> Result<(), E> { Ok(()) }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(())
            }
        }

        struct CondsSeed<'a>(&'a mut bool, &'a mut i64);
        impl<'de> serde::de::DeserializeSeed<'de> for CondsSeed<'_> {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> { d.deserialize_any(self) }
        }
        impl<'de> serde::de::Visitor<'de> for CondsSeed<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("conditions") }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while !*self.0 && seq.next_element_seed(CondOne(self.0, self.1))?.is_some() {}
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(())
            }
            fn visit_bool<E>(self, _: bool) -> Result<(), E> { Ok(()) }
            fn visit_i64<E>(self, _: i64) -> Result<(), E> { Ok(()) }
            fn visit_u64<E>(self, _: u64) -> Result<(), E> { Ok(()) }
            fn visit_f64<E>(self, _: f64) -> Result<(), E> { Ok(()) }
            fn visit_str<E>(self, _: &str) -> Result<(), E> { Ok(()) }
            fn visit_unit<E>(self) -> Result<(), E> { Ok(()) }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                while map.next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?.is_some() {}
                Ok(())
            }
        }

        struct StatusSeed<'a>(&'a mut RawPod);
        impl<'de> serde::de::DeserializeSeed<'de> for StatusSeed<'_> {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> { d.deserialize_any(self) }
        }
        impl<'de> serde::de::Visitor<'de> for StatusSeed<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("status") }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                while let Some(k) = map.next_key_seed(obj::Text)? {
                    match &*k {
                        "phase" => {
                            if let Some(p) = map.next_value_seed(OptStr)? {
                                self.0.succeeded = &*p == "Succeeded";
                                self.0.phase = match &*p {
                                    "Succeeded" | "Failed" => Phase::Done,
                                    "Running" => Phase::Running,
                                    _ => Phase::Pending,
                                };
                            }
                        }
                        "podIP" => {
                            self.0.ip = map.next_value_seed(OptStr)?.filter(|s| !s.is_empty()).map(|s| s.as_ref().into());
                        }
                        "nominatedNodeName" => {
                            self.0.nominated = map.next_value_seed(OptStr)?.filter(|s| !s.is_empty()).map(|s| s.as_ref().into());
                        }
                        "conditions" => map.next_value_seed(CondsSeed(&mut self.0.ready, &mut self.0.ready_at))?,
                        _ => drop(map.next_value::<serde::de::IgnoredAny>()?),
                    }
                }
                Ok(())
            }
            fn visit_bool<E>(self, _: bool) -> Result<(), E> { Ok(()) }
            fn visit_i64<E>(self, _: i64) -> Result<(), E> { Ok(()) }
            fn visit_u64<E>(self, _: u64) -> Result<(), E> { Ok(()) }
            fn visit_f64<E>(self, _: f64) -> Result<(), E> { Ok(()) }
            fn visit_str<E>(self, _: &str) -> Result<(), E> { Ok(()) }
            fn visit_unit<E>(self) -> Result<(), E> { Ok(()) }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(())
            }
        }

        struct PodSeed<'a>(&'a mut RawPod);
        impl<'de> serde::de::DeserializeSeed<'de> for PodSeed<'_> {
            type Value = ();
            fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> { d.deserialize_any(self) }
        }
        impl<'de> serde::de::Visitor<'de> for PodSeed<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("pod") }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
                while let Some(k) = map.next_key_seed(obj::Text)? {
                    match &*k {
                        "metadata" => map.next_value_seed(MetaSeed(self.0))?,
                        "spec" => map.next_value_seed(SpecSeed(self.0))?,
                        "status" => map.next_value_seed(StatusSeed(self.0))?,
                        _ => drop(map.next_value::<serde::de::IgnoredAny>()?),
                    }
                }
                Ok(())
            }
            fn visit_bool<E>(self, _: bool) -> Result<(), E> { Ok(()) }
            fn visit_i64<E>(self, _: i64) -> Result<(), E> { Ok(()) }
            fn visit_u64<E>(self, _: u64) -> Result<(), E> { Ok(()) }
            fn visit_f64<E>(self, _: f64) -> Result<(), E> { Ok(()) }
            fn visit_str<E>(self, _: &str) -> Result<(), E> { Ok(()) }
            fn visit_unit<E>(self) -> Result<(), E> { Ok(()) }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(())
            }
        }

        let mut p = RawPod::default();
        if serde::de::DeserializeSeed::deserialize(PodSeed(&mut p), &mut serde_json::Deserializer::from_str(raw)).is_err() {
            p = RawPod::default();
        }
        let ask = |own_req: Option<f64>, own_lim: Option<f64>, c_any: bool, c_sum: f64, i_any: bool, i_side: f64, i_peak: f64, over: Option<f64>| -> f64 {
            let cont = (c_any || i_any).then(|| (i_side + c_sum).max(i_peak));
            let asks = own_req.or(cont).or(own_lim);
            match over {
                Some(o) => asks.unwrap_or(0.0) + o,
                None => asks.unwrap_or(0.0),
            }
        };
        let cpu_f = ask(p.pod_req_cpu, p.pod_lim_cpu, p.c_cpu_any, p.c_cpu_sum, p.i_cpu_any, p.i_cpu_sidecars, p.i_cpu_peak, p.over_cpu);
        let mem_f = ask(p.pod_req_mem, p.pod_lim_mem, p.c_mem_any, p.c_mem_sum, p.i_mem_any, p.i_mem_sidecars, p.i_mem_peak, p.over_mem);
        let cpu = (cpu_f * 1000.0 - 1e-6).ceil() as u64;
        let mem = mem_f as u64;

        let ext: Box<[(Box<str>, u64)]> = if p.c_ext.is_empty() && p.init_ext.is_empty() {
            Box::default()
        } else {
            let mut keys: Vec<Box<str>> = Vec::new();
            for (req, lim) in &p.c_ext {
                for (k, _) in req.iter().chain(lim.iter()) {
                    if !keys.iter().any(|x| x == k) {
                        keys.push(k.clone());
                    }
                }
            }
            for (_, req, lim) in &p.init_ext {
                for (k, _) in req.iter().chain(lim.iter()) {
                    if !keys.iter().any(|x| x == k) {
                        keys.push(k.clone());
                    }
                }
            }
            let lookup = |list: &[(Box<str>, Option<f64>)], key: &str| list.iter().find(|(k, _)| &**k == key).and_then(|(_, v)| *v);
            keys.into_iter().map(|k| {
                let (mut any, mut sidecars, mut peak) = (false, 0.0, 0.0f64);
                for (sidecar, req, lim) in &p.init_ext {
                    let q = lookup(req, &k).or_else(|| lookup(lim, &k));
                    any |= q.is_some();
                    let q = q.unwrap_or(0.0);
                    if *sidecar {
                        sidecars += q;
                        peak = peak.max(sidecars);
                    } else {
                        peak = peak.max(sidecars + q);
                    }
                }
                let mut sum = sidecars;
                for (req, lim) in &p.c_ext {
                    if let Some(q) = lookup(req, &k).or_else(|| lookup(lim, &k)) {
                        any = true;
                        sum += q;
                    }
                }
                let v = any.then(|| sum.max(peak)).unwrap_or(0.0);
                (k, (v * 1000.0) as u64)
            }).collect()
        };

        let owners = p.owners.into_boxed_slice();
        let ports = p.ports.into_boxed_slice();
        let host_ports = p.host_ports.into_boxed_slice();
        let has_extra = p.owner.is_some() || !owners.is_empty() || !ports.is_empty() || p.index.is_some()
            || p.hostname.is_some() || p.subdomain.is_some() || !host_ports.is_empty() || !ext.is_empty()
            || p.nominated.is_some() || p.group.is_some();
        let extra = has_extra.then(|| Box::new(PodExtra {
            owner: p.owner,
            owners,
            ports,
            index: p.index,
            hostname: p.hostname,
            subdomain: p.subdomain,
            host_ports,
            ext,
            nominated: p.nominated,
            group: p.group,
        }));
        Pod {
            uid: p.uid,
            node: p.node,
            ip: p.ip,
            labels: p.labels,
            extra,
            cpu,
            mem,
            created: p.created,
            ready_at: p.ready_at,
            priority: p.priority,
            phase: p.phase,
            ready: p.ready,
            deleting: p.deleting,
            succeeded: p.succeeded,
            preempts: p.preempts,
        }
    }
}

/// Whether `pod` fits on node `n`, which has `extra` (pods, cpu, mem) more than it counts:
/// the reference the scheduler's quick `Need::why` is tested against.
#[cfg(test)]
fn fits(name: &str, n: &Node, pod: &Value, cpu: u64, mem: u64, extra: (u64, u64, u64)) -> Result<(), &'static str> {
        if !n.ready {
            return Err("node(s) were not ready");
        }
        if n.unschedulable {
            return Err("node(s) were unschedulable");
        }
        let spec = &pod["spec"];
        if let Some(sel) = spec["nodeSelector"].as_object() {
            if !sel.iter().all(|(k, v)| n.labels.get(k).map(String::as_str) == v.as_str()) {
                return Err("node(s) didn't match Pod's node affinity/selector");
            }
        }
        let terms = &spec["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]["nodeSelectorTerms"];
        if !node_terms_match(terms, name, &n.labels) {
            return Err("node(s) didn't match Pod's node affinity/selector");
        }
        for t in &n.taints {
            if matches!(s(&t["effect"]), "NoSchedule" | "NoExecute") && !tolerates(&spec["tolerations"], t) {
                return Err("node(s) had untolerated taint");
            }
        }
        // NodePorts: a host port another pod there holds (same protocol and port, either on
        // every address or the same one).
        let any = |ip: &str| ip.is_empty() || ip == "0.0.0.0";
        if host_ports(pod).iter().any(|(p, port, ip)| n.host_ports.iter().any(|(q, qp, qi)| p == q && port == qp && (any(ip) || any(qi) || ip == qi))) {
            return Err("node(s) didn't have free ports for the requested pod ports");
        }
        if n.pods + extra.0 >= n.max_pods {
            return Err("Too many pods");
        }
        if n.cpu.saturating_add(extra.1).saturating_add(cpu) > n.max_cpu {
            return Err("Insufficient cpu");
        }
        if n.mem.saturating_add(extra.2).saturating_add(mem) > n.max_mem {
            return Err("Insufficient memory");
        }
        Ok(())
    }

/// A pod for the scheduler to place: its key, what the store holds of it, that read whole
/// and as the index keeps it (both made in the parallel part of the round).
struct Cand {
    k: Arc<str>,
    o: crate::store::O,
    pod: Value,
    p: Pod,
}

/// What a round does with a pod: look for a node, take the one found for it already (a
/// large cluster's shards, a gang placed whole), or leave it waiting, for the reason given.
enum Plan {
    Search,
    On(String),
    Hold(String),
}

/// Why a pod that asks for devices by ResourceClaims (dynamic resource allocation) stays without a
/// node: nothing here allocates them, and it would run without what it asked for.
fn claims_devices(pod: &Value) -> Option<&'static str> {
    pod["spec"]["resourceClaims"].as_array().is_some_and(|l| !l.is_empty())
        .then_some("the pod names ResourceClaims, which kib does not allocate (ask for the devices in the containers' resources, from a device plugin)")
}

/// Node `n` as a pod of priority `prio` sees it: with the room owed to the pods of at least
/// its priority that a preemption nominated there (`reserved`), but for pod `k` itself.
fn owed<'n>(n: &'n Node, name: &str, k: &str, prio: i64, reserved: &[(Arc<str>, String, Pod)]) -> std::borrow::Cow<'n, Node> {
    let mut owed = reserved.iter().filter(|(rk, rn, rp)| rn == name && &**rk != k && rp.priority >= prio).map(|(_, _, p)| p).peekable();
    if owed.peek().is_none() {
        return std::borrow::Cow::Borrowed(n);
    }
    let mut a = n.clone();
    for p in owed {
        a.pods += 1;
        a.cpu = a.cpu.saturating_add(p.cpu);
        a.mem = a.mem.saturating_add(p.mem);
        for (r, q) in p.ext().iter() {
            *a.ext_used.entry(r.to_string()).or_default() += q;
        }
    }
    std::borrow::Cow::Owned(a)
}

/// Counts pod `p` on node `n`, as binding it there would.
fn charge(n: &mut Node, p: &Pod) {
    n.pods += 1;
    n.cpu = n.cpu.saturating_add(p.cpu);
    n.mem = n.mem.saturating_add(p.mem);
    for (r, q) in p.ext().iter() {
        *n.ext_used.entry(r.to_string()).or_default() += q;
    }
    n.host_ports.extend(p.host_ports().iter().cloned());
}

/// A pod's placement constraints, read once from its JSON before its search through the nodes.
struct Need<'a> {
    host_ports: Vec<(Box<str>, u16, Box<str>)>,
    ext: Vec<(Box<str>, u64)>,
    selector: Vec<(&'a str, &'a str)>,
    terms: Option<&'a Value>,
    /// (key or any, Exists, value, effect or any)
    tols: Vec<(Option<&'a str>, bool, &'a str, Option<&'a str>)>,
}

impl<'a> Need<'a> {
    fn of(pod: &'a Value) -> Need<'a> {
        let spec = &pod["spec"];
        let selector = spec["nodeSelector"].as_object().into_iter().flatten().map(|(k, v)| (k.as_str(), s(v))).collect();
        let terms = &spec["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]["nodeSelectorTerms"];
        let tols = spec["tolerations"].as_array().into_iter().flatten().map(|t| {
            let exists = s(&t["operator"]) == "Exists";
            (t["key"].as_str().filter(|k| !k.is_empty()), exists, s(&t["value"]), t["effect"].as_str().filter(|e| !e.is_empty()))
        }).collect();
        Need { host_ports: host_ports(pod), ext: extended(&pod["spec"]), selector, terms: terms.is_array().then_some(terms), tols }
    }

    fn tolerates(&self, taint: &Value) -> bool {
        let (key, value, effect) = (s(&taint["key"]), s(&taint["value"]), s(&taint["effect"]));
        self.tols.iter().any(|(k, exists, v, e)| {
            e.map_or(true, |e| e == effect) && if *exists { k.map_or(true, |k| k == key) } else { *k == Some(key) && *v == value }
        })
    }

    /// Why the pod does not fit the node, in `fits`'s order and words.
    fn why(&self, name: &str, n: &Node, cpu: u64, mem: u64, extra: (u64, u64, u64)) -> Result<(), &'static str> {
        self.suits(name, n)?;
        self.room(n, cpu, mem, extra)
    }

    /// The part of `why` that placing pods does not change: the node's state, labels and
    /// taints against the pod's `constraints`.
    fn suits(&self, name: &str, n: &Node) -> Result<(), &'static str> {
        if !n.ready {
            return Err("node(s) were not ready");
        }
        if n.unschedulable {
            return Err("node(s) were unschedulable");
        }
        if !self.selector.iter().all(|(k, v)| n.labels.get(*k).map(String::as_str) == Some(*v)) || !self.terms.map_or(true, |t| node_terms_match(t, name, &n.labels)) {
            return Err("node(s) didn't match Pod's node affinity/selector");
        }
        if !n.taints.iter().all(|t| !matches!(s(&t["effect"]), "NoSchedule" | "NoExecute") || self.tolerates(t)) {
            return Err("node(s) had untolerated taint");
        }
        Ok(())
    }

    /// The rest of `why`, which goes with what the node holds: its free ports and resources.
    fn room(&self, n: &Node, cpu: u64, mem: u64, extra: (u64, u64, u64)) -> Result<(), &'static str> {
        let any = |ip: &str| ip.is_empty() || ip == "0.0.0.0";
        if self.host_ports.iter().any(|(p, port, ip)| n.host_ports.iter().any(|(q, qp, qi)| p == q && port == qp && (any(ip) || any(qi) || ip == qi))) {
            return Err("node(s) didn't have free ports for the requested pod ports");
        }
        if self.ext.iter().any(|(r, q)| n.ext_used.get(&**r).copied().unwrap_or(0) + q > n.ext_cap.get(&**r).copied().unwrap_or(0)) {
            return Err("Insufficient extended resources");
        }
        if n.pods + extra.0 >= n.max_pods {
            return Err("Too many pods");
        }
        if n.cpu.saturating_add(extra.1).saturating_add(cpu) > n.max_cpu {
            return Err("Insufficient cpu");
        }
        if n.mem.saturating_add(extra.2).saturating_add(mem) > n.max_mem {
            return Err("Insufficient memory");
        }
        Ok(())
    }
}

/// `util::par_map` for the parts of a round, on threads from a few dozen objects on (it takes
/// 512): in a busy server a pod read or written whole costs the controllers' thread tens of
/// microseconds, not the few it does alone, and a round under load is of some hundreds.
fn par_map<T: Sync, U: Send>(items: &[T], f: impl Fn(&T) -> U + Sync) -> Vec<U> {
    let threads = (items.len() / 32).min(util::threads_for(items.len(), 64));
    if items.len() >= 512 || threads < 2 {
        return util::par_map(items, f);
    }
    let size = items.len().div_ceil(threads);
    std::thread::scope(|sc| {
        let parts: Vec<_> = items.chunks(size).map(|c| sc.spawn(|| c.iter().map(&f).collect::<Vec<U>>())).collect();
        parts.into_iter().flat_map(|h| h.join().unwrap_or_else(|e| std::panic::resume_unwind(e))).collect()
    })
}

/// `par_map` taking the items, for work that consumes them.
fn par_map_into<T: Send, U: Send>(mut items: Vec<T>, f: impl Fn(T) -> U + Sync) -> Vec<U> {
    let threads = (items.len() / 32).min(util::threads_for(items.len(), 64));
    if items.len() >= 512 || threads < 2 {
        return util::par_map_into(items, f);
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
        parts.into_iter().flat_map(|h| h.join().unwrap_or_else(|e| std::panic::resume_unwind(e))).collect()
    })
}

/// What `Need::suits` reads of a pod: pods of the same constraints suit the same nodes.
fn constraints(pod: &Value) -> [&Value; 3] {
    let spec = &pod["spec"];
    [&spec["nodeSelector"], &spec["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]["nodeSelectorTerms"], &spec["tolerations"]]
}

/// Whether a selector's requirements hold for a pod's labels: `obj::req_matches`, without a
/// String made for each label looked at (the controllers ask for every pod of a namespace).
fn selects(reqs: &[Req], labels: &str) -> bool {
    let get = |k: &str| flat_label(labels, k);
    reqs.iter().all(|r| match r {
        Req::Eq(k, v) => get(k) == Some(v.as_str()),
        Req::Ne(k, v) => get(k) != Some(v.as_str()),
        Req::In(k, vs) => get(k).map_or(false, |x| vs.iter().any(|v| v == x)),
        Req::NotIn(k, vs) => get(k).map_or(true, |x| !vs.iter().any(|v| v == x)),
        Req::Exists(k) => get(k).is_some(),
        Req::Absent(k) => get(k).is_none(),
    })
}

/// The labels of a service's Endpoints or slices: its own, as the API server's controllers copy
/// them (Knative's activator finds its backends by them), one when it is headless, and `fixed`.
fn endpoint_labels(sv: &Value, fixed: &[(&str, &str)]) -> Value {
    let mut l = sv["metadata"]["labels"].as_object().cloned().unwrap_or_default();
    l.remove("service.kubernetes.io/headless");
    if sv["spec"]["clusterIP"] == "None" {
        l.insert("service.kubernetes.io/headless".into(), json!(""));
    }
    for (k, v) in fixed {
        l.insert((*k).into(), json!(v));
    }
    Value::Object(l)
}

/// Appends `s` as a JSON string literal, fast-pathing unescaped ASCII/UTF-8 text.
fn push_json_str(out: &mut String, s: &str) {
    if s.bytes().all(|b| b >= 0x20 && b != b'"' && b != b'\\') {
        out.push('"');
        out.push_str(s);
        out.push('"');
    } else {
        out.push_str(&serde_json::to_string(s).unwrap_or_else(|_| "\"\"".into()));
    }
}

/// Appends an unsigned integer in decimal without temporary `String` allocations.
fn push_u64(out: &mut String, mut n: u64) {
    if n == 0 {
        out.push('0');
        return;
    }
    let mut buf = [0u8; 20];
    let mut i = buf.len();
    while n > 0 {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
    }
    out.push_str(unsafe { std::str::from_utf8_unchecked(&buf[i..]) });
}

/// A service's Endpoints or slice with these labels and pre-serialized JSON lists instead of its
/// own, its text made; `None` when it has them already. Comparing the pre-serialized JSON bytes
/// avoids building and re-serializing `serde_json::Value` trees for large services.
fn republished_raw(k: &str, now: &crate::store::Obj, labels: &Value, lists: &[(&str, &str)]) -> Option<crate::store::Ready> {
    let mut texts: std::collections::BTreeMap<&str, &serde_json::value::RawValue> = serde_json::from_str(&now.raw).unwrap_or_default();
    let mut same = true;
    for (f, raw) in lists {
        let matched = texts.remove(f).is_some_and(|t| t.get() == *raw);
        same &= matched;
    }
    let mut o = Value::Object(texts.into_iter().map(|(f, t)| (f.to_string(), serde_json::from_str(t.get()).unwrap_or(Value::Null))).collect());
    if same && o["metadata"]["labels"] == *labels {
        return None;
    }
    o["metadata"]["labels"] = labels.clone();
    Some(crate::store::ready_with_raw(k, o, lists))
}

/// The Services an EndpointSlice's text names as its own (`"kubernetes.io/service-name":"x"`),
/// when it names the EndpointSlice controller too: whose the slice is, to the controller.
fn slice_services(raw: &str) -> Box<[Box<str>]> {
    const LABEL: &str = "\"kubernetes.io/service-name\":\"";
    let mut out: Vec<Box<str>> = Vec::new();
    if !raw.contains("endpointslice-controller.k8s.io") {
        return out.into();
    }
    let mut at = 0;
    while let Some(i) = raw[at..].find(LABEL) {
        let start = at + i + LABEL.len();
        if let Some(end) = raw[start..].find('"') {
            out.push(raw[start..start + end].into());
        }
        at = start - 1;
    }
    out.into()
}

/// How many feasible nodes a pod's search stops at, as kube-scheduler's
/// percentageOfNodesToScore: every node of a small cluster, down to 5% of a large one.
fn feasible_to_find(n: usize) -> usize {
    if n < 100 {
        return n;
    }
    let pct = (50 - n as i64 / 125).max(5) as usize;
    (n * pct / 100).clamp(100, n)
}

/// The load score of a node with a pod more: the fullest of pods, cpu and memory.
fn score(n: &Node, extra: (u64, u64, u64), cpu: u64, mem: u64) -> f64 {
    let ratio = |used: u64, max: u64| if max == 0 || max == u64::MAX { 0.0 } else { used as f64 / max as f64 };
    ratio(n.pods + extra.0, n.max_pods).max(ratio(n.cpu + extra.1 + cpu, n.max_cpu)).max(ratio(n.mem + extra.2 + mem, n.max_mem))
}


/// A resource name outside the ones the scheduler counts itself: an extended resource.
fn is_extended(k: &str) -> bool {
    !matches!(k, "cpu" | "memory" | "pods" | "ephemeral-storage" | "storage") && !k.starts_with("hugepages-")
}

/// A pod spec's extended resource requests (limits when none), in thousandths.
fn extended(spec: &Value) -> Vec<(Box<str>, u64)> {
    let mut out: Vec<(Box<str>, u64)> = Vec::new();
    for c in ["containers", "initContainers"].iter().flat_map(|l| spec[l].as_array().into_iter().flatten()) {
        for (k, _) in ["requests", "limits"].iter().flat_map(|f| c["resources"][f].as_object().into_iter().flatten()).filter(|(k, _)| is_extended(k)) {
            if !out.iter().any(|(x, _)| &**x == k.as_str()) {
                out.push((k.as_str().into(), (obj::containers_ask(spec, "requests", k).unwrap_or(0.0) * 1000.0) as u64));
            }
        }
    }
    out
}

/// A pod's host ports: (protocol, port, hostIP).
fn host_ports(pod: &Value) -> Vec<(Box<str>, u16, Box<str>)> {
    pod["spec"]["containers"].as_array().into_iter().flatten().flat_map(|c| c["ports"].as_array().cloned().unwrap_or_default())
        .filter_map(|p| Some((p["protocol"].as_str().unwrap_or("TCP").into(), p["hostPort"].as_u64().filter(|h| *h > 0)? as u16, s(&p["hostIP"]).into()))).collect()
}

fn owner_uids(v: &Value) -> Vec<String> {
    v["metadata"]["ownerReferences"].as_array().into_iter().flatten().map(|o| s(&o["uid"]).to_string()).filter(|u| !u.is_empty()).collect()
}

fn resource_of(key: &str) -> &str {
    key.split('/').next().unwrap_or("")
}

/// A hash of a pod template, in the alphabet Kubernetes uses for its suffixes.
fn template_hash(t: &Value) -> String {
    let mut h: u32 = 0x811c9dc5;
    for b in t.to_string().bytes() {
        h ^= b as u32;
        h = h.wrapping_mul(0x01000193);
    }
    const A: &[u8] = b"bcdfghjklmnpqrstvwxz2456789";
    h.to_string().bytes().map(|d| A[(d - b'0') as usize] as char).collect()
}

#[cfg(test)]
fn tolerates(tols: &Value, taint: &Value) -> bool {
    tols.as_array().into_iter().flatten().any(|t| {
        let effect_ok = t["effect"].as_str().map_or(true, |e| e.is_empty() || e == s(&taint["effect"]));
        let key_ok = match s(&t["operator"]) {
            "Exists" => t["key"].as_str().map_or(true, |k| k.is_empty() || k == s(&taint["key"])),
            _ => t["key"] == taint["key"] && s(&t["value"]) == s(&taint["value"]),
        };
        effect_ok && key_ok
    })
}

/// Whether one toleration matches a taint (its key and value, or Exists; its effect or any).
fn toleration_matches(t: &Value, taint: &Value) -> bool {
    let effect_ok = t["effect"].as_str().map_or(true, |e| e.is_empty() || e == s(&taint["effect"]));
    let key_ok = match s(&t["operator"]) {
        "Exists" => t["key"].as_str().map_or(true, |k| k.is_empty() || k == s(&taint["key"])),
        _ => t["key"] == taint["key"] && s(&t["value"]) == s(&taint["value"]),
    };
    effect_ok && key_ok
}

fn node_terms_match(terms: &Value, name: &str, labels: &HashMap<String, String>) -> bool {
    let Some(terms) = terms.as_array() else { return true };
    terms.iter().any(|t| {
        let exprs_ok = t["matchExpressions"].as_array().into_iter().flatten().all(|e| {
            let k = s(&e["key"]);
            let vals: Vec<&str> = e["values"].as_array().into_iter().flatten().map(s).collect();
            let got = labels.get(k).map(String::as_str);
            let num = |x: Option<&str>| x.and_then(|v| v.parse::<i64>().ok());
            match s(&e["operator"]) {
                "In" => got.map_or(false, |g| vals.contains(&g)),
                "NotIn" => got.map_or(true, |g| !vals.contains(&g)),
                "Exists" => got.is_some(),
                "DoesNotExist" => got.is_none(),
                "Gt" => matches!((num(got), num(vals.first().copied())), (Some(a), Some(b)) if a > b),
                "Lt" => matches!((num(got), num(vals.first().copied())), (Some(a), Some(b)) if a < b),
                _ => false,
            }
        });
        let fields_ok = t["matchFields"].as_array().into_iter().flatten().all(|e| {
            let vals: Vec<&str> = e["values"].as_array().into_iter().flatten().map(s).collect();
            match s(&e["operator"]) {
                "In" => vals.contains(&name),
                "NotIn" => !vals.contains(&name),
                _ => false,
            }
        });
        exprs_ok && fields_ok
    })
}

/// A resource as the namespace controller names it in its messages: `/v1, Resource=pods`.
fn gvr(r: &obj::Res) -> String {
    format!("{}/{}, Resource={}", r.group, r.version, r.name)
}

/// The conditions of a namespace being deleted, as kube-controller-manager's namespace
/// controller sets them: each one False with its "ok" reason, or True with why.
/// `remaining`: objects left by `resource.group`; `finalizers`: objects left by finalizer.
fn namespace_conditions(discovery: &[String], failures: &[String], remaining: &std::collections::BTreeMap<String, usize>, finalizers: &std::collections::BTreeMap<String, usize>) -> Value {
    let now = util::now();
    let cond = |t: &str, on: bool, reason: &str, msg: String| json!({"type": t, "status": if on { "True" } else { "False" }, "lastTransitionTime": now, "reason": reason, "message": msg});
    let counted = |m: &std::collections::BTreeMap<String, usize>, sep: &str| m.iter().filter(|(_, n)| **n > 0).map(|(k, n)| format!("{k}{sep}{n} resource instances")).collect::<Vec<_>>().join(", ");
    json!([
        if discovery.is_empty() {
            cond("NamespaceDeletionDiscoveryFailure", false, "ResourcesDiscovered", "All resources successfully discovered".into())
        } else {
            cond("NamespaceDeletionDiscoveryFailure", true, "DiscoveryFailed", format!("Discovery failed for some groups, {} failing: unable to retrieve the complete list of server APIs: {}",
                discovery.len(), discovery.iter().map(|gv| format!("{gv}: the server is currently unable to handle the request")).collect::<Vec<_>>().join(", ")))
        },
        cond("NamespaceDeletionGroupVersionParsingFailure", false, "ParsedGroupVersions", "All legacy kube types successfully parsed".into()),
        if failures.is_empty() {
            cond("NamespaceDeletionContentFailure", false, "ContentDeleted", "All content successfully deleted, may be waiting on finalization".into())
        } else {
            cond("NamespaceDeletionContentFailure", true, "ContentDeletionFailed", format!("Failed to delete all resource types, {} remaining: {}", failures.len(), failures.join(", ")))
        },
        if remaining.is_empty() {
            cond("NamespaceContentRemaining", false, "ContentRemoved", "All content successfully removed".into())
        } else {
            cond("NamespaceContentRemaining", true, "SomeResourcesRemain", format!("Some resources are remaining: {}", counted(remaining, " has ")))
        },
        if finalizers.is_empty() {
            cond("NamespaceFinalizersRemaining", false, "ContentHasNoFinalizers", "All content-preserving finalizers finished".into())
        } else {
            cond("NamespaceFinalizersRemaining", true, "SomeFinalizersRemain", format!("Some content in the namespace has finalizers remaining: {}", counted(finalizers, " in ")))
        },
    ])
}

impl Ctl {
    fn new(st: Arc<Store>) -> Ctl {
        let sub = st.subscribe("");
        Ctl { st, sub, next_node: 0, retry_unschedulable: false, crds: crd::Seen::default(), pods_by_ns: HashMap::new(), loose: HashMap::new(), nominated: HashSet::new(), quotas_by_ns: HashMap::new(), pdbs_by_ns: HashMap::new(), recheck: HashSet::new(), rs_by_ns: HashMap::new(), cursor: 0, pods: HashMap::new(), ahead: HashMap::new(), deps: HashMap::new(), owners_of: HashMap::new(), rs_by_uid: HashMap::new(), nodes: HashMap::new(),
            services: HashMap::new(), slice_names: HashMap::new(), own_slices: HashMap::new(), pending: VecDeque::new(), queued: HashSet::new(), unschedulable: HashSet::new(), dirty_rs: HashSet::new(),
            dirty_deploy: HashSet::new(), dirty_svc: HashSet::new(), svc_pub: HashMap::new(), svc_deferred: HashMap::new(), dirty_ns: HashSet::new(), dirty_ns_later: HashSet::new(), retry_ss: HashSet::new(), refused: HashMap::new(),
            cfg_users: HashMap::new(), cfg_index: HashMap::new(), dirty_cfg: HashSet::new(), gc: heal::Gc::default(), vols: heal::Storage::default(), unbound: claims::Unbound::default(), groups: HashMap::new(), job_backoff: HashMap::new() }
    }

    /// The next events of the store, at most 20,000, after waiting for some when there is
    /// nothing else to do; `None` when the events moved on without us.
    #[cfg(test)]
    fn take(&mut self, wait: bool) -> Option<Vec<Event>> {
        self.take_live(wait.then_some(Duration::from_millis(500))).0
    }

    fn take_live(&mut self, wait_for: Option<Duration>) -> (Option<Vec<Event>>, bool) {
        let seen = self.sub.seq();
        let mut g = self.st.lock();
        let mut durable = g.durable();
        let mut waited = false;
        if let Some(limit) = wait_for {
            if durable <= self.cursor && self.pending.is_empty() && self.dirty() == 0 {
                drop(g);
                if !limit.is_zero() {
                    self.sub.wait_timeout(seen, limit);
                    waited = true;
                }
                g = self.st.lock();
                durable = g.durable();
            }
        }
        let Some(evs) = g.since_until(self.cursor, durable) else {
            return (None, waited);
        };
        let mut raw = Vec::new();
        for e in evs.take(20_000) {
            raw.push((e.rv, e.kind, e.key.clone(), e.obj.clone()));
            self.cursor = e.rv;
        }
        drop(g);
        (Some(raw.into_iter().map(|(rv, kind, k, o)| (rv, kind, k, o.to_obj())).collect()), waited)
    }

    /// Takes in a batch of events: read in parallel, observed in order.
    fn digest(&mut self, evs: Vec<Event>) {
        // Two of the three events of every pod the controllers make and place are their own
        // writes come back, which are not read again. (What the round adds to `ahead` is later
        // than its events; a deletion is read for its uid.)
        let ahead = &self.ahead;
        let seen = par_map(&evs, |(rv, kind, k, o)| match ahead.get(k) {
            Some(own) if rv <= own && *kind != Kind::Deleted => Seen::Known,
            _ => Seen::of(k, o),
        });
        for ((rv, kind, k, _), v) in evs.into_iter().zip(seen) {
            match v {
                Seen::Known => self.observe_known(rv, &k),
                Seen::Pod(p) => self.observe_a_pod(rv, kind, &k, p),
                Seen::Bare(uid) => self.observe_bare(kind, &k, &uid),
                Seen::Other(v) => self.observe(kind, &k, &v),
            }
        }
    }

    /// The rounds, for ever.
    fn run(&mut self) {
        /// After so many events there is memory worth giving back.
        const BURST: usize = 1000;
        self.resync();
        let mut tick = Instant::now();
        let mut retried = Instant::now();
        let mut busy = false;
        let mut streak = 0u32;
        // The events taken in since this thread last gave back what it had free, and since the
        // last tick; the first list is as many.
        let (mut since, mut lately) = (BURST, 0);
        loop {
            // Under load, a few milliseconds more make a round of many pods instead of many
            // rounds of a few: the parallel parts of a round cost a start of their own.
            if busy {
                std::thread::sleep(Duration::from_millis(5));
            }
            let wait_for = self.svc_deferred.values().copied().min()
                .map(|at| at.saturating_duration_since(Instant::now()))
                .unwrap_or(Duration::from_millis(500))
                .min(Duration::from_millis(500));
            let (batch, waited) = self.take_live(Some(wait_for));
            let n_evs = batch.as_ref().map_or(0, Vec::len);
            if waited || n_evs == 0 {
                streak = 0;
            } else {
                streak = streak.saturating_add(1);
            }
            lately += batch.as_ref().map_or(BURST, Vec::len);
            match batch {
                None => self.resync(),
                Some(evs) => self.digest(evs),
            }
            self.schedule();
            self.reconcile_live();
            // Batch continuous incoming streams (such as thousands of pods becoming Ready)
            // without delaying whenever unscheduled pods are already queued.
            busy = self.pending.is_empty() && (n_evs >= 64 || streak >= 2);
            if self.retry_unschedulable && retried.elapsed() >= Duration::from_secs(5) {
                self.retry_unschedulable = false;
                retried = Instant::now();
                for k in std::mem::take(&mut self.unschedulable) {
                    if self.queued.insert(k.clone()) {
                        self.pending.push_back(k);
                    }
                }
            }
            if tick.elapsed() >= Duration::from_secs(2) {
                tick = Instant::now();
                self.tick();
                since += std::mem::take(&mut lately);
                if since >= BURST && !busy {
                    since = 0;
                    crate::client::rest();
                }
            }
        }
    }

    /// What goes by the clock, every two seconds: the nodes' lifecycle, the Jobs and CronJobs
    /// that are due, the namespaces being deleted.
    fn tick(&mut self) {
        let again: Vec<String> = self.retry_ss.drain().collect();
        self.dirty_rs.extend(again);
        self.lifecycle();
        self.pod_gc(util::unix());
        self.storage(util::unix());
        self.jobs_due();
        crate::join::sweep(&self.st, util::unix());
        // (Only those whose text has the field are read: every namespace was, under the lock.)
        let terminating: Vec<String> = self.st.lock().list("namespaces/").filter(|(_, o)| o.raw.contains("\"deletionTimestamp\"")).map(|(_, o)| o.value())
            .filter(|n| !n["metadata"]["deletionTimestamp"].is_null()).map(|n| s(&n["metadata"]["name"]).to_string()).collect();
        self.dirty_ns.extend(terminating);
    }

    fn dirty(&self) -> usize {
        self.dirty_rs.len() + self.dirty_deploy.len() + self.dirty_svc.len() + self.dirty_ns.len() + self.dirty_cfg.len()
    }

    /// Rebuilds every index from the store, at start and whenever the events moved on without us.
    fn resync(&mut self) {
        // References only under the lock; the objects are read in slices after it, pods with
        // the light parse: a tree of every object of a large cluster at once would be many GB.
        let all: Vec<(Arc<str>, crate::store::O)> = {
            let g = self.st.lock();
            self.cursor = g.rv;
            g.list("").map(|(k, o)| (k.clone(), o.clone())).collect()
        };
        let read = |chunk: &[(Arc<str>, crate::store::O)]| util::par_map(chunk, |(k, o)| Seen::of(k, o));
        self.pods.clear();
        self.ahead.clear();
        self.loose.clear();
        self.nominated.clear();
        self.deps.clear();
        self.owners_of.clear();
        self.rs_by_uid.clear();
        self.nodes.clear();
        self.services.clear();
        self.svc_pub.clear();
        self.svc_deferred.clear();
        self.slice_names.clear();
        self.own_slices.clear();
        self.pending.clear();
        self.queued.clear();
        self.unschedulable.clear();
        self.cfg_users.clear();
        self.cfg_index.clear();
        self.groups.clear();
        self.unbound = claims::Unbound::default();
        // Read once: the uids that are there go by, and what has owners is in the index after.
        let mut uids: HashSet<String> = HashSet::new();
        for chunk in all.chunks(20_000) {
            for ((k, _), v) in chunk.iter().zip(read(chunk)) {
                let v = match v {
                    Seen::Known => continue, // (never: `Seen::of` does not say so)
                    Seen::Pod(p) => {
                        uids.insert(p.uid.to_string());
                        self.observe_a_pod(self.cursor, Kind::Added, k, p);
                        continue;
                    }
                    Seen::Bare(uid) => {
                        self.observe_bare(Kind::Added, k, &uid);
                        uids.insert(uid.into());
                        continue;
                    }
                    Seen::Other(v) => v,
                };
                uids.insert(s(&v["metadata"]["uid"]).to_string());
                self.observe(Kind::Added, k, &v);
                match resource_of(k) {
                    "replicasets" | "replicationcontrollers" | "jobs" | "cronjobs" | "daemonsets" | "statefulsets" => drop(self.dirty_rs.insert(k.to_string())),
                    "deployments" => drop(self.dirty_deploy.insert(k.to_string())),
                    "services" => drop(self.dirty_svc.insert(k.to_string())),
                    "namespaces" if !v["metadata"]["deletionTimestamp"].is_null() => drop(self.dirty_ns.insert(s(&v["metadata"]["name"]).to_string())),
                    _ => {}
                }
            }
        }
        drop(all);
        // What lost its owner while we were away goes now: the dependents of the uids that are
        // not there, when none of their owners is. Like `collect`, as they are stored then.
        let lost = |owners: &[&str]| !owners.is_empty() && owners.iter().all(|u| !uids.contains(*u));
        let orphaned: std::collections::BTreeMap<Arc<str>, Box<str>> = self.deps.iter().filter(|(u, _)| !uids.contains(&***u)).flat_map(|(u, of)| of.iter().map(move |k| (k, u)))
            .filter(|(k, _)| match self.pods.get(*k) {
                Some(p) => lost(&p.owners().iter().map(|u| &**u).collect::<Vec<_>>()),
                None => lost(&self.owners_of.get(*k).into_iter().flatten().map(String::as_str).collect::<Vec<_>>()),
            }).map(|(k, u)| (k.clone(), (**u).into())).collect();
        let mut of_gone: std::collections::BTreeMap<Box<str>, Vec<Arc<str>>> = Default::default();
        for (k, gone) in orphaned {
            of_gone.entry(gone).or_default().push(k);
        }
        for (gone, keys) in of_gone {
            self.remove_batch(&keys, &DelOpts::default(), Some(&gone));
        }
    }

    fn index_owners(&mut self, k: &Arc<str>, prev: &[impl AsRef<str>], now: &[impl AsRef<str>]) {
        for u in prev {
            if let Some(set) = self.deps.get_mut(u.as_ref()) {
                set.remove(k);
                if set.is_empty() {
                    self.deps.remove(u.as_ref());
                }
            }
        }
        for u in now {
            self.deps.entry(u.as_ref().into()).or_default().insert(k.clone());
        }
    }

    /// A change in a namespace: its ResourceQuotas are counted again and, for what their
    /// status follows, its PodDisruptionBudgets.
    fn touch_namespace(&mut self, k: &str, budgets: bool) {
        let ns = obj::split_key(k).0;
        for set in [self.quotas_by_ns.get(ns), self.pdbs_by_ns.get(ns).filter(|_| budgets)].into_iter().flatten() {
            for q in set {
                if !self.dirty_rs.contains(q) {
                    self.dirty_rs.insert(q.clone());
                }
            }
        }
    }

    /// Takes in one change of a pod, at version `rv`, read as the index keeps it.
    fn observe_a_pod(&mut self, rv: u64, kind: Kind, k: &Arc<str>, p: Pod) {
        self.touch_namespace(k, true);
        let gone = (kind == Kind::Deleted).then(|| p.uid.clone());
        // Events come once on disk, the controllers' own writes are in the index at once: on a
        // slow disk, the creation of a pod comes after it was put on a node. Taken in then, it
        // had the pod without a node again, and the room it takes there given to others.
        let own = self.ahead.get(k).copied();
        if own.map_or(true, |own| rv >= own) {
            if own.is_some() {
                self.ahead.remove(k);
            }
            self.observe_pod(k, if gone.is_some() { None } else { Some(p) });
        }
        if let Some(uid) = gone {
            self.collect(&uid);
        }
    }

    /// Takes in the event of a pod's version `rv` that the index has, or has a later one of.
    fn observe_known(&mut self, rv: u64, k: &Arc<str>) {
        self.touch_namespace(k, true);
        if self.ahead.get(k).is_some_and(|own| rv >= *own) {
            self.ahead.remove(k);
        }
    }

    /// Takes in a pod as the controllers just wrote it, or read it from the store, before its
    /// event comes: as it is in `v`, deleted if not `there`.
    fn observe_own(&mut self, k: &Arc<str>, v: &Value, there: bool) {
        self.mark_ahead(k, s(&v["metadata"]["resourceVersion"]).parse().unwrap_or(0));
        self.observe_pod(k, there.then(|| Pod::of(v)));
    }

    /// The index has this pod as it is at version `rv`. (One already seen has no event to come.)
    fn mark_ahead(&mut self, k: &Arc<str>, rv: u64) {
        if rv > self.cursor {
            self.ahead.insert(k.clone(), rv);
        }
    }

    /// Takes in one change of an object without owners that the controllers keep nothing of
    /// (`Seen::Bare`): what `observe` does of it.
    fn observe_bare(&mut self, kind: Kind, k: &Arc<str>, uid: &str) {
        self.touch_namespace(k, false);
        if let Some(prev) = self.owners_of.remove(k) {
            self.index_owners(k, &prev, &[] as &[String]);
        }
        if kind == Kind::Deleted {
            self.collect(uid);
        }
    }

    /// Takes in one change of the store.
    fn observe(&mut self, kind: Kind, k: &Arc<str>, v: &Value) {
        if k.starts_with("pods/") {
            return self.observe_a_pod(self.cursor, kind, k, Pod::of(v));
        }
        let gone = kind == Kind::Deleted;
        if k.starts_with("resourcequotas/") {
            let ns = obj::split_key(k).0.to_string();
            let set = self.quotas_by_ns.entry(ns).or_default();
            if gone {
                set.remove(&**k);
            } else {
                set.insert(k.to_string());
            }
        }
        if k.starts_with("poddisruptionbudgets/") {
            let set = self.pdbs_by_ns.entry(obj::split_key(k).0.to_string()).or_default();
            if gone { set.remove(&**k); } else { set.insert(k.to_string()); }
        }
        self.touch_namespace(k, k.starts_with("poddisruptionbudgets/") || k.starts_with("replicasets/") || k.starts_with("statefulsets/") || k.starts_with("replicationcontrollers/"));
        // A ClusterRole changed: the aggregated ones gather their rules again.
        if k.starts_with("clusterroles/") {
            self.st.clone().write_async(crate::rbac::aggregate);
        }
        // The root CA ConfigMap changed by hand: put back as published.
        if !gone && k.starts_with("configmaps/") && k.ends_with("/kube-root-ca.crt") {
            if let Some(ca) = ROOT_CA.get().filter(|ca| v["data"]["ca.crt"] != ca.as_str() || v["data"].as_object().map_or(true, |d| d.len() != 1)) {
                let (k, ca) = (k.to_string(), ca.clone());
                self.st.clone().write_async(move |g| {
                    if let Some(mut cm) = g.value(&k) {
                        if cm["metadata"]["deletionTimestamp"].is_null() {
                            cm["data"] = json!({"ca.crt": ca});
                            g.put(&k, cm);
                        }
                    }
                });
            }
        }
        // kube-controller-manager's token controller: a Secret of type service-account-token
        // gets a token of its account (valid while both are), the CA and the namespace; when an
        // account is made, the Secrets waiting for it.
        if !gone && k.starts_with("secrets/") && v["type"] == "kubernetes.io/service-account-token" && v["data"]["token"].is_null() {
            let k = k.to_string();
            self.st.clone().write_async(move |g| token_secret(g, &k));
        }
        if !gone && k.starts_with("serviceaccounts/") {
            let (ns, name) = obj::split_key(k);
            let prefix = format!("secrets/{ns}/");
            let waiting: Vec<String> = self.st.lock().list(&prefix).filter(|(_, o)| o.raw.contains("kubernetes.io/service-account-token") && !o.raw.contains("\"token\""))
                .filter(|(_, o)| o.value()["metadata"]["annotations"]["kubernetes.io/service-account.name"] == name).map(|(k, _)| k.to_string()).collect();
            if !waiting.is_empty() {
                self.st.clone().write_async(move |g| waiting.iter().for_each(|k| token_secret(g, k)));
            }
        }
        if gone && (k.ends_with("/kube-root-ca.crt") && k.starts_with("configmaps/") || k.ends_with("/default") && k.starts_with("serviceaccounts/")) {
            // Put back, as kube-controller-manager does, unless its namespace is going.
            let ns = obj::split_key(k).0.to_string();
            let live = self.st.get(&key("namespaces", "", &ns)).map_or(false, |n| !n.raw.contains("\"deletionTimestamp\""));
            if live {
                self.default_account(&ns);
            }
        }
        let res = resource_of(k);
        // (Pods keep their owners in their own entry.)
        let now = if gone { Vec::new() } else { owner_uids(v) };
        let prev = if now.is_empty() { self.owners_of.remove(k).unwrap_or_default() } else { self.owners_of.insert(k.clone(), now.clone()).unwrap_or_default() };
        if !prev.is_empty() || !now.is_empty() {
            self.index_owners(k, &prev, &now);
        }
        match res {
            "deployments" | "statefulsets" | "daemonsets" => self.observe_config_user(k, v, gone),
            "configmaps" | "secrets" => self.observe_config(k),
            _ => {}
        }
        match res {
            "replicasets" | "replicationcontrollers" => {
                let uid = s(&v["metadata"]["uid"]).to_string();
                let ns = obj::split_key(k).0.to_string();
                if gone {
                    self.rs_by_uid.remove(&uid);
                    if let Some(set) = self.rs_by_ns.get_mut(&ns) {
                        set.remove(&**k);
                    }
                } else {
                    self.rs_by_uid.insert(uid, k.to_string());
                    self.rs_by_ns.entry(ns).or_default().insert(k.to_string());
                }
                self.dirty_rs.insert(k.to_string());
                for u in owner_uids(v) {
                    if let Some(d) = self.key_of_owner(v, &u, "Deployment") {
                        self.dirty_deploy.insert(d);
                    }
                }
            }
            "jobs" | "cronjobs" | "daemonsets" | "statefulsets" => {
                let uid = s(&v["metadata"]["uid"]).to_string();
                let ns = obj::split_key(k).0.to_string();
                // Jobs and StatefulSets adopt orphans too: they look when one shows up.
                let adopts = !k.starts_with("cronjobs/");
                if gone {
                    self.rs_by_uid.remove(&uid);
                    if let Some(set) = self.rs_by_ns.get_mut(&ns) {
                        set.remove(&**k);
                    }
                } else {
                    self.rs_by_uid.insert(uid, k.to_string());
                    self.dirty_rs.insert(k.to_string());
                    if adopts {
                        self.rs_by_ns.entry(ns).or_default().insert(k.to_string());
                    }
                }
                // A Job of a CronJob: the CronJob looks again.
                self.touch_owners(&owner_uids(v));
            }
            "persistentvolumeclaims" => self.observe_claim(kind, k, v),
            "persistentvolumes" => self.observe_volume(kind, k, v),
            "storageclasses" if !gone => self.observe_class(),
            "certificatesigningrequests" if !gone => {
                crate::join::approve(&self.st, k, v);
                self.sign_csr(k, v);
            }
            "validatingadmissionpolicies" if !gone && v["status"]["observedGeneration"] != v["metadata"]["generation"] => self.type_check(k, v),
            "customresourcedefinitions" => self.crds_changed(),
            // A PodGroup made or changed (its minCount): its pods waiting for it are looked at again.
            "podgroups" if !gone => {
                let (ns, name) = obj::split_key(k);
                let waiting: Vec<Arc<str>> = self.groups.get(format!("{ns}/{name}").as_str()).into_iter().flatten()
                    .filter(|pk| self.unschedulable.contains(*pk)).cloned().collect();
                for pk in waiting {
                    self.unschedulable.remove(&pk);
                    if self.queued.insert(pk.clone()) {
                        self.pending.push_back(pk);
                    }
                }
            }
            "deployments" => drop(self.dirty_deploy.insert(k.to_string())),
            "nodes" => {
                self.observe_node(v, gone);
                if gone {
                    crate::join::forget(&self.st, s(&v["metadata"]["name"]));
                }
            }
            "leases" if k.starts_with("leases/kube-node-lease/") => {
                let renew = util::epoch(s(&v["spec"]["renewTime"]));
                if let Some(n) = self.nodes.get_mut(s(&v["metadata"]["name"])) {
                    n.seen = n.seen.max(renew);
                }
            }
            // A slice of the EndpointSlice controller deleted or changed by someone else: its
            // service's slices are made again (the controller's own writes change nothing then).
            "endpointslices" if v["metadata"]["labels"]["endpointslice.kubernetes.io/managed-by"] == "endpointslice-controller.k8s.io" => {
                let version = v["metadata"]["resourceVersion"].as_str().and_then(|x| x.parse::<u64>().ok());
                if version.is_some() && self.own_slices.get(&**k).copied() == version {
                    // The controller's own write, come back: nothing to make again.
                } else if let Some(svc) = v["metadata"]["labels"]["kubernetes.io/service-name"].as_str() {
                    let ns = obj::split_key(k).0;
                    let sk = key("services", ns, svc);
                    if self.service(&sk).is_some_and(|x| !x.selector.is_empty()) {
                        self.dirty_svc.insert(sk);
                    }
                }
            }
            // Endpoints made by hand, for a service without a selector: mirrored to slices.
            "endpoints" if !v["metadata"]["labels"]["endpoints.kubernetes.io/managed-by"].is_string() => {
                let (ns, name) = obj::split_key(k);
                self.dirty_svc.insert(key("services", ns, name));
            }
            "services" => {
                let ns = obj::split_key(k).0;
                if gone {
                    self.svc_pub.remove(&**k);
                    self.svc_deferred.remove(&**k);
                    if let Some(of_ns) = self.services.get_mut(ns) {
                        of_ns.remove(&**k);
                        if of_ns.is_empty() {
                            self.services.remove(ns);
                        }
                    }
                } else {
                    let selector = obj::selector_reqs(&v["spec"]["selector"]).unwrap_or_default();
                    // The pods it selects are found again only when its selector changed.
                    if self.service(k).map_or(true, |x| x.selector != selector) {
                        let pods = if selector.is_empty() { HashSet::new() } else {
                            self.pods_by_ns.get(ns).into_iter().flatten().filter(|pk| self.pods.get(*pk).is_some_and(|p| selects(&selector, &p.labels))).cloned().collect()
                        };
                        self.services.entry(ns.to_string()).or_default().insert(k.to_string(), Svc { selector, pods });
                    }
                }
                self.dirty_svc.insert(k.to_string());
            }
            "namespaces" => {
                let name = s(&v["metadata"]["name"]).to_string();
                if !gone && !v["metadata"]["deletionTimestamp"].is_null() {
                    self.dirty_ns.insert(name);
                } else if kind == Kind::Added {
                    self.default_account(&name);
                }
            }
            _ => {}
        }
        if gone {
            if res == "endpointslices" {
                self.slice_names.remove(k);
                self.own_slices.remove(&**k);
            }
            self.collect(s(&v["metadata"]["uid"]));
        }
    }

    fn key_of_owner(&self, v: &Value, uid: &str, kind: &str) -> Option<String> {
        let o = v["metadata"]["ownerReferences"].as_array()?.iter().find(|o| o["uid"] == uid && o["kind"] == kind)?;
        let res = match kind {
            "Deployment" => "deployments",
            "ReplicaSet" => "replicasets",
            _ => return None,
        };
        Some(key(res, s(&v["metadata"]["namespace"]), s(&o["name"])))
    }

    /// A ResourceQuota's status: its hard limits and what its namespace uses of them.
    /// A PodDisruptionBudget's status, as the disruption controller keeps it: the pods it
    /// covers, the healthy ones, how many must stay, and so how many may be disrupted.
    fn pdb(&mut self, k: &str) {
        let Some(pdb) = self.st.lock().value(k) else { return };
        let ns = obj::split_key(k).0;
        let spec = &pdb["spec"];
        let selector = obj::selector_reqs(&spec["selector"]).unwrap_or_default();
        let empty_all = spec["selector"].is_object() && spec["selector"].as_object().map_or(false, |m| m.values().all(|v| v.as_object().map_or(true, |o| o.is_empty()) && v.as_array().map_or(true, Vec::is_empty)));
        let keys: Vec<Arc<str>> = self.pods_by_ns.get(ns).map(|s| s.iter().cloned().collect()).unwrap_or_default();
        let pods: Vec<&Pod> = keys.iter().filter_map(|pk| self.pods.get(pk))
            .filter(|p| p.active() && (empty_all || (!selector.is_empty() && selects(&selector, &p.labels)))).collect();
        let healthy = pods.iter().filter(|p| p.ready && !p.deleting).count() as i64;
        // Percentages and maxUnavailable count against the owners' scale; plain minAvailable against the pods.
        let scaled = |v: &Value| v.as_str().map_or(false, |s| s.ends_with('%'));
        let by_scale = !spec["maxUnavailable"].is_null() || scaled(&spec["minAvailable"]);
        let expected = if by_scale {
            let owners: HashSet<&str> = pods.iter().filter_map(|p| p.owner()).collect();
            let g = self.st.lock();
            let n: i64 = owners.iter().filter_map(|u| self.rs_by_uid.get(*u)).filter_map(|rk| g.value(rk)).map(|o| o["spec"]["replicas"].as_i64().unwrap_or(1)).sum();
            if owners.is_empty() { pods.len() as i64 } else { n }
        } else {
            pods.len() as i64
        };
        let value = |v: &Value, round_up: bool| -> i64 {
            match v {
                Value::Number(n) => n.as_i64().unwrap_or(0),
                Value::String(p) => {
                    let pct: f64 = p.trim_end_matches('%').parse().unwrap_or(0.0);
                    let x = pct * expected as f64 / 100.0;
                    (if round_up { x.ceil() } else { x.floor() }) as i64
                }
                _ => 0,
            }
        };
        let desired = if !spec["minAvailable"].is_null() {
            value(&spec["minAvailable"], true)
        } else if !spec["maxUnavailable"].is_null() {
            (expected - value(&spec["maxUnavailable"], true)).max(0)
        } else {
            0
        };
        let allowed = (healthy - desired).max(0);
        let now = util::now();
        let old_cond = pdb["status"]["conditions"].as_array().and_then(|c| c.iter().find(|c| c["type"] == "DisruptionAllowed").cloned());
        let (cs, reason) = if allowed > 0 { ("True", "SufficientPods") } else { ("False", "InsufficientPods") };
        let since = old_cond.as_ref().filter(|c| c["status"] == cs).map_or(json!(now), |c| c["lastTransitionTime"].clone());
        let mut status = json!({"observedGeneration": pdb["metadata"]["generation"], "disruptionsAllowed": allowed, "currentHealthy": healthy,
            "desiredHealthy": desired, "expectedPods": expected,
            "conditions": [{"type": "DisruptionAllowed", "status": cs, "reason": reason, "message": "", "observedGeneration": pdb["metadata"]["generation"], "lastTransitionTime": since}]});
        // Evictions in flight (the eviction API records them) stay until their pods are gone.
        if let Some(d) = pdb["status"]["disruptedPods"].as_object().filter(|d| !d.is_empty()) {
            let left: serde_json::Map<String, Value> = d.iter().filter(|(n, _)| self.pods.contains_key(&*key("pods", ns, n))).map(|(n, t)| (n.clone(), t.clone())).collect();
            if !left.is_empty() {
                status["disruptedPods"] = json!(left);
            }
        }
        if pdb["status"] != status {
            let st = self.st.clone();
            let k = k.to_string();
            st.write_async(|g| {
                if let Some(mut cur) = g.value(&k) {
                    cur["status"] = status;
                    g.put(&k, cur);
                }
            });
        }
    }

    fn quota(&mut self, k: &str) {
        let st = self.st.clone();
        let k = k.to_string();
        st.write_async(|g| {
            let Some(mut q) = g.value(&k) else { return };
            let ns = obj::split_key(&k).0.to_string();
            let status = json!({"hard": q["spec"]["hard"], "used": crate::quota::used(g, &ns, &q)});
            if q["status"] != status {
                q["status"] = status;
                g.put(&k, q);
            }
        });
    }

    /// kib's local provisioner: a pending claim gets a PersistentVolume of its own, on the node
    /// directories the runtime keeps per claim, and both are Bound.
    /// An approved request of a kubernetes.io signer, not signed yet: signed by the cluster
    /// CA for its expirationSeconds (a year if none), as kube-controller-manager's signers.
    fn sign_csr(&mut self, k: &str, v: &Value) {
        let signer = s(&v["spec"]["signerName"]);
        let ours = matches!(signer, "kubernetes.io/kube-apiserver-client" | "kubernetes.io/kube-apiserver-client-kubelet" | "kubernetes.io/kubelet-serving" | "kubernetes.io/legacy-unknown");
        let conds = v["status"]["conditions"].as_array().cloned().unwrap_or_default();
        let has = |t: &str| conds.iter().any(|c| c["type"] == t && c["status"] == "True");
        if !ours || !crate::pki::enabled() || !has("Approved") || has("Denied") || has("Failed") || !s(&v["status"]["certificate"]).is_empty() {
            return;
        }
        let pem = util::unb64(s(&v["spec"]["request"])).map(|b| String::from_utf8_lossy(&b).into_owned()).unwrap_or_default();
        let Some(der) = crate::pki::pem_block(&pem, "CERTIFICATE REQUEST") else { return };
        let seconds = v["spec"]["expirationSeconds"].as_i64().map_or(365 * 86400, |x| x.max(600));
        let usages: Vec<String> = v["spec"]["usages"].as_array().into_iter().flatten().filter_map(|u| u.as_str().map(String::from)).collect();
        // The kubelet signers sign nodes only: CN system:node:<name>, the one group system:nodes.
        let kubelet = matches!(signer, "kubernetes.io/kube-apiserver-client-kubelet" | "kubernetes.io/kubelet-serving");
        // For a year at most, as kube-controller-manager's --cluster-signing-duration.
        let seconds = if kubelet { seconds.min(crate::join::YEAR) } else { seconds };
        let (cn, orgs) = crate::pki::requested(&v["spec"]).unwrap_or_default();
        let node = cn.starts_with("system:node:") && cn.len() > "system:node:".len() && orgs == ["system:nodes"];
        let signed = if let Some(why) = crate::pki::never_signed(signer, &cn, &orgs) {
            Err(why)
        } else if kubelet && !node {
            Err(format!("{signer} signs only subjects CN=system:node:<name>, O=system:nodes"))
        } else {
            crate::pki::sign(&der, seconds, &usages)
        };
        let csr = s(&v["metadata"]["name"]);
        match &signed {
            Ok(_) => info!("certificatesigningrequest {csr}: signed by {signer} for {seconds}s, usages {usages:?}"),
            Err(e) => warn!("certificatesigningrequest {csr}: not signed by {signer}: {e}"),
        }
        let k = k.to_string();
        let uid = v["metadata"]["uid"].clone();
        self.st.clone().write_async(move |g| {
            let Some(mut c) = g.value(&k) else { return };
            if c["metadata"]["uid"] != uid || !s(&c["status"]["certificate"]).is_empty() {
                return;
            }
            match signed {
                Ok(cert) => c["status"]["certificate"] = json!(util::b64(cert.as_bytes())),
                Err(e) => {
                    let failed = json!({"type": "Failed", "status": "True", "reason": "SignerFailure", "message": e, "lastUpdateTime": util::now(), "lastTransitionTime": util::now()});
                    match c["status"]["conditions"].as_array_mut() {
                        Some(l) => l.push(failed),
                        None => c["status"]["conditions"] = json!([failed]),
                    }
                }
            }
            g.put(&k, c);
        });
    }

/// A ValidatingAdmissionPolicy's type check: its expressions against the kind it matches
    /// (one built-in kind), the mismatches as warnings in its status.
    fn type_check(&mut self, k: &str, v: &Value) {
        let rules = v["spec"]["matchConstraints"]["resourceRules"].as_array().cloned().unwrap_or_default();
        let customs: Vec<(&'static str, String, Value)> = rules.iter().flat_map(|r| {
            let groups: Vec<String> = r["apiGroups"].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(String::from)).collect();
            let versions: Vec<String> = r["apiVersions"].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(String::from)).collect();
            let names: Vec<String> = r["resources"].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(String::from)).collect();
            obj::custom().iter().filter(move |res| groups.iter().any(|g| g == res.group) && versions.iter().any(|x| x == res.version) && names.iter().any(|n| n == res.name))
                .map(|res| (res.kind, res.gv().into_owned(), res.custom.map(|c| c.schema.clone()).unwrap_or(Value::Null))).collect::<Vec<_>>()
        }).collect();
        let kinds: Vec<(&'static str, String)> = rules.iter().flat_map(|r| {
            let groups: Vec<String> = r["apiGroups"].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(String::from)).collect();
            let versions: Vec<String> = r["apiVersions"].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(String::from)).collect();
            let names: Vec<String> = r["resources"].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(String::from)).collect();
            obj::all().filter(move |res| groups.iter().any(|g| g == res.group) && versions.iter().any(|x| x == res.version) && names.iter().any(|n| n == res.name))
                .map(|res| (res.kind, res.gv().into_owned())).collect::<Vec<_>>()
        }).collect();
        let one = (kinds.len() == 1).then(|| kinds[0].clone()).or_else(|| (customs.len() == 1).then(|| (customs[0].0, customs[0].1.clone())));
        let custom_schema = (kinds.is_empty() && customs.len() == 1).then(|| customs[0].2.clone());
        let field = |p: &[String]| -> Result<crate::cel::Ty, String> {
            match (&one, p.first().map(String::as_str)) {
                (Some((kind, gv)), Some("object" | "oldObject")) if p.len() > 1 => match &custom_schema {
                    Some(sch) => schema_type(sch, &p[1..]),
                    None => crate::proto::field_type(gv, kind, &p[1..]).unwrap_or(Ok(crate::cel::Ty::Dyn)),
                },
                _ => Ok(crate::cel::Ty::Dyn),
            }
        };
        let mut warnings = Vec::new();
        for (i, val) in v["spec"]["validations"].as_array().into_iter().flatten().enumerate() {
            for f in ["expression", "messageExpression"] {
                let Some(src) = val[f].as_str().filter(|x| !x.is_empty()) else { continue };
                if let Ok(e) = crate::cel::compile(src) {
                    if let Err(w) = crate::cel::check(&e, &field) {
                        let gvk = one.as_ref().map(|(kind, gv)| format!("{gv}, Kind={kind}")).unwrap_or_default();
                        warnings.push(json!({"fieldRef": format!("spec.validations[{i}].{f}"), "warning": format!("{gvk}: ERROR: <input>:1:1: {w}")}));
                    }
                }
            }
        }
        let k = k.to_string();
        let generation = v["metadata"]["generation"].clone();
        self.st.clone().write_async(move |g| {
            if let Some(mut p) = g.value(&k) {
                p["status"]["observedGeneration"] = generation;
                p["status"]["typeChecking"] = json!({"expressionWarnings": warnings});
                g.put(&k, p);
            }
        });
    }

    /// Preemption: a pod that fits nowhere, of a priority above some pods', has the node
    /// where the fewest (and lowest) of them make room for it; they are marked
    /// (DisruptionTarget, PreemptionByScheduler) and deleted, and the pod nominated there.
    fn preempt(&mut self, k: &Arc<str>, pod: &Value, me: &Pod) {
        let (cpu, mem) = (me.cpu, me.mem);
        if !me.preempts || me.priority <= 0 {
            return;
        }
        // Already waiting on preempted pods to go: nothing more.
        let nominated = s(&pod["status"]["nominatedNodeName"]).to_string();
        if !nominated.is_empty() && self.pods.values().any(|p| p.deleting && p.node.as_deref() == Some(nominated.as_str())) {
            return;
        }
        let need = Need::of(pod);
        let mut best: Option<(String, Vec<Arc<str>>, i64)> = None;
        // The pods that may go, by their node, from one pass over the pods (in their order
        // there), not one pass for each node.
        let mut lower: HashMap<&str, Vec<(&Arc<str>, &Pod)>> = HashMap::new();
        for (vk, p) in self.pods.iter().filter(|(_, p)| p.holds() && !p.deleting && p.priority < me.priority) {
            if let Some(on) = p.node.as_deref() {
                lower.entry(on).or_default().push((vk, p));
            }
        }
        for (name, n) in &self.nodes {
            let mut victims: Vec<(&Arc<str>, &Pod)> = lower.remove(name.as_str()).unwrap_or_default();
            victims.sort_by_key(|(_, p)| (p.priority, std::cmp::Reverse(p.created)));
            let mut tmp = n.clone();
            let mut chosen: Vec<Arc<str>> = Vec::new();
            let mut top = i64::MIN;
            let mut fits = false;
            for (vk, p) in victims {
                tmp.pods = tmp.pods.saturating_sub(1);
                tmp.cpu = tmp.cpu.saturating_sub(p.cpu);
                tmp.mem = tmp.mem.saturating_sub(p.mem);
                for (r, q) in p.ext().iter() {
                    if let Some(u) = tmp.ext_used.get_mut(&**r) {
                        *u = u.saturating_sub(*q);
                    }
                }
                for hp in p.host_ports().iter() {
                    if let Some(i) = tmp.host_ports.iter().position(|x| x == hp) {
                        tmp.host_ports.swap_remove(i);
                    }
                }
                chosen.push(vk.clone());
                top = top.max(p.priority);
                if need.why(name, &tmp, cpu, mem, (0, 0, 0)).is_ok() {
                    fits = true;
                    break;
                }
            }
            if fits && best.as_ref().map_or(true, |(_, b, bt)| (chosen.len(), top) < (b.len(), *bt)) {
                best = Some((name.clone(), chosen, top));
            }
        }
        let Some((node, victims, _)) = best else { return };
        info!("preemption: {} on {node}, evicting {:?}", k, victims);
        crate::telemetry::evicted("preemption", victims.len());
        let preemptor = format!("{}/{}", s(&pod["metadata"]["namespace"]), s(&pod["metadata"]["name"]));
        let (kk, nodec) = (k.to_string(), node.clone());
        self.st.clone().write_async(move |g| {
            if let Some(mut p) = g.value(&kk) {
                p["status"]["nominatedNodeName"] = json!(nodec);
                g.put(&kk, p);
            }
        });
        for vk in victims {
            self.disrupt(&vk, "PreemptionByScheduler", format!("default-scheduler: preempting to accommodate a higher priority pod {preemptor}"));
        }
    }

    fn bind_claim(&mut self, k: &str, v: &Value) {
        // Only claims of kib's own class, not one naming its volume: the others wait for their
        // provisioner, or for a volume made by hand (claims.rs).
        if v["spec"]["volumeName"].as_str().map_or(false, |n| !n.is_empty()) || obj::class_of(v) != Some("standard") {
            return;
        }
        let (ns, name) = obj::split_key(k);
        let (ns, name) = (ns.to_string(), name.to_string());
        let pv_name = format!("pvc-{}", s(&v["metadata"]["uid"]));
        let size = v["spec"]["resources"]["requests"]["storage"].clone();
        let modes = v["spec"]["accessModes"].clone();
        let uid = s(&v["metadata"]["uid"]).to_string();
        let k = k.to_string();
        // A directory of its own, that goes with it, once every node knows how: a node up to
        // 0.5.70 would put the data in the directory of the claim's name whatever the volume says,
        // and not find it once updated.
        let older = self.nodes.iter().find(|(_, n)| !n.own_dirs).map(|(n, _)| n.clone());
        self.st.clone().write_async(|g| {
            let pvk = key("persistentvolumes", "", &pv_name);
            if !g.contains(&pvk) {
                // Said in the volume, once for all: another --claims-dir later moves none.
                let class = g.value(&key("storageclasses", "", "standard")).unwrap_or_default();
                let dir = class["parameters"][CLAIMS_PARAM].as_str().unwrap_or(crate::voldata::CLAIMS);
                let mut notes = json!({"pv.kubernetes.io/provisioned-by": "kib.io/local"});
                let own = match &older {
                    None => {
                        notes[crate::voldata::DATA_ON] = json!("");
                        crate::voldata::own_name(&name, &pv_name)
                    }
                    Some(n) => {
                        info!("persistentvolumeclaim {ns}/{name}: its data will stay on its node when it is deleted, as up to kib 0.5.70: node {n} runs an older version");
                        name.clone()
                    }
                };
                let pv = json!({"metadata": {"name": pv_name, "annotations": notes},
                    "spec": {"capacity": {"storage": if size.is_null() { json!("1Gi") } else { size }}, "accessModes": modes, "persistentVolumeReclaimPolicy": "Delete",
                        "storageClassName": "standard", "local": {"path": format!("{dir}/{ns}/{own}")},
                        "claimRef": {"apiVersion": "v1", "kind": "PersistentVolumeClaim", "namespace": ns, "name": name, "uid": uid},
                        "nodeAffinity": {"required": {"nodeSelectorTerms": [{"matchExpressions": [{"key": "kubernetes.io/os", "operator": "In", "values": ["linux"]}]}]}}}});
                match api::create(g, obj::res("persistentvolumes"), "", pv) {
                    Ok(o) => {
                        let mut pv = o.value();
                        pv["status"] = json!({"phase": "Bound"});
                        g.put(&pvk, pv);
                    }
                    Err((_, e)) => warn!("persistentvolumeclaim {ns}/{name}: volume {pv_name} not made: {}", e["message"]),
                }
            }
            if let Some(mut c) = g.value(&k) {
                info!("persistentvolumeclaim {ns}/{name} bound to {pv_name}");
                c["spec"]["volumeName"] = json!(pv_name);
                c["status"] = json!({"phase": "Bound", "accessModes": c["spec"]["accessModes"], "capacity": {"storage": c["spec"]["resources"]["requests"]["storage"]}});
                g.put(&k, c);
            }
        });
    }

    /// What every namespace holds: the `default` ServiceAccount, and the cluster's CA in the
    /// `kube-root-ca.crt` ConfigMap (kube-controller-manager's root CA publisher), for pods to trust the API.
    fn default_account(&self, ns: &str) {
        let st = self.st.clone();
        st.write_async(|g| {
            if !g.contains(&key("serviceaccounts", ns, "default")) {
                let _ = api::create(g, obj::res("serviceaccounts"), ns, json!({"metadata": {"name": "default"}}));
            }
            // Published even without a CA (a plain `kib serve`), its ca.crt then empty: every pod's
            // service account volume needs it, and its pods would wait for it forever.
            let ca = ROOT_CA.get().map(String::as_str).unwrap_or("");
            {
                if !g.contains(&key("configmaps", ns, "kube-root-ca.crt")) {
                    let cm = json!({"metadata": {"name": "kube-root-ca.crt", "annotations": {"kubernetes.io/description":
                        "Contains a CA bundle that can be used to verify the kube-apiserver when using internal endpoints such as the internal service IP or kubernetes.default.svc. No other usage is guaranteed across distributions of Kubernetes clusters."}},
                        "data": {"ca.crt": ca}});
                    let _ = api::create(g, obj::res("configmaps"), ns, cm);
                }
            }
        });
    }

    fn account(&mut self, p: &Pod, sign: i64) {
        if !p.holds() {
            return;
        }
        // A pod leaving a node frees room: what did not fit is tried again.
        if sign < 0 {
            self.retry_unschedulable = true;
        }
        if let Some(n) = p.node.as_deref().and_then(|n| self.nodes.get_mut(n)) {
            let f = |x: &mut u64, d: u64| *x = if sign > 0 { x.saturating_add(d) } else { x.saturating_sub(d) };
            f(&mut n.pods, 1);
            f(&mut n.cpu, p.cpu);
            f(&mut n.mem, p.mem);
            for (r, q) in p.ext().iter() {
                let e = n.ext_used.entry(r.to_string()).or_default();
                f(e, *q);
            }
            for hp in p.host_ports().iter() {
                if sign > 0 {
                    n.host_ports.push(hp.clone());
                } else if let Some(i) = n.host_ports.iter().position(|x| x == hp) {
                    n.host_ports.swap_remove(i);
                }
            }
        }
    }

    /// Takes a pod as it is now into the index (`None` once it is gone), and tells what
    /// follows it: its node's count, its owners, the services that select it, the scheduler.
    fn observe_pod(&mut self, k: &Arc<str>, p: Option<Pod>) {
        let ns = obj::split_key(k).0;
        match &p {
            Some(_) => match self.pods_by_ns.get_mut(ns) {
                Some(set) => drop(set.insert(k.clone())),
                None => drop(self.pods_by_ns.insert(ns.to_string(), HashSet::from([k.clone()]))),
            },
            None => {
                if let Some(set) = self.pods_by_ns.get_mut(ns) {
                    set.remove(k);
                }
                self.set_loose(k, false);
                self.nominated.remove(k);
            }
        }
        // A pod without a controller may be one to adopt: its namespace's replica sets look.
        if p.as_ref().is_some_and(|p| p.owner().is_none()) {
            for rk in self.rs_by_ns.get(ns).into_iter().flatten() {
                if !self.dirty_rs.contains(rk) {
                    self.dirty_rs.insert(rk.clone());
                }
            }
        }
        let old = self.pods.remove(k);
        if let Some(o) = &old {
            self.account(o, -1);
        }
        let (was, is) = (old.as_ref().and_then(Pod::group), p.as_ref().and_then(Pod::group));
        if was != is {
            if let Some(g) = was {
                let gk = format!("{ns}/{g}");
                if let Some(set) = self.groups.get_mut(gk.as_str()) {
                    set.remove(k);
                    if set.is_empty() {
                        self.groups.remove(gk.as_str());
                    }
                }
            }
            if let Some(g) = is {
                self.groups.entry(format!("{ns}/{g}").into()).or_default().insert(k.clone());
            }
        }
        let none: &[Box<str>] = &[];
        let (old_owners, new_owners) = (old.as_ref().map_or(none, Pod::owners), p.as_ref().map_or(none, Pod::owners));
        if old_owners != new_owners {
            self.index_owners(k, old_owners, new_owners);
        }
        let old_owner = old.as_ref().and_then(Pod::owner);
        let old_labels = old.as_ref().map(|o| &*o.labels);
        let Some(p) = p else {
            self.queued.remove(k);
            self.unschedulable.remove(k);
            self.touch_services(k, old_labels, None);
            self.touch_owner(old_owner);
            return;
        };
        self.account(&p, 1);
        self.set_loose(k, p.owner().is_none());
        if p.nominated().is_some() {
            self.nominated.insert(k.clone());
        } else if !self.nominated.is_empty() {
            self.nominated.remove(k);
        }
        if p.node.is_none() && p.active() && !self.queued.contains(k) && !self.unschedulable.contains(k) {
            self.queued.insert(k.clone());
            self.pending.push_back(k.clone());
        }
        let changed_for_svc = old.as_ref().map_or(true, |o| o.ready != p.ready || o.ip != p.ip || o.labels != p.labels || o.deleting != p.deleting || o.phase != p.phase);
        if changed_for_svc {
            self.touch_services(k, old_labels, Some(&p.labels));
        }
        // Labels too: a pod whose labels no longer match is released by its controller.
        let changed_for_rs = old.as_ref().map_or(true, |o| o.ready != p.ready || o.deleting != p.deleting || o.phase != p.phase || o.labels != p.labels);
        if changed_for_rs {
            self.touch_owner(old_owner);
            self.touch_owner(p.owner());
        }
        self.pods.insert(k.clone(), p);
    }

    /// Keeps `loose`: whether the pod is one without a controller.
    fn set_loose(&mut self, k: &Arc<str>, loose: bool) {
        let ns = obj::split_key(k).0;
        match self.loose.get_mut(ns) {
            Some(set) if loose => drop(set.insert(k.clone())),
            Some(set) => {
                if set.remove(k) && set.is_empty() {
                    self.loose.remove(ns);
                }
            }
            None if loose => drop(self.loose.insert(ns.to_string(), HashSet::from([k.clone()]))),
            None => {}
        }
    }

    /// The workload of that uid, if it is one, is looked at again.
    fn touch_owner(&mut self, uid: Option<&str>) {
        if let Some(k) = uid.and_then(|u| self.rs_by_uid.get(u)) {
            if !self.dirty_rs.contains(k) {
                self.dirty_rs.insert(k.clone());
            }
        }
    }

    fn touch_owners(&mut self, uids: &[String]) {
        for u in uids {
            self.touch_owner(Some(u));
        }
    }

    fn service(&self, k: &str) -> Option<&Svc> {
        self.services.get(obj::split_key(k).0)?.get(k)
    }

    /// A pod's labels (or what its services publish of it) changed: the services of its
    /// namespace that selected it or select it now are looked at again, and know it as theirs.
    fn touch_services(&mut self, k: &Arc<str>, before: Option<&str>, after: Option<&str>) {
        let Some(of_ns) = self.services.get_mut(obj::split_key(k).0) else { return };
        for (sk, svc) in of_ns.iter_mut() {
            if svc.selector.is_empty() {
                continue;
            }
            let was = before.is_some_and(|ls| selects(&svc.selector, ls));
            let is = after.is_some_and(|ls| selects(&svc.selector, ls));
            if is {
                svc.pods.insert(k.clone());
            } else if was {
                svc.pods.remove(k);
            }
            if (was || is) && !self.dirty_svc.contains(sk) {
                self.dirty_svc.insert(sk.clone());
            }
        }
    }

    fn observe_node(&mut self, v: &Value, gone: bool) {
        let name = s(&v["metadata"]["name"]).to_string();
        if gone {
            self.nodes.remove(&name);
            let ds: Vec<String> = self.rs_by_uid.values().filter(|k| k.starts_with("daemonsets/")).cloned().collect();
            self.dirty_rs.extend(ds);
            // Pods bound to a node that is no more cannot stop gracefully.
            let doomed: Vec<Arc<str>> = self.pods.iter().filter(|(_, p)| p.node.as_deref() == Some(&name)).map(|(k, _)| k.clone()).collect();
            info!("node {name} deleted: its {} pods removed", doomed.len());
            for k in doomed {
                self.remove(&k, &DelOpts { grace: Some(0), ..Default::default() });
            }
            return;
        }
        let st = &v["status"];
        let cond = st["conditions"].as_array().into_iter().flatten().find(|c| c["type"] == "Ready").cloned().unwrap_or(Value::Null);
        let alloc = |k: &str| obj::quantity(&st["allocatable"][k]).or(obj::quantity(&st["capacity"][k]));
        let fresh = !self.nodes.contains_key(&name);
        let n = self.nodes.entry(name.clone()).or_default();
        let was = (n.ready, n.unschedulable, n.taints.clone(), n.labels.clone());
        n.ready = cond["status"] == "True";
        n.unschedulable = v["spec"]["unschedulable"] == true;
        n.own_dirs = crate::voldata::knows_own_dirs(v);
        n.labels = obj::labels_of(v);
        n.taints = v["spec"]["taints"].as_array().cloned().unwrap_or_default();
        n.max_pods = alloc("pods").map_or(110, |x| x as u64);
        n.max_cpu = alloc("cpu").map_or(u64::MAX, |x| (x * 1000.0) as u64);
        n.max_mem = alloc("memory").map_or(u64::MAX, |x| x as u64);
        let ext: HashMap<String, u64> = st["allocatable"].as_object().or(st["capacity"].as_object()).into_iter().flatten()
            .filter(|(k, _)| is_extended(k)).filter_map(|(k, v)| Some((k.clone(), (obj::quantity(v)? * 1000.0) as u64))).collect();
        if n.ext_cap != ext {
            n.ext_cap = ext;
            self.retry_unschedulable = true;
        }
        let n = self.nodes.get_mut(&name).expect("known");
        n.seen = n.seen.max(util::epoch(s(&cond["lastHeartbeatTime"])));
        // A node new to the controllers: also every node each time they start (debug, then).
        if fresh {
            debug!("node {name} known, {}", if n.ready { "Ready" } else { "not Ready" });
        } else if was.0 != n.ready {
            info!("node {name} {}", if n.ready { "Ready" } else { "NotReady" });
            if !n.ready {
                crate::telemetry::count("node_not_ready");
            }
        } else if was.1 != n.unschedulable {
            info!("node {name} {}", if n.unschedulable { "cordoned" } else { "uncordoned" });
        }
        if was != (n.ready, n.unschedulable, n.taints.clone(), n.labels.clone()) {
            // Capacity changed: what did not fit is tried again, at most every 5 s (see
            // run): with thousands of nodes changing, at each change would be all the time.
            self.retry_unschedulable = true;
        }
        if fresh || gone || was != (n.ready, n.unschedulable, n.taints.clone(), n.labels.clone()) {
            // DaemonSets may want a pod on it, or no longer.
            let ds: Vec<String> = self.rs_by_uid.values().filter(|k| k.starts_with("daemonsets/")).cloned().collect();
            self.dirty_rs.extend(ds);
        }
        if fresh {
            // Pods bound before the node was known count from now on.
            let used: Vec<(u64, u64)> = self.pods.values().filter(|p| p.holds() && p.node.as_deref() == Some(&name)).map(|p| (p.cpu, p.mem)).collect();
            let n = self.nodes.get_mut(&name).expect("just inserted");
            n.pods = used.len() as u64;
            n.cpu = used.iter().map(|u| u.0).sum();
            n.mem = used.iter().map(|u| u.1).sum();
            let ext: Vec<(Box<str>, u64)> = self.pods.values().filter(|p| p.holds() && p.node.as_deref() == Some(&name)).flat_map(|p| p.ext().iter().cloned()).collect();
            let n = self.nodes.get_mut(&name).expect("just inserted");
            n.ext_used.clear();
            for (r, q) in ext {
                *n.ext_used.entry(r.to_string()).or_default() += q;
            }
        }
    }

    /// The garbage collector: the dependents of what was just deleted go too, or are orphaned.
    fn collect(&mut self, uid: &str) {
        let uid = uid.to_string();
        if uid.is_empty() {
            return;
        }
        let orphan = !self.st.lock().orphans.is_empty() && self.st.write_lock().orphans.remove(&uid);
        let dependents: Vec<Arc<str>> = self.deps.remove(uid.as_str()).map(|s| s.into_iter().collect()).unwrap_or_default();
        if !dependents.is_empty() {
            info!("garbage collection: owner {uid} gone, its {} dependents {}", dependents.len(), if orphan { "orphaned" } else { "deleted (unless another owner holds them)" });
            debug!("garbage collection: dependents of {uid}: {dependents:?}");
        }
        if orphan {
            for k in dependents {
                let st = self.st.clone();
                let u = uid.clone();
                st.write_async(|g| {
                    if let Some(mut o) = g.value(&k) {
                        if let Some(refs) = o["metadata"].get_mut("ownerReferences").and_then(Value::as_array_mut) {
                            refs.retain(|r| r["uid"] != u.as_str());
                        }
                        g.put(&k, o);
                    }
                });
            }
        } else if !dependents.is_empty() {
            // Re-read each dependent's stored ownerReferences under the store write lock right
            // before deleting so objects whose owner just changed are never deleted.
            self.remove_batch(&dependents, &DelOpts::default(), Some(&uid));
        }
    }

    /// A pod marked with a DisruptionTarget condition, then deleted, in one write: the
    /// controllers learn of both from the events, in order (a separate, earlier view of the
    /// condition alone would have them count the pod as running again).
    fn disrupt(&mut self, k: &str, reason: &'static str, message: String) {
        let k = k.to_string();
        self.st.clone().write_async(move |g| {
            if let Some(mut v) = g.value(&k) {
                let mut conds: Vec<Value> = v["status"]["conditions"].as_array().cloned().unwrap_or_default();
                conds.retain(|c| c["type"] != "DisruptionTarget");
                conds.push(json!({"type": "DisruptionTarget", "status": "True", "reason": reason, "message": message, "lastTransitionTime": util::now()}));
                v["status"]["conditions"] = json!(conds);
                g.put(&k, v);
                match api::delete(g, obj::res("pods"), &k, &DelOpts::default()) {
                    Ok(_) => debug!("pod {k}: disrupted ({reason})"),
                    Err((_, e)) => warn!("pod {k}: not deleted ({reason}): {}", e["message"]),
                }
            }
        });
    }

    /// Deletes one object through the same path as the API, and takes the result in at once.
    fn remove(&mut self, k: &str, opts: &DelOpts) {
        let _ = self.try_remove(k, opts);
    }

    /// Deletes many objects in bounded write-lock slices, preparing graceful pod deletions in
    /// bounded slices outside the lock and taking their updated index entries in directly.
    /// When `gone_owner` is set (garbage collection), each object's stored `ownerReferences` are
    /// re-read under the store write lock immediately before deleting it.
    fn remove_batch(&mut self, keys: &[Arc<str>], opts: &DelOpts, gone_owner: Option<&str>) {
        if gone_owner.is_none() && keys.len() <= 1 {
            if let Some(k) = keys.first() {
                self.remove(k, opts);
            }
            return;
        }
        let st = self.st.clone();
        // Fast path for batches of pods: prepare graceful deletions in bounded 256-pod slices
        // outside the write lock to avoid large temporary allocations.
        if keys.iter().all(|k| k.starts_with("pods/")) && !opts.dry && !opts.orphan && opts.uid.is_none() && opts.rv.is_none() {
            let now_unix = util::unix();
            for chunk in keys.chunks(256) {
                let snap: Vec<(Arc<str>, Option<(crate::store::O, bool)>)> = {
                    let g = st.lock();
                    chunk.iter().map(|k| {
                        let info = g.get(k).map(|o| {
                            let known = o.node.as_deref().is_some_and(|n| api::has_node(&g, n));
                            (o.clone(), known)
                        });
                        (k.clone(), info)
                    }).collect()
                };
                let prepped: Vec<_> = snap.into_iter().map(|(k, info)| {
                    let Some((o, known)) = info else { return (k, None) };
                    let p = api::prepare_graceful_pod_delete(&o, &k, known, opts, now_unix).map(|(ready, node, cur)| {
                        let pod = Pod::of(&cur);
                        (o, ready, node, pod)
                    });
                    (k, p)
                }).collect();
                let mut applied: Vec<(Arc<str>, u64, Option<Pod>)> = Vec::with_capacity(prepped.len());
                let mut fallback: Vec<(Arc<str>, Value, bool)> = Vec::new();
                st.write_async(|g| {
                    let res = obj::res("pods");
                    for (k, p) in prepped {
                        if let Some(gone) = gone_owner {
                            match check_stored_owners(g, &k, gone) {
                                OwnerState::Leave => continue,
                                OwnerState::StripGone => {
                                    if let Some(mut o) = g.value(&k) {
                                        if let Some(refs) = o["metadata"].get_mut("ownerReferences").and_then(Value::as_array_mut) {
                                            refs.retain(|r| r["uid"] != gone);
                                        }
                                        let (stored, _) = g.put(&k, o);
                                        fallback.push((k, stored.value(), true));
                                    }
                                    continue;
                                }
                                OwnerState::Delete => {}
                            }
                        }
                        if let Some((old, ready, node, pod)) = p {
                            let same = g.get(&k).is_some_and(|now| crate::store::same(now, &old));
                            let node_ok = node.as_deref().is_none_or(|n| api::has_node(g, n));
                            if same && node_ok {
                                let (_, rv) = g.put_ready(&k, ready);
                                applied.push((k, rv, Some(pod)));
                                continue;
                            }
                        }
                        if let Ok(v) = api::delete(g, res, &k, opts) {
                            let still = g.contains(&k);
                            if still {
                                fallback.push((k, v, true));
                            } else {
                                applied.push((k, g.rv, None));
                            }
                        }
                    }
                });
                for (k, rv, pod) in applied {
                    self.mark_ahead(&k, rv);
                    self.observe_pod(&k, pod);
                }
                for (k, v, still) in fallback {
                    self.observe_own(&k, &v, still);
                }
            }
            return;
        }
        for chunk in keys.chunks(256) {
            let mut updated: Vec<(Arc<str>, Value, bool)> = Vec::new();
            let mut gone_pods: Vec<(Arc<str>, u64)> = Vec::new();
            st.write_async(|g| {
                for k in chunk {
                    if let Some(gone) = gone_owner {
                        match check_stored_owners(g, k, gone) {
                            OwnerState::Leave => continue,
                            OwnerState::StripGone => {
                                if let Some(mut o) = g.value(k) {
                                    if let Some(refs) = o["metadata"].get_mut("ownerReferences").and_then(Value::as_array_mut) {
                                        refs.retain(|r| r["uid"] != gone);
                                    }
                                    let (stored, _) = g.put(k, o);
                                    if k.starts_with("pods/") {
                                        updated.push((k.clone(), stored.value(), true));
                                    }
                                }
                                continue;
                            }
                            OwnerState::Delete => {}
                        }
                    }
                    let res = obj::res(resource_of(k));
                    if let Ok(v) = api::delete(g, res, k, opts) {
                        if res.store() == "pods" {
                            let still = g.contains(k);
                            if still {
                                updated.push((k.clone(), v, true));
                            } else {
                                gone_pods.push((k.clone(), g.rv));
                            }
                        }
                    }
                }
            });
            for (k, rv) in gone_pods {
                self.mark_ahead(&k, rv);
                self.observe_pod(&k, None);
            }
            for (k, v, still) in updated {
                self.observe_own(&k, &v, still);
            }
        }
    }

    /// `remove`, saying why the deletion was refused, if it was (gone already is not a refusal).
    fn try_remove(&mut self, k: &str, opts: &DelOpts) -> Option<String> {
        let res = obj::res(resource_of(k));
        let st = self.st.clone();
        let out = st.write_async(|g| api::delete(g, res, k, opts).map(|v| (v, g.contains(k))));
        let refused = match &out {
            Ok((_, still)) => {
                debug!("{k}: deleted{}", if *still { " (gracefully, or waiting on finalizers)" } else { "" });
                None
            }
            // Gone already: nothing to say.
            Err((404, _)) => None,
            Err((code, e)) => {
                debug!("{k}: not deleted ({code}): {}", e["message"]);
                Some(s(&e["message"]).to_string())
            }
        };
        if let Ok((v, still)) = out {
            let ka: Arc<str> = Arc::from(k);
            if res.store() == "pods" {
                self.observe_own(&ka, &v, still);
            }
        }
        refused
    }


    /// The scheduler: each pending pod goes to the least loaded node that can take it.
    fn schedule(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let st = self.st.clone();
        // The pods to place are taken in a moment; they are worked out, and their new
        // text made, without the lock, which only the final writes take again.
        let mut todo = Vec::new();
        while todo.len() < 20_000 && !self.pending.is_empty() {
            // A thousand lookups at a time, the lock let go in between.
            let g = st.lock();
            for _ in 0..1000 {
                let Some(k) = self.pending.pop_front() else { break };
                self.queued.remove(&k);
                if let Some(o) = g.get(&k) {
                    todo.push((k, o.clone()));
                }
            }
        }
        // A pod of a gang brings the other pods of its group waiting for a node: the group is
        // placed whole or not at all.
        if !self.groups.is_empty() {
            self.pull_groups(&mut todo);
        }
        let values = par_map(&todo, |(_, o)| {
            let pod = o.value();
            let p = Pod::of(&pod);
            (pod, p)
        });
        let mut cands = Vec::new();
        for ((k, o), (pod, p)) in todo.into_iter().zip(values) {
            if !s(&pod["spec"]["nodeName"]).is_empty() || !pod["metadata"]["deletionTimestamp"].is_null()
                || matches!(s(&pod["status"]["phase"]), "Succeeded" | "Failed") {
                continue;
            }
            if !matches!(pod["spec"]["schedulerName"].as_str(), None | Some("default-scheduler") | Some("kib")) {
                continue;
            }
            cands.push(Cand { k, o, pod, p });
        }
        // The pods of a group go after the others, group by group (`schedule_groups`).
        let mut grouped = Vec::new();
        if !self.groups.is_empty() && cands.iter().any(|c| c.p.group().is_some()) {
            let (g, rest): (Vec<Cand>, Vec<Cand>) = cands.into_iter().partition(|c| c.p.group().is_some());
            (grouped, cands) = (g, rest);
        }
        // The highest priority first; room a preemption made is kept for its pod.
        cands.sort_by_key(|c| std::cmp::Reverse(c.p.priority));
        let reserved: Vec<(Arc<str>, String, Pod)> = self.nominated.iter().filter_map(|k| Some((k, self.pods.get(k)?))).filter(|(_, p)| p.node.is_none() && !p.deleting && p.phase != Phase::Done)
            .filter_map(|(k, p)| p.nominated().map(|n| (k.clone(), n.to_string(), p.clone()))).collect();
        // A large cluster: the nodes are split between a few threads and each pod goes to one of
        // them, which looks through its nodes from where its last search stopped until it has
        // its share of feasible ones, then takes the least loaded (kube-scheduler's
        // percentageOfNodesToScore, sharded as k8s-1m's scheduler is). Small clusters, and pods
        // a shard had no room for, get every node looked at below.
        let mut placed: Vec<Option<String>> = vec![None; cands.len()];
        if self.nodes.len() >= 512 && !cands.is_empty() {
            let mut names: Vec<&String> = self.nodes.keys().collect();
            names.sort_unstable();
            // Threads only for a round worth them: starting them costs more than a few pods.
            let t = util::threads_for(cands.len(), 256);
            // Each pod looks at kube-scheduler's share of the nodes, whichever thread it is on.
            let want = feasible_to_find(names.len()).max(1);
            let start = self.next_node;
            let nodes = &self.nodes;
            let search = |shard: usize, names: &Vec<&String>, cands: &Vec<Cand>| {
                        // The shard's nodes, found once; by their place there, what the round
                        // has put on each, and whether it suits the constraints of the pods
                        // being placed (0 not looked at yet, 1 it does, 2 it does not: kept
                        // while the pods that follow have the same constraints).
                        let mine: Vec<(usize, &String, &Node)> = (shard..names.len()).step_by(t).map(|ni| (ni, names[ni], &nodes[names[ni]])).collect();
                        let mut extra: Vec<(u64, u64, u64)> = vec![(0, 0, 0); mine.len()];
                        let mut suits: Vec<u8> = vec![0; mine.len()];
                        let mut alike: Option<[&Value; 3]> = None;
                        let mut at = start % mine.len().max(1);
                        let mut out = Vec::new();
                        for (pi, c) in cands.iter().enumerate().skip(shard).step_by(t) {
                            let (cpu, mem) = (c.p.cpu, c.p.mem);
                            let need = Need::of(&c.pod);
                            if alike != Some(constraints(&c.pod)) {
                                alike = Some(constraints(&c.pod));
                                suits.fill(0);
                            }
                            let (mut best, mut found, mut looked) = (None::<(usize, f64)>, 0, 0);
                            while looked < mine.len() && found < want {
                                let i = (at + looked) % mine.len();
                                looked += 1;
                                let (_, name, n) = mine[i];
                                if suits[i] == 0 {
                                    suits[i] = if need.suits(name, n).is_ok() { 1 } else { 2 };
                                }
                                if suits[i] == 1 && need.room(n, cpu, mem, extra[i]).is_ok() {
                                    found += 1;
                                    let sc = score(n, extra[i], cpu, mem);
                                    if best.map_or(true, |(_, b)| sc < b) {
                                        best = Some((i, sc));
                                    }
                                }
                            }
                            at = (at + looked) % mine.len().max(1);
                            if let Some((i, _)) = best {
                                let e = &mut extra[i];
                                *e = (e.0 + 1, e.1 + cpu, e.2 + mem);
                                out.push((pi, mine[i].0));
                            }
                        }
                        out
            };
            let shards: Vec<Vec<(usize, usize)>> = if t == 1 {
                vec![search(0, &names, &cands)]
            } else {
                std::thread::scope(|sc| {
                    let handles: Vec<_> = (0..t).map(|shard| {
                        let (names, cands, search) = (&names, &cands, &search);
                        sc.spawn(move || search(shard, names, cands))
                    }).collect();
                    handles.into_iter().map(|h| h.join().unwrap_or_default()).collect()
                })
            };
            self.next_node = self.next_node.wrapping_add(want);
            for (pi, ni) in shards.into_iter().flatten() {
                placed[pi] = Some(names[ni].clone());
            }
        }
        let mut writes = Vec::new();
        let plans = placed.into_iter().map(|n| n.map_or(Plan::Search, Plan::On));
        self.settle(cands.into_iter().zip(plans).collect(), &reserved, &mut writes);
        // The groups, on what the others left.
        let groups = if grouped.is_empty() { Vec::new() } else { self.schedule_groups(grouped, &reserved) };
        self.commit(writes, false);
        for w in groups {
            self.commit(w, true);
        }
    }

    /// Places each pod as its plan says, the search among every node made here for those
    /// without one, and keeps what it changes in the index at once: the next pods see it.
    fn settle(&mut self, items: Vec<(Cand, Plan)>, reserved: &[(Arc<str>, String, Pod)], writes: &mut Vec<(Arc<str>, crate::store::O, Value)>) {
        // Which nodes suit a pod's constraints, in the order of `self.nodes` (which no placement
        // changes): kept from one pod to the next of the same constraints, so a round of pods
        // alike has each node's labels and taints looked at once, not once per pod.
        let mut suiting: Option<([Value; 3], Vec<Result<(), &'static str>>)> = None;
        let now_str = util::now();
        for (Cand { k, o, pod, p }, plan) in items {
            let (cpu, mem) = (p.cpu, p.mem);
            // Every node, in one pass, for the best choice and, failing that, the reasons.
            let mut why: HashMap<&'static str, usize> = HashMap::new();
            let (node, held) = match plan {
                Plan::On(n) => (Some(n), None),
                Plan::Hold(m) => (None, Some(m)),
                Plan::Search => (None, None),
            };
            let (node, held) = match claims_devices(&pod) {
                Some(m) => (None, Some(format!("0/{} nodes are available: {m}.", self.nodes.len()))),
                None => (node, held),
            };
            let node = node.or_else(|| {
                if held.is_some() {
                    return None;
                }
                let need = Need::of(&pod);
                let prio = p.priority;
                let mut best: Option<(&String, f64)> = None;
                let suits = match &mut suiting {
                    Some((of, suits)) if of.iter().eq(constraints(&pod)) => suits,
                    other => &mut other.insert((constraints(&pod).map(Value::clone), self.nodes.iter().map(|(name, n)| need.suits(name, n)).collect())).1,
                };
                for ((name, n), suit) in self.nodes.iter().zip(suits.iter()) {
                    // What higher (or equal) priority pods nominated here are owed counts as taken.
                    let n = owed(n, name, &k, prio, reserved);
                    let n = &*n;
                    match suit.and_then(|()| need.room(n, cpu, mem, (0, 0, 0))) {
                        Ok(()) => {
                            let sc = score(n, (0, 0, 0), cpu, mem);
                            if best.map_or(true, |(_, b)| sc < b) {
                                best = Some((name, sc));
                            }
                        }
                        Err(e) => *why.entry(e).or_default() += 1,
                    }
                }
                best.map(|(n, _)| n.clone())
            });
            match node {
                Some(node) => {
                    // The nodes that did not fit, when every node was looked at (a large cluster's
                    // shards only find enough feasible ones).
                    debug!("scheduler: {k} to {node}{}", if why.is_empty() { String::new() } else {
                        let mut w: Vec<String> = why.iter().map(|(r, n)| format!("{n} {r}")).collect();
                        w.sort();
                        format!(" (not fit: {})", w.join(", "))
                    });
                    let mut v = pod;
                    api::bound_at(&mut v, &node, &now_str);
                    crate::telemetry::scheduled(util::epoch(s(&v["metadata"]["creationTimestamp"])));
                    // Counted on its node at once, so the next pods of this round see it there;
                    // as the index would read it bound: only its node is new. What else changed
                    // of it since its last event is taken in too, as that event is passed over.
                    let same = self.pods.get(&k).is_some_and(|old| *old == p);
                    let p = Pod { node: Some(node.as_str().into()), ..p };
                    if same {
                        self.account(&p, 1);
                        self.pods.insert(k.clone(), p);
                    } else {
                        self.observe_pod(&k, Some(p));
                    }
                    writes.push((k, o, v));
                }
                None => {
                    let msg = match held {
                        Some(msg) => msg,
                        None => {
                            // Room made by preempting lower priority pods somewhere, for later.
                            self.preempt(&k, &pod, &p);
                            let mut reasons: Vec<String> = why.iter().map(|(r, n)| format!("{n} {r}")).collect();
                            reasons.sort();
                            format!("0/{} nodes are available: {}.", self.nodes.len(), reasons.join(", "))
                        }
                    };
                    debug!("scheduler: {k} unschedulable: {msg}");
                    let mut v = pod;
                    let mut conds: Vec<Value> = v["status"]["conditions"].as_array().cloned().unwrap_or_default();
                    let before = conds.iter().find(|c| c["type"] == "PodScheduled").cloned();
                    if before.as_ref().map_or(true, |c| c["message"] != msg.as_str()) {
                        conds.retain(|c| c["type"] != "PodScheduled");
                        conds.push(json!({"type": "PodScheduled", "status": "False", "reason": "Unschedulable", "message": msg, "lastProbeTime": null, "lastTransitionTime": now_str}));
                        v["status"]["conditions"] = json!(conds);
                        writes.push((k.clone(), o, v));
                    }
                    self.unschedulable.insert(k);
                }
            }
        }
    }

    /// The other pods of the groups of the pods to place, still waiting for a node, joined to
    /// them: a group is looked at with every pod it has.
    fn pull_groups(&mut self, todo: &mut Vec<(Arc<str>, crate::store::O)>) {
        let groups: HashSet<String> = todo.iter().filter_map(|(k, _)| Some(format!("{}/{}", obj::split_key(k).0, self.pods.get(k)?.group()?))).collect();
        if groups.is_empty() {
            return;
        }
        let have: HashSet<Arc<str>> = todo.iter().map(|(k, _)| k.clone()).collect();
        let g = self.st.lock();
        for gk in groups {
            for pk in self.groups.get(gk.as_str()).into_iter().flatten() {
                if have.contains(pk) || !self.pods.get(pk).is_some_and(|p| p.node.is_none() && p.active()) {
                    continue;
                }
                if let Some(o) = g.get(pk) {
                    self.unschedulable.remove(pk);
                    todo.push((pk.clone(), o.clone()));
                }
            }
        }
    }

    /// Gang scheduling (KEP-4671, scheduling.k8s.io/v1alpha3): the pods of a PodGroup whose
    /// policy is `gang` are bound only once minCount of them are, or can all be at once. Each
    /// group is placed on a copy of the nodes it changes, all its pods or none; one that falls
    /// short leaves them waiting, PodScheduled false with why, and is tried again when room or
    /// its pods change. Nothing is held for a group meanwhile, so kube-scheduler's wait at
    /// Permit, and its timeout, have nothing to do here. A PodGroup of the `basic` policy, its
    /// pods placed as any other. One list of writes per group, to be made whole.
    fn schedule_groups(&mut self, cands: Vec<Cand>, reserved: &[(Arc<str>, String, Pod)]) -> Vec<Vec<(Arc<str>, crate::store::O, Value)>> {
        let mut by: std::collections::BTreeMap<String, Vec<Cand>> = std::collections::BTreeMap::new();
        for c in cands {
            let gk = format!("{}/{}", obj::split_key(&c.k).0, c.p.group().unwrap_or(""));
            by.entry(gk).or_default().push(c);
        }
        let mut out = Vec::new();
        for (gk, mut members) in by {
            members.sort_by(|a, b| b.p.priority.cmp(&a.p.priority).then(a.p.created.cmp(&b.p.created)).then(a.k.cmp(&b.k)));
            let (ns, name) = gk.split_once('/').unwrap_or_default();
            let pk = key("podgroups", ns, name);
            let pg = self.st.lock().value(&pk);
            let mut outcome: Option<(bool, String)> = None;
            let plans: Vec<Plan> = match &pg {
                None => {
                    let msg = format!("pod group \"{name}\" does not exist yet");
                    members.iter().map(|_| Plan::Hold(msg.clone())).collect()
                }
                Some(pg) if !pg["spec"]["schedulingPolicy"]["gang"].is_object() => members.iter().map(|_| Plan::Search).collect(),
                Some(pg) => {
                    let min = pg["spec"]["schedulingPolicy"]["gang"]["minCount"].as_u64().unwrap_or(1).max(1) as usize;
                    let bound = self.groups.get(gk.as_str()).into_iter().flatten().filter_map(|k| self.pods.get(k)).filter(|p| p.node.is_some() && p.active()).count();
                    if bound >= min {
                        outcome = Some((true, String::new()));
                        members.iter().map(|_| Plan::Search).collect()
                    } else if bound + members.len() < min {
                        let msg = format!("pod group \"{name}\" waits for its pods: {} of minCount {min} exist", bound + members.len());
                        outcome = Some((false, msg.clone()));
                        members.iter().map(|_| Plan::Hold(msg.clone())).collect()
                    } else {
                        // The group's pods one after the other, each on the nodes as the ones
                        // before it left them.
                        let mut taken: HashMap<String, Node> = HashMap::new();
                        let mut places: Vec<Option<String>> = Vec::new();
                        let mut first_why: Option<HashMap<&'static str, usize>> = None;
                        for c in &members {
                            let need = Need::of(&c.pod);
                            let mut why: HashMap<&'static str, usize> = HashMap::new();
                            let mut best: Option<(&String, f64)> = None;
                            for (nn, n) in &self.nodes {
                                let n = taken.get(nn).unwrap_or(n);
                                let n = owed(n, nn, &c.k, c.p.priority, reserved);
                                match need.why(nn, &n, c.p.cpu, c.p.mem, (0, 0, 0)) {
                                    Ok(()) => {
                                        let sc = score(&n, (0, 0, 0), c.p.cpu, c.p.mem);
                                        if best.map_or(true, |(_, b)| sc < b) {
                                            best = Some((nn, sc));
                                        }
                                    }
                                    Err(e) => *why.entry(e).or_default() += 1,
                                }
                            }
                            match best {
                                Some((nn, _)) => {
                                    let nn = nn.clone();
                                    let n = taken.entry(nn.clone()).or_insert_with(|| self.nodes[&nn].clone());
                                    charge(n, &c.p);
                                    places.push(Some(nn));
                                }
                                None => {
                                    first_why.get_or_insert(why);
                                    places.push(None);
                                }
                            }
                        }
                        let fit = places.iter().flatten().count();
                        if bound + fit >= min {
                            outcome = Some((true, String::new()));
                            places.into_iter().map(|n| n.map_or(Plan::Search, Plan::On)).collect()
                        } else {
                            let mut reasons: Vec<String> = first_why.unwrap_or_default().iter().map(|(r, n)| format!("{n} {r}")).collect();
                            reasons.sort();
                            let msg = format!("0/{} nodes are available: {}. pod group \"{name}\" needs {} more pods placed at once (minCount {min}, {bound} scheduled): {fit} fit.",
                                self.nodes.len(), reasons.join(", "), min - bound);
                            outcome = Some((false, msg.clone()));
                            members.iter().map(|_| Plan::Hold(msg.clone())).collect()
                        }
                    }
                }
            };
            debug!("scheduler: pod group {gk}: {}", match &outcome { Some((true, _)) => "placed", Some((false, m)) => m.as_str(), None => "no gang" });
            // The PodGroup's PodGroupInitiallyScheduled: true once (and for good), or false and why.
            if let (Some(pg), Some((ok, msg))) = (&pg, outcome) {
                let cur = pg["status"]["conditions"].as_array().into_iter().flatten().find(|c| c["type"] == "PodGroupInitiallyScheduled").cloned().unwrap_or(Value::Null);
                let (status, reason, msg) = if ok { ("True", "Scheduled", "the pod group's minCount pods are scheduled".to_string()) } else { ("False", "Unschedulable", msg) };
                if cur["status"] != "True" && (cur["status"] != status || cur["message"] != msg.as_str()) {
                    let since = if cur["status"] == status { cur["lastTransitionTime"].clone() } else { json!(util::now()) };
                    let cond = json!({"type": "PodGroupInitiallyScheduled", "status": status, "reason": reason, "message": msg, "lastTransitionTime": since,
                        "observedGeneration": pg["metadata"]["generation"]});
                    self.st.clone().write_async(move |g| {
                        if let Some(mut o) = g.value(&pk) {
                            let mut conds: Vec<Value> = o["status"]["conditions"].as_array().cloned().unwrap_or_default();
                            if conds.iter().any(|c| c["type"] == "PodGroupInitiallyScheduled" && c["status"] == "True") {
                                return;
                            }
                            conds.retain(|c| c["type"] != "PodGroupInitiallyScheduled");
                            conds.push(cond);
                            o["status"]["conditions"] = json!(conds);
                            g.put(&pk, o);
                        }
                    });
                }
            }
            let mut w = Vec::new();
            self.settle(members.into_iter().zip(plans).collect(), reserved, &mut w);
            out.push(w);
        }
        out
    }

    /// Writes what a round decided, with the scheduler's events; `whole`, all or nothing.
    fn commit(&mut self, writes: Vec<(Arc<str>, crate::store::O, Value)>, whole: bool) {
        if writes.is_empty() {
            return;
        }
        let st = self.st.clone();
        // The Events of a namespace with quotas are counted as they are stored.
        let counted: HashSet<String> = st.lock().list("resourcequotas/").map(|(k, _)| obj::split_key(k).0.to_string()).collect();
        let store_event = |g: &mut crate::store::Inner, k: &str, ev: Result<Result<api::NewEvent, api::Fail>, (String, Value)>| {
            let stored = match ev {
                Ok(e) => e.and_then(|e| api::put_event(g, e)),
                Err((ns, e)) => api::create(g, obj::res("events"), &ns, e).map(drop),
            };
            if let Err((_, e)) = stored {
                debug!("scheduler: {k}: no event: {}", e["message"]);
            }
        };
        let now_str = util::now();
        let now_micro = util::now_micro();
        let readies = par_map_into(writes, |(k, o, v)| {
            // The scheduler's event: Scheduled to its node, or FailedScheduling and why.
            let (ns, name) = (s(&v["metadata"]["namespace"]).to_string(), s(&v["metadata"]["name"]).to_string());
            let pod_uid = s(&v["metadata"]["uid"]).to_string();
            let node = s(&v["spec"]["nodeName"]).to_string();
            let (warning, reason, message) = if node.is_empty() {
                let why = v["status"]["conditions"].as_array().into_iter().flatten().find(|c| c["type"] == "PodScheduled").map(|c| s(&c["message"]).to_string()).unwrap_or_default();
                (true, "FailedScheduling", why)
            } else {
                (false, "Scheduled", format!("Successfully assigned {ns}/{name} to {node}"))
            };
            let ev = if counted.contains(&ns) {
                let e = json!({"metadata": {"name": format!("{name}.{}", util::hex(&util::random(8)))},
                    "involvedObject": {"kind": "Pod", "namespace": ns, "name": name, "uid": pod_uid, "apiVersion": "v1"},
                    "reason": reason, "message": message, "type": if warning { "Warning" } else { "Normal" }, "eventTime": now_micro,
                    "action": if warning { "Scheduling" } else { "Binding" }, "reportingComponent": "default-scheduler", "reportingInstance": "default-scheduler-kib",
                    "source": {"component": "default-scheduler"}, "count": 1, "firstTimestamp": now_str, "lastTimestamp": now_str});
                Err((ns, e))
            } else {
                Ok(Ok(api::new_scheduler_event(&ns, &name, &pod_uid, warning, reason, &message, &now_str, &now_micro)))
            };
            let r = crate::store::ready(&k, v);
            (k, o, r, ev)
        });
        if whole {
            // A group's pods: all bound, or none (one changed meanwhile). Those not written
            // are taken back into the index as the store has them, waiting again.
            let mut g = st.write_lock();
            let all = readies.iter().all(|(k, o, _, _)| g.get(k).is_some_and(|now| crate::store::same(now, o)));
            let mut back = Vec::new();
            for (k, o, r, ev) in readies {
                if all {
                    let (now, rv) = g.put_ready(&k, r);
                    if now.node.is_some() {
                        self.mark_ahead(&k, rv);
                    }
                    store_event(&mut g, &k, ev);
                } else if let Some(v) = g.value(&k) {
                    back.push((k, v));
                } else {
                    drop(o);
                }
            }
            g.kick(&st);
            drop(g);
            if !all {
                debug!("scheduler: a pod of a group changed meanwhile: the group waits for its next round");
            }
            for (k, v) in back {
                self.unschedulable.remove(&k);
                self.observe_own(&k, &v, true);
            }
            return;
        }
        // In slices: the lock held for a whole round of thousands of writes would stall
        // every request meanwhile.
        let mut readies = readies.into_iter().peekable();
        while readies.peek().is_some() {
            let mut g = st.write_lock();
            for (k, o, r, ev) in readies.by_ref().take(256) {
                // A pod that changed meanwhile is left alone: its change comes back as an
                // event, which queues it again if it still needs a node. (Later than what
                // `ahead` has of it, as it came after: it is taken in.)
                if g.get(&k).map_or(false, |now| crate::store::same(now, &o)) {
                    let (now, rv) = g.put_ready(&k, r);
                    if now.node.is_some() {
                        self.mark_ahead(&k, rv);
                    }
                    store_event(&mut g, &k, ev);
                } else {
                    trace!("scheduler: {k} changed meanwhile: left to its next event");
                }
            }
            g.kick(&st);
        }
    }

    #[cfg(test)]
    fn reconcile(&mut self) {
        self.reconcile_inner(false);
    }

    fn reconcile_live(&mut self) {
        self.reconcile_inner(true);
    }

    fn reconcile_inner(&mut self, pace_big_svcs: bool) {
        // First: a template given a new hash is rolled out by its controller in this round.
        let cfg: Vec<String> = self.dirty_cfg.drain().collect();
        for k in cfg {
            self.config_hash(&k);
        }
        let rs: Vec<String> = self.dirty_rs.drain().collect();
        for k in rs {
            match resource_of(&k) {
                "jobs" => self.job(&k),
                "cronjobs" => self.cronjob(&k),
                "daemonsets" => self.daemonset(&k),
                "statefulsets" => self.statefulset(&k),
                "resourcequotas" => self.quota(&k),
                "poddisruptionbudgets" => self.pdb(&k),
                _ => self.replicaset(&k),
            }
        }
        let ds: Vec<String> = self.dirty_deploy.drain().collect();
        for k in ds {
            self.deployment(&k);
        }
        if pace_big_svcs && !self.svc_deferred.is_empty() {
            let now = Instant::now();
            let due: Vec<String> = self.svc_deferred.iter().filter(|(_, &at)| at <= now).map(|(k, _)| k.clone()).collect();
            for k in due {
                self.svc_deferred.remove(&k);
                self.dirty_svc.insert(k);
            }
        }
        let svcs: Vec<String> = self.dirty_svc.drain().collect();
        for k in svcs {
            if pace_big_svcs {
                const BIG_SVC_PODS: usize = 256;
                const BIG_SVC_COALESCE: Duration = Duration::from_millis(50);
                let big = self.service(&k).is_some_and(|s| s.pods.len() >= BIG_SVC_PODS);
                if big {
                    if let Some(&last) = self.svc_pub.get(&k) {
                        if last.elapsed() < BIG_SVC_COALESCE {
                            self.svc_deferred.entry(k).or_insert(last + BIG_SVC_COALESCE);
                            continue;
                        }
                    }
                    self.endpoints(&k);
                    self.svc_pub.insert(k, Instant::now());
                    continue;
                }
                self.svc_pub.remove(&k);
                self.svc_deferred.remove(&k);
            }
            self.endpoints(&k);
        }
        let ns: Vec<String> = self.dirty_ns.drain().collect();
        for n in ns {
            self.namespace(&n);
        }
    }

    fn owned_pods(&self, uid: &str) -> Vec<(Arc<str>, &Pod)> {
        self.deps.get(uid).into_iter().flatten().filter_map(|k| self.pods.get(k).filter(|p| p.owner() == Some(uid)).map(|p| (k.clone(), p))).collect()
    }

    /// The pods of the ReplicaSet of that uid, counted in one pass: it is looked at again at each
    /// round that one of its pods changes in, and may have thousands.
    fn count_owned(&self, uid: &str, selector: &[Req], min_ready: i64) -> Owned {
        let now = util::unix();
        let mut n = Owned::default();
        // Pods of one template have the same labels: they are matched once, not for each pod.
        let mut matched: Option<&str> = None;
        for p in self.deps.get(uid).into_iter().flatten().filter_map(|k| self.pods.get(k)).filter(|p| p.owner() == Some(uid)) {
            if matched != Some(&p.labels) {
                if selects(selector, &p.labels) {
                    matched = Some(&p.labels);
                } else {
                    n.strays = true;
                }
            }
            if p.active() {
                n.active += 1;
                n.ready += p.ready as usize;
                n.available += (p.ready && now - p.ready_at >= min_ready) as usize;
            }
        }
        n
    }

    /// Pods of the namespace that match the selector and have no controller become this one's;
    /// pods it owns that no longer match are let go (the ownerReference removed).
    fn adopt_and_release(&mut self, ns: &str, name: &str, uid: &str, api_version: &str, kind: &str, selector: &[obj::Req]) {
        // Only the namespace's pods without a controller and this one's own are looked at, not
        // every pod of the namespace for each of its controllers.
        let mut changes: Vec<(Arc<str>, bool)> = Vec::new();
        for pk in self.loose.get(ns).into_iter().flatten() {
            if self.pods.get(pk).is_some_and(|p| p.owner().is_none() && p.active() && selects(selector, &p.labels)) {
                changes.push((pk.clone(), true));
            }
        }
        for pk in self.deps.get(uid).into_iter().flatten().filter(|pk| obj::split_key(pk).0 == ns) {
            if self.pods.get(pk).is_some_and(|p| p.owner() == Some(uid) && !selects(selector, &p.labels)) {
                changes.push((pk.clone(), false));
            }
        }
        if changes.is_empty() {
            return;
        }
        let st = self.st.clone();
        let updated: Vec<(Arc<str>, Value)> = st.write_async(|g| {
            changes.iter().filter_map(|(pk, adopt)| {
                let mut v = g.value(pk)?;
                let mut refs: Vec<Value> = v["metadata"]["ownerReferences"].as_array().cloned().unwrap_or_default();
                if *adopt {
                    if refs.iter().any(|r| r["controller"] == true) {
                        return None;
                    }
                    refs.push(json!({"apiVersion": api_version, "kind": kind, "name": name, "uid": uid, "controller": true, "blockOwnerDeletion": true}));
                } else {
                    refs.retain(|r| r["uid"] != uid);
                }
                v["metadata"]["ownerReferences"] = json!(refs);
                if refs.is_empty() {
                    v["metadata"].as_object_mut().map(|m| m.remove("ownerReferences"));
                }
                let (o, _) = g.put(pk, v);
                Some((pk.clone(), o.value()))
            }).collect()
        });
        for (pk, v) in updated {
            self.observe_own(&pk, &v, true);
        }
    }

    /// ReplicaSets: as many active pods as replicas, and the counts in the status.
    fn replicaset(&mut self, k: &str) {
        let Some(rs) = self.st.lock().value(k) else { return };
        if !rs["metadata"]["deletionTimestamp"].is_null() {
            return;
        }
        let (ns, name) = obj::split_key(k);
        let (ns, name) = (ns.to_string(), name.to_string());
        let uid = s(&rs["metadata"]["uid"]).to_string();
        let rc = k.starts_with("replicationcontrollers/");
        let (api_version, kind) = if rc { ("v1", "ReplicationController") } else { ("apps/v1", "ReplicaSet") };
        // A ReplicationController's selector is a plain map, defaulting to its template's labels.
        let selector = if rc {
            let sel = if rs["spec"]["selector"].is_object() { rs["spec"]["selector"].clone() } else { rs["spec"]["template"]["metadata"]["labels"].clone() };
            obj::selector_reqs(&json!({"matchLabels": sel})).unwrap_or_default()
        } else {
            obj::selector_reqs(&rs["spec"]["selector"]).unwrap_or_default()
        };
        // Available: ready for minReadySeconds; those not yet are looked at again soon.
        let min_ready = rs["spec"]["minReadySeconds"].as_i64().unwrap_or(0);
        let mut owned = self.count_owned(&uid, &selector, min_ready);
        if !selector.is_empty() && (owned.strays || self.loose.contains_key(&ns)) {
            self.adopt_and_release(&ns, &name, &uid, api_version, kind, &selector);
            owned = self.count_owned(&uid, &selector, min_ready);
        }
        let want = rs["spec"]["replicas"].as_i64().unwrap_or(1).max(0) as usize;
        let mut create_error: Option<String> = None;
        if owned.active < want {
            let n = (want - owned.active).min(2_000);
            let t = &rs["spec"]["template"];
            let st = self.st.clone();
            let mut made = 0;
            // Prepare pods outside the write lock in bounded 256-pod slices when no quotas or pod
            // security policies apply, avoiding large temporary peaks and cross-thread allocations.
            let gen_prefix = format!("{name}-");
            let owner_ref = json!([{"apiVersion": api_version, "kind": kind, "name": name, "uid": uid, "controller": true, "blockOwnerDeletion": true}]);
            let template_pod = || json!({"metadata": {"generateName": gen_prefix, "labels": t["metadata"]["labels"], "annotations": t["metadata"]["annotations"],
                "ownerReferences": owner_ref}, "spec": t["spec"]});
            for from in (0..n).step_by(256) {
                let count = (n - from).min(256);
                let batch: Vec<Value> = (0..count).map(|_| template_pod()).collect();
                match api::prepare_controller_pods(&st, &ns, batch, Pod::of) {
                    Some(Ok(prepared)) => {
                        let mut stored: Vec<(Arc<str>, u64, Pod)> = Vec::with_capacity(prepared.len());
                        st.write_async(|g| {
                            for (pk, ready, pod) in prepared {
                                match api::put_prepared_pod(g, &ns, &pk, ready) {
                                    Ok((_, rv)) => stored.push((Arc::from(pk.as_str()), rv, pod)),
                                    Err((409, _)) => {} // random suffix collision: next pass creates the rest
                                    Err((_, e)) => {
                                        create_error = Some(s(&e["message"]).to_string());
                                        break;
                                    }
                                }
                            }
                        });
                        made += stored.len();
                        for (ka, rv, pod) in stored {
                            self.mark_ahead(&ka, rv);
                            self.observe_pod(&ka, Some(pod));
                        }
                    }
                    Some(Err((_, e))) => {
                        create_error = Some(s(&e["message"]).to_string());
                    }
                    None => {
                        let slice: Vec<crate::store::O> = st.write_async(|g| {
                            (0..count).map_while(|_| {
                                match api::create(g, obj::res("pods"), &ns, template_pod()) {
                                    Ok(o) => Some(o),
                                    Err((_, e)) => {
                                        create_error = Some(s(&e["message"]).to_string());
                                        None
                                    }
                                }
                            }).collect()
                        });
                        made += slice.len();
                        for v in par_map(&slice, |o| o.value()) {
                            self.observe_own(&Arc::from(obj::key_of(obj::res("pods"), &v)), &v, true);
                        }
                    }
                }
                if create_error.is_some() {
                    break;
                }
            }
            debug!("{kind} {ns}/{name}: {made} pods created, {want} wanted");
            let short = made < n || owned.active + made < want;
            owned = self.count_owned(&uid, &selector, min_ready);
            if let Some(why) = &create_error {
                self.refused(k, &rs, kind, api_version, why);
            } else if short {
                self.dirty_rs.insert(k.to_string()); // more to make than one pass makes
            }
        } else if owned.active > want {
            let mut active: Vec<(Arc<str>, bool, bool, i64)> = self.owned_pods(&uid).into_iter().filter(|(_, p)| p.active())
                .map(|(k, p)| (k, p.node.is_some(), p.ready, p.created)).collect();
            // Unscheduled first, then not ready, then the newest.
            active.sort_by_key(|(_, bound, ready, created)| (*bound, *ready, -created));
            let extra: Vec<Arc<str>> = active.iter().take(active.len() - want).map(|(k, ..)| k.clone()).collect();
            debug!("{kind} {ns}/{name}: {} pods deleted, {} wanted", extra.len(), want);
            self.remove_batch(&extra, &DelOpts::default(), None);
            owned = self.count_owned(&uid, &selector, min_ready);
        }
        let Owned { active: replicas, ready, available, .. } = owned;
        if available < ready {
            self.recheck.insert(k.to_string());
        }
        let mut status = json!({"replicas": replicas, "fullyLabeledReplicas": replicas, "readyReplicas": ready, "availableReplicas": available,
            "observedGeneration": rs["metadata"]["generation"]});
        if ready == 0 {
            status.as_object_mut().map(|m| m.remove("readyReplicas"));
        }
        if available == 0 {
            status.as_object_mut().map(|m| m.remove("availableReplicas"));
        }
        // A pod it could not make (a quota, say): ReplicaFailure, until it has them all again.
        let old_failure = rs["status"]["conditions"].as_array().and_then(|c| c.iter().find(|c| c["type"] == "ReplicaFailure").cloned());
        match (&create_error, old_failure) {
            (Some(msg), old) => {
                let since = old.as_ref().map_or(json!(util::now()), |c| c["lastTransitionTime"].clone());
                // The first refusal's message stays while it lasts: each try names a new pod, and
                // a status changed at every try would have it tried again at once, in a loop.
                let message = old.as_ref().map_or(json!(msg), |c| c["message"].clone());
                status["conditions"] = json!([{"type": "ReplicaFailure", "status": "True", "reason": "FailedCreate", "message": message, "lastTransitionTime": since}]);
            }
            (None, Some(old)) if replicas < want => status["conditions"] = json!([old]),
            _ => {}
        }
        if rs["status"] != status {
            debug!("{kind} {ns}/{name}: {replicas} replicas, {ready} ready, {available} available, {want} wanted");
            let st = self.st.clone();
            let k = k.to_string();
            st.write_async(|g| {
                if let Some(mut cur) = g.value(&k) {
                    cur["status"] = status;
                    g.put(&k, cur);
                }
            });
        }
    }

    /// Deployments: one ReplicaSet per template, rolled from the old to the new within maxSurge and maxUnavailable.
    fn deployment(&mut self, k: &str) {
        let (d, mut rss, orphans) = {
            let g = self.st.lock();
            let Some(d) = g.value(k) else { return };
            let uid = s(&d["metadata"]["uid"]).to_string();
            let ns = s(&d["metadata"]["namespace"]).to_string();
            let sel = obj::selector_reqs(&d["spec"]["selector"]).unwrap_or_default();
            // Of the namespace's ReplicaSets, only those that may be its own (their text names
            // its uid) or ones to adopt (their labels, read once per object, match its selector)
            // are read whole: not every ReplicaSet of the namespace for each of its Deployments.
            let plain = uid.bytes().all(|b| b >= 0x20 && b != b'"' && b != b'\\');
            let has_controller = |r: &Value| r["metadata"]["ownerReferences"].as_array().into_iter().flatten().any(|o| o["controller"] == true);
            let (mut rss, mut orphans): (Vec<Value>, Vec<String>) = (Vec::new(), Vec::new());
            for (rk, o) in g.list(&format!("replicasets/{ns}/")) {
                let named = !plain || o.raw.contains(uid.as_str());
                // Labels that could not be read as a map of strings say nothing: read whole.
                let adoptable = !sel.is_empty() && (!o.has_labels() || obj::req_matches(&sel, |k| o.label(k)));
                if !named && !adoptable {
                    continue;
                }
                let r = o.value();
                // ReplicaSets its selector matches that no controller owns: adopted, as the
                // deployment controller does.
                if !sel.is_empty() && !has_controller(&r) && r["metadata"]["deletionTimestamp"].is_null()
                    && obj::req_matches(&sel, |l| r["metadata"]["labels"][l].as_str().map(String::from)) {
                    orphans.push(rk.to_string());
                }
                if owner_uids(&r).contains(&uid) {
                    rss.push(r);
                }
            }
            (d, rss, orphans)
        };
        if !orphans.is_empty() && d["metadata"]["deletionTimestamp"].is_null() {
            let (name, uid) = (s(&d["metadata"]["name"]).to_string(), s(&d["metadata"]["uid"]).to_string());
            let st = self.st.clone();
            let adopted: Vec<Value> = st.write_async(|g| {
                orphans.iter().filter_map(|rk| {
                    let mut r = g.value(rk)?;
                    if !r["metadata"]["ownerReferences"].is_array() {
                        r["metadata"]["ownerReferences"] = json!([]);
                    }
                    r["metadata"]["ownerReferences"].as_array_mut()?.push(json!({"apiVersion": "apps/v1", "kind": "Deployment", "name": name, "uid": uid, "controller": true, "blockOwnerDeletion": true}));
                    Some(g.put(rk, r).0.value())
                }).collect()
            });
            rss.extend(adopted);
        }
        if !d["metadata"]["deletionTimestamp"].is_null() {
            return;
        }
        let (ns, name) = (s(&d["metadata"]["namespace"]).to_string(), s(&d["metadata"]["name"]).to_string());
        let uid = s(&d["metadata"]["uid"]).to_string();
        let desired = d["spec"]["replicas"].as_i64().unwrap_or(1).max(0);
        let template = d["spec"]["template"].clone();
        let hash = template_hash(&template);
        let rev = |r: &Value| r["metadata"]["annotations"]["deployment.kubernetes.io/revision"].as_str().and_then(|x| x.parse::<i64>().ok()).unwrap_or(0);
        let max_rev = rss.iter().map(rev).max().unwrap_or(0);
        let rolling = d["spec"]["strategy"]["type"] != "Recreate";
        let ru = &d["spec"]["strategy"]["rollingUpdate"];
        let surge = if rolling { obj::int_or_percent(ru.get("maxSurge").unwrap_or(&json!("25%")), desired, true) } else { 0 };
        let mut unavail = if rolling { obj::int_or_percent(ru.get("maxUnavailable").unwrap_or(&json!("25%")), desired, false) } else { desired };
        if surge == 0 && unavail == 0 {
            unavail = 1;
        }
        let spec_r = |r: &Value| r["spec"]["replicas"].as_i64().unwrap_or(0);
        let stat = |r: &Value, f: &str| r["status"][f].as_i64().unwrap_or(0);
        let new = rss.iter().find(|r| r["metadata"]["labels"]["pod-template-hash"] == hash.as_str()).cloned();
        let old: Vec<&Value> = rss.iter().filter(|r| r["metadata"]["labels"]["pod-template-hash"] != hash.as_str()).collect();
        let paused = d["spec"]["paused"] == true;
        let mut writes: Vec<(String, i64)> = Vec::new();
        let st = self.st.clone();
        match &new {
            None if !paused => {
                let old_total: i64 = old.iter().map(|r| spec_r(r)).sum();
                let initial = if old.is_empty() { desired } else if rolling { (desired + surge - old_total).clamp(0, desired) } else if old_total == 0 && old.iter().all(|r| stat(r, "replicas") == 0) { desired } else { 0 };
                let mut labels = template["metadata"]["labels"].clone();
                labels["pod-template-hash"] = json!(hash);
                let mut t = template.clone();
                t["metadata"]["labels"] = labels.clone();
                let mut sel = d["spec"]["selector"].clone();
                if !sel["matchLabels"].is_object() {
                    sel["matchLabels"] = json!({});
                }
                sel["matchLabels"]["pod-template-hash"] = json!(hash);
                let rs = json!({"metadata": {"name": format!("{name}-{hash}"), "labels": labels,
                    "annotations": {"deployment.kubernetes.io/revision": (max_rev + 1).to_string(), "deployment.kubernetes.io/desired-replicas": desired.to_string(),
                        "deployment.kubernetes.io/max-replicas": (desired + surge).to_string()},
                    "ownerReferences": [{"apiVersion": "apps/v1", "kind": "Deployment", "name": name, "uid": uid, "controller": true, "blockOwnerDeletion": true}]},
                    "spec": {"replicas": initial, "minReadySeconds": d["spec"]["minReadySeconds"].as_i64().unwrap_or(0), "selector": sel, "template": t}});
                let made = st.write_async(|g| api::create(g, obj::res("replicasets"), &ns, rs));
                match made {
                    Ok(_) => info!("deployment {ns}/{name}: replicaset {name}-{hash} for revision {}, {initial} of {desired} replicas", max_rev + 1),
                    Err((_, e)) => warn!("deployment {ns}/{name}: {}", e["message"]),
                }
                self.dirty_deploy.insert(k.to_string());
                return;
            }
            None => {}
            // A new size while more than one ReplicaSet runs: the difference spread over them
            // by their share of the size they were made for (max-replicas), as kube does.
            Some(n) if !paused && rolling && rss.iter().filter(|r| spec_r(r) > 0).count() > 1
                && n["metadata"]["annotations"]["deployment.kubernetes.io/desired-replicas"].as_str().and_then(|v| v.parse::<i64>().ok()).map_or(false, |v| v != desired) => {
                let active: Vec<&Value> = rss.iter().filter(|r| spec_r(r) > 0).collect();
                let total: i64 = active.iter().map(|r| spec_r(r)).sum();
                let allowed = desired + surge;
                let to_add = allowed - total;
                let mut shares: Vec<(String, i64, i64)> = active.iter().map(|r| {
                    let max = r["metadata"]["annotations"]["deployment.kubernetes.io/max-replicas"].as_str().and_then(|v| v.parse::<i64>().ok()).filter(|m| *m > 0).unwrap_or(total);
                    let size = spec_r(r);
                    let target = ((size * allowed) as f64 / max as f64).round() as i64;
                    let frac = if to_add > 0 { (target - size).clamp(0, to_add) } else { (target - size).clamp(to_add, 0) };
                    (key("replicasets", &ns, s(&r["metadata"]["name"])), size, frac)
                }).collect();
                // What rounding left goes to the largest, newest first.
                let given: i64 = shares.iter().map(|x| x.2).sum();
                if let Some(big) = shares.iter_mut().max_by_key(|x| x.1) {
                    big.2 += to_add - given;
                }
                for (rk, size, frac) in shares {
                    writes.push((rk, (size + frac).max(0)));
                }
            }
            Some(n) if !paused => {
                let nk = key("replicasets", &ns, s(&n["metadata"]["name"]));
                let mut new_r = spec_r(n);
                if old.is_empty() {
                    new_r = desired;
                } else if !rolling {
                    for r in &old {
                        if spec_r(r) != 0 {
                            writes.push((key("replicasets", &ns, s(&r["metadata"]["name"])), 0));
                        }
                    }
                    if old.iter().all(|r| stat(r, "replicas") == 0) {
                        new_r = desired;
                    }
                } else {
                    let total: i64 = rss.iter().map(|r| spec_r(r)).sum();
                    if new_r < desired {
                        let room = desired + surge - total;
                        if room > 0 {
                            new_r = (new_r + room).min(desired);
                        }
                    } else if new_r > desired {
                        new_r = desired;
                    }
                    // Old pods that are not available can go at once; the rest only as far as availability allows.
                    // A status not yet caught up with a scale-down still counts the pods going:
                    // a ReplicaSet is available for at most what its spec asks.
                    let avail: i64 = rss.iter().map(|r| stat(r, "availableReplicas").min(spec_r(r))).sum();
                    let new_unavail = (spec_r(n) - stat(n, "availableReplicas")).max(0);
                    let mut budget = (avail - (desired - unavail)).max(0);
                    let mut olds: Vec<&&Value> = old.iter().collect();
                    olds.sort_by_key(|r| rev(r));
                    let mut left = (total - (desired - unavail) - new_unavail).max(0);
                    for r in &olds {
                        let cur = spec_r(r);
                        let unhealthy = (cur - stat(r, "availableReplicas")).max(0).min(left);
                        left -= unhealthy;
                        let mut target = cur - unhealthy;
                        let cut = target.min(budget);
                        target -= cut;
                        budget -= cut;
                        if target != cur {
                            writes.push((key("replicasets", &ns, s(&r["metadata"]["name"])), target));
                        }
                    }
                }
                if new_r != spec_r(n) {
                    writes.push((nk, new_r));
                }
            }
            Some(_) => {}
        }
        let annotations = json!({"deployment.kubernetes.io/desired-replicas": desired.to_string(), "deployment.kubernetes.io/max-replicas": (desired + surge).to_string()});
        if !writes.is_empty() {
            info!("deployment {ns}/{name}: {}", writes.iter().map(|(rk, n)| format!("{} to {n}", obj::split_key(rk).1)).collect::<Vec<_>>().join(", "));
            st.write_async(|g| {
                for (rk, n) in &writes {
                    if let Some(mut r) = g.value(rk) {
                        r["spec"]["replicas"] = json!(n);
                        obj::merge(&mut r["metadata"]["annotations"], &annotations, false);
                        let gen = r["metadata"]["generation"].as_i64().unwrap_or(1) + 1;
                        r["metadata"]["generation"] = json!(gen);
                        g.put(rk, r);
                    }
                }
            });
        }
        // Old ReplicaSets beyond the history limit go, the oldest first.
        let limit = d["spec"]["revisionHistoryLimit"].as_i64().unwrap_or(10).max(0) as usize;
        let mut idle: Vec<&&Value> = old.iter().filter(|r| spec_r(r) == 0 && stat(r, "replicas") == 0).collect();
        if idle.len() > limit {
            idle.sort_by_key(|r| rev(r));
            let doomed: Vec<String> = idle.iter().take(idle.len() - limit).map(|r| key("replicasets", &ns, s(&r["metadata"]["name"]))).collect();
            debug!("deployment {ns}/{name}: {} old replicasets past the history limit of {limit} deleted", doomed.len());
            for rk in doomed {
                self.remove(&rk, &DelOpts::default());
            }
        }
        let sum = |f: &str| rss.iter().map(|r| stat(r, f)).sum::<i64>();
        let updated = new.as_ref().map_or(0, |n| stat(n, "replicas"));
        let (replicas, ready, available) = (sum("replicas"), sum("readyReplicas"), sum("availableReplicas"));
        let complete = new.is_some() && updated == desired && replicas == desired && available >= desired;
        let available_ok = available >= desired - unavail;
        let mut status = json!({"observedGeneration": d["metadata"]["generation"], "replicas": replicas, "updatedReplicas": updated,
            "readyReplicas": ready, "availableReplicas": available, "unavailableReplicas": (replicas - available).max(0),
            "conditions": [
                {"type": "Available", "status": if available_ok { "True" } else { "False" },
                 "reason": if available_ok { "MinimumReplicasAvailable" } else { "MinimumReplicasUnavailable" },
                 "message": if available_ok { "Deployment has minimum availability." } else { "Deployment does not have minimum availability." }},
                {"type": "Progressing", "status": "True", "reason": if complete { "NewReplicaSetAvailable" } else { "ReplicaSetUpdated" },
                 "message": match &new { Some(n) => format!("ReplicaSet \"{}\" {}.", s(&n["metadata"]["name"]), if complete { "has successfully progressed" } else { "is progressing" }), None => "Waiting for a new ReplicaSet.".into() }}
            ]});
        for f in ["readyReplicas", "availableReplicas", "unavailableReplicas", "updatedReplicas", "replicas"] {
            if status[f] == 0 {
                status.as_object_mut().map(|m| m.remove(f));
            }
        }
        // Times stay as they were unless the condition changed, so an idle deployment is not rewritten.
        let now = util::now();
        let conds_old = d["status"]["conditions"].as_array().cloned().unwrap_or_default();
        for c in status["conditions"].as_array_mut().into_iter().flatten() {
            let prev = conds_old.iter().find(|p| p["type"] == c["type"]);
            let same = prev.map_or(false, |p| p["status"] == c["status"] && p["reason"] == c["reason"]);
            let t = |f: &str| prev.filter(|_| same).map(|p| p[f].clone()).unwrap_or(json!(now));
            c["lastUpdateTime"] = t("lastUpdateTime");
            c["lastTransitionTime"] = t("lastTransitionTime");
        }
        let revision = new.as_ref().map(|n| n["metadata"]["annotations"]["deployment.kubernetes.io/revision"].clone()).unwrap_or(Value::Null);
        if d["status"] != status || (!revision.is_null() && d["metadata"]["annotations"]["deployment.kubernetes.io/revision"] != revision) {
            if complete && d["status"]["conditions"].as_array().into_iter().flatten().all(|c| c["reason"] != "NewReplicaSetAvailable") {
                info!("deployment {ns}/{name}: rolled out, {available} of {desired} available");
            }
            debug!("deployment {ns}/{name}: {replicas} replicas, {updated} updated, {ready} ready, {available} available, {desired} wanted");
            let k = k.to_string();
            st.write_async(|g| {
                if let Some(mut cur) = g.value(&k) {
                    cur["status"] = status;
                    if !revision.is_null() {
                        cur["metadata"]["annotations"]["deployment.kubernetes.io/revision"] = revision;
                    }
                    g.put(&k, cur);
                }
            });
        }
    }

    /// Endpoints: the addresses of the pods a Service selects, ready or not.
    fn endpoints(&mut self, k: &str) {
        let (ns, name) = obj::split_key(k);
        let ek = key("endpoints", ns, name);
        let st = self.st.clone();
        let Some(svc) = self.service(k) else {
            st.write_async(|g| {
                if g.value(&ek).map_or(false, |e| e["metadata"]["labels"]["endpoints.kubernetes.io/managed-by"] == "kib") {
                    g.del(&ek);
                }
            });
            return;
        };
        if svc.selector.is_empty() {
            self.mirror(k);
            return;
        }
        let Some(sv) = st.lock().value(k) else { return };
        struct SvcPort<'a> {
            name: Option<&'a str>,
            proto: &'a str,
            fixed: Option<u64>,
            target_name: Option<&'a str>,
        }
        let svc_ports: Vec<SvcPort> = sv["spec"]["ports"].as_array().into_iter().flatten().map(|sp| {
            let proto = sp["protocol"].as_str().unwrap_or("TCP");
            let (fixed, target_name) = match &sp["targetPort"] {
                Value::Number(n) => (n.as_u64(), None),
                Value::String(t) => match t.parse::<u64>() {
                    Ok(n) => (Some(n), None),
                    Err(_) => (None, Some(t.as_str())),
                },
                _ => (sp["port"].as_u64(), None),
            };
            SvcPort { name: sp["name"].as_str(), proto, fixed, target_name }
        }).collect();
        let publish_all = sv["spec"]["publishNotReadyAddresses"] == true;
        // Pods grouped by the ports they give the service: a named target port is looked up
        // in each pod's own declared ports, which may differ between pods.
        type Port<'a> = (Option<&'a str>, u64, &'a str);
        #[derive(Default)]
        struct GroupBuf {
            ready: String,
            not_ready: String,
            eps: String,
        }
        let mut groups: std::collections::BTreeMap<Vec<Port>, GroupBuf> = std::collections::BTreeMap::new();
        // By address, and by name on the same one (its node's): the order they are listed in.
        let mut pods: Vec<(&str, &Arc<str>, &Pod)> = svc.pods.iter().filter_map(|pk| Some((pk, self.pods.get(pk)?)))
            .filter(|(_, p)| p.phase != Phase::Done && selects(&svc.selector, &p.labels)).filter_map(|(pk, p)| Some((p.ip.as_deref()?, pk, p))).collect();
        pods.sort_unstable_by_key(|(ip, pk, _)| (*ip, *pk));
        let mut cur_ports: Vec<Port> = Vec::with_capacity(svc_ports.len());
        let mut single_key: Option<Vec<Port>> = None;
        let mut single_buf = GroupBuf::default();
        let mut multi = false;
        let est = pods.len();
        if est > 16 {
            single_buf.ready.reserve(est * 128);
            single_buf.eps.reserve(est * 192);
        }
        for (ip, pk, p) in pods {
            cur_ports.clear();
            for sp in &svc_ports {
                let target = match (sp.fixed, sp.target_name) {
                    (Some(n), _) => Some(n),
                    (None, Some(t)) => p.ports().iter().find(|(n, _, pr)| &**n == t && &**pr == sp.proto).map(|(_, port, _)| *port as u64),
                    (None, None) => None,
                };
                if let Some(target) = target {
                    cur_ports.push((sp.name, target, sp.proto));
                }
            }
            if cur_ports.is_empty() && !svc_ports.is_empty() {
                continue;
            }
            let g: &mut GroupBuf = if !multi {
                match &single_key {
                    None => {
                        single_key = Some(cur_ports.clone());
                        &mut single_buf
                    }
                    Some(k) if *k == cur_ports => &mut single_buf,
                    Some(_) => {
                        multi = true;
                        let first = single_key.take().unwrap();
                        groups.insert(first, std::mem::take(&mut single_buf));
                        groups.entry(cur_ports.clone()).or_default()
                    }
                }
            } else if let Some(existing) = groups.get_mut(&cur_ports) {
                existing
            } else {
                groups.entry(cur_ports.clone()).or_default()
            };
            let (pns, pname) = obj::split_key(pk);
            // publishNotReadyAddresses: every pod an address, ready or not (StatefulSets' peers).
            let ready = (p.ready || publish_all) && !p.deleting;
            let serving = p.ready || publish_all;
            let host = match (p.hostname(), p.subdomain()) {
                (Some(h), Some(d)) if d == name => Some(h),
                _ => None,
            };
            if !g.eps.is_empty() {
                g.eps.push(',');
            }
            g.eps.push_str("{\"addresses\":[");
            push_json_str(&mut g.eps, ip);
            g.eps.push_str("],\"conditions\":{\"ready\":");
            g.eps.push_str(if ready { "true" } else { "false" });
            g.eps.push_str(",\"serving\":");
            g.eps.push_str(if serving { "true" } else { "false" });
            g.eps.push_str(",\"terminating\":");
            g.eps.push_str(if p.deleting { "true" } else { "false" });
            g.eps.push('}');
            if let Some(h) = host {
                g.eps.push_str(",\"hostname\":");
                push_json_str(&mut g.eps, h);
            }
            g.eps.push_str(",\"nodeName\":");
            match p.node.as_deref() {
                Some(n) => push_json_str(&mut g.eps, n),
                None => g.eps.push_str("null"),
            }
            g.eps.push_str(",\"targetRef\":{\"kind\":\"Pod\",\"name\":");
            push_json_str(&mut g.eps, pname);
            g.eps.push_str(",\"namespace\":");
            push_json_str(&mut g.eps, pns);
            g.eps.push_str(",\"uid\":");
            push_json_str(&mut g.eps, &p.uid);
            g.eps.push_str("}}");
            if p.deleting {
                continue;
            }
            let addr = if ready { &mut g.ready } else { &mut g.not_ready };
            if !addr.is_empty() {
                addr.push(',');
            }
            addr.push('{');
            if let Some(h) = host {
                addr.push_str("\"hostname\":");
                push_json_str(addr, h);
                addr.push(',');
            }
            addr.push_str("\"ip\":");
            push_json_str(addr, ip);
            addr.push_str(",\"nodeName\":");
            match p.node.as_deref() {
                Some(n) => push_json_str(addr, n),
                None => addr.push_str("null"),
            }
            addr.push_str(",\"targetRef\":{\"kind\":\"Pod\",\"name\":");
            push_json_str(addr, pname);
            addr.push_str(",\"namespace\":");
            push_json_str(addr, pns);
            addr.push_str(",\"uid\":");
            push_json_str(addr, &p.uid);
            addr.push_str("}}");
        }
        if let Some(first) = single_key {
            groups.insert(first, single_buf);
        }
        let port_raw = |ports: &[Port]| -> String {
            let mut s = String::with_capacity(ports.len() * 48 + 2);
            s.push('[');
            for (i, (n, p, proto)) in ports.iter().enumerate() {
                if i > 0 {
                    s.push(',');
                }
                s.push_str("{\"name\":");
                push_json_str(&mut s, n.unwrap_or(""));
                s.push_str(",\"port\":");
                push_u64(&mut s, *p);
                s.push_str(",\"protocol\":");
                push_json_str(&mut s, proto);
                s.push('}');
            }
            s.push(']');
            s
        };
        let mut subsets_raw = String::from("[");
        let mut slices: Vec<(String, String)> = Vec::with_capacity(groups.len().max(1));
        let mut first_sub = true;
        for (ports, g) in groups {
            let pr = port_raw(&ports);
            if !g.ready.is_empty() || !g.not_ready.is_empty() {
                if !first_sub {
                    subsets_raw.push(',');
                }
                first_sub = false;
                subsets_raw.push('{');
                if !g.ready.is_empty() {
                    subsets_raw.push_str("\"addresses\":[");
                    subsets_raw.push_str(&g.ready);
                    subsets_raw.push_str("],");
                }
                if !g.not_ready.is_empty() {
                    subsets_raw.push_str("\"notReadyAddresses\":[");
                    subsets_raw.push_str(&g.not_ready);
                    subsets_raw.push_str("],");
                }
                subsets_raw.push_str("\"ports\":");
                subsets_raw.push_str(&pr);
                subsets_raw.push('}');
            }
            let mut eps_raw = String::with_capacity(g.eps.len() + 2);
            eps_raw.push('[');
            eps_raw.push_str(&g.eps);
            eps_raw.push(']');
            slices.push((pr, eps_raw));
        }
        subsets_raw.push(']');
        let (ns, name) = (ns.to_string(), name.to_string());
        let svc_uid = s(&sv["metadata"]["uid"]).to_string();
        let labels = endpoint_labels(&sv, &[("endpoints.kubernetes.io/managed-by", "kib")]);
        let slice_labels = endpoint_labels(&sv, &[("kubernetes.io/service-name", &name), ("endpointslice.kubernetes.io/managed-by", "endpointslice-controller.k8s.io")]);
        // EndpointSlices: one per group of ports, named after the service, owned by it.
        if slices.is_empty() {
            slices.push(("[]".into(), "[]".into()));
        }
        let wanted: Vec<String> = (0..slices.len()).map(|i| key("endpointslices", &ns, &format!("{name}-{}", util::hex(&util::sha1(format!("{ns}/{name}/{i}").as_bytes())[..3])))).collect();
        // What changes is worked out, and its text made, without the lock, which every request
        // waits for: a large service's lists are long. Each with what it was made from.
        let olds: Vec<Option<crate::store::O>> = { let g = st.lock(); std::iter::once(&ek).chain(&wanted).map(|k| g.get(k).cloned()).collect() };
        let mut olds = olds.into_iter();
        let mut puts = Vec::new();
        let mut news = Vec::new();
        match olds.next().flatten() {
            Some(old) => puts.extend(republished_raw(&ek, &old, &labels, &[("subsets", &subsets_raw)]).map(|r| (ek, old, r))),
            None => {
                let subsets: Value = serde_json::from_str(&subsets_raw).unwrap_or(Value::Array(Vec::new()));
                news.push(("endpoints", json!({"metadata": {"name": name, "labels": labels}, "subsets": subsets})));
            }
        }
        for ((sk, old), (ports_raw, eps_raw)) in wanted.iter().zip(olds).zip(slices) {
            match old {
                Some(old) => puts.extend(republished_raw(sk, &old, &slice_labels, &[("endpoints", &eps_raw), ("ports", &ports_raw)]).map(|r| (sk.clone(), old, r))),
                None => {
                    let eps: Value = serde_json::from_str(&eps_raw).unwrap_or(Value::Array(Vec::new()));
                    let ports: Value = serde_json::from_str(&ports_raw).unwrap_or(Value::Array(Vec::new()));
                    let mut slice = json!({"addressType": "IPv4", "metadata": {"name": obj::split_key(sk).1, "labels": slice_labels,
                        "ownerReferences": [{"apiVersion": "v1", "kind": "Service", "name": name, "uid": svc_uid, "controller": true, "blockOwnerDeletion": true}]}});
                    (slice["endpoints"], slice["ports"]) = (eps, ports);
                    news.push(("endpointslices", slice));
                }
            }
        }
        let slice_names = &mut self.slice_names;
        let (written, again): (Vec<(String, u64)>, bool) = st.write_async(|g| {
            let mut written = Vec::new();
            let mut again = false;
            for (pk, old, ready) in puts {
                // One that changed meanwhile is worked out again, from what it is now.
                if g.get(&pk).is_some_and(|now| crate::store::same(now, &old)) {
                    let version = g.put_ready(&pk, ready).1;
                    written.push((pk, version));
                } else {
                    again = true;
                }
            }
            for (res, o) in news {
                let k = key(res, &ns, s(&o["metadata"]["name"]));
                match api::create(g, obj::res(res), &ns, o) {
                    Ok(_) => written.push((k, g.rv)),
                    Err((_, e)) => {
                        again |= g.contains(&k); // made meanwhile
                        debug!("service {ns}/{name}: no {res}: {}", e["message"]);
                    }
                }
            }
            // The slices of the namespace that are this service's and not wanted go; whose each
            // is was read from its text once, not at every pass over the namespace's slices.
            let named = format!("\"kubernetes.io/service-name\":\"{name}\"");
            let stale: Vec<String> = g.list(&format!("endpointslices/{ns}/")).filter(|(sk, o)| {
                if wanted.iter().any(|w| **w == ***sk) {
                    return false;
                }
                if name.contains('"') {
                    return o.raw.contains(&named) && o.raw.contains("endpointslice-controller.k8s.io");
                }
                match slice_names.get(*sk).filter(|(seen, _)| std::ptr::eq(seen.as_ptr(), Arc::as_ptr(o))) {
                    Some((_, names)) => names.iter().any(|n| **n == *name),
                    None => {
                        let names = slice_services(&o.raw);
                        let mine = names.iter().any(|n| **n == *name);
                        slice_names.insert((*sk).clone(), (Arc::downgrade(o), names));
                        mine
                    }
                }
            }).map(|(sk, _)| sk.to_string()).collect();
            for sk in stale {
                if let Some((_, version)) = g.del(&sk) {
                    written.push((sk, version));
                }
            }
            (written, again)
        });
        if again {
            self.dirty_svc.insert(k.to_string());
        }
        if !written.is_empty() {
            debug!("service {ns}/{name}: {} endpoints and slices written", written.len());
        }
        self.own_slices.extend(written.into_iter().filter(|(k, _)| k.starts_with("endpointslices/")));
    }

    /// The EndpointSlice mirroring controller: a selector-less service's Endpoints, made by
    /// hand, as EndpointSlices (one per subset), kept in step and removed with them.
    fn mirror(&mut self, k: &str) {
        let (ns, name) = obj::split_key(k);
        let (ns, name) = (ns.to_string(), name.to_string());
        let ek = key("endpoints", &ns, &name);
        self.st.clone().write_async(move |g| {
            let ep = g.value(&ek).filter(|e| e["metadata"]["labels"]["endpointslice.kubernetes.io/skip-mirror"] != "true"
                && !e["metadata"]["labels"]["endpoints.kubernetes.io/managed-by"].is_string() && g.contains(&key("services", &ns, &name)));
            let mut wanted = Vec::new();
            if let Some(ep) = &ep {
                for (i, sub) in ep["subsets"].as_array().into_iter().flatten().enumerate() {
                    let ports: Vec<Value> = sub["ports"].as_array().into_iter().flatten().map(|p| {
                        let mut e = json!({"port": p["port"], "protocol": p["protocol"].as_str().unwrap_or("TCP"), "name": p["name"].as_str().unwrap_or("")});
                        if let Some(a) = p["appProtocol"].as_str() {
                            e["appProtocol"] = json!(a);
                        }
                        e
                    }).collect();
                    let mut eps = Vec::new();
                    for (list, ready) in [("addresses", true), ("notReadyAddresses", false)] {
                        for a in sub[list].as_array().into_iter().flatten() {
                            let mut e = json!({"addresses": [a["ip"]], "conditions": {"ready": ready}});
                            for f in ["hostname", "nodeName", "targetRef"] {
                                if !a[f].is_null() {
                                    e[f] = a[f].clone();
                                }
                            }
                            eps.push(e);
                        }
                    }
                    let ipv6 = sub["addresses"][0]["ip"].as_str().map_or(false, |ip| ip.contains(':'));
                    let sname = format!("{name}-{}", util::hex(&util::sha1(format!("{ns}/{name}/mirror/{i}").as_bytes())[..3]));
                    let sk = key("endpointslices", &ns, &sname);
                    wanted.push(sk.clone());
                    let mut labels = ep["metadata"]["labels"].as_object().cloned().unwrap_or_default();
                    labels.insert("kubernetes.io/service-name".into(), json!(name));
                    labels.insert("endpointslice.kubernetes.io/managed-by".into(), json!("endpointslicemirroring-controller.k8s.io"));
                    match g.value(&sk) {
                        Some(mut cur) => {
                            if cur["endpoints"] != json!(eps) || cur["ports"] != json!(ports) || cur["metadata"]["labels"] != Value::Object(labels.clone()) {
                                cur["endpoints"] = json!(eps);
                                cur["ports"] = json!(ports);
                                cur["metadata"]["labels"] = Value::Object(labels);
                                g.put(&sk, cur);
                            }
                        }
                        None => {
                            let slice = json!({"metadata": {"name": sname, "labels": labels,
                                "ownerReferences": [{"apiVersion": "v1", "kind": "Endpoints", "name": name, "uid": ep["metadata"]["uid"], "controller": true, "blockOwnerDeletion": true}]},
                                "addressType": if ipv6 { "IPv6" } else { "IPv4" }, "endpoints": eps, "ports": ports});
                            let _ = api::create(g, obj::res("endpointslices"), &ns, slice);
                        }
                    }
                }
            }
            let stale: Vec<String> = g.list(&format!("endpointslices/{ns}/")).filter(|(sk, o)| !wanted.contains(&sk.to_string())
                && o.raw.contains(&format!("\"kubernetes.io/service-name\":\"{name}\"")) && o.raw.contains("endpointslicemirroring-controller.k8s.io")).map(|(sk, _)| sk.to_string()).collect();
            for sk in stale {
                g.del(&sk);
            }
        });
    }

    /// A namespace being deleted: everything in it goes, then the namespace.
    fn namespace(&mut self, name: &str) {
        let st = self.st.clone();
        let keys: Vec<String> = {
            let g = st.lock();
            obj::all().filter(|r| r.namespaced && !r.review).flat_map(|r| g.list(&format!("{}/{name}/", r.store())).map(|(k, _)| k.to_string()).collect::<Vec<_>>()).collect()
        };
        if keys.is_empty() {
            let gone = st.write_async(|g| {
                if g.value(&key("namespaces", "", name)).map_or(false, |n| !n["metadata"]["deletionTimestamp"].is_null()) {
                    return g.del(&key("namespaces", "", name)).is_some();
                }
                false
            });
            if gone {
                info!("namespace {name} finalized: empty, deleted");
            }
            return;
        }
        // Pods first, the rest once they are gone, as the namespace controller orders it.
        let pods: Vec<&String> = keys.iter().filter(|k| k.starts_with("pods/")).collect();
        let doing: Vec<&String> = if pods.is_empty() { keys.iter().collect() } else { pods.clone() };
        debug!("namespace {name}: deleting, {} objects left, {} pods", keys.len(), pods.len());
        let mut failures: Vec<String> = Vec::new();
        for k in &doing {
            let terminating = st.lock().value(k).map_or(true, |v| !v["metadata"]["deletionTimestamp"].is_null());
            if !terminating {
                if let Some(e) = self.try_remove(k, &DelOpts::default()) {
                    let r = obj::res(resource_of(k));
                    failures.push(format!("failed to delete {}: {e}", gvr(r)));
                }
            }
        }
        // What is left, by resource and by finalizer, in the namespace's conditions, as the
        // namespace controller says why a namespace stays Terminating.
        let (remaining, finalizers) = {
            let g = st.lock();
            let mut remaining: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
            let mut finalizers: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
            for k in &keys {
                let Some(v) = g.value(k) else { continue };
                let r = obj::res(resource_of(k));
                *remaining.entry(format!("{}.{}", r.name, r.group)).or_default() += 1;
                for f in v["metadata"]["finalizers"].as_array().into_iter().flatten() {
                    *finalizers.entry(s(f).to_string()).or_default() += 1;
                }
            }
            (remaining, finalizers)
        };
        // Aggregated APIs that do not answer: what they hold in the namespace is theirs; said,
        // but the namespace does not wait on them (upstream's waits until they answer).
        let failing: Vec<String> = st.lock().list("apiservices/").map(|(_, o)| o.value())
            .filter(|a| a["spec"]["service"].is_object() && !crate::aggr::available(a))
            .map(|a| format!("{}/{}", s(&a["spec"]["group"]), s(&a["spec"]["version"]))).collect();
        let conditions = namespace_conditions(&failing, &failures, &remaining, &finalizers);
        let nk = key("namespaces", "", name);
        st.write_async(|g| {
            if let Some(mut n) = g.value(&nk) {
                // A condition's time is when its status last changed (its message follows the
                // counts), so a waiting namespace is not rewritten.
                let old = n["status"]["conditions"].clone();
                let mut conds = conditions;
                for c in conds.as_array_mut().into_iter().flatten() {
                    if let Some(o) = old.as_array().and_then(|o| o.iter().find(|o| o["type"] == c["type"] && o["status"] == c["status"])) {
                        c["lastTransitionTime"] = o["lastTransitionTime"].clone();
                    }
                }
                if n["status"]["conditions"] != conds {
                    n["status"]["conditions"] = conds;
                    g.put(&nk, n);
                }
            }
        });
        if !remaining.is_empty() {
            self.dirty_ns_later.insert(name.to_string());
        }
    }

    /// The taint manager: on a node with NoExecute taints (the unreachable one of a lost node
    /// among them), a pod that does not tolerate one goes at once, one that tolerates it for
    /// tolerationSeconds once they are past, one that tolerates it without them stays (the pods
    /// of a DaemonSet). Every pod has 300 s for a lost node unless it says otherwise.
    fn taint_evictions(&mut self) {
        static SEEN: std::sync::Mutex<Option<HashMap<String, i64>>> = std::sync::Mutex::new(None);
        let now = util::unix();
        let mut seen = SEEN.lock().unwrap_or_else(|e| e.into_inner());
        let seen = seen.get_or_insert_with(HashMap::new);
        let mut live = HashSet::new();
        let mut evict: Vec<String> = Vec::new();
        for (name, n) in &self.nodes {
            let taints: Vec<&Value> = n.taints.iter().filter(|t| t["effect"] == "NoExecute").collect();
            if taints.is_empty() {
                continue;
            }
            for t in &taints {
                let id = format!("{name}/{}/{}", s(&t["key"]), s(&t["value"]));
                let since = t["timeAdded"].as_str().map(util::epoch).unwrap_or_else(|| *seen.entry(id.clone()).or_insert(now));
                seen.entry(id.clone()).or_insert(since);
                live.insert(id);
            }
            let keys: Vec<String> = self.pods.iter().filter(|(_, p)| p.holds() && !p.deleting && p.node.as_deref() == Some(name.as_str())).map(|(k, _)| k.to_string()).collect();
            for k in keys {
                let Some(pod) = self.st.lock().value(&k) else { continue };
                let tols = &pod["spec"]["tolerations"];
                let due = taints.iter().any(|t| {
                    let id = format!("{name}/{}/{}", s(&t["key"]), s(&t["value"]));
                    let matching: Vec<&Value> = tols.as_array().into_iter().flatten().filter(|x| toleration_matches(x, t)).collect();
                    if matching.is_empty() {
                        return true;
                    }
                    // Tolerated for the least of the matching tolerationSeconds (forever if none).
                    match matching.iter().filter_map(|x| x["tolerationSeconds"].as_i64()).min() {
                        Some(secs) => now - seen.get(&id).copied().unwrap_or(now) >= secs.max(0),
                        None => false,
                    }
                });
                if due {
                    evict.push(k);
                }
            }
        }
        seen.retain(|id, _| live.contains(id));
        if !evict.is_empty() {
            info!("taint manager: evicting {} pods that do not tolerate their node's NoExecute taints", evict.len());
            crate::telemetry::evicted("taint", evict.len());
        }
        for k in evict {
            self.disrupt(&k, "DeletionByTaintManager", "Taint manager: deleting due to NoExecute taint".into());
        }
    }

    fn lifecycle(&mut self) {
        self.taint_evictions();
        // A replicated control plane: the `kubernetes` Service follows which servers are up.
        if let (Some(ips), Some(port)) = (crate::replica::api_ips().filter(|l| !l.is_empty()), crate::replica::api_port()) {
            self.st.write_async(|g| kubernetes_endpoints(g, &ips, port));
        }
        let now = util::unix();
        // When the controllers started: a node is judged from then at the earliest (the node
        // lifecycle controller's startup grace), not on heartbeats older than this server's
        // life, which an outage of the control plane leaves behind for every node.
        static STARTED: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
        let started = *STARTED.get_or_init(util::unix);
        let st = self.st.clone();
        let names: Vec<String> = self.nodes.keys().cloned().collect();
        for name in names {
            let n = &self.nodes[&name];
            let mut stale = n.seen > 0 && now - n.seen.max(started) > 40;
            if stale {
                // The controllers may only be behind on the events: the lease as stored says.
                let renew = st.get(&key("leases", "kube-node-lease", &name)).and_then(|o| {
                    let i = o.raw.find("\"renewTime\":\"")?;
                    Some(util::epoch(&o.raw[i + 13..]))
                });
                if let Some(r) = renew.filter(|r| now - r <= 40) {
                    if let Some(n) = self.nodes.get_mut(&name) {
                        n.seen = n.seen.max(r);
                    }
                    stale = false;
                }
            }
            let n = &self.nodes[&name];
            let nk = key("nodes", "", &name);
            if stale && n.ready {
                info!("node {name} NotReady: no heartbeat for {}s, tainted unreachable", now - n.seen);
                st.write_async(|g| {
                    let Some(mut v) = g.value(&nk) else { return };
                    for c in obj::items_mut(&mut v["status"], "conditions") {
                        if c["type"] == "Ready" {
                            c["status"] = json!("Unknown");
                            c["reason"] = json!("NodeStatusUnknown");
                            c["message"] = json!("Kubelet stopped posting node status.");
                            c["lastTransitionTime"] = json!(util::now());
                        }
                    }
                    let mut taints: Vec<Value> = v["spec"]["taints"].as_array().cloned().unwrap_or_default();
                    taints.retain(|t| t["key"] != "node.kubernetes.io/unreachable");
                    taints.push(json!({"key": "node.kubernetes.io/unreachable", "effect": "NoSchedule", "timeAdded": util::now()}));
                    taints.push(json!({"key": "node.kubernetes.io/unreachable", "effect": "NoExecute", "timeAdded": util::now()}));
                    v["spec"]["taints"] = json!(taints);
                    g.put(&nk, v);
                });
                if let Some(n) = self.nodes.get_mut(&name) {
                    n.ready = false;
                }
                // Its pods are not ready either, as the node lifecycle controller marks them:
                // the services stop sending them anything. Their kib, back, says what they are.
                let on: Vec<Arc<str>> = self.pods.iter().filter(|(_, p)| p.node.as_deref() == Some(name.as_str()) && p.active()).map(|(k, _)| k.clone()).collect();
                if !on.is_empty() {
                    info!("node {name}: its {} pods marked not ready", on.len());
                }
                st.write_async(|g| {
                    for k in &on {
                        let Some(mut v) = g.value(k) else { continue };
                        if mark_not_ready(&mut v["status"]) {
                            g.put(k, v);
                        }
                    }
                });
            } else if n.ready && n.taints.iter().any(|t| t["key"] == "node.kubernetes.io/unreachable") {
                info!("node {name} reachable again: the unreachable taint removed");
                st.write_async(|g| {
                    let Some(mut v) = g.value(&nk) else { return };
                    if let Some(t) = v["spec"].get_mut("taints").and_then(Value::as_array_mut) {
                        t.retain(|t| t["key"] != "node.kubernetes.io/unreachable");
                    }
                    g.put(&nk, v);
                });
            }
        }
    }
}

/// A pod's Ready condition turned False (its node lost), its time of change now; whether it was
/// True before. The other conditions are its node's to say.
fn mark_not_ready(status: &mut Value) -> bool {
    let mut changed = false;
    for c in obj::items_mut(status, "conditions") {
        if c["type"] == "Ready" && c["status"] != "False" {
            c["status"] = json!("False");
            c["lastTransitionTime"] = json!(util::now());
            changed = true;
        }
    }
    changed
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Where the time of the benchmarks below goes.
    #[derive(Default)]
    pub(super) struct Spent {
        observe: Duration,
        schedule: Duration,
        reconcile: Duration,
        /// The controllers' thread's own CPU time: what a busy machine does not blur.
        cpu: Duration,
        rounds: usize,
        events: usize,
    }

    impl std::fmt::Display for Spent {
        fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "{:7.1} ms (observe {:.1}, schedule {:.1}, reconcile {:.1}; thread CPU {:.1}; {} events in {} rounds)", (self.observe + self.schedule + self.reconcile).as_secs_f64() * 1e3,
                self.observe.as_secs_f64() * 1e3, self.schedule.as_secs_f64() * 1e3, self.reconcile.as_secs_f64() * 1e3, self.cpu.as_secs_f64() * 1e3, self.events, self.rounds)
        }
    }

    impl std::ops::AddAssign for Spent {
        fn add_assign(&mut self, t: Spent) {
            self.observe += t.observe;
            self.schedule += t.schedule;
            self.reconcile += t.reconcile;
            self.cpu += t.cpu;
            self.rounds += t.rounds;
            self.events += t.events;
        }
    }

    fn thread_cpu() -> Duration {
        #[cfg(unix)]
        {
            let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
            unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
            Duration::new(ts.tv_sec as u64, ts.tv_nsec as u32)
        }
        #[cfg(not(unix))]
        Duration::ZERO
    }

    #[test]
    fn the_leader_leases_name_the_server_that_leads() {
        let (st, d) = bench_store();
        st.write(|g| leader_leases(g, "kib-a-1_x", "2026-12-17T10:00:00.000000Z")).unwrap();
        st.write(|g| leader_leases(g, "kib-a-1_x", "2026-12-17T10:00:02.000000Z")).unwrap();
        let l = st.lock().value("leases/kube-system/kube-scheduler").unwrap();
        assert_eq!((l["spec"]["holderIdentity"].as_str(), l["spec"]["leaseTransitions"].as_i64()), (Some("kib-a-1_x"), Some(0)));
        assert_eq!(l["spec"]["renewTime"], "2026-12-17T10:00:02.000000Z");
        assert_eq!(l["spec"]["acquireTime"], "2026-12-17T10:00:00.000000Z");
        // Another server leads: it takes both over.
        st.write(|g| leader_leases(g, "kib-a-2_y", "2026-12-17T10:00:09.000000Z")).unwrap();
        for name in ["kube-scheduler", "kube-controller-manager"] {
            let l = st.lock().value(&format!("leases/kube-system/{name}")).unwrap();
            assert_eq!(l["spec"]["holderIdentity"], "kib-a-2_y");
            assert_eq!(l["spec"]["leaseTransitions"], 1);
            assert_eq!(l["spec"]["acquireTime"], "2026-12-17T10:00:09.000000Z");
            assert_eq!(l["spec"]["leaseDurationSeconds"], 15);
        }
        let _ = std::fs::remove_dir_all(d);
    }

    /// A store of its own, never synced, with the namespaces every cluster has.
    pub(super) fn bench_store() -> (Arc<Store>, std::path::PathBuf) {
        crate::store::set_log_sync(crate::store::LogSync::None);
        let d = std::env::temp_dir().join(format!("kib-ctl-{}", util::hex(&util::random(6))));
        let st = Store::open(&d, None).unwrap();
        bootstrap(&st, None);
        (st, d)
    }

    fn settle(st: &Store) {
        loop {
            let g = st.lock();
            if g.durable() == g.rv {
                return;
            }
            g.kick(st);
            drop(g);
            std::thread::sleep(Duration::from_micros(100));
        }
    }

    /// Rounds of the controllers' loop until nothing is left to do; the time each part took.
    pub(super) fn pump(c: &mut Ctl) -> Spent {
        let mut t = Spent::default();
        loop {
            settle(&c.st);
            let evs = c.take(false).expect("the events are all there");
            if evs.is_empty() && c.pending.is_empty() && c.dirty() == 0 {
                assert!(c.ahead.is_empty(), "every event came: {:?}", c.ahead);
                return t;
            }
            t.rounds += 1;
            t.events += evs.len();
            let (t0, cpu) = (Instant::now(), thread_cpu());
            c.digest(evs);
            let t1 = Instant::now();
            c.schedule();
            let t2 = Instant::now();
            c.reconcile();
            t.observe += t1 - t0;
            t.schedule += t2 - t1;
            t.reconcile += t2.elapsed();
            t.cpu += thread_cpu() - cpu;
        }
    }

    fn kwok_nodes(st: &Store, n: usize) {
        st.write_async(|g| {
            for i in 0..n {
                let node = json!({"metadata": {"name": format!("node-{i:05}"), "labels": {"type": "kwok", "kubernetes.io/hostname": format!("node-{i:05}")}},
                    "spec": {"taints": [{"key": "kwok.x-k8s.io/node", "value": "fake", "effect": "NoSchedule"}]},
                    "status": {"allocatable": {"cpu": "32", "memory": "256Gi", "pods": "1000000"}, "capacity": {"cpu": "32", "memory": "256Gi", "pods": "1000000"},
                        "conditions": [{"type": "Ready", "status": "True", "lastHeartbeatTime": util::now(), "lastTransitionTime": util::now()}]}});
                api::create(g, obj::res("nodes"), "", node).unwrap();
            }
        });
    }

    /// What a node agent does to the pods bound to it: Running and Ready, with an address.
    fn run_pods(st: &Store, limit: usize) -> usize {
        let keys: Vec<Arc<str>> = st.lock().list("pods/").filter(|(_, o)| o.node.is_some() && !o.raw.contains("\"podIP\"")).map(|(k, _)| k.clone()).take(limit).collect();
        for chunk in keys.chunks(256) {
            st.write_async(|g| {
                for k in chunk {
                    let Some(mut p) = g.value(k) else { continue };
                    let n = g.rv;
                    p["status"]["phase"] = json!("Running");
                    p["status"]["podIP"] = json!(format!("10.{}.{}.{}", 1 + (n >> 16) % 250, (n >> 8) % 256, n % 256));
                    if let Some(c) = p["status"]["conditions"].as_array_mut() {
                        c.push(json!({"type": "Ready", "status": "True", "lastTransitionTime": util::now()}));
                    }
                    g.put(k, p);
                }
            });
        }
        keys.len()
    }

    /// The store's content without what differs from one run to the next (names made up,
    /// uids, times, versions, addresses): to compare two builds' results.
    fn summary(st: &Store) -> String {
        let g = st.lock();
        let mut kinds: std::collections::BTreeMap<String, usize> = Default::default();
        let mut per_node: std::collections::BTreeMap<String, usize> = Default::default();
        let mut lines = Vec::new();
        for (k, o) in g.list("") {
            let res = resource_of(k);
            *kinds.entry(res.to_string()).or_default() += 1;
            let v = o.value();
            match res {
                "pods" => *per_node.entry(s(&v["spec"]["nodeName"]).to_string()).or_default() += 1,
                "deployments" | "replicasets" | "statefulsets" | "daemonsets" | "jobs" => {
                    let mut st = v["status"].clone();
                    for c in obj::items_mut(&mut st, "conditions") {
                        c.as_object_mut().map(|m| m.retain(|f, _| !f.ends_with("Time")));
                    }
                    lines.push(format!("{} {st}", if res == "replicasets" { "replicasets" } else { k }));
                }
                "endpoints" => {
                    let n = |f: &str| v["subsets"].as_array().into_iter().flatten().map(|x| x[f].as_array().map_or(0, Vec::len)).sum::<usize>();
                    lines.push(format!("{k} subsets {} ready {} not ready {} ports {}", v["subsets"].as_array().map_or(0, Vec::len), n("addresses"), n("notReadyAddresses"), v["subsets"][0]["ports"]));
                }
                "endpointslices" => {
                    let eps = v["endpoints"].as_array().cloned().unwrap_or_default();
                    let ready = eps.iter().filter(|e| e["conditions"]["ready"] == true).count();
                    lines.push(format!("endpointslices of {} endpoints {} ready {ready} ports {} owner {}", v["metadata"]["labels"]["kubernetes.io/service-name"], eps.len(), v["ports"], v["metadata"]["ownerReferences"][0]["name"]));
                }
                _ => {}
            }
        }
        lines.sort();
        let mut counts: Vec<usize> = per_node.values().copied().collect();
        counts.sort_unstable();
        let spread = format!("pods per node: min {:?} max {:?} over {} nodes", counts.first(), counts.last(), counts.len());
        format!("{kinds:?}\n{spread}\n{}", lines.join("\n"))
    }

    /// Bare pods on simulated nodes, as hack/bench makes them: taken in, scheduled, run.
    fn bench_schedule(nodes: usize, pods: usize) {
        // KIB_BENCH_PODS: another number of pods than the 20,000 of the default run.
        let pods = std::env::var("KIB_BENCH_PODS").ok().and_then(|n| n.parse().ok()).unwrap_or(pods);
        let (st, dir) = bench_store();
        st.write_async(|g| api::create(g, obj::res("namespaces"), "", json!({"metadata": {"name": "bench"}})).map(|_| ())).unwrap();
        kwok_nodes(&st, nodes);
        let mut c = Ctl::new(st.clone());
        c.resync();
        pump(&mut c);
        let mut total = Spent::default();
        // In rounds of 5,000, as they come from the API under load.
        let mut made = 0;
        while made < pods {
            let n = (pods - made).min(5_000);
            for chunk in (made..made + n).collect::<Vec<_>>().chunks(256) {
                st.write_async(|g| {
                    for i in chunk {
                        let pod = json!({"metadata": {"name": format!("pod-{i:07}"), "labels": {"app": "bench", "shard": (i % 8).to_string()}},
                            "spec": {"containers": [{"name": "c", "image": "registry.k8s.io/pause:3.10"}], "nodeSelector": {"type": "kwok"},
                                "tolerations": [{"key": "kwok.x-k8s.io/node", "operator": "Equal", "value": "fake", "effect": "NoSchedule"}]}});
                        api::create(g, obj::res("pods"), "bench", pod).unwrap();
                    }
                });
            }
            made += n;
            total += pump(&mut c);
            run_pods(&st, usize::MAX);
            total += pump(&mut c);
        }
        println!("schedule {pods} pods on {nodes} nodes: {total}");
        if std::env::var_os("KIB_BENCH_SUMMARY").is_some() {
            println!("{}", summary(&st));
        }
        assert_eq!(st.lock().list("pods/bench/").filter(|(_, o)| o.node.is_some()).count(), pods);
        assert_eq!(c.nodes.values().map(|n| n.pods).sum::<u64>(), pods as u64);
        // The controllers starting again on what is there.
        let (t, objects) = (Instant::now(), st.lock().list("").count());
        let mut again = Ctl::new(st.clone());
        again.resync();
        println!("  resync of {objects} objects: {:.1} ms", t.elapsed().as_secs_f64() * 1e3);
        assert_eq!((again.pods.len(), again.nodes.values().map(|n| n.pods).sum::<u64>()), (c.pods.len(), pods as u64));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    #[ignore]
    fn bench_schedule_100_nodes() {
        bench_schedule(100, 20_000);
    }

    #[test]
    #[ignore]
    fn bench_schedule_5000_nodes() {
        bench_schedule(5_000, 20_000);
    }

    /// 100 nodes full of 20,000 pods, and 100 pods of a higher priority that each need one out.
    #[test]
    #[ignore]
    fn bench_preemption() {
        let (st, dir) = bench_store();
        st.write_async(|g| api::create(g, obj::res("namespaces"), "", json!({"metadata": {"name": "bench"}})).map(|_| ())).unwrap();
        st.write_async(|g| {
            for i in 0..100 {
                let node = json!({"metadata": {"name": format!("node-{i:03}")}, "status": {"allocatable": {"cpu": "2", "memory": "64Gi", "pods": "1000"},
                    "conditions": [{"type": "Ready", "status": "True", "lastHeartbeatTime": util::now()}]}});
                api::create(g, obj::res("nodes"), "", node).unwrap();
            }
        });
        let mut c = Ctl::new(st.clone());
        c.resync();
        let make = |prefix: &str, from: usize, n: usize, priority: i64| {
            for chunk in (from..from + n).collect::<Vec<_>>().chunks(256) {
                st.write_async(|g| {
                    for i in chunk {
                        let pod = json!({"metadata": {"name": format!("{prefix}-{i:05}")}, "spec": {"priority": priority, "containers": [{"name": "c", "image": "i", "resources": {"requests": {"cpu": "10m"}}}]}});
                        api::create(g, obj::res("pods"), "bench", pod).unwrap();
                    }
                });
            }
        };
        // (In steps: the store keeps so many events for those who follow it.)
        for step in 0..4 {
            make("low", step * 5_000, 5_000, 0);
            pump(&mut c);
            run_pods(&st, usize::MAX);
            pump(&mut c);
        }
        assert_eq!(c.nodes.values().map(|n| n.pods).sum::<u64>(), 20_000);
        make("high", 0, 100, 100);
        println!("preemption, 100 pods that each need one of 20000 out: {}", pump(&mut c));
        let g = st.lock();
        let nominated = g.list("pods/bench/high-").filter(|(_, o)| o.raw.contains("\"nominatedNodeName\"")).count();
        let victims = g.list("pods/bench/low-").filter(|(_, o)| o.raw.contains("PreemptionByScheduler")).count();
        println!("  {nominated} nominated, {victims} pods preempted");
        assert_eq!(nominated, 100);
        drop(g);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The clock's pass over 5,000 Jobs that are done and 2,000 namespaces.
    #[test]
    #[ignore]
    fn bench_tick() {
        let (st, dir) = bench_store();
        kwok_nodes(&st, 100);
        for chunk in (0..5_000).collect::<Vec<_>>().chunks(256) {
            st.write_async(|g| {
                for i in chunk {
                    if i % 5 < 2 {
                        api::create(g, obj::res("namespaces"), "", json!({"metadata": {"name": format!("ns-{i:04}")}})).unwrap();
                    }
                    let job = json!({"metadata": {"name": format!("job-{i:04}")}, "spec": {"template": {"spec": {"restartPolicy": "Never", "containers": [{"name": "c", "image": "i"}]}}}});
                    let mut job = api::create(g, obj::res("jobs"), "default", job).unwrap().value();
                    job["status"] = json!({"succeeded": 1, "completionTime": util::now(), "conditions": [{"type": "Complete", "status": "True", "lastTransitionTime": util::now()}]});
                    g.put(&key("jobs", "default", &format!("job-{i:04}")), job);
                }
            });
        }
        let mut c = Ctl::new(st.clone());
        c.resync();
        c.dirty_rs.clear();
        let t = Instant::now();
        for _ in 0..10 {
            c.tick();
        }
        println!("tick over 5000 jobs and 2000 namespaces: {:.2} ms each", t.elapsed().as_secs_f64() * 100.0);
        assert!(c.dirty_rs.is_empty() && c.dirty_ns.is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// One Service of 5,000 pods, turning Ready 250 at a time: its endpoints made again at each step.
    #[test]
    #[ignore]
    fn bench_big_service() {
        let (st, dir) = bench_store();
        st.write_async(|g| api::create(g, obj::res("namespaces"), "", json!({"metadata": {"name": "bench"}})).map(|_| ())).unwrap();
        kwok_nodes(&st, 100);
        let mut c = Ctl::new(st.clone());
        c.resync();
        pump(&mut c);
        st.write_async(|g| {
            let labels = json!({"app": "big"});
            let d = json!({"metadata": {"name": "big", "labels": labels}, "spec": {"replicas": 5000, "selector": {"matchLabels": labels},
                "template": {"metadata": {"labels": labels}, "spec": {"containers": [{"name": "c", "image": "registry.k8s.io/pause:3.10", "ports": [{"name": "http", "containerPort": 8080}]}],
                    "tolerations": [{"key": "kwok.x-k8s.io/node", "operator": "Exists"}]}}}});
            api::create(g, obj::res("deployments"), "bench", d).unwrap();
            let svc = json!({"metadata": {"name": "big"}, "spec": {"selector": labels, "ports": [{"name": "http", "port": 80, "targetPort": "http"}]}});
            api::create(g, obj::res("services"), "bench", svc).unwrap();
        });
        println!("a service of 5000 pods");
        println!("  created and scheduled: {}", pump(&mut c));
        let mut running = Spent::default();
        while run_pods(&st, 250) > 0 {
            running += pump(&mut c);
        }
        println!("  running, 250 at a time: {running}");
        let e = st.get("endpoints/bench/big").unwrap().value();
        assert_eq!(e["subsets"][0]["addresses"].as_array().map(Vec::len), Some(5000));
        if std::env::var_os("KIB_BENCH_SUMMARY").is_some() {
            println!("{}", summary(&st));
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Deployments behind Services in one namespace: made, scheduled, run, scaled and removed.
    #[test]
    #[ignore]
    fn bench_workloads() {
        let (deployments, replicas) = (200, 50);
        let (st, dir) = bench_store();
        st.write_async(|g| api::create(g, obj::res("namespaces"), "", json!({"metadata": {"name": "bench"}})).map(|_| ())).unwrap();
        kwok_nodes(&st, 100);
        let mut c = Ctl::new(st.clone());
        c.resync();
        pump(&mut c);
        st.write_async(|g| {
            for i in 0..deployments {
                let labels = json!({"app": format!("web-{i:03}")});
                let d = json!({"metadata": {"name": format!("web-{i:03}"), "labels": labels}, "spec": {"replicas": replicas, "selector": {"matchLabels": labels},
                    "template": {"metadata": {"labels": labels}, "spec": {"containers": [{"name": "c", "image": "registry.k8s.io/pause:3.10", "ports": [{"name": "http", "containerPort": 8080}],
                        "resources": {"requests": {"cpu": "10m", "memory": "16Mi"}}}],
                        "tolerations": [{"key": "kwok.x-k8s.io/node", "operator": "Exists"}]}}}});
                api::create(g, obj::res("deployments"), "bench", d).unwrap();
                let svc = json!({"metadata": {"name": format!("web-{i:03}")}, "spec": {"selector": labels, "ports": [{"name": "http", "port": 80, "targetPort": "http"}]}});
                api::create(g, obj::res("services"), "bench", svc).unwrap();
            }
        });
        println!("workloads: {deployments} deployments of {replicas} pods, a service each");
        println!("  created and scheduled: {}", pump(&mut c));
        let mut running = Spent::default();
        while run_pods(&st, 2_000) > 0 {
            running += pump(&mut c);
        }
        println!("  running, 2000 at a time: {running}");
        if std::env::var_os("KIB_BENCH_SUMMARY").is_some() {
            println!("{}", summary(&st));
        }
        let ready: i64 = st.lock().list("deployments/bench/").map(|(_, o)| o.value()["status"]["readyReplicas"].as_i64().unwrap_or(0)).sum();
        assert_eq!(ready, (deployments * replicas) as i64);
        // Scaled to a fifth.
        let keys: Vec<Arc<str>> = st.lock().list("deployments/bench/").map(|(k, _)| k.clone()).collect();
        st.write_async(|g| {
            for k in &keys {
                let mut d = g.value(k).unwrap();
                d["spec"]["replicas"] = json!(replicas / 5);
                d["metadata"]["generation"] = json!(2);
                g.put(k, d);
            }
        });
        println!("  scaled down: {}", pump(&mut c));
        // The pods the scale-down left terminating are gone, as their nodes would have it.
        let going: Vec<Arc<str>> = st.lock().list("pods/bench/").filter(|(_, o)| o.raw.contains("\"deletionTimestamp\"")).map(|(k, _)| k.clone()).collect();
        for chunk in going.chunks(256) {
            st.write_async(|g| chunk.iter().for_each(|k| drop(g.del(k))));
        }
        println!("  {} pods gone: {}", going.len(), pump(&mut c));
        if std::env::var_os("KIB_BENCH_SUMMARY").is_some() {
            println!("{}", summary(&st));
        }
        for k in &keys {
            c.remove(k, &DelOpts::default());
        }
        println!("  deleted: {}", pump(&mut c));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn the_quick_fit_agrees_with_the_full_one() {
        let node = |labels: &[(&str, &str)], taints: Value, pods: u64| Node {
            ready: true, unschedulable: false, labels: labels.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            taints: taints.as_array().cloned().unwrap_or_default(), pods, cpu: 0, mem: 0, max_pods: 10, max_cpu: u64::MAX, max_mem: u64::MAX,
            seen: 0, host_ports: Vec::new(), ext_cap: HashMap::new(), ext_used: HashMap::new(), own_dirs: false,
        };
        let fake = json!([{"key": "kwok.x-k8s.io/node", "value": "fake", "effect": "NoSchedule"}]);
        let nodes = [node(&[("type", "kwok")], fake.clone(), 0), node(&[("type", "kwok")], json!([]), 0), node(&[("type", "real")], json!([]), 0),
            node(&[("type", "kwok")], fake.clone(), 10), node(&[], json!([{"key": "x", "effect": "PreferNoSchedule"}]), 0)];
        let pods = [
            json!({"spec": {"nodeSelector": {"type": "kwok"}, "tolerations": [{"key": "kwok.x-k8s.io/node", "operator": "Equal", "value": "fake", "effect": "NoSchedule"}]}}),
            json!({"spec": {"tolerations": [{"operator": "Exists"}]}}),
            json!({"spec": {"tolerations": [{"key": "kwok.x-k8s.io/node", "operator": "Exists"}]}}),
            json!({"spec": {"tolerations": [{"key": "kwok.x-k8s.io/node", "value": "other", "effect": "NoSchedule"}]}}),
            json!({"spec": {}}),
        ];
        for pod in &pods {
            for n in &nodes {
                assert_eq!(fits("n", n, pod, 0, 0, (0, 0, 0)).is_ok(), Need::of(pod).why("n", n, 0, 0, (0, 0, 0)).is_ok(), "{pod} on {:?}", n.labels);
            }
        }
    }

    #[test]
    fn the_light_pod_reads_what_the_index_needs() {
        let pod = json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p", "uid": "u", "labels": {"a": "b"}, "creationTimestamp": "2026-12-12T09:58:20Z",
            "ownerReferences": [{"uid": "o", "controller": true, "kind": "ReplicaSet", "name": "rs"}]},
            "spec": {"nodeName": "n1", "containers": [{"name": "c", "image": "i", "resources": {"requests": {"cpu": "250m"}}}]},
            "status": {"phase": "Running", "podIP": "10.0.0.2", "conditions": [{"type": "Ready", "status": "True", "lastTransitionTime": "x"}]}});
        let (full, lite) = (Pod::of(&pod), Pod::of_raw(&pod.to_string()));
        assert_eq!(full, lite);
        // All it may have, and what it should not: of another type, null, with escapes.
        let mut all = pod.clone();
        for (at, v) in [("/metadata/annotations", json!({"batch.kubernetes.io/job-completion-index": "3", "other": {"a": [1]}})), ("/metadata/deletionTimestamp", json!("2026-12-13T09:58:20Z")),
            ("/metadata/labels", json!({"é\"\n": "\u{1}", "n": 1, "z": null})), ("/spec/hostname", json!("h\\")), ("/spec/subdomain", json!("s")), ("/spec/priority", json!(-5)), ("/spec/preemptionPolicy", json!("Never")),
            ("/spec/containers/0/ports", json!([{"name": "http", "containerPort": 80, "hostPort": 8080}, {"containerPort": 53, "protocol": "UDP"}])), ("/status/nominatedNodeName", json!("n2")), ("/status/phase", json!("Succeeded")),
            ("/metadata/ownerReferences", Value::Null), ("/status/conditions", json!([null, 1.5, true, [{"type": "Ready"}], {"type": "Ready", "status": "True", "lastTransitionTime": "2026-12-12T10:00:00Z"}])), ("/spec/containers", json!("none")), ("/status", json!(null))] {
            let (parent, name) = at.rsplit_once('/').unwrap();
            all.pointer_mut(parent).unwrap()[name] = v;
            assert_eq!(Pod::of(&all), Pod::of_raw(&all.to_string()), "{at}");
        }
        let mut grouped = pod.clone();
        grouped["spec"]["schedulingGroup"] = json!({"podGroupName": "g"});
        assert_eq!((Pod::of(&grouped).group(), Pod::of_raw(&grouped.to_string()).group(), lite.group()), (Some("g"), Some("g"), None));
        // A plain pod without optional metadata/scheduling fields allocates no PodExtra.
        let bare = Pod::of_raw(&json!({"metadata": {"name": "b", "uid": "ub", "labels": {"app": "web"}}, "spec": {"nodeName": "n1"}, "status": {"phase": "Running", "podIP": "10.0.0.3"}}).to_string());
        assert!(bare.extra.is_none() && bare.label("app") == Some("web") && std::mem::size_of::<Pod>() <= 128);
        // Unsorted raw JSON labels match sorted BTreeMap order from Pod::of.
        let unsorted = r#"{"metadata":{"uid":"u","labels":{"z":"1","a":"2","m":"3"}}}"#;
        assert_eq!(Pod::of(&serde_json::from_str(unsorted).unwrap()), Pod::of_raw(unsorted));
        // A null map (a template without annotations, copied) keeps the pod's owner.
        let mut nulls = pod.clone();
        nulls["metadata"]["annotations"] = Value::Null;
        nulls["metadata"]["labels"] = Value::Null;
        assert_eq!(Pod::of(&nulls), Pod::of_raw(&nulls.to_string()));
        // Early-exit metadata/event readers match full JSON parsing.
        let ep = json!({"apiVersion": "v1", "kind": "Endpoints", "metadata": {"name": "s", "namespace": "default", "resourceVersion": "5"}, "subsets": [{"addresses": [{"ip": "10.0.0.1"}]}]});
        assert_eq!(metadata_fast(&ep.to_string()), Some(ep["metadata"].clone()));
        let ev = json!({"apiVersion": "v1", "kind": "Event", "metadata": {"name": "e", "uid": "ev-uid"}, "type": "Normal"});
        assert_eq!(event_uid_fast(&ev.to_string()).as_deref(), Some("ev-uid"));
    }

    /// What a pod asks beside its containers: its init containers (a sidecar's added, another's as
    /// a floor), its own `resources`, its RuntimeClass's overhead. Read from its text, as its
    /// events are, it takes the same room on its node as when the scheduler put it there.
    #[test]
    fn the_light_pod_asks_for_as_much_as_the_whole_one() {
        let c = |cpu: &str| json!({"name": "c", "image": "i", "resources": {"requests": {"cpu": cpu, "memory": "64Mi"}}});
        let with = |mut c: Value, k: &str, v: Value| { c[k] = v; c };
        let sidecar = with(with(c("300m"), "restartPolicy", json!("Always")), "resources", json!({"requests": {"cpu": "300m", "example.com/foo": "1"}}));
        for (spec, cpu) in [
            (json!({"containers": [c("100m")], "initContainers": [sidecar]}), 400),
            (json!({"containers": [c("100m")], "initContainers": [c("900m")]}), 900),
            (json!({"containers": [c("100m")], "overhead": {"cpu": "100m", "memory": "8Mi"}}), 200),
            (json!({"containers": [c("100m")], "resources": {"requests": {"cpu": "2"}}}), 2000),
            (json!({"containers": [with(c("100m"), "resources", json!({"limits": {"nvidia.com/gpu": "2", "cpu": "500m"}}))], "initContainers": [with(c("100m"), "resources", json!({"requests": {"nvidia.com/gpu": "1"}}))]}), 500),
        ] {
            let pod = json!({"metadata": {"name": "p", "uid": "u", "creationTimestamp": "2026-12-12T09:58:20Z"}, "spec": spec, "status": {"phase": "Pending"}});
            let (full, lite) = (Pod::of(&pod), Pod::of_raw(&pod.to_string()));
            assert_eq!((full.cpu, lite.cpu), (cpu, cpu), "{pod}");
            assert_eq!(full, lite);
        }
        // One with null initContainers parses cleanly identically to Pod::of.
        let stored = json!({"metadata": {"name": "p"}, "spec": {"containers": [c("100m")], "initContainers": null}});
        assert_eq!(Pod::of(&stored), Pod::of_raw(&stored.to_string()));
    }

    #[test]
    fn selectors_over_indexed_labels_agree_with_the_general_ones() {
        let sets: [&[(&str, &str)]; 5] = [&[], &[("app", "web")], &[("app", "db"), ("tier", "back")], &[("app", "web"), ("tier", "front"), ("x", "")], &[("tier", "front")]];
        let v = |l: &[&str]| l.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let reqs = [vec![], vec![Req::Eq("app".into(), "web".into())], vec![Req::Ne("app".into(), "web".into())], vec![Req::In("tier".into(), v(&["front", "back"]))],
            vec![Req::NotIn("tier".into(), v(&["front"]))], vec![Req::Exists("x".into())], vec![Req::Absent("x".into())], vec![Req::Eq("x".into(), "".into())],
            vec![Req::Eq("app".into(), "web".into()), Req::In("tier".into(), v(&["front"])), Req::Absent("y".into())]];
        for set in sets {
            let labels: String = set.iter().flat_map(|(k, v)| [*k, "\0", *v, "\0"]).collect();
            for r in &reqs {
                let general = obj::req_matches(r, |k| set.iter().find(|(a, _)| *a == k).map(|(_, v)| v.to_string()));
                assert_eq!(selects(r, &labels), general, "{r:?} on {set:?}");
            }
        }
    }

    /// A workload whose pods its namespace refuses says so in events, fewer and fewer, tries one
    /// pod at a time, and makes them all once they are allowed, with no change of its own.
    #[test]
    fn a_workload_whose_pods_are_refused_says_so_and_tries_again() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        let labels = json!({"app": "a"});
        let t = |restart: &str| json!({"metadata": {"labels": labels}, "spec": {"restartPolicy": restart, "hostNetwork": true, "containers": [{"name": "c", "image": "i"}]}});
        let level = |l: &str| {
            st.write_async(|g| {
                let mut n = g.value(&key("namespaces", "", "default")).unwrap();
                n["metadata"]["labels"] = json!({"pod-security.kubernetes.io/enforce": l});
                g.put(&key("namespaces", "", "default"), n);
            });
        };
        level("baseline");
        st.write_async(|g| {
            api::create(g, obj::res("nodes"), "", small_node("n1", "8")).unwrap();
            for (res, spec) in [("replicasets", json!({"replicas": 5, "selector": {"matchLabels": labels}, "template": t("Always")})),
                ("daemonsets", json!({"selector": {"matchLabels": labels}, "template": t("Always")})),
                ("statefulsets", json!({"replicas": 1, "serviceName": "w", "selector": {"matchLabels": labels}, "template": t("Always")})),
                ("jobs", json!({"parallelism": 3, "completions": 3, "template": t("Never")}))] {
                api::create(g, obj::res(res), "default", json!({"metadata": {"name": "w"}, "spec": spec})).unwrap();
            }
        });
        pump(&mut c);
        let events = || -> Vec<(String, String)> {
            let mut e: Vec<(String, String)> = st.lock().list("events/default/").map(|(_, o)| o.value()).filter(|e| e["reason"] == "FailedCreate")
                .map(|e| (s(&e["source"]["component"]).to_string(), s(&e["message"]).to_string())).collect();
            e.sort();
            e
        };
        let first = events();
        assert_eq!(first.iter().map(|e| e.0.as_str()).collect::<std::collections::BTreeSet<_>>().into_iter().collect::<Vec<_>>(), ["daemonset-controller", "job-controller", "replicaset-controller", "statefulset-controller"]);
        assert!(first.iter().all(|e| e.1.starts_with("Error creating: pods \"w-") && e.1.ends_with("is forbidden: violates PodSecurity \"baseline:latest\": host namespaces (hostNetwork=true)")), "{first:?}");
        assert_eq!(st.lock().list("pods/default/").count(), 0);
        assert!(st.get("jobs/default/w").unwrap().value()["status"]["active"].is_null(), "none of its pods is there");
        // Ten ticks more, so ten tries or a few more: said at the 1st, 2nd, 4th and 8th only.
        for _ in 0..10 {
            c.tick();
            pump(&mut c);
        }
        assert_eq!(events().len(), 4 * 4);
        level("privileged");
        c.tick();
        pump(&mut c);
        assert_eq!(st.lock().list("pods/default/").count(), 5 + 1 + 1 + 3);
        c.tick();
        pump(&mut c);
        assert!(c.refused.is_empty());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn replica_sets_adopt_loose_pods_and_release_their_own() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        let pod = |name: &str, app: &str, owner: Option<&str>| {
            let mut p = json!({"metadata": {"name": name, "labels": {"app": app}}, "spec": {"containers": [{"name": "c", "image": "i"}]}});
            if let Some(u) = owner {
                p["metadata"]["ownerReferences"] = json!([{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "x", "uid": u, "controller": true}]);
            }
            p
        };
        st.write_async(|g| {
            let labels = json!({"app": "a"});
            let rs = json!({"metadata": {"name": "rs"}, "spec": {"replicas": 2, "selector": {"matchLabels": labels},
                "template": {"metadata": {"labels": labels}, "spec": {"containers": [{"name": "c", "image": "i"}]}}}});
            api::create(g, obj::res("replicasets"), "default", rs).unwrap();
            for p in [pod("loose", "a", None), pod("other", "b", None), pod("owned", "a", Some("someone"))] {
                api::create(g, obj::res("pods"), "default", p).unwrap();
            }
        });
        pump(&mut c);
        let rs_uid = st.get("replicasets/default/rs").unwrap().value()["metadata"]["uid"].clone();
        let owner = |name: &str| st.get(&key("pods", "default", name)).unwrap().value()["metadata"]["ownerReferences"][0]["uid"].clone();
        let pods = || st.lock().list("pods/default/").count();
        // The one that matches and has no controller is its own now, and counts: one more made.
        assert_eq!((owner("loose"), owner("other"), owner("owned")), (rs_uid.clone(), Value::Null, json!("someone")));
        assert_eq!(pods(), 4);
        // Its labels no longer match: let go, and replaced.
        st.write_async(|g| {
            let mut p = g.value("pods/default/loose").unwrap();
            p["metadata"]["labels"]["app"] = json!("b");
            g.put("pods/default/loose", p);
        });
        pump(&mut c);
        assert!(st.get("pods/default/loose").unwrap().value()["metadata"].get("ownerReferences").is_none());
        assert_eq!(pods(), 5);
        assert_eq!(st.get("replicasets/default/rs").unwrap().value()["status"]["replicas"], 2);
        // And taken back when they match again: one too many, the newest goes.
        st.write_async(|g| {
            let mut p = g.value("pods/default/loose").unwrap();
            p["metadata"]["labels"]["app"] = json!("a");
            g.put("pods/default/loose", p);
        });
        pump(&mut c);
        let its_own = st.lock().list("pods/default/").filter(|(_, o)| o.value()["metadata"]["ownerReferences"][0]["uid"] == rs_uid).count();
        assert_eq!((its_own, pods()), (2, 4));
        assert_eq!((owner("other"), owner("owned")), (Value::Null, json!("someone")));
        // The controllers starting again: the pod whose only owner is not there goes, the
        // others stay (a pod without owners, and those of the ReplicaSet).
        let mut c = Ctl::new(st.clone());
        c.resync();
        pump(&mut c);
        let left: Vec<String> = st.lock().list("pods/default/").map(|(k, _)| k.to_string()).collect();
        assert!(left.len() == 3 && left.contains(&"pods/default/other".to_string()) && !left.contains(&"pods/default/owned".to_string()), "{left:?}");
        assert_eq!(st.get("replicasets/default/rs").unwrap().value()["status"]["replicas"], 2);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn endpoints_follow_the_pods_a_service_selects() {
        let (st, dir) = bench_store();
        kwok_nodes(&st, 2);
        let mut c = Ctl::new(st.clone());
        c.resync();
        let pod = |name: &str, app: &str| json!({"metadata": {"name": name, "labels": {"app": app}}, "spec": {"containers": [{"name": "c", "image": "i", "ports": [{"name": "http", "containerPort": 8080}]}],
            "tolerations": [{"operator": "Exists"}]}});
        st.write_async(|g| {
            for p in [pod("a1", "a"), pod("a2", "a"), pod("b1", "b")] {
                api::create(g, obj::res("pods"), "default", p).unwrap();
            }
            api::create(g, obj::res("pods"), "kube-system", pod("a3", "a")).unwrap();
        });
        pump(&mut c);
        run_pods(&st, usize::MAX);
        pump(&mut c);
        // A service made after its pods finds them; its named port is each pod's own.
        st.write_async(|g| {
            let svc = json!({"metadata": {"name": "web"}, "spec": {"selector": {"app": "a"}, "ports": [{"port": 80, "targetPort": "http"}]}});
            api::create(g, obj::res("services"), "default", svc).unwrap();
        });
        pump(&mut c);
        let names = |list: &str| -> Vec<String> {
            let e = st.get("endpoints/default/web").unwrap().value();
            let mut n: Vec<String> = e["subsets"].as_array().into_iter().flatten().flat_map(|x| x[list].as_array().cloned().unwrap_or_default()).map(|a| s(&a["targetRef"]["name"]).to_string()).collect();
            n.sort();
            n
        };
        let slice = || {
            let g = st.lock();
            let mut all: Vec<(String, bool)> = g.list("endpointslices/default/web-").flat_map(|(_, o)| o.value()["endpoints"].as_array().cloned().unwrap_or_default())
                .map(|e| (s(&e["targetRef"]["name"]).to_string(), e["conditions"]["ready"] == true)).collect();
            all.sort();
            all
        };
        assert_eq!(names("addresses"), ["a1", "a2"]);
        assert_eq!(st.get("endpoints/default/web").unwrap().value()["subsets"][0]["ports"], json!([{"name": "", "port": 8080, "protocol": "TCP"}]));
        assert_eq!(slice(), [("a1".to_string(), true), ("a2".to_string(), true)]);
        // A pod whose labels leave the selector leaves the endpoints; one whose labels enter it comes in.
        let relabel = |name: &str, app: &str| {
            st.write_async(|g| {
                let k = key("pods", "default", name);
                let mut p = g.value(&k).unwrap();
                p["metadata"]["labels"]["app"] = json!(app);
                g.put(&k, p);
            })
        };
        relabel("a1", "c");
        relabel("b1", "a");
        pump(&mut c);
        assert_eq!(names("addresses"), ["a2", "b1"]);
        // Not ready any more: among the addresses that are not.
        st.write_async(|g| {
            let mut p = g.value("pods/default/a2").unwrap();
            p["status"]["conditions"] = json!([{"type": "Ready", "status": "False"}]);
            g.put("pods/default/a2", p);
        });
        pump(&mut c);
        assert_eq!((names("addresses"), names("notReadyAddresses")), (vec!["b1".to_string()], vec!["a2".to_string()]));
        assert_eq!(slice(), [("a2".to_string(), false), ("b1".to_string(), true)]);
        // The selector changed: the pods it selects now.
        st.write_async(|g| {
            let mut v = g.value("services/default/web").unwrap();
            v["spec"]["selector"] = json!({"app": "c"});
            g.put("services/default/web", v);
        });
        pump(&mut c);
        assert_eq!((names("addresses"), names("notReadyAddresses")), (vec!["a1".to_string()], vec![]));
        // A pod gone is gone from them, and they go with the service.
        st.write_async(|g| drop(g.del("pods/default/a1")));
        pump(&mut c);
        assert_eq!(st.get("endpoints/default/web").unwrap().value()["subsets"], json!([]));
        assert_eq!(slice(), []);
        c.remove("services/default/web", &DelOpts::default());
        pump(&mut c);
        assert!(st.get("endpoints/default/web").is_none());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn deployments_find_their_replica_sets_and_adopt_the_loose_ones() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        let template = |app: &str| json!({"metadata": {"labels": {"app": app}}, "spec": {"containers": [{"name": "c", "image": "i"}]}});
        let rs = |name: &str, labels: Value, owner: Option<&str>| {
            let mut r = json!({"metadata": {"name": name, "labels": labels}, "spec": {"replicas": 0, "selector": {"matchLabels": {"app": "web"}}, "template": template("web")}});
            if let Some(u) = owner {
                r["metadata"]["ownerReferences"] = json!([{"apiVersion": "apps/v1", "kind": "Deployment", "name": "x", "uid": u, "controller": true}]);
            }
            r
        };
        st.write_async(|g| {
            for r in [rs("stray", json!({"app": "web"}), None), rs("foreign", json!({"app": "web"}), Some("someone")), rs("bare", Value::Null, None), rs("else", json!({"app": "db"}), None)] {
                api::create(g, obj::res("replicasets"), "default", r).unwrap();
            }
            for (name, app) in [("web", "web"), ("api", "api")] {
                let d = json!({"metadata": {"name": name}, "spec": {"replicas": 2, "selector": {"matchLabels": {"app": app}}, "template": template(app)}});
                api::create(g, obj::res("deployments"), "default", d).unwrap();
            }
        });
        pump(&mut c);
        let uid = |k: &str| st.get(k).unwrap().value()["metadata"]["uid"].clone();
        let owners = |name: &str| -> Vec<Value> {
            st.get(&key("replicasets", "default", name)).unwrap().value()["metadata"]["ownerReferences"].as_array().into_iter().flatten().map(|o| o["uid"].clone()).collect()
        };
        // The one its selector matches that no controller owns is its own; the others are left alone.
        assert_eq!(owners("stray"), [uid("deployments/default/web")]);
        assert_eq!((owners("foreign"), owners("bare"), owners("else")), (vec![json!("someone")], vec![], vec![]));
        // Each made its ReplicaSet, of its two pods, and counts only its own in its status.
        let g = st.lock();
        let made: Vec<(String, Value, Value)> = g.list("replicasets/default/").map(|(k, o)| (k.to_string(), o.value())).filter(|(k, _)| k.contains("/web-") || k.contains("/api-"))
            .map(|(k, v)| (k, v["metadata"]["ownerReferences"][0]["uid"].clone(), v["status"]["replicas"].clone())).collect();
        drop(g);
        assert_eq!(made.len(), 2, "{made:?}");
        for (k, owner, replicas) in &made {
            let d = if k.contains("/web-") { "deployments/default/web" } else { "deployments/default/api" };
            assert_eq!((owner, replicas), (&uid(d), &json!(2)), "{k}");
            assert_eq!(st.get(d).unwrap().value()["status"]["replicas"], 2);
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn endpoints_are_written_again_only_when_they_change() {
        let (st, dir) = bench_store();
        let labels = json!({"app": "x"});
        let eps = |n: usize| json!((0..n).map(|i| json!({"addresses": [format!("10.0.0.{i}")], "conditions": {"ready": true}, "nodeName": null})).collect::<Vec<_>>());
        let k = "endpointslices/default/x-1";
        st.write_async(|g| drop(g.put(k, json!({"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice", "addressType": "IPv4", "metadata": {"name": "x-1", "uid": "u", "labels": labels}, "endpoints": eps(2), "ports": []}))));
        let now = st.get(k).unwrap();
        let e2 = eps(2).to_string();
        assert!(republished_raw(k, &now, &labels, &[("endpoints", &e2), ("ports", "[]")]).is_none());
        let mut esc = String::new();
        push_json_str(&mut esc, "a\"\u{e9}\n");
        assert_eq!(esc, serde_json::to_string("a\"\u{e9}\n").unwrap());
        // Another address, another label, a list that was not there: the rest of it stays.
        for (labels, n, ports) in [(json!({"app": "x"}), 3, "ports"), (json!({"app": "y"}), 2, "ports"), (json!({"app": "x"}), 2, "others")] {
            let en = eps(n).to_string();
            let r = republished_raw(k, &now, &labels, &[("endpoints", &en), (ports, "[]")]).unwrap();
            let v = st.write_async(|g| g.put_ready(k, r).0.value());
            assert_eq!((&v["metadata"]["labels"], &v["endpoints"], &v[ports]), (&labels, &eps(n), &json!([])));
            assert_eq!((&v["kind"], &v["addressType"], &v["metadata"]["uid"]), (&json!("EndpointSlice"), &json!("IPv4"), &json!("u")));
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn the_services_a_slice_names() {
        let own = |raw: &str, name: &str| raw.contains(&format!("\"kubernetes.io/service-name\":\"{name}\"")) && raw.contains("endpointslice-controller.k8s.io");
        let slice = |labels: Value, annotations: Value| json!({"metadata": {"name": "s", "labels": labels, "annotations": annotations}, "addressType": "IPv4", "endpoints": []}).to_string();
        let managed = "endpointslice.kubernetes.io/managed-by";
        let texts = [
            slice(json!({"kubernetes.io/service-name": "web", managed: "endpointslice-controller.k8s.io"}), Value::Null),
            slice(json!({"kubernetes.io/service-name": "web"}), Value::Null),
            slice(json!({"kubernetes.io/service-name": "web", managed: "endpointslicemirroring-controller.k8s.io"}), Value::Null),
            slice(json!({"kubernetes.io/service-name": "web-2", managed: "endpointslice-controller.k8s.io"}), json!({"kubernetes.io/service-name": "db", "note": "\"kubernetes.io/service-name\":\"quoted\""})),
            slice(json!({managed: "endpointslice-controller.k8s.io"}), Value::Null),
            "\"kubernetes.io/service-name\":\"kubernetes.io/service-name\":\"odd\" endpointslice-controller.k8s.io".to_string(),
        ];
        for raw in &texts {
            for name in ["web", "web-2", "db", "we", "quoted", "odd", "kubernetes.io/service-name", ""] {
                assert_eq!(slice_services(raw).iter().any(|n| &**n == name), own(raw, name), "{name} in {raw}");
            }
        }
    }

    #[test]
    fn a_slice_changed_by_another_is_made_again_and_its_own_write_is_not_looked_into() {
        let (st, dir) = bench_store();
        kwok_nodes(&st, 1);
        let mut c = Ctl::new(st.clone());
        c.resync();
        st.write_async(|g| {
            for name in ["a1", "a2"] {
                let p = json!({"metadata": {"name": name, "labels": {"app": "a"}}, "spec": {"containers": [{"name": "c", "image": "i"}], "tolerations": [{"operator": "Exists"}]}});
                api::create(g, obj::res("pods"), "default", p).unwrap();
            }
            api::create(g, obj::res("services"), "default", json!({"metadata": {"name": "web", "labels": {"tier": "front"}}, "spec": {"selector": {"app": "a"}, "ports": [{"port": 80}]}})).unwrap();
        });
        pump(&mut c);
        run_pods(&st, usize::MAX);
        // The pods' change is taken in and the endpoints made; the slice's event comes back,
        // and asks for nothing more.
        settle(&st);
        let evs = c.take(false).unwrap();
        c.digest(evs);
        assert_eq!(c.dirty_svc.len(), 1);
        c.reconcile();
        settle(&st);
        let evs = c.take(false).unwrap();
        assert!(evs.iter().any(|(_, _, k, _)| k.starts_with("endpointslices/default/web-")));
        c.digest(evs);
        assert!(c.dirty_svc.is_empty(), "{:?}", c.dirty_svc);
        pump(&mut c);
        let slices = || -> Vec<(Arc<str>, Value)> { st.lock().list("endpointslices/default/web-").map(|(k, o)| (k.clone(), o.value())).collect() };
        let before = slices();
        assert_eq!((before.len(), before[0].1["endpoints"].as_array().map(Vec::len)), (1, Some(2)));
        // The service's labels are theirs too, and follow when they change.
        let labels = || {
            let ep = st.lock().value("endpoints/default/web").unwrap();
            (ep["metadata"]["labels"].clone(), slices()[0].1["metadata"]["labels"].clone())
        };
        let want = |tier: &str| (json!({"tier": tier, "endpoints.kubernetes.io/managed-by": "kib"}),
            json!({"tier": tier, "kubernetes.io/service-name": "web", "endpointslice.kubernetes.io/managed-by": "endpointslice-controller.k8s.io"}));
        assert_eq!(labels(), want("front"));
        for tier in ["back", "front"] {
            st.write_async(|g| {
                let mut v = g.value("services/default/web").unwrap();
                v["metadata"]["labels"]["tier"] = json!(tier);
                g.put("services/default/web", v);
            });
            pump(&mut c);
            assert_eq!(labels(), want(tier));
        }
        // Emptied by someone else, then deleted: made again as it was.
        let sk = before[0].0.clone();
        st.write_async(|g| {
            let mut v = g.value(&sk).unwrap();
            v["endpoints"] = json!([]);
            g.put(&sk, v);
        });
        pump(&mut c);
        assert_eq!(slices()[0].1["endpoints"], before[0].1["endpoints"]);
        st.write_async(|g| drop(g.del(&sk)));
        pump(&mut c);
        let after = slices();
        assert_eq!((after.len(), &after[0].0, &after[0].1["endpoints"], &after[0].1["ports"]), (1, &sk, &before[0].1["endpoints"], &before[0].1["ports"]));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The events up to version `rv` taken in, and no more: what the loop gets of what is
    /// written, its own writes among it, while a slow disk is only at that version.
    fn digest_up_to(c: &mut Ctl, rv: u64) {
        settle(&c.st);
        let mut evs = c.take(false).expect("the events are all there");
        evs.truncate(evs.len() - (c.cursor - rv) as usize);
        c.cursor = rv;
        c.digest(evs);
    }

    /// What did not fit is queued again, as the loop does every few seconds.
    fn queue_unschedulable(c: &mut Ctl) {
        for k in std::mem::take(&mut c.unschedulable) {
            if c.queued.insert(k.clone()) {
                c.pending.push_back(k);
            }
        }
    }

    fn small_node(name: &str, cpu: &str) -> Value {
        json!({"metadata": {"name": name}, "status": {"allocatable": {"cpu": cpu, "memory": "8Gi", "pods": "110"},
            "conditions": [{"type": "Ready", "status": "True", "lastHeartbeatTime": util::now()}]}})
    }

    fn replica_set(name: &str, replicas: usize, spec: Value) -> Value {
        json!({"metadata": {"name": name}, "spec": {"replicas": replicas, "selector": {"matchLabels": {"app": name}},
            "template": {"metadata": {"labels": {"app": name}}, "spec": spec}}})
    }

    /// Seen on servers with a slow disk: ten pods of 850m, a node of two CPUs, four of them put
    /// there; five of 600m, a node of one, two of them there. The events of the pods' creation
    /// came after their placement: the index had them without a node again, and their node free
    /// for the round that followed.
    #[test]
    fn the_late_events_of_new_pods_do_not_free_the_node_they_were_put_on() {
        for (cpu, request, replicas, fit, gang) in [("2", 850, 10, 2, false), ("2", 850, 10, 2, true), ("1", 600, 5, 1, false)] {
            let case = format!("{replicas} pods of {request}m on {cpu} CPUs, gang {gang}");
            let (st, dir) = bench_store();
            let mut spec = json!({"containers": [{"name": "c", "image": "i", "resources": {"requests": {"cpu": format!("{request}m")}}}]});
            if gang {
                spec["schedulingGroup"] = json!({"podGroupName": "g"});
            }
            st.write_async(|g| {
                api::create(g, obj::res("nodes"), "", small_node("n1", cpu)).unwrap();
                api::create(g, obj::res("podgroups"), "default", json!({"metadata": {"name": "g"}, "spec": {"schedulingPolicy": {"gang": {"minCount": 2}}}})).unwrap();
                api::create(g, obj::res("replicasets"), "default", replica_set("web", replicas, spec)).unwrap();
            });
            let bound = || st.lock().list("pods/default/").filter(|(_, o)| o.node.is_some()).count();
            let mut c = Ctl::new(st.clone());
            c.resync();
            // Made, and placed in the next round, before any of their events is there.
            c.reconcile();
            let made = st.lock().rv;
            c.schedule();
            assert_eq!(bound(), fit, "{case}");
            // Then the events of their creation, not yet those of their binding.
            digest_up_to(&mut c, made);
            queue_unschedulable(&mut c);
            c.schedule();
            assert_eq!(bound(), fit, "{case}");
            // Everything there: nothing changes, and nothing is left to wait for.
            pump(&mut c);
            queue_unschedulable(&mut c);
            pump(&mut c);
            assert_eq!((bound(), c.nodes["n1"].pods, c.nodes["n1"].cpu), (fit, fit as u64, fit as u64 * request), "{case}");
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    /// A pod that changed while it was being placed is not written: the index takes it back
    /// from its change, whichever events were still to come, and it is placed again.
    #[test]
    fn a_pod_that_changed_while_it_was_placed_is_placed_again() {
        for whole in [false, true] {
            let (st, dir) = bench_store();
            st.write_async(|g| {
                api::create(g, obj::res("nodes"), "", small_node("n1", "2")).unwrap();
                api::create(g, obj::res("replicasets"), "default", replica_set("web", 2, json!({"containers": [{"name": "c", "image": "i", "resources": {"requests": {"cpu": "850m"}}}]}))).unwrap();
            });
            let mut c = Ctl::new(st.clone());
            c.resync();
            c.reconcile();
            let made = st.lock().rv;
            let cands: Vec<(Cand, Plan)> = c.pending.drain(..).map(|k| {
                let o = st.get(&k).unwrap();
                (Cand { p: Pod::of(&o.value()), pod: o.value(), k, o }, Plan::Search)
            }).collect();
            c.queued.clear();
            let changed = cands[0].0.k.clone();
            let mut writes = Vec::new();
            c.settle(cands, &[], &mut writes);
            assert_eq!(c.nodes["n1"].pods, 2);
            st.write_async(|g| {
                let mut p = g.value(&changed).unwrap();
                p["metadata"]["annotations"] = json!({"a": "b"});
                g.put(&changed, p);
            });
            c.commit(writes, whole);
            let bound = || st.lock().list("pods/default/").filter(|(_, o)| o.node.is_some()).count();
            assert_eq!(bound(), if whole { 0 } else { 1 });
            // The creations' events alone first: whatever the index then says of the pod left
            // out, the one that was bound is counted.
            digest_up_to(&mut c, made);
            assert!(c.nodes["n1"].pods >= bound() as u64);
            pump(&mut c);
            assert_eq!((bound(), c.nodes["n1"].pods, c.nodes["n1"].cpu), (2, 2, 1700), "whole {whole}");
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    /// A pod removed and made again under its name: the late event of the first one's deletion
    /// does not take the second one out of the index, nor is the second taken for the first.
    #[test]
    fn a_pod_made_again_under_its_name_is_a_new_one() {
        let (st, dir) = bench_store();
        st.write_async(|g| {
            let ss = json!({"metadata": {"name": "db"}, "spec": {"replicas": 1, "serviceName": "db", "selector": {"matchLabels": {"app": "db"}},
                "template": {"metadata": {"labels": {"app": "db"}}, "spec": {"containers": [{"name": "c", "image": "i", "resources": {"requests": {"cpu": "850m"}}}]}}}});
            api::create(g, obj::res("statefulsets"), "default", ss).unwrap();
        });
        let mut c = Ctl::new(st.clone());
        c.resync();
        pump(&mut c);
        let k = "pods/default/db-0";
        let uid = || s(&st.lock().value(k).unwrap()["metadata"]["uid"]).to_string();
        let first = uid();
        // By the controllers: gone (it had no node), then made again, before any event.
        c.remove(k, &DelOpts::default());
        let gone = st.lock().rv;
        c.reconcile();
        let second = uid();
        assert_ne!(first, second);
        digest_up_to(&mut c, gone);
        assert_eq!(c.pods.get(k).map(|p| p.uid.to_string()), Some(second.clone()));
        c.reconcile();
        assert!(c.retry_ss.is_empty(), "its name was not free: it was there");
        pump(&mut c);
        assert_eq!((uid(), c.pods[k].uid.to_string()), (second.clone(), second));
        // By another, once placed: the third waits for a node and gets one.
        st.write_async(|g| api::create(g, obj::res("nodes"), "", small_node("n1", "1")).unwrap());
        pump(&mut c);
        queue_unschedulable(&mut c);
        c.schedule();
        assert_eq!(c.nodes["n1"].pods, 1);
        st.write_async(|g| {
            let mut p = g.value(k).unwrap();
            g.del(k);
            p["metadata"]["uid"] = json!("third");
            p["spec"].as_object_mut().unwrap().remove("nodeName");
            g.put(k, p);
        });
        pump(&mut c);
        let p = st.lock().value(k).unwrap();
        assert_eq!((s(&p["metadata"]["uid"]), s(&p["spec"]["nodeName"])), ("third", "n1"));
        assert_eq!((&*c.pods[k].uid, c.nodes["n1"].pods), ("third", 1));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A pod given an owner just before it is placed, which the controllers learn as they
    /// place it: it goes with that owner.
    #[test]
    fn what_changed_of_a_pod_before_it_was_placed_is_not_lost() {
        let (st, dir) = bench_store();
        st.write_async(|g| {
            api::create(g, obj::res("configmaps"), "default", json!({"metadata": {"name": "owner"}})).unwrap();
            api::create(g, obj::res("pods"), "default", json!({"metadata": {"name": "p"}, "spec": {"containers": [{"name": "c", "image": "i"}]}})).unwrap();
        });
        let mut c = Ctl::new(st.clone());
        c.resync();
        st.write_async(|g| {
            api::create(g, obj::res("nodes"), "", small_node("n1", "2")).unwrap();
        });
        let there = st.lock().rv;
        digest_up_to(&mut c, there);
        st.write_async(|g| {
            let uid = g.value("configmaps/default/owner").unwrap()["metadata"]["uid"].clone();
            let mut p = g.value("pods/default/p").unwrap();
            p["metadata"]["ownerReferences"] = json!([{"apiVersion": "v1", "kind": "ConfigMap", "name": "owner", "uid": uid}]);
            g.put("pods/default/p", p);
        });
        c.schedule();
        pump(&mut c);
        assert_eq!(st.lock().value("pods/default/p").unwrap()["spec"]["nodeName"], "n1");
        st.write_async(|g| drop(g.del("configmaps/default/owner")));
        pump(&mut c);
        assert!(st.lock().value("pods/default/p").is_none_or(|p| !p["metadata"]["deletionTimestamp"].is_null()));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A pod's node says it is ready.
    fn make_ready(st: &Store, k: &str) {
        st.write_async(|g| {
            let mut p = g.value(k).unwrap();
            p["status"]["phase"] = json!("Running");
            p["status"]["conditions"].as_array_mut().unwrap().push(json!({"type": "Ready", "status": "True", "lastTransitionTime": util::now()}));
            g.put(k, p);
        });
    }

    /// The keys of the pods of that `app` label, but for those being deleted.
    fn staying(st: &Store, app: &str) -> Vec<String> {
        st.lock().list("pods/default/").map(|(k, o)| (k, o.value())).filter(|(_, p)| p["metadata"]["labels"]["app"] == app && p["metadata"]["deletionTimestamp"].is_null())
            .map(|(k, _)| k.to_string()).collect()
    }

    /// One replica fewer: the newest pod goes. It became ready just before, which the
    /// controllers learn after: it is still going, and no other goes in its place.
    #[test]
    fn a_late_event_of_a_pod_let_go_does_not_have_another_go() {
        let (st, dir) = bench_store();
        st.write_async(|g| {
            api::create(g, obj::res("nodes"), "", small_node("n1", "2")).unwrap();
            api::create(g, obj::res("replicasets"), "default", replica_set("web", 3, json!({"containers": [{"name": "c", "image": "i"}]}))).unwrap();
        });
        let mut c = Ctl::new(st.clone());
        c.resync();
        pump(&mut c);
        let mut pods = staying(&st, "web");
        let newest = pods.pop().unwrap();
        st.write_async(|g| {
            let mut p = g.value(&newest).unwrap();
            p["metadata"]["creationTimestamp"] = json!(util::stamp(util::unix() + 60));
            g.put(&newest, p);
            let mut rs = g.value("replicasets/default/web").unwrap();
            rs["spec"]["replicas"] = json!(2);
            g.put("replicasets/default/web", rs);
        });
        let scaled = st.lock().rv;
        digest_up_to(&mut c, scaled);
        make_ready(&st, &newest);
        let ready = st.lock().rv;
        c.reconcile();
        assert_eq!(staying(&st, "web"), pods);
        digest_up_to(&mut c, ready);
        c.reconcile();
        assert_eq!(staying(&st, "web"), pods, "another was let go");
        pump(&mut c);
        assert_eq!(staying(&st, "web"), pods);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A pod alone, and a replica set of one that adopts it. The pod changed just before it was
    /// adopted, which the controllers learn after: it is still the replica, and no other is made.
    #[test]
    fn a_late_event_of_a_pod_adopted_does_not_have_another_made() {
        let (st, dir) = bench_store();
        let spec = json!({"containers": [{"name": "c", "image": "i"}]});
        st.write_async(|g| {
            api::create(g, obj::res("nodes"), "", small_node("n1", "2")).unwrap();
            api::create(g, obj::res("pods"), "default", json!({"metadata": {"name": "alone", "labels": {"app": "web"}}, "spec": spec})).unwrap();
        });
        let mut c = Ctl::new(st.clone());
        c.resync();
        pump(&mut c);
        st.write_async(|g| api::create(g, obj::res("replicasets"), "default", replica_set("web", 1, spec)).unwrap());
        let there = st.lock().rv;
        digest_up_to(&mut c, there);
        make_ready(&st, "pods/default/alone");
        let ready = st.lock().rv;
        c.reconcile();
        assert_eq!(st.lock().value("pods/default/alone").unwrap()["metadata"]["ownerReferences"][0]["name"], "web");
        digest_up_to(&mut c, ready);
        c.reconcile();
        assert_eq!(staying(&st, "web"), ["pods/default/alone"], "another was made");
        pump(&mut c);
        assert_eq!(staying(&st, "web"), ["pods/default/alone"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_pod_that_asks_for_devices_by_claim_waits_and_says_why() {
        let (st, dir) = bench_store();
        st.write_async(|g| {
            let node = json!({"metadata": {"name": "n1"}, "status": {"allocatable": {"cpu": "1", "memory": "1Gi", "pods": "10"},
                "conditions": [{"type": "Ready", "status": "True", "lastHeartbeatTime": util::now()}]}});
            api::create(g, obj::res("nodes"), "", node).unwrap();
            for (name, claims) in [("gpu", json!([{"name": "gpu", "resourceClaimName": "one"}])), ("plain", Value::Null)] {
                let p = json!({"metadata": {"name": name}, "spec": {"resourceClaims": claims, "containers": [{"name": "c", "image": "i"}]}});
                api::create(g, obj::res("pods"), "default", p).unwrap();
            }
        });
        let mut c = Ctl::new(st.clone());
        c.resync();
        c.schedule();
        let pod = |name: &str| st.get(&key("pods", "default", name)).unwrap().value();
        assert_eq!(pod("plain")["spec"]["nodeName"], "n1");
        let held = pod("gpu");
        assert_eq!(held["spec"]["nodeName"], Value::Null);
        assert_eq!(held["status"]["conditions"][0]["reason"], "Unschedulable");
        assert!(s(&held["status"]["conditions"][0]["message"]).starts_with("0/1 nodes are available: the pod names ResourceClaims"), "{}", held["status"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn room_a_preemption_made_is_kept_for_its_pod() {
        let (st, dir) = bench_store();
        st.write_async(|g| {
            let node = json!({"metadata": {"name": "n1"}, "status": {"allocatable": {"cpu": "1", "memory": "1Gi", "pods": "10"},
                "conditions": [{"type": "Ready", "status": "True", "lastHeartbeatTime": util::now()}]}});
            api::create(g, obj::res("nodes"), "", node).unwrap();
        });
        let mut c = Ctl::new(st.clone());
        c.resync();
        let make = |name: &str, priority: i64| {
            st.write_async(|g| {
                let p = json!({"metadata": {"name": name}, "spec": {"priority": priority, "containers": [{"name": "c", "image": "i", "resources": {"requests": {"cpu": "800m"}}}]}});
                api::create(g, obj::res("pods"), "default", p).unwrap();
            })
        };
        let pod = |name: &str| st.get(&key("pods", "default", name)).map(|o| o.value()).unwrap_or(Value::Null);
        // What did not fit is tried again, as the loop does every few seconds.
        let retry = |c: &mut Ctl| {
            for k in std::mem::take(&mut c.unschedulable) {
                if c.queued.insert(k.clone()) {
                    c.pending.push_back(k);
                }
            }
            pump(c);
        };
        make("low", 0);
        pump(&mut c);
        run_pods(&st, usize::MAX);
        pump(&mut c);
        assert_eq!(pod("low")["spec"]["nodeName"], "n1");
        // One of a higher priority that fits nowhere: the lower one is marked and deleted,
        // and the node named as the one it waits for.
        make("high", 100);
        pump(&mut c);
        let low = pod("low");
        assert!(!low["metadata"]["deletionTimestamp"].is_null());
        assert!(low["status"]["conditions"].as_array().unwrap().iter().any(|x| x["type"] == "DisruptionTarget" && x["reason"] == "PreemptionByScheduler"));
        assert_eq!((pod("high")["status"]["nominatedNodeName"].clone(), pod("high")["spec"]["nodeName"].clone()), (json!("n1"), Value::Null));
        // The lower one gone, another of a lower priority than the one waiting does not take its room.
        st.write_async(|g| drop(g.del("pods/default/low")));
        make("mid", 50);
        pump(&mut c);
        assert_eq!(pod("mid")["spec"]["nodeName"], Value::Null);
        assert!(s(&pod("mid")["status"]["conditions"][0]["message"]).contains("Insufficient cpu"), "{}", pod("mid")["status"]);
        retry(&mut c);
        assert_eq!((pod("high")["spec"]["nodeName"].clone(), pod("mid")["spec"]["nodeName"].clone()), (json!("n1"), Value::Null));
        assert_eq!(c.nodes["n1"].pods, 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_pod_bound_is_in_the_index_as_before_but_for_its_node() {
        let pod = json!({"metadata": {"name": "p", "uid": "u", "labels": {"a": "b"}, "creationTimestamp": "2026-12-12T09:58:20Z", "annotations": {"batch.kubernetes.io/job-completion-index": "3"},
            "ownerReferences": [{"uid": "o", "controller": true, "kind": "Job", "name": "j"}]},
            "spec": {"priority": 7, "hostname": "h", "subdomain": "d", "containers": [{"name": "c", "image": "i", "ports": [{"name": "http", "containerPort": 80, "hostPort": 8080}],
                "resources": {"requests": {"cpu": "250m", "memory": "64Mi", "example.com/foo": "2"}}}]},
            "status": {"phase": "Pending", "nominatedNodeName": "n0", "conditions": [{"type": "PodScheduled", "status": "False", "reason": "Unschedulable", "message": "0/1 nodes are available"}]}});
        let mut bound = pod.clone();
        api::bound(&mut bound, "n1");
        assert_eq!(Pod::of(&bound), Pod { node: Some("n1".into()), ..Pod::of(&pod) });
        assert_eq!(obj::requests(&pod["spec"]), (Pod::of(&pod).cpu, Pod::of(&pod).mem));
    }

    /// Pods of different constraints, one after the other, each on a node that suits it; on a
    /// few nodes (every node looked at for each pod) and on many (the sharded search).
    #[test]
    fn pods_of_mixed_constraints_go_where_they_fit() {
        for (nodes, pods) in [(6, 40), (600, 400)] {
            let (st, dir) = bench_store();
            st.write_async(|g| {
                for i in 0..nodes {
                    // By thirds: zone a, zone b (every other one tainted), no zone (the first not ready).
                    let mut node = json!({"metadata": {"name": format!("n{i:03}"), "labels": {}}, "spec": {},
                        "status": {"allocatable": {"cpu": "8", "memory": "8Gi", "pods": "1000"}, "conditions": [{"type": "Ready", "status": if i == 2 { "False" } else { "True" }, "lastHeartbeatTime": util::now()}]}});
                    match i % 3 {
                        0 => node["metadata"]["labels"]["zone"] = json!("a"),
                        1 => {
                            node["metadata"]["labels"]["zone"] = json!("b");
                            if i % 2 == 0 {
                                node["spec"]["taints"] = json!([{"key": "dedicated", "value": "x", "effect": "NoSchedule"}]);
                            }
                        }
                        _ => {}
                    }
                    api::create(g, obj::res("nodes"), "", node).unwrap();
                }
            });
            let mut c = Ctl::new(st.clone());
            c.resync();
            st.write_async(|g| {
                for i in 0..pods {
                    let mut p = json!({"metadata": {"name": format!("p{i:03}")}, "spec": {"containers": [{"name": "c", "image": "i", "resources": {"requests": {"cpu": "10m"}}}]}});
                    match i % 5 {
                        0 => p["spec"]["nodeSelector"] = json!({"zone": "a"}),
                        1 => p["spec"]["nodeSelector"] = json!({"zone": "b"}),
                        2 => {
                            p["spec"]["nodeSelector"] = json!({"zone": "b"});
                            p["spec"]["tolerations"] = json!([{"key": "dedicated", "operator": "Exists"}]);
                        }
                        3 => p["spec"]["affinity"] = json!({"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [{"matchExpressions": [{"key": "zone", "operator": "DoesNotExist"}]}]}}}),
                        _ => p["spec"]["nodeSelector"] = json!({"zone": "c"}),
                    }
                    api::create(g, obj::res("pods"), "default", p).unwrap();
                }
            });
            pump(&mut c);
            let g = st.lock();
            let node_of = |name: &str| g.value(&key("nodes", "", name)).unwrap();
            let mut tainted_used = false;
            for i in 0..pods {
                let p = g.value(&key("pods", "default", &format!("p{i:03}"))).unwrap();
                let on = s(&p["spec"]["nodeName"]);
                if i % 5 == 4 {
                    // Nowhere to go: why, every node counted once.
                    let others = nodes - 1;
                    assert_eq!(on, "", "p{i:03}");
                    let c = p["status"]["conditions"].as_array().unwrap().iter().find(|c| c["type"] == "PodScheduled").unwrap();
                    assert_eq!(s(&c["message"]), format!("0/{nodes} nodes are available: 1 node(s) were not ready, {others} node(s) didn't match Pod's node affinity/selector."));
                    continue;
                }
                assert!(!on.is_empty(), "p{i:03} of {pods} on {nodes} nodes");
                let n = node_of(on);
                let (zone, taints) = (s(&n["metadata"]["labels"]["zone"]), n["spec"]["taints"].as_array().map_or(0, Vec::len));
                assert_ne!(on, "n002");
                match i % 5 {
                    0 => assert_eq!((zone, taints), ("a", 0)),
                    1 => assert_eq!((zone, taints), ("b", 0)),
                    2 => {
                        assert_eq!(zone, "b");
                        tainted_used |= taints > 0;
                    }
                    _ => assert_eq!((zone, taints), ("", 0)),
                }
            }
            assert!(tainted_used);
            drop(g);
            // The index counts on each node what the store says is bound there.
            let bound = st.lock().list("pods/default/").filter(|(_, o)| o.node.is_some()).count() as u64;
            assert_eq!((c.nodes.values().map(|n| n.pods).sum::<u64>(), bound), (pods as u64 * 4 / 5, pods as u64 * 4 / 5));
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    #[test]
    fn a_failed_job_pod_is_replaced_after_a_backoff_so_the_others_can_finish() {
        // The conformance test "with successPolicy succeededIndexes rule should succeeded even
        // when some indexes remain pending": index 1 fails at once, index 0 succeeds after
        // pulling its image. Replaced at once, index 1 used its six retries before index 0 ran.
        let (st, dir) = bench_store();
        let job = |name: &str| json!({"metadata": {"name": name}, "spec": {"parallelism": 2, "completions": 5, "backoffLimit": 6, "completionMode": "Indexed",
            "successPolicy": {"rules": [{"succeededIndexes": "0"}]},
            "template": {"spec": {"restartPolicy": "Never", "containers": [{"name": "c", "image": "busybox"}]}}}});
        st.write_async(|g| {
            api::create(g, obj::res("jobs"), "default", job("sp")).unwrap();
            api::create(g, obj::res("jobs"), "default", job("old")).unwrap();
        });
        let mut c = Ctl::new(st.clone());
        c.resync();
        pump(&mut c);
        let pods = |prefix: &str| st.lock().list("pods/default/").filter(|(k, _)| k.starts_with(&format!("pods/default/{prefix}"))).map(|(k, o)| (k.to_string(), o.value())).collect::<Vec<_>>();
        let end = |prefix: &str, phase: &str, ago: i64| {
            let (k, mut p) = pods(prefix).into_iter().find(|(_, p)| p["status"]["phase"] != "Failed").unwrap();
            p["status"]["phase"] = json!(phase);
            p["status"]["containerStatuses"] = json!([{"name": "c", "state": {"terminated": {"exitCode": if phase == "Failed" { 1 } else { 0 }, "finishedAt": util::stamp(util::unix() - ago)}}}]);
            st.write_async(|g| drop(g.put(&k, p)));
        };
        assert_eq!((pods("sp-0-").len(), pods("sp-1-").len()), (1, 1));
        // Index 1 fails: no new pod for it for 10 s.
        end("sp-1-", "Failed", 0);
        pump(&mut c);
        assert_eq!(pods("sp-1-").len(), 1);
        let due = c.job_backoff["jobs/default/sp"] - util::unix();
        assert!((9..=10).contains(&due), "{due}");
        let j = st.lock().value("jobs/default/sp").unwrap();
        assert_eq!((j["status"]["failed"].clone(), j["status"]["conditions"].clone()), (json!(1), Value::Null));
        // Index 0 succeeds meanwhile: the success policy is met.
        end("sp-0-", "Succeeded", 0);
        pump(&mut c);
        let j = st.lock().value("jobs/default/sp").unwrap();
        assert_eq!(j["status"]["conditions"][0]["type"], "SuccessCriteriaMet");
        assert!(!c.job_backoff.contains_key("jobs/default/sp"));
        // A failure longer ago than the backoff: replaced at once.
        end("old-1-", "Failed", 20);
        pump(&mut c);
        assert_eq!(pods("old-1-").len(), 2);
        use batch::backoff_delay;
        assert_eq!((backoff_delay(0), backoff_delay(1), backoff_delay(2), backoff_delay(6), backoff_delay(7), backoff_delay(40)), (0, 10, 20, 320, 600, 600));
        drop(st);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_gang_is_bound_whole_or_not_at_all() {
        let (st, dir) = bench_store();
        let node = |name: &str| json!({"metadata": {"name": name}, "status": {"allocatable": {"cpu": "2", "memory": "8Gi", "pods": "110"},
            "conditions": [{"type": "Ready", "status": "True", "lastHeartbeatTime": util::now()}]}});
        let pod = |name: &str, group: Option<&str>| {
            let mut p = json!({"metadata": {"name": name}, "spec": {"containers": [{"name": "c", "image": "i", "resources": {"requests": {"cpu": "1500m"}}}]}});
            if let Some(g) = group {
                p["spec"]["schedulingGroup"] = json!({"podGroupName": g});
            }
            p
        };
        st.write_async(|g| {
            for n in ["n0", "n1"] {
                api::create(g, obj::res("nodes"), "", node(n)).unwrap();
            }
            for n in ["p0", "p1"] {
                api::create(g, obj::res("pods"), "default", pod(n, Some("g"))).unwrap();
            }
        });
        let mut c = Ctl::new(st.clone());
        c.resync();
        pump(&mut c);
        let on = |n: &str| st.lock().value(&key("pods", "default", n)).map(|p| s(&p["spec"]["nodeName"]).to_string()).unwrap();
        let why = |n: &str| st.lock().value(&key("pods", "default", n)).unwrap()["status"]["conditions"].as_array().unwrap().iter()
            .find(|c| c["type"] == "PodScheduled").map(|c| s(&c["message"]).to_string()).unwrap();
        let group_cond = || st.lock().value("podgroups/default/g").unwrap()["status"]["conditions"][0].clone();
        // No PodGroup yet: the pods wait for it.
        assert_eq!((on("p0"), why("p0")), (String::new(), "pod group \"g\" does not exist yet".to_string()));
        st.write_async(|g| api::create(g, obj::res("podgroups"), "default", json!({"metadata": {"name": "g"}, "spec": {"schedulingPolicy": {"gang": {"minCount": 3}}}})).unwrap());
        pump(&mut c);
        // Two pods of the three it needs.
        assert_eq!(why("p1"), "pod group \"g\" waits for its pods: 2 of minCount 3 exist");
        assert_eq!((group_cond()["status"].clone(), group_cond()["reason"].clone()), (json!("False"), json!("Unschedulable")));
        // The third: brings the other two, but two nodes hold only two of them.
        st.write_async(|g| api::create(g, obj::res("pods"), "default", pod("p2", Some("g"))).unwrap());
        pump(&mut c);
        for n in ["p0", "p1", "p2"] {
            assert_eq!(on(n), "", "{n}");
            assert_eq!(why(n), "0/2 nodes are available: 2 Insufficient cpu. pod group \"g\" needs 3 more pods placed at once (minCount 3, 0 scheduled): 2 fit.");
        }
        assert_eq!(c.nodes.values().map(|n| n.pods).sum::<u64>(), 0);
        // A third node: all three at once, one on each, and the group scheduled.
        st.write_async(|g| api::create(g, obj::res("nodes"), "", node("n2")).unwrap());
        pump(&mut c);
        for k in std::mem::take(&mut c.unschedulable) {
            if c.queued.insert(k.clone()) {
                c.pending.push_back(k);
            }
        }
        pump(&mut c);
        let mut nodes: Vec<String> = ["p0", "p1", "p2"].iter().map(|n| on(n)).collect();
        nodes.sort();
        assert_eq!(nodes, ["n0", "n1", "n2"]);
        assert_eq!((group_cond()["status"].clone(), group_cond()["reason"].clone()), (json!("True"), json!("Scheduled")));
        // minCount reached: another pod of the group is placed alone, as any pod.
        st.write_async(|g| api::create(g, obj::res("pods"), "default", pod("p3", Some("g"))).unwrap());
        pump(&mut c);
        assert_eq!((on("p3"), why("p3")), (String::new(), "0/3 nodes are available: 3 Insufficient cpu.".to_string()));
        // The group's pods are known as its own; a pod of no group costs nothing there.
        st.write_async(|g| api::create(g, obj::res("pods"), "default", pod("loner", None)).unwrap());
        pump(&mut c);
        assert_eq!(c.groups.len(), 1);
        assert_eq!(c.groups["default/g"].len(), 4);
        // A basic PodGroup: its pods are placed one by one.
        st.write_async(|g| {
            api::create(g, obj::res("podgroups"), "default", json!({"metadata": {"name": "b"}, "spec": {"schedulingPolicy": {"basic": {}}}})).unwrap();
            api::create(g, obj::res("nodes"), "", node("n3")).unwrap();
            api::create(g, obj::res("pods"), "default", pod("b0", Some("b"))).unwrap();
        });
        pump(&mut c);
        assert_eq!(on("b0"), "n3");
        drop(st);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn workloads_and_pod_groups_are_checked() {
        let (st, dir) = bench_store();
        let mk = |res: &str, o: Value| st.write(|g| api::create(g, obj::res(res), "default", o).map(|_| ()).map_err(|e| s(&e.1["message"]).to_string())).unwrap();
        assert_eq!(mk("podgroups", json!({"metadata": {"name": "g"}, "spec": {"schedulingPolicy": {"gang": {"minCount": 0}}}})).unwrap_err(),
            "PodGroup \"g\" is invalid: spec.schedulingPolicy.gang.minCount: Invalid value: 0: must be greater than or equal to 1");
        assert_eq!(mk("podgroups", json!({"metadata": {"name": "g"}, "spec": {"schedulingPolicy": {}}})).unwrap_err(),
            "PodGroup \"g\" is invalid: spec.schedulingPolicy: Invalid value: \"\": must specify one of: `basic`, `gang`");
        mk("podgroups", json!({"metadata": {"name": "g"}, "spec": {"schedulingPolicy": {"gang": {"minCount": 2}}, "workloadRef": {"workloadName": "w", "templateName": "workers"}}})).unwrap();
        assert!(mk("workloads", json!({"metadata": {"name": "w"}, "spec": {"podGroupTemplates": [{"name": "a", "schedulingPolicy": {"basic": {}}}, {"name": "a", "schedulingPolicy": {"basic": {}, "gang": {"minCount": 1}}}]}})).unwrap_err()
            .contains("spec.podGroupTemplates[1].name: Duplicate value: \"a\", spec.podGroupTemplates[1].schedulingPolicy: Invalid value: \"{basic, gang}\": must specify exactly one of: `basic`, `gang`"));
        mk("workloads", json!({"metadata": {"name": "w"}, "spec": {"podGroupTemplates": [{"name": "workers", "schedulingPolicy": {"gang": {"minCount": 2}}}]}})).unwrap();
        assert!(mk("pods", json!({"metadata": {"name": "p"}, "spec": {"schedulingGroup": {"podGroupName": "Not_A_Name"}, "containers": [{"name": "c", "image": "i"}]}})).unwrap_err()
            .contains("spec.schedulingGroup.podGroupName: Invalid value: \"Not_A_Name\""));
        // A gang's minCount may change, not the policy nor the template.
        let cur = st.lock().value("podgroups/default/g").unwrap();
        let mut new = cur.clone();
        new["spec"]["schedulingPolicy"]["gang"]["minCount"] = json!(4);
        assert!(crate::valid::immutable("podgroups", &new, &cur).is_ok());
        new["spec"]["workloadRef"]["templateName"] = json!("other");
        assert_eq!(crate::valid::immutable("podgroups", &new, &cur).unwrap_err(), "spec.workloadRef: Invalid value: null: field is immutable");
        let mut basic = cur.clone();
        basic["spec"]["schedulingPolicy"] = json!({"basic": {}});
        assert_eq!(crate::valid::immutable("podgroups", &basic, &cur).unwrap_err(), "spec.schedulingPolicy.basic: Invalid value: null: field is immutable");
        let pod = json!({"spec": {"schedulingGroup": {"podGroupName": "g"}}});
        assert_eq!(crate::valid::immutable("pods", &json!({"spec": {}}), &pod).unwrap_err(), "spec.schedulingGroup: Invalid value: null: field is immutable");
        let w = st.lock().value("workloads/default/w").unwrap();
        let mut more = w.clone();
        more["spec"]["podGroupTemplates"].as_array_mut().unwrap().push(json!({"name": "extra", "schedulingPolicy": {"basic": {}}}));
        assert_eq!(crate::valid::immutable("workloads", &more, &w).unwrap_err(), "spec.podGroupTemplates[1]: Forbidden: item may not be added");
        drop(st);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// An owner is deleted, and what it owned given to another or to none before the controllers
    /// come to it: what was acknowledged stays. Left with the dead owner, it goes.
    #[test]
    fn what_was_given_away_outlives_its_old_owner() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        let cm = |g: &mut crate::store::Inner, name: &str, owners: &[&Value]| {
            let refs: Vec<Value> = owners.iter().map(|o| json!({"apiVersion": "v1", "kind": "ConfigMap", "name": o["metadata"]["name"], "uid": o["metadata"]["uid"]})).collect();
            api::create(g, obj::res("configmaps"), "default", json!({"metadata": {"name": name, "ownerReferences": refs}})).unwrap().value()
        };
        let new = st.write_async(|g| {
            let (old, new) = (cm(g, "old", &[]), cm(g, "new", &[]));
            for name in ["moved", "freed", "left"] {
                cm(g, name, &[&old]);
            }
            cm(g, "shared", &[&old, &new]);
            new
        });
        pump(&mut c);
        let to_new = json!([{"apiVersion": "v1", "kind": "ConfigMap", "name": "new", "uid": new["metadata"]["uid"]}]);
        let give = |g: &mut crate::store::Inner, name: &str, refs: &Value| {
            let k = key("configmaps", "default", name);
            let mut v = g.value(&k).unwrap();
            v["metadata"]["ownerReferences"] = refs.clone();
            g.put(&k, v);
        };
        st.write_async(|g| {
            g.del("configmaps/default/old");
            give(g, "moved", &to_new);
            give(g, "freed", &json!([]));
        });
        pump(&mut c);
        let left: Vec<String> = st.lock().list("configmaps/default/").map(|(k, _)| obj::split_key(k).1.to_string()).filter(|n| n != "kube-root-ca.crt").collect();
        assert_eq!(left, ["freed", "moved", "new", "shared"]);
        assert_eq!(st.lock().value("configmaps/default/shared").unwrap()["metadata"]["ownerReferences"], to_new);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn events_are_taken_in_by_their_uid_alone_unless_they_have_owners() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        let (plain, owned, owner_gone) = st.write_async(|g| {
            let cm = api::create(g, obj::res("configmaps"), "default", json!({"metadata": {"name": "owner"}})).unwrap().value();
            let ev = |name: &str, owner: Option<&Value>| {
                let mut e = json!({"metadata": {"name": name}, "involvedObject": {"kind": "Pod", "namespace": "default", "name": "p"}, "reason": "Tested", "message": "ownerReferences in a message: \"none\"", "type": "Normal"});
                if let Some(u) = owner {
                    e["metadata"]["ownerReferences"] = json!([{"apiVersion": "v1", "kind": "ConfigMap", "name": "owner", "uid": u}]);
                }
                e
            };
            (api::create(g, obj::res("events"), "default", ev("plain", None)).unwrap(), api::create(g, obj::res("events"), "default", ev("owned", Some(&cm["metadata"]["uid"]))).unwrap(),
                api::create(g, obj::res("events"), "default", ev("stray", Some(&json!("no-such-owner")))).unwrap())
        });
        assert!(matches!(Seen::of("events/default/plain", &plain), Seen::Bare(uid) if *uid == *s(&plain.value()["metadata"]["uid"])));
        assert!(matches!(Seen::of("events/default/owned", &owned), Seen::Other(_)));
        assert!(matches!(Seen::of("configmaps/default/owner", &plain), Seen::Other(_)));
        pump(&mut c);
        assert_eq!(c.owners_of.len(), 2);
        // The owner gone, its Event goes with it; the others stay.
        c.remove("configmaps/default/owner", &DelOpts::default());
        pump(&mut c);
        let left: Vec<String> = st.lock().list("events/default/").map(|(k, _)| k.to_string()).collect();
        assert_eq!(left, ["events/default/plain", "events/default/stray"]);
        // What lost its owner while the controllers were away goes when they start again.
        drop(owner_gone);
        let mut c = Ctl::new(st.clone());
        c.resync();
        pump(&mut c);
        let left: Vec<String> = st.lock().list("events/default/").map(|(k, _)| k.to_string()).collect();
        assert_eq!(left, ["events/default/plain"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn endpoints_are_taken_in_by_their_metadata() {
        let slice = json!({"metadata": {"name": "web-abc", "namespace": "default", "uid": "u", "resourceVersion": "7", "labels": {"kubernetes.io/service-name": "web"},
            "ownerReferences": [{"kind": "Service", "name": "web", "uid": "s"}]}, "addressType": "IPv4", "endpoints": [{"addresses": ["10.0.0.1"]}], "ports": []});
        for k in ["endpointslices/default/web-abc", "endpoints/default/web"] {
            let Seen::Other(v) = Seen::of(k, &crate::store::Obj::new(slice.to_string().into(), None)) else { panic!("{k}") };
            assert_eq!(v, json!({"metadata": slice["metadata"]}));
        }
        // Anything else whole; and one without metadata as it is read whole: with none.
        let Seen::Other(v) = Seen::of("services/default/web", &crate::store::Obj::new(slice.to_string().into(), None)) else { panic!() };
        assert_eq!(v, slice);
        let Seen::Other(v) = Seen::of("endpoints/default/web", &crate::store::Obj::new("{\"subsets\":[]}".into(), None)) else { panic!() };
        assert!(v["metadata"].is_null() && owner_uids(&v).is_empty());
    }

    #[test]
    fn jobs_and_namespaces_due_are_found_by_the_clock() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        let job = |name: &str, spec: Value, done: Option<i64>| {
            st.write_async(|g| {
                let mut j = json!({"metadata": {"name": name}, "spec": {"template": {"spec": {"restartPolicy": "Never", "containers": [{"name": "c", "image": "i"}]}}}});
                obj::merge(&mut j["spec"], &spec, false);
                let mut j = api::create(g, obj::res("jobs"), "default", j).unwrap().value();
                if let Some(ago) = done {
                    j["status"] = json!({"conditions": [{"type": "Complete", "status": "True", "lastTransitionTime": util::stamp(util::unix() - ago)}]});
                    g.put(&key("jobs", "default", name), j);
                }
            })
        };
        job("plain", json!({}), Some(600));
        job("expired", json!({"ttlSecondsAfterFinished": 60}), Some(600));
        job("fresh", json!({"ttlSecondsAfterFinished": 3600}), Some(600));
        job("deadline", json!({"activeDeadlineSeconds": 3600, "suspend": true}), None);
        job("running", json!({"suspend": true}), None);
        st.write_async(|g| {
            for ns in ["going", "staying"] {
                api::create(g, obj::res("namespaces"), "", json!({"metadata": {"name": ns}})).unwrap();
            }
            api::create(g, obj::res("configmaps"), "going", json!({"metadata": {"name": "held", "finalizers": ["example.com/hold"]}})).unwrap();
            api::delete(g, obj::res("namespaces"), "namespaces//going", &DelOpts::default()).unwrap();
        });
        pump(&mut c);
        assert!(c.dirty_rs.is_empty() && c.dirty_ns.is_empty());
        c.tick();
        // The one past its time-to-live is gone; the one with a deadline is looked at again,
        // and the namespace being deleted.
        let left: Vec<String> = st.lock().list("jobs/default/").map(|(k, _)| k.to_string()).collect();
        assert_eq!(left, ["jobs/default/deadline", "jobs/default/fresh", "jobs/default/plain", "jobs/default/running"]);
        assert_eq!(c.dirty_rs.iter().cloned().collect::<Vec<_>>(), ["jobs/default/deadline"]);
        assert!(c.dirty_ns.contains("going") && !c.dirty_ns.contains("staying"), "{:?}", c.dirty_ns);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_round_s_parts_on_threads_keep_their_order() {
        for n in [0, 1, 63, 64, 65, 100, 255, 511, 512, 2000] {
            let items: Vec<usize> = (0..n).collect();
            let want: Vec<usize> = items.iter().map(|i| i * 3).collect();
            assert_eq!(par_map(&items, |i| i * 3), want, "{n}");
            assert_eq!(par_map_into(items, |i| i * 3), want, "{n}");
        }
    }

    #[test]
    fn taints_and_tolerations() {
        let taint = json!({"key": "kwok.x-k8s.io/node", "value": "fake", "effect": "NoSchedule"});
        assert!(tolerates(&json!([{"key": "kwok.x-k8s.io/node", "operator": "Exists", "effect": "NoSchedule"}]), &taint));
        assert!(tolerates(&json!([{"key": "kwok.x-k8s.io/node", "value": "fake"}]), &taint));
        assert!(tolerates(&json!([{"operator": "Exists"}]), &taint));
        assert!(!tolerates(&json!([{"key": "kwok.x-k8s.io/node", "value": "real"}]), &taint));
        assert!(!tolerates(&Value::Null, &taint));
    }

    #[test]
    fn node_affinity() {
        let labels: HashMap<String, String> = [("zone".to_string(), "a".to_string()), ("size".to_string(), "8".to_string())].into();
        let t = |e: Value| json!([{"matchExpressions": [e]}]);
        assert!(node_terms_match(&t(json!({"key": "zone", "operator": "In", "values": ["a", "b"]})), "n", &labels));
        assert!(!node_terms_match(&t(json!({"key": "zone", "operator": "NotIn", "values": ["a"]})), "n", &labels));
        assert!(node_terms_match(&t(json!({"key": "size", "operator": "Gt", "values": ["4"]})), "n", &labels));
        assert!(node_terms_match(&json!([{"matchFields": [{"key": "metadata.name", "operator": "In", "values": ["n"]}]}]), "n", &labels));
        assert!(node_terms_match(&Value::Null, "n", &labels));
    }

    #[test]
    fn template_hashes_are_stable_and_safe() {
        let a = template_hash(&json!({"spec": {"containers": [{"image": "a"}]}}));
        assert_eq!(a, template_hash(&json!({"spec": {"containers": [{"image": "a"}]}})));
        assert_ne!(a, template_hash(&json!({"spec": {"containers": [{"image": "b"}]}})));
        assert!(obj::valid_name(&a, true));
    }

    #[test]
    fn a_daemonset_waits_for_its_old_pod_to_be_gone() {
        let (st, dir) = bench_store();
        kwok_nodes(&st, 1);
        let mut c = Ctl::new(st.clone());
        c.resync();
        st.write_async(|g| {
            api::create(g, obj::res("daemonsets"), "default", json!({"metadata": {"name": "agent"}, "spec": {"selector": {"matchLabels": {"app": "agent"}},
                "template": {"metadata": {"labels": {"app": "agent"}}, "spec": {"tolerations": [{"operator": "Exists"}], "containers": [{"name": "c", "image": "one"}]}}}})).unwrap();
        });
        pump(&mut c);
        let pods = || -> Vec<(String, Value)> { st.lock().list("pods/default/").map(|(k, o)| (k.to_string(), o.value())).collect() };
        let first = pods();
        assert_eq!(first.len(), 1);
        let old = first[0].0.clone();
        // It runs; then the image changes: told to stop, it takes its time.
        st.write_async(|g| {
            let mut p = g.value(&old).unwrap();
            p["status"] = json!({"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}]});
            g.put(&old, p);
        });
        pump(&mut c);
        st.write_async(|g| {
            let mut d = g.value("daemonsets/default/agent").unwrap();
            d["spec"]["template"]["spec"]["containers"][0]["image"] = json!("two");
            g.put("daemonsets/default/agent", d);
        });
        for _ in 0..3 {
            pump(&mut c);
        }
        let during = pods();
        assert!(during.len() == 1 && during[0].0 == old && !during[0].1["metadata"]["deletionTimestamp"].is_null(), "{during:?}");
        // Gone: the new one is made.
        st.write_async(|g| drop(g.del(&old)));
        pump(&mut c);
        let after = pods();
        assert!(after.len() == 1 && after[0].0 != old && after[0].1["spec"]["containers"][0]["image"] == "two", "{after:?}");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn workloads_that_opted_in_roll_out_when_their_configuration_changes() {
        let (st, dir) = bench_store();
        kwok_nodes(&st, 1);
        let mut c = Ctl::new(st.clone());
        c.resync();
        let spec = json!({"tolerations": [{"operator": "Exists"}], "volumes": [{"name": "s", "secret": {"secretName": "creds"}}],
            "containers": [{"name": "c", "image": "i", "env": [{"name": "X", "valueFrom": {"configMapKeyRef": {"name": "conf", "key": "x"}}},
                {"name": "Y", "valueFrom": {"configMapKeyRef": {"name": "maybe", "key": "y", "optional": true}}}]}]});
        let workload = |name: &str, opt_in: bool| {
            let mut d = json!({"metadata": {"name": name}, "spec": {"replicas": 1, "selector": {"matchLabels": {"app": name}},
                "template": {"metadata": {"labels": {"app": name}}, "spec": spec}}});
            if opt_in {
                d["metadata"]["annotations"] = json!({config::OPT_IN: "true"});
            }
            d
        };
        st.write_async(|g| {
            api::create(g, obj::res("configmaps"), "default", json!({"metadata": {"name": "conf"}, "data": {"x": "1"}})).unwrap();
            api::create(g, obj::res("configmaps"), "default", json!({"metadata": {"name": "other"}, "data": {"x": "1"}})).unwrap();
            api::create(g, obj::res("secrets"), "default", json!({"metadata": {"name": "creds"}, "data": {"p": "cA=="}})).unwrap();
            api::create(g, obj::res("deployments"), "default", workload("web", true)).unwrap();
            api::create(g, obj::res("deployments"), "default", workload("plain", false)).unwrap();
            api::create(g, obj::res("statefulsets"), "default", workload("db", true)).unwrap();
            api::create(g, obj::res("daemonsets"), "default", workload("agent", true)).unwrap();
        });
        pump(&mut c);
        let hash_of = |k: &str| st.get(k).unwrap().value()["spec"]["template"]["metadata"]["annotations"][config::HASH].clone();
        let rs_count = |name: &str| st.lock().list("replicasets/default/").filter(|(k, _)| k.starts_with(&format!("replicasets/default/{name}-"))).count();
        let first = hash_of("deployments/default/web");
        assert!(first.is_string(), "the hash is in the template");
        assert_eq!(hash_of("statefulsets/default/db"), first);
        assert_eq!(hash_of("daemonsets/default/agent"), first);
        // Without the annotation, nothing changes.
        assert!(hash_of("deployments/default/plain").is_null());
        let ss_rev = || st.get("statefulsets/default/db").unwrap().value()["status"]["updateRevision"].clone();
        let (rev0, gen0) = (ss_rev(), st.get("deployments/default/web").unwrap().value()["metadata"]["generation"].clone());
        // An unrelated ConfigMap changes: nothing rolls.
        st.write_async(|g| {
            let mut o = g.value("configmaps/default/other").unwrap();
            o["data"]["x"] = json!("2");
            g.put("configmaps/default/other", o);
        });
        pump(&mut c);
        assert_eq!(hash_of("deployments/default/web"), first);
        assert_eq!(rs_count("web"), 1);
        // One it refers to changes: each rolls out, as any change of its template.
        st.write_async(|g| {
            let mut o = g.value("configmaps/default/conf").unwrap();
            o["data"]["x"] = json!("2");
            g.put("configmaps/default/conf", o);
        });
        pump(&mut c);
        let second = hash_of("deployments/default/web");
        assert_ne!(second, first);
        assert_eq!((hash_of("statefulsets/default/db"), hash_of("daemonsets/default/agent")), (second.clone(), second.clone()));
        assert_eq!(rs_count("web"), 2, "a new ReplicaSet for the new template");
        assert_eq!(st.get("deployments/default/web").unwrap().value()["metadata"]["generation"].as_i64(), gen0.as_i64().map(|g| g + 1));
        assert_ne!(ss_rev(), rev0, "a new StatefulSet revision");
        // The optional ConfigMap shows up, then the Secret goes: both count.
        st.write_async(|g| drop(api::create(g, obj::res("configmaps"), "default", json!({"metadata": {"name": "maybe"}, "data": {"y": "1"}})).unwrap()));
        pump(&mut c);
        let third = hash_of("deployments/default/web");
        assert_ne!(third, second);
        st.write_async(|g| drop(g.del("secrets/default/creds")));
        pump(&mut c);
        assert_ne!(hash_of("deployments/default/web"), third);
        // The workload's own status writes hash nothing again.
        assert!(c.dirty_cfg.is_empty());
        assert_eq!(c.cfg_index.get("configmaps/default/conf").map(|s| s.len()), Some(3));
        assert!(!c.cfg_index.contains_key("configmaps/default/other"));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn volumes_go_where_claims_dir_said_when_they_were_made() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        let mut path = |name: &str| {
            let claim = json!({"metadata": {"name": name}, "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "1Gi"}}}});
            st.write_async(|g| drop(api::create(g, obj::res("persistentvolumeclaims"), "default", claim).unwrap()));
            pump(&mut c);
            let volume = st.get(&format!("persistentvolumeclaims/default/{name}")).unwrap().value()["spec"]["volumeName"].clone();
            let path = s(&st.get(&key("persistentvolumes", "", s(&volume))).unwrap().value()["spec"]["local"]["path"]).to_string();
            path.strip_suffix(&format!("_{}", s(&volume))).expect("a directory of its own").to_string()
        };
        let class = || st.get(&key("storageclasses", "", "standard")).unwrap().value();
        // Not set: as ever, and nothing written in the class.
        claims_in(&st, None);
        assert_eq!(path("a"), "/var/lib/kib/claims/default/a");
        assert!(class()["parameters"].is_null());
        // Set: the class says it to the nodes, the volumes made since are there; those before stay.
        claims_in(&st, Some("/data/claims"));
        assert_eq!(class()["parameters"][CLAIMS_PARAM], "/data/claims");
        assert_eq!(path("b"), "/data/claims/default/b");
        let first = st.get("persistentvolumeclaims/default/a").unwrap().value()["spec"]["volumeName"].clone();
        assert_eq!(st.get(&key("persistentvolumes", "", s(&first))).unwrap().value()["spec"]["local"]["path"], json!(format!("/var/lib/kib/claims/default/a_{}", s(&first))));
        // Taken back.
        claims_in(&st, None);
        assert_eq!(path("c"), "/var/lib/kib/claims/default/c");
        for bad in ["data", "", "/", "/data/../etc"] {
            assert!(set_claims_dir(bad).is_err(), "{bad:?}");
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn statefulset_claims_follow_their_templates_in_place() {
        let (st, dir) = bench_store();
        kwok_nodes(&st, 1);
        let mut c = Ctl::new(st.clone());
        c.resync();
        let claim = |name: &str, class: Option<&str>, size: &str| {
            let mut c = json!({"metadata": {"name": name}, "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": size}}}});
            if let Some(class) = class {
                c["spec"]["storageClassName"] = json!(class);
            }
            c
        };
        let ss = json!({"metadata": {"name": "db", "annotations": {apps::CLAIM_UPDATE_POLICY: "InPlace"}}, "spec": {"replicas": 2, "podManagementPolicy": "Parallel",
            "selector": {"matchLabels": {"app": "db"}}, "template": {"metadata": {"labels": {"app": "db"}}, "spec": {"tolerations": [{"operator": "Exists"}], "containers": [{"name": "c", "image": "i"}]}},
            "volumeClaimTemplates": [claim("data", Some("fast"), "1Gi"), claim("logs", None, "1Gi")]}});
        st.write_async(|g| {
            api::create(g, obj::res("storageclasses"), "", json!({"metadata": {"name": "fast"}, "provisioner": "kib.io/local", "allowVolumeExpansion": true})).unwrap();
            api::create(g, obj::res("statefulsets"), "default", ss).unwrap();
        });
        pump(&mut c);
        let pvc = |n: &str| st.get(&format!("persistentvolumeclaims/default/{n}")).unwrap().value();
        let size = |n: &str| pvc(n)["spec"]["resources"]["requests"]["storage"].clone();
        assert_eq!((size("data-db-0"), size("data-db-1"), size("logs-db-1")), (json!("1Gi"), json!("1Gi"), json!("1Gi")));
        let set = |data: Value, logs: Value, in_place: bool| {
            st.write_async(|g| {
                let mut v = g.value("statefulsets/default/db").unwrap();
                v["spec"]["volumeClaimTemplates"] = json!([data, logs]);
                if !in_place {
                    v["metadata"]["annotations"] = json!({});
                }
                g.put("statefulsets/default/db", v);
            });
        };
        let condition = || st.get("statefulsets/default/db").unwrap().value()["status"]["conditions"].as_array().into_iter().flatten()
            .find(|c| c["type"] == "VolumeClaimUpdateBlocked").map(|c| c["reason"].clone());
        // Larger, with a label: the claims of the expandable class grow and get it; the others
        // cannot, which the StatefulSet says.
        let mut data = claim("data", Some("fast"), "2Gi");
        data["metadata"]["labels"] = json!({"tier": "hot"});
        set(data.clone(), claim("logs", None, "2Gi"), true);
        pump(&mut c);
        assert_eq!((size("data-db-0"), size("data-db-1")), (json!("2Gi"), json!("2Gi")));
        assert_eq!(pvc("data-db-1")["metadata"]["labels"]["tier"], "hot");
        assert_eq!((size("logs-db-0"), size("logs-db-1")), (json!("1Gi"), json!("1Gi")));
        assert_eq!(condition(), Some(json!("ExpansionNotAllowed")));
        let events = || st.lock().list("events/default/").filter(|(_, o)| o.raw.contains("ExpansionNotAllowed")).count();
        assert_eq!(events(), 1);
        // Smaller: never shrunk.
        set(claim("data", Some("fast"), "1Gi"), claim("logs", None, "1Gi"), true);
        pump(&mut c);
        assert_eq!(size("data-db-0"), json!("2Gi"));
        assert_eq!(condition(), Some(json!("ShrinkNotSupported")));
        // As they are: the condition goes.
        set(data.clone(), claim("logs", None, "1Gi"), true);
        pump(&mut c);
        assert_eq!(condition(), None);
        assert_eq!(events(), 1);
        // Without the policy (OnClaimDelete, the default), the claims are left alone.
        set(claim("data", Some("fast"), "3Gi"), claim("logs", None, "1Gi"), false);
        pump(&mut c);
        assert_eq!(size("data-db-0"), json!("2Gi"));
        // A claim of kib up to 0.5.71 says no class: it is of its volume's, not of today's default.
        st.write_async(|g| {
            let mut fast = g.value("storageclasses//fast").unwrap();
            fast["metadata"]["annotations"] = json!({"storageclass.kubernetes.io/is-default-class": "true"});
            g.put("storageclasses//fast", fast);
            let mut old = g.value("persistentvolumeclaims/default/logs-db-0").unwrap();
            old["spec"].as_object_mut().unwrap().remove("storageClassName");
            g.put("persistentvolumeclaims/default/logs-db-0", old);
            let mut v = g.value("statefulsets/default/db").unwrap();
            v["metadata"]["annotations"] = json!({apps::CLAIM_UPDATE_POLICY: "InPlace"});
            v["spec"]["volumeClaimTemplates"] = json!([data, claim("logs", None, "2Gi")]);
            g.put("statefulsets/default/db", v);
        });
        pump(&mut c);
        assert_eq!((size("logs-db-0"), condition()), (json!("1Gi"), Some(json!("ExpansionNotAllowed"))));
        assert_eq!(pvc("logs-db-0")["spec"]["storageClassName"], Value::Null);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn collect_rechecks_stored_owners_under_lock() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        // Create two ConfigMap owners (owner-a and owner-b) and dependents initially owned only by owner-a.
        let (uid_a, uid_b) = st.write(|g| {
            let a = api::create(g, obj::res("configmaps"), "default", json!({"metadata": {"name": "owner-a"}})).unwrap().value();
            let b = api::create(g, obj::res("configmaps"), "default", json!({"metadata": {"name": "owner-b"}})).unwrap().value();
            let ua = s(&a["metadata"]["uid"]).to_string();
            let ub = s(&b["metadata"]["uid"]).to_string();
            let ref_a = json!([{"apiVersion": "v1", "kind": "ConfigMap", "name": "owner-a", "uid": ua}]);
            for name in ["adopted", "shared", "disowned", "doomed"] {
                let p = json!({"metadata": {"name": name, "ownerReferences": ref_a}, "spec": {"containers": [{"name": "c", "image": "i"}]}});
                api::create(g, obj::res("pods"), "default", p).unwrap();
            }
            for name in ["cm-adopted", "cm-doomed"] {
                let cm = json!({"metadata": {"name": name, "ownerReferences": ref_a}});
                api::create(g, obj::res("configmaps"), "default", cm).unwrap();
            }
            (ua, ub)
        }).unwrap();
        pump(&mut c);
        // Ctl's cached index now records every dependent as having a single owner (`uid_a`).
        // Before `collect(&uid_a)` runs (simulating a concurrent owner change not yet digested by Ctl),
        // mutate the stored objects directly in the store:
        let ref_a = json!({"apiVersion": "v1", "kind": "ConfigMap", "name": "owner-a", "uid": uid_a});
        let ref_b = json!({"apiVersion": "v1", "kind": "ConfigMap", "name": "owner-b", "uid": uid_b});
        st.write(|g| {
            // `adopted` and `cm-adopted` changed owner from owner-a to live owner-b.
            for k in ["pods/default/adopted", "configmaps/default/cm-adopted"] {
                let mut v = g.value(k).unwrap();
                v["metadata"]["ownerReferences"] = json!([ref_b]);
                g.put(k, v);
            }
            // `shared` added live owner-b alongside owner-a.
            let mut shared = g.value("pods/default/shared").unwrap();
            shared["metadata"]["ownerReferences"] = json!([ref_a, ref_b]);
            g.put("pods/default/shared", shared);
            // `disowned` removed ownerReferences altogether.
            let mut disowned = g.value("pods/default/disowned").unwrap();
            disowned["metadata"].as_object_mut().unwrap().remove("ownerReferences");
            g.put("pods/default/disowned", disowned);
            // Delete owner-a itself.
            g.del("configmaps/default/owner-a");
        }).unwrap();
        // Run collect directly while Ctl's index still has the stale single-owner entries for `uid_a`.
        c.collect(&uid_a);
        // Wait for async store writes to land.
        st.write(|_| ()).unwrap();
        // Objects that changed owner, gained a live owner, or were disowned MUST survive.
        assert_eq!(st.get("pods/default/adopted").unwrap().value()["metadata"]["ownerReferences"], json!([ref_b]));
        assert_eq!(st.get("configmaps/default/cm-adopted").unwrap().value()["metadata"]["ownerReferences"], json!([ref_b]));
        assert_eq!(st.get("pods/default/shared").unwrap().value()["metadata"]["ownerReferences"], json!([ref_b]));
        assert!(st.get("pods/default/disowned").is_some());
        // Objects still solely owned by deleted owner-a MUST be deleted.
        assert!(st.get("pods/default/doomed").is_none());
        assert!(st.get("configmaps/default/cm-doomed").is_none());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn big_service_endpoints_coalesce_in_live_reconcile() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        st.write(|g| {
            let svc = json!({"metadata": {"name": "big"}, "spec": {"selector": {"app": "big"}, "ports": [{"port": 80}]}});
            api::create(g, obj::res("services"), "default", svc).unwrap();
            for i in 0..260 {
                let p = json!({"metadata": {"name": format!("p{i}"), "labels": {"app": "big"}},
                    "spec": {"nodeName": "n0", "containers": [{"name": "c", "image": "i"}]},
                    "status": {"phase": "Running", "podIP": format!("10.0.{}.{}", i / 200, i % 200 + 1),
                        "conditions": [{"type": "Ready", "status": "True"}]}});
                api::create(g, obj::res("pods"), "default", p).unwrap();
            }
        }).unwrap();
        let evs = c.take(false).unwrap();
        c.digest(evs);
        // First live reconcile publishes immediately (0 ms delay).
        c.reconcile_live();
        assert!(c.svc_deferred.is_empty());
        assert!(c.svc_pub.contains_key("services/default/big"));
        // Second dirty mark within 50 ms is deferred instead of rewriting immediately.
        c.dirty_svc.insert("services/default/big".into());
        c.reconcile_live();
        assert!(c.svc_deferred.contains_key("services/default/big"));
        // Once the deadline arrives, the next live reconcile flushes it.
        c.svc_pub.insert("services/default/big".into(), Instant::now() - Duration::from_millis(60));
        c.svc_deferred.insert("services/default/big".into(), Instant::now() - Duration::from_millis(1));
        c.reconcile_live();
        assert!(c.svc_deferred.is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }
}
