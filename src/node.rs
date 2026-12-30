//! The node agent, kib's kubelet. It registers its Node, renews its Lease,
//! follows the pods bound to it through a watch, runs them (with crun, or
//! only on paper when simulating, like kwok), and reports their status with
//! `PATCH pods/<name>/status`. It speaks the plain Kubernetes API, so it
//! joins a kib server or a real kube-apiserver alike.
use crate::client::{self, Api, Conn};
use crate::obj::{self, s};
use crate::pki::SERVING_ANNOTATION;
use crate::{k8s, rt, svc, util};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

pub struct Cfg {
    pub api: Api,
    pub name: String,
    pub dir: PathBuf,
    pub runtime: String,
    pub simulate: bool,
    pub max_pods: u64,
    pub labels: Vec<(String, String)>,
    pub taints: Vec<Value>,
    /// The address other nodes and the API server reach this one at.
    pub address: String,
    /// The port of the log server, kubelet's 10250.
    pub port: u16,
    /// Required on requests to the log server, when set.
    pub token: Option<String>,
    /// The node's own certificate, when it joined with a join key (join.rs); `api` shows it.
    pub identity: Option<Arc<crate::join::Identity>>,
    /// The API server's CA: client certificates it signed are taken by the log server too (as
    /// kube-apiserver presents one to kubelets).
    pub ca: Option<String>,
    /// The pod network of this node when the server assigns none.
    pub pod_cidr: Option<String>,
    /// The whole pod network, which is not masqueraded between nodes.
    pub cluster_cidr: String,
    /// The cluster's CNI network plugins, which then make the pods' networks (`--cni-conf-dir`).
    pub cni: Option<crate::cni::Cni>,
    /// The cluster DNS pods are given (`--cluster-dns`, kubelet's clusterDNS); kib's own runs without.
    pub cluster_dns: Option<String>,
    pub workers: usize,
    pub proxy: bool,
    /// Simulated nodes this agent stands for (`--nodes`): `name-00000`, `name-00001`, ...
    pub nodes: usize,
    /// The directory of the node's static pods (kubelet's staticPodPath), if any.
    pub static_pods: Option<PathBuf>,
    /// Host IDs for pods' user namespaces (`--userns-range FIRST:COUNT`), if given.
    pub userns_range: Option<String>,
    /// Device plugins (`--device-plugins`): kubelet's registration served, their resources the
    /// node's, their devices given to the containers asking for them. Off by default.
    pub device_plugins: bool,
}

enum Op {
    Status(Value),
    Delete(String),
}

/// Pod status updates and final deletions, sent by a few workers with their own connections.
/// Only the latest status of a pod is kept while it waits, and one update
/// per pod is in flight at a time, so they arrive in order.
pub struct Updates {
    q: Mutex<Queue>,
    cond: Condvar,
}

#[derive(Default)]
struct Queue {
    ops: HashMap<String, Op>,
    order: VecDeque<String>,
    flying: HashSet<String>,
}

impl Queue {
    fn put(&mut self, key: &str, op: Op) {
        let fresh = self.ops.insert(key.to_string(), op).is_none();
        if fresh && !self.flying.contains(key) {
            self.order.push_back(key.to_string());
        }
    }
}

impl Updates {
    pub fn new() -> Updates {
        Updates { q: Mutex::new(Queue::default()), cond: Condvar::new() }
    }

    fn push(&self, key: &str, op: Op) {
        let mut g = self.q.lock().unwrap_or_else(|e| e.into_inner());
        if matches!(g.ops.get(key), Some(Op::Delete(_))) {
            return;
        }
        g.put(key, op);
        self.cond.notify_one();
    }

    pub fn status(&self, key: &str, status: Value) {
        self.push(key, Op::Status(status));
    }

    /// Removes the pod for good once it stopped here; `uid` guards against a namesake made since.
    pub fn delete(&self, key: &str, uid: &str) {
        let mut g = self.q.lock().unwrap_or_else(|e| e.into_inner());
        g.put(key, Op::Delete(uid.to_string()));
        self.cond.notify_one();
    }

    fn work(&self, api: &Api) {
        let mut rested = true;
        loop {
            let (key, op) = {
                let mut g = self.q.lock().unwrap_or_else(|e| e.into_inner());
                loop {
                    if let Some(k) = g.order.pop_front() {
                        if let Some(op) = g.ops.remove(&k) {
                            g.flying.insert(k.clone());
                            rested = false;
                            break (k, op);
                        }
                        continue;
                    }
                    if !rested {
                        let (ng, waited) = self.cond.wait_timeout(g, Duration::from_secs(2)).unwrap_or_else(|e| e.into_inner());
                        g = ng;
                        if waited.timed_out() && g.order.is_empty() {
                            drop(g);
                            client::rest();
                            rested = true;
                            g = self.q.lock().unwrap_or_else(|e| e.into_inner());
                        }
                    } else {
                        g = self.cond.wait(g).unwrap_or_else(|e| e.into_inner());
                    }
                }
            };
            let (ns, name) = obj::split_key(&key);
            let path = format!("/api/v1/namespaces/{ns}/pods/{name}");
            let mut c = api.lent();
            let res = match &op {
                Op::Status(st) => c.call("PATCH", &format!("{path}/status"), "application/merge-patch+json", &status_patch(st)).map(drop),
                Op::Delete(uid) => {
                    let body = json!({"kind": "DeleteOptions", "apiVersion": "v1", "gracePeriodSeconds": 0, "preconditions": {"uid": uid}});
                    c.json("DELETE", &path, Some(&body)).map(drop)
                }
            };
            drop(c);
            let retry = match res {
                Ok(()) => {
                    trace!("node: pod {key}: {} sent", if matches!(op, Op::Status(_)) { "status" } else { "deletion" });
                    None
                }
                Err(e) if matches!(e.code, 404 | 409 | 422) => {
                    debug!("node: pod {key}: {} dropped: {e}", if matches!(op, Op::Status(_)) { "status" } else { "deletion" });
                    None
                }
                Err(e) => {
                    // The API not answering yet (a control plane's static pods start before it)
                    // is no news: said at debug; anything else, as a warning.
                    if e.code == 0 {
                        debug!("node: pod {key}: {e}; retrying");
                    } else {
                        warn!("node: pod {key}: {e}; retrying");
                    }
                    std::thread::sleep(Duration::from_millis(500));
                    Some(op)
                }
            };
            let mut g = self.q.lock().unwrap_or_else(|e| e.into_inner());
            g.flying.remove(&key);
            if let Some(op) = retry {
                if !g.ops.contains_key(&key) {
                    g.ops.insert(key.clone(), op);
                }
            }
            if g.ops.contains_key(&key) {
                g.order.push_back(key);
                self.cond.notify_one();
            }
        }
    }
}

/// The body of the merge patch that sets a pod's status, written straight from it.
fn status_patch(status: &Value) -> Vec<u8> {
    let mut body = Vec::with_capacity(1024);
    body.extend_from_slice(b"{\"status\":");
    let _ = serde_json::to_writer(&mut body, status);
    body.push(b'}');
    body
}

/// What runs the pods of this node.
pub trait Runner: Send + Sync {
    /// The pod changed, or is gone (`None`).
    fn sync(&self, key: &str, pod: Option<Value>);
    /// The log of a pod's container, for the log server: the file and whether the pod still runs.
    fn log(&self, ns: &str, name: &str, container: &str, previous: bool) -> Option<(PathBuf, bool)>;
    /// After the first list: take back what survived a restart, clear the rest.
    fn adopt(&self, pods: &[Value]);
    /// Sends a pod's status again (a static pod's mirror just made: what was sent before it was lost).
    fn report(&self, _key: &str) {}
    /// A command run in a pod's running container, its streams piped; `None` when it does not run here.
    fn exec(&self, _ns: &str, _pod: &str, _container: &str, _cmd: &[String], _stdin: bool) -> Option<std::process::Child> {
        None
    }
    /// A command run on a terminal in a pod's running container: the runtime's process, and
    /// the terminal's master side.
    fn exec_tty(&self, ns: &str, pod: &str, container: &str, _cmd: &[String]) -> Result<(std::process::Child, std::fs::File), String> {
        Err(format!("container {container} is not running in pod {ns}/{pod} on this node"))
    }
    /// What attaching to a running container takes; `None` when it does not run here.
    fn attach(&self, _ns: &str, _pod: &str, _container: &str) -> Option<Attach> {
        None
    }
    /// A connection to a port of a pod, made inside its network namespace (its localhost too).
    fn forward(&self, ns: &str, pod: &str, _port: u16) -> Result<std::net::TcpStream, String> {
        Err(format!("pod {ns}/{pod} does not run on this node"))
    }
    /// A running container checkpointed (CRIU), left running: the archive, or the HTTP code
    /// and why not.
    fn checkpoint(&self, ns: &str, pod: &str, container: &str) -> Result<PathBuf, (u16, String)> {
        Err((404, format!("container {container} is not running in pod {ns}/{pod} on this node")))
    }
    /// What the running containers use, for the metrics pages.
    fn usage(&self) -> Vec<crate::metrics::Usage> {
        Vec::new()
    }
    /// Each pod's ephemeral storage, as last measured, for the metrics pages and the Summary API.
    fn disk(&self) -> Vec<crate::metrics::PodDisk> {
        Vec::new()
    }
}

/// A running container to attach to: its log, followed from now on; its stdin FIFO when it has
/// one; whether that run goes on; and what the end of an attach does (stdinOnce: stdin ends).
pub struct Attach {
    pub log: PathBuf,
    pub stdin: Option<PathBuf>,
    /// The FIFO that takes a terminal's sizes (`columns rows`), for a container with `tty: true`.
    pub resize: Option<PathBuf>,
    pub running: Box<dyn Fn() -> bool + Send>,
    pub done: Box<dyn FnOnce() + Send>,
}

/// A node that runs nothing: its pods are Running as soon as they are bound to it.
struct Sim {
    up: Arc<Updates>,
    address: String,
    next: Mutex<u32>,
    base: u32,
}

impl Runner for Sim {
    fn sync(&self, key: &str, pod: Option<Value>) {
        let Some(p) = &pod else { return };
        if !p["metadata"]["deletionTimestamp"].is_null() {
            return self.up.delete(key, s(&p["metadata"]["uid"]));
        }
        if p["status"]["phase"] == "Running" || p["status"]["phase"] == "Succeeded" || p["status"]["phase"] == "Failed" {
            return;
        }
        let n = {
            let mut g = self.next.lock().unwrap_or_else(|e| e.into_inner());
            *g = g.wrapping_add(1);
            *g
        };
        let ip = self.base.wrapping_add(n);
        let ip = format!("{}.{}.{}.{}", ip >> 24, (ip >> 16) & 255, (ip >> 8) & 255, ip & 255);
        let now = util::now();
        let statuses: Vec<Value> = p["spec"]["containers"].as_array().into_iter().flatten().map(|c| json!({
            "name": c["name"], "image": c["image"], "imageID": "", "containerID": format!("kib://{}", util::hex(&util::random(8))),
            "ready": true, "started": true, "restartCount": 0, "state": {"running": {"startedAt": now}}})).collect();
        let truth = |t: &str| json!({"type": t, "status": "True", "lastProbeTime": null, "lastTransitionTime": now});
        self.up.status(key, json!({"phase": "Running", "hostIP": self.address, "hostIPs": [{"ip": self.address}], "podIP": ip, "podIPs": [{"ip": ip}],
            "startTime": now, "conditions": [truth("PodReadyToStartContainers"), truth("Initialized"), truth("Ready"), truth("ContainersReady"), truth("PodScheduled")],
            "containerStatuses": statuses, "qosClass": p["status"]["qosClass"]}));
    }

    fn log(&self, _: &str, _: &str, _: &str, _: bool) -> Option<(PathBuf, bool)> {
        None
    }

    fn adopt(&self, _: &[Value]) {}
}

fn meminfo() -> u64 {
    std::fs::read_to_string("/proc/meminfo").ok().and_then(|m| {
        m.lines().find(|l| l.starts_with("MemTotal:"))?.split_whitespace().nth(1)?.parse::<u64>().ok()
    }).unwrap_or(0) * 1024
}

fn read(f: &str) -> String {
    std::fs::read_to_string(f).unwrap_or_default().trim().to_string()
}

impl Cfg {
    /// A copy for one of many simulated nodes, before its name is set.
    fn shallow(&self) -> Cfg {
        Cfg { api: self.api.clone(), name: self.name.clone(), dir: self.dir.clone(), runtime: self.runtime.clone(), simulate: self.simulate,
            max_pods: self.max_pods, labels: self.labels.clone(), taints: self.taints.clone(), address: self.address.clone(), port: self.port,
            token: self.token.clone(), identity: self.identity.clone(), ca: self.ca.clone(), pod_cidr: None, cluster_cidr: self.cluster_cidr.clone(), cni: self.cni.clone(), cluster_dns: self.cluster_dns.clone(), workers: self.workers, proxy: false, nodes: 1, static_pods: None, userns_range: self.userns_range.clone(), device_plugins: false }
    }

    /// The Node's status as it is now; `before`: its conditions as the API has them, whose last
    /// transition stays while they do.
    fn status(&self, runtime_version: &str, before: &Value) -> Value {
        // A simulated node's conditions never change: since this process began.
        static BEGAN: std::sync::OnceLock<String> = std::sync::OnceLock::new();
        let now = util::now();
        let first = if self.simulate { BEGAN.get_or_init(util::now) } else { &now };
        let (cpu, mem) = if self.simulate {
            ("1000".to_string(), "4Ti".to_string())
        } else {
            let n = std::thread::available_parallelism().map_or(1, |n| n.get());
            (n.to_string(), format!("{}Ki", meminfo() / 1024))
        };
        let cond = |t: &str, st: &str, reason: &str, msg: &str| {
            let since = before.as_array().into_iter().flatten().find(|c| c["type"] == t && c["status"] == st).and_then(|c| c["lastTransitionTime"].as_str());
            json!({"type": t, "status": st, "reason": reason, "message": msg, "lastHeartbeatTime": now, "lastTransitionTime": since.unwrap_or(first)})
        };
        // The disk kib's directory is on, as kubelet reports its root filesystem's.
        let disk = if self.simulate { None } else { crate::oci::fs_bytes(&self.dir) };
        let storage = disk.map_or_else(|| "100Gi".to_string(), |b| format!("{}Ki", b / 1024));
        let resources = json!({"cpu": cpu, "memory": mem, "pods": self.max_pods.to_string(), "ephemeral-storage": storage});
        // The device plugins' resources: all their devices, the healthy ones allocatable.
        let (mut capacity, mut allocatable) = (resources.clone(), resources);
        for (name, all, healthy) in device_resources(self) {
            capacity[name.as_str()] = json!(all.to_string());
            allocatable[name.as_str()] = json!(healthy.to_string());
        }
        let kernel = read("/proc/sys/kernel/osrelease");
        let os = read("/etc/os-release").lines().find_map(|l| l.strip_prefix("PRETTY_NAME=")).unwrap_or("Linux").trim_matches('"').to_string();
        // Whole, like the rest of the status: what a kubelet left there before kib goes.
        let images = if self.simulate { json!([]) } else { crate::oci::listed(&self.dir.join("images")) };
        json!({
            "images": images,
            "conditions": [memory_pressure(&cond, self.simulate), disk_pressure(&cond, &self.dir, self.simulate),
                cond("PIDPressure", "False", "KubeletHasSufficientPID", "kib has sufficient PID available"),
                cond("Ready", "True", "KubeletReady", "kib is posting ready status")],
            "addresses": [{"type": "InternalIP", "address": self.address}, {"type": "Hostname", "address": self.name}],
            "capacity": capacity, "allocatable": allocatable, "volumesInUse": crate::volumes::in_use(),
            "daemonEndpoints": {"kubeletEndpoint": {"Port": self.port}},
            "nodeInfo": {"architecture": match std::env::consts::ARCH { "x86_64" => "amd64", "aarch64" => "arm64", a => a }, "operatingSystem": "linux",
                "kubeletVersion": k8s::node_version(), "kubeProxyVersion": k8s::node_version(),
                "containerRuntimeVersion": runtime_version, "kernelVersion": kernel, "osImage": os,
                "machineID": read("/etc/machine-id"), "systemUUID": read("/sys/class/dmi/id/product_uuid"), "bootID": read("/proc/sys/kernel/random/boot_id")},
        })
    }
}

/// memory.available, in bytes. The kernel's MemAvailable counts the page cache it can
/// reclaim as free, active or not; kubelet's capacity - (usage - inactive_file) counts the
/// active page cache as used, and finds pressure on a node merely busy with files
/// (kubernetes#43916). Under a cgroup limit (a node in a container, its cgroup namespace's
/// root), what is left of the limit, its page cache freed, when that is less.
fn memory_available(meminfo: &str, cgroup: Option<(u64, u64, u64)>) -> Option<u64> {
    let field = |k: &str| meminfo.lines().find_map(|l| l.strip_prefix(k)).and_then(|v| v.trim().trim_end_matches("kB").trim().parse::<u64>().ok()).map(|k| k * 1024);
    let avail = field("MemAvailable:")?;
    match cgroup {
        // memory.max, memory.current, and the page cache on its file lists (active_file and
        // inactive_file: tmpfs and shared memory are not on them, and cannot be reclaimed).
        Some((max, current, file)) => Some(avail.min(max.saturating_sub(current.saturating_sub(file)))),
        None => Some(avail),
    }
}

/// The limit, usage and page cache of the cgroup kib sees as its root, when it has a limit.
fn root_cgroup_memory() -> Option<(u64, u64, u64)> {
    let max = read("/sys/fs/cgroup/memory.max").trim().parse::<u64>().ok()?;
    let current = read("/sys/fs/cgroup/memory.current").trim().parse::<u64>().ok()?;
    let stat = read("/sys/fs/cgroup/memory.stat");
    let get = |k: &str| stat.lines().find_map(|l| l.strip_prefix(k)).and_then(|v| v.trim().parse::<u64>().ok()).unwrap_or(0);
    let file = get("active_file ") + get("inactive_file ");
    Some((max, current, file))
}

/// The kernel modules pods count on, loaded when they are not: after a reboot nothing else may
/// have. kube-proxy stops without nf_conntrack's sysctls (kubelet's own iptables rules load it),
/// and without kube-proxy no network plugin reaches the API.
fn kernel_modules() {
    let there = |m: &str| match m {
        "nf_conntrack" => std::path::Path::new("/proc/sys/net/netfilter/nf_conntrack_max").exists(),
        "br_netfilter" => std::path::Path::new("/proc/sys/net/bridge").exists(),
        _ => std::fs::read_to_string("/proc/filesystems").is_ok_and(|f| f.lines().any(|l| l.split_whitespace().last() == Some(m))),
    };
    for m in ["overlay", "br_netfilter", "nf_conntrack"] {
        if there(m) {
            continue;
        }
        let out = std::process::Command::new("modprobe").arg(m).output();
        if there(m) {
            info!("node: kernel module {m} loaded");
        } else {
            let why = out.map_or_else(|e| e.to_string(), |o| String::from_utf8_lossy(&o.stderr).trim().to_string());
            warn!("node: kernel module {m} is not loaded and cannot be ({why}): load it on the host");
        }
    }
}

/// The device plugins' resources of a node running them: name, devices, healthy devices.
fn device_resources(cfg: &Cfg) -> Vec<(String, usize, usize)> {
    match crate::devices::get() {
        Some(m) if cfg.device_plugins && !cfg.simulate => m.capacity(),
        _ => Vec::new(),
    }
}

/// Posts the device plugins' resources as soon as they change (the heartbeat posts the whole
/// status once a minute only): a plugin registering, devices turning unhealthy, a plugin gone.
fn device_status(cfg: Arc<Cfg>) {
    let Some(m) = crate::devices::get() else { return };
    let mut c = cfg.api.conn();
    let path = format!("/api/v1/nodes/{}/status", cfg.name);
    let mut seen = 0;
    // At once the first time: the resources whose plugin is not back yet are 0.
    let mut wait = Duration::ZERO;
    loop {
        seen = m.wait_change(seen, wait);
        wait = Duration::from_secs(60);
        let (mut capacity, mut allocatable) = (json!({}), json!({}));
        for (name, all, healthy) in device_resources(&cfg) {
            capacity[name.as_str()] = json!(all.to_string());
            allocatable[name.as_str()] = json!(healthy.to_string());
        }
        if capacity.as_object().is_some_and(|o| o.is_empty()) {
            continue;
        }
        loop {
            match c.merge_patch(&path, &json!({"status": {"capacity": capacity, "allocatable": allocatable}})) {
                Ok(_) => {
                    debug!("node {}: device resources posted: {allocatable}", cfg.name);
                    break;
                }
                Err(e) => {
                    debug!("node {}: device resources: {e}; retrying", cfg.name);
                    c = cfg.api.conn();
                    std::thread::sleep(Duration::from_secs(2));
                }
            }
        }
    }
}

/// MemoryPressure as kubelet's hard eviction threshold sees it: less than 100Mi available
/// (memory_available: the page cache is not counted as used).
fn memory_pressure(cond: &dyn Fn(&str, &str, &str, &str) -> Value, simulate: bool) -> Value {
    match memory_available(&read("/proc/meminfo"), root_cgroup_memory()) {
        Some(b) if !simulate && b < 100 << 20 => cond("MemoryPressure", "True", "KubeletHasInsufficientMemory", "kib has insufficient memory available"),
        _ => cond("MemoryPressure", "False", "KubeletHasSufficientMemory", "kib has sufficient memory available"),
    }
}

/// DiskPressure as kubelet's sees it: less than 10 % of the filesystem holding kib's directory
/// available (the image GC frees what it can from 85 % used).
fn disk_pressure(cond: &dyn Fn(&str, &str, &str, &str) -> Value, dir: &std::path::Path, simulate: bool) -> Value {
    match crate::oci::used_percent(dir) {
        Some(p) if !simulate && p > 90 => cond("DiskPressure", "True", "KubeletHasDiskPressure", "kib has disk pressure"),
        _ => cond("DiskPressure", "False", "KubeletHasNoDiskPressure", "kib has no disk pressure"),
    }
}

/// Sends the Node's status; its conditions then, as the API has them. A strategic merge, as
/// kubelet's: the conditions others keep on the Node (NetworkUnavailable, a network plugin's)
/// stay beside these.
fn post_status(cfg: &Cfg, c: &mut Conn, runtime_version: &str, before: &Value) -> Result<Value, client::Failure> {
    ask_version(cfg, c);
    let mut node = c.strategic_patch(&format!("/api/v1/nodes/{}/status", cfg.name), &json!({"status": cfg.status(runtime_version, before)}))?;
    if !cfg.simulate {
        crate::volumes::asked(&node);
    }
    Ok(node["status"]["conditions"].take())
}

/// Reads the API server's version before the node says its own, which is never newer (k8s.rs):
/// with every whole status, so an upgrade of the control plane is followed within a minute. Each
/// of its servers when there are several. Thousands of simulated nodes share one answer.
fn ask_version(cfg: &Cfg, c: &mut Conn) {
    if cfg.simulate && k8s::server_known() {
        return;
    }
    let answers = if cfg.api.several() {
        cfg.api.ask_each("/version")
    } else {
        // Not answering: nor will it take the status, which says so.
        let answer = c.json("GET", "/version", None).map_err(|e| debug!("node {}: the API server's version: {e}", cfg.name));
        vec![(cfg.api.origin(), answer.ok())]
    };
    if k8s::heard(&answers) {
        let said: Vec<&str> = answers.iter().map(|(_, v)| v.as_ref().map_or("no answer", |v| s(&v["gitVersion"]))).collect();
        info!("node {}: the API server is {}: this node says {}", cfg.name, said.join(", "), k8s::node_version());
    }
}

/// The node's name: the one given, else the machine's; in lower case, as kubelet makes it. The
/// name of a Node is a DNS one: a machine called ALEX (Windows' names are in capitals, and WSL
/// takes them) would have its Node, and no CSINode.
pub fn name_of(given: Option<&str>, hostname: &str) -> Result<String, String> {
    let from = given.unwrap_or(hostname).trim();
    let name = from.to_lowercase();
    if !crate::obj::valid_name(&name, false) {
        return Err(format!("the node's name \"{from}\" is not a valid one (lower case letters, digits, '-' and '.', a letter or a digit at both ends): give one with --name"));
    }
    Ok(name)
}

/// Registers the Node, or takes over an existing one; returns its pod network.
fn register(cfg: &Cfg, c: &mut Conn, runtime_version: &str) -> Result<Option<String>, client::Failure> {
    let path = format!("/api/v1/nodes/{}", cfg.name);
    let mut labels = json!({"kubernetes.io/hostname": cfg.name, "kubernetes.io/os": "linux", "kubernetes.io/arch": match std::env::consts::ARCH { "x86_64" => "amd64", "aarch64" => "arm64", a => a },
        "beta.kubernetes.io/os": "linux", "beta.kubernetes.io/arch": match std::env::consts::ARCH { "x86_64" => "amd64", "aarch64" => "arm64", a => a }});
    for (k, v) in &cfg.labels {
        // With its own certificate a node does not say what it is for the cluster: the API server
        // would refuse the whole of it.
        if cfg.identity.is_some() && !crate::nodeauth::may_label(k) {
            warn!("node {}: --labels {k}: not a label a node may give itself: an administrator does (kubectl label node {} {k}={v})", cfg.name, cfg.name);
            continue;
        }
        labels[k.as_str()] = json!(v);
    }
    // The node server's certificate, by its SHA-256: the API server reaches the node over TLS
    // only to that certificate, so whatever else listens on the node's port gets nothing.
    let mut annotations = match (cfg.simulate, serving(cfg)) {
        // Volumes attached by the cluster's attach/detach controller (VolumeAttachments), as kubelet asks.
        (false, Some((_, sha))) => json!({SERVING_ANNOTATION: sha, "volumes.kubernetes.io/controller-managed-attach-detach": "true"}),
        _ => json!({}),
    };
    if !cfg.simulate {
        annotations[crate::volumes::OWN_DIRS] = json!(env!("CARGO_PKG_VERSION"));
        // What the policies are on this node; nothing, once it has a network plugin.
        annotations[obj::POLICY_ANNOTATION] = crate::netpol::annotation();
    }
    let before = match c.json("GET", &path, None) {
        Ok(node) => {
            debug!("node {}: the Node exists, taken over", cfg.name);
            c.merge_patch(&path, &json!({"metadata": {"labels": labels, "annotations": annotations}}))?;
            node["status"]["conditions"].clone()
        }
        Err(e) if e.code == 404 => {
            annotations.as_object_mut().map(|a| a.retain(|_, v| !v.is_null()));
            let mut node = json!({"apiVersion": "v1", "kind": "Node", "metadata": {"name": cfg.name, "labels": labels, "annotations": annotations}, "spec": {}});
            if !cfg.taints.is_empty() {
                node["spec"]["taints"] = json!(cfg.taints);
            }
            if let Some(c) = &cfg.pod_cidr {
                node["spec"]["podCIDR"] = json!(c);
                node["spec"]["podCIDRs"] = json!([c]);
            }
            match c.json("POST", "/api/v1/nodes", Some(&node)) {
                Ok(_) => debug!("node {}: the Node made", cfg.name),
                Err(e) if e.code == 409 => debug!("node {}: the Node made meanwhile by another", cfg.name),
                Err(e) => return Err(e),
            }
            Value::Null
        }
        Err(e) => return Err(e),
    };
    post_status(cfg, c, runtime_version, &before)?;
    if cfg.simulate {
        return Ok(None);
    }
    // A real API server assigns the pod network a moment after the Node is made.
    for _ in 0..60 {
        let n = c.json("GET", &path, None)?;
        if let Some(cidr) = n["spec"]["podCIDR"].as_str().filter(|c| !c.is_empty()) {
            return Ok(Some(cidr.to_string()));
        }
        if let Some(c) = &cfg.pod_cidr {
            return Ok(Some(c.clone()));
        }
        trace!("node {}: waits for the API server to assign spec.podCIDR", cfg.name);
        std::thread::sleep(Duration::from_millis(500));
    }
    warn!("node {}: no spec.podCIDR assigned after 30 s", cfg.name);
    Ok(None)
}

/// Says it when this node joined another machine's control plane with the administrator's token:
/// it works, as before join keys, and whoever breaks into this machine has the cluster.
fn holds_the_cluster(cfg: &Cfg, c: &mut Conn) {
    if cfg.token.is_none() || cfg.simulate || matches!(cfg.api.base.host.as_str(), "127.0.0.1" | "::1" | "localhost") {
        return;
    }
    let review = json!({"apiVersion": "authentication.k8s.io/v1", "kind": "SelfSubjectReview"});
    let who = c.json("POST", "/apis/authentication.k8s.io/v1/selfsubjectreviews", Some(&review)).map(|r| r["status"]["userInfo"]["groups"].clone()).unwrap_or_default();
    if who.as_array().into_iter().flatten().any(|g| g == "system:masters") {
        warn!("node {}: its --token-file is the administrator's: whoever takes this machine has the whole cluster. \
            A join key gives a node its own certificate instead: https://github.com/pszymkowiak/kib/blob/main/docs/join-keys.md", cfg.name);
    }
}

/// Renews the Lease every ten seconds and re-posts the Ready condition every minute.
fn heartbeat(cfg: Arc<Cfg>, runtime_version: String) {
    let lease = format!("/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases/{}", cfg.name);
    let mut n = 0u64;
    // Since when the lease, or the status, has failed: told once it works again.
    let (mut lease_failing, mut status_failing): (Option<Instant>, Option<Instant>) = (None, None);
    // The Node's conditions, as the API last had them.
    let mut conditions = Value::Null;
    // The server in use when the status was last posted.
    let mut server = client::current();
    loop {
        // Every ten seconds: the connection the others find open too.
        let mut c = cfg.api.lent();
        let body = json!({"apiVersion": "coordination.k8s.io/v1", "kind": "Lease", "metadata": {"name": cfg.name, "namespace": "kube-node-lease"},
            "spec": {"holderIdentity": cfg.name, "leaseDurationSeconds": 40, "renewTime": util::now_micro()}});
        let renewed = c.merge_patch(&lease, &json!({"spec": body["spec"]}));
        let ok = match renewed {
            Ok(_) => {
                trace!("node {}: lease renewed", cfg.name);
                true
            }
            Err(e) if e.code == 404 => match c.json("POST", "/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases", Some(&body)) {
                Ok(_) => {
                    debug!("node {}: lease made", cfg.name);
                    true
                }
                Err(e) => {
                    warn!("node: lease: {e}");
                    false
                }
            },
            Err(e) => {
                warn!("node: lease: {e}");
                false
            }
        };
        if ok {
            crate::update::LEASE_RENEWED.store(util::unix(), std::sync::atomic::Ordering::Relaxed);
        }
        match (ok, lease_failing) {
            (true, Some(since)) => {
                info!("node {}: lease renewed again after {:.0} s of failures", cfg.name, since.elapsed().as_secs_f64());
                lease_failing = None;
            }
            (false, None) => lease_failing = Some(Instant::now()),
            _ => {}
        }
        // On another server, at once: it may be of an older version than what the node says.
        if n % 6 == 0 || client::current() != server {
            server = client::current();
            if conditions.is_null() {
                conditions = c.json("GET", &format!("/api/v1/nodes/{}", cfg.name), None).map(|mut n| n["status"]["conditions"].take()).unwrap_or_default();
            }
            let ok = match post_status(&cfg, &mut c, &runtime_version, &conditions) {
                Err(e) if e.code == 404 => {
                    // Someone deleted the Node: register again.
                    match register(&cfg, &mut c, &runtime_version) {
                        Ok(_) => {
                            info!("node {} re-registered with {}: its Node was deleted", cfg.name, cfg.api.origin());
                            true
                        }
                        Err(e) => {
                            warn!("node {}: its Node was deleted, cannot register again: {e}", cfg.name);
                            false
                        }
                    }
                }
                Err(e) => {
                    warn!("node: status: {e}");
                    false
                }
                Ok(now) => {
                    conditions = now;
                    trace!("node {}: status posted", cfg.name);
                    true
                }
            };
            match (ok, status_failing) {
                (true, Some(since)) => {
                    info!("node {}: status posted again after {:.0} s of failures", cfg.name, since.elapsed().as_secs_f64());
                    status_failing = None;
                }
                (false, None) => status_failing = Some(Instant::now()),
                _ => {}
            }
        }
        n += 1;
        drop(c);
        crate::heap::rest();
        std::thread::sleep(Duration::from_secs(10));
    }
}

/// Lists, then watches, objects at `path` until the stream breaks; `on` gets every change.
/// Calls `relisted` with every key after each list. Never returns.
pub fn follow(api: &Api, path: &str, mut relisted: impl FnMut(Vec<(String, Value)>), on: impl FnMut(&str, &str, Value)) {
    let mut all = Vec::new();
    follow_pages(api, path, |page, last| {
        all.extend(page);
        if last {
            relisted(std::mem::take(&mut all));
        }
    }, on);
}

/// As `follow`, but hands over the list a page at a time (`last` on the final one), so a
/// node with many pods never holds all of them at once.
pub fn follow_pages(api: &Api, path: &str, mut page: impl FnMut(Vec<(String, Value)>, bool), mut on: impl FnMut(&str, &str, Value)) {
    follow_while(api, path, &mut page, &mut on, &|| false)
}

/// As `follow`, until `over`: looked at before each request and at each event, a bookmark a
/// minute if nothing else.
pub fn follow_until(api: &Api, path: &str, relisted: &mut dyn FnMut(Vec<(String, Value)>), on: &mut dyn FnMut(&str, &str, Value), over: &dyn Fn() -> bool) {
    let mut all = Vec::new();
    follow_while(api, path, &mut |page, last| {
        all.extend(page);
        if last {
            relisted(std::mem::take(&mut all));
        }
    }, on, over)
}

fn follow_while(api: &Api, path: &str, page: &mut dyn FnMut(Vec<(String, Value)>, bool), on: &mut dyn FnMut(&str, &str, Value), over: &dyn Fn() -> bool) {
    let sep = if path.contains('?') { '&' } else { '?' };
    let mut backoff = 1;
    while !over() {
        let mut c = api.conn();
        // The first page's version: watching from there replays whatever changed while
        // the later pages were read, which is harmless; starting later could miss it.
        let mut rv = None;
        let mut cont = String::new();
        let listed = loop {
            let url = format!("{path}{sep}limit=500{}", if cont.is_empty() { String::new() } else { format!("&continue={}", client::q(&cont)) });
            let mut list = match c.json("GET", &url, None) {
                Ok(l) => l,
                Err(e) => break Err(e),
            };
            rv.get_or_insert_with(|| s(&list["metadata"]["resourceVersion"]).to_string());
            cont = s(&list["metadata"]["continue"]).to_string();
            let items = match list.get_mut("items").map(Value::take) {
                Some(Value::Array(a)) => a,
                _ => Vec::new(),
            };
            page(items.into_iter().map(|v| (keyed(&v), v)).collect(), cont.is_empty());
            if cont.is_empty() {
                break Ok(());
            }
        };
        if let Err(e) = listed {
            warn!("list {path}: {e}; again in {backoff} s");
            std::thread::sleep(Duration::from_secs(backoff));
            backoff = (backoff * 2).min(30);
            continue;
        }
        let mut rv = rv.unwrap_or_default();
        debug!("list {path}: done at version {rv}, watching");
        drop(c); // the watch has its own
        while !over() {
            let w = format!("{path}{sep}watch=1&allowWatchBookmarks=true&timeoutSeconds=1800&resourceVersion={rv}");
            let stream = match api.stream(&w) {
                Ok(s) => s,
                Err(e) => {
                    if e.code != 410 {
                        warn!("watch {path}: {e}");
                        std::thread::sleep(Duration::from_secs(1));
                    } else {
                        debug!("watch {path}: version {rv} expired, listing again");
                    }
                    break;
                }
            };
            backoff = 1;
            let mut expired = false;
            for ev in client::lines(stream) {
                let Ok(mut ev) = ev else { break };
                if over() {
                    return;
                }
                // The object is taken out of the event, not copied.
                let o = ev.get_mut("object").map(Value::take).unwrap_or(Value::Null);
                let ty = s(&ev["type"]);
                if let Some(v) = o["metadata"]["resourceVersion"].as_str() {
                    rv = v.to_string();
                }
                match ty {
                    "ERROR" => {
                        expired = o["code"] == 410;
                        debug!("watch {path}: error event: {}", o["message"].as_str().unwrap_or(""));
                        break;
                    }
                    "BOOKMARK" => trace!("watch {path}: bookmark at {rv}"),
                    _ => {
                        trace!("watch {path}: {ty} {}", s(&o["metadata"]["name"]));
                        on(ty, &keyed(&o), o)
                    }
                }
            }
            if expired {
                debug!("watch {path}: version {rv} expired, listing again");
                break;
            }
            debug!("watch {path}: stream ended at version {rv}, watching again");
        }
    }
}

/// `namespace/name`, the key the agent goes by.
fn keyed(v: &Value) -> String {
    format!("pods/{}/{}", s(&v["metadata"]["namespace"]), s(&v["metadata"]["name"]))
}

/// Many simulated nodes in one agent, as kwok does: each registered, its lease renewed every
/// 10 s and its status every 60 s by a few threads, and one watch over all scheduled pods,
/// whose pods on our nodes go Running at once.
fn run_many(cfg: Arc<Cfg>) -> Result<(), String> {
    let up = Arc::new(Updates::new());
    for _ in 0..cfg.workers.max(1) {
        let (up, api) = (up.clone(), cfg.api.clone());
        std::thread::Builder::new().stack_size(256 << 10).spawn(move || up.work(&api)).map_err(|e| e.to_string())?;
    }
    let version = "kib-sim://1".to_string();
    let names: Arc<Vec<String>> = Arc::new((0..cfg.nodes).map(|i| format!("{}-{i:05}", cfg.name)).collect());
    let threads = 16.min(cfg.nodes).max(1);
    // Heartbeats: one thread per 100 nodes, so that each round of leases fits in its 10 s even
    // when the API server answers in tens of milliseconds under load: late leases make nodes
    // NotReady and their pods unschedulable.
    let beats = cfg.nodes.div_ceil(100).clamp(1, 256);
    let begun = Instant::now();
    // Registration, in parallel: one Node each, then its status.
    std::thread::scope(|sc| {
        for t in 0..threads {
            let (cfg, names, version) = (&cfg, &names, &version);
            sc.spawn(move || {
                let mut c = cfg.api.conn();
                for name in names.iter().skip(t).step_by(threads) {
                    let one = Cfg { name: name.clone(), ..cfg.shallow() };
                    while let Err(e) = register(&one, &mut c, version) {
                        error!("node {name}: cannot register: {e}; retrying");
                        std::thread::sleep(Duration::from_secs(1));
                    }
                }
            });
        }
    });
    info!("{} simulated nodes {}-* registered with {} in {:.1} s", cfg.nodes, cfg.name, cfg.api.origin(), begun.elapsed().as_secs_f64());
    // Heartbeats: each thread its share of the nodes, spread over the 10 s.
    for t in 0..beats {
        let (cfg, names, version) = (cfg.clone(), names.clone(), version.clone());
        let _ = std::thread::Builder::new().stack_size(256 << 10).spawn(move || {
            let mut c = cfg.api.conn();
            let mine: Vec<&String> = names.iter().skip(t).step_by(beats).collect();
            let mut round = 0u64;
            loop {
                let start = Instant::now();
                for (i, name) in mine.iter().enumerate() {
                    let lease = format!("/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases/{name}");
                    let spec = json!({"holderIdentity": name, "leaseDurationSeconds": 40, "renewTime": util::now_micro()});
                    // Thousands of nodes: their failures at debug, not to flood the log.
                    if let Err(e) = c.merge_patch_quiet(&lease, &json!({"spec": spec})) {
                        if e.code == 404 {
                            let body = json!({"apiVersion": "coordination.k8s.io/v1", "kind": "Lease", "metadata": {"name": name, "namespace": "kube-node-lease"}, "spec": spec});
                            if let Err(e) = c.json("POST", "/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases", Some(&body)) {
                                debug!("node {name}: lease: {e}");
                            }
                        } else {
                            debug!("node {name}: lease: {e}");
                        }
                    }
                    if round % 6 == 0 && round > 0 {
                        let one = Cfg { name: (*name).clone(), ..cfg.shallow() };
                        if let Err(e) = c.merge_patch_quiet(&format!("/api/v1/nodes/{name}/status"), &json!({"status": one.status(&version, &Value::Null)})) {
                            debug!("node {name}: status: {e}");
                        }
                    }
                    // Spread over the period rather than all at once.
                    let due = Duration::from_secs(10) * (i as u32 + 1) / mine.len().max(1) as u32;
                    if let Some(wait) = due.checked_sub(start.elapsed()) {
                        std::thread::sleep(wait);
                    }
                }
                trace!("node: heartbeat round {round} of {} simulated nodes in {} ms", mine.len(), start.elapsed().as_millis());
                round += 1;
                if let Some(wait) = Duration::from_secs(10).checked_sub(start.elapsed()) {
                    std::thread::sleep(wait);
                }
            }
        });
    }
    let h = cfg.name.bytes().fold(0u32, |h, b| h.wrapping_mul(31).wrapping_add(b as u32));
    let sim = Sim { up: up.clone(), address: cfg.address.clone(), next: Mutex::new(0), base: (100 << 24) | (64 << 16) | ((h & 0x3f) << 16) };
    let prefix = format!("{}-", cfg.name);
    let ours = |v: &Value| v["spec"]["nodeName"].as_str().map_or(false, |n| n.starts_with(&prefix));
    let path = format!("/api/v1/pods?fieldSelector={}", client::q("spec.nodeName!="));
    follow_pages(&cfg.api, &path, |items, _| {
        for (key, v) in items.into_iter().filter(|(_, v)| ours(v)) {
            sim.sync(&key, Some(v));
        }
    }, |ty, key, v| {
        if ty != "DELETED" && ours(&v) {
            sim.sync(key, Some(v));
        }
    });
    Ok(())
}

/// Whether another node agent still runs here: a kubelet process, or containerd's shims for
/// kubelet's namespace (`k8s.io`), its pods' containers. What it is, when it is.
pub fn other_agent() -> Option<String> {
    other_agent_in(std::path::Path::new("/proc"))
}

fn other_agent_in(proc: &std::path::Path) -> Option<String> {
    let mut shims = 0;
    for e in std::fs::read_dir(proc).into_iter().flatten().flatten() {
        if !e.file_name().to_string_lossy().chars().all(|c| c.is_ascii_digit()) {
            continue;
        }
        let Ok(cmd) = std::fs::read(e.path().join("cmdline")) else { continue };
        let args: Vec<String> = cmd.split(|b| *b == 0).filter(|a| !a.is_empty()).map(|a| String::from_utf8_lossy(a).into_owned()).collect();
        let Some(prog) = args.first() else { continue };
        let base = prog.rsplit('/').next().unwrap_or(prog);
        if base == "kubelet" {
            return Some(format!("kubelet runs here (pid {})", e.file_name().to_string_lossy()));
        }
        if base.starts_with("containerd-shim") && args.windows(2).any(|w| w[0] == "-namespace" && w[1] == "k8s.io") {
            shims += 1;
        }
    }
    (shims > 0).then(|| format!("{shims} containerd shims of kubelet's pods (namespace k8s.io) still run here"))
}

/// What runs this node's pods, and on kib's own network what the network policies say of them.
fn runtime(cfg: &Cfg, net: &rt::Net, up: &Arc<Updates>) -> Result<Arc<rt::Runtime>, String> {
    let r = rt::Runtime::new(cfg.dir.clone(), cfg.runtime.clone(), net.clone(), cfg.address.clone(), up.clone(), cfg.api.clone(), cfg.cni.clone())?;
    if cfg.cni.is_none() {
        match rt::place(net) {
            Some(place) => crate::netpol::start(cfg.api.clone(), &cfg.name, place),
            None => error!("node {}: its pods' network cannot be read: no network policy is applied", cfg.name),
        }
    } else {
        crate::netpol::forget();
    }
    Ok(r)
}

pub fn run(cfg: Cfg) -> Result<(), String> {
    let cfg = Arc::new(cfg);
    if cfg.simulate && cfg.nodes > 1 {
        return run_many(cfg);
    }
    let up = Arc::new(Updates::new());
    for _ in 0..cfg.workers.max(1) {
        let (up, api) = (up.clone(), cfg.api.clone());
        std::thread::Builder::new().stack_size(256 << 10).spawn(move || up.work(&api)).map_err(|e| e.to_string())?;
    }
    let runtime_version = if cfg.simulate { "kib-sim://1".to_string() } else { rt::version(&cfg.runtime) };
    if !cfg.simulate {
        crate::userns::configure(cfg.userns_range.as_deref());
        kernel_modules();
    }
    // Device plugins, before any pod is taken back or admitted: their allocations are read back,
    // kubelet.sock is made anew (the plugins register again).
    if cfg.device_plugins && !cfg.simulate {
        crate::devices::start(std::path::Path::new(crate::devices::DIR), &cfg.dir)?;
        let cfg = cfg.clone();
        std::thread::spawn(move || device_status(cfg));
    }
    // The cluster DNS: kib's own on its network; with the cluster's network plugins, the
    // cluster's (CoreDNS), as kubelet gives it.
    let own_dns = cfg.cni.is_none() && cfg.cluster_dns.is_none();
    if !own_dns && !cfg.simulate {
        crate::resolvconf::tell_for_pods(cfg.cni.is_none());
    }
    // Static pods start before the API answers: a control plane's own etcd and API server are
    // some. Their runtime is made now, on --pod-cidr (or any network: the CNI plugins give the
    // addresses), since the Node's podCIDR is not known yet.
    let early: Option<(Arc<rt::Runtime>, rt::Net)> = match (&cfg.static_pods, cfg.simulate) {
        (Some(dir), false) => {
            let cidr = cfg.pod_cidr.clone().or_else(|| cfg.cni.as_ref().map(|_| "10.90.255.0/24".to_string()))
                .ok_or("static pods without the cluster's CNI plugins need --pod-cidr: they start before the API gives the node's")?;
            let net = rt::Net::new(&cidr, &cfg.cluster_cidr)?;
            if own_dns {
                crate::dns::runs_at(net.gateway());
            }
            rt::keep_logs_in(PathBuf::from("/var/log"));
            let r = runtime(&cfg, &net, &up)?;
            let pods = crate::staticpods::read(dir, &cfg.name);
            info!("static pods: {} in {}", pods.len(), dir.display());
            r.adopt_static(&pods);
            let runner: Arc<dyn Runner> = Arc::new(r.clone());
            for p in &pods {
                runner.sync(&crate::staticpods::key(p), Some(p.clone()));
            }
            let (dir, name) = (dir.clone(), cfg.name.clone());
            std::thread::spawn(move || watch_static(runner, dir, name, pods));
            Some((r, net))
        }
        _ => None,
    };
    // Its own certificate first, when it joins with a key: the node server's is made before, as
    // it proves a node that comes back to be the one it was.
    if let Some(identity) = &cfg.identity {
        let _ = serving(&cfg);
        identity.clone().obtain();
    }
    let cidr = loop {
        match register(&cfg, &mut cfg.api.lent(), &runtime_version) {
            Ok(c) => break c,
            Err(e) => {
                error!("node {}: cannot register with {}: {e}; retrying", cfg.name, cfg.api.origin());
                std::thread::sleep(Duration::from_secs(2));
            }
        }
    };
    info!("node {} registered with {} ({}{})", cfg.name, cfg.api.origin(), if cfg.simulate { "simulated" } else { "pod network " },
        cidr.as_deref().unwrap_or(""));
    holds_the_cluster(&cfg, &mut cfg.api.lent());
    {
        let (cfg, v) = (cfg.clone(), runtime_version.clone());
        std::thread::spawn(move || heartbeat(cfg, v));
    }
    if let Some(dir) = cfg.static_pods.clone().filter(|_| !cfg.simulate) {
        let cfg = cfg.clone();
        let runner: Option<Arc<dyn Runner>> = early.as_ref().map(|(r, _)| Arc::new(r.clone()) as Arc<dyn Runner>);
        std::thread::spawn(move || mirror_static(cfg, dir, runner));
    }
    let runner: Arc<dyn Runner> = if cfg.simulate {
        let h = cfg.name.bytes().fold(0u32, |h, b| h.wrapping_mul(31).wrapping_add(b as u32));
        Arc::new(Sim { up: up.clone(), address: cfg.address.clone(), next: Mutex::new(0), base: (100 << 24) | (64 << 16) | ((h & 0x3f) << 16) })
    } else {
        let (r, net) = match early {
            Some(made) => made,
            None => {
                let cidr = cidr.ok_or("this node has no pod network (spec.podCIDR); give one with --pod-cidr")?;
                let net = rt::Net::new(&cidr, &cfg.cluster_cidr)?;
                if own_dns {
                    crate::dns::runs_at(net.gateway());
                }
                rt::keep_logs_in(PathBuf::from("/var/log"));
                (runtime(&cfg, &net, &up)?, net)
            }
        };
        // CSI drivers: registered as they come (node-driver-registrar's sockets), as kubelet does.
        {
            let (api, name) = (cfg.api.clone(), cfg.name.clone());
            std::thread::spawn(move || crate::volumes::watch(api, name));
        }
        let names = own_dns.then(|| Arc::new(crate::dns::Names::new(net.gateway())));
        match names.clone() {
            Some(names) => drop(std::thread::spawn(move || crate::dns::run(&names))),
            None => crate::dns::use_cluster_dns(cfg.api.clone(), cfg.cluster_dns.clone()),
        }
        // The service proxy, whose watch of the Services and Endpoints is the DNS's too.
        if cfg.proxy {
            let (api, gateway) = (cfg.api.clone(), net.gateway());
            std::thread::spawn(move || svc::run(api, gateway, names.map(|n| n as Arc<dyn svc::Also>)));
        } else {
            svc::another_does_it();
            if let Some(names) = names {
                names.follow(&cfg.api);
            }
        }
        // Routes to the other nodes' pods: kib's network's own; the CNI plugins route theirs.
        if cfg.cni.is_none() {
            let api = cfg.api.clone();
            let me = cfg.name.clone();
            std::thread::spawn(move || rt::routes(api, me));
        }
        Arc::new(r)
    };
    {
        let (cfg, runner) = (cfg.clone(), runner.clone());
        std::thread::spawn(move || logs(cfg, runner));
    }
    let path = format!("/api/v1/pods?fieldSelector={}", client::q(&format!("spec.nodeName={}", cfg.name)));
    let known: Mutex<HashSet<String>> = Mutex::new(HashSet::new());
    // Containers are adopted from the whole first list, which is small on a real node
    // (max-pods); a simulated one adopts nothing and gets its pods page by page.
    let mut first = !cfg.simulate;
    let (mut held, mut now) = (Vec::new(), HashSet::new());
    follow_pages(&cfg.api, &path, |items, last| {
        // Mirror pods show static pods, run here from their files: not run from the API.
        let items: Vec<(String, Value)> = items.into_iter().filter(|(_, v)| !crate::staticpods::is_mirror(v)).collect();
        now.extend(items.iter().map(|(key, _)| key.clone()));
        if first {
            held.extend(items);
            if !last {
                return;
            }
            runner.adopt(&held.iter().map(|(_, v)| v.clone()).collect::<Vec<_>>());
            first = false;
        } else {
            held.extend(items);
        }
        for (key, v) in held.drain(..) {
            runner.sync(&key, Some(v));
        }
        if last {
            let mut k = known.lock().unwrap_or_else(|e| e.into_inner());
            for gone in k.difference(&now) {
                runner.sync(gone, None);
            }
            *k = std::mem::take(&mut now);
        }
    }, |ty, key, v| {
        if crate::staticpods::is_mirror(&v) {
            return;
        }
        let mut k = known.lock().unwrap_or_else(|e| e.into_inner());
        if ty == "DELETED" {
            k.remove(key);
            runner.sync(key, None);
        } else {
            k.insert(key.to_string());
            runner.sync(key, Some(v));
        }
    });
    Ok(())
}

/// The static pods' files, read again every 5 s: a pod added, changed (another UID: the old one
/// stopped, the new one started) or removed follows its file, as kubelet's file source.
fn watch_static(runner: Arc<dyn Runner>, dir: PathBuf, node: String, mut known: Vec<Value>) {
    loop {
        std::thread::sleep(Duration::from_secs(5));
        let now = crate::staticpods::read(&dir, &node);
        for p in &now {
            let key = crate::staticpods::key(p);
            let before = known.iter().find(|k| crate::staticpods::key(k) == key);
            // Its kib.io/ annotations alone changed (the same UID): the pod as it is now, for
            // what they ask of the node.
            if before.is_none_or(|b| b["metadata"]["uid"] != p["metadata"]["uid"] || b["metadata"]["annotations"] != p["metadata"]["annotations"]) {
                info!("static pods: {key} {}", if before.is_some() { "changed" } else { "added" });
                runner.sync(&key, Some(p.clone()));
            }
        }
        for k in &known {
            let key = crate::staticpods::key(k);
            if !now.iter().any(|p| crate::staticpods::key(p) == key) {
                info!("static pods: {key} removed");
                runner.sync(&key, None);
            }
        }
        known = now;
    }
}

/// The static pods' mirror pods, kept in the API every 10 s once it answers: made for a pod that
/// has none, made again for one whose file changed, deleted for a file gone (only mirrors of this
/// node, by their annotation). A mirror just made gets the pod's status again.
fn mirror_static(cfg: Arc<Cfg>, dir: PathBuf, runner: Option<Arc<dyn Runner>>) {
    use crate::staticpods::{is_mirror, key, mirror, read, MIRROR};
    let delete = |c: &mut client::Conn, m: &Value| {
        let (ns, name) = (s(&m["metadata"]["namespace"]), s(&m["metadata"]["name"]));
        let body = json!({"kind": "DeleteOptions", "apiVersion": "v1", "gracePeriodSeconds": 0, "preconditions": {"uid": m["metadata"]["uid"]}});
        if let Err(e) = c.json("DELETE", &format!("/api/v1/namespaces/{ns}/pods/{}", client::q(name)), Some(&body)) {
            debug!("static pods: delete {ns}/{name}: {e}");
        }
    };
    loop {
        let mut c = cfg.api.conn();
        // What the API has on this node: the list a node may read (the Node authorizer refuses
        // it a GET of a pod not bound to it, so a missing mirror reads as forbidden, not gone).
        let node = c.json("GET", &format!("/api/v1/nodes/{}", cfg.name), None).ok();
        let listed = c.json("GET", &format!("/api/v1/pods?fieldSelector={}", client::q(&format!("spec.nodeName={}", cfg.name))), None);
        match (node, listed) {
            (Some(node), Ok(list)) => {
                let node_uid = s(&node["metadata"]["uid"]).to_string();
                let pods = read(&dir, &cfg.name);
                let have: Vec<&Value> = list["items"].as_array().map(|l| l.iter().collect()).unwrap_or_default();
                for p in &pods {
                    let (ns, name) = (s(&p["metadata"]["namespace"]), s(&p["metadata"]["name"]));
                    let there = have.iter().find(|m| key(m) == key(p));
                    let fresh = match there {
                        Some(m) if m["metadata"]["annotations"][MIRROR] == p["metadata"]["uid"] => false,
                        Some(m) => {
                            // Another pod of that name (an older file's mirror, or not a mirror):
                            // replaced, as kubelet does.
                            debug!("static pods: {ns}/{name}: the API's pod is not this file's mirror; replaced");
                            delete(&mut c, m);
                            true
                        }
                        None => true,
                    };
                    if fresh {
                        match c.json("POST", &format!("/api/v1/namespaces/{ns}/pods"), Some(&mirror(p, &cfg.name, &node_uid))) {
                            Ok(_) => {
                                info!("static pods: mirror pod {ns}/{name} made");
                                if let Some(r) = &runner {
                                    r.report(&key(p));
                                }
                            }
                            Err(e) if e.code == 409 => {}
                            Err(e) => warn!("static pods: mirror pod {ns}/{name}: {e}"),
                        }
                    }
                }
                // Mirrors of this node whose file is gone.
                for m in have.iter().filter(|m| is_mirror(m)) {
                    if !pods.iter().any(|p| key(p) == key(m)) {
                        info!("static pods: mirror pod {} deleted: its file is gone", key(m));
                        delete(&mut c, m);
                    }
                }
            }
            (_, Err(e)) => debug!("static pods: mirrors wait for the API: {e}"),
            (None, _) => debug!("static pods: mirrors wait for the Node"),
        }
        std::thread::sleep(Duration::from_secs(10));
    }
}

/// The log server: `GET /containerLogs/<namespace>/<pod>/<container>`, as the API server asks kubelet.
/// The node server's certificate: made once (a P-256 key of its own, kept in the node's
/// directory) and published in the Node object by its SHA-256, which the API server pins.
fn serving(cfg: &Cfg) -> Option<(Arc<rustls::ServerConfig>, String)> {
    static MADE: std::sync::OnceLock<Option<(Arc<rustls::ServerConfig>, String)>> = std::sync::OnceLock::new();
    MADE.get_or_init(|| {
        let made = serving_config(cfg);
        if made.is_none() && !cfg.simulate {
            warn!("node {}: no serving certificate in {}: the node server speaks plain HTTP only", cfg.name, cfg.dir.display());
        }
        made
    }).clone()
}

/// The node server's TLS configuration and its certificate's SHA-256, made once by `serving`.
fn serving_config(cfg: &Cfg) -> Option<(Arc<rustls::ServerConfig>, String)> {
    {
        use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
        use std::os::unix::fs::OpenOptionsExt;
        let (crt, key) = (cfg.dir.join("serving.crt"), cfg.dir.join("serving.key"));
        if !crt.exists() || !key.exists() {
            let ips: Vec<std::net::IpAddr> = cfg.address.parse().into_iter().collect();
            let (c, k) = crate::pki::self_signed(&format!("system:node:{}", cfg.name), &ips, &[cfg.name.clone()], 20 * 365 * 86400).ok()?;
            info!("node {}: serving certificate made in {}", cfg.name, crt.display());
            let _ = std::fs::create_dir_all(&cfg.dir);
            let mut f = std::fs::OpenOptions::new().write(true).create(true).truncate(true).mode(0o600).open(&key).ok()?;
            f.write_all(k.as_bytes()).ok()?;
            std::fs::write(&crt, c).ok()?;
        }
        let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&crt).ok()?.collect::<Result<_, _>>().ok()?;
        let pk = PrivateKeyDer::from_pem_file(&key).ok()?;
        let sha = client::fingerprint(chain.first()?.as_ref());
        let builder = rustls::ServerConfig::builder_with_provider(client::provider()).with_safe_default_protocol_versions().ok()?;
        // Client certificates of the API server's CA, when there is one; otherwise none asked.
        let roots = cfg.ca.as_ref().and_then(|f| CertificateDer::pem_file_iter(f).ok()).map(|it| {
            let mut r = rustls::RootCertStore::empty();
            for c in it.flatten() {
                let _ = r.add(c);
            }
            r
        }).filter(|r| !r.is_empty());
        let builder = match roots {
            Some(r) => match rustls::server::WebPkiClientVerifier::builder_with_provider(Arc::new(r), client::provider()).allow_unauthenticated().build() {
                Ok(v) => builder.with_client_cert_verifier(v),
                Err(_) => builder.with_no_client_auth(),
            },
            None => builder.with_no_client_auth(),
        };
        let tls = builder.with_single_cert(chain, pk).ok()?;
        Some((Arc::new(tls), sha))
    }
}

fn logs(cfg: Arc<Cfg>, runner: Arc<dyn Runner>) {
    let tls = serving(&cfg).map(|(t, _)| t);
    // Who may ask is checked (a token, or a client certificate of the API server's CA): served
    // on every address; otherwise on the node's own only, and to its own host.
    let checked = cfg.token.is_some() || (cfg.ca.is_some() && tls.is_some());
    let bind = if checked { "0.0.0.0" } else { cfg.address.as_str() };
    let listener = match TcpListener::bind((bind, cfg.port)) {
        Ok(l) => l,
        Err(e) => return error!("node: cannot serve logs on port {}: {e}", cfg.port),
    };
    let own: Option<std::net::IpAddr> = cfg.address.parse().ok();
    for s in listener.incoming().flatten() {
        // Without a token, only this host may ask (the API server beside it): not its pods,
        // not the network. Pods reach the node's address from their own.
        if !checked && !s.peer_addr().map_or(false, |p| p.ip().is_loopback() || Some(p.ip()) == own) {
            debug!("node: connection from {:?} refused: only this host may ask without a token", s.peer_addr().ok());
            continue;
        }
        let (cfg, runner, tls) = (cfg.clone(), runner.clone(), tls.clone());
        let _ = std::thread::Builder::new().stack_size(256 << 10).spawn(move || {
            // TLS (what the API server speaks to a node publishing its certificate), or plain
            // HTTP for older API servers: told apart by the first byte, a TLS handshake's 0x16.
            let mut first = [0u8; 1];
            let _ = s.set_read_timeout(Some(Duration::from_secs(10)));
            let is_tls = matches!(s.peek(&mut first), Ok(1)) && first[0] == 0x16;
            let (s, peer) = match (is_tls, tls) {
                (true, Some(t)) => {
                    let Ok(mut conn) = rustls::ServerConnection::new(t) else { return };
                    let mut tcp = s;
                    while conn.is_handshaking() {
                        if let Err(e) = conn.complete_io(&mut tcp) {
                            debug!("node: TLS handshake with {:?}: {e}", tcp.peer_addr().ok());
                            return;
                        }
                    }
                    // A client certificate the API server's CA signed: whom it names. That CA signs
                    // every node's and every user's, not the API server's alone.
                    let peer = conn.peer_certificates().and_then(|c| crate::pki::cert_user(c.first()?.as_ref()));
                    match client::pipe(conn, tcp) {
                        Ok(local) => (local, peer),
                        Err(_) => return,
                    }
                }
                (true, None) => return,
                (false, _) => (s, None),
            };
            if let Err(e) = serve_log(s, &cfg, &*runner, peer) {
                debug!("node: request: {e}");
            }
        });
    }
}

/// kubelet's metrics pages: its own, cAdvisor's, the probes', the resource metrics.
fn metrics_page(cfg: &Cfg, runner: &dyn Runner, path: &str) -> Option<String> {
    let path = path.trim_end_matches('/');
    if !path.starts_with("/metrics") {
        return None;
    }
    Some(match path {
        "/metrics" => {
            let all = runner.usage();
            let mut pods: Vec<(&str, &str)> = all.iter().map(|u| (u.ns.as_str(), u.pod.as_str())).collect();
            pods.dedup();
            crate::metrics::kubelet(&cfg.name, pods.len(), all.len())
        }
        "/metrics/cadvisor" => crate::metrics::cadvisor(&crate::metrics::node_usage(), &runner.usage(), &runner.disk()),
        "/metrics/resource" => crate::metrics::resource(&crate::metrics::node_usage(), &runner.usage(), &runner.disk()),
        "/metrics/probes" => crate::metrics::probes(),
        _ => return None,
    })
}

/// The node's subresource a path of its server is, as kubelet's authorizer names them.
fn subresource(path: &str) -> &'static str {
    if path.starts_with("/metrics") {
        "metrics"
    } else if path.starts_with("/stats") {
        "stats"
    } else if path.starts_with("/logs") {
        "log"
    } else if path.starts_with("/checkpoint") {
        // As kubelet has it since KEP-2008: nodes/checkpoint, not nodes/proxy.
        "checkpoint"
    } else {
        "proxy"
    }
}

/// Who asks something of the node's port.
enum Caller<'a> {
    /// A bearer token, whose user the API server knows.
    Token(&'a str),
    /// The user and the groups of a client certificate its CA signed.
    Cert(&'a str, &'a [String]),
}

/// Whether the API server says the caller may do this on the node: kubelet's webhook
/// authentication and authorization, the answers kept a while.
fn delegated(cfg: &Cfg, who: &Caller, method: &str, path: &str) -> bool {
    // (who, the node, its subresource, the verb): the answer, and when it was given.
    static SEEN: Mutex<Option<HashMap<[String; 4], (bool, Instant)>>> = Mutex::new(None);
    // Allowed everything by every API server, before any authorizer (kib's own certificate to
    // its nodes): not asked, so that logs are read while the API server has other troubles.
    if matches!(who, Caller::Cert(_, groups) if groups.iter().any(|g| g == "system:masters")) {
        return true;
    }
    let sub = subresource(path);
    let verb = match method {
        "POST" => "create",
        "PUT" => "update",
        "PATCH" => "patch",
        "DELETE" => "delete",
        _ => "get",
    };
    let caller = match who {
        Caller::Token(t) => client::fingerprint(t.as_bytes()),
        Caller::Cert(user, groups) => json!([user, groups]).to_string(),
    };
    let key = [caller, cfg.name.clone(), sub.to_string(), verb.to_string()];
    if let Some((ok, at)) = SEEN.lock().unwrap_or_else(|e| e.into_inner()).as_ref().and_then(|m| m.get(&key)) {
        if at.elapsed() < Duration::from_secs(if *ok { 120 } else { 10 }) {
            return *ok;
        }
    }
    let mut c = cfg.api.lent();
    let user = match who {
        Caller::Token(t) => {
            let review = json!({"apiVersion": "authentication.k8s.io/v1", "kind": "TokenReview", "spec": {"token": t}});
            match c.json("POST", "/apis/authentication.k8s.io/v1/tokenreviews", Some(&review)) {
                Ok(r) if r["status"]["authenticated"] == true => Some(r["status"]["user"].clone()),
                Ok(_) => None,
                // The API server not reached: not kept, asked again next time.
                Err(_) => return false,
            }
        }
        // As kubelet takes a certificate's: anyone who shows one is authenticated too.
        Caller::Cert(user, groups) => Some(json!({"username": user, "groups": groups.iter().map(String::as_str).chain(["system:authenticated"]).collect::<Vec<_>>()})),
    };
    let ok = match user {
        Some(u) => {
            let sar = json!({"apiVersion": "authorization.k8s.io/v1", "kind": "SubjectAccessReview", "spec": {
                "user": u["username"], "groups": u["groups"], "uid": u["uid"], "extra": u["extra"],
                "resourceAttributes": {"verb": verb, "resource": "nodes", "subresource": sub, "name": cfg.name}}});
            match c.json("POST", "/apis/authorization.k8s.io/v1/subjectaccessreviews", Some(&sar)) {
                Ok(a) => a["status"]["allowed"] == true,
                Err(_) => return false,
            }
        }
        None => false,
    };
    let mut g = SEEN.lock().unwrap_or_else(|e| e.into_inner());
    let m = g.get_or_insert_with(HashMap::new);
    if m.len() > 1000 {
        m.clear();
    }
    m.insert(key, (ok, Instant::now()));
    ok
}

/// Two ends of a local connection: a node handler's link on one, its carrier on the other.
fn local_pair() -> std::io::Result<(TcpStream, TcpStream)> {
    let l = TcpListener::bind("127.0.0.1:0")?;
    let mine = TcpStream::connect(l.local_addr()?)?;
    loop {
        // Only the connection just made: not another of this host's processes.
        let (theirs, peer) = l.accept()?;
        if peer == mine.local_addr()? {
            return Ok((mine, theirs));
        }
    }
}

/// The link a node handler writes to: the connection itself after a 200 (kib's API server),
/// or, for kubelet's SPDY (`kube`: the protocol agreed, the streams asked for, the command),
/// a local one that forward::streams carries to and from the client's streams.
fn begin(mut s: TcpStream, kube: Option<(String, crate::forward::Want, Vec<String>)>) -> std::io::Result<TcpStream> {
    let Some((proto, want, cmd)) = kube else {
        s.write_all(b"HTTP/1.1 200 OK\r\n\r\n")?;
        return Ok(s);
    };
    write!(s, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\nX-Stream-Protocol-Version: {proto}\r\n\r\n")?;
    let (mine, theirs) = local_pair()?;
    std::thread::spawn(move || crate::forward::streams(s, theirs, &proto, want, &cmd));
    Ok(mine)
}

/// One request to the node's port; `peer`: whom its client certificate names, when it has one.
fn serve_log(mut s: TcpStream, cfg: &Cfg, runner: &dyn Runner, peer: Option<(String, Vec<String>)>) -> std::io::Result<()> {
    s.set_read_timeout(Some(Duration::from_secs(30)))?;
    let mut rd = BufReader::new(s.try_clone()?);
    let mut first = String::new();
    rd.by_ref().take(16 << 10).read_line(&mut first)?;
    let (mut auth, mut upgrade, mut protocols) = (String::new(), String::new(), Vec::new());
    loop {
        let mut h = String::new();
        if rd.by_ref().take(16 << 10).read_line(&mut h)? == 0 || h.trim().is_empty() {
            break;
        }
        if let Some((k, v)) = h.split_once(':') {
            if k.eq_ignore_ascii_case("authorization") {
                auth = v.trim().to_string();
            } else if k.eq_ignore_ascii_case("upgrade") {
                upgrade = v.trim().to_ascii_lowercase();
            } else if k.eq_ignore_ascii_case("x-stream-protocol-version") {
                protocols.extend(v.split(',').map(|p| p.trim().to_string()));
            }
        }
    }
    // kubelet's streaming over SPDY, as the API server of a cluster this node joined asks
    // for exec, attach and port-forward; otherwise the node link of kib's own API server.
    let spdy = upgrade.starts_with("spdy/3.1");
    let answer = |s: &mut TcpStream, code: u16, body: &str| {
        let _ = write!(s, "HTTP/1.1 {code} X\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
    };
    let target = first.split_whitespace().nth(1).unwrap_or("").to_string();
    let (path, query) = target.split_once('?').unwrap_or((&target, ""));
    // The node's token lets one in. A client certificate or another bearer token is asked of
    // the API server, as kubelet does: who the token is (a TokenReview), and whether they may
    // get this node's subresource (a SubjectAccessReview).
    let bearer = crate::api::bearer_of(&auth);
    let own = cfg.token.as_ref().is_some_and(|t| crate::api::same(bearer, t));
    let open = cfg.token.is_none() && cfg.ca.is_none();
    // Metrics are scraped every few seconds: trace; the rest debug.
    let level = if path.starts_with("/metrics") || path.starts_with("/stats") { crate::log::Level::Trace } else { crate::log::Level::Debug };
    crate::log_at!(level, "node: {} {path}{}", first.split_whitespace().next().unwrap_or(""), if spdy { " (SPDY)" } else { "" });
    if !own && !open {
        let method = first.split_whitespace().next().unwrap_or("GET");
        let who = match &peer {
            Some((user, groups)) => Some(Caller::Cert(user, groups)),
            None if !bearer.is_empty() => Some(Caller::Token(bearer)),
            None => None,
        };
        if !who.as_ref().is_some_and(|w| delegated(cfg, w, method, path)) {
            debug!("node: {method} {path} refused: {}", match &who {
                Some(Caller::Cert(user, _)) => format!("the API server does not allow {user:?}"),
                Some(Caller::Token(_)) => "the API server does not allow this token".into(),
                None => "no token".into(),
            });
            let (code, why) = if who.is_some() { (403, "Forbidden") } else { (401, "Unauthorized") };
            answer(&mut s, code, why);
            return Ok(());
        }
    }
    if let Some(page) = metrics_page(cfg, runner, path) {
        let _ = write!(s, "HTTP/1.1 200 OK\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", crate::metrics::CONTENT_TYPE, page.len());
        let _ = s.write_all(page.as_bytes());
        return Ok(());
    }
    // kubelet's Summary API: what tools reading pods' ephemeral storage ask for.
    if path.trim_end_matches('/') == "/stats/summary" {
        let body = crate::metrics::summary(&cfg.name, &crate::metrics::node_usage(), crate::metrics::fs_of(&cfg.dir), &runner.usage(), &runner.disk()).to_string();
        let _ = write!(s, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
        let _ = s.write_all(body.as_bytes());
        return Ok(());
    }
    let q: HashMap<String, String> = query.split('&').filter_map(|p| p.split_once('=')).map(|(k, v)| (crate::api::pct(k), crate::api::pct(v))).collect();
    let parts: Vec<&str> = path.split('/').filter(|x| !x.is_empty()).collect();
    let kube = |cmd: &[String]| -> Option<(String, crate::forward::Want, Vec<String>)> {
        spdy.then(|| {
            // None offered: the first protocol, channel.k8s.io.
            let proto = crate::forward::EXEC_PROTOCOLS.iter().find(|p| protocols.iter().any(|o| o == *p)).unwrap_or(&"channel.k8s.io");
            (proto.to_string(), crate::forward::Want::of(query), cmd.to_vec())
        })
    };
    if let ["exec", ns, pod, container] = parts.as_slice() {
        let (cmd, stdin, tty) = crate::exec::parse_query(query);
        let container = crate::api::pct(container);
        let kube = kube(&cmd);
        // The program only: its arguments may hold passwords.
        let program = cmd.first().map_or("", String::as_str);
        let begun = Instant::now();
        if tty {
            match runner.exec_tty(ns, pod, &container, &cmd) {
                Err(why) => {
                    debug!("exec {ns}/{pod}/{container}: {why}");
                    answer(&mut s, 404, &why)
                }
                Ok((child, master)) => {
                    info!("exec {ns}/{pod}/{container}: {program} opened (tty)");
                    s.set_read_timeout(None)?;
                    let r = crate::exec::serve_tty(begin(s, kube)?, child, master);
                    info!("exec {ns}/{pod}/{container}: {program} closed after {:.1} s", begun.elapsed().as_secs_f64());
                    return r;
                }
            }
            return Ok(());
        }
        let Some(child) = runner.exec(ns, pod, &container, &cmd, stdin) else {
            debug!("exec {ns}/{pod}/{container}: the container does not run here");
            answer(&mut s, 404, &format!("container {container} is not running in pod {ns}/{pod} on this node"));
            return Ok(());
        };
        info!("exec {ns}/{pod}/{container}: {program} opened{}", if stdin { " (stdin)" } else { "" });
        // As long as the command runs: no read timeout on its link.
        s.set_read_timeout(None)?;
        let r = crate::exec::serve(begin(s, kube)?, child);
        info!("exec {ns}/{pod}/{container}: {program} closed after {:.1} s", begun.elapsed().as_secs_f64());
        return r;
    }
    if let ["attach", ns, pod, container] = parts.as_slice() {
        let container = crate::api::pct(container);
        let Some(mut a) = runner.attach(ns, pod, &container) else {
            debug!("attach {ns}/{pod}/{container}: the container does not run here");
            answer(&mut s, 404, &format!("container {container} is not running in pod {ns}/{pod} on this node"));
            return Ok(());
        };
        // Without stdin asked for, the attach neither writes it nor ends it (stdinOnce).
        let stdin = crate::exec::parse_query(query).1;
        if !stdin {
            (a.stdin, a.done) = (None, Box::new(|| {}));
        }
        let begun = Instant::now();
        info!("attach {ns}/{pod}/{container}: opened{}", if stdin { " (stdin)" } else { "" });
        s.set_read_timeout(None)?;
        let r = crate::exec::attach(begin(s, kube(&[]))?, a);
        info!("attach {ns}/{pod}/{container}: closed after {:.1} s", begun.elapsed().as_secs_f64());
        return r;
    }
    if let (["portForward", ns, pod], true) = (parts.as_slice(), spdy) {
        // The ports are in the client's streams: each connection one of the pod's.
        s.set_read_timeout(None)?;
        write!(s, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\nX-Stream-Protocol-Version: portforward.k8s.io\r\n\r\n")?;
        let raw = s.try_clone()?;
        let begun = Instant::now();
        info!("port-forward {ns}/{pod}: opened");
        let mut open = |p: u16| -> Result<TcpStream, String> {
            let to = runner.forward(ns, pod, p).inspect_err(|e| debug!("port-forward {ns}/{pod}:{p}: {e}"))?;
            debug!("port-forward {ns}/{pod}:{p}: connected");
            let (mine, theirs) = local_pair().map_err(|e| e.to_string())?;
            std::thread::spawn(move || crate::forward::serve(theirs, to));
            Ok(mine)
        };
        let r = crate::forward::relay(&mut s, &raw, false, &mut open);
        info!("port-forward {ns}/{pod}: closed after {:.1} s", begun.elapsed().as_secs_f64());
        return r;
    }
    if let ["portForward", ns, pod] = parts.as_slice() {
        let port = q.get("port").and_then(|p| p.parse::<u16>().ok()).filter(|p| *p > 0);
        match port.ok_or_else(|| "a port is needed".to_string()).and_then(|p| runner.forward(ns, pod, p)) {
            Err(why) => {
                debug!("port-forward {ns}/{pod}:{}: {why}", port.unwrap_or(0));
                answer(&mut s, 400, &why)
            }
            Ok(to) => {
                let begun = Instant::now();
                info!("port-forward {ns}/{pod}:{}: opened", port.unwrap_or(0));
                s.set_read_timeout(None)?;
                s.write_all(b"HTTP/1.1 200 OK\r\n\r\n")?;
                let r = crate::forward::serve(s, to);
                info!("port-forward {ns}/{pod}:{}: closed after {:.1} s", port.unwrap_or(0), begun.elapsed().as_secs_f64());
                return r;
            }
        }
        return Ok(());
    }
    if let ["checkpoint", ns, pod, container] = parts.as_slice() {
        if !first.starts_with("POST ") {
            answer(&mut s, 405, "Method Not Allowed");
            return Ok(());
        }
        let container = crate::api::pct(container);
        // CRIU copies the container's memory: as long as that takes, no read timeout.
        s.set_read_timeout(None)?;
        match runner.checkpoint(ns, pod, &container) {
            Ok(file) => {
                let body = json!({"items": [file.to_string_lossy()]}).to_string();
                let _ = write!(s, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            }
            Err((code, why)) => answer(&mut s, code, &why),
        }
        return Ok(());
    }
    // /logs/: the node's /var/log, a directory as a list of links, as kubelet serves it.
    if parts.first() == Some(&"logs") {
        let rel: Vec<&str> = parts[1..].iter().copied().filter(|p| *p != ".." && *p != ".").collect();
        let file = std::path::Path::new("/var/log").join(rel.join("/"));
        if file.is_dir() {
            let mut names: Vec<String> = std::fs::read_dir(&file).into_iter().flatten().flatten()
                .map(|e| format!("{}{}", e.file_name().to_string_lossy(), if e.path().is_dir() { "/" } else { "" })).collect();
            names.sort();
            let body: String = std::iter::once("<pre>\n".to_string()).chain(names.iter().map(|n| format!("<a href=\"{n}\">{n}</a>\n"))).chain(std::iter::once("</pre>\n".to_string())).collect();
            let _ = write!(s, "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
        } else {
            match std::fs::read(&file) {
                Ok(b) => {
                    let _ = write!(s, "HTTP/1.1 200 OK\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", b.len());
                    let _ = s.write_all(&b);
                }
                Err(_) => answer(&mut s, 404, "404 page not found"),
            }
        }
        return Ok(());
    }
    let ["containerLogs", ns, pod, container] = parts.as_slice() else {
        answer(&mut s, 404, "not found");
        return Ok(());
    };
    let Some((file, running)) = runner.log(ns, pod, container, q.get("previous").map_or(false, |v| v == "true")) else {
        if cfg.simulate {
            answer(&mut s, 200, "");
        } else {
            answer(&mut s, 404, &format!("no log for {ns}/{pod}/{container} on this node"));
        }
        return Ok(());
    };
    let data = std::fs::read(&file).unwrap_or_default();
    // The log's lines as the client asks for them: since a time, the last few, timed or not.
    let timestamps = q.get("timestamps").map_or(false, |v| v == "true");
    let since = q.get("sinceSeconds").and_then(|n| n.parse::<i64>().ok()).map(|n| crate::util::unix() - n)
        .or_else(|| q.get("sinceTime").map(|t| crate::util::epoch(t)));
    let whole = data.len() - data.iter().rposition(|b| *b == b'\n').map_or(data.len(), |i| data.len() - i - 1);
    let render = |chunk: &[u8], at_start: &mut bool| -> Vec<u8> {
        let mut out = Vec::new();
        for l in chunk.split_inclusive(|b| *b == b'\n') {
            let (ts, text) = crate::util::cri_line(l);
            if let (Some(since), Some(ts)) = (since, ts) {
                if crate::util::epoch(ts) < since {
                    continue;
                }
            }
            if timestamps && *at_start {
                out.extend_from_slice(ts.map(String::from).unwrap_or_else(crate::util::now_micro).as_bytes());
                out.push(b' ');
            }
            *at_start = text.ends_with(b"\n");
            out.extend_from_slice(&text);
        }
        out
    };
    let mut at_start = true;
    let mut body = render(&data[..whole], &mut at_start);
    if let Some(n) = q.get("tailLines").and_then(|n| n.parse::<usize>().ok()) {
        let lines: Vec<&[u8]> = body.split_inclusive(|b| *b == b'\n').collect();
        body = lines[lines.len().saturating_sub(n)..].concat();
    }
    let limit = q.get("limitBytes").and_then(|n| n.parse::<usize>().ok());
    if let Some(l) = limit {
        body.truncate(l);
    }
    let data = &data[..whole];
    let follow = q.get("follow").map_or(false, |v| v == "true") && running;
    if !follow {
        write!(s, "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len())?;
        s.write_all(&body)?;
        return Ok(());
    }
    s.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")?;
    let chunk = |s: &mut TcpStream, b: &[u8]| -> std::io::Result<()> {
        if b.is_empty() {
            return Ok(());
        }
        write!(s, "{:x}\r\n", b.len())?;
        s.write_all(b)?;
        s.write_all(b"\r\n")?;
        s.flush()
    };
    chunk(&mut s, &body)?;
    let mut f = std::fs::File::open(&file)?;
    f.seek(SeekFrom::Start(data.len() as u64))?;
    let mut buf = vec![0u8; 32 << 10];
    let mut idle = 0;
    let mut partial: Vec<u8> = Vec::new();
    loop {
        let n = f.read(&mut buf)?;
        if n > 0 {
            // Whole lines only: a line written in two goes once it is all there.
            partial.extend_from_slice(&buf[..n]);
            if let Some(i) = partial.iter().rposition(|b| *b == b'\n') {
                let lines: Vec<u8> = partial.drain(..=i).collect();
                chunk(&mut s, &render(&lines, &mut at_start))?;
            }
            idle = 0;
            continue;
        }
        std::thread::sleep(Duration::from_millis(200));
        idle += 1;
        if idle % 25 == 0 {
            // Every five seconds: is the pod still here, is the client?
            if runner.log(ns, pod, container, false).map_or(true, |(_, r)| !r) {
                break;
            }
            s.set_nonblocking(true)?;
            let gone = matches!(s.peek(&mut [0u8; 1]), Ok(_));
            s.set_nonblocking(false)?;
            if gone {
                return Ok(());
            }
        }
    }
    s.write_all(b"0\r\n\r\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_is_named_in_lower_case() {
        assert_eq!(name_of(None, "Alex\n").as_deref(), Ok("alex"));
        assert_eq!(name_of(None, "DESKTOP-4F2K9QX").as_deref(), Ok("desktop-4f2k9qx"));
        assert_eq!(name_of(Some("Node-1.Home.lan"), "Alex").as_deref(), Ok("node-1.home.lan"));
        for bad in ["my_pc", "", "-a", "a b"] {
            assert!(name_of(Some(bad), "alex").unwrap_err().contains("--name"), "{bad}");
        }
    }

    #[test]
    fn memory_available_leaves_out_the_page_cache() {
        // 8 GiB, 6 GiB of it page cache: MemAvailable counts it free (no MemoryPressure),
        // where usage less inactive_file alone (kubelet's) would call 3 GiB used by active files.
        let mi = "MemTotal:        8388608 kB\nMemFree:          524288 kB\nMemAvailable:    6815744 kB\nActive(file):    3145728 kB\n";
        assert_eq!(memory_available(mi, None), Some(6815744 * 1024));
        // Under a 2 GiB limit, 1.9 GiB used of which 1.5 GiB page cache: 1.6 GiB left.
        let (max, cur, file) = (2u64 << 30, 1900u64 << 20, 1536u64 << 20);
        assert_eq!(memory_available(mi, Some((max, cur, file))), Some(max - (cur - file)));
        // The limit's usage without cache: 50Mi left, under kubelet's 100Mi.
        assert!(memory_available(mi, Some((max, max - (50 << 20), 0))).unwrap() < 100 << 20);
        assert_eq!(memory_available("", None), None);
    }

    /// An API server of one kind of question: whether a user may; and what it was asked.
    fn authorizer(allowed: &'static str) -> (Api, Arc<Mutex<Vec<Value>>>) {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let api = Api { base: client::Url::parse(&format!("http://127.0.0.1:{}", l.local_addr().unwrap().port())).unwrap(), token: None, tls: None };
        let asked = Arc::new(Mutex::new(Vec::new()));
        let seen = asked.clone();
        std::thread::spawn(move || {
            for mut c in l.incoming().flatten() {
                let seen = seen.clone();
                std::thread::spawn(move || {
                    let mut rd = BufReader::new(c.try_clone().unwrap());
                    loop {
                        let (mut first, mut len) = (String::new(), 0usize);
                        if rd.read_line(&mut first).unwrap_or(0) == 0 {
                            return;
                        }
                        loop {
                            let mut h = String::new();
                            if rd.read_line(&mut h).unwrap_or(0) == 0 || h.trim().is_empty() {
                                break;
                            }
                            if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                                len = v.trim().parse().unwrap();
                            }
                        }
                        let mut body = vec![0u8; len];
                        rd.read_exact(&mut body).unwrap();
                        assert!(first.contains("/subjectaccessreviews"), "{first}");
                        let v: Value = serde_json::from_slice(&body).unwrap();
                        let out = json!({"status": {"allowed": v["spec"]["user"] == allowed}}).to_string();
                        seen.lock().unwrap().push(v);
                        let _ = write!(c, "HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{out}", out.len());
                    }
                });
            }
        });
        (api, asked)
    }

    fn a_node(name: &str, api: Api) -> Cfg {
        Cfg { api, name: name.into(), dir: std::env::temp_dir(), runtime: "crun".into(), simulate: true, max_pods: 110, labels: Vec::new(), taints: Vec::new(),
            address: "127.0.0.1".into(), port: 0, token: None, identity: None, ca: Some("ca.crt".into()), pod_cidr: None, cluster_cidr: String::new(), cni: None, cluster_dns: None, workers: 1, proxy: false,
            nodes: 1, static_pods: None, userns_range: None, device_plugins: false }
    }

    #[test]
    fn a_condition_keeps_the_time_it_changed() {
        let nowhere = Api { base: client::Url::parse("http://127.0.0.1:1").unwrap(), token: None, tls: None };
        let cfg = Cfg { simulate: false, ..a_node("conditions-1", nowhere) };
        let of = |st: &Value, t: &str| st["conditions"].as_array().unwrap().iter().find(|c| c["type"] == t).unwrap().clone();
        let long_ago = "2026-01-01T00:00:00Z";
        let before = json!([{"type": "Ready", "status": "True", "lastTransitionTime": long_ago}, {"type": "PIDPressure", "status": "True", "lastTransitionTime": long_ago},
            {"type": "NetworkUnavailable", "status": "False", "lastTransitionTime": long_ago}]);
        let st = cfg.status("crun://1", &before);
        // Still Ready: since then, and seen now. The pressure is over: since now.
        assert_eq!(of(&st, "Ready")["lastTransitionTime"], long_ago);
        assert!(s(&of(&st, "Ready")["lastHeartbeatTime"]) > long_ago);
        assert_eq!(of(&st, "PIDPressure")["lastTransitionTime"], of(&st, "PIDPressure")["lastHeartbeatTime"]);
        // Another's condition is not this one's to send: the patch, a strategic merge, keeps it.
        assert!(!st["conditions"].to_string().contains("NetworkUnavailable"));
        let mut node = json!({"status": {"conditions": before}});
        obj::merge(&mut node, &json!({"status": st}), true);
        assert_eq!(of(&node["status"], "NetworkUnavailable")["lastTransitionTime"], long_ago);
        assert_eq!(node["status"]["conditions"].as_array().unwrap().len(), 5);
        // None known: since now.
        let st = cfg.status("crun://1", &Value::Null);
        assert_eq!(of(&st, "Ready")["lastTransitionTime"], of(&st, "Ready")["lastHeartbeatTime"]);
    }

    #[test]
    fn a_client_certificate_is_allowed_what_its_user_is() {
        let (api, asked) = authorizer("kube-apiserver-kubelet-client");
        let cfg = a_node("certs-1", api);
        let sim = Sim { up: Arc::new(Updates::new()), address: "127.0.0.1".into(), next: Mutex::new(0), base: 0 };
        let get = |path: &str, peer: Option<(&str, &[&str])>| -> String {
            let (mut mine, theirs) = local_pair().unwrap();
            write!(mine, "GET {path} HTTP/1.1\r\nHost: n\r\n\r\n").unwrap();
            serve_log(theirs, &cfg, &sim, peer.map(|(u, g)| (u.to_string(), g.iter().map(|g| g.to_string()).collect()))).unwrap();
            let mut out = String::new();
            let _ = mine.read_to_string(&mut out);
            out.split_whitespace().nth(1).unwrap_or("").to_string()
        };
        // Another node's certificate, signed by the same CA: not let in for that alone.
        assert_eq!(get("/metrics/probes", Some(("system:node:other", &["system:nodes"]))), "403");
        let spec = asked.lock().unwrap()[0]["spec"].clone();
        assert_eq!((&spec["user"], &spec["groups"]), (&json!("system:node:other"), &json!(["system:nodes", "system:authenticated"])));
        assert_eq!(spec["resourceAttributes"], json!({"verb": "get", "resource": "nodes", "subresource": "metrics", "name": "certs-1"}));
        // The API server's, which its RBAC allows; the answer is kept a while.
        for _ in 0..2 {
            assert_eq!(get("/metrics/probes", Some(("kube-apiserver-kubelet-client", &["kubeadm:cluster-admins"]))), "200");
        }
        assert_eq!(asked.lock().unwrap().len(), 2);
        // system:masters is never refused by an API server: it is not asked.
        assert_eq!(get("/metrics/probes", Some(("kib", &["system:masters"]))), "200");
        assert_eq!(asked.lock().unwrap().len(), 2);
        // No certificate, no token.
        assert_eq!(get("/metrics/probes", None), "401");
    }

    #[test]
    fn subresources_as_kubelet_authorizes_them() {
        assert_eq!(subresource("/checkpoint/default/web/nginx"), "checkpoint");
        assert_eq!(subresource("/containerLogs/default/web/nginx"), "proxy");
        assert_eq!(subresource("/exec/default/web/nginx"), "proxy");
        assert_eq!(subresource("/logs/syslog"), "log");
        assert_eq!(subresource("/metrics/cadvisor"), "metrics");
        assert_eq!(subresource("/stats/summary"), "stats");
    }

    #[test]
    fn a_status_patch_is_the_status_under_its_key() {
        let st = json!({"phase": "Running", "podIP": "10.90.1.7", "conditions": [{"type": "Ready", "status": "True", "lastProbeTime": null}], "note": "a \"quoted\" one\n"});
        assert_eq!(status_patch(&st), json!({"status": st}).to_string().into_bytes());
        assert_eq!(status_patch(&Value::Null), b"{\"status\":null}");
    }

    /// An API server of one list and one watch: what `follow` hands on of them.
    #[test]
    fn follow_lists_then_watches() {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        let pod = |name: &str, rv: &str| json!({"metadata": {"name": name, "namespace": "ns", "resourceVersion": rv}, "spec": {"nodeName": "n1", "containers": [{"name": "c"}]}});
        let list = json!({"kind": "PodList", "metadata": {"resourceVersion": "7"}, "items": [pod("a", "5"), pod("b", "6")]}).to_string();
        let events: String = [json!({"type": "ADDED", "object": pod("c", "8")}), json!({"type": "BOOKMARK", "object": {"metadata": {"resourceVersion": "9"}}}),
            json!({"type": "MODIFIED", "object": pod("a", "10")}), json!({"type": "DELETED", "object": pod("b", "11")})].iter().map(|e| format!("{e}\n")).collect();
        std::thread::spawn(move || {
            for mut c in l.incoming().flatten() {
                let (list, events) = (list.clone(), events.clone());
                std::thread::spawn(move || {
                    let mut rd = BufReader::new(c.try_clone().unwrap());
                    loop {
                        let mut first = String::new();
                        if rd.read_line(&mut first).unwrap_or(0) == 0 {
                            return;
                        }
                        let mut h = String::new();
                        while rd.read_line(&mut h).unwrap_or(0) > 0 && !h.trim().is_empty() {
                            h.clear();
                        }
                        if first.contains("watch=1") {
                            // From the list's version; the stream then stays open.
                            assert!(first.contains("resourceVersion=7"), "{first}");
                            let _ = write!(c, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{events}");
                            std::thread::sleep(Duration::from_secs(600));
                            return;
                        }
                        let _ = write!(c, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{list}", list.len());
                    }
                });
            }
        });
        let api = Api { base: client::Url::parse(&format!("http://127.0.0.1:{port}")).unwrap(), token: None, tls: None };
        let (tx, rx) = std::sync::mpsc::channel::<(String, String, Value)>();
        let tx2 = tx.clone();
        std::thread::spawn(move || follow(&api, "/api/v1/pods", |items| {
            for (key, v) in items {
                let _ = tx.send(("LISTED".into(), key, v));
            }
        }, |ty, key, v| {
            let _ = tx2.send((ty.to_string(), key.to_string(), v));
        }));
        let next = || rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(next(), ("LISTED".into(), "pods/ns/a".into(), pod("a", "5")));
        assert_eq!(next(), ("LISTED".into(), "pods/ns/b".into(), pod("b", "6")));
        // Each event with its whole object; a bookmark is not one.
        assert_eq!(next(), ("ADDED".into(), "pods/ns/c".into(), pod("c", "8")));
        assert_eq!(next(), ("MODIFIED".into(), "pods/ns/a".into(), pod("a", "10")));
        assert_eq!(next(), ("DELETED".into(), "pods/ns/b".into(), pod("b", "11")));
    }

    #[test]
    fn updates_worker_serves_again_after_resting() {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        let (tx, rx) = std::sync::mpsc::channel::<String>();
        std::thread::spawn(move || {
            for mut c in l.incoming().flatten() {
                let tx = tx.clone();
                std::thread::spawn(move || {
                    loop {
                        let mut rd = BufReader::new(c.try_clone().unwrap());
                        let mut head = String::new();
                        let mut len = 0usize;
                        loop {
                            let mut line = String::new();
                            if rd.read_line(&mut line).unwrap_or(0) == 0 {
                                return;
                            }
                            if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                                len = v.trim().parse().unwrap_or(0);
                            }
                            head.push_str(&line);
                            if line == "\r\n" {
                                break;
                            }
                        }
                        let mut body = vec![0u8; len];
                        if rd.read_exact(&mut body).is_err() {
                            return;
                        }
                        let _ = tx.send(head.lines().next().unwrap_or("").to_string());
                        if write!(c, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{{}}").is_err() {
                            return;
                        }
                    }
                });
            }
        });
        let api = Api { base: client::Url::parse(&format!("http://127.0.0.1:{port}")).unwrap(), token: None, tls: None };
        let up = Arc::new(Updates::new());
        let (up2, api2) = (up.clone(), api.clone());
        std::thread::spawn(move || up2.work(&api2));
        up.status("pods/ns/first", json!({"phase": "Running"}));
        assert!(rx.recv_timeout(Duration::from_secs(5)).unwrap().starts_with("PATCH /api/v1/namespaces/ns/pods/first/status "));
        // Wait past the 2 s idle rest timeout, then send a second update.
        std::thread::sleep(Duration::from_millis(2200));
        up.status("pods/ns/second", json!({"phase": "Running"}));
        assert!(rx.recv_timeout(Duration::from_secs(5)).unwrap().starts_with("PATCH /api/v1/namespaces/ns/pods/second/status "));
    }
}

#[cfg(test)]
mod guard_tests {
    #[test]
    fn another_agent_on_the_node() {
        let d = std::env::temp_dir().join(format!("kib-proc-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let proc = |pid: &str, cmd: &[&str]| {
            std::fs::create_dir_all(d.join(pid)).unwrap();
            std::fs::write(d.join(pid).join("cmdline"), cmd.join("\0") + "\0").unwrap();
        };
        proc("1", &["/sbin/init"]);
        proc("self", &["kubelet"]);
        assert_eq!(super::other_agent_in(&d), None, "only numbered entries are processes");
        proc("700", &["/usr/bin/containerd-shim-runc-v2", "-namespace", "moby", "-id", "x"]);
        assert_eq!(super::other_agent_in(&d), None, "docker's shims are not kubelet's");
        proc("701", &["/usr/bin/containerd-shim-runc-v2", "-namespace", "k8s.io", "-id", "a"]);
        proc("702", &["/usr/bin/containerd-shim-runc-v2", "-namespace", "k8s.io", "-id", "b"]);
        assert_eq!(super::other_agent_in(&d).as_deref(), Some("2 containerd shims of kubelet's pods (namespace k8s.io) still run here"));
        proc("900", &["/usr/bin/kubelet", "--config=/var/lib/kubelet/config.yaml"]);
        assert_eq!(super::other_agent_in(&d).as_deref(), Some("kubelet runs here (pid 900)"));
        std::fs::remove_dir_all(&d).unwrap();
    }
}
