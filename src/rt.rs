//! Runs a node's pods through an OCI runtime (crun), the way kubelet does with
//! a CRI: a sandbox per pod (a network namespace on the node's bridge, its
//! /etc/hosts and resolv.conf, its volumes), then its init containers one
//! after the other, then its containers side by side, each an OCI bundle over
//! the shared image with kib itself as init. Probes (HTTP, TCP, exec),
//! lifecycle hooks, restarts with back-off, termination messages, graceful
//! stops, and adoption of the containers that kept running while the agent
//! was away.
use crate::client::Api;
use crate::node::{Runner, Updates};
use crate::obj::{self, s};
use crate::waits::Followed;
use crate::{oci, util};
use serde_json::{json, Value};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU8, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

pub mod asks;
mod envfile;
mod image;
mod kept;
mod line;
mod podlevel;
pub mod points;
mod said;
mod view;

use kept::Kept;

const BRIDGE: &str = "kib0";
/// The dummy device the pods' macvlan interfaces and the gateway share when the node makes its own network.
const BUS: &str = "kib0-net";
/// Docker's default capabilities: enough for images that start as root and drop to a user.
const CAPS: [&str; 14] = ["CHOWN", "DAC_OVERRIDE", "FSETID", "FOWNER", "MKNOD", "NET_RAW", "SETGID", "SETUID", "SETFCAP", "SETPCAP",
    "NET_BIND_SERVICE", "SYS_CHROOT", "KILL", "AUDIT_WRITE"];

/// What an interface is given unless told otherwise, and the most kib gives a pod's by itself.
const ETHERNET: u32 = 1500;

/// `--mtu`; none, it follows the node's interfaces.
static MTU: std::sync::OnceLock<u32> = std::sync::OnceLock::new();

pub fn set_mtu(n: &str) -> Result<(), String> {
    let m = n.parse().ok().filter(|m| (576..=65535).contains(m)).ok_or_else(|| format!("{n}: a number from 576 to 65535 expected"))?;
    let _ = MTU.set(m);
    Ok(())
}

/// The largest packet the pods' interfaces are given: that of the interfaces what they send leaves
/// by, the one the node's `address` is on (to the other nodes) and the default route's (to the
/// rest), when less than Ethernet's: 1460 on Google Cloud, 1420 on WireGuard. A pod with more
/// says to each peer that it takes more, and what the peer then sends is dropped before the node:
/// it is told so by ICMP, and where that is filtered the pod waits for ever for what the node
/// itself downloads. Not more than Ethernet's, though the interfaces take it: the way beyond may not.
fn pod_mtu(address: &str) -> u32 {
    let mtu = |i: String| fs::read_to_string(format!("/sys/class/net/{i}/mtu")).ok()?.trim().parse::<u32>().ok();
    let ours = interface_of(address).filter(|i| i != "lo").and_then(mtu);
    let out = default_interface(&fs::read_to_string("/proc/net/route").unwrap_or_default()).and_then(mtu);
    [ours, out].into_iter().flatten().filter(|m| *m >= 576).fold(ETHERNET, u32::min)
}

/// The node's interface that has this address.
fn interface_of(address: &str) -> Option<String> {
    let want: std::net::Ipv4Addr = address.parse().ok()?;
    let mut list: *mut libc::ifaddrs = std::ptr::null_mut();
    if unsafe { libc::getifaddrs(&mut list) } != 0 {
        return None;
    }
    let (mut at, mut found) = (list, None);
    while let (Some(i), None) = (unsafe { at.as_ref() }, &found) {
        if !i.ifa_addr.is_null() && unsafe { (*i.ifa_addr).sa_family } == libc::AF_INET as libc::sa_family_t {
            let a = unsafe { &*(i.ifa_addr as *const libc::sockaddr_in) };
            if u32::from_be(a.sin_addr.s_addr) == u32::from(want) {
                found = Some(unsafe { std::ffi::CStr::from_ptr(i.ifa_name) }.to_string_lossy().into_owned());
            }
        }
        at = i.ifa_next;
    }
    unsafe { libc::freeifaddrs(list) };
    found
}

/// The interface of the default route, the preferred one of several, from /proc/net/route.
fn default_interface(routes: &str) -> Option<String> {
    routes.lines().skip(1).filter_map(|l| {
        let f: Vec<&str> = l.split_whitespace().collect();
        (f.len() > 7 && f[1] == "00000000" && f[7] == "00000000").then(|| (f[6].parse::<u32>().unwrap_or(u32::MAX), f[0].to_string()))
    }).min().map(|(_, i)| i)
}

/// This node's pod network: one /24.
#[derive(Clone)]
pub struct Net {
    /// The first three octets: `10.90.3`.
    pub prefix: String,
    pub cluster: String,
    /// The largest packet of the pods' interfaces and of the bridge.
    mtu: u32,
}

impl Net {
    pub fn new(cidr: &str, cluster: &str) -> Result<Net, String> {
        let (ip, bits) = cidr.split_once('/').ok_or(format!("bad pod network {cidr}"))?;
        if bits != "24" {
            return Err(format!("kib takes a /24 pod network per node, not {cidr}"));
        }
        let prefix = ip.rsplitn(2, '.').nth(1).ok_or(format!("bad pod network {cidr}"))?.to_string();
        Ok(Net { prefix, cluster: cluster.to_string(), mtu: ETHERNET })
    }

    pub fn gateway(&self) -> String {
        format!("{}.1", self.prefix)
    }
}

pub fn sh(program: &str, args: &str) -> bool {
    Command::new(program).args(args.split(' ')).stderr(Stdio::null()).stdout(Stdio::null()).status().map_or(false, |s| s.success())
}

/// Runs `ip` once over several commands.
fn ip_batch(netns: Option<&str>, lines: &[String]) -> Result<(), String> {
    let mut cmd = Command::new("ip");
    if let Some(n) = netns {
        cmd.args(["-n", n]);
    }
    let mut child = cmd.args(["-batch", "-"]).stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::piped()).spawn().map_err(|e| format!("cannot run ip: {e}"))?;
    child.stdin.take().map(|mut i| i.write_all(lines.join("\n").as_bytes()));
    let out = child.wait_with_output().map_err(|e| e.to_string())?;
    if out.status.success() {
        Ok(())
    } else {
        Err(format!("ip: {}", String::from_utf8_lossy(&out.stderr).trim()))
    }
}

pub fn version(runtime: &str) -> String {
    let out = Command::new(runtime).arg("--version").output().ok().and_then(|o| String::from_utf8(o.stdout).ok()).unwrap_or_default();
    let v = out.lines().next().and_then(|l| l.split_whitespace().last()).unwrap_or("unknown");
    format!("{}://{v}", Path::new(runtime).file_name().map_or("crun".into(), |f| f.to_string_lossy().into_owned()))
}

/// What the agent knows of one container of a pod, for its status.
#[derive(Clone, Default)]
struct CState {
    state: Value,
    last: Value,
    restarts: u64,
    /// Restarts in a row the back-off counts (crash_back_off): reset by a run of 10 minutes.
    streak: u32,
    ready: bool,
    started: bool,
    id: String,
    image_id: String,
    /// The resources (requests, limits) the container runs with, as last applied.
    applied: Value,
    /// To be run again once it ends, whatever the restart policy: a resize that needs it.
    resize_restart: bool,
    /// Its image changed: it is replaced.
    swap: image::Swap,
    /// The signal it is stopped with (status.containerStatuses[].stopSignal).
    stop_signal: String,
}

/// One life of one pod on this node: its network, its volumes, its containers.
struct Sandbox {
    key: String,
    uid: String,
    octet: u8,
    /// The first of the pod's 65536 host IDs, for a pod in a user namespace of its own
    /// (hostUsers: false); kept in its directory (kib/userns), for a restarted node to adopt it.
    userns: Option<u64>,
    dir: PathBuf,
    /// Seconds the containers get to stop before they are killed.
    grace: AtomicU32,
    stop: AtomicBool,
    done: AtomicBool,
    /// The running containers' inits, by container name.
    pids: Mutex<HashMap<String, u32>>,
    init: Mutex<Vec<CState>>,
    main: Mutex<Vec<CState>>,
    /// Ephemeral containers started so far (kubectl debug), by name, and their states.
    eph_names: Mutex<Vec<String>>,
    eph: Mutex<Vec<CState>>,
    phase: Mutex<String>,
    initialized: AtomicBool,
    started_at: Mutex<String>,
    /// The latest version of the pod, for the downward API files: the one the runtime
    /// holds (`Runtime::pods`), not a copy of it.
    pod: Mutex<Arc<Kept>>,
    /// The version its containers run by: the one it was started, or taken back, with.
    began: Mutex<Arc<Kept>>,
    /// Its host ports, and whether it is on the host's network: neither ever changes.
    host_ports: Vec<HostPort>,
    host_network: bool,
    /// Why the node failed the pod itself (DeadlineExceeded, Evicted), and how.
    failure: Mutex<Option<(String, String)>>,
    /// Who watches activeDeadlineSeconds.
    deadline: Mutex<Watch>,
    /// Its containers over for good: with the last of them the pod's life goes on to its end.
    over: std::sync::atomic::AtomicUsize,
    /// Its sidecars that run, or are to run again.
    sidecars: std::sync::atomic::AtomicUsize,
    /// The containers are done: the sidecars stop.
    sidecars_off: AtomicBool,
    /// Why kib stopped a container itself (a failed probe, the pod deleted), by container
    /// name: its terminated state's message once it has ended.
    kill_reasons: Mutex<HashMap<String, String>>,
    /// Held while a status is made and handed on: two reports never cross, so an older
    /// state (Running) never lands after a newer one (Failed).
    reporting: Mutex<()>,
    /// The Ready condition last reported: 0 none yet, 1 False, 2 True. The API saying another
    /// (the controllers marked the pod not ready while its node was lost) has it reported again.
    reported_ready: AtomicU8,
    /// What `reconcile` found the last time it looked at the pod held in `pod`: nothing to do as
    /// long as it is the same one, and the Ready condition it has is the one reported.
    settled: AtomicU8,
    /// The pod's address: kib's own network's for its octet, or what the CNI plugins gave
    /// (kept in the pod's directory, kib/ip, for a restarted node to adopt it).
    ip: Mutex<String>,
    /// When the node took the pod, and how many of its containers have started once: for
    /// the usage report's pod start durations.
    begun: Instant,
    mains_started: std::sync::atomic::AtomicUsize,
    /// Its place among the pods that start.
    place: Mutex<Option<line::Place>>,
}

/// The watch of a pod's activeDeadlineSeconds: a thread only for a pod that has one, which may
/// come while it runs.
enum Watch {
    /// The containers are not at it yet.
    NotYet,
    /// They run, without a deadline.
    Unneeded,
    By(std::thread::JoinHandle<()>),
    /// The containers are over.
    Over,
}

impl Sandbox {
    /// Its start is done, or waits for something else: another pod may start.
    fn others_start(&self) {
        drop(lock(&self.place).take());
    }

    /// What the runtime was given for a container.
    fn config(&self, container: &str) -> Value {
        fs::read(self.dir.join("c").join(container).join("config.json")).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default()
    }

    fn ip(&self) -> String {
        lock(&self.ip).clone()
    }

    /// The pod as it is now.
    fn pod(&self) -> Arc<Value> {
        let its = lock(&self.pod).clone();
        its.read()
    }

    /// The pod its containers run by.
    fn began(&self) -> Arc<Value> {
        let its = lock(&self.began).clone();
        its.read()
    }

    /// Whether `reconcile` has nothing to do for `pod`: it looked at this very one already, found
    /// it running as it should, and the Ready condition the API has is the one reported.
    fn unchanged(&self, pod: &Arc<Kept>) -> bool {
        let api = self.settled.load(SeqCst);
        let ours = self.reported_ready.load(SeqCst);
        api != 0 && (api == NO_READY || ours == 0 || api == ours) && !self.done.load(SeqCst) && Arc::ptr_eq(pod, &lock(&self.pod))
    }

    /// `reconcile` is done with `pod`. One with ephemeral containers is looked at every time:
    /// they start once the pod is initialized.
    fn settle(&self, pod: &Value) {
        let ephemeral = pod["spec"]["ephemeralContainers"].as_array().is_some_and(|l| !l.is_empty());
        self.settled.store(if ephemeral { 0 } else { api_ready(pod).map_or(NO_READY, |r| if r { 2 } else { 1 }) }, SeqCst);
        // Asked once the above is said: a container started meanwhile from an image that is not its
        // any more says so (start_container), or is seen here.
        if image::changed(self, pod) {
            self.settled.store(0, SeqCst);
        }
    }
}

/// `Sandbox::settled` for a pod without a Ready condition; otherwise as `reported_ready`.
const NO_READY: u8 = 3;

/// The Ready condition the API has of the pod.
fn api_ready(pod: &Value) -> Option<bool> {
    pod["status"]["conditions"].as_array().into_iter().flatten().find(|c| c["type"] == "Ready").map(|c| c["status"] == "True")
}

pub struct Runtime {
    dir: PathBuf,
    runtime: String,
    net: Net,
    host_ip: String,
    up: Arc<Updates>,
    api: Api,
    boxes: Mutex<HashMap<String, Arc<Sandbox>>>,
    pods: Mutex<HashMap<String, Arc<Kept>>>,
    /// The first list's pods taken back (adopt): until then no pod directory is known to be gone.
    adopted: AtomicBool,
    /// Pods done for good here (Succeeded or Failed), by UID: never started again, even while the
    /// API's copy does not say so yet.
    finished: Mutex<std::collections::HashSet<String>>,
    /// Sandboxes that failed in a row, by pod UID: the next try waits longer (kubelet's backoff).
    sandbox_failures: Mutex<HashMap<String, u32>>,
    /// Pulls that failed in a row, by pod UID and container: the next waits longer (ImagePullBackOff).
    pull_failures: Mutex<HashMap<String, u32>>,
    /// One build at a time per image, so two pods never build the same image twice, while
    /// different images download side by side.
    pull: Mutex<HashMap<String, Arc<Build>>>,
    /// The order downloads take: the node's critical pods' first (its network, its proxy, its
    /// control plane), the others a few at a time once none of those is downloading.
    pull_gate: PullGate,
    line: Arc<line::Line>,
    /// The hostPort rules last written (iptables nat chain KIB-HOSTPORTS).
    hostports: Mutex<String>,
    /// The cluster's network plugins, when they make the pods' networks (kib's bridge otherwise).
    pub cni: Option<crate::cni::Cni>,
}

/// The pods' account tokens: the pod's UID and which one it is, the token, when it was given, and
/// until when it is good.
static TOKENS: Mutex<Vec<(String, String, i64, i64)>> = Mutex::new(Vec::new());
/// The pods' certificates: which one (as above), its key, its chain, and when to ask for another.
static CERTS: Mutex<Vec<(String, String, String, i64)>> = Mutex::new(Vec::new());

/// A copy in the place of what is held, freshly allocated (`Runtime::gather`).
fn anew<T: Clone>(held: &Mutex<T>) {
    let mut held = lock(held);
    *held = held.clone();
}

/// The ConfigMaps and Secrets read during one round over the pods' volumes, each read once however
/// many pods have it: every pod has `kube-root-ca.crt`.
#[derive(Default)]
struct Round {
    read: std::cell::RefCell<HashMap<String, Source>>,
    /// What the volumes looked at last were made from, by its path and its print; nothing when a
    /// part of it was not had, or is another thing, that every round asks for.
    from: std::cell::RefCell<Option<Vec<(String, u64)>>>,
}

/// One of them, when it was read.
struct Source {
    at: Instant,
    /// What tells its text from another; none when it was not had.
    print: Option<u64>,
    /// None when no more than its print was wanted.
    data: Option<Result<Option<Data>, String>>,
}

/// The text of an object of the API's: none when there is no such object.
type Text = Result<Option<Vec<u8>>, String>;

fn print_of(text: &Option<Vec<u8>>) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::hash::DefaultHasher::new();
    text.hash(&mut h);
    h.finish()
}

impl Round {
    /// What `path` was a moment ago, else what it is now: a round may take long, and a pod started
    /// meanwhile is not given back what was there before.
    fn data(&self, path: &str, kind: &str, ask: impl FnOnce() -> Text) -> Result<Option<Data>, String> {
        let known = self.read.borrow().get(path).filter(|s| s.at.elapsed() < Duration::from_secs(1)).and_then(|s| Some((s.print, s.data.clone()?)));
        let (print, data) = known.unwrap_or_else(|| {
            let (at, text) = (Instant::now(), ask());
            let print = text.as_ref().ok().map(print_of);
            let data = text.and_then(|t| t.map(|t| data_of(kind, &t)).transpose());
            self.read.borrow_mut().insert(path.to_string(), Source { at, print, data: Some(data.clone()) });
            (print, data)
        });
        match print {
            Some(print) => drop(self.from.borrow_mut().as_mut().map(|from| from.push((path.to_string(), print)))),
            None => self.ask_again(),
        }
        data
    }

    /// Whether `path` is what had this print, by this round's reading of it.
    fn same(&self, path: &str, print: u64, ask: impl FnOnce() -> Text) -> bool {
        let mut read = self.read.borrow_mut();
        let source = read.entry(path.to_string()).or_insert_with(|| {
            let (at, text) = (Instant::now(), ask());
            Source { at, print: text.as_ref().ok().map(print_of), data: text.err().map(Err) }
        });
        source.print == Some(print)
    }

    /// The volumes looked at now are to be looked at in the next round too, whatever they are made from.
    fn ask_again(&self) {
        *self.from.borrow_mut() = None;
    }
}

/// How long what is in a pod's volumes is taken to be what was written there, as long as nothing
/// it was made from changes: kubelet too looks at the files, and at the age of the tokens, about
/// once a minute.
const VOLUMES_LOOK: Duration = Duration::from_secs(55);

/// A ConfigMap's or a Secret's data, as bytes per key.
type Data = std::rc::Rc<BTreeMap<String, Vec<u8>>>;

fn data_of(kind: &str, text: &[u8]) -> Result<Data, String> {
    let o: Value = serde_json::from_slice(text).map_err(|e| format!("{kind}: {e}"))?;
    let mut out = BTreeMap::new();
    for (k, v) in o["data"].as_object().into_iter().flatten() {
        let bytes = if kind == "secrets" { util::unb64(s(v)).unwrap_or_default() } else { s(v).as_bytes().to_vec() };
        out.insert(k.clone(), bytes);
    }
    for (k, v) in o["binaryData"].as_object().into_iter().flatten() {
        out.insert(k.clone(), util::unb64(s(v)).unwrap_or_default());
    }
    Ok(out.into())
}

/// The node's events (kubelet's: Pulled, Created, Started, Killing, Failed, BackOff), sent
/// by a thread of their own so that no container waits on the API for them.
static EVENTS: std::sync::OnceLock<Mutex<std::sync::mpsc::Sender<Value>>> = std::sync::OnceLock::new();

/// An event about a pod, or one of its containers (`kind`: the list it is in).
fn event(pod: &Value, container: Option<(&str, &str)>, warning: bool, reason: &str, message: &str) {
    if warning {
        crate::telemetry::error(reason);
    }
    let Some(tx) = EVENTS.get() else { return };
    let (ns, name, node) = (s(&pod["metadata"]["namespace"]), s(&pod["metadata"]["name"]), s(&pod["spec"]["nodeName"]));
    let now = util::now();
    let mut obj = json!({"kind": "Pod", "namespace": ns, "name": name, "uid": pod["metadata"]["uid"], "apiVersion": "v1"});
    if let Some((list, c)) = container {
        obj["fieldPath"] = json!(format!("spec.{list}{{{c}}}"));
    }
    let ev = json!({"apiVersion": "v1", "kind": "Event",
        "metadata": {"name": format!("{name}.{}", util::hex(&util::random(8))), "namespace": ns},
        "involvedObject": obj, "reason": reason, "message": message, "type": if warning { "Warning" } else { "Normal" },
        "source": {"component": "kubelet", "host": node}, "firstTimestamp": now, "lastTimestamp": now, "count": 1,
        "reportingComponent": "kubelet", "reportingInstance": node});
    let _ = lock(tx).send(ev);
}

/// Which list of the pod's spec a container is in, for an event's fieldPath.
fn list_of(kind: Kind) -> &'static str {
    match kind {
        Kind::Init | Kind::Sidecar => "initContainers",
        Kind::Main => "containers",
        Kind::Ephemeral => "ephemeralContainers",
    }
}

/// Whether a regular container that exited with `code` runs again: the first of its
/// restartPolicyRules whose exit codes match says so (KEP-5307: Restart, the one action),
/// else its own restartPolicy, else the pod's (`pod_policy`).
fn restarts_after(c: &Value, pod_policy: &str, code: i64) -> bool {
    for r in c["restartPolicyRules"].as_array().into_iter().flatten() {
        let codes = &r["exitCodes"];
        let listed = codes["values"].as_array().is_some_and(|v| v.iter().any(|x| x.as_i64() == Some(code)));
        let matches = match s(&codes["operator"]) {
            "In" => listed,
            "NotIn" => !listed,
            _ => false,
        };
        if matches {
            return r["action"] == "Restart";
        }
    }
    match c["restartPolicy"].as_str().filter(|p| !p.is_empty()).unwrap_or(pod_policy) {
        "Always" => true,
        "OnFailure" => code != 0,
        _ => false,
    }
}

/// Each pod's ephemeral storage as last measured, by pod UID.
static DISK: Mutex<BTreeMap<String, crate::metrics::PodDisk>> = Mutex::new(BTreeMap::new());

/// What a pod has on the node's disk, as kubelet counts its ephemeral storage: each
/// container's writable layer (its overlay's upper directory) and logs, and each emptyDir not
/// in memory. Ten million entries looked at, at most, per pod.
fn measure_disk(dir: &Path, pod: &Value) -> (Vec<(String, u64, u64)>, Vec<(String, u64)>) {
    let mut budget = 10_000_000u64;
    let mut containers = Vec::new();
    let mut entries: Vec<fs::DirEntry> = fs::read_dir(dir.join("c")).into_iter().flatten().flatten().collect();
    entries.sort_by_key(|e| e.file_name());
    for e in entries {
        let cdir = e.path();
        let upper = crate::metrics::du(&cdir.join("upper"), &mut budget);
        let logs = match logdir(&cdir) {
            // An older kib's logs, beside the rest of the container's files: those alone.
            l if l == cdir => fs::read_dir(&cdir).into_iter().flatten().flatten()
                .filter(|f| f.file_name().to_string_lossy().starts_with("console.log"))
                .map(|f| crate::metrics::du(&f.path(), &mut budget)).sum(),
            // A link to the directory under /var/log/pods.
            l => fs::canonicalize(&l).map_or(0, |l| crate::metrics::du(&l, &mut budget)),
        };
        containers.push((e.file_name().to_string_lossy().into_owned(), upper, logs));
    }
    let volumes = pod["spec"]["volumes"].as_array().into_iter().flatten()
        .filter(|v| v["emptyDir"].is_object() && v["emptyDir"]["medium"] != "Memory")
        .map(|v| (s(&v["name"]).to_string(), crate::metrics::du(&dir.join("vol").join(s(&v["name"])), &mut budget))).collect();
    (containers, volumes)
}

/// The last count of a pod's disk: when, how long it took, and what each of its containers had
/// written to a disk by then.
struct Counted {
    at: Instant,
    took: Duration,
    written: Option<Vec<(u64, u64)>>,
}

/// Whether a pod's disk is to be counted again: after a minute, and as much as it takes for
/// the counts to cost about 1 % of a core at most (a runner's docker data, a million files,
/// takes seconds), half an hour at most. A count that long is not made again before that half
/// hour for a pod that wrote less since than a fiftieth of the `used` it holds.
fn disk_due(c: &Counted, used: u64, now: Instant, written: impl FnOnce() -> Option<Vec<(u64, u64)>>) -> bool {
    let (least, most) = (Duration::from_secs(60), Duration::from_secs(30 * 60));
    let (rest, age) = ((c.took * 100).clamp(least, most), now.saturating_duration_since(c.at));
    if age < rest || rest == least || age >= most {
        return age >= rest;
    }
    // Another container, or one started again, counts from nothing: its writes are not known.
    let since = c.written.as_ref().zip(written()).filter(|(a, b)| a.iter().map(|x| x.0).eq(b.iter().map(|x| x.0)))
        .map(|(a, b)| b.iter().map(|x| x.1).sum::<u64>().saturating_sub(a.iter().map(|x| x.1).sum()));
    since.is_none_or(|w| w >= used / 50)
}

/// What each container of a pod has written to a disk since it started, by its cgroup's inode:
/// the kernel's count (cgroup v2, its io controller), more than what is left in its files. None
/// where one has no such count.
fn written(root: &Path, uid: &str) -> Option<Vec<(u64, u64)>> {
    use std::os::unix::fs::MetadataExt;
    let mut all = Vec::new();
    for (_, name) in pod_cgroups(root).into_iter().filter(|(u, _)| u == uid) {
        let cg = root.join(name);
        // A partition and the volume on it both count a write: the most of one, not their sum.
        let most = fs::read_to_string(cg.join("io.stat")).ok()?.lines()
            .filter_map(|l| l.split(' ').find_map(|f| f.strip_prefix("wbytes=")?.parse::<u64>().ok())).max().unwrap_or(0);
        all.push((fs::metadata(&cg).ok()?.ino(), most));
    }
    all.sort_unstable();
    (!all.is_empty()).then_some(all)
}

/// One round over the pods (key, UID, directory, object), each counted when its rest is over
/// (`disk_due`). Until then its last figure stands, under the time of this round: Prometheus drops
/// a sample older than five minutes, and it is still what is known of the pod.
fn disk_round(pods: impl Iterator<Item = (String, String, PathBuf, Arc<Value>)>, last: &BTreeMap<String, crate::metrics::PodDisk>,
    counted: &mut BTreeMap<String, Counted>, written: impl Fn(&str) -> Option<Vec<(u64, u64)>>) -> BTreeMap<String, crate::metrics::PodDisk> {
    let mut found = BTreeMap::new();
    for (key, uid, dir, pod) in pods {
        let from = Instant::now();
        let d = match last.get(&uid) {
            Some(d) if counted.get(&uid).is_some_and(|c| !disk_due(c, d.used(), from, || written(&uid))) => crate::metrics::PodDisk { at: util::unix(), ..d.clone() },
            _ => {
                let (ns, name) = obj::split_key(&key);
                // Before the count: what is written meanwhile is of the next.
                let written = written(&uid);
                let (containers, volumes) = measure_disk(&dir, &pod);
                let at = Instant::now();
                counted.insert(uid.clone(), Counted { at, took: at - from, written });
                crate::metrics::PodDisk { ns: ns.into(), pod: name.into(), uid: uid.clone(), at: util::unix(), containers, volumes }
            }
        };
        found.insert(uid, d);
    }
    counted.retain(|uid, _| found.contains_key(uid));
    found
}

/// Bytes as a quantity is written: 150Gi, 200M, or their number.
fn bytes_as_quantity(b: u64) -> String {
    [("Gi", 1 << 30), ("Mi", 1 << 20), ("Ki", 1 << 10), ("G", 1_000_000_000), ("M", 1_000_000), ("k", 1000)].into_iter()
        .find(|(_, one)| b >= *one && b % one == 0).map_or_else(|| b.to_string(), |(unit, one)| format!("{}{unit}", b / one))
}

/// Why a pod is beyond the disk it may use, in kubelet's words: an emptyDir past its sizeLimit,
/// then the pod past what its containers may use together, then a container past its own limit
/// (writable layer and logs). An emptyDir in memory is held by its mount's size.
fn over_disk(pod: &Value, d: &crate::metrics::PodDisk) -> Option<String> {
    let limit = |q: &Value| obj::quantity(q).filter(|l| *l > 0.0);
    let said = |q: &Value| q.as_str().map_or_else(|| q.to_string(), String::from);
    for v in pod["spec"]["volumes"].as_array().into_iter().flatten() {
        let (name, size) = (s(&v["name"]), &v["emptyDir"]["sizeLimit"]);
        let used = d.volumes.iter().find(|u| u.0 == name).map_or(0, |u| u.1);
        if limit(size).is_some_and(|l| used as f64 > l) {
            return Some(format!("Usage of EmptyDir volume {name:?} exceeds the limit {:?}. ", said(size)));
        }
    }
    let of = |c: &Value| c["resources"]["limits"]["ephemeral-storage"].clone();
    let main = pod["spec"]["containers"].as_array().into_iter().flatten();
    let (sidecars, inits): (Vec<Value>, Vec<Value>) = inits_of(pod).into_iter().partition(|c| c["restartPolicy"] == "Always");
    // Those that run together add up; an init container runs before them.
    let together: f64 = main.clone().chain(&sidecars).filter_map(|c| limit(&of(c))).sum();
    let total = inits.iter().filter_map(|c| limit(&of(c))).fold(together, f64::max);
    if total > 0.0 && d.used() as f64 > total {
        return Some(format!("Pod ephemeral local storage usage exceeds the total limit of containers {}. ", bytes_as_quantity(total as u64)));
    }
    main.filter_map(|c| {
        let used = d.containers.iter().find(|u| u.0 == s(&c["name"])).map_or(0, |u| u.1 + u.2);
        limit(&of(c)).filter(|l| used as f64 > *l)
            .map(|_| format!("Container {} exceeded its local ephemeral storage limit {:?}. ", s(&c["name"]), said(&of(c))))
    }).next()
}

/// Kubelet's eviction for local storage: a pod beyond its limits fails (Evicted), its containers
/// killed a second after they are asked to stop. Not one the node cannot do without, and not
/// before its containers run: one still at its init containers is looked at once they are done.
fn evict_over_disk(sb: &Sandbox, d: &crate::metrics::PodDisk) {
    let pod = sb.pod();
    if sb.stop.load(SeqCst) || *lock(&sb.phase) != "Running" || critical(&pod) {
        return;
    }
    if let Some(message) = over_disk(&pod, d) {
        warn!("pod {}: evicted: {message}", sb.key);
        event(&pod, None, true, "Evicted", &message);
        fail_pod(sb, "Evicted", &message, "the pod uses more of the node's disk than it may", Duration::from_secs(1));
    }
}

/// The node fails a pod itself: its containers are asked to stop, and killed after `grace`.
fn fail_pod(sb: &Sandbox, reason: &str, message: &str, why: &str, grace: Duration) {
    *lock(&sb.failure) = Some((reason.into(), message.into()));
    sb.stop.store(true, SeqCst);
    let until = Instant::now() + grace;
    let pod = sb.pod();
    let pids: Vec<(String, u32)> = lock(&sb.pids).iter().map(|(n, p)| (n.clone(), *p)).collect();
    for (name, pid) in pids {
        killing(sb, &pod, list_named(&pod, &name), &name, &format!("Stopping container {name}: {why}"));
        ask_stop(sb, &name, pid);
    }
    while !lock(&sb.pids).is_empty() && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(50));
    }
    for pid in lock(&sb.pids).values() {
        unsafe { libc::kill(*pid as i32, libc::SIGKILL) };
    }
}

/// kib about to stop a container itself: why, kept for its terminated state's message, and
/// kubelet's Killing event saying it.
fn killing(sb: &Sandbox, pod: &Value, list: &str, name: &str, why: &str) {
    debug!("pod {}: {name}: {why}", sb.key);
    lock(&sb.kill_reasons).insert(name.to_string(), why.to_string());
    event(pod, Some((list, name)), false, "Killing", why);
}

/// The list of the pod's spec a container of that name is in.
fn list_named(pod: &Value, name: &str) -> &'static str {
    let has = |l: &str| pod["spec"][l].as_array().is_some_and(|cs| cs.iter().any(|c| c["name"] == name));
    if has("initContainers") {
        "initContainers"
    } else if has("ephemeralContainers") {
        "ephemeralContainers"
    } else {
        "containers"
    }
}

/// Why a pod's container is stopped as the pod goes: kubelet's "Stopping container", with the
/// DisruptionTarget condition the API set when it says more (preempted by the scheduler,
/// evicted through the API, a taint's NoExecute).
fn stop_reason(pod: &Value, name: &str) -> String {
    let conds = pod["status"]["conditions"].as_array();
    let target = conds.into_iter().flatten().find(|c| c["type"] == "DisruptionTarget" && c["status"] == "True");
    match target {
        Some(c) if !s(&c["reason"]).is_empty() => {
            let msg = s(&c["message"]);
            format!("Stopping container {name}: {}{}", s(&c["reason"]), if msg.is_empty() { String::new() } else { format!(" ({msg})") })
        }
        _ => format!("Stopping container {name}"),
    }
}

/// The MAC address the bridge is given, once for all: left to itself it has the lowest of its
/// ports', another one as pods come and go, and what the other pods send their gateway is lost
/// for seconds, until they ask for its address again. A bridge with pods on it keeps the one
/// they know (`now`, all zeros without a port).
fn bridge_mac(now: Option<&str>) -> &str {
    now.map(str::trim).filter(|m| m.bytes().any(|b| !matches!(b, b'0' | b':'))).unwrap_or("06:00:0a:5a:00:01")
}

/// kib's own pod network on this node: a macvlan gateway on a dummy bus (or a bridge, kept on
/// upgrade or where the kernel has no macvlan), forwarding, room for many neighbours, and the
/// masquerade of what leaves the cluster.
fn own_network(net: &Net) {
    let gw = net.gateway();
    let now = fs::read_to_string(format!("/sys/class/net/{BRIDGE}/address")).ok();
    let exists = Path::new(&format!("/sys/class/net/{BRIDGE}")).exists();
    if !exists {
        let macvlan = (Path::new(&format!("/sys/class/net/{BUS}")).exists() || sh("ip", &format!("link add {BUS} type dummy")))
            && sh("ip", &format!("link set {BUS} mtu 65535 up"))
            && sh("ip", &format!("link add link {BUS} name {BRIDGE} address {} type macvlan mode bridge", bridge_mac(now.as_deref())));
        if !macvlan {
            sh("ip", &format!("link del {BUS}"));
            sh("ip", &format!("link add {BRIDGE} type bridge"));
        }
    } else if Path::new(&format!("/sys/class/net/{BUS}")).exists() {
        sh("ip", &format!("link set {BUS} mtu 65535 up"));
    }
        if !sh("ip", &format!("link set {BRIDGE} mtu {}", net.mtu)) {
            warn!("the bridge {BRIDGE} does not take an MTU of {}: large packets to pods may be lost", net.mtu);
        }
        sh("ip", &format!("link set {BRIDGE} address {}", bridge_mac(now.as_deref())));
        sh("ip", &format!("addr add {gw}/24 dev {BRIDGE}"));
        if !sh("ip", &format!("link set {BRIDGE} up")) {
            error!("cannot bring up the bridge {BRIDGE}: pods will have no network (kib needs root and the `ip` command)");
        }
        let _ = fs::write("/proc/sys/net/ipv4/ip_forward", "1");
        // Every pod is a neighbour on the bridge: past the kernel's default 1024 ARP entries
        // (one table for the whole machine) new neighbours fail to resolve. Raised as
        // kubelet's hosts usually are, where kib runs on the host and may.
        for (k, want) in [("gc_thresh1", 8192u64), ("gc_thresh2", 32768), ("gc_thresh3", 65536)] {
            let f = format!("/proc/sys/net/ipv4/neigh/default/{k}");
            if fs::read_to_string(&f).ok().and_then(|v| v.trim().parse::<u64>().ok()).map_or(false, |v| v < want) && fs::write(&f, want.to_string()).is_err() {
                warn!("cannot raise {f} to {want}: with many pods, new neighbours may fail to resolve");
            }
        }
        let rule = format!("POSTROUTING -s {}.0/24 ! -d {} -j MASQUERADE", net.prefix, net.cluster);
        if !sh("iptables", &format!("-t nat -C {rule}")) && !sh("iptables", &format!("-t nat -A {rule}")) {
            error!("cannot add the iptables NAT rule: pods will not reach outside the cluster");
        }
}

/// What only root may read of the node's state, closed to its other users, as kubelet's and
/// containerd's own directories are: the pods' (their Secrets, their accounts' tokens, their
/// writable layers), the claims' data, the images (their set-uid programs would run here as
/// root), the unpacked checkpoints (a process's memory). `bin` stays open: a container of a pod
/// in a user namespace runs its init from there.
fn private_state(dir: &Path) -> Result<(), String> {
    for d in ["pods", "claims", "images", "checkpoints"] {
        util::private_dir(&dir.join(d)).map_err(|e| format!("{}: {e}", dir.join(d).display()))?;
    }
    Ok(())
}

impl Runtime {
    pub fn new(dir: PathBuf, runtime: String, net: Net, host_ip: String, up: Arc<Updates>, api: Api, cni: Option<crate::cni::Cni>) -> Result<Arc<Runtime>, String> {
        private_state(&dir)?;
        crate::volumes::claims_are_in(&dir);
        init_copy(&dir.join("bin"));
        // Containers' inits become our children once the runtime exits, so we can reap them.
        unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1) };
        let net = Net { mtu: MTU.get().copied().unwrap_or_else(|| pod_mtu(&host_ip)), ..net };
        if cni.is_none() {
            if net.mtu != ETHERNET {
                info!("pod network: MTU {}, {}", net.mtu, if MTU.get().is_some() { "as --mtu says" } else { "that of the node's network" });
            }
            own_network(&net);
        }
        if !sh(&runtime, "--version") {
            error!("cannot run {runtime}: pods will not start");
        }
        let rt = Arc::new(Runtime { dir, runtime, net, host_ip, up, api, boxes: Mutex::new(HashMap::new()), pods: Mutex::new(HashMap::new()), adopted: AtomicBool::new(false), finished: Default::default(), sandbox_failures: Mutex::new(HashMap::new()), pull_failures: Mutex::new(HashMap::new()),
            pull: Mutex::new(HashMap::new()), pull_gate: PullGate::default(), line: Default::default(), hostports: Mutex::new(String::from("-")), cni });
        Self::started(rt)
    }

    /// The rest of the start, once the runtime is made.
    fn started(rt: Arc<Runtime>) -> Result<Arc<Runtime>, String> {
        points::sweep(&rt.dir, &fs::read_to_string("/proc/self/mountinfo").unwrap_or_default(), Duration::ZERO);
        view::prepare(&rt.dir, &rt.runtime);
        let (tx, rx) = std::sync::mpsc::channel::<Value>();
        if EVENTS.set(Mutex::new(tx)).is_ok() {
            let api = rt.api.clone();
            std::thread::spawn(move || {
                let (mut rested, mut said) = (true, said::Said::default());
                loop {
                    let ev = if !rested {
                        match rx.recv_timeout(Duration::from_secs(2)) {
                            Ok(ev) => ev,
                            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                                crate::heap::rest();
                                rested = true;
                                continue;
                            }
                            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                        }
                    } else {
                        match rx.recv() {
                            Ok(ev) => ev,
                            Err(_) => break,
                        }
                    };
                    rested = false;
                    said.send(ev, |method, path, body| match method {
                        "PATCH" => api.lent().merge_patch_quiet(path, body),
                        _ => api.lent().call(method, path, "application/json", body.to_string().as_bytes()).map(drop),
                    });
                }
            });
        }
        // Orphans of the runtime become our children (we are their subreaper): those that ended
        // more than 10 s ago and nobody waits for are reaped, so they do not pile up as zombies.
        std::thread::spawn(|| loop {
            std::thread::sleep(Duration::from_secs(10));
            reap_zombies();
        });
        // Container logs over their limit are rotated, as kubelet's containerLogMaxSize/MaxFiles.
        let w = Arc::downgrade(&rt);
        std::thread::spawn(move || loop {
            std::thread::sleep(Duration::from_secs(10));
            let Some(r) = w.upgrade() else { return };
            let dirs: Vec<PathBuf> = lock(&r.boxes).values().map(|b| b.dir.join("c")).collect();
            drop(r);
            for c in dirs.iter().flat_map(|d| fs::read_dir(d).into_iter().flatten().flatten()) {
                rotate_log(&c.path(), LOG_MAX.load(SeqCst), LOG_FILES.load(SeqCst));
            }
        });
        // Each pod's ephemeral storage, measured by this thread alone, every minute unless that
        // takes long (disk_due): a page or the Summary API reads what it found, never waits on
        // a walk of the disk.
        let w = Arc::downgrade(&rt);
        let mut counted = BTreeMap::new();
        std::thread::spawn(move || loop {
            let Some(r) = w.upgrade() else { return };
            let boxes: Vec<Arc<Sandbox>> = lock(&r.boxes).values().cloned().collect();
            drop(r);
            let last = lock(&DISK).clone();
            let pods = boxes.iter().map(|sb| (sb.key.clone(), sb.uid.clone(), sb.dir.clone(), sb.pod()));
            let found = disk_round(pods, &last, &mut counted, |uid| written(Path::new(CGROUP_ROOT), uid));
            for sb in boxes {
                evict_over_disk(&sb, &found[&sb.uid]);
            }
            *lock(&DISK) = found;
            crate::heap::rest();
            std::thread::sleep(Duration::from_secs(60));
        });
        let r = rt.clone();
        std::thread::spawn(move || {
            let mut n = 0u64;
            // The last error of each pod's volumes given back late: a warning when it changes.
            let mut said: HashMap<String, String> = HashMap::new();
            let mut growing: Option<(Instant, std::thread::JoinHandle<()>)> = None;
            let mut measuring: Option<std::thread::JoinHandle<()>> = None;
            // The version of each running pod last seen here, and whether it is gathered.
            let mut seen: HashMap<String, (usize, bool)> = HashMap::new();
            // What each pod's volumes were last made from, and when.
            let mut made: HashMap<String, (Instant, Arc<Kept>, Vec<(String, u64)>)> = HashMap::new();
            loop {
                // Anything a missed event left behind; every 10 s, volumes brought up to date.
                std::thread::sleep(Duration::from_secs(1));
                let keys: Vec<String> = lock(&r.pods).keys().cloned().collect();
                for k in &keys {
                    r.reconcile(k);
                }
                n += 1;
                // Every 5 min, the image GC (kubelet's thresholds: from 85 % of the disk, to 80 %).
                if n % 300 == 0 {
                    r.image_gc();
                }
                // What the node says of its images (oci::listed): those it had from a kib that kept
                // no name of them are named by the pods, and measured one a minute.
                if n % 60 == 20 {
                    let (names, cache) = (r.images_named(), r.dir.join("images"));
                    names.iter().for_each(|i| oci::name_it(&cache, i));
                    if measuring.as_ref().is_none_or(std::thread::JoinHandle::is_finished) {
                        measuring = Some(std::thread::spawn(move || {
                            oci::measure_one(&cache);
                        }));
                    }
                }
                if n % 10 == 0 {
                    // Volumes of pods gone (a teardown that failed, or kubelet's before kib): given back.
                    let with = crate::volumes::pods_with_volumes();
                    said.retain(|uid, _| with.contains(uid));
                    for uid in with {
                        if !r.dir.join("pods").join(&uid).exists() && !crate::volumes::releasing(&uid) {
                            match crate::volumes::release(&uid) {
                                Ok(_) => drop(said.remove(&uid).map(|_| info!("pod {uid}: its volumes given back at last"))),
                                Err(e) if said.get(&uid) == Some(&e) => debug!("pod {uid}: volumes: {e}"),
                                Err(e) => {
                                    warn!("pod {uid}: volumes: {e}; tried again every 10s");
                                    said.insert(uid, e);
                                }
                            }
                        }
                    }
                    let boxes: Vec<Arc<Sandbox>> = lock(&r.boxes).values().cloned().collect();
                    // The directory of a pod done before it was deleted (nothing follows it any
                    // more): removed with its logs, as kubelet removes a deleted pod's, once
                    // nothing is mounted under it (its teardown is over).
                    let known: std::collections::HashSet<String> = lock(&r.pods).values().map(|p| p.uid.clone())
                        .chain(boxes.iter().map(|b| b.uid.clone())).collect();
                    lock(&r.sandbox_failures).retain(|uid, _| known.contains(uid));
                    lock(&r.finished).retain(|uid| known.contains(uid));
                    let known_id = |id: &str| id.split('/').next().is_some_and(|uid| known.contains(uid));
                    lock(&TOKENS).retain(|(id, ..)| known_id(id));
                    lock(&CERTS).retain(|(id, ..)| known_id(id));
                    // Devices of pods neither running here nor still to run: freed (a pod deleted
                    // while kib was down, or done before it came back).
                    if let (Some(m), true) = (crate::devices::get(), r.adopted.load(SeqCst)) {
                        let finished = lock(&r.finished).clone();
                        let live: std::collections::HashSet<String> = lock(&r.pods).values()
                            .filter(|p| !p.over.load(SeqCst) && !finished.contains(&p.uid))
                            .map(|p| p.uid.clone())
                            .chain(boxes.iter().filter(|b| !b.done.load(SeqCst)).map(|b| b.uid.clone())).collect();
                        m.retain(&live);
                    }
                    lock(&r.pull_failures).retain(|k, _| k.split('/').next().is_some_and(|uid| known.contains(uid)));
                    // The mounts, read once for the pods that go together: they are over, and
                    // nothing is mounted for them any more.
                    let mut mounts: Option<(Instant, String)> = None;
                    for e in fs::read_dir(r.dir.join("pods")).into_iter().flatten().flatten().filter(|_| r.adopted.load(SeqCst)) {
                        let uid = e.file_name().to_string_lossy().into_owned();
                        // A pod made since `known` was read, or only just: not a leftover.
                        if known.contains(&uid) || fresh(&e.path()) || r.knows(&uid) {
                            continue;
                        }
                        // What a teardown left mounted there, detached first (lazily: a busy
                        // mount goes from the tree at once); the directory goes after.
                        if mounts.as_ref().is_none_or(|(at, _)| at.elapsed() > Duration::from_secs(1)) {
                            mounts = fs::read_to_string("/proc/self/mountinfo").ok().map(|m| (Instant::now(), m));
                        }
                        let none = mounts.as_ref().is_some_and(|(_, m)| mounts_at_or_under(&e.path(), m).is_empty());
                        let n = if none { 0 } else { detach_under(&e.path()) };
                        if n > 0 {
                            warn!("pod {uid}: {n} mounts left in its directory, detached lazily");
                        }
                        if none || !mounts_under(&e.path()) {
                            drop_logs(&uid);
                            let _ = fs::remove_dir_all(e.path());
                        }
                    }
                    // Containers of pods gone that left processes behind (a runtime's delete
                    // that failed or ran out of time): killed, their cgroups removed.
                    if r.adopted.load(SeqCst) {
                        for (uid, name) in pod_cgroups(Path::new(CGROUP_ROOT)) {
                            // Its pod read again now, and a cgroup made in the last minute left
                            // alone: a container starting is never taken for a leftover.
                            if !known.contains(&uid) && !fresh(&Path::new(CGROUP_ROOT).join(&name)) && !r.knows(&uid) {
                                let killed = kill_leftovers(&name);
                                if killed > 0 {
                                    warn!("pod {uid}: {killed} processes of container {name} left on the node, killed");
                                }
                            }
                        }
                    }
                    let round = Round::default();
                    made.retain(|uid, _| known.contains(uid));
                    for b in boxes.iter().filter(|b| !b.stop.load(SeqCst) && !b.done.load(SeqCst)) {
                        let pod = lock(&b.pod).clone();
                        let as_made = |(at, then, from): &(Instant, Arc<Kept>, Vec<(String, u64)>)| at.elapsed() < VOLUMES_LOOK && Arc::ptr_eq(then, &pod)
                            && from.iter().all(|(path, print)| round.same(path, *print, || r.text(path)));
                        if made.get(&b.uid).is_some_and(as_made) {
                            continue;
                        }
                        made.remove(&b.uid);
                        // Until it runs, what starts it writes them too.
                        let (at, runs) = (Instant::now(), *lock(&b.phase) == "Running");
                        match r.volumes(&pod.read(), &b.dir, Some(&round), &|| b.stop.load(SeqCst)) {
                            Ok(()) => drop(round.from.take().filter(|_| runs).map(|from| made.insert(b.uid.clone(), (at, pod, from)))),
                            Err(e) => warn!("pod {}: volumes: {e}", b.key),
                        }
                    }
                    // What is held of the pods nothing happened to for ten seconds, put together.
                    let mut gathered = false;
                    seen.retain(|uid, _| known.contains(uid));
                    for b in &boxes {
                        let pod = lock(&b.pod).clone();
                        let now = Arc::as_ptr(&pod) as usize;
                        match seen.get(&b.uid) {
                            Some((then, true)) if *then == now => {}
                            Some((then, false)) if *then == now && b.unchanged(&pod) => {
                                r.gather(b, &pod);
                                seen.insert(b.uid.clone(), (now, true));
                                gathered = true;
                            }
                            _ => drop(seen.insert(b.uid.clone(), (now, false))),
                        }
                    }
                    if gathered {
                        anew(&TOKENS);
                        anew(&CERTS);
                    }
                    // The ConfigMaps and Secrets read, which may be large, are not kept until the
                    // next round.
                    drop(round);
                    crate::heap::rest();
                    // Claims made larger, once a minute: in a thread of its own, one at a time, as
                    // a driver may take its time.
                    if growing.as_ref().is_none_or(|(begun, t)| begun.elapsed() >= Duration::from_secs(60) && t.is_finished()) {
                        let (r, boxes) = (r.clone(), boxes.clone());
                        growing = Some((Instant::now(), std::thread::spawn(move || {
                            for b in boxes.iter().filter(|b| !b.stop.load(SeqCst) && !b.done.load(SeqCst)) {
                                let pod = b.pod();
                                r.grow_claims(&pod);
                            }
                        })));
                    }
                }
            }
        });
        Ok(rt)
    }

    /// Every image a pod of this node names: its containers', init and ephemeral ones', and its
    /// image volumes'.
    fn images_named(&self) -> std::collections::BTreeSet<String> {
        let mut out = std::collections::BTreeSet::new();
        let pods: Vec<Arc<Kept>> = lock(&self.pods).values().cloned().collect();
        for p in pods {
            let p = p.read();
            for c in ["containers", "initContainers", "ephemeralContainers"].iter().flat_map(|l| p["spec"][l].as_array().into_iter().flatten()) {
                out.insert(s(&c["image"]).to_string());
            }
            out.extend(p["spec"]["volumes"].as_array().into_iter().flatten().filter_map(|v| v["image"]["reference"].as_str()).map(String::from));
        }
        out
    }

    /// The image GC in a thread of its own (one at a time), keeping every image a pod of this
    /// node names.
    fn image_gc(self: &Arc<Self>) {
        static RUNNING: AtomicBool = AtomicBool::new(false);
        if RUNNING.swap(true, SeqCst) {
            return;
        }
        let keep: std::collections::HashSet<String> = self.images_named().iter().map(|i| oci::safe_name(i)).collect();
        let (dir, cache, pods) = (self.dir.clone(), self.dir.join("images"), self.dir.join("pods"));
        std::thread::spawn(move || {
            let mounts = fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
            points::sweep(&dir, &mounts, points::UNUSED);
            let held = held_images(&pods, &mounts);
            let removed = oci::gc(&cache, &keep, &held, 85, 80);
            if !removed.is_empty() {
                info!("node: image GC removed {}", removed.join(", "));
            }
            RUNNING.store(false, SeqCst);
        });
    }

    fn reconcile(self: &Arc<Self>, key: &str) {
        let pod = lock(&self.pods).get(key).cloned();
        let mut boxes = lock(&self.boxes);
        // Looked at already, and nothing new since: most pods, every second.
        if let (Some(p), Some(sb)) = (&pod, boxes.get(key)) {
            if sb.unchanged(p) {
                return;
            }
        }
        if let Some(sb) = boxes.get(key).cloned() {
            let same = pod.as_ref().is_some_and(|p| p.uid == sb.uid);
            let held = pod.clone();
            let pod = held.as_ref().map(|p| p.read());
            let deleting = pod.as_ref().map_or(true, |p| !p["metadata"]["deletionTimestamp"].is_null());
            sb.settled.store(0, SeqCst);
            if let (true, Some(p), Some(held)) = (same, &pod, held) {
                let before = std::mem::replace(&mut *lock(&sb.pod), held).read();
                // A deadline given, or shortened.
                if before["spec"]["activeDeadlineSeconds"] != p["spec"]["activeDeadlineSeconds"] {
                    watch_deadline(&sb);
                }
                // Annotations changed: what they ask of the node (kib.io/signal...), in a thread.
                if before["metadata"]["annotations"] != p["metadata"]["annotations"] && !sb.done.load(SeqCst) {
                    let (rt, sb) = (self.clone(), sb.clone());
                    std::thread::spawn(move || asks::handle(&rt, &sb));
                }
                // A new generation of the spec: the status says it was seen (observedGeneration),
                // reported by a thread of its own, as nothing may wait on the API under `boxes`.
                if before["metadata"]["generation"] != p["metadata"]["generation"] && !sb.done.load(SeqCst) {
                    let (rt, sb) = (self.clone(), sb.clone());
                    std::thread::spawn(move || {
                        resize(&rt, &sb);
                        report(&rt, &sb);
                    });
                }
                // Images changed, now or while kib was down.
                if !deleting && !sb.done.load(SeqCst) && !sb.stop.load(SeqCst) {
                    image::follow(self, &sb, p);
                }
                // The API's Ready is not the one last reported (the controllers marked the pod not
                // ready while its node was lost, and it is back): reported again, as kubelet's
                // status manager puts back what differs from what it holds.
                let ours = sb.reported_ready.load(SeqCst);
                if let (Some(r), false) = (api_ready(p), ours == 0 || sb.done.load(SeqCst)) {
                    if r != (ours == 2) {
                        let (rt, sb) = (self.clone(), sb.clone());
                        std::thread::spawn(move || {
                            report(&rt, &sb);
                        });
                    }
                }
                // Ephemeral containers added since: each started once, in the pod as it runs,
                // by a thread of its own (no sandbox lock is taken while `boxes` is held).
                let wanted = p["spec"]["ephemeralContainers"].as_array().map_or(false, |l| !l.is_empty());
                if wanted && p["metadata"]["deletionTimestamp"].is_null() && !sb.done.load(SeqCst) && sb.initialized.load(SeqCst) {
                    let (rt, sb, p) = (self.clone(), sb.clone(), p.clone());
                    std::thread::spawn(move || start_ephemeral(&rt, &sb, &p));
                }
            }
            if !same || deleting {
                if let Some(g) = pod.as_ref().and_then(|p| p["metadata"]["deletionGracePeriodSeconds"].as_u64()) {
                    sb.grace.store(g as u32, SeqCst);
                }
                terminate(self, &sb, pod.as_deref());
            }
            if !sb.done.load(SeqCst) {
                if let (true, false, Some(p)) = (same, deleting, &pod) {
                    sb.settle(p);
                }
                return;
            }
            boxes.remove(key);
            crate::metrics::forget(&sb.uid);
            // Its devices free again, the pod being done or gone (a new one of its name admits anew).
            if let Some(m) = crate::devices::get() {
                m.release(&sb.uid);
            }
            if sb.stop.load(SeqCst) && same && deleting {
                info!("pod {key}: stopped and gone");
                self.up.delete(key, &sb.uid);
                lock(&self.pods).remove(key);
                return;
            }
            if same {
                // Finished for good: Succeeded or Failed (or its sandbox failed: tried again).
                if matches!(lock(&sb.phase).as_str(), "Succeeded" | "Failed") {
                    lock(&self.finished).insert(sb.uid.clone());
                }
                return;
            }
        }
        let Some(held) = pod.filter(|p| !p.over.load(SeqCst)) else { return };
        let p = held.read();
        if !p["metadata"]["deletionTimestamp"].is_null() {
            self.up.delete(key, &held.uid);
            lock(&self.pods).remove(key);
            return;
        }
        if matches!(s(&p["status"]["phase"]), "Succeeded" | "Failed") || lock(&self.finished).contains(&held.uid) {
            held.over.store(true, SeqCst);
            held.rest();
            return;
        }
        // Sysctls outside the safe set (none is allowed beyond it here): rejected, as kubelet does.
        if let Some(bad) = p["spec"]["securityContext"]["sysctls"].as_array().into_iter().flatten().map(|x| sysctl_dotted(s(&x["name"])))
            .find(|n| !SAFE_SYSCTLS.contains(&n.as_str())) {
            warn!("pod {key}: rejected, sysctl {bad} is not allowed");
            self.up.status(key, json!({"phase": "Failed", "reason": "SysctlForbidden",
                "message": format!("Pod forbidden sysctl: \"{bad}\" not allowlisted")}));
            return;
        }
        // Host ports another pod here holds: the pod is rejected, as kubelet's NodePorts admission.
        let mine = host_ports(&p);
        if !mine.is_empty() {
            let taken = boxes.values().filter(|b| !b.done.load(SeqCst)).any(|b| mine.iter().any(|m| b.host_ports.iter().any(|t| ports_conflict(m, t))));
            if taken {
                warn!("pod {key}: rejected, its host ports are taken");
                self.up.status(key, json!({"phase": "Failed", "reason": "NodePorts",
                    "message": "Pod was rejected: Predicate NodePorts failed: node(s) didn't have free ports for the requested pod ports"}));
                return;
            }
        }
        // Devices of the node's device plugins (--device-plugins): picked and allocated before the
        // pod starts, or the pod is refused, as kubelet's device manager admits it. Not under the
        // boxes' lock: the plugin is called.
        if let Some(m) = crate::devices::get() {
            drop(boxes);
            let told = m.refused(&held.uid);
            if let Err(e) = m.admit(&p) {
                if !told {
                    warn!("pod {key}: rejected: {e}");
                    event(&p, None, true, "UnexpectedAdmissionError", &e);
                }
                self.up.status(key, json!({"phase": "Failed", "reason": "UnexpectedAdmissionError", "message": e}));
                return;
            }
            boxes = lock(&self.boxes);
            if boxes.contains_key(key) {
                return; // started meanwhile, by another reconcile
            }
        }
        // A finished pod's sandbox is torn down: its address is free again.
        let Some(octet) = (2..255u8).find(|o| !boxes.values().any(|b| b.octet == *o && !b.done.load(SeqCst))) else {
            return; // the /24 is full; the pod waits
        };
        let dir = self.dir.join("pods").join(&held.uid);
        // Its address: the node's for a host-network pod (its POD_IP, probes and status alike),
        // else kib's network's for its octet, or what the CNI plugins give it.
        let own = if p["spec"]["hostNetwork"] == true { Some(self.host_ip.clone()) } else { self.cni.is_none().then(|| format!("{}.{}", self.net.prefix, octet)) };
        // A pod in a user namespace: a range of host IDs no other pod here has (none for one
        // that also asks for a namespace of the node's: it fails, see user_namespace).
        let host_ns = ["hostNetwork", "hostPID", "hostIPC"].iter().any(|f| p["spec"][*f] == true);
        let userns = (p["spec"]["hostUsers"] == false && !host_ns).then(|| {
            let used: Vec<u64> = boxes.values().filter(|b| !b.done.load(SeqCst)).filter_map(|b| b.userns).collect();
            crate::userns::get().ok().and_then(|pool| crate::userns::free(pool, &used))
        }).flatten();
        let sb = new_box(key, &held, octet, userns, dir, own);
        count_the_stop(&sb, &p);
        boxes.insert(key.to_string(), sb.clone());
        drop(boxes);
        self.follow(sb, false);
        self.sync_hostports();
    }

    /// The node's hostPort DNAT rules, for the pods that run here and are not on the host's
    /// network: to the pod's address and container port, for the host's addresses (or the one
    /// hostIP named), from outside and from the node itself, 127.0.0.1 included.
    fn sync_hostports(&self) {
        // With CNI, host ports are the plugins' (portmap, from runtimeConfig.portMappings).
        if self.cni.is_some() {
            return;
        }
        let mut rules = String::new();
        {
            let boxes = lock(&self.boxes);
            let mut list: Vec<&Arc<Sandbox>> = boxes.values().filter(|b| !b.done.load(SeqCst)).collect();
            list.sort_by(|a, b| a.key.cmp(&b.key));
            for b in list.into_iter().filter(|b| !b.host_network) {
                let ip = b.ip();
                for (proto, hp, host_ip, cp) in &b.host_ports {
                    // Parsed values only in iptables-restore's input (a field could carry lines of rules).
                    if !(host_ip.is_empty() || host_ip.parse::<std::net::Ipv4Addr>().is_ok()) || !matches!(proto.as_str(), "TCP" | "UDP" | "SCTP") {
                        continue;
                    }
                    let p = proto.to_lowercase();
                    let dst = if host_ip.is_empty() || host_ip == "0.0.0.0" { String::new() } else { format!("-d {host_ip}/32 ") };
                    rules.push_str(&format!("-A KIB-HOSTPORTS {dst}-p {p} -m {p} --dport {hp} -j DNAT --to-destination {ip}:{cp}\n"));
                }
            }
        }
        let mut last = lock(&self.hostports);
        if *last == rules {
            return;
        }
        let input = format!("*nat\n:KIB-HOSTPORTS - [0:0]\n{rules}COMMIT\n");
        let ok = Command::new("iptables-restore").arg("--noflush").stdin(Stdio::piped()).stderr(Stdio::piped()).spawn().and_then(|mut c| {
            if let Some(mut i) = c.stdin.take() {
                let _ = i.write_all(input.as_bytes());
            }
            c.wait_with_output()
        }).map_or(false, |o| o.status.success());
        if !ok {
            warn!("host ports: iptables-restore failed");
            return;
        }
        let has = |args: &[&str]| Command::new("iptables").args(args).stderr(Stdio::null()).status().map_or(false, |s| s.success());
        for chain in ["PREROUTING", "OUTPUT"] {
            if !has(&["-t", "nat", "-C", chain, "-m", "addrtype", "--dst-type", "LOCAL", "-j", "KIB-HOSTPORTS"]) {
                let _ = Command::new("iptables").args(["-t", "nat", "-I", chain, "-m", "addrtype", "--dst-type", "LOCAL", "-j", "KIB-HOSTPORTS"]).status();
            }
        }
        // 127.0.0.1:hostPort from the node: routed out, and answered (masqueraded).
        let _ = fs::write("/proc/sys/net/ipv4/conf/all/route_localnet", "1");
        // ...but no packet from outside to the node's loopback addresses (kubelet's rule against
        // CVE-2020-8558): only what the node itself sends, answers and what was DNATed.
        let firewall = ["-t", "filter", "-C", "INPUT", "!", "-i", "lo", "-d", "127.0.0.0/8", "!", "-s", "127.0.0.0/8", "-m", "conntrack", "!", "--ctstate", "RELATED,ESTABLISHED,DNAT", "-j", "DROP"];
        if !has(&firewall) {
            let mut add = firewall.to_vec();
            add[2] = "-I";
            let _ = Command::new("iptables").args(&add).status();
        }
        // A pod that asks for a host port of its own node: the pod behind it would answer it
        // straight, on the network they share, from an address it did not ask. Masqueraded, the
        // answer comes back through the node (as the portmap plugin does); its own port works too.
        let own = format!("{}.0/24", self.net.prefix);
        for masq in [
            &["-t", "nat", "-C", "POSTROUTING", "-s", "127.0.0.0/8", "!", "-d", "127.0.0.0/8", "-j", "MASQUERADE"][..],
            &["-t", "nat", "-C", "POSTROUTING", "-s", &own, "-d", &own, "-m", "conntrack", "--ctstate", "DNAT", "-j", "MASQUERADE"][..],
        ] {
            if !has(masq) {
                let mut add = masq.to_vec();
                add[2] = "-A";
                let _ = Command::new("iptables").args(&add).status();
            }
        }
        *last = rules;
    }

    fn follow(self: &Arc<Self>, sb: Arc<Sandbox>, adopted: bool) {
        if adopted {
            crate::telemetry::count("adopted_pods");
            info!("pod {}: taken back over (uid {})", sb.key, sb.uid);
        } else {
            info!("pod {}: starting (uid {})", sb.key, sb.uid);
        }
        let rt = self.clone();
        let live = |rt: Arc<Runtime>, sb, from| drop(std::thread::Builder::new().stack_size(512 << 10).spawn(move || rt.live(sb, from)));
        if adopted {
            return live(rt, sb, From::Found);
        }
        // What the node cannot do without (its network, its proxy) does not wait for the others.
        if critical(&sb.began()) {
            return live(rt, sb, From::Start);
        }
        let uid = sb.uid.clone();
        self.line.enter(&uid, move |place| {
            *lock(&sb.place) = place;
            live(rt, sb, From::Start);
        });
    }

    /// A pod's life by this thread, to its end or until nothing is left to do but wait for its
    /// containers: other threads then go on from there.
    fn live(self: Arc<Self>, sb: Arc<Sandbox>, from: From) {
        let pod = sb.began();
        let over = run_pod(&self, &pod, &sb, from);
        sb.others_start();
        if over {
            sb.done.store(true, SeqCst);
            self.reconcile(&sb.key);
            self.sync_hostports();
        }
    }

    /// As `live`, for a sidecar: its `i`th init container, `back` its pid when it was found running.
    fn beside(self: Arc<Self>, sb: Arc<Sandbox>, i: usize, from: From, back: Option<u32>) {
        let pod = sb.began();
        match sidecar(&self, &sb, &pod["spec"]["initContainers"][i], i, from, back) {
            Some(its) => self.rest(&sb, Kind::Sidecar, i, its),
            None => drop(sb.sidecars.fetch_sub(1, SeqCst)),
        }
    }

    /// The `i`th container of its kind runs: left to itself, without a thread.
    fn rest(self: &Arc<Self>, sb: &Arc<Sandbox>, kind: Kind, i: usize, its: Started) {
        let (rt, sb) = (self.clone(), sb.clone());
        crate::waits::hand(Box::new(move || rt.at_rest(sb, kind, i, its)))
    }

    /// Looks at its probes when they are due, until it is gone.
    fn at_rest(self: Arc<Self>, sb: Arc<Sandbox>, kind: Kind, i: usize, mut it: Started) {
        let mut next = it.look(&self, &sb);
        if let Some(since) = it.fresh {
            if since.elapsed() < CALM {
                next = Some(next.unwrap_or(CALM).min(CALM));
            } else {
                it = Started { its: it.its, at: it.at.clone(), prober: it.prober.clone(), fresh: None };
            }
        }
        let Started { its, at, prober, fresh } = it;
        its.once(next, move |its, gone| match (gone, kind) {
            (false, _) => self.at_rest(sb, kind, i, Started { its, at, prober, fresh }),
            (true, Kind::Sidecar) => self.beside(sb, i, From::Ended(i, at), None),
            (true, _) => self.live(sb, From::Ended(i, at)),
        });
    }

    /// What is held of a pod that nothing happens to any more: the pod as its text, the rest
    /// copied, one piece after the other, where the pods before it are. As it started it was put
    /// together by several threads, among what they needed for a moment only, and each small piece
    /// left kept a page (4 KiB) or more from being given back: half of the agent's memory after a
    /// node's start, or a rollout.
    fn gather(&self, sb: &Sandbox, pod: &Arc<Kept>) {
        // The one it was started with: the same, unless what it asks for changed since.
        let began = lock(&sb.began).clone();
        if !Arc::ptr_eq(&began, pod) {
            let (began, now) = (began.read(), pod.read());
            let same = |of: fn(&Value) -> &Value| of(&began) == of(&now);
            if same(|p| &p["spec"]) && same(|p| &p["metadata"]["labels"]) && same(|p| &p["metadata"]["annotations"]) {
                *lock(&sb.began) = pod.clone();
            }
        }
        lock(&sb.began).rest();
        pod.rest();
        [&sb.init, &sb.main, &sb.eph].into_iter().for_each(anew);
        [&sb.phase, &sb.started_at, &sb.ip].into_iter().for_each(anew);
        anew(&sb.pids);
        crate::netpol::gather(&sb.uid);
        crate::metrics::gather(&sb.uid);
    }

    /// The pid of a container's init, if the runtime says it runs.
    fn running(&self, id: &str) -> Option<u32> {
        let out = Command::new(&self.runtime).arg("state").arg(id).stderr(Stdio::null()).output().ok()?;
        let state: Value = serde_json::from_slice(&out.stdout).ok()?;
        (state["status"] == "running").then(|| state["pid"].as_u64()).flatten().filter(|p| *p > 0).map(|p| p as u32)
    }

    /// A running pod's network namespace named again when its name is gone (earlier versions
    /// could take it away): its containers could not start again without it.
    fn keep_netns(&self, pod: &Value, uid: &str, octet: u8) {
        let name = format!("kib{octet}");
        if pod["spec"]["hostNetwork"] == true || Path::new(&crate::cni::netns_path(&name)).exists() {
            return;
        }
        let Some(pid) = pod["spec"]["containers"].as_array().into_iter().flatten().find_map(|c| self.running(&cid(uid, s(&c["name"])))) else { return };
        if sh("ip", &format!("netns attach {name} {pid}")) {
            info!("pod {uid}: its network namespace {name} was gone, named again");
        } else {
            warn!("pod {uid}: its network namespace {name} is gone: its containers cannot start again in it");
        }
    }

    /// What one container leaves on the node: the runtime's record, what is left in its
    /// cgroup, and its root mount.
    fn remove_container(&self, cdir: &Path, id: &str) {
        self.runtime_delete(id);
        let killed = kill_leftovers(id);
        if killed > 0 {
            warn!("container {id}: {killed} processes left in its cgroup after the runtime's delete, killed");
        }
        crate::pid1::clear(cdir);
        close_stdin(cdir);
        umount(&cdir.join("rootfs"));
        umount(&cdir.join("lower"));
    }

    /// `crun delete -f`, waited for at most RUNTIME_DELETE: a runtime stuck on a container (a
    /// process in uninterruptible sleep) must not hold its pod's teardown, and its deletion.
    fn runtime_delete(&self, id: &str) {
        if RECORDS_SEEN.load(SeqCst) && record_of(&self.runtime, id).is_some_and(|r| !r.exists()) {
            return; // deleted already: a pod's teardown goes over its containers again
        }
        let child = Command::new(&self.runtime).args(["delete", "-f", id]).stdin(Stdio::null()).stderr(Stdio::null()).stdout(Stdio::null()).spawn();
        if let Ok(c) = child {
            if let Err(e) = util::output_within(c, RUNTIME_DELETE) {
                warn!("container {id}: {} delete: {e}; what is left of it is killed", self.runtime);
            }
        }
    }

    /// Everything a pod leaves on the node, its directory aside: containers, volumes on tmpfs, its network.
    fn teardown(&self, dir: &Path, uid: &str, octet: Option<u8>) {
        self.teardown_with(dir, uid, octet, false);
    }

    /// A teardown; `later`, its CNI DEL is retried by a thread of its own: at kib's start, the
    /// plugins may need the API through a Service (Calico's kubeconfig names 10.96.0.1) that
    /// only answers once kube-proxy, a pod of this node, runs again; nothing waits on it then.
    /// How many mounts it found left under the pod's directory.
    fn teardown_with(&self, dir: &Path, uid: &str, octet: Option<u8>, later: bool) -> usize {
        debug!("pod {uid}: tearing down its sandbox{}", octet.map(|o| format!(" (kib{o})")).unwrap_or_default());
        for entry in fs::read_dir(dir.join("c")).into_iter().flatten().flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            self.remove_container(&entry.path(), &cid(uid, &name));
        }
        // The pod's PID namespace: its holder, the namespace's PID 1, killed with it.
        if let Some(pid) = pidns_pid(dir) {
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
        let _ = fs::remove_file(dir.join("kib").join("pidns"));
        release_ipc(dir);
        // A pod from before sandboxes: one container named after the pod's directory.
        self.runtime_delete(&format!("kib-{uid}"));
        kill_leftovers(&format!("kib-{uid}"));
        umount(&dir.join("rootfs"));
        // Not through a link: one to a claim's volume (a hostPath that is a disk) is not undone here.
        for entry in fs::read_dir(dir.join("vol")).into_iter().flatten().flatten() {
            if entry.file_type().is_ok_and(|t| !t.is_symlink()) {
                umount(&entry.path());
            }
        }
        // The claims' mounts (CSI, NFS) given back, before the pod may go from the API; for a
        // minute at most: past it, the pod goes and they are given back in the background
        // (kubelet waits, and the pod stays Terminating for as long as a driver or server is gone).
        let pod = self.pod_of(uid);
        let id = uid.to_string();
        // A thread for it only when there is something to give back: most pods have no such volume.
        let released = if crate::volumes::has(uid) { util::bounded(RELEASE_WAIT, move || crate::volumes::release(&id)) } else { Some(Ok(Vec::new())) };
        match released {
            Some(Ok(detached)) => {
                for d in detached {
                    if let Some(p) = &pod {
                        event(p, None, true, "FailedUnMount", &format!("UnmountVolume.TearDown did not finish ({d}): the volume was detached lazily, freed once its last user goes"));
                    }
                }
            }
            Some(Err(e)) => {
                warn!("pod {uid}: volumes: {e}; given back in the background");
                if let Some(p) = &pod {
                    event(p, None, true, "FailedUnMount", &format!("{e}; the pod goes, its volumes are given back in the background"));
                }
            }
            None => {
                warn!("pod {uid}: volumes not given back within {}s: the pod goes, they are given back in the background", RELEASE_WAIT.as_secs());
                if let Some(p) = &pod {
                    event(p, None, true, "FailedUnMount", &format!("volumes not unmounted within {}s: the pod goes, they are given back in the background", RELEASE_WAIT.as_secs()));
                }
            }
        }
        // The network the CNI plugins made: DEL with what ADD gave, before its namespace goes.
        if let (Some(cni), Ok(kept)) = (&self.cni, fs::read(dir.join("kib/cni.json"))) {
            if let Ok(kept) = serde_json::from_slice::<Value>(&kept) {
                let pod = self.pod_of(uid);
                // The pod as ADD named it (kept beside its result), when it is gone from the API:
                // a deleted pod's DEL must still name it, or Calico keeps its address.
                let (ns, name) = match &pod {
                    Some(p) => (s(&p["metadata"]["namespace"]).to_string(), s(&p["metadata"]["name"]).to_string()),
                    None => (s(&kept["pod"]["namespace"]).to_string(), s(&kept["pod"]["name"]).to_string()),
                };
                let ports = pod.as_deref().map(cni_ports).unwrap_or_default();
                if later {
                    // Its namespace is gone with this teardown, and its name may be another
                    // pod's by the time the DEL runs: none named (allowed for DEL), so the
                    // plugins give back the address and endpoint without touching a namespace.
                    let mut kept = kept;
                    kept["netns"] = json!("");
                    let (cni, uid, record) = (cni.clone(), uid.to_string(), dir.join("kib/cni.json"));
                    // Gone before the thread looks for the next one.
                    let _ = fs::remove_file(&record);
                    std::thread::spawn(move || {
                        let who = crate::cni::PodRef { namespace: &ns, name: &name, uid: &uid };
                        give_back_later(&uid, &record, Duration::from_secs(15), || cni.del(&kept, &who, &ports));
                    });
                } else {
                    let who = crate::cni::PodRef { namespace: &ns, name: &name, uid };
                    if let Err(e) = cni.del(&kept, &who, &ports) {
                        warn!("pod {uid}: network teardown: {e}");
                    }
                }
            }
            let _ = fs::remove_file(dir.join("kib/cni.json"));
        }
        crate::netpol::gone(uid);
        if let Some(o) = octet {
            crate::link::unwire(&format!("kib{o}"), self.cni.is_none());
        }
        // The octet is free for another pod: a done pod's directory (its logs) stays, and must
        // not name it at the next start of kib.
        let _ = fs::remove_file(dir.join("kib/octet"));
        // The pod's user namespace, its range of IDs free again (once the sandbox is done).
        crate::userns::release(&dir.join("kib/userns-ns"));
        let _ = fs::remove_file(dir.join("kib/userns"));
        // Whatever is still mounted under the pod's directory, detached: its removal must never
        // reach into a mount, and nothing of the pod is to hold the node any more.
        let n = detach_under(dir);
        if n > 0 {
            warn!("pod {uid}: {n} mounts left under its directory after its teardown, detached lazily");
        }
        n
    }

    /// What the API has at `path`; none too when it could not be read, for what does without.
    fn get(&self, path: &str) -> Option<Value> {
        self.look(path).ok().flatten()
    }

    /// One read of the API. None is the API's own word that there is no such thing; anything else
    /// that went wrong, an error.
    fn look(&self, path: &str) -> Result<Option<Value>, String> {
        self.text(path)?.map(|t| serde_json::from_slice(&t).map_err(|e| format!("{}: {e}", path.split('?').next().unwrap_or("")))).transpose()
    }

    fn text(&self, path: &str) -> Text {
        match self.api.lent().call("GET", path, "", &[]) {
            Ok((_, text)) => Ok(Some(text)),
            Err(e) if e.code == 404 => Ok(None),
            Err(e) => Err(format!("{}: {e}", path.split('?').next().unwrap_or(""))),
        }
    }

    /// A token for the pod's service account, from TokenRequest; the one held while it has
    /// more than a fifth of its life left.
    fn account_token(&self, pod: &Value, t: &Value) -> Option<String> {
        let id = format!("{}/{}/{}", s(&pod["metadata"]["uid"]), s(&t["path"]), s(&t["audience"]));
        let now = util::unix();
        if let Some((_, tok, issued, exp)) = lock(&TOKENS).iter().find(|(k, ..)| *k == id) {
            if now < issued + (exp - issued) * 4 / 5 {
                return Some(tok.clone());
            }
        }
        let (ns, name) = (s(&pod["metadata"]["namespace"]), s(&pod["metadata"]["name"]));
        let account = pod["spec"]["serviceAccountName"].as_str().filter(|a| !a.is_empty()).unwrap_or("default");
        let audiences: Vec<&str> = t["audience"].as_str().filter(|a| !a.is_empty()).into_iter().collect();
        let body = json!({"apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest", "spec": {"audiences": audiences,
            "expirationSeconds": t["expirationSeconds"].as_i64().unwrap_or(3600).max(600),
            "boundObjectRef": {"kind": "Pod", "apiVersion": "v1", "name": name, "uid": pod["metadata"]["uid"]}}});
        let path = format!("/api/v1/namespaces/{ns}/serviceaccounts/{}/token", crate::client::q(account));
        let r = self.api.lent().json("POST", &path, Some(&body)).ok()?;
        let token = r["status"]["token"].as_str()?.to_string();
        let exp = r["status"]["expirationTimestamp"].as_str().map(util::epoch).unwrap_or(now + 600);
        let mut l = lock(&TOKENS);
        l.retain(|(k, ..)| *k != id);
        l.push((id, token.clone(), now, exp));
        Some(token)
    }

    /// A pod certificate: an ECDSA P-256 key made here, a PodCertificateRequest with its public
    /// key and a proof of possession (the pod's UID signed), and the chain its signer issues;
    /// kept per pod and volume, renewed past the signer's beginRefreshAt.
    fn pod_certificate(&self, pod: &Value, pc: &Value) -> Option<(String, String)> {
        let id = format!("{}/{}/{}", s(&pod["metadata"]["uid"]), s(&pc["signerName"]), s(&pc["credentialBundlePath"]));
        let now = util::unix();
        if let Some((_, key, chain, refresh)) = lock(&CERTS).iter().find(|(k, ..)| *k == id) {
            if now < *refresh {
                return Some((key.clone(), chain.clone()));
            }
        }
        if pc["keyType"].as_str().unwrap_or("ECDSAP256") != "ECDSAP256" {
            warn!("pod {}: podCertificate keyType {}: kib makes ECDSAP256 keys only", s(&pod["metadata"]["name"]), s(&pc["keyType"]));
            return None;
        }
        let (pkcs8, csr) = stub_pkcs10()?;
        let uid = s(&pod["metadata"]["uid"]).to_string();
        let (ns, name) = (s(&pod["metadata"]["namespace"]), s(&pod["metadata"]["name"]));
        let node = s(&pod["spec"]["nodeName"]).to_string();
        let account = pod["spec"]["serviceAccountName"].as_str().filter(|a| !a.is_empty()).unwrap_or("default");
        let node_uid = self.get(&format!("/api/v1/nodes/{}", crate::client::q(&node))).map(|n| s(&n["metadata"]["uid"]).to_string()).unwrap_or_default();
        let sa_uid = self.get(&format!("/api/v1/namespaces/{ns}/serviceaccounts/{}", crate::client::q(account))).map(|a| s(&a["metadata"]["uid"]).to_string()).unwrap_or_default();
        let mut spec = json!({"signerName": pc["signerName"], "podName": name, "podUID": uid, "serviceAccountName": account, "serviceAccountUID": sa_uid,
            "nodeName": node, "nodeUID": node_uid, "maxExpirationSeconds": pc["maxExpirationSeconds"].as_i64().unwrap_or(86400),
            "stubPKCS10Request": util::b64(&csr)});
        if pc["userAnnotations"].is_object() {
            spec["unverifiedUserAnnotations"] = pc["userAnnotations"].clone();
        }
        let req = json!({"apiVersion": "certificates.k8s.io/v1", "kind": "PodCertificateRequest",
            "metadata": {"generateName": format!("{name}-"), "namespace": ns,
                "ownerReferences": [{"apiVersion": "v1", "kind": "Pod", "name": name, "uid": uid, "controller": false}]}, "spec": spec});
        let base = format!("/apis/certificates.k8s.io/v1/namespaces/{ns}/podcertificaterequests");
        // On a connection of its own: on one kept open, a request that fails is sent again, and this
        // one would make two.
        let made = self.api.conn().json("POST", &base, Some(&req)).ok()?;
        let pcr = s(&made["metadata"]["name"]).to_string();
        // The signer's answer: a chain, or a Denied or Failed condition.
        for _ in 0..120 {
            let Some(cur) = self.get(&format!("{base}/{pcr}")) else { std::thread::sleep(Duration::from_secs(1)); continue };
            if let Some(chain) = cur["status"]["certificateChain"].as_str().filter(|c| !c.is_empty()) {
                let key_pem = pem("PRIVATE KEY", &pkcs8);
                let refresh = cur["status"]["beginRefreshAt"].as_str().map(util::epoch).unwrap_or(now + 3600);
                let mut l = lock(&CERTS);
                l.retain(|(k, ..)| *k != id);
                l.push((id, key_pem.clone(), chain.to_string(), refresh));
                return Some((key_pem, chain.to_string()));
            }
            if cur["status"]["conditions"].as_array().into_iter().flatten().any(|c| (c["type"] == "Denied" || c["type"] == "Failed") && c["status"] == "True") {
                warn!("pod {ns}/{name}: PodCertificateRequest {pcr} was not issued");
                return None;
            }
            std::thread::sleep(Duration::from_secs(1));
        }
        None
    }

    /// The registry credentials of the pod's pull secrets (those that exist).
    fn pull_creds(&self, pod: &Value) -> Vec<oci::Cred> {
        let ns = s(&pod["metadata"]["namespace"]);
        let secrets: Vec<Value> = pod["spec"]["imagePullSecrets"].as_array().into_iter().flatten()
            .filter_map(|r| self.get(&format!("/api/v1/namespaces/{ns}/secrets/{}", crate::client::q(s(&r["name"]))))).collect();
        oci::creds(&secrets)
    }

    /// A pod wants an image: until this is dropped, no pull of it is given up.
    fn want(&self, image: &str) -> Want<'_> {
        let build = lock(&self.pull).entry(image.to_string()).or_default().clone();
        lock(&build.s).wanted += 1;
        Want { rt: self, build }
    }

    /// A ConfigMap's or a Secret's data, as bytes per key; none when there is no such object, an
    /// error when that is not known: one that is optional is not taken for absent then.
    fn source(&self, kind: &str, ns: &str, name: &str) -> Result<Option<Data>, String> {
        self.text(&format!("/api/v1/namespaces/{ns}/{kind}/{}", crate::client::q(name)))?.map(|t| data_of(kind, &t)).transpose()
    }

    /// The node's part of the pod's claims made larger (crate::volumes::grow).
    fn grow_claims(&self, pod: &Value) {
        let patch = |path: &str, body: &Value| self.api.lent().merge_patch_quiet(path, body).map_err(|e| e.to_string());
        for spec in pod["spec"]["volumes"].as_array().into_iter().flatten() {
            let v = &*crate::volumes::as_claim(pod, spec);
            if !v["persistentVolumeClaim"].is_object() {
                continue;
            }
            match crate::volumes::grow(&|p| self.look(p), &patch, pod, v) {
                Ok(None) => {}
                Ok(Some(done)) => event(pod, None, false, "FileSystemResizeSuccessful", &done),
                Err(e) => {
                    warn!("pod {}/{}: volume {}: {e}", s(&pod["metadata"]["namespace"]), s(&pod["metadata"]["name"]), s(&v["name"]));
                    event(pod, None, true, "VolumeResizeFailed", &e);
                }
            }
        }
    }

    /// The files of a volume's ConfigMap or Secret, `src` its source: none when it is optional
    /// and not there.
    fn projected_source(&self, round: Option<&Round>, kind: &str, ns: &str, name: &str, src: &Value, mode: u32) -> Result<Vec<(String, Vec<u8>, u32)>, String> {
        let optional = src["optional"] == true;
        let data = match round {
            Some(round) => {
                let path = format!("/api/v1/namespaces/{ns}/{kind}/{}", crate::client::q(name));
                round.data(&path, kind, || self.text(&path))?
            }
            None => self.source(kind, ns, name)?,
        };
        match data {
            Some(data) => project(&data, &src["items"], mode, optional),
            None if optional => Ok(Vec::new()),
            None => Err(format!("{kind} \"{name}\" not found")),
        }
    }

    /// Makes or refreshes the pod's volumes under `dir/vol`. On the first call a
    /// missing ConfigMap or Secret that is not optional is an error, as for kubelet; so is one
    /// that cannot be read, optional or not. Later, what cannot be had leaves its volume as it
    /// is, and the others are refreshed.
    /// `gone`: the pod stops, an image volume is waited for no more.
    fn volumes(&self, pod: &Value, dir: &Path, round: Option<&Round>, gone: &dyn Fn() -> bool) -> Result<(), String> {
        let first = round.is_none();
        if let Some(round) = round {
            *round.from.borrow_mut() = Some(Vec::new());
        }
        let ask_again = || round.into_iter().for_each(Round::ask_again);
        let ns = s(&pod["metadata"]["namespace"]);
        let gid = pod["spec"]["securityContext"]["fsGroup"].as_u64().map(|g| g as u32);
        'volumes: for spec in pod["spec"]["volumes"].as_array().into_iter().flatten() {
            let v = &*crate::volumes::as_claim(pod, spec);
            let name = s(&v["name"]);
            let path = dir.join("vol").join(name);
            if v["image"].is_object() {
                // An image volume: the image pulled, its files bound read-only (through a link
                // to the extracted image, which mounts follow).
                if first {
                    let reference = s(&v["image"]["reference"]);
                    let always = v["image"]["pullPolicy"] == "Always"
                        || (v["image"]["pullPolicy"].is_null() && (reference.ends_with(":latest") || !reference.rsplit('/').next().unwrap_or("").contains(':')));
                    let root = self.want(reference).pull(reference, always, pod, gone).map_err(|e| format!("image volume {name}: {e}"))?;
                    let _ = fs::create_dir_all(dir.join("vol"));
                    let _ = fs::remove_dir(&path);
                    let _ = fs::remove_file(&path);
                    std::os::unix::fs::symlink(&root, &path).map_err(|e| format!("image volume {name}: {e}"))?;
                }
                continue;
            }
            if first {
                // A claim's link from an earlier start, to a mount since given back (an NFS or CSI
                // directory removed with it): dangling, it would make the directory fail (EEXIST).
                if fs::symlink_metadata(&path).is_ok_and(|m| m.file_type().is_symlink()) && fs::metadata(&path).is_err() {
                    let _ = fs::remove_file(&path);
                }
                fs::create_dir_all(&path).map_err(|e| format!("volume {name}: {e}"))?;
            }
            let mut files: Option<Vec<(String, Vec<u8>, u32)>> = None;
            if v["emptyDir"].is_object() {
                if first {
                    if v["emptyDir"]["medium"] == "Memory" {
                        let size = obj::quantity(&v["emptyDir"]["sizeLimit"]).map(|b| format!(",size={}", b as u64)).unwrap_or_default();
                        mount("tmpfs", &path, "tmpfs", &format!("mode=1777{size}"))?;
                    }
                    let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o1777));
                    own(&path, gid);
                }
            } else if v["persistentVolumeClaim"].is_object() {
                if first {
                    if spec["ephemeral"].is_object() {
                        crate::volumes::own_claim(&|p| self.look(p), pod, v)?;
                    }
                    // The claim's PersistentVolume: kib's own storage, or the volume's own place on
                    // the node (a hostPath, a local disk, an NFS or CSI mount), linked from the pod's
                    // directory; never an empty directory standing in for data elsewhere.
                    match crate::volumes::claim(&|p| self.look(p), pod, v)? {
                        crate::volumes::Source::Kib => {
                            let d = claim_dir(dir, ns, s(&v["persistentVolumeClaim"]["claimName"]));
                            fs::create_dir_all(&d).map_err(|e| e.to_string())?;
                            let _ = fs::set_permissions(&d, fs::Permissions::from_mode(0o777));
                        }
                        crate::volumes::Source::Path(p) => {
                            let _ = fs::remove_dir(&path);
                            let _ = fs::remove_file(&path);
                            std::os::unix::fs::symlink(&p, &path).map_err(|e| format!("volume {name}: {e}"))?;
                        }
                    }
                }
            } else if v["hostPath"].is_object() {
                // Bound straight from the host at the mount.
                let host = s(&v["hostPath"]["path"]);
                match s(&v["hostPath"]["type"]) {
                    // No type: a path not there is made a directory, as containerd's CRI makes it.
                    "DirectoryOrCreate" | "" => drop(fs::create_dir_all(host)),
                    "FileOrCreate" => drop(fs::OpenOptions::new().create(true).append(true).open(host)),
                    _ => {}
                }
            } else if v["configMap"].is_object() || v["secret"].is_object() {
                let (src, kind, key) = if v["configMap"].is_object() { (&v["configMap"], "configmaps", "name") } else { (&v["secret"], "secrets", "secretName") };
                let mode = src["defaultMode"].as_u64().unwrap_or(0o644) as u32;
                match self.projected_source(round, kind, ns, s(&src[key]), src, mode) {
                    Ok(f) => files = Some(f),
                    Err(e) if first => return Err(e),
                    Err(e) => debug!("volume {name}: left as it is: {e}"),
                }
            } else if v["downwardAPI"].is_object() {
                let mode = v["downwardAPI"]["defaultMode"].as_u64().unwrap_or(0o644) as u32;
                files = Some(downward(pod, &v["downwardAPI"]["items"], mode, &self.host_ip));
            } else if v["projected"].is_object() {
                let mode = v["projected"]["defaultMode"].as_u64().unwrap_or(0o644) as u32;
                let mut all = Vec::new();
                for p in v["projected"]["sources"].as_array().into_iter().flatten() {
                    for (src, kind) in [(&p["configMap"], "configmaps"), (&p["secret"], "secrets")] {
                        if !src.is_object() {
                            continue;
                        }
                        match self.projected_source(round, kind, ns, s(&src["name"]), src, mode) {
                            Ok(f) => all.extend(f),
                            Err(e) if first => return Err(e),
                            Err(e) => {
                                debug!("volume {name}: left as it is: {e}");
                                continue 'volumes;
                            }
                        }
                    }
                    if p["downwardAPI"].is_object() {
                        all.extend(downward(pod, &p["downwardAPI"]["items"], mode, &self.host_ip));
                    }
                    if p["podCertificate"].is_object() {
                        // A key made here, its certificate from the signer through a PodCertificateRequest.
                        ask_again();
                        let pc = &p["podCertificate"];
                        match self.pod_certificate(pod, pc) {
                            Some((key_pem, chain)) => {
                                if let Some(bundle) = pc["credentialBundlePath"].as_str().filter(|b| !b.is_empty()) {
                                    all.push((bundle.to_string(), format!("{key_pem}{chain}").into_bytes(), mode));
                                }
                                if let Some(k) = pc["keyPath"].as_str().filter(|k| !k.is_empty()) {
                                    all.push((k.to_string(), key_pem.into_bytes(), mode));
                                }
                                if let Some(c) = pc["certificateChainPath"].as_str().filter(|c| !c.is_empty()) {
                                    all.push((c.to_string(), chain.into_bytes(), mode));
                                }
                            }
                            None if first => return Err(format!("no certificate from signer {} yet", s(&pc["signerName"]))),
                            None => continue 'volumes,
                        }
                    }
                    if p["serviceAccountToken"].is_object() {
                        // A token of the pod's account, bound to the pod, renewed past 80% of its life.
                        let t = &p["serviceAccountToken"];
                        match self.account_token(pod, t) {
                            Some(token) => all.push((s(&t["path"]).to_string(), token.into_bytes(), mode)),
                            None if first => return Err(format!("cannot get a token for service account {}", s(&pod["spec"]["serviceAccountName"]))),
                            None => {
                                ask_again();
                                continue 'volumes;
                            }
                        }
                    }
                    if p["clusterTrustBundle"].is_object() {
                        // The bundles named, or of a signer and a selector, in one PEM file.
                        ask_again();
                        let ctb = &p["clusterTrustBundle"];
                        let found = match ctb["name"].as_str() {
                            Some(n) => self.look(&format!("/apis/certificates.k8s.io/v1/clustertrustbundles/{}", crate::client::q(n))),
                            None => self.look("/apis/certificates.k8s.io/v1/clustertrustbundles"),
                        };
                        let found = match found {
                            Ok(f) => f,
                            Err(e) if first => return Err(e),
                            Err(_) => continue 'volumes,
                        };
                        let bundles: Vec<Value> = match ctb["name"].as_str() {
                            Some(_) => found.into_iter().collect(),
                            None => {
                                let sel = obj::selector_reqs(&ctb["labelSelector"]).unwrap_or_default();
                                found.and_then(|l| l["items"].as_array().cloned()).unwrap_or_default()
                                    .into_iter().filter(|b| b["spec"]["signerName"] == ctb["signerName"] && (!ctb["labelSelector"].is_null() && obj::labels_match(b, &sel))).collect()
                            }
                        };
                        let pem: String = bundles.iter().map(|b| s(&b["spec"]["trustBundle"]).trim_end().to_string() + "\n").collect();
                        if pem.is_empty() && ctb["optional"] != true {
                            if first {
                                return Err("no ClusterTrustBundle matches".into());
                            }
                            continue 'volumes;
                        }
                        // Optional and none found: the file is there, empty, as kubelet writes it.
                        all.push((s(&ctb["path"]).to_string(), pem.into_bytes(), mode));
                    }
                }
                files = Some(all);
            } else if first && crate::volumes::inline_kind(v).is_some() {
                let p = crate::volumes::inline(pod, v)?;
                let _ = fs::remove_dir(&path);
                let _ = fs::remove_file(&path);
                std::os::unix::fs::symlink(&p, &path).map_err(|e| format!("volume {name}: {e}"))?;
            }
            if let Some(f) = files {
                // A projected volume's files belong to the user every container runs as, if one.
                let uid = if v["projected"].is_object() { common_user(pod) } else { None };
                atomic_write_as(&path, &f, uid, gid).map_err(|e| format!("volume {name}: {e}"))?;
            }
        }
        Ok(())
    }

    /// The environment of a container: env and envFrom, references filled in.
    fn environment(&self, pod: &Value, c: &Value, ip: &str) -> Result<Vec<(String, String)>, String> {
        let ns = s(&pod["metadata"]["namespace"]);
        let mut out: Vec<(String, String)> = Vec::new();
        let put = |k: String, v: String, out: &mut Vec<(String, String)>| match out.iter_mut().find(|(a, _)| *a == k) {
            Some(e) => e.1 = v,
            None => out.push((k, v)),
        };
        // The services' variables first (the pod's own env wins): the kubernetes service's
        // always, those of the pod's namespace when enableServiceLinks.
        let linked = pod["spec"]["enableServiceLinks"] != false;
        // Without them a container would not find the API: it waits until they are read, unless
        // the pod is a static one, which may be the API server itself.
        let text = |path: &str| self.text(path).or_else(|e| if is_static(pod) { Ok(None) } else { Err(format!("services: {e}")) });
        let all = if linked { text(&format!("/api/v1/namespaces/{ns}/services"))? } else { None };
        let api = if ns != "default" || !linked { text("/api/v1/namespaces/default/services/kubernetes")? } else { None };
        let bad = |e: serde_json::Error| format!("services: {e}");
        let mut svcs = all.as_ref().map(|t| serde_json::from_slice::<Services>(t)).transpose().map_err(bad)?.and_then(|l| l.items).unwrap_or_default();
        if let Some(k) = &api {
            svcs.retain(|x| x.metadata.name != "kubernetes");
            svcs.push(serde_json::from_slice(k).map_err(bad)?);
        }
        for (k, v) in service_env(svcs) {
            put(k, v, &mut out);
        }
        drop((all, api));
        for f in c["envFrom"].as_array().into_iter().flatten() {
            let prefix = s(&f["prefix"]);
            let (src, kind) = if f["configMapRef"].is_object() { (&f["configMapRef"], "configmaps") } else { (&f["secretRef"], "secrets") };
            match self.source(kind, ns, s(&src["name"]))? {
                Some(data) => {
                    for (k, v) in data.iter() {
                        put(format!("{prefix}{k}"), String::from_utf8_lossy(v).into_owned(), &mut out);
                    }
                }
                None if src["optional"] == true => {}
                None => return Err(format!("{kind} \"{}\" not found", s(&src["name"]))),
            }
        }
        for e in c["env"].as_array().into_iter().flatten() {
            let name = s(&e["name"]).to_string();
            let from = &e["valueFrom"];
            let value = if from["configMapKeyRef"].is_object() || from["secretKeyRef"].is_object() {
                let (r, kind) = if from["configMapKeyRef"].is_object() { (&from["configMapKeyRef"], "configmaps") } else { (&from["secretKeyRef"], "secrets") };
                match self.source(kind, ns, s(&r["name"]))?.and_then(|d| d.get(s(&r["key"])).cloned()) {
                    Some(v) => String::from_utf8_lossy(&v).into_owned(),
                    None if r["optional"] == true => continue,
                    None => return Err(format!("couldn't find key {} in {kind} {ns}/{}", s(&r["key"]), s(&r["name"]))),
                }
            } else if from["fileKeyRef"].is_object() {
                let dir = self.dir.join("pods").join(s(&pod["metadata"]["uid"]));
                match envfile::value(&dir, pod, &from["fileKeyRef"])? {
                    Some(v) => v,
                    None => continue,
                }
            } else if from["resourceFieldRef"].is_object() {
                resource_field(pod, c, &from["resourceFieldRef"])
            } else if from.is_object() {
                expand(s(&e["value"]), from, pod, ip, &self.host_ip)
            } else {
                // $(VAR) of the variables before it, as kubelet expands them.
                expand_vars(s(&e["value"]), &out)
            };
            put(name, value, &mut out);
        }
        Ok(out)
    }
}

/// A new ECDSA P-256 key (PKCS#8) and an empty PKCS#10 request it signs (version 0, no
/// subject, the key, no attributes): what kubelet sends a pod certificate's signer.
fn stub_pkcs10() -> Option<(Vec<u8>, Vec<u8>)> {
    use ring::rand::SystemRandom;
    use ring::signature::{EcdsaKeyPair, KeyPair, ECDSA_P256_SHA256_ASN1_SIGNING};
    let rng = SystemRandom::new();
    let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng).ok()?;
    let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, pkcs8.as_ref(), &rng).ok()?;
    // SubjectPublicKeyInfo of a P-256 key: the fixed header, then the point.
    let mut spki = vec![0x30, 0x59, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01, 0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x03, 0x42, 0x00];
    spki.extend_from_slice(pair.public_key().as_ref());
    let info = der(0x30, &[&[0x02, 0x01, 0x00][..], &[0x30, 0x00], &spki, &[0xa0, 0x00]].concat());
    let sig = pair.sign(&rng, &info).ok()?;
    let mut bits = vec![0u8];
    bits.extend_from_slice(sig.as_ref());
    let alg = [0x30, 0x0a, 0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02];
    Some((pkcs8.as_ref().to_vec(), der(0x30, &[&info[..], &alg, &der(0x03, &bits)].concat())))
}

/// A DER element: its tag, its length, its contents.
fn der(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    match body.len() {
        n if n < 0x80 => out.push(n as u8),
        n if n < 0x100 => out.extend_from_slice(&[0x81, n as u8]),
        n => out.extend_from_slice(&[0x82, (n >> 8) as u8, n as u8]),
    }
    out.extend_from_slice(body);
    out
}

/// DER in PEM: base64 in lines of 64, between the label's markers.
fn pem(label: &str, der: &[u8]) -> String {
    let b = util::b64(der);
    let lines: Vec<&str> = b.as_bytes().chunks(64).map(|c| std::str::from_utf8(c).unwrap_or("")).collect();
    format!("-----BEGIN {label}-----\n{}\n-----END {label}-----\n", lines.join("\n"))
}

/// Where crun keeps what it knows of a container for as long as it is not deleted.
fn record_of(runtime: &str, id: &str) -> Option<PathBuf> {
    if Path::new(runtime).file_name()? != "crun" {
        return None;
    }
    let run = std::env::var_os("XDG_RUNTIME_DIR").filter(|d| !d.is_empty()).map_or_else(|| PathBuf::from("/run"), PathBuf::from);
    Some(run.join("crun").join(id))
}

/// A container just started had its record there: where there is none, there is nothing to delete.
static RECORDS_SEEN: AtomicBool = AtomicBool::new(false);

/// Children that kib waits for by polling: the reaper leaves them alone.
static WAITED: Mutex<Vec<i32>> = Mutex::new(Vec::new());

/// Whether a child has ended and nobody waited for it yet: asked, not reaped.
fn a_child_ended() -> bool {
    let mut ended: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let r = unsafe { libc::waitid(libc::P_ALL, 0, &mut ended, libc::WEXITED | libc::WNOHANG | libc::WNOWAIT) };
    r == 0 && unsafe { ended.si_pid() } != 0
}

/// Reaps the processes the runtime leaves as it starts a container (its first child, that made the
/// second), right after a start: they are ours once it exits, a thousand of them in the ten seconds
/// before `reap_zombies` as a node fills up, and each start goes through them (pivot_root). They
/// are told from what kib started itself, which someone waits for, and from the containers' own
/// first processes, by their session: neither kib's nor one of their own.
fn reap_the_runtimes() {
    let session = |pid: i32| unsafe { libc::getsid(pid) };
    let mine = session(0);
    for _ in 0..64 {
        let mut ended: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let r = unsafe { libc::waitid(libc::P_ALL, 0, &mut ended, libc::WEXITED | libc::WNOHANG | libc::WNOWAIT) };
        let pid = unsafe { ended.si_pid() };
        if r != 0 || pid == 0 || [-1, pid, mine].contains(&session(pid)) || lock(&WAITED).contains(&pid) {
            return;
        }
        unsafe { libc::waitpid(pid, std::ptr::null_mut(), libc::WNOHANG) };
    }
}

/// Reaps this process's zombie children that have been so for a while (see Runtime::new).
fn reap_zombies() {
    if !a_child_ended() {
        return;
    }
    let me = std::process::id();
    let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1) as u64;
    let uptime = fs::read_to_string("/proc/uptime").ok().and_then(|u| u.split_whitespace().next()?.parse::<f64>().ok()).unwrap_or(0.0);
    for task in fs::read_dir(format!("/proc/{me}/task")).into_iter().flatten().flatten() {
        let kids = fs::read_to_string(task.path().join("children")).unwrap_or_default();
        for pid in kids.split_whitespace().filter_map(|p| p.parse::<i32>().ok()) {
            let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) else { continue };
            // After the command's closing parenthesis: state, then 19 more fields to starttime.
            let Some(rest) = stat.rsplit_once(')').map(|(_, r)| r) else { continue };
            let f: Vec<&str> = rest.split_whitespace().collect();
            let started = f.get(19).and_then(|t| t.parse::<u64>().ok()).unwrap_or(u64::MAX) as f64 / ticks as f64;
            if f.first() == Some(&"Z") && uptime - started > 10.0 && !lock(&WAITED).contains(&pid) {
                unsafe { libc::waitpid(pid, std::ptr::null_mut(), libc::WNOHANG) };
            }
        }
    }
}

/// Downloads of pods that are not critical at once, at most: kubelet makes one at a time.
const OTHER_PULLS: usize = 4;
/// How long a pull that is not critical waits for the critical ones, at most: a registry that
/// never answers them must not hold every other pod back.
const CRITICAL_FIRST: Duration = Duration::from_secs(300);

/// A pod the node cannot do without, as kubelet tells them (IsCriticalPod): a static pod or its
/// mirror, or one of the system priorities (system-node-critical, system-cluster-critical).
fn critical(pod: &Value) -> bool {
    pod["spec"]["priority"].as_i64().is_some_and(|p| p >= 2_000_000_000)
        || crate::staticpods::is_mirror(pod)
        || is_static(pod)
}

/// Downloads by turns: a node that comes up with nothing in its store (its first start, kubelet
/// taken over) fetches its network plugin and proxy before gigabytes of other images that share
/// the link and that all wait on them anyway.
#[derive(Default)]
struct PullGate {
    /// Critical downloads going on, other downloads going on.
    n: Mutex<(usize, usize)>,
    turn: Condvar,
}

struct PullTurn<'a> {
    gate: &'a PullGate,
    critical: bool,
}

impl PullGate {
    /// None: the pod was `gone` before its turn came.
    fn enter(&self, critical: bool, what: &str, gone: &dyn Fn() -> bool) -> Option<PullTurn<'_>> {
        let mut n = lock(&self.n);
        if !critical {
            let begun = Instant::now();
            let mut said = false;
            while (n.0 > 0 || n.1 >= OTHER_PULLS) && begun.elapsed() < CRITICAL_FIRST {
                if gone() {
                    return None;
                }
                if !said {
                    debug!("{what}: waits its turn to download ({} critical, {} others downloading)", n.0, n.1);
                    said = true;
                }
                n = self.turn.wait_timeout(n, GONE_LOOK).unwrap_or_else(|e| e.into_inner()).0;
            }
        }
        if critical { n.0 += 1 } else { n.1 += 1 }
        Some(PullTurn { gate: self, critical })
    }
}

impl Drop for PullTurn<'_> {
    fn drop(&mut self) {
        let mut n = lock(&self.gate.n);
        if self.critical { n.0 -= 1 } else { n.1 -= 1 }
        self.gate.turn.notify_all();
    }
}

/// How often a pod that waits for an image looks whether it stops.
const GONE_LOOK: Duration = Duration::from_millis(50);
/// What a wait for an image ends with when its pod stops: never shown as a pull that failed.
const GONE: &str = "the pod is stopping";

/// An image's build in the node's cache (a pull, a checkpoint unpacked). It goes on in a thread
/// of its own, so that a pod that stops leaves at once, and for as long as a pod wants it.
#[derive(Default)]
struct Build {
    s: Mutex<BuildState>,
    ended: Condvar,
}

#[derive(Default)]
struct BuildState {
    /// The pods that want it: those waiting for their turn to download, too.
    wanted: usize,
    going: bool,
}

struct Want<'a> {
    rt: &'a Runtime,
    build: Arc<Build>,
}

impl Drop for Want<'_> {
    fn drop(&mut self) {
        lock(&self.build.s).wanted -= 1;
    }
}

/// Held by a build's thread: dropped, however it ended, the next one may start.
struct Going(Arc<Build>);

impl Drop for Going {
    fn drop(&mut self) {
        lock(&self.0.s).going = false;
        self.0.ended.notify_all();
    }
}

impl Want<'_> {
    /// The image's root directory, pulled with the pod's own credentials.
    fn pull(&self, image: &str, always: bool, pod: &Value, gone: &dyn Fn() -> bool) -> Result<PathBuf, String> {
        let (image, cache, creds) = (image.to_string(), self.rt.dir.join("images"), self.rt.pull_creds(pod));
        self.build(gone, move |off| oci::pull(&image, &cache, always, &creds, off))
    }

    /// Runs `work` once no other build of the image goes on (it then finds what that one made).
    /// It is told when nobody wants it any more. GONE as soon as the pod is.
    fn build(&self, gone: &dyn Fn() -> bool, work: impl FnOnce(&dyn Fn() -> bool) -> Result<PathBuf, String> + Send + 'static) -> Result<PathBuf, String> {
        {
            let mut s = lock(&self.build.s);
            while s.going && !gone() {
                s = self.build.ended.wait_timeout(s, GONE_LOOK).unwrap_or_else(|e| e.into_inner()).0;
            }
            if gone() {
                return Err(GONE.into());
            }
            s.going = true;
        }
        let going = Going(self.build.clone());
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            // Given up once, it stays so: a pod that comes meanwhile waits for its end, then starts anew.
            let over = std::cell::Cell::new(false);
            let got = work(&|| {
                over.set(over.get() || lock(&going.0.s).wanted == 0);
                over.get()
            });
            drop(going);
            let _ = tx.send(got);
        });
        loop {
            match rx.recv_timeout(GONE_LOOK) {
                Ok(got) => return got,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) if gone() => return Err(GONE.into()),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return Err("the pull ended without a result".into()),
            }
        }
    }
}

/// Made or changed in the last minute: the sweeps of leftovers leave it alone.
fn fresh(path: &Path) -> bool {
    fs::metadata(path).and_then(|m| m.modified()).ok()
        .and_then(|t| t.elapsed().ok())
        .is_none_or(|age| age < Duration::from_secs(60))
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn cstr(p: &Path) -> std::ffi::CString {
    std::ffi::CString::new(p.to_string_lossy().as_bytes()).unwrap_or_default()
}

fn mount(src: &str, target: &Path, kind: &str, opts: &str) -> Result<(), String> {
    let (src, kind, opts) = (std::ffi::CString::new(src).unwrap_or_default(), std::ffi::CString::new(kind).unwrap_or_default(), std::ffi::CString::new(opts).unwrap_or_default());
    if unsafe { libc::mount(src.as_ptr(), cstr(target).as_ptr(), kind.as_ptr(), 0, opts.as_ptr() as *const libc::c_void) } != 0 {
        return Err(format!("mount {}: {}", target.display(), std::io::Error::last_os_error()));
    }
    Ok(())
}

fn umount(p: &Path) {
    unsafe { libc::umount2(cstr(p).as_ptr(), libc::MNT_DETACH) };
}

fn own(p: &Path, gid: Option<u32>) {
    own_as(p, None, gid);
}

/// A file's owner and group, those given (the others kept).
fn own_as(p: &Path, uid: Option<u32>, gid: Option<u32>) {
    if uid.is_some() || gid.is_some() {
        unsafe { libc::chown(cstr(p).as_ptr(), uid.unwrap_or(u32::MAX), gid.unwrap_or(u32::MAX)) };
    }
}

/// The runAsUser every container of the pod has (its own or the pod's), if they all have one.
fn common_user(pod: &Value) -> Option<u32> {
    let pod_uid = pod["spec"]["securityContext"]["runAsUser"].as_u64();
    let mut uids = ["initContainers", "containers"].iter().flat_map(|l| pod["spec"][*l].as_array().cloned().unwrap_or_default())
        .map(|c| c["securityContext"]["runAsUser"].as_u64().or(pod_uid));
    let first = uids.next()??;
    uids.all(|u| u == Some(first)).then_some(first as u32)
}

/// The files of a ConfigMap or Secret volume: every key, or the items asked for, with their modes.
/// A key the items name that is not there is an error, unless the source is optional: then
/// it is left out, as kubelet does.
fn project(data: &BTreeMap<String, Vec<u8>>, items: &Value, mode: u32, optional: bool) -> Result<Vec<(String, Vec<u8>, u32)>, String> {
    let Some(items) = items.as_array().filter(|i| !i.is_empty()) else {
        return Ok(data.iter().map(|(k, v)| (k.clone(), v.clone(), mode)).collect());
    };
    let mut out = Vec::new();
    for i in items {
        let key = s(&i["key"]);
        let Some(v) = data.get(key) else {
            if optional {
                continue;
            }
            return Err(format!("the key {key} is not there"));
        };
        out.push((s(&i["path"]).to_string(), v.clone(), i["mode"].as_u64().map_or(mode, |m| m as u32)));
    }
    Ok(out)
}

/// The files of a downward API volume.
fn downward(pod: &Value, items: &Value, mode: u32, host_ip: &str) -> Vec<(String, Vec<u8>, u32)> {
    let mut out = Vec::new();
    for i in items.as_array().into_iter().flatten() {
        let m = i["mode"].as_u64().map_or(mode, |m| m as u32);
        let text = if let Some(f) = i["fieldRef"]["fieldPath"].as_str() {
            match f {
                "metadata.labels" | "metadata.annotations" => {
                    let map = &pod["metadata"][if f == "metadata.labels" { "labels" } else { "annotations" }];
                    let mut lines: Vec<String> = map.as_object().into_iter().flatten().map(|(k, v)| format!("{k}={}", Value::String(s(v).into()))).collect();
                    lines.sort();
                    lines.join("\n")
                }
                _ => expand("", &i, pod, s(&pod["status"]["podIP"]), host_ip),
            }
        } else if i["resourceFieldRef"].is_object() {
            let name = s(&i["resourceFieldRef"]["containerName"]);
            let c = pod["spec"]["containers"].as_array().and_then(|cs| cs.iter().find(|c| c["name"] == name).or(cs.first())).cloned().unwrap_or(Value::Null);
            resource_field(pod, &c, &i["resourceFieldRef"])
        } else {
            continue;
        };
        out.push((s(&i["path"]).to_string(), text.into_bytes(), m));
    }
    out
}

/// A container's resource as the downward API gives it: its limit (the node's capacity
/// when it has none) or request, in units of the divisor, rounded up.
fn resource_field(pod: &Value, c: &Value, r: &Value) -> String {
    let res = s(&r["resource"]);
    let (kind, what) = res.split_once('.').unwrap_or(("limits", res));
    let own = || Some(&pod["spec"]["resources"]["limits"][what]).filter(|_| kind == "limits" && obj::pod_level(what)).and_then(obj::quantity).filter(|q| *q > 0.0);
    let value = obj::quantity(&c["resources"][kind][what]).or_else(own).unwrap_or_else(|| match (kind, what) {
        ("limits", "cpu") => std::thread::available_parallelism().map_or(1, |n| n.get()) as f64,
        ("limits", "memory") => fs::read_to_string("/proc/meminfo").ok().and_then(|m| {
            m.lines().find(|l| l.starts_with("MemTotal:"))?.split_whitespace().nth(1)?.parse::<f64>().ok()
        }).unwrap_or(0.0) * 1024.0,
        ("limits", "ephemeral-storage") => 0.0,
        _ => 0.0,
    });
    let divisor = obj::quantity(&r["divisor"]).filter(|d| *d > 0.0).unwrap_or(1.0);
    format!("{}", (value / divisor).ceil() as i64)
}

/// Writes a volume's files the way kubelet's atomic writer does: into a fresh
/// `..<time>` directory, then one rename of the `..data` link, so a reader never
/// sees half an update; each top-level name is a link through `..data`.
/// A pod's host ports, as the CNI plugins take them (runtimeConfig.portMappings).
fn cni_ports(pod: &Value) -> Vec<crate::cni::Port> {
    host_ports(pod).into_iter().map(|(protocol, host_port, host_ip, container_port)| crate::cni::Port { host_port, container_port, protocol, host_ip }).collect()
}

/// Docker's default device rules: nothing but creating nodes, then the usual character
/// devices (null, zero, full, random, urandom, tty, ptmx, ptys, tun); a container must not open
/// the node's disks.
fn with_devices(mut resources: Value) -> Value {
    let dev = |t: &str, major: Option<i64>, minor: Option<i64>, access: &str| {
        let mut d = json!({"allow": true, "type": t, "access": access});
        if let Some(m) = major {
            d["major"] = json!(m);
        }
        if let Some(m) = minor {
            d["minor"] = json!(m);
        }
        d
    };
    resources["devices"] = json!([
        {"allow": false, "access": "rwm"},
        dev("c", None, None, "m"), dev("b", None, None, "m"),
        dev("c", Some(1), Some(3), "rwm"), dev("c", Some(1), Some(5), "rwm"), dev("c", Some(1), Some(7), "rwm"),
        dev("c", Some(1), Some(8), "rwm"), dev("c", Some(1), Some(9), "rwm"), dev("c", Some(5), Some(0), "rwm"),
        dev("c", Some(5), Some(2), "rwm"), dev("c", Some(136), None, "rwm"), dev("c", Some(10), Some(200), "rwm"),
    ]);
    resources
}

/// The holder of a pod's PID namespace, when it is alive: its PID on the node.
fn pidns_pid(dir: &Path) -> Option<i32> {
    let pid: i32 = fs::read_to_string(dir.join("kib").join("pidns")).ok()?.trim().parse().ok()?;
    // Alive, and still kib's holder (not a PID reused since).
    let cmd = fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    cmd.split(|b| *b == 0).nth(1).filter(|a| *a == b"pidns-hold").map(|_| pid)
}

/// A PID namespace for a pod sharing its process namespace, made unless one is alive: `kib
/// pidns-hold FILE` enters a new one and forks its PID 1, whose node PID it writes in FILE.
fn ensure_pidns(dir: &Path) -> Result<i32, String> {
    if let Some(pid) = pidns_pid(dir) {
        return Ok(pid);
    }
    let file = dir.join("kib").join("pidns");
    let _ = fs::create_dir_all(dir.join("kib"));
    let _ = fs::remove_file(&file);
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    // In the pod's user namespace, if it has one: its containers mount its /proc.
    let mut cmd = Command::new(exe);
    cmd.arg("pidns-hold").arg(&file);
    if crate::userns::kept(&dir.join("kib/userns-ns")) {
        cmd.arg(dir.join("kib/userns-ns"));
    }
    let st = cmd.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).status().map_err(|e| e.to_string())?;
    if !st.success() {
        return Err("could not make the pod's PID namespace".into());
    }
    pidns_pid(dir).ok_or_else(|| "the pod's PID namespace has no holder".into())
}

/// `kib pidns-hold FILE`: a new PID namespace whose PID 1 reaps the orphans of the pod's
/// containers until it is killed; the PID of that PID 1 on the node is written in FILE. With
/// USERNS, the pod's user namespace kept there, the PID namespace is that namespace's.
pub fn pidns_hold(file: String, userns: Option<String>) -> ! {
    unsafe {
        if let Some(ns) = userns {
            let Ok(f) = fs::File::open(ns) else { std::process::exit(1) };
            if libc::setns(std::os::fd::AsRawFd::as_raw_fd(&f), libc::CLONE_NEWUSER) != 0 {
                std::process::exit(1);
            }
        }
        if libc::unshare(libc::CLONE_NEWPID) != 0 {
            std::process::exit(1);
        }
        match libc::fork() {
            -1 => std::process::exit(1),
            0 => {
                libc::setsid();
                let mut status = 0;
                loop {
                    if libc::waitpid(-1, &mut status, 0) < 0 {
                        libc::sleep(1);
                    }
                }
            }
            child => {
                let ok = fs::write(&file, format!("{child}\n")).is_ok();
                std::process::exit(if ok { 0 } else { 1 });
            }
        }
    }
}

/// Whether something is mounted at `p`: it is on another filesystem than its directory.
fn mount_point(p: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    match (fs::symlink_metadata(p), p.parent().map(fs::metadata)) {
        (Ok(m), Some(Ok(d))) => m.dev() != d.dev(),
        _ => false,
    }
}

/// The pod's IPC namespace and /dev/shm, shared by its containers as kubelet's sandbox shares
/// them (System V IPC, POSIX shared memory and message queues across containers). The
/// namespace is made by a thread of kib's and bind-mounted on kib/ipc, the shm a tmpfs on
/// kib/shm (64Mi, containerd's size): both are mounts, so they outlive kib's restarts and a
/// container started again joins them. A hostIPC pod has the node's, and nothing here.
fn ensure_ipc(dir: &Path, pod: &Value) -> Result<(), String> {
    if pod["spec"]["hostIPC"] == true {
        return Ok(());
    }
    let file = dir.join("kib/ipc");
    if !mount_point(&file) {
        fs::File::create(&file).map_err(|e| format!("ipc namespace: {e}"))?;
        let target = cstr(&file);
        // Its own thread, for unshare changes the calling thread's namespace only, and the
        // thread ends with its job: the mount holds the namespace from then on.
        let made = std::thread::spawn(move || unsafe {
            if libc::unshare(libc::CLONE_NEWIPC) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            let src = c"/proc/thread-self/ns/ipc";
            if libc::mount(src.as_ptr(), target.as_ptr(), std::ptr::null(), libc::MS_BIND, std::ptr::null()) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        }).join().map_err(|_| "ipc namespace: the thread making it panicked".to_string())?;
        made.map_err(|e| format!("ipc namespace: {e}"))?;
    }
    let shm = dir.join("kib/shm");
    if !mount_point(&shm) {
        fs::create_dir_all(&shm).map_err(|e| format!("/dev/shm: {e}"))?;
        let (src, opts) = (c"shm", c"mode=1777,size=65536k");
        let flags = libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC;
        if unsafe { libc::mount(src.as_ptr(), cstr(&shm).as_ptr(), c"tmpfs".as_ptr(), flags, opts.as_ptr().cast()) } != 0 {
            return Err(format!("/dev/shm: {}", std::io::Error::last_os_error()));
        }
    }
    Ok(())
}

/// The pod's IPC namespace and /dev/shm (ensure_ipc) given back, its shared memory freed with them.
fn release_ipc(dir: &Path) {
    for m in ["kib/shm", "kib/ipc"] {
        if mount_point(&dir.join(m)) {
            umount(&dir.join(m));
        }
    }
    let _ = fs::remove_file(dir.join("kib/ipc"));
    let _ = fs::remove_dir(dir.join("kib/shm"));
}

/// The IPC namespace and the /dev/shm of a container of the pod in `dir`: the node's for a
/// hostIPC pod, the pod's when its sandbox made them (ensure_ipc), else its own (a pod from a
/// kib before them, taken back over).
fn ipc_of(dir: &Path, pod: &Value) -> (Value, Option<String>) {
    if pod["spec"]["hostIPC"] == true {
        return (Value::Null, Some("/dev/shm".into()));
    }
    let (ns, shm) = (dir.join("kib/ipc"), dir.join("kib/shm"));
    if mount_point(&ns) && mount_point(&shm) {
        return (json!({"type": "ipc", "path": ns.to_string_lossy()}), Some(shm.to_string_lossy().into_owned()));
    }
    (json!({"type": "ipc"}), None)
}

/// A file descriptor sent over a Unix socket (SCM_RIGHTS): a terminal's master from the runtime.
pub fn recv_fd(sock: &std::os::unix::net::UnixStream) -> std::io::Result<fs::File> {
    use std::os::fd::{AsRawFd, FromRawFd};
    let mut data = [0u8; 4096];
    let mut iov = libc::iovec { iov_base: data.as_mut_ptr().cast(), iov_len: data.len() };
    let space = unsafe { libc::CMSG_SPACE(std::mem::size_of::<libc::c_int>() as u32) } as usize;
    let mut control = vec![0u8; space];
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    msg.msg_controllen = space as _;
    if unsafe { libc::recvmsg(sock.as_raw_fd(), &mut msg, libc::MSG_CMSG_CLOEXEC) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let c = unsafe { libc::CMSG_FIRSTHDR(&msg) };
    if c.is_null() || unsafe { (*c).cmsg_level != libc::SOL_SOCKET || (*c).cmsg_type != libc::SCM_RIGHTS } {
        return Err(std::io::Error::other("no file descriptor came"));
    }
    let fd = unsafe { std::ptr::read_unaligned(libc::CMSG_DATA(c) as *const libc::c_int) };
    Ok(unsafe { fs::File::from_raw_fd(fd) })
}

/// The terminal the runtime `child` makes in a container: its master side, sent to `listener`
/// (`--console-socket`).
pub fn console(listener: &std::os::unix::net::UnixListener, child: &mut std::process::Child) -> Result<fs::File, String> {
    listener.set_nonblocking(true).map_err(|e| e.to_string())?;
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut ended = false;
    loop {
        match listener.accept() {
            Ok((s, _)) => {
                let _ = s.set_nonblocking(false);
                return recv_fd(&s).map_err(|e| format!("console socket: {e}"));
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(e) => return Err(format!("console socket: {e}")),
        }
        if ended {
            let mut why = String::new();
            let _ = child.stderr.take().map(|mut e| e.read_to_string(&mut why));
            return Err(why.lines().last().unwrap_or("the runtime gave no terminal").to_string());
        }
        // Ended: looked at once more, for what it sent just before.
        ended = matches!(child.try_wait(), Ok(Some(_)));
        if Instant::now() > deadline {
            let _ = child.kill();
            return Err("the runtime gave no terminal in 10s".into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A socket's path for `--console-socket`: short, as a socket's must be.
fn console_socket() -> PathBuf {
    std::env::temp_dir().join(format!("kib-tty-{}.sock", util::hex(&util::random(6))))
}

/// `kib stdin-hold FILE`: holds its stdin, the write end of a container's stdin FIFO, until it
/// is killed; forked away from kib, whose restarts it outlives, and its PID written in FILE.
pub fn stdin_hold(file: String) -> ! {
    unsafe {
        match libc::fork() {
            -1 => std::process::exit(1),
            0 => {
                libc::setsid();
                loop {
                    libc::pause();
                }
            }
            child => std::process::exit(if fs::write(&file, format!("{child}\n")).is_ok() { 0 } else { 1 }),
        }
    }
}

/// The holder of a container's stdin, when it is alive.
fn stdin_holder(cdir: &Path) -> Option<i32> {
    let pid: i32 = fs::read_to_string(cdir.join("stdin.pid")).ok()?.trim().parse().ok()?;
    let cmd = fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    cmd.split(|b| *b == 0).nth(1).filter(|a| *a == b"stdin-hold").map(|_| pid)
}

/// The stdin of a container: its end is when nothing writes any more.
fn close_stdin(cdir: &Path) {
    if let Some(pid) = stdin_holder(cdir) {
        unsafe { libc::kill(pid, libc::SIGKILL) };
    }
    let _ = fs::remove_file(cdir.join("stdin.pid"));
}

/// The stdin of a container with `stdin: true`: the read end of a FIFO (`stdin` in its
/// directory), whose write end a `kib stdin-hold` holds so that the container sees no end
/// until that holder is killed (stdinOnce, after the first attach); attach writes to the FIFO.
fn container_stdin(cdir: &Path) -> std::io::Result<fs::File> {
    close_stdin(cdir);
    let fifo = cdir.join("stdin");
    let _ = fs::remove_file(&fifo);
    let c = std::ffi::CString::new(fifo.as_os_str().as_encoded_bytes()).map_err(std::io::Error::other)?;
    if unsafe { libc::mkfifo(c.as_ptr(), 0o600) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // Read and write: opens without a reader, and keeps a writer while the read end opens.
    let w = fs::OpenOptions::new().read(true).write(true).open(&fifo)?;
    let exe = std::env::current_exe()?;
    let st = Command::new(exe).arg("stdin-hold").arg(cdir.join("stdin.pid")).stdin(w.try_clone()?).stdout(Stdio::null()).stderr(Stdio::null()).status()?;
    if !st.success() {
        return Err(std::io::Error::other("could not hold the container's stdin"));
    }
    fs::File::open(&fifo)
}

/// Why a container of `runAsNonRoot: true` may not run, as kubelet has it: as root, by its
/// runAsUser or its image's USER (none is root), or as a user the image names without its number.
fn root_refused(pod: &Value, c: &Value, image_user: &str) -> Option<String> {
    let of = |k: &str| Some(&c["securityContext"][k]).filter(|v| !v.is_null()).unwrap_or(&pod["spec"]["securityContext"][k]);
    if of("runAsNonRoot") != true {
        return None;
    }
    let m = &pod["metadata"];
    let who = format!("(pod: \"{}_{}({})\", container: {})", s(&m["name"]), s(&m["namespace"]), s(&m["uid"]), s(&c["name"]));
    if let Some(uid) = of("runAsUser").as_i64() {
        return (uid == 0).then(|| format!("container's runAsUser breaks non-root policy {who}"));
    }
    let user = image_user.split(':').next().unwrap_or("");
    match user.parse::<i64>() {
        Ok(0) => Some(format!("container has runAsNonRoot and image will run as root {who}")),
        Ok(_) => None,
        Err(_) if user.is_empty() => Some(format!("container has runAsNonRoot and image will run as root {who}")),
        Err(_) => Some(format!("container has runAsNonRoot and image has non-numeric user ({user}), cannot verify user is non-root {who}")),
    }
}

/// An image's USER (`uid`, `uid:gid`, `name`, `name:group`) as numbers, from its /etc/passwd
/// and /etc/group for names; None when it names no one (root, then).
fn image_user(root: &Path, user: &str) -> Option<(u32, u32)> {
    if user.is_empty() {
        return None;
    }
    let (u, g) = user.split_once(':').unwrap_or((user, ""));
    let table = |f: &str| fs::read_to_string(root.join(f)).unwrap_or_default();
    let (passwd, group) = (table("etc/passwd"), table("etc/group"));
    // By name, or a number by its uid (for its primary group).
    let entry = passwd.lines().map(|l| l.split(':').collect::<Vec<_>>()).find(|f| f.len() > 3 && (f[0] == u || (u.parse::<u32>().is_ok() && f[2] == u)));
    let uid = u.parse::<u32>().ok().or_else(|| entry.as_ref().and_then(|f| f[2].parse().ok()))?;
    let gid = if g.is_empty() {
        // Its primary group, or 0 for a number not in /etc/passwd (as Docker and containerd).
        entry.as_ref().and_then(|f| f[3].parse().ok()).unwrap_or(0)
    } else {
        g.parse::<u32>().ok().or_else(|| group.lines().map(|l| l.split(':').collect::<Vec<_>>()).find(|f| f.len() > 2 && f[0] == g).and_then(|f| f[2].parse().ok())).unwrap_or(0)
    };
    Some((uid, gid))
}

/// A file written by the node where a container can write too (`/.kib`): made anew, never
/// through a link the container put there (what was at the path is unlinked first, and the
/// file is created exclusively, not following links).
pub fn write_fresh(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt;
    match fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut f = fs::OpenOptions::new().write(true).create_new(true).mode(0o644).custom_flags(libc::O_NOFOLLOW).open(path)?;
    f.write_all(bytes)
}

/// At most `max` bytes of a file a container can write to, not following a link it put there.
fn read_capped(path: &Path, max: u64) -> std::io::Result<Vec<u8>> {
    use std::io::Read as _;
    use std::os::unix::fs::OpenOptionsExt;
    let f = fs::OpenOptions::new().read(true).custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK).open(path)?;
    if !f.metadata()?.is_file() {
        return Err(std::io::Error::other("not a regular file"));
    }
    let mut out = Vec::new();
    f.take(max).read_to_end(&mut out)?;
    Ok(out)
}

#[cfg(test)]
fn atomic_write(dir: &Path, files: &[(String, Vec<u8>, u32)], gid: Option<u32>) -> std::io::Result<()> {
    atomic_write_as(dir, files, None, gid)
}

/// `atomic_write`, the files owned by `uid` when given (a projected volume of a pod whose
/// containers all run as one user, as kubelet writes it).
fn atomic_write_as(dir: &Path, files: &[(String, Vec<u8>, u32)], uid: Option<u32>, gid: Option<u32>) -> std::io::Result<()> {
    // One write of a volume at a time (the first and the periodic refresh can meet): the
    // `..data` link swapped by one, not half by two.
    static WRITING: Mutex<()> = Mutex::new(());
    let _one = lock(&WRITING);
    // Nothing to do when the content is what is there.
    let current = dir.join("..data");
    let same = fs::read_link(&current).is_ok() && files.iter().all(|(p, data, mode)| holds(&current.join(p), data, *mode & 0o777))
        && count_files(&current) == files.len();
    if same {
        return Ok(());
    }
    // A unique name, made here and now (an existing name, even a link, fails): what is
    // written goes in it.
    let stamp = format!("..{}_{}", util::now_micro().replace([':', '.'], "_"), util::hex(&util::random(4)));
    let fresh = dir.join(&stamp);
    fs::create_dir_all(dir)?;
    fs::create_dir(&fresh)?;
    for (p, data, mode) in files {
        if p.split('/').any(|c| c == ".." ) || p.starts_with('/') {
            continue;
        }
        let f = fresh.join(p);
        if let Some(parent) = f.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&f, data)?;
        // No setuid, setgid or sticky bits from a defaultMode.
        fs::set_permissions(&f, fs::Permissions::from_mode(*mode & 0o777))?;
        own_as(&f, uid, gid);
    }
    let _ = fs::set_permissions(&fresh, fs::Permissions::from_mode(0o755));
    own(&fresh, gid);
    let tmp = dir.join("..data_tmp");
    let _ = fs::remove_file(&tmp);
    std::os::unix::fs::symlink(&stamp, &tmp)?;
    fs::rename(&tmp, &current)?;
    // The visible names: one link per top-level entry; links for names now gone are removed.
    let tops: std::collections::BTreeSet<String> = files.iter().filter_map(|(p, _, _)| p.split('/').next().map(String::from)).collect();
    for entry in fs::read_dir(dir)?.flatten() {
        let n = entry.file_name().to_string_lossy().into_owned();
        if n.starts_with("..") {
            if n != "..data" && n != stamp {
                let _ = fs::remove_dir_all(entry.path());
            }
            continue;
        }
        if !tops.contains(&n) {
            let _ = fs::remove_file(entry.path());
        }
    }
    for t in tops {
        let link = dir.join(&t);
        if fs::symlink_metadata(&link).is_err() {
            std::os::unix::fs::symlink(format!("..data/{t}"), &link)?;
        }
    }
    Ok(())
}

/// Whether the file has this content and this mode: its size and mode asked first, then read
/// once, a piece at a time.
fn holds(file: &Path, data: &[u8], mode: u32) -> bool {
    use std::io::Read;
    let Ok(mut f) = fs::File::open(file) else { return false };
    if !f.metadata().is_ok_and(|m| m.is_file() && m.len() == data.len() as u64 && m.permissions().mode() & 0o7777 == mode) {
        return false;
    }
    let mut piece = [0u8; 4096];
    data.chunks(piece.len()).all(|want| f.read_exact(&mut piece[..want.len()]).is_ok() && piece[..want.len()] == *want)
}

fn count_files(dir: &Path) -> usize {
    let mut n = 0;
    for e in fs::read_dir(dir).into_iter().flatten().flatten() {
        n += if e.file_type().is_ok_and(|t| t.is_dir()) { count_files(&e.path()) } else { 1 };
    }
    n
}

impl Runner for Arc<Runtime> {
    fn disk(&self) -> Vec<crate::metrics::PodDisk> {
        let boxes: Vec<(String, String)> = lock(&self.boxes).values().map(|sb| (sb.key.clone(), sb.uid.clone())).collect();
        let found = lock(&DISK);
        boxes.into_iter().map(|(key, uid)| match found.get(&uid) {
            Some(d) => d.clone(),
            None => {
                let (ns, pod) = obj::split_key(&key);
                crate::metrics::PodDisk { ns: ns.into(), pod: pod.into(), uid, ..Default::default() }
            }
        }).collect()
    }

    fn usage(&self) -> Vec<crate::metrics::Usage> {
        let boxes: Vec<Arc<Sandbox>> = lock(&self.boxes).values().cloned().collect();
        let mut out = Vec::new();
        for sb in boxes {
            let pod = sb.pod();
            let (ns, name) = obj::split_key(&sb.key);
            let mut pids: Vec<(String, u32)> = lock(&sb.pids).iter().map(|(k, v)| (k.clone(), *v)).collect();
            pids.sort();
            let mut first = true;
            for (c, pid) in pids {
                let Some(cg) = crate::metrics::cgroup_of(pid) else { continue };
                let image = ["containers", "initContainers", "ephemeralContainers"].iter()
                    .flat_map(|k| pod["spec"][*k].as_array().into_iter().flatten()).find(|x| s(&x["name"]) == c).map_or("", |x| s(&x["image"]));
                let mut u = crate::metrics::Usage { ns: ns.into(), pod: name.into(), image: image.into(), id: cid(&sb.uid, &c), started: crate::metrics::started(pid), container: c, ..Default::default() };
                crate::metrics::read_cgroup(&cg, &mut u);
                if first {
                    u.net = crate::metrics::net_of(pid);
                    first = false;
                }
                out.push(u);
            }
        }
        out
    }

    fn sync(&self, key: &str, pod: Option<Value>) {
        if let Some(p) = &pod {
            crate::netpol::seen(p);
        }
        {
            let mut pods = lock(&self.pods);
            match pod {
                Some(p) => drop(pods.insert(key.to_string(), Kept::new(p))),
                None => drop(pods.remove(key)),
            }
        }
        self.reconcile(key);
    }

    fn log(&self, ns: &str, name: &str, container: &str, previous: bool) -> Option<(PathBuf, bool)> {
        let key = obj::key("pods", ns, name);
        let held = lock(&self.pods).get(&key)?.clone();
        let (pod, uid) = (held.read(), &held.uid);
        let all: Vec<&Value> = pod["spec"]["initContainers"].as_array().into_iter().flatten().chain(pod["spec"]["containers"].as_array().into_iter().flatten())
            .chain(pod["spec"]["ephemeralContainers"].as_array().into_iter().flatten()).collect();
        let c = if container.is_empty() { s(&pod["spec"]["containers"][0]["name"]) } else { container };
        if !all.iter().any(|x| x["name"] == c) {
            return None;
        }
        let running = lock(&self.boxes).get(&key).map_or(false, |b| !b.done.load(SeqCst) && lock(&b.pids).contains_key(c));
        let dir = self.dir.join("pods").join(uid).join("c").join(c);
        Some((logdir(&dir).join(if previous { "previous.log" } else { "console.log" }), running))
    }

    fn exec(&self, ns: &str, name: &str, container: &str, cmd: &[String], stdin: bool) -> Option<(std::process::Child, fs::File)> {
        let key = obj::key("pods", ns, name);
        let sb = lock(&self.boxes).get(&key).cloned()?;
        if !lock(&sb.pids).contains_key(container) || cmd.is_empty() {
            return None;
        }
        // The program only: its arguments may carry secrets.
        debug!("pod {key}: {container}: exec {}", cmd[0]);
        let (mut run, process) = exec_command(&self.runtime, &sb.config(container), &cid(&sb.uid, container), cmd, None).map_err(|e| warn!("pod {key}: {container}: exec: {e}")).ok()?;
        let child = run.stdin(if stdin { Stdio::piped() } else { Stdio::null() }).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().ok()?;
        Some((child, process))
    }

    fn exec_tty(&self, ns: &str, name: &str, container: &str, cmd: &[String]) -> Result<(std::process::Child, fs::File), String> {
        let not_here = || format!("container {container} is not running in pod {ns}/{name} on this node");
        let sb = lock(&self.boxes).get(&obj::key("pods", ns, name)).cloned().ok_or_else(not_here)?;
        if !lock(&sb.pids).contains_key(container) || cmd.is_empty() {
            return Err(not_here());
        }
        // The runtime makes the terminal in the container and sends its master side over a socket.
        let sock = console_socket();
        let listener = std::os::unix::net::UnixListener::bind(&sock).map_err(|e| format!("console socket: {e}"))?;
        let got = (|| {
            let (mut run, _process) = exec_command(&self.runtime, &sb.config(container), &cid(&sb.uid, container), cmd, Some(&sock)).map_err(|e| format!("exec: {e}"))?;
            let mut child = run.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::piped()).spawn().map_err(|e| format!("{}: {e}", self.runtime))?;
            console(&listener, &mut child).map(|m| (child, m))
        })();
        let _ = fs::remove_file(&sock);
        got
    }

    fn attach(&self, ns: &str, name: &str, container: &str) -> Option<crate::node::Attach> {
        let sb = lock(&self.boxes).get(&obj::key("pods", ns, name)).cloned()?;
        let pid = *lock(&sb.pids).get(container)?;
        let pod = sb.pod();
        let spec = ["containers", "initContainers", "ephemeralContainers"].iter().flat_map(|k| pod["spec"][*k].as_array().into_iter().flatten()).find(|c| s(&c["name"]) == container)?.clone();
        let cdir = sb.dir.join("c").join(container);
        let stdin = (spec["stdin"].as_bool() == Some(true) && stdin_holder(&cdir).is_some()).then(|| cdir.join("stdin"));
        let once = spec["stdinOnce"].as_bool() == Some(true);
        let (name, dir) = (container.to_string(), cdir.clone());
        Some(crate::node::Attach {
            log: logdir(&cdir).join("console.log"),
            stdin,
            // `tty: true`: the terminal's sizes, to the FIFO the container's init reads.
            resize: (spec["tty"].as_bool() == Some(true)).then(|| cdir.join("kib/resize")),
            // The same run of the container: a restart ends the attach.
            running: Box::new(move || lock(&sb.pids).get(&name) == Some(&pid)),
            done: Box::new(move || if once { close_stdin(&dir) }),
        })
    }

    fn forward(&self, ns: &str, name: &str, port: u16) -> Result<std::net::TcpStream, String> {
        let sb = lock(&self.boxes).get(&obj::key("pods", ns, name)).cloned().ok_or_else(|| format!("pod {ns}/{name} does not run on this node"))?;
        let pid = lock(&sb.pids).values().min().copied().ok_or_else(|| format!("pod {ns}/{name} has no running container"))?;
        debug!("pod {ns}/{name}: port-forward to {port}");
        let netns = fs::File::open(format!("/proc/{pid}/ns/net")).map_err(|e| format!("pod {ns}/{name}: {e}"))?;
        let uid = sb.uid.clone();
        // A thread of its own enters the namespace; the socket stays in it when the thread ends.
        std::thread::spawn(move || {
            use std::os::fd::AsRawFd;
            if unsafe { libc::setns(netns.as_raw_fd(), libc::CLONE_NEWNET) } != 0 {
                return Err(format!("cannot enter the network namespace of pod {uid}: {}", std::io::Error::last_os_error()));
            }
            let t = Duration::from_secs(5);
            std::net::TcpStream::connect_timeout(&(std::net::Ipv4Addr::LOCALHOST, port).into(), t)
                .or_else(|e| std::net::TcpStream::connect_timeout(&(std::net::Ipv6Addr::LOCALHOST, port).into(), t).map_err(|_| e))
                .map_err(|e| format!("error forwarding port {port} to pod {uid}: dial tcp4 127.0.0.1:{port}: {e}"))
        }).join().map_err(|_| "the forwarding thread failed".to_string())?
    }

    fn checkpoint(&self, ns: &str, name: &str, container: &str) -> Result<PathBuf, (u16, String)> {
        let not_here = || (404, format!("container {container} is not running in pod {ns}/{name} on this node"));
        let sb = lock(&self.boxes).get(&obj::key("pods", ns, name)).cloned().ok_or_else(not_here)?;
        let pod = sb.pod();
        let id = cid(&sb.uid, container);
        let st = [&sb.init, &sb.main, &sb.eph].iter().find_map(|l| lock(l).iter().find(|st| st.id == id).cloned()).unwrap_or_default();
        // The one it runs from: its pod may have another by now.
        let image = image::ran(&st).map(String::from).unwrap_or_else(|| ["containers", "initContainers", "ephemeralContainers"].iter()
            .flat_map(|k| pod["spec"][*k].as_array().into_iter().flatten()).find(|c| c["name"] == container).map_or("", |c| s(&c["image"])).to_string());
        let cdir = sb.dir.join("c").join(container);
        let pid = lock(&sb.pids).get(container).copied().ok_or_else(not_here)?;
        let log = logdir(&cdir).join("console.log");
        let t = crate::checkpoint::Target { runtime: &self.runtime, id: &id, ns, pod: name, container, image: &image, image_id: &st.image_id, cdir: &cdir, pid, log: &log };
        let made = crate::checkpoint::checkpoint(&t, &crate::checkpoint::dir());
        if made.is_ok() {
            crate::telemetry::count("checkpoints");
        }
        made
    }

    /// After a restart: take back the pods whose containers still run, and clear away the rest.
    fn adopt(&self, pods: &[Value]) {
        self.adopt_from(pods, false)
    }

    fn report(&self, key: &str) {
        let sb = lock(&self.boxes).get(key).cloned();
        if let Some(sb) = sb {
            report(self, &sb);
        }
    }
}

impl Runtime {
    /// Whether a pod of this UID is known now (its spec, or its sandbox).
    fn knows(&self, uid: &str) -> bool {
        lock(&self.boxes).values().any(|b| b.uid == uid) || lock(&self.pods).values().any(|p| p.uid == uid)
    }

    fn pod_of(&self, uid: &str) -> Option<Arc<Value>> {
        let its = lock(&self.pods).values().find(|p| p.uid == uid).cloned();
        its.map(|p| p.read())
    }

    /// Static pods, before the API answers: take back those of `pods` still running, leave
    /// every other pod's directory to the adoption of the API's list.
    pub fn adopt_static(self: &Arc<Self>, pods: &[Value]) {
        self.adopt_from(pods, true)
    }

    /// After a restart: take back the pods of the list whose containers still run, or ended
    /// while kib was down with an exit code still to tell (`ended_meanwhile`), clear the rest
    /// away (with `only_these`, the rest is left alone). A pod already taken back (a static one,
    /// before the API's list) is not looked at again.
    fn adopt_from(self: &Arc<Self>, pods: &[Value], only_these: bool) {
        // Every pod of the list known first (the sync that follows has them too): a teardown
        // below names its pod to the CNI plugins (Calico's DEL needs it), and a done pod's
        // directory, its logs, is not taken for one gone. `pods` is held only for that moment,
        // as a teardown takes it. `boxes` first, so that no reconcile starts one meanwhile.
        let mut boxes = lock(&self.boxes);
        let (mut taken, mut cleared) = (0usize, 0usize);
        {
            let mut map = lock(&self.pods);
            for p in pods {
                let key = format!("pods/{}/{}", s(&p["metadata"]["namespace"]), s(&p["metadata"]["name"]));
                map.entry(key).or_insert_with(|| Kept::new(p.clone()));
            }
        }
        let owners = octet_owners(&self.dir.join("pods"));
        for entry in fs::read_dir(self.dir.join("pods")).into_iter().flatten().flatten() {
            let dir = entry.path();
            let uid = entry.file_name().to_string_lossy().into_owned();
            // The sandbox's octet (its network namespace's name): kept beside the pod; pods from
            // before had it as the last octet of their kib address.
            let octet = octet_of(&dir).or_else(|| if self.cni.is_some() { None } else { fs::read_to_string(dir.join("kib/ip")).ok()?.trim().rsplit('.').next()?.parse::<u8>().ok() });
            if boxes.values().any(|b| b.uid == uid) {
                continue;
            }
            let pod = pods.iter().find(|p| p["metadata"]["uid"] == uid.as_str());
            if only_these && pod.is_none() {
                continue;
            }
            // The containers that still run, of every kind.
            let pids: HashMap<String, u32> = pod.into_iter().flat_map(|p| ["containers", "initContainers", "ephemeralContainers"].iter().flat_map(|k| p["spec"][*k].as_array().into_iter().flatten()))
                .filter_map(|c| Some((s(&c["name"]).to_string(), self.running(&cid(&uid, s(&c["name"])))?))).collect();
            let alive = pod.map_or(false, |p| p["spec"]["containers"].as_array().into_iter().flatten().any(|c| pids.contains_key(s(&c["name"]))));
            let back = pod.zip(octet).and_then(|(p, octet)| {
                let sb = restored(&Kept::new(p.clone()), octet, &dir);
                let over = matches!(s(&p["status"]["phase"]), "Succeeded" | "Failed") || !p["metadata"]["deletionTimestamp"].is_null();
                // One that does not run is only taken back with an octet no other pod has now.
                let its_own = owners.get(&octet).is_none_or(|u| *u == uid);
                let ended = !alive && ended_meanwhile(&sb, p);
                // Past its init containers; or still at one of them, and taken back there.
                sb.initialized.store(alive || ended || inits_done(&sb, p), SeqCst);
                (alive || !over && its_own && (ended || starting(&sb, p, &pids))).then_some((p, sb))
            });
            match back {
                Some((pod, sb)) => {
                    let key = sb.key.clone();
                    self.keep_netns(pod, &uid, sb.octet);
                    if self.cni.is_none() && pod["spec"]["hostNetwork"] != true {
                        set_mtu_of(sb.octet, self.net.mtu);
                        crate::netpol::found(pod, sb.octet, &sb.ip(), mac_of(sb.octet));
                    }
                    // Known before the sandbox is: a pod deleted at once stops them with SIGTERM.
                    *lock(&sb.pids) = pids;
                    boxes.insert(key.clone(), sb.clone());
                    lock(&self.pods).insert(key, lock(&sb.pod).clone());
                    follow_ephemeral(self, &sb, pod);
                    self.follow(sb, true);
                    taken += 1;
                }
                None => {
                    // Not the namespace of the pod that has that octet now.
                    let octet = octet.filter(|o| owners.get(o).is_none_or(|u| *u == uid));
                    self.teardown_with(&dir, &uid, octet, true);
                    cleared += 1;
                    if pod.is_none() {
                        drop_logs(&uid);
                        let _ = fs::remove_dir_all(&dir);
                    }
                }
            }
        }
        if only_these {
            info!("node: {taken} static pods still running taken back over, {cleared} cleared away, {} in the manifests", pods.len());
            return;
        }
        info!("node: {taken} pods still running taken back over, {cleared} cleared away, {} known", pods.len());
        self.adopted.store(true, SeqCst);
        crate::netpol::all_found();
    }
}

/// One at a time for a pod: its network made, or an earlier one given back.
fn net_turn(uid: &str) -> Arc<Mutex<()>> {
    static TURNS: Mutex<Option<HashMap<String, Arc<Mutex<()>>>>> = Mutex::new(None);
    let mut turns = lock(&TURNS);
    let turns = turns.get_or_insert_with(HashMap::new);
    turns.retain(|_, t| Arc::strong_count(t) > 1);
    turns.entry(uid.to_string()).or_default().clone()
}

/// Gives back the network a pod had before kib (or the node) started again, as soon as the
/// plugins can (they may need an API not there yet). Not once the pod has a new one (`record`
/// is there): for the plugins it has the same name, and they would give back the address the
/// pod uses now, its whole block with it: unreachable from the other nodes, or given twice.
fn give_back_later(uid: &str, record: &Path, pause: Duration, mut del: impl FnMut() -> Result<(), String>) {
    for i in 0..40 {
        {
            let turn = net_turn(uid);
            let _turn = lock(&turn);
            if record.exists() {
                return debug!("pod {uid}: has its new network: the earlier one's teardown is left to its own");
            }
            match del() {
                Ok(()) => return debug!("pod {uid}: network given back"),
                Err(e) if i == 39 => return warn!("pod {uid}: network teardown: {e}"),
                Err(_) => {}
            }
        }
        std::thread::sleep(pause);
    }
}

/// The octet kept beside a pod (its network namespace's name).
fn octet_of(dir: &Path) -> Option<u8> {
    fs::read_to_string(dir.join("kib/octet")).ok()?.trim().parse().ok()
}

/// Which pod has each octet: the last one given it, since an octet goes to another pod only
/// once the one before is done (whose directory may still name it).
fn octet_owners(pods: &Path) -> HashMap<u8, String> {
    let mut last: HashMap<u8, (std::time::SystemTime, String)> = HashMap::new();
    for e in fs::read_dir(pods).into_iter().flatten().flatten() {
        let dir = e.path();
        let Some((o, t)) = octet_of(&dir).zip(fs::metadata(dir.join("kib/octet")).and_then(|m| m.modified()).ok()) else { continue };
        if last.get(&o).is_none_or(|(seen, _)| *seen < t) {
            last.insert(o, (t, e.file_name().to_string_lossy().into_owned()));
        }
    }
    last.into_iter().map(|(o, (_, u))| (o, u)).collect()
}

/// A pod's status as last reported: the API's; for a static pod, which has no container statuses
/// yet (read from its manifest, before the API), the one kept beside it.
fn last_status<'a>(pod: &'a Value, dir: &Path) -> std::borrow::Cow<'a, Value> {
    let kept = pod["status"]["containerStatuses"].is_null().then(|| fs::read_to_string(dir.join("kib/status.json")).ok()
        .and_then(|t| serde_json::from_str::<Value>(&t).ok())).flatten();
    kept.map_or(std::borrow::Cow::Borrowed(&pod["status"]), std::borrow::Cow::Owned)
}

/// The last end a container's status tells, null when it tells none: written `{}`, it was taken for
/// one, and a container that never ran for one that had.
fn last_end(status: &Value) -> Value {
    Some(&status["lastState"]).filter(|l| l.as_object().is_some_and(|o| !o.is_empty())).cloned().unwrap_or_default()
}

/// A pod started anew whose containers ran before (the machine stopped, and its sandbox is gone):
/// they are started again, not for the first time. One restart more for each that ran, its end as
/// containerd tells it for a container it finds dead: exit code 255, Unknown.
fn count_the_stop(sb: &Sandbox, pod: &Value) {
    let status = last_status(pod, &sb.dir);
    for (list, spec, field) in [(&sb.init, "initContainers", "initContainerStatuses"), (&sb.main, "containers", "containerStatuses")] {
        let mut l = lock(list);
        for (st, c) in l.iter_mut().zip(pod["spec"][spec].as_array().into_iter().flatten()) {
            let Some(was) = status[field].as_array().into_iter().flatten().find(|w| w["name"] == c["name"]) else { continue };
            st.restarts = was["restartCount"].as_u64().unwrap_or(0);
            st.last = last_end(was);
            if was["state"]["terminated"].is_object() {
                st.last = was["state"].clone();
            } else if was["state"]["running"].is_object() {
                st.last = json!({"terminated": {"exitCode": 255, "reason": "Unknown", "startedAt": was["state"]["running"]["startedAt"],
                    "finishedAt": util::now(), "containerID": was["containerID"]}});
            } else {
                // Waiting: it never ran, or its last end is counted already.
                continue;
            }
            st.restarts += 1;
        }
    }
}

/// The sandbox of a pod kib ran before it restarted, its containers as last reported.
fn restored(held: &Arc<Kept>, octet: u8, dir: &Path) -> Arc<Sandbox> {
    let pod = &*held.read();
    let key = format!("pods/{}/{}", s(&pod["metadata"]["namespace"]), s(&pod["metadata"]["name"]));
    let status = last_status(pod, dir);
    let userns = fs::read_to_string(dir.join("kib/userns")).ok().and_then(|b| b.trim().parse::<u64>().ok());
    let sb = new_box(&key, held, octet, userns, dir.to_path_buf(), None);
    // The counts and states it had, so they carry on.
    for (list, field) in [(&sb.init, "initContainerStatuses"), (&sb.main, "containerStatuses")] {
        let mut l = lock(list);
        for (i, st) in status[field].as_array().into_iter().flatten().enumerate() {
            if let Some(c) = l.get_mut(i) {
                c.restarts = st["restartCount"].as_u64().unwrap_or(0);
                // The back-off goes on from where it was, not from 1 s again.
                c.streak = c.restarts.min(7) as u32;
                c.last = last_end(st);
                c.state = st["state"].clone();
                c.id = s(&st["containerID"]).trim_start_matches("crun://").to_string();
                c.image_id = s(&st["imageID"]).to_string();
                // Ready and started as they were: a restart of kib is not one of
                // the container's (it stays in its Services' endpoints).
                c.ready = st["ready"] == true;
                c.started = st["started"] == true;
            }
        }
    }
    sb
}

/// The exit code a container's init left; none while it runs, or when it was killed outright.
fn exit_code(cdir: &Path) -> Option<i64> {
    read_capped(&cdir.join("kib/exit"), 64).ok().and_then(|b| String::from_utf8_lossy(&b).trim().parse().ok())
}

/// Whether a container that does not run any more ended without kib having reported it (kib was
/// down): last said running, or not said to have run at all although its exit code is there (the
/// file goes at each start). One waiting for its restart has its end in `last` already.
fn ended_unseen(st: &CState, cdir: &Path) -> bool {
    st.state["running"].is_object()
        || st.state["terminated"].is_null() && st.last["terminated"].is_null() && st.restarts == 0 && exit_code(cdir).is_some()
}

/// Whether a pod none of whose containers runs any more is taken back over, not started anew:
/// all its containers ended for good, or some ended while kib was down and the sandbox is still
/// there to run them again. It is when the root of one is still mounted, as kib unmounts it once
/// it has seen the end and a reboot leaves none.
fn ended_meanwhile(sb: &Sandbox, pod: &Value) -> bool {
    let unseen = lock(&sb.main).iter().zip(pod["spec"]["containers"].as_array().into_iter().flatten()).any(|(st, c)| {
        let cdir = sb.dir.join("c").join(s(&c["name"]));
        st.state["terminated"]["exitCode"].is_null() && ended_unseen(st, &cdir) && mounts_under(&cdir)
    });
    unseen || over_for_good(sb, pod)
}

/// Whether an init container ended while kib was down, its end still to be handled: its root is
/// mounted, which one kib only said running (its image pulled, say) never had.
fn init_ended_unseen(sb: &Sandbox, i: usize, c: &Value) -> bool {
    let cdir = sb.dir.join("c").join(s(&c["name"]));
    lock(&sb.init).get(i).is_some_and(|st| st.state["terminated"].is_null() && ended_unseen(st, &cdir)) && mounts_under(&cdir)
}

/// Whether a pod none of whose own containers runs is taken back over at its init containers
/// (`pids`: what runs of it): one of them runs, or ended while kib was down. Killed and run
/// again from the first, a migration would be cut in its middle.
fn starting(sb: &Sandbox, pod: &Value, pids: &HashMap<String, u32>) -> bool {
    inits_of(pod).iter().enumerate().any(|(i, c)| pids.contains_key(s(&c["name"])) || init_ended_unseen(sb, i, c))
}

/// Whether a pod's init containers are all done, and its sidecars started, as last reported.
fn inits_done(sb: &Sandbox, pod: &Value) -> bool {
    let l = lock(&sb.init);
    inits_of(pod).iter().zip(l.iter()).all(|(c, st)| if c["restartPolicy"] == "Always" { st.started } else { st.state["terminated"]["exitCode"] == 0 })
}

/// Whether all the containers of a pod, none of which runs any more, ended for good: as last
/// reported, or while kib was down.
fn over_for_good(sb: &Sandbox, pod: &Value) -> bool {
    let policy = policy_of(pod);
    lock(&sb.main).iter().zip(pod["spec"]["containers"].as_array().into_iter().flatten()).all(|(st, c)| {
        let cdir = sb.dir.join("c").join(s(&c["name"]));
        // Stopped by kib for its new image: to run again.
        !image::marked(&cdir) && st.state["terminated"]["exitCode"].as_i64().or_else(|| ended_unseen(st, &cdir).then(|| exit_code(&cdir).unwrap_or(137)))
            .is_some_and(|code| !restarts_after(c, policy, code))
    })
}

/// A pod's restartPolicy, Always when it says none.
fn policy_of(pod: &Value) -> &str {
    match s(&pod["spec"]["restartPolicy"]) {
        "" => "Always",
        p => p,
    }
}

fn new_box(key: &str, held: &Arc<Kept>, octet: u8, userns: Option<u64>, dir: PathBuf, own_ip: Option<String>) -> Arc<Sandbox> {
    let (pod, uid) = (held.read(), held.uid.clone());
    // kib's own network: the octet's address; CNI: the one kept, once the plugins gave it.
    let ip = own_ip.unwrap_or_else(|| fs::read_to_string(dir.join("kib/ip")).map(|s| s.trim().to_string()).unwrap_or_default());
    let grace = pod["spec"]["terminationGracePeriodSeconds"].as_u64().unwrap_or(30) as u32;
    let has_inits = pod["spec"]["initContainers"].as_array().is_some_and(|a| !a.is_empty());
    let fresh = |list: &str, reason: &str| -> Vec<CState> {
        pod["spec"][list].as_array().into_iter().flatten().map(|_| CState { state: json!({"waiting": {"reason": reason}}), ..Default::default() }).collect()
    };
    let start = pod["status"]["startTime"].as_str().map_or_else(util::now, String::from);
    Arc::new(Sandbox { key: key.to_string(), uid, octet, userns, dir, grace: AtomicU32::new(grace), stop: AtomicBool::new(false), done: AtomicBool::new(false),
        pids: Mutex::new(HashMap::new()), init: Mutex::new(fresh("initContainers", "PodInitializing")), main: Mutex::new(fresh("containers", if has_inits { "PodInitializing" } else { "ContainerCreating" })), eph_names: Mutex::new(Vec::new()), eph: Mutex::new(Vec::new()), phase: Mutex::new("Pending".into()),
        initialized: AtomicBool::new(false), started_at: Mutex::new(start), pod: Mutex::new(held.clone()), began: Mutex::new(held.clone()), host_ports: host_ports(&pod), host_network: pod["spec"]["hostNetwork"] == true, failure: Mutex::new(None), deadline: Mutex::new(Watch::NotYet), reporting: Mutex::new(()), reported_ready: AtomicU8::new(0), settled: AtomicU8::new(0), over: Default::default(), sidecars: Default::default(), sidecars_off: AtomicBool::new(false),
        kill_reasons: Mutex::new(HashMap::new()), ip: Mutex::new(ip), begun: Instant::now(), mains_started: Default::default(), place: Default::default() })
}

/// A pod's hostname: spec.hostnameOverride, else spec.hostname, else its name, cut to 63
/// characters as kubelet does (the kernel takes no more), without a trailing '-' or '.'.
fn hostname(pod: &Value) -> String {
    let said = |k: &str| pod["spec"][k].as_str().filter(|h| !h.is_empty());
    let h = said("hostnameOverride").or(said("hostname")).unwrap_or(s(&pod["metadata"]["name"]));
    if h.len() <= 63 {
        return h.to_string();
    }
    let cut: String = h.chars().take(63).collect();
    cut.trim_end_matches(['-', '.']).to_string()
}

/// The domain of a pod behind a headless Service (spec.subdomain); none with a hostnameOverride,
/// which is the whole of its name.
fn pod_domain(pod: &Value, domain: &str) -> Option<String> {
    let sub = pod["spec"]["subdomain"].as_str().filter(|d| !d.is_empty() && !pod["spec"]["hostnameOverride"].is_string())?;
    Some(format!("{sub}.{}.svc.{domain}", s(&pod["metadata"]["namespace"])))
}

/// The name the pod's kernel has (`hostname`, /etc/hostname, $HOSTNAME): with its domain when
/// setHostnameAsFQDN asks for it. The kernel takes 64 characters: kubelet starts no pod whose
/// name is longer, cutting it being another name.
fn kernel_hostname(pod: &Value) -> Result<String, String> {
    let short = hostname(pod);
    let Some(domain) = pod_domain(pod, util::cluster_domain()).filter(|_| pod["spec"]["setHostnameAsFQDN"] == true) else { return Ok(short) };
    let full = format!("{short}.{domain}");
    if full.len() > 64 {
        return Err(format!("failed to construct FQDN from pod hostname and cluster domain, FQDN {full} is too long (64 characters is the max, {} characters requested)", full.len()));
    }
    Ok(full)
}

/// The sysctls kubelet allows without --allowed-unsafe-sysctls: namespaced and harmless.
const SAFE_SYSCTLS: &[&str] = &["kernel.shm_rmid_forced", "net.ipv4.ip_local_port_range", "net.ipv4.tcp_syncookies", "net.ipv4.ping_group_range",
    "net.ipv4.ip_unprivileged_port_start", "net.ipv4.ip_local_reserved_ports", "net.ipv4.tcp_keepalive_time", "net.ipv4.tcp_fin_timeout",
    "net.ipv4.tcp_keepalive_intvl", "net.ipv4.tcp_keepalive_probes", "net.ipv4.tcp_rmem", "net.ipv4.tcp_wmem"];

/// A sysctl's name with dots: one written with slashes has its dots and slashes swapped
/// (`net/ipv4/conf/eno2.100/rp_filter` is `net.ipv4.conf.eno2/100.rp_filter`), as kubelet reads it.
fn sysctl_dotted(n: &str) -> String {
    if !n.contains('/') {
        return n.to_string();
    }
    n.chars().map(|c| match c { '/' => '.', '.' => '/', c => c }).collect()
}

/// A pod's host port: (protocol, hostPort, hostIP, containerPort).
type HostPort = (String, u16, String, u16);

fn host_ports(pod: &Value) -> Vec<HostPort> {
    let mut out = Vec::new();
    for list in ["initContainers", "containers"] {
        for c in pod["spec"][list].as_array().into_iter().flatten() {
            for p in c["ports"].as_array().into_iter().flatten() {
                let Some(hp) = p["hostPort"].as_u64().filter(|h| *h > 0) else { continue };
                let cp = p["containerPort"].as_u64().unwrap_or(hp);
                out.push((p["protocol"].as_str().unwrap_or("TCP").to_string(), hp as u16, s(&p["hostIP"]).to_string(), cp as u16));
            }
        }
    }
    out
}

/// Two host ports that cannot both be had: one protocol and port, and one address (or any).
fn ports_conflict(a: &HostPort, b: &HostPort) -> bool {
    let any = |ip: &str| ip.is_empty() || ip == "0.0.0.0";
    a.0 == b.0 && a.1 == b.1 && (any(&a.2) || any(&b.2) || a.2 == b.2)
}

/// A container's cgroup settings (OCI linux.resources) from its requests and limits, as
/// kubelet maps them: memory.max from the memory limit, cpu.max from the cpu limit, the cpu
/// weight from the cpu request (shares, two for none). With `all`, what is unlimited is said
/// (-1), for an update that lifts a limit.
fn cgroup_resources(r: &Value, all: bool) -> Value {
    let limit = |k: &str| obj::quantity(&r["limits"][k]);
    let mut resources = json!({});
    match limit("memory") {
        Some(m) => resources["memory"] = json!({"limit": m as i64}),
        None if all => resources["memory"] = json!({"limit": -1}),
        None => {}
    }
    match limit("cpu") {
        // From whole millicores, as kubelet's MilliCPUToQuota (35m is 3500, not 3501).
        Some(cpu) => resources["cpu"] = json!({"quota": (((cpu * 1000.0).round() as i64) * 100).max(1000), "period": 100000}),
        None if all => resources["cpu"] = json!({"quota": -1, "period": 100000}),
        None => {}
    }
    // Shares from whole millicores too, as kubelet's MilliCPUToShares.
    let shares = obj::quantity(&r["requests"]["cpu"]).map_or(2, |cpu| ((((cpu * 1000.0).round() as i64) * 1024) / 1000).max(2));
    resources["cpu"]["shares"] = json!(shares as u64);
    // No swap, as kubelet's default (NoSwap): a container over its memory limit is killed, not
    // swapped out (cgroup v2 only; under v1 the runtime would refuse the key).
    if CGROUP_V2.get_or_init(|| Path::new("/sys/fs/cgroup/cgroup.controllers").exists()).to_owned() {
        resources["unified"] = json!({"memory.swap.max": "0"});
    }
    resources
}

static CGROUP_V2: std::sync::OnceLock<bool> = std::sync::OnceLock::new();

/// The resources a container asks for, as its status reports them (requests and limits of
/// cpu and memory, the ones a resize changes).
fn asked(c: &Value) -> Value {
    let pick = |m: &Value| -> Value {
        let o: serde_json::Map<String, Value> = m.as_object().into_iter().flatten().filter(|(k, _)| *k == "cpu" || *k == "memory").map(|(k, v)| (k.clone(), v.clone())).collect();
        Value::Object(o)
    };
    let mut out = json!({});
    for f in ["requests", "limits"] {
        let p = pick(&c["resources"][f]);
        if p.as_object().map_or(false, |o| !o.is_empty()) {
            out[f] = p;
        }
    }
    out
}

/// A resize of the pod's containers (spec.containers[].resources changed): each one whose
/// resources differ from what it runs with gets them, in place (crun update) or, when its
/// resizePolicy says so for a resource that changed, by a restart.
fn resize(rt: &Runtime, sb: &Sandbox) {
    let pod = sb.pod();
    let specs: Vec<Value> = pod["spec"]["containers"].as_array().cloned().unwrap_or_default();
    let mut changed = false;
    for (i, c) in specs.iter().enumerate() {
        let want = asked(c);
        let (have, id) = match lock(&sb.main).get(i) {
            Some(st) if st.state["running"].is_object() && st.applied.is_object() => (st.applied.clone(), st.id.clone()),
            _ => continue,
        };
        if want == have {
            continue;
        }
        let differs = |r: &str| want["requests"][r] != have["requests"][r] || want["limits"][r] != have["limits"][r];
        let restart = c["resizePolicy"].as_array().into_iter().flatten()
            .any(|p| p["restartPolicy"] == "RestartContainer" && differs(s(&p["resourceName"])));
        if restart {
            let mut l = lock(&sb.main);
            l[i].resize_restart = true;
            l[i].applied = want.clone();
            drop(l);
            if let Some(pid) = lock(&sb.pids).get(s(&c["name"])) {
                ask_stop(sb, s(&c["name"]), *pid);
            }
        } else {
            let file = sb.dir.join("c").join(s(&c["name"])).join("kib").join("resize.json");
            let held = podlevel::container(&pod, &want);
            let mut r = cgroup_resources(&held, true);
            asks::tune(&mut r, &pod, &held, &sb.dir, true);
            let _ = write_fresh(&file, r.to_string().as_bytes());
            let ok = Command::new(&rt.runtime).args(["update", "-r"]).arg(&file).arg(&id).stderr(Stdio::piped()).output();
            match ok {
                Ok(o) if o.status.success() => {
                    info!("pod {}: {}: resized to {want}", sb.key, s(&c["name"]));
                    lock(&sb.main)[i].applied = want.clone()
                }
                Ok(o) => warn!("pod {}: resize of {}: {}", sb.key, s(&c["name"]), String::from_utf8_lossy(&o.stderr).trim()),
                Err(e) => warn!("pod {}: resize of {}: {e}", sb.key, s(&c["name"])),
            }
        }
        changed = true;
    }
    if changed {
        report(rt, sb);
    }
}

/// The runtime's name for a pod's container.
/// The size a container's log is rotated at, and how many files it keeps (the live one
/// included): kubelet's containerLogMaxSize (10Mi) and containerLogMaxFiles (5).
/// The longest back-off before a crashed container runs again, in seconds: kubelet's
/// crashLoopBackOff.maxContainerRestartPeriod (KEP-4603), 300 by default.
static CRASHLOOP_MAX: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(300);

/// `--crashloop-max-backoff SECONDS`, 1 to 300 as kubelet takes it.
pub fn set_crashloop_max_backoff(secs: Option<u64>) -> Result<(), String> {
    match secs {
        None => Ok(()),
        Some(s) if (1..=300).contains(&s) => {
            CRASHLOOP_MAX.store(s, SeqCst);
            Ok(())
        }
        Some(s) => Err(format!("--crashloop-max-backoff {s}: from 1 to 300 seconds")),
    }
}

/// The wait before a container that ended runs again, as kubelet backs off: the first restart
/// at once (1 s here), then 10 s doubling up to the maximum. A container that ran 10 minutes
/// before it ended starts the count over, as kubelet forgets a back-off after as long.
/// `streak` counts the restarts so far; `ran`, how long the run that ended lasted.
fn crash_back_off(streak: &mut u32, ran: i64, max: u64) -> u64 {
    if ran >= 600 {
        *streak = 0;
    }
    let wait = if *streak == 0 { 1 } else { (10u64 << (*streak - 1).min(5)).min(max) };
    *streak = streak.saturating_add(1);
    wait
}

/// The back-off for a container of `list` that ended as `state` (its terminated state).
fn back_off_of(list: &Mutex<Vec<CState>>, i: usize, state: &Value) -> u64 {
    let t = &state["terminated"];
    let ran = match (t["startedAt"].as_str(), t["finishedAt"].as_str()) {
        (Some(a), Some(b)) => util::epoch(b) - util::epoch(a),
        _ => 0,
    };
    let mut l = lock(list);
    match l.get_mut(i) {
        Some(st) => crash_back_off(&mut st.streak, ran, CRASHLOOP_MAX.load(SeqCst)),
        None => 1,
    }
}

static LOG_MAX: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(10 << 20);
static LOG_FILES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(5);

pub fn set_log_limits(max: Option<u64>, files: Option<u64>) {
    if let Some(m) = max.filter(|m| *m >= 4096) {
        LOG_MAX.store(m, SeqCst);
    }
    if let Some(f) = files.filter(|f| *f >= 2) {
        LOG_FILES.store(f, SeqCst);
    }
}

/// A container's `console.log` over `max` bytes: what it holds goes to `console.log.<n>` (the
/// newest the highest), the oldest beyond `files` are removed. The container keeps its file
/// open (in append mode), so the file is not renamed: its start is cut off, by
/// FALLOC_FL_COLLAPSE_RANGE (a whole number of blocks, atomic, nothing lost) where the file
/// system has it (ext4, xfs), by a truncation otherwise (what was written while it was copied is lost).
fn rotate_log(cdir: &Path, max: u64, files: u64) {
    use std::io::{Read, Seek, SeekFrom, Write};
    let cdir = &logdir(cdir);
    let live = cdir.join("console.log");
    let Ok(size) = fs::metadata(&live).map(|m| m.len()) else { return };
    if size <= max {
        return;
    }
    let mut olds: Vec<u64> = fs::read_dir(cdir).into_iter().flatten().flatten()
        .filter_map(|e| e.file_name().to_str()?.strip_prefix("console.log.")?.parse().ok()).collect();
    olds.sort();
    let next = olds.last().map_or(1, |n| n + 1);
    let Ok(mut f) = fs::OpenOptions::new().read(true).write(true).open(&live) else { return };
    debug!("log {}: rotated at {size} bytes into console.log.{next}", live.display());
    let cut = size - size % 4096;
    let copy = |f: &mut fs::File, n: u64| -> std::io::Result<()> {
        f.seek(SeekFrom::Start(0))?;
        let mut out = fs::File::create(cdir.join(format!("console.log.{next}")))?;
        std::io::copy(&mut f.take(n), &mut out)?;
        out.flush()
    };
    if copy(&mut f, cut).is_err() {
        return;
    }
    let collapsed = cut > 0 && unsafe { libc::fallocate(std::os::fd::AsRawFd::as_raw_fd(&f), libc::FALLOC_FL_COLLAPSE_RANGE, 0, cut as i64) } == 0;
    if !collapsed {
        let size = fs::metadata(&live).map_or(size, |m| m.len());
        if copy(&mut f, size).is_err() || f.set_len(0).is_err() {
            return;
        }
    }
    // The rotated files beyond the limit, oldest first.
    olds.push(next);
    let keep = files.saturating_sub(1) as usize;
    for n in olds.iter().take(olds.len().saturating_sub(keep)) {
        let _ = fs::remove_file(cdir.join(format!("console.log.{n}")));
    }
}

/// Where a node keeps its pods' logs as kubelet does, for the log collectors that read them
/// (promtail, fluent-bit, crowdsec): `<root>/pods/<ns>_<pod>_<uid>/<container>/` and the links
/// `<root>/containers/<pod>_<ns>_<container>-<id>.log`. Unset (tests), a container keeps its logs
/// in its own directory.
static VAR_LOG: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();

pub fn keep_logs_in(root: PathBuf) {
    let _ = VAR_LOG.set(root);
}

/// A container's log directory: `<cdir>/log` (a link into /var/log/pods on a node); a container
/// an older kib started has its logs in its own directory until it restarts.
fn logdir(cdir: &Path) -> PathBuf {
    let d = cdir.join("log");
    if fs::symlink_metadata(&d).is_err() && cdir.join("console.log").exists() {
        return cdir.to_path_buf();
    }
    d
}

/// Makes `<cdir>/log` before a container runs: a link to its directory under /var/log/pods, the
/// logs an older kib left in `<cdir>` moved there; its own directory where that cannot be.
fn make_logdir(cdir: &Path, pod: &Value, container: &str) {
    make_logdir_in(VAR_LOG.get().map(PathBuf::as_path), cdir, pod, container)
}

fn make_logdir_in(root: Option<&Path>, cdir: &Path, pod: &Value, container: &str) {
    let d = cdir.join("log");
    if fs::symlink_metadata(&d).is_ok() {
        return;
    }
    let (ns, name, uid) = (s(&pod["metadata"]["namespace"]), s(&pod["metadata"]["name"]), s(&pod["metadata"]["uid"]));
    if let Some(root) = root.filter(|_| !uid.is_empty()) {
        let real = root.join("pods").join(format!("{ns}_{name}_{uid}")).join(container);
        if fs::create_dir_all(&real).is_ok() && std::os::unix::fs::symlink(&real, &d).is_ok() {
            for f in ["console.log", "previous.log"] {
                if cdir.join(f).exists() {
                    let _ = fs::rename(cdir.join(f), real.join(f));
                }
            }
            let links = root.join("containers");
            let link = links.join(format!("{name}_{ns}_{container}-{}.log", cid(uid, container)));
            let _ = fs::create_dir_all(&links);
            let _ = fs::remove_file(&link);
            let _ = std::os::unix::fs::symlink(real.join("console.log"), &link);
            return;
        }
    }
    let _ = fs::create_dir_all(&d);
}

/// A pod's logs under /var/log gone with its directory (the pod deleted), as kubelet removes a
/// deleted pod's: not when it is done, its logs readable until then.
fn drop_logs(uid: &str) {
    drop_logs_in(VAR_LOG.get().map(PathBuf::as_path), uid)
}

fn drop_logs_in(root: Option<&Path>, uid: &str) {
    let Some(root) = root.filter(|_| !uid.is_empty()) else { return };
    let suffix = format!("_{uid}");
    for e in fs::read_dir(root.join("pods")).into_iter().flatten().flatten() {
        if e.file_name().to_string_lossy().ends_with(&suffix) && e.file_type().is_ok_and(|t| t.is_dir()) {
            let _ = fs::remove_dir_all(e.path());
        }
    }
    let id = format!("-{}", cid(uid, ""));
    for e in fs::read_dir(root.join("containers")).into_iter().flatten().flatten() {
        let n = e.file_name().to_string_lossy().into_owned();
        if !e.file_type().is_ok_and(|t| t.is_symlink()) {
            continue;
        }
        // Its own; or any whose log directory is gone, as kubelet's of a node kib took over
        // (named by containerd's IDs) become once their pod's directory goes. A link to a log
        // not written yet (its directory there) is kept.
        // One named by kib goes with its own pod: not looked into, as there is one for each
        // container of the node.
        let kibs = || n.rfind("-kib-").is_some_and(|i| uid_in(&n[i + 1..]).is_some());
        let gone = || fs::read_link(e.path()).ok().and_then(|t| t.parent().map(|d| !d.exists())).unwrap_or(false);
        if n.contains(&id) || !kibs() && gone() {
            let _ = fs::remove_file(e.path());
        }
    }
}

/// Whether anything is mounted at or under `dir`.
fn mounts_under(dir: &Path) -> bool {
    !mounts_at_or_under(dir, &mounts_now()).is_empty()
}

/// The node's mounts, as they are at some moment after the call. The list is as long as the node
/// has pods, and pods end together: those that wait for it here share the next read of it.
fn mounts_now() -> Arc<String> {
    static WAITING: AtomicUsize = AtomicUsize::new(0);
    static LAST: Mutex<Option<(Instant, Arc<String>)>> = Mutex::new(None);
    let asked = Instant::now();
    WAITING.fetch_add(1, SeqCst);
    let mut last = lock(&LAST);
    let alone = WAITING.fetch_sub(1, SeqCst) == 1;
    let m = match &*last {
        Some((begun, m)) if *begun >= asked => m.clone(),
        _ => {
            let begun = Instant::now();
            let m = Arc::new(fs::read_to_string("/proc/self/mountinfo").unwrap_or_default());
            *last = Some((begun, m.clone()));
            m
        }
    };
    if alone {
        *last = None; // nobody to share it with: not kept
    }
    m
}

/// How long the runtime's delete of a container may take.
const RUNTIME_DELETE: Duration = Duration::from_secs(30);
/// How long a teardown waits for the pod's volumes to be given back (the rest in the background).
const RELEASE_WAIT: Duration = Duration::from_secs(60);
/// Where the cgroups are.
const CGROUP_ROOT: &str = "/sys/fs/cgroup";

/// The cgroups named `id` under `root`: one under cgroup v2, one per hierarchy under v1.
fn cgroups_named(root: &Path, id: &str) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = std::iter::once(root.join(id)).chain(fs::read_dir(root).into_iter().flatten().flatten().map(|e| e.path().join(id)))
        .filter(|p| p.join("cgroup.procs").exists()).collect();
    out.dedup();
    out
}

/// Where the runtime makes a container's cgroup under v2: at the root, or in its pod's own (podlevel).
fn cgroup_places(root: &Path, id: &str) -> Vec<PathBuf> {
    let pod = uid_in(id).map(|uid| root.join(format!("kib-{uid}")).join(id));
    std::iter::once(root.join(id)).chain(pod).collect()
}

/// A container just started had its cgroup in one of those places: no need to look for another's in
/// every cgroup of the node, one or more for each container.
static CGROUPS_SEEN: AtomicBool = AtomicBool::new(false);

/// A cgroup and those under it, the deepest first.
fn cgroup_tree(cg: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for e in fs::read_dir(cg).into_iter().flatten().flatten() {
        if e.file_type().is_ok_and(|t| t.is_dir()) {
            out.extend(cgroup_tree(&e.path()));
        }
    }
    out.push(cg.to_path_buf());
    out
}

/// What is left of a container in its cgroups once the runtime deleted it (a runtime that
/// failed, or gave up): killed, and the cgroups removed. How many processes were killed.
fn kill_leftovers(id: &str) -> usize {
    let root = Path::new(CGROUP_ROOT);
    kill_cgroups(match CGROUPS_SEEN.load(SeqCst) {
        true => cgroup_places(root, id).into_iter().filter(|p| p.exists()).collect(),
        false => cgroups_named(root, id),
    })
}

fn kill_cgroups(all: Vec<PathBuf>) -> usize {
    let mut killed = 0;
    for cg in all {
        let tree = cgroup_tree(&cg);
        let pids: Vec<i32> = tree.iter().flat_map(|c| fs::read_to_string(c.join("cgroup.procs")).unwrap_or_default()
            .split_whitespace().filter_map(|p| p.parse().ok()).collect::<Vec<i32>>()).filter(|p| *p > 0).collect();
        if !pids.is_empty() {
            // cgroup v2 kills the whole tree at once (Linux 5.14 and later), else one by one.
            if fs::write(cg.join("cgroup.kill"), "1").is_err() {
                for pid in &pids {
                    unsafe { libc::kill(*pid, libc::SIGKILL) };
                }
            }
            killed += pids.len();
        }
        // Removed once the kernel took its processes out (a moment after the kill).
        for _ in 0..40 {
            for c in &tree {
                let _ = fs::remove_dir(c);
            }
            if !cg.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        if cg.exists() {
            debug!("cgroup {} not removed yet: tried again later", cg.display());
        }
    }
    killed
}

/// The pod's uid in a container's id.
fn uid_in(name: &str) -> Option<&str> {
    let rest = name.strip_prefix("kib-")?;
    // A uid from the API (36 characters with dashes), or a static pod's (32 hex digits).
    let len = if rest.as_bytes().get(8) == Some(&b'-') { 36 } else { 32 };
    let uid = rest.get(..len)?;
    let shaped = uid.bytes().enumerate().all(|(i, b)| if len == 36 && matches!(i, 8 | 13 | 18 | 23) { b == b'-' } else { b.is_ascii_hexdigit() });
    (shaped && (rest.len() == len || rest.as_bytes()[len] == b'-')).then_some(uid)
}

/// The pod uids of the containers' cgroups on the node (`kib-<uid>-<name>`, and `kib-<uid>`
/// of pods from before sandboxes), with each cgroup's name.
fn pod_cgroups(root: &Path) -> Vec<(String, String)> {
    let uid_of = |name: &str| uid_in(name).map(String::from);
    let mut out: Vec<(String, String)> = Vec::new();
    let mut others = Vec::new();
    for e in fs::read_dir(root).into_iter().flatten().flatten().filter(|e| e.file_type().is_ok_and(|t| t.is_dir())) {
        let name = e.file_name().to_string_lossy().into_owned();
        match uid_of(&name) {
            Some(uid) => out.push((uid, name)),
            None => others.push(e.path()),
        }
    }
    // Inside a hierarchy of v1; never inside a container's own cgroup, whose content is its
    // (a kib that runs in a pod has its pods' there).
    for e in others.iter().flat_map(|d| fs::read_dir(d).into_iter().flatten().flatten()) {
        let name = e.file_name().to_string_lossy().into_owned();
        if let Some(uid) = uid_of(&name).filter(|_| !out.iter().any(|(_, n)| *n == name)) {
            out.push((uid, name));
        }
    }
    out
}

/// The mounts at or under `dir`, the deepest first.
fn mounts_at_or_under(dir: &Path, mountinfo: &str) -> Vec<String> {
    let d = dir.to_string_lossy();
    // Nearly always none, which the list as it is tells, unless it writes that name otherwise.
    if !d.contains([' ', '\t', '\n', '\\', '#']) && !mountinfo.contains(&*d) {
        return Vec::new();
    }
    let under = format!("{d}/");
    let mut m: Vec<String> = mountinfo.lines().filter_map(|l| l.split(' ').nth(4)).map(|m| m.replace("\\040", " "))
        .filter(|m| *m == d || m.starts_with(&under)).collect();
    m.sort_by_key(|p| std::cmp::Reverse(p.matches('/').count()));
    m.dedup();
    m
}

/// The file beside a container's that says which image roots it is on (their inodes): its own
/// image's, and its image volumes'.
const IMAGE_ROOTS: &str = "image-roots";

/// The image roots of the containers whose root is mounted, each by what it was started with.
fn held_images(pods: &Path, mountinfo: &str) -> oci::Held {
    let mut held = oci::Held::default();
    for l in mountinfo.lines() {
        let at = Path::new(l.split(' ').nth(4).unwrap_or(""));
        let Some(cdir) = at.parent().filter(|_| at.starts_with(pods) && at.ends_with("rootfs")) else { continue };
        match fs::read_to_string(cdir.join(IMAGE_ROOTS)) {
            Ok(ids) => held.roots.extend(ids.lines().filter_map(|i| i.parse::<u64>().ok())),
            Err(_) => held.names.extend(l.split("lowerdir=").nth(1).and_then(|r| r.split([',', ':']).next())
                .and_then(|r| Path::new(r).file_name()?.to_str()?.strip_suffix(".root")).map(String::from)),
        }
    }
    held
}

/// The idmapped mounts among `mountinfo`'s that are at one of `paths`, once for each.
fn idmapped_at(paths: &[&str], mountinfo: &str) -> Vec<String> {
    mountinfo.lines().filter_map(|l| {
        let mut f = l.split(' ').skip(4);
        let at = f.next()?.replace("\\040", " ");
        (paths.contains(&at.as_str()) && f.next()?.split(',').any(|o| o == "idmapped")).then_some(at)
    }).collect()
}

/// Every mount left at or under `dir`, detached lazily; how many there were.
fn detach_under(dir: &Path) -> usize {
    let left = mounts_at_or_under(dir, &mounts_now());
    for m in &left {
        umount(Path::new(m));
    }
    left.len()
}

fn cid(uid: &str, name: &str) -> String {
    format!("kib-{uid}-{name}")
}

/// Stops a pod: each container's preStop hook, then SIGTERM, then SIGKILL after the grace period.
fn terminate(rt: &Arc<Runtime>, sb: &Arc<Sandbox>, pod: Option<&Value>) {
    if sb.stop.swap(true, SeqCst) {
        return;
    }
    let (rt, sb, pod) = (rt.clone(), sb.clone(), pod.cloned().unwrap_or(Value::Null));
    info!("pod {}: stopping (grace {}s)", sb.key, sb.grace.load(SeqCst));
    rt.line.pass(&sb.uid);
    crate::waits::hand(Box::new(move || {
        let deadline = Instant::now() + Duration::from_secs(sb.grace.load(SeqCst) as u64);
        let pids: Vec<(String, u32)> = lock(&sb.pids).iter().map(|(k, v)| (k.clone(), *v)).collect();
        // The containers first, their preStop hooks included; the sidecars once they are gone
        // (a hook may go through a sidecar), as kubelet stops them.
        let sidecars: Vec<String> = sidecars_of(&pod).iter().map(|c| s(&c["name"]).to_string()).collect();
        let (mut side, main): (Vec<(String, u32)>, Vec<(String, u32)>) = pids.into_iter().partition(|(n, _)| sidecars.contains(n));
        // Sidecars one at a time, the last declared first.
        side.sort_by_key(|(n, _)| std::cmp::Reverse(sidecars.iter().position(|x| x == n)));
        let mut phases = vec![(0, main)];
        phases.extend(side.into_iter().map(|x| (1, vec![x])));
        for (phase, list) in phases {
            if phase == 1 {
                // What was stopped before is gone first (or the grace period is over).
                let mut names: Vec<String> = pod["spec"]["containers"].as_array().into_iter().flatten().map(|c| s(&c["name"]).to_string()).collect();
                names.extend(sidecars.iter().filter(|n| !list.iter().any(|(x, _)| x == *n)).cloned());
                let later: Vec<&String> = sidecars.iter().take_while(|n| !list.iter().any(|(x, _)| x == *n)).collect();
                names.retain(|n| !later.contains(&n));
                while Instant::now() < deadline && lock(&sb.pids).keys().any(|n| names.contains(n)) {
                    std::thread::sleep(Duration::from_millis(20));
                }
            }
            let stop = &|name: &str, pid: u32| {
                let c = ["containers", "initContainers"].iter().find_map(|l| pod["spec"][*l].as_array()?.iter().find(|c| c["name"] == name)).unwrap_or(&Value::Null);
                if c["lifecycle"]["preStop"].is_object() {
                    let left = deadline.saturating_duration_since(Instant::now());
                    hook(&rt, &sb, c, &c["lifecycle"]["preStop"], left);
                }
                killing(&sb, &pod, if phase == 1 { "initContainers" } else { "containers" }, name, &stop_reason(&pod, name));
                // The container's init passes it on as its stop signal (lifecycle.stopSignal,
                // the image's STOPSIGNAL, or SIGTERM).
                debug!("pod {}: {name}: asked to stop (pid {pid})", sb.key);
                ask_stop(&sb, name, pid);
            };
            // Each by a thread of its own but the last, by this one: most pods have one container.
            std::thread::scope(|scope| {
                if let Some(((name, pid), others)) = list.split_last() {
                    others.iter().for_each(|(name, pid)| drop(scope.spawn(move || stop(name, *pid))));
                    stop(name, *pid);
                }
            });
        }
        // Those that run until the grace period is over are killed then. No thread waits for it.
        let asked: Vec<(String, u32)> = lock(&sb.pids).iter().map(|(name, pid)| (name.clone(), *pid)).collect();
        for (name, pid) in asked {
            let sb = sb.clone();
            Followed::new(pid).once(Some(deadline.saturating_duration_since(Instant::now())), move |its, gone| {
                if gone {
                    return;
                }
                // Asked with no grace (a forced delete): as asked, not a warning.
                if sb.grace.load(SeqCst) == 0 {
                    info!("pod {}: SIGKILL to {name} (no grace period)", sb.key);
                } else {
                    warn!("pod {}: grace period over, SIGKILL to {name}", sb.key);
                }
                unsafe { libc::kill(its.pid as i32, libc::SIGKILL) };
            });
        }
    }));
}

/// Sleeps, but returns early once the pod is going.
fn nap(sb: &Sandbox, seconds: u64) {
    sb.others_start();
    for _ in 0..seconds * 10 {
        if sb.stop.load(SeqCst) {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[derive(Clone)]
enum Check {
    /// `host` as the probe names it (empty: the pod's address), from the node as kubelet asks.
    Http { path: String, port: u16, scheme: String, headers: Vec<(String, String)>, host: String },
    Tcp(u16, String),
    Exec(Vec<String>),
    /// gRPC's health checking protocol (grpc.health.v1.Health/Check) on the port, for a service.
    Grpc { port: u16, service: String },
}

#[derive(Clone)]
struct Probe {
    check: Check,
    delay: u64,
    period: u64,
    failures: u64,
    successes: u64,
    timeout: Duration,
}

fn port_of(p: &Value, c: &Value) -> Option<u16> {
    p.as_u64().map(|n| n as u16).or_else(|| {
        // A named port of the container.
        let name = p.as_str()?;
        name.parse().ok().or_else(|| c["ports"].as_array()?.iter().find(|x| x["name"] == name)?["containerPort"].as_u64().map(|n| n as u16))
    })
}

fn handler(v: &Value, c: &Value) -> Option<Check> {
    let (http, tcp, exec) = (&v["httpGet"], &v["tcpSocket"], &v["exec"]);
    if exec.is_object() {
        let cmd: Vec<String> = exec["command"].as_array()?.iter().map(|x| s(x).to_string()).collect();
        return (!cmd.is_empty()).then_some(Check::Exec(cmd));
    }
    if http.is_object() {
        let headers = http["httpHeaders"].as_array().into_iter().flatten().map(|h| (s(&h["name"]).to_string(), s(&h["value"]).to_string())).collect();
        return Some(Check::Http { path: http["path"].as_str().unwrap_or("/").to_string(), port: port_of(&http["port"], c)?,
            scheme: s(&http["scheme"]).to_ascii_lowercase(), headers, host: s(&http["host"]).to_string() });
    }
    if v["grpc"].is_object() {
        return Some(Check::Grpc { port: v["grpc"]["port"].as_u64()? as u16, service: s(&v["grpc"]["service"]).to_string() });
    }
    tcp.is_object().then(|| port_of(&tcp["port"], c).map(|p| Check::Tcp(p, s(&tcp["host"]).to_string()))).flatten()
}

/// One gRPC health check over HTTP/2 without TLS (as kubelet's): SERVING passes.
fn grpc_health(addr: SocketAddr, service: &str, timeout: Duration) -> bool {
    let Ok(mut s) = connect(&addr, timeout) else { return false };
    let _ = s.set_read_timeout(Some(timeout));
    let frame = |ty: u8, flags: u8, stream: u32, payload: &[u8]| -> Vec<u8> {
        let mut f = (payload.len() as u32).to_be_bytes()[1..].to_vec();
        f.extend_from_slice(&[ty, flags]);
        f.extend_from_slice(&stream.to_be_bytes());
        f.extend_from_slice(payload);
        f
    };
    // HPACK, no Huffman: :method POST, :scheme http (static table), the others as literals.
    let lit = |out: &mut Vec<u8>, first: &[u8], value: &str| {
        out.extend_from_slice(first);
        out.push(value.len() as u8);
        out.extend_from_slice(value.as_bytes());
    };
    let mut h = vec![0x83, 0x86];
    lit(&mut h, &[0x04], "/grpc.health.v1.Health/Check");
    lit(&mut h, &[0x01], &addr.to_string());
    lit(&mut h, &[0x0f, 0x10], "application/grpc");
    lit(&mut h, &[0x00, 0x02, b't', b'e'], "trailers");
    let mut msg = Vec::new();
    if !service.is_empty() {
        msg.push(0x0a);
        msg.push(service.len() as u8);
        msg.extend_from_slice(service.as_bytes());
    }
    let mut data = vec![0u8];
    data.extend_from_slice(&(msg.len() as u32).to_be_bytes());
    data.extend_from_slice(&msg);
    let mut out = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    out.extend(frame(4, 0, 0, &[]));
    out.extend(frame(1, 0x4, 1, &h));
    out.extend(frame(0, 0x1, 1, &data));
    if s.write_all(&out).is_err() {
        return false;
    }
    let deadline = Instant::now() + timeout;
    let mut body = Vec::new();
    while Instant::now() < deadline {
        let mut head = [0u8; 9];
        if s.read_exact(&mut head).is_err() {
            return false;
        }
        let len = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
        let (ty, flags, stream) = (head[3], head[4], u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & 0x7fff_ffff);
        let mut payload = vec![0u8; len];
        if s.read_exact(&mut payload).is_err() {
            return false;
        }
        match ty {
            4 if flags & 1 == 0 => drop(s.write_all(&frame(4, 1, 0, &[]))),
            0 if stream == 1 => {
                body.extend_from_slice(&payload);
                // HealthCheckResponse { status = 1 }: SERVING is 1.
                if body.len() >= 5 {
                    let m = &body[5..];
                    return m.windows(2).any(|w| w == [0x08, 0x01]);
                }
            }
            1 if stream == 1 && flags & 1 != 0 => return false, // trailers only: an error status
            3 | 7 => return false,                                // RST_STREAM, GOAWAY
            _ => {}
        }
    }
    false
}

fn probe(v: &Value, c: &Value) -> Option<Probe> {
    let num = |k: &str, default: u64| v[k].as_u64().unwrap_or(default);
    Some(Probe {
        check: handler(v, c)?,
        delay: num("initialDelaySeconds", 0),
        period: num("periodSeconds", 10).max(1),
        failures: num("failureThreshold", 3).max(1),
        successes: num("successThreshold", 1).max(1),
        timeout: Duration::from_secs(num("timeoutSeconds", 1).max(1)),
    })
}

/// Where a probe connects: the host it names, resolved on the node (`localhost` is the node's,
/// where a host-network pod's server may listen only), else the pod's address.
fn target(host: &str, ip: &str, port: u16) -> Option<SocketAddr> {
    use std::net::ToSocketAddrs;
    if host.is_empty() {
        return format!("{ip}:{port}").parse().ok();
    }
    let all: Vec<SocketAddr> = (host, port).to_socket_addrs().ok()?.collect();
    all.iter().find(|a| a.is_ipv4()).or(all.first()).copied()
}

/// A probe's connection, within `timeout`: given up after 50 ms and tried anew, then after twice as
/// long each time. A network plugin may still be opening a new pod's network (Calico does, after its
/// ADD): the first packet is then lost, and the kernel sends it again only a second later.
fn connect(addr: &SocketAddr, timeout: Duration) -> std::io::Result<TcpStream> {
    let until = Instant::now() + timeout;
    let mut step = Duration::from_millis(50);
    loop {
        let left = until.saturating_duration_since(Instant::now()).max(Duration::from_millis(1));
        match TcpStream::connect_timeout(addr, step.min(left)) {
            Err(e) if e.kind() == std::io::ErrorKind::TimedOut && step < left => step *= 2,
            r => return r,
        }
    }
}

/// Runs a check once against the container named `name`; true when it passes.
fn check(rt: &Runtime, sb: &Sandbox, name: &str, ip: &str, p: &Check, timeout: Duration) -> bool {
    match p {
        Check::Tcp(port, host) => {
            let Some(addr) = target(host, ip, *port) else { return false };
            connect(&addr, timeout).is_ok()
        }
        Check::Http { path, port, scheme, headers, host: named } => {
            let Some(addr) = target(named, ip, *port) else { return false };
            let ip = if named.is_empty() { ip } else { named.as_str() };
            let Ok(tcp) = connect(&addr, timeout) else { return false };
            let _ = tcp.set_read_timeout(Some(timeout));
            // HTTPS: the certificate is not checked, as kubelet's probes and hooks.
            let mut s: Box<dyn ReadWrite> = if scheme == "https" {
                let tls = rustls::pki_types::ServerName::try_from(ip.to_string()).ok()
                    .and_then(|name| rustls::ClientConnection::new(crate::client::tls_of_probes(), name).ok());
                match tls {
                    Some(conn) => Box::new(rustls::StreamOwned::new(conn, tcp)),
                    None => return false,
                }
            } else {
                Box::new(tcp)
            };
            http_get(&mut s, path, &format!("{ip}:{port}"), headers, timeout)
        }
        Check::Exec(cmd) => exec(rt, sb, name, cmd, timeout).map_or(false, |(code, _)| code == 0),
        Check::Grpc { port, service } => format!("{ip}:{port}").parse::<SocketAddr>().map_or(false, |a| grpc_health(a, service, timeout)),
    }
}

/// A probe's GET and whether its status passes. In HTTP/1.1, the connection closed after it, as
/// kubelet asks: Envoy answers 426 to HTTP/1.0, so a gateway probed that way never got ready.
fn http_get(s: &mut (impl Read + Write), path: &str, host: &str, headers: &[(String, String)], timeout: Duration) -> bool {
    let mut head = [0u8; 12];
    let extra: String = headers.iter().map(|(k, v)| format!("{k}: {v}\r\n")).collect();
    let host = if headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("host")) { String::new() } else { format!("Host: {host}\r\n") };
    let request = format!("GET {path} HTTP/1.1\r\n{host}User-Agent: kube-probe/1.{}\r\nAccept: */*\r\n{extra}Connection: close\r\n\r\n", crate::k8s::node_minor());
    if s.write_all(request.as_bytes()).is_err() || s.read_exact(&mut head).is_err() {
        return false;
    }
    // No body follows these; a server that keeps the connection all the same is not waited for.
    if !matches!(&head[9..], b"204" | b"304") {
        drain(s, Instant::now() + timeout);
    }
    matches!(head[9], b'2' | b'3')
}

/// Reads the rest of a probe's answer before the connection is closed, as kubelet reads the
/// body: closing on unread data resets the connection, and some servers (Bun streaming a page)
/// die of it. To its Content-Length or last chunk, its end, 1 MiB or the deadline, whichever comes first; the
/// status alone decides the probe.
fn drain(s: &mut impl Read, deadline: Instant) {
    const MOST: usize = 1 << 20;
    let mut buf = [0u8; 8192];
    let (mut head, mut got, mut want): (Vec<u8>, usize, Option<usize>) = (Vec::new(), 0, None);
    let (mut chunked, mut tail): (bool, Vec<u8>) = (false, Vec::new());
    while want.unwrap_or(MOST).min(MOST) > got && Instant::now() < deadline {
        let n = match s.read(&mut buf) {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        got += n;
        tail.extend_from_slice(&buf[..n]);
        tail.drain(..tail.len().saturating_sub(7));
        if want.is_none() && head.len() < 16384 {
            head.extend_from_slice(&buf[..n]);
            if let Some(end) = head.windows(4).position(|w| w == b"\r\n\r\n") {
                let text = String::from_utf8_lossy(&head[..end]).to_ascii_lowercase();
                let len = text.lines().find_map(|l| l.strip_prefix("content-length:")).and_then(|v| v.trim().parse::<usize>().ok());
                want = Some(len.map_or(MOST, |l| l.saturating_add(end + 4)));
                chunked = text.lines().any(|l| l.strip_prefix("transfer-encoding:").is_some_and(|v| v.trim().ends_with("chunked")));
                head = Vec::new();
            }
        }
        if chunked && tail == b"\r\n0\r\n\r\n" {
            return;
        }
    }
}

trait ReadWrite: Read + Write {}
impl<T: Read + Write> ReadWrite for T {}

/// The OCI process of a command run later in a container of this `config`: its own process's
/// user, environment and directory. As a user, not the capabilities kib's init was given to
/// last through its start: the command has those its file gives, as the container's has. On a
/// terminal (`tty`), TERM added.
fn exec_process(config: &Value, cmd: &[String], tty: bool) -> Value {
    let mut p = config["process"].clone();
    p["args"] = json!(cmd);
    p["terminal"] = json!(tty);
    if p["cwd"].is_null() {
        p["cwd"] = json!("/");
    }
    if let Some(caps) = p["capabilities"].as_object_mut() {
        caps.remove("inheritable");
        caps.remove("ambient");
    }
    if let Some(env) = p["env"].as_array_mut().filter(|env| tty && !env.iter().any(|e| s(e).starts_with("TERM="))) {
        env.push(json!("TERM=xterm"));
    }
    p
}

/// The runtime's exec of `cmd` in the running container `id`, on a terminal sent to the socket
/// `console` when there is one. The process is given in a file of its own, in memory, that only
/// kib has: the environment may hold secrets. It is to be kept until the runtime has read it, which
/// opens it as kib's: were it left open to the runtime, kib would have to be forked first, all its
/// memory's page tables copied, at each probe.
fn exec_command(runtime: &str, config: &Value, id: &str, cmd: &[String], console: Option<&Path>) -> std::io::Result<(Command, fs::File)> {
    use std::os::fd::FromRawFd;
    if !config["process"].is_object() {
        return Err(std::io::Error::other("the container's configuration cannot be read"));
    }
    let fd = unsafe { libc::memfd_create(c"kib-exec".as_ptr(), libc::MFD_CLOEXEC) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let mut file = unsafe { fs::File::from_raw_fd(fd) };
    file.write_all(exec_process(config, cmd, console.is_some()).to_string().as_bytes())?;
    let mut run = Command::new(runtime);
    run.arg("exec");
    if let Some(socket) = console {
        run.arg("--console-socket").arg(socket);
    }
    run.arg("--process").arg(format!("/proc/{}/fd/{fd}", std::process::id())).arg(id);
    Ok((run, file))
}

/// Runs `cmd` inside a running container of this `config`; its exit code and output.
fn exec_in(runtime: &str, id: &str, config: &Value, cmd: &[String], timeout: Duration) -> Option<(i32, Vec<u8>)> {
    let (mut run, _process) = exec_command(runtime, config, id, cmd, None).ok()?;
    let mut child = run.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().ok()?;
    let pid = child.id() as i32;
    lock(&WAITED).push(pid);
    let out = wait_for(&mut child, timeout);
    lock(&WAITED).retain(|p| *p != pid);
    out
}

/// The most of a command's output that is kept: the rest is read, and dropped.
const OUTPUT_KEPT: usize = 64 << 10;

/// Reads what a pipe that does not block has now, `out` kept to OUTPUT_KEPT; false at its end.
/// Not for ever, if it is filled as fast as it is read.
fn drain_now(pipe: &mut impl Read, out: &mut Vec<u8>) -> bool {
    let mut buf = [0u8; 8192];
    for _ in 0..64 {
        match pipe.read(&mut buf) {
            Ok(0) => return false,
            Ok(n) => out.extend_from_slice(&buf[..n.min(OUTPUT_KEPT.saturating_sub(out.len()))]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return e.kind() == std::io::ErrorKind::WouldBlock,
        }
    }
    true
}

/// The child's exit code and output, or None once `timeout` is over (the child is then
/// killed). Its output is read as it comes, or a long one would block it; and it is over when
/// the child is, though something it left running (a hook's `... &`) still has the pipes. Its
/// end wakes the wait through a pidfd; a kernel without them is asked every 10 ms.
fn wait_for(child: &mut std::process::Child, timeout: Duration) -> Option<(i32, Vec<u8>)> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    let deadline = Instant::now() + timeout;
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, child.id() as libc::pid_t, 0) } as i32;
    let pidfd = (fd >= 0).then(|| unsafe { OwnedFd::from_raw_fd(fd) });
    let mut pipes: Vec<(fs::File, Vec<u8>, bool)> = [child.stdout.take().map(OwnedFd::from), child.stderr.take().map(OwnedFd::from)].into_iter().flatten()
        .map(|fd| {
            unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) | libc::O_NONBLOCK) };
            (fs::File::from(fd), Vec::new(), true)
        }).collect();
    loop {
        // Asked before the last read: what it wrote before its end is there then.
        let over = child.try_wait();
        for (pipe, out, open) in pipes.iter_mut().filter(|p| p.2) {
            *open = drain_now(pipe, out);
        }
        match over {
            Ok(Some(status)) => return Some((status.code().unwrap_or(137), pipes.into_iter().flat_map(|(_, out, _)| out).collect())),
            Ok(None) if Instant::now() < deadline => {
                let left = deadline.saturating_duration_since(Instant::now()).as_millis().clamp(1, if pidfd.is_some() { 60_000 } else { 10 }) as i32;
                let mut on: Vec<libc::pollfd> = pidfd.iter().map(|f| f.as_raw_fd()).chain(pipes.iter().filter(|p| p.2).map(|p| p.0.as_raw_fd()))
                    .map(|fd| libc::pollfd { fd, events: libc::POLLIN, revents: 0 }).collect();
                unsafe { libc::poll(on.as_mut_ptr(), on.len() as libc::nfds_t, left) };
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
}

fn exec(rt: &Runtime, sb: &Sandbox, name: &str, cmd: &[String], timeout: Duration) -> Option<(i32, Vec<u8>)> {
    exec_in(&rt.runtime, &cid(&sb.uid, name), &sb.config(name), cmd, timeout)
}

/// A postStart or preStop hook: exec, HTTP GET or sleep.
fn hook(rt: &Runtime, sb: &Sandbox, c: &Value, h: &Value, limit: Duration) -> bool {
    if let Some(secs) = h["sleep"]["seconds"].as_u64() {
        std::thread::sleep(Duration::from_secs(secs).min(limit));
        return true;
    }
    let ip = sb.ip();
    let target = h["httpGet"]["host"].as_str().filter(|h| !h.is_empty()).map(String::from).unwrap_or(ip);
    let ok = match handler(h, c) {
        Some(chk) => check(rt, sb, s(&c["name"]), &target, &chk, limit.max(Duration::from_secs(1))),
        None => false,
    };
    if ok {
        debug!("pod {}: {}: hook ran", sb.key, s(&c["name"]));
    } else {
        warn!("pod {}: {}: hook failed", sb.key, s(&c["name"]));
    }
    ok
}

/// The pod's user namespace (hostUsers: false), and the network namespace it owns: made as
/// kubelet's runtimes make them, or why not. Its range of host IDs kept in its directory.
fn user_namespace(pod: &Value, sb: &Sandbox) -> Result<(), String> {
    // What the API forbids with hostUsers: false; a static pod is not validated by it.
    for f in ["hostNetwork", "hostPID", "hostIPC"] {
        if pod["spec"][f] == true {
            return Err(format!("spec.{f} is forbidden when spec.hostUsers is false"));
        }
    }
    if let Some(why) = crate::userns::node_problem() {
        return Err(why);
    }
    crate::userns::get()?;
    let base = sb.userns.ok_or("no range of host IDs is free on the node")?;
    fs::write(sb.dir.join("kib/userns"), base.to_string()).map_err(|e| e.to_string())?;
    let keep = sb.dir.join("kib/userns-ns");
    if crate::userns::kept(&keep) {
        crate::userns::release(&keep);
    }
    crate::userns::make(&keep, base, &format!("kib{}", sb.octet))?;
    info!("pod {}: user namespace, host IDs {base}..{}", sb.key, base + crate::userns::LEN - 1);
    Ok(())
}

/// A pod's MAC address on kib's own network: always the same for an address.
fn mac_of(octet: u8) -> [u8; 6] {
    [0x06, 0x00, 0x0a, 0x5a, 0x00, octet]
}

/// Where this node's pods are, for the network policies.
pub fn place(net: &Net) -> Option<crate::netpol::Place> {
    let mut mac = [0u8; 6];
    for (b, x) in mac.iter_mut().zip(fs::read_to_string(format!("/sys/class/net/{BRIDGE}/address")).ok()?.trim().split(':')) {
        *b = u8::from_str_radix(x, 16).ok()?;
    }
    Some(crate::netpol::Place { bridge: BRIDGE, mac, bus: BUS, here: crate::nodeauth::range(&format!("{}.0/24", net.prefix))?, cluster: crate::nodeauth::range(&net.cluster)? })
}

/// A network namespace for the pod, wired to the bridge by a veth pair of that MTU.
fn network(octet: u8, ip: &str, gateway: &str, mtu: u32) -> Result<(), String> {
    let address = |a: &str| a.parse::<std::net::Ipv4Addr>().map_err(|e| format!("network: {a}: {e}"));
    crate::link::wire(&crate::link::Wire { name: &format!("kib{octet}"), bridge: BRIDGE, mac: mac_of(octet),
        ip: address(ip)?, prefix: 24, gateway: address(gateway)?, mtu })
}

/// Gives the interface of a pod that was there before kib started the MTU of the pods' network,
/// when it has that of then (its connections follow). The bridge drops without a word what is too
/// large for a neighbour's.
fn set_mtu_of(octet: u8, mtu: u32) {
    let ns = format!("kib{octet}");
    let now = fs::read_to_string(format!("/sys/class/net/{ns}/mtu")).ok().and_then(|m| m.trim().parse::<u32>().ok());
    if now == Some(mtu) {
        return;
    }
    match crate::link::set_mtu(&ns, mtu) {
        Ok(()) => debug!("{ns}: MTU {mtu}{}", now.map(|m| format!(", it was {m}")).unwrap_or_default()),
        Err(e) => warn!("{ns}: its MTU not set to {mtu}: {e}"),
    }
}

/// The pod's resolv.conf, from its dnsPolicy and dnsConfig. On kib's own network (`own_net`) a
/// pod whose node has no resolver it reaches (they listen on the node's loopback) asks kib's DNS,
/// which reaches them.
fn resolv(pod: &Value, own_net: bool) -> String {
    let node = || crate::resolvconf::for_pods(own_net).or_else(|| crate::dns::own().map(String::from));
    let cluster = crate::dns::server().map(|ip| (ip, util::cluster_domain()));
    let out = resolv_with(pod, cluster, &node, &crate::resolvconf::searches());
    if pod["spec"]["dnsPolicy"] != "None" && !out.starts_with("nameserver ") {
        warn!("pod {}/{}: no nameserver in its resolv.conf: this node has none a pod reaches (one on the node's loopback is not); give a file that names one with --resolv-conf",
            s(&pod["metadata"]["namespace"]), s(&pod["metadata"]["name"]));
    }
    out
}

/// As kubelet writes it: ClusterFirst (the default; Default for a host-network pod) gives the
/// cluster DNS, the namespace's search path and ndots:5; Default the node's resolver; None
/// only dnsConfig, which the others add to (its options replacing those of the same name).
/// `cluster`: the cluster DNS's address, and its domain.
fn resolv_with(pod: &Value, cluster: Option<(String, &str)>, node: &dyn Fn() -> Option<String>, host_search: &[String]) -> String {
    let spec = &pod["spec"];
    let cfg = &spec["dnsConfig"];
    let policy = spec["dnsPolicy"].as_str().unwrap_or("ClusterFirst");
    let cluster_first = match policy {
        "ClusterFirstWithHostNet" => true,
        "ClusterFirst" => spec["hostNetwork"] != true,
        _ => false,
    };
    let (mut servers, mut searches, mut options): (Vec<String>, Vec<String>, Vec<String>) = match (policy, cluster_first.then_some(cluster).flatten()) {
        ("None", _) => (Vec::new(), Vec::new(), Vec::new()),
        (_, Some((ip, d))) => {
            let ns = s(&pod["metadata"]["namespace"]);
            let mut search = vec![format!("{ns}.svc.{d}"), format!("svc.{d}"), d.to_string()];
            search.extend(host_search.iter().cloned());
            (vec![ip], search, vec!["ndots:5".into()])
        }
        // A host-network pod is in the node's network: the node's resolvers as they are, a
        // loopback stub included (systemd-resolved, Docker's 127.0.0.11), as kubelet copies them.
        _ if spec["hostNetwork"] == true => (crate::resolvconf::host(), host_search.to_vec(), Vec::new()),
        _ => (node().into_iter().collect(), host_search.to_vec(), Vec::new()),
    };
    servers.extend(cfg["nameservers"].as_array().into_iter().flatten().map(|n| s(n).to_string()));
    searches.extend(cfg["searches"].as_array().into_iter().flatten().map(|n| s(n).to_string()));
    for o in cfg["options"].as_array().into_iter().flatten() {
        let name = s(&o["name"]);
        options.retain(|x| x.split(':').next() != Some(name));
        options.push(if o["value"].is_string() { format!("{name}:{}", s(&o["value"])) } else { name.to_string() });
    }
    let mut seen = std::collections::HashSet::new();
    searches.retain(|x| seen.insert(x.clone()));
    servers.truncate(3);
    searches.truncate(32);
    let mut out: String = servers.iter().map(|n| format!("nameserver {n}\n")).collect();
    if !searches.is_empty() {
        out.push_str(&format!("search {}\n", searches.join(" ")));
    }
    if !options.is_empty() {
        out.push_str(&format!("options {}\n", options.join(" ")));
    }
    out
}

/// The pod's /etc/hosts, as kubelet writes it in a cluster of this domain.
fn hosts(pod: &Value, ip: &str, domain: &str) -> String {
    let name = hostname(pod);
    let mut out = String::from("# Kubernetes-managed hosts file.\n127.0.0.1\tlocalhost\n::1\tlocalhost ip6-localhost ip6-loopback\nfe00::0\tip6-localnet\nfe00::0\tip6-mcastprefix\nfe00::1\tip6-allnodes\nfe00::2\tip6-allrouters\n");
    match pod_domain(pod, domain) {
        Some(d) => out.push_str(&format!("{ip}\t{name}.{d}\t{name}\n")),
        None => out.push_str(&format!("{ip}\t{name}\n")),
    }
    let aliases: Vec<&Value> = pod["spec"]["hostAliases"].as_array().into_iter().flatten().collect();
    if !aliases.is_empty() {
        out.push_str("\n# Entries added by HostAliases.\n");
        for a in aliases {
            let names: Vec<&str> = a["hostnames"].as_array().into_iter().flatten().map(s).collect();
            out.push_str(&format!("{}\t{}\n", s(&a["ip"]), names.join("\t")));
        }
    }
    out
}

/// Where a PersistentVolumeClaim's data lives on this node: beside the pods' directory. A name
/// that is not a DNS subdomain (`../other-ns/claim`) gets a directory of its own, not another's.
fn claim_dir(pod_dir: &Path, ns: &str, claim: &str) -> PathBuf {
    let root = pod_dir.parent().and_then(Path::parent).map(Path::to_path_buf).unwrap_or_else(|| PathBuf::from("/var/lib/kib"));
    let dns = |n: &str| !n.is_empty() && n.len() <= 253 && n.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.') && !n.starts_with('.') && !n.contains("..");
    if dns(ns) && dns(claim) {
        root.join("claims").join(ns).join(claim)
    } else {
        root.join("claims").join("-invalid").join(util::hex(&util::sha1(format!("{ns}/{claim}").as_bytes())))
    }
}

/// The node directory a pod's volume is.
fn volume_source(dir: &Path, pod: &Value, v: &Value) -> PathBuf {
    let v = &*crate::volumes::as_claim(pod, v);
    if v["hostPath"].is_object() {
        PathBuf::from(s(&v["hostPath"]["path"]))
    } else if v["persistentVolumeClaim"].is_object() {
        // The volume's own place, linked from the pod's directory (the bind follows the link);
        // else kib's local storage: a claim is a directory of the node that outlives its pods.
        let link = dir.join("vol").join(s(&v["name"]));
        if fs::symlink_metadata(&link).is_ok_and(|m| m.file_type().is_symlink()) {
            return link;
        }
        claim_dir(dir, s(&pod["metadata"]["namespace"]), s(&v["persistentVolumeClaim"]["claimName"]))
    } else {
        dir.join("vol").join(s(&v["name"]))
    }
}

/// The image volumes a container mounts, by the node directory each is.
fn image_volumes(dir: &Path, pod: &Value, c: &Value) -> Vec<PathBuf> {
    c["volumeMounts"].as_array().into_iter().flatten()
        .filter_map(|m| pod["spec"]["volumes"].as_array()?.iter().find(|v| v["name"] == m["name"] && v["image"].is_object()))
        .map(|v| volume_source(dir, pod, v)).collect()
}

/// Why a subPath would leave its volume: absolute, with '..', or through a symbolic link (one
/// a container planted) pointing out of it; None when it stays inside.
fn subpath_problem(base: &Path, sub: &str) -> Option<String> {
    if sub.starts_with('/') || sub.split('/').any(|c| c == "..") {
        return Some(format!("subPath {sub:?} must be a relative path without '..'"));
    }
    let Ok(root) = fs::canonicalize(base) else { return None };
    let mut at = base.to_path_buf();
    for part in sub.split('/').filter(|p| !p.is_empty() && *p != ".") {
        at.push(part);
        match fs::canonicalize(&at) {
            Ok(real) if !real.starts_with(&root) => return Some(format!("subPath {sub:?} goes out of its volume through a link")),
            Ok(real) => at = real,
            Err(_) => break,
        }
    }
    None
}

/// The program that stays in a container while its command runs (src/hold), compiled by build.rs.
pub const HOLD: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/hold"));

/// What containers run as their init (`/.kib/init`): `hold` directly for ordinary containers, and
/// a copy of kib's binary (made on demand for containers that need it, such as TTY ones), by SHA-256.
static BIN_DIR: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
static INIT: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
static HOLD_AT: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();

/// Copies the small `hold` program into `bin` (bound into every container). `kib` itself is copied
/// only if a container needs the fallback init (`init_binary`), avoiding an 8+ MiB copy at startup.
fn init_copy(bin: &Path) {
    let _ = BIN_DIR.set(bin.to_path_buf());
    match kept_copy(bin, "hold", &mut std::io::Cursor::new(HOLD)) {
        Ok(path) => drop(HOLD_AT.set(path)),
        Err(e) => error!("node: {}: {e}; no container can start", bin.display()),
    }
    // Remove older hold copies once no mount holds them (EBUSY otherwise).
    for e in fs::read_dir(bin).into_iter().flatten().flatten() {
        let name = e.file_name();
        if name.to_string_lossy().starts_with("hold-") && HOLD_AT.get().is_some_and(|k| *k != e.path()) {
            let _ = fs::remove_file(e.path());
        }
    }
}

/// The copy of kib's binary bound into containers that need the fallback init (e.g. `tty: true`).
fn init_binary() -> PathBuf {
    if let Some(p) = INIT.get() {
        return p.clone();
    }
    let Ok(exe) = std::env::current_exe() else { return PathBuf::from("/proc/self/exe") };
    let Some(bin) = BIN_DIR.get() else { return exe };
    let Ok(mut own) = fs::File::open(&exe) else { return exe };
    match kept_copy(bin, "init", &mut own) {
        Ok(path) => {
            let _ = INIT.set(path.clone());
            for e in fs::read_dir(bin).into_iter().flatten().flatten() {
                if e.file_name().to_string_lossy().starts_with("init-") && e.path() != path {
                    let _ = fs::remove_file(e.path());
                }
            }
            path
        }
        Err(e) => {
            warn!("node: {}: {e}; containers bind {} itself", bin.display(), exe.display());
            exe
        }
    }
}

/// `from` as `bin/NAME-<sha256>`, written unless it is there. Read piece by piece: whole, kib's
/// binary would take its size of the agent's memory, which the heap then keeps.
fn kept_copy(bin: &Path, name: &str, from: &mut (impl std::io::Read + std::io::Seek)) -> std::io::Result<PathBuf> {
    use sha2::Digest;
    let mut sum = sha2::Sha256::new();
    let mut piece = [0u8; 16 << 10];
    loop {
        match from.read(&mut piece)? {
            0 => break,
            n => sum.update(&piece[..n]),
        }
    }
    let name = format!("{name}-{}", &util::hex(&sum.finalize())[..16]);
    let path = bin.join(&name);
    if !path.exists() {
        let tmp = bin.join(format!(".{name}.{}", std::process::id()));
        let made = fs::create_dir_all(bin).and_then(|_| from.rewind()).and_then(|_| std::io::copy(from, &mut fs::File::create(&tmp)?))
            .and_then(|_| fs::set_permissions(&tmp, fs::Permissions::from_mode(0o755))).and_then(|_| fs::rename(&tmp, &path));
        if let Err(e) = made {
            let _ = fs::remove_file(&tmp);
            return Err(e);
        }
    }
    Ok(path)
}

/// The OCI bundle of one container of a pod in `dir`.
#[cfg(test)]
fn bundle(dir: &Path, pod: &Value, c: &Value, octet: u8) -> Value {
    bundle_with(dir, pod, c, octet, false)
}

/// The OCI bundle of one container of a pod in `dir`; with `direct`, the small `hold` program is
/// bound straight at `/.kib/init` and starts the command itself (one mount fewer, and kib itself is
/// never started in the container).
fn bundle_with(dir: &Path, pod: &Value, c: &Value, octet: u8, direct: bool) -> Value {
    let name = s(&c["name"]);
    let cdir = dir.join("c").join(name);
    let caps_for = |list: &[&str]| -> Vec<String> { list.iter().map(|c| format!("CAP_{c}")).collect() };
    // Dropped first, then added, as the runtimes under kubelet do: drop [ALL] with add
    // [NET_RAW] keeps NET_RAW.
    let mut caps = caps_for(&CAPS);
    let drop: Vec<String> = c["securityContext"]["capabilities"]["drop"].as_array().into_iter().flatten().map(|d| format!("CAP_{}", s(d).trim_start_matches("CAP_"))).collect();
    if drop.iter().any(|d| d == "CAP_ALL") {
        caps.clear();
    }
    caps.retain(|c| !drop.contains(c));
    for a in c["securityContext"]["capabilities"]["add"].as_array().into_iter().flatten() {
        let cap = format!("CAP_{}", s(a).trim_start_matches("CAP_"));
        if cap != "CAP_ALL" && !caps.contains(&cap) {
            caps.push(cap);
        }
    }
    let asked = podlevel::container(pod, &c["resources"]);
    let mut resources = cgroup_resources(&asked, false);
    asks::tune(&mut resources, pod, &asked, dir, false);
    let hold = HOLD_AT.get().cloned().unwrap_or_default();
    let bind = |dst: &str, src: &str, ro: bool| json!({"destination": dst, "type": "bind", "source": src, "options": ["rbind", if ro { "ro" } else { "rw" }]});
    let kernel = |dst: &str, kind: &str, opts: &[&str]| json!({"destination": dst, "type": kind, "source": kind, "options": opts});
    let shared = |f: &str| dir.join("kib").join(f).to_string_lossy().into_owned();
    let privileged = c["securityContext"]["privileged"] == true;
    let ro_root = c["securityContext"]["readOnlyRootFilesystem"] == true;
    let (ipc, shm) = ipc_of(dir, pod);
    let mut mounts = vec![
        kernel("/proc", "proc", &["nosuid", "noexec", "nodev"]),
        json!({"destination": "/dev", "type": "tmpfs", "source": "tmpfs", "options": ["nosuid", "strictatime", "mode=755", "size=65536k"]}),
        json!({"destination": "/dev/pts", "type": "devpts", "source": "devpts", "options": ["nosuid", "noexec", "newinstance", "ptmxmode=0666", "mode=0620"]}),
        match &shm {
            // The pod's (or the node's), shared with its other containers.
            Some(src) => json!({"destination": "/dev/shm", "type": "bind", "source": src, "options": ["rbind", "rw", "nosuid", "noexec", "nodev"]}),
            None => json!({"destination": "/dev/shm", "type": "tmpfs", "source": "shm", "options": ["nosuid", "noexec", "nodev", "mode=1777", "size=65536k"]}),
        },
        kernel("/dev/mqueue", "mqueue", &["nosuid", "noexec", "nodev"]),
        kernel("/sys", "sysfs", &["nosuid", "noexec", "nodev", "ro"]),
        json!({"destination": "/sys/fs/cgroup", "type": "cgroup", "source": "cgroup", "options": ["nosuid", "noexec", "nodev", "relatime", "ro"]}),
        bind("/.kib", &cdir.join("kib").to_string_lossy(), false),
    ];
    if direct {
        mounts.push(bind("/.kib/init", &hold.to_string_lossy(), true));
    } else {
        mounts.push(bind("/.kib/init", &init_binary().to_string_lossy(), true));
        mounts.push(bind(crate::init::HOLD, &hold.to_string_lossy(), true));
    }
    mounts.extend([
        // A host-network pod sees the node's /etc/hosts, as kubelet leaves it.
        if pod["spec"]["hostNetwork"] == true { bind("/etc/hosts", "/etc/hosts", true) } else { bind("/etc/hosts", &shared("hosts"), false) },
        bind("/etc/hostname", &shared("hostname"), false),
        bind("/etc/resolv.conf", &shared("resolv.conf"), false),
    ]);
    let term = s(&c["terminationMessagePath"]);
    let term = if term.is_empty() { "/dev/termination-log" } else { term };
    mounts.push(bind(term, &cdir.join("termination-log").to_string_lossy(), false));
    let mut propagation = "";
    for m in c["volumeMounts"].as_array().into_iter().flatten() {
        let vname = s(&m["name"]);
        let Some(v) = pod["spec"]["volumes"].as_array().and_then(|vs| vs.iter().find(|v| v["name"] == vname)) else { continue };
        let mut src = volume_source(dir, pod, v);
        // Checked before the run (subpath_problem): here only what stays inside its volume.
        let sub = m["subPath"].as_str().filter(|p| !p.is_empty() && subpath_problem(&src, p).is_none());
        if let Some(sub) = sub {
            src = src.join(sub);
            if fs::symlink_metadata(&src).is_err() {
                let _ = fs::create_dir_all(&src);
                let _ = fs::set_permissions(&src, fs::Permissions::from_mode(0o777));
            }
        }
        // A volume's link (an image's, a CSI mount's) followed here for a pod in a user namespace:
        // crun reads it as the pod's root, who may not enter kib's directories.
        if pod_userns(dir, pod).is_some() {
            src = fs::canonicalize(&src).unwrap_or(src);
        }
        // Volumes the node writes (ConfigMap, Secret, projected, downward API) are always read-only
        // in the container, as kubelet mounts them: a container must not plant links in them.
        let node_written = ["configMap", "secret", "projected", "downwardAPI"].iter().any(|k| v[*k].is_object());
        let ro = m["readOnly"] == true || v["image"].is_object() || node_written;
        let mut opts = vec!["rbind", if ro { "ro" } else { "rw" }];
        // As containerd has it: a Bidirectional mount needs the container's root shared, so that
        // what the container mounts there reaches the node (a CSI driver's publish); HostToContainer
        // keeps the root a slave, mounts on the node reaching the container.
        match m["mountPropagation"].as_str() {
            Some("Bidirectional") => {
                opts.push("rshared");
                propagation = "rshared";
            }
            Some("HostToContainer") => {
                opts.push("rslave");
                if propagation.is_empty() {
                    propagation = "rslave";
                }
            }
            _ => {}
        }
        mounts.push(json!({"destination": s(&m["mountPath"]), "type": "bind", "source": src.to_string_lossy(), "options": opts}));
    }
    let mut namespaces = vec![ipc, json!({"type": "uts"}), json!({"type": "mount"}), json!({"type": "cgroup"}),
        json!({"type": "network", "path": format!("/run/netns/kib{octet}")})];
    // Containers of a pod that shares its process namespace join the pod's own (held by
    // pidns_hold), never the node's.
    match pidns_pid(dir).filter(|_| pod["spec"]["shareProcessNamespace"] == true) {
        Some(pid) => namespaces.push(json!({"type": "pid", "path": format!("/proc/{pid}/ns/pid")})),
        None => namespaces.push(json!({"type": "pid"})),
    }
    if pod["spec"]["hostPID"] == true {
        namespaces.retain(|n| n["type"] != "pid");
    }
    if pod["spec"]["hostNetwork"] == true {
        namespaces.retain(|n| n["type"] != "network");
    }
    namespaces.retain(|n| !n.is_null());
    let sysctls: serde_json::Map<String, Value> = pod["spec"]["securityContext"]["sysctls"].as_array().into_iter().flatten()
        .map(|x| (sysctl_dotted(s(&x["name"])), json!(s(&x["value"])))).collect();
    // A numeric runAsUser (and runAsGroup / groups) is set by the runtime itself, before the
    // capabilities are dropped: the init then runs as that user, with no need of CAP_SETUID.
    let sc_id = |k: &str| c["securityContext"][k].as_u64().or(pod["spec"]["securityContext"][k].as_u64());
    let groups: Vec<u64> = pod["spec"]["securityContext"]["supplementalGroups"].as_array().into_iter().flatten().filter_map(Value::as_u64)
        .chain(pod["spec"]["securityContext"]["fsGroup"].as_u64()).collect();
    let mut user = json!({"uid": sc_id("runAsUser").unwrap_or(0), "gid": sc_id("runAsGroup").unwrap_or(0)});
    if !groups.is_empty() {
        user["additionalGids"] = json!(groups);
    }
    let mut b = json!({
        "ociVersion": "1.0.2",
        "process": {"terminal": false, "user": user, "args": ["/.kib/init"], "cwd": "/",
            "env": ["PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"],
            "capabilities": {"bounding": caps, "effective": caps, "permitted": caps},
            "noNewPrivileges": c["securityContext"]["allowPrivilegeEscalation"] == false,
            "rlimits": [{"type": "RLIMIT_NOFILE", "hard": 1048576, "soft": 1048576}]},
        "root": {"path": "rootfs", "readonly": ro_root},
        "hostname": kernel_hostname(pod).unwrap_or_else(|_| hostname(pod)),
        "mounts": mounts,
        "linux": {
            "namespaces": namespaces,
            "resources": if privileged { resources } else { with_devices(resources) },
            "sysctl": sysctls,
            "maskedPaths": ["/proc/acpi", "/proc/kcore", "/proc/keys", "/proc/latency_stats", "/proc/timer_list", "/proc/timer_stats",
                "/proc/sched_debug", "/proc/scsi", "/sys/firmware"],
            "readonlyPaths": ["/proc/asound", "/proc/bus", "/proc/fs", "/proc/irq", "/proc/sys", "/proc/sysrq-trigger"],
        },
    });
    if !propagation.is_empty() {
        b["linux"]["rootfsPropagation"] = json!(propagation);
    }
    // The whole of /proc, for containers that make others (the API takes it only of a pod in a
    // user namespace, whose root it is not the node's).
    if c["securityContext"]["procMount"] == "Unmasked" {
        b["linux"]["maskedPaths"] = json!([]);
        b["linux"]["readonlyPaths"] = json!([]);
    }
    // A pod in a user namespace: every container joins the pod's (as they join its network),
    // and what is bound from a filesystem that can be idmapped is: a file owned by 0 on disk is
    // the pod's root's, and what the pod writes there is on disk as the pod sees it.
    if let Some(base) = pod_userns(dir, pod) {
        b["linux"]["namespaces"].as_array_mut().map(|n| n.push(json!({"type": "user", "path": dir.join("kib/userns-ns").to_string_lossy()})));
        b["linux"]["uidMappings"] = crate::userns::mapping(base);
        b["linux"]["gidMappings"] = crate::userns::mapping(base);
        for m in b["mounts"].as_array_mut().into_iter().flatten().filter(|m| m["type"] == "bind") {
            // crun clones these mounts on the node, where they are shared: unless made private,
            // what it then mounts inside one (/.kib/init in /.kib) is mounted on the node too,
            // over its own source from the second start on. That source is then an idmapped
            // mount, which the kernel refuses to idmap again (EPERM), for every pod of the node.
            if let Some(o) = m["options"].as_array_mut().filter(|o| !o.iter().any(|o| o == "rshared" || o == "rslave")) {
                o.push(json!("rprivate"));
            }
            if crate::userns::idmappable(Path::new(s(&m["source"]))) {
                m["options"].as_array_mut().map(|o| o.push(json!("idmap")));
                m["uidMappings"] = crate::userns::mapping(base);
                m["gidMappings"] = crate::userns::mapping(base);
            }
        }
    }
    if privileged {
        let all = caps_for(&["CHOWN", "DAC_OVERRIDE", "DAC_READ_SEARCH", "FOWNER", "FSETID", "KILL", "SETGID", "SETUID", "SETPCAP", "LINUX_IMMUTABLE",
            "NET_BIND_SERVICE", "NET_BROADCAST", "NET_ADMIN", "NET_RAW", "IPC_LOCK", "IPC_OWNER", "SYS_MODULE", "SYS_RAWIO", "SYS_CHROOT", "SYS_PTRACE",
            "SYS_PACCT", "SYS_ADMIN", "SYS_BOOT", "SYS_NICE", "SYS_RESOURCE", "SYS_TIME", "SYS_TTY_CONFIG", "MKNOD", "LEASE", "AUDIT_WRITE",
            "AUDIT_CONTROL", "SETFCAP", "MAC_OVERRIDE", "MAC_ADMIN", "SYSLOG", "WAKE_ALARM", "BLOCK_SUSPEND", "AUDIT_READ"]);
        b["process"]["capabilities"] = json!({"bounding": all, "effective": all, "permitted": all});
        b["linux"]["maskedPaths"] = json!([]);
        b["linux"]["readonlyPaths"] = json!([]);
        // The node's devices, as containerd gives a privileged container (WithHostDevices,
        // WithAllDevicesAllowed): /dev/kvm, /dev/fuse, the disks; and /sys writable.
        b["linux"]["devices"] = json!(host_devices(Path::new("/dev")));
        b["linux"]["resources"]["devices"] = json!([{"allow": true, "access": "rwm"}]);
        for m in b["mounts"].as_array_mut().into_iter().flatten() {
            if matches!(m["destination"].as_str(), Some("/sys" | "/sys/fs/cgroup")) {
                if let Some(o) = m["options"].as_array_mut() {
                    o.retain(|o| o != "ro");
                    o.push(json!("rw"));
                }
            }
        }
    }
    b
}

/// The first of the pod's host IDs, when it runs in a user namespace of its own.
fn pod_userns(dir: &Path, pod: &Value) -> Option<u64> {
    (pod["spec"]["hostUsers"] == false).then(|| fs::read_to_string(dir.join("kib/userns")).ok()?.trim().parse().ok()).flatten()
}

/// The device nodes under `dir`, as OCI devices: what containerd's HostDevices lists, without
/// those the runtime makes itself (null, zero, full, random, urandom, tty, ptmx, console).
fn host_devices(dir: &Path) -> Vec<Value> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    let mut out = Vec::new();
    for e in fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = e.path();
        let name = e.file_name().to_string_lossy().into_owned();
        let Ok(md) = fs::symlink_metadata(&path) else { continue };
        let ft = md.file_type();
        if ft.is_dir() {
            if !matches!(name.as_str(), "pts" | "shm" | "fd" | "mqueue" | ".lxc" | ".lxd-mounts" | ".udev") {
                out.extend(host_devices(&path));
            }
            continue;
        }
        if dir == Path::new("/dev") && matches!(name.as_str(), "null" | "zero" | "full" | "random" | "urandom" | "tty" | "ptmx" | "console") {
            continue;
        }
        let kind = if ft.is_char_device() { "c" } else if ft.is_block_device() { "b" } else { continue };
        let rdev = md.rdev();
        out.push(json!({"path": path.to_string_lossy(), "type": kind, "major": libc::major(rdev), "minor": libc::minor(rdev),
            "fileMode": md.mode() & 0o7777, "uid": md.uid(), "gid": md.gid()}));
    }
    out
}

/// Waits for the end of `pid`, for at most `within`: whether it is gone. It need not be our child; one is reaped.
pub fn wait_gone_within(pid: u32, within: Option<Duration>) -> bool {
    Followed::new(pid).gone(within)
}

/// Asks a container to stop: SIGTERM to its init, which passes its stop signal on, or that
/// signal itself to a command that is PID 1.
fn ask_stop(sb: &Sandbox, name: &str, pid: u32) {
    let sig = crate::pid1::stop_signal(&sb.dir.join("c").join(name)).unwrap_or(libc::SIGTERM);
    unsafe { libc::kill(pid as i32, sig) };
}

/// Sends the pod's status as the agent knows it.
fn report(rt: &Runtime, sb: &Sandbox) {
    let _one = lock(&sb.reporting);
    // The pod as it is now, not as the caller has it: a container's life goes on with the pod it
    // began with, and its next exit would take back what was said since of a newer generation.
    let pod = sb.pod();
    let pod: &Value = &pod;
    let now = util::now();
    let truth = |b: bool| if b { "True" } else { "False" };
    let prev: HashMap<String, Value> = pod["status"]["conditions"].as_array().into_iter().flatten().map(|c| (s(&c["type"]).to_string(), c.clone())).collect();
    let cond = |t: &str, b: bool| {
        // The transition time stays while the condition does not change.
        let since = prev.get(t).filter(|c| c["status"] == truth(b)).and_then(|c| c["lastTransitionTime"].as_str()).unwrap_or(&now).to_string();
        json!({"type": t, "status": truth(b), "lastProbeTime": null, "lastTransitionTime": since})
    };
    let ip = if pod["spec"]["hostNetwork"] == true { rt.host_ip.clone() } else { sb.ip() };
    let statuses = |list: &[CState], specs: &Value| -> Vec<Value> {
        list.iter().zip(specs.as_array().into_iter().flatten()).map(|(st, c)| {
            // The one it runs, or last ran, from: another the pod has since is not there yet.
            let image = image::ran(st).unwrap_or(s(&c["image"]));
            let mut v = json!({"name": c["name"], "image": image, "imageID": if st.image_id.is_empty() { String::new() } else { st.image_id.clone() },
                "ready": st.ready, "started": st.started, "restartCount": st.restarts, "state": st.state});
            if !st.id.is_empty() {
                v["containerID"] = json!(format!("crun://{}", st.id));
            }
            if !st.stop_signal.is_empty() {
                v["stopSignal"] = json!(st.stop_signal);
            }
            // What it runs with (a resize applied), and what is allocated to it.
            let res = if st.applied.is_object() { st.applied.clone() } else { asked(c) };
            v["resources"] = res.clone();
            if res["requests"].is_object() {
                v["allocatedResources"] = res["requests"].clone();
            }
            // The health of its plugins' devices, as their ListAndWatch last said (KEP-4680).
            if let Some(h) = crate::devices::get().and_then(|m| m.health(&sb.uid, s(&c["name"]))) {
                v["allocatedResourcesStatus"] = h;
            }
            if !st.last.is_null() {
                v["lastState"] = st.last.clone();
            } else {
                v["lastState"] = json!({});
            }
            v
        }).collect()
    };
    let main = lock(&sb.main).clone();
    let init = lock(&sb.init).clone();
    let mut phase = lock(&sb.phase).clone();
    // Running only once a container has run: all of them still waiting (an image to pull,
    // a config error) is still Pending, as kubelet reports.
    if phase == "Running" && !main.is_empty() && main.iter().all(|c| c.state["waiting"].is_object() && c.last.is_null() && c.restarts == 0) {
        phase = "Pending".into();
    }
    let initialized = sb.initialized.load(SeqCst) || init.is_empty();
    // Sidecars (init containers that keep running) are part of being ready.
    let sidecars_ready = pod["spec"]["initContainers"].as_array().into_iter().flatten().zip(init.iter())
        .all(|(c, st)| c["restartPolicy"] != "Always" || st.ready);
    let ready = phase == "Running" && initialized && !main.is_empty() && main.iter().all(|c| c.ready) && sidecars_ready;
    // Readiness gates: Ready also waits for the conditions they name to be True.
    let gates_ok = pod["spec"]["readinessGates"].as_array().into_iter().flatten().all(|g| {
        prev.get(s(&g["conditionType"])).map_or(false, |c| c["status"] == "True")
    });
    let mut conditions = vec![cond("PodReadyToStartContainers", true), cond("Initialized", initialized), cond("Ready", ready && gates_ok), cond("ContainersReady", ready), cond("PodScheduled", true)];
    // Why a condition is False, in kubelet's words: the containers it waits for.
    let names = |list: &[CState], specs: &Value, done: &dyn Fn(&CState) -> bool| -> Vec<String> {
        list.iter().zip(specs.as_array().into_iter().flatten()).filter(|(st, _)| !done(st)).map(|(_, c)| s(&c["name"]).to_string()).collect()
    };
    let init_left = names(&init, &pod["spec"]["initContainers"], &|st| st.state["terminated"]["exitCode"] == 0);
    let unready = names(&main, &pod["spec"]["containers"], &|st| st.ready);
    for c in conditions.iter_mut().filter(|c| c["status"] == "False") {
        let (reason, msg) = match s(&c["type"]) {
            "Initialized" if !init_left.is_empty() => ("ContainersNotInitialized", format!("containers with incomplete status: [{}]", init_left.join(" "))),
            "Ready" | "ContainersReady" if !unready.is_empty() => ("ContainersNotReady", format!("containers with unready status: [{}]", unready.join(" "))),
            "Ready" if !gates_ok => ("ReadinessGatesNotReady", "the status of pod readiness gate is not \"True\"".to_string()),
            _ => continue,
        };
        c["reason"] = json!(reason);
        c["message"] = json!(msg);
    }
    // Conditions others set (readiness gates, DisruptionTarget...) stay as they are.
    let ours = ["PodReadyToStartContainers", "Initialized", "Ready", "ContainersReady", "PodScheduled"];
    for (t, c) in &prev {
        if !ours.contains(&t.as_str()) {
            conditions.push(c.clone());
        }
    }
    // The spec generation this status is of, on the status and on the node's own conditions.
    let generation = pod["metadata"]["generation"].clone();
    for c in conditions.iter_mut().filter(|c| ours.contains(&s(&c["type"]))) {
        c["observedGeneration"] = generation.clone();
    }
    let mut status = json!({"phase": phase, "hostIP": rt.host_ip, "hostIPs": [{"ip": rt.host_ip}], "podIP": ip, "podIPs": [{"ip": ip}],
        "startTime": *lock(&sb.started_at), "observedGeneration": generation,
        "conditions": conditions,
        "containerStatuses": statuses(&main, &pod["spec"]["containers"]), "qosClass": pod["status"]["qosClass"]});
    if !init.is_empty() {
        status["initContainerStatuses"] = json!(statuses(&init, &pod["spec"]["initContainers"]));
    }
    // Ephemeral containers, in the order they were started.
    let eph = lock(&sb.eph).clone();
    if !eph.is_empty() {
        let names = lock(&sb.eph_names).clone();
        let specs: Vec<Value> = names.iter().filter_map(|n| pod["spec"]["ephemeralContainers"].as_array()?.iter().find(|c| c["name"] == n.as_str()).cloned()).collect();
        status["ephemeralContainerStatuses"] = json!(statuses(&eph, &json!(specs)));
    }
    if let Some((reason, message)) = lock(&sb.failure).clone() {
        status["reason"] = json!(reason);
        status["message"] = json!(message);
    }
    if phase == "Failed" || phase == "Succeeded" {
        status["conditions"][2]["reason"] = json!("PodCompleted");
        status["conditions"][3]["reason"] = json!("PodCompleted");
    }
    // A static pod's status kept beside it: taken back after a restart of kib, before the API
    // answers (its own control plane, maybe), it carries on ready rather than starting again.
    if is_static(pod) {
        keep_status(&sb.dir, &status);
    }
    sb.reported_ready.store(if status["conditions"][2]["status"] == "True" { 2 } else { 1 }, SeqCst);
    rt.up.status(&sb.key, status);
}

/// A pod read from a manifest of the node's, not from the API.
fn is_static(pod: &Value) -> bool {
    pod["metadata"]["annotations"]["kubernetes.io/config.source"].as_str().is_some_and(|s| s != "api")
}

/// The status last reported, in the pod's directory, written only when it changed.
fn keep_status(dir: &Path, status: &Value) {
    let file = dir.join("kib/status.json");
    let text = status.to_string();
    if fs::read_to_string(&file).ok().as_deref() == Some(text.as_str()) {
        return;
    }
    let tmp = file.with_extension("tmp");
    if let Err(e) = fs::create_dir_all(dir.join("kib")).and_then(|_| fs::write(&tmp, &text)).and_then(|_| fs::rename(&tmp, &file)) {
        debug!("{}: status not kept: {e}", file.display());
    }
}

/// What one container run ended with.
struct Exit {
    code: i64,
    state: Value,
}

/// The ephemeral containers of a pod taken back over: known as they were last reported, so that
/// none is run a second time (a debugging session would be killed for it), and those that run
/// waited for. One that had not run yet is left to start_ephemeral.
fn follow_ephemeral(rt: &Arc<Runtime>, sb: &Arc<Sandbox>, p: &Value) {
    for c in p["spec"]["ephemeralContainers"].as_array().into_iter().flatten() {
        let name = s(&c["name"]);
        let pid = lock(&sb.pids).get(name).copied();
        let told = p["status"]["ephemeralContainerStatuses"].as_array().into_iter().flatten().find(|st| st["name"] == name).cloned().unwrap_or_default();
        let mut st = CState { state: told["state"].clone(), id: s(&told["containerID"]).trim_start_matches("crun://").into(), image_id: s(&told["imageID"]).into(), ..Default::default() };
        if pid.is_none() && st.state["terminated"].is_null() {
            let cdir = sb.dir.join("c").join(name);
            if !(ended_unseen(&st, &cdir) && mounts_under(&cdir)) {
                continue;
            }
            st.state = ended_before(rt, sb, c, &st).state;
        }
        lock(&sb.eph_names).push(name.into());
        let idx = {
            let mut l = lock(&sb.eph);
            l.push(st);
            l.len() - 1
        };
        if pid.is_some() {
            run_ephemeral(rt, sb, p, c, idx, pid);
        }
    }
}

/// Runs an ephemeral container in a thread of its own, or waits for the one that runs (`pid`).
fn run_ephemeral(rt: &Arc<Runtime>, sb: &Arc<Sandbox>, p: &Value, c: &Value, idx: usize, pid: Option<u32>) {
    let (rt, sb, pod, c) = (rt.clone(), sb.clone(), p.clone(), c.clone());
    std::thread::spawn(move || {
        if let Some(exit) = run_container(&rt, &pod, &sb, &c, Kind::Ephemeral, idx, pid) {
            lock(&sb.eph)[idx].state = exit.state;
            report(&rt, &sb);
        }
    });
}

/// Starts the ephemeral containers of `p` not started yet, each in a thread of its own.
fn start_ephemeral(rt: &Arc<Runtime>, sb: &Arc<Sandbox>, p: &Value) {
    for c in p["spec"]["ephemeralContainers"].as_array().into_iter().flatten() {
        let name = s(&c["name"]).to_string();
        let idx = {
            let mut names = lock(&sb.eph_names);
            if names.contains(&name) {
                continue;
            }
            names.push(name);
            let mut st = lock(&sb.eph);
            st.push(CState { state: json!({"waiting": {"reason": "ContainerCreating"}}), ..Default::default() });
            st.len() - 1
        };
        run_ephemeral(rt, sb, p, c, idx, None);
    }
}

/// What a container is to its pod: an init container, one of its containers, or an
/// ephemeral one added later (no probes, never Ready, not restarted).
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Init,
    /// An init container with restartPolicy Always: started in order, then kept running
    /// (restarted, probed) beside the containers, and stopped after them.
    Sidecar,
    Main,
    Ephemeral,
}

/// What a container gets from devices, when the node has device plugins or CDI runtime handlers:
/// the edits of its plugins' Allocate answers (PreStartContainer first, for plugins asking for
/// it), and those of the CDI devices named by these answers or, for a pod of a handler mapped to
/// a CDI kind, by NVIDIA_VISIBLE_DEVICES in its environment (the image's, its own, its plugins').
fn container_devices(sb: &Sandbox, c: &Value, image: &Value, env: &serde_json::Map<String, Value>) -> Result<crate::cdi::Edits, String> {
    let name = s(&c["name"]);
    let mut edits = crate::cdi::Edits::default();
    let mut names = Vec::new();
    if let Some(m) = crate::devices::get() {
        m.pre_start(&sb.uid, name)?;
        let (e, n) = m.edits(&sb.uid, name);
        edits = e;
        names = n;
    }
    if let Some(kind) = fs::read_to_string(sb.dir.join("kib/cdi-kind")).ok().filter(|k| crate::cdi::handler_kind_known(k.trim())) {
        let mut all: Vec<(String, String)> = image["Env"].as_array().into_iter().flatten().filter_map(|x| x.as_str())
            .map(|kv| kv.split_once('=').map_or((kv.to_string(), String::new()), |(k, v)| (k.to_string(), v.to_string()))).collect();
        all.extend(env.iter().map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string())));
        all.extend(edits.env_pairs());
        names.extend(crate::cdi::visible_devices(&all, kind.trim()));
    }
    if !names.is_empty() {
        debug!("pod {}: {name}: CDI devices {names:?}", sb.key);
        edits.extend(crate::cdi::Registry::load(&crate::cdi::dirs()).resolve(&names)?);
    }
    Ok(edits)
}

/// Starts one container of the pod, its postStart hook run, or takes back the one that runs.
/// Its state is kept at `idx` of the list of its kind (`sb.init`, `sb.main` or `sb.eph`).
fn start_container(rt: &Runtime, pod: &Value, sb: &Sandbox, c: &Value, kind: Kind, idx: usize, adopted_pid: Option<u32>) -> Option<Started> {
    let name = s(&c["name"]);
    let image = s(&c["image"]);
    let init = matches!(kind, Kind::Init | Kind::Ephemeral);
    let list = match kind { Kind::Init | Kind::Sidecar => &sb.init, Kind::Main => &sb.main, Kind::Ephemeral => &sb.eph };
    let set = |f: &dyn Fn(&mut CState)| {
        if let Some(st) = lock(list).get_mut(idx) {
            f(st);
        }
        report(rt, sb);
    };
    let dir = &sb.dir;
    let cdir = dir.join("c").join(name);
    let id = cid(&sb.uid, name);
    let ip = sb.ip();
    let waiting = |reason: &str, message: &str| {
        crate::telemetry::error(reason);
        json!({"waiting": {"reason": reason, "message": message}})
    };
    let (pid, new_image_id, stop_signal) = match adopted_pid {
        Some(pid) => {
            debug!("pod {}: {name}: taken back over (pid {pid})", sb.key);
            let given: Value = fs::read(cdir.join("kib/spec")).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default();
            (pid, None, crate::sig::name(crate::sig::stop_signal(&given)))
        }
        None => {
            // Pulling, then how long it took, as kubelet's events say it; nothing to fetch, "already
            // present".
            let quick = image::here(rt, c);
            if !quick {
                event(pod, Some((list_of(kind), name)), false, "Pulling", &format!("Pulling image \"{image}\""));
            }
            let begun = Instant::now();
            let gone = || sb.stop.load(SeqCst);
            let pulled = image::fetch(rt, sb, pod, c, quick, &gone);
            // Stopping: not a pull that failed, whatever the wait for it ended with.
            if gone() {
                debug!("pod {}: {name}: stopping, {image} not waited for any more", sb.key);
                return None;
            }
            let (lower, restore) = match pulled {
                Ok(got) => {
                    lock(&rt.pull_failures).remove(&format!("{}/{name}", sb.uid));
                    got
                }
                Err(e) => {
                    warn!("pod {}: {name}: ErrImagePull: {e}", sb.key);
                    event(pod, Some((list_of(kind), name)), true, "Failed", &format!("Failed to pull image \"{image}\": {e}"));
                    set(&|st| st.state = waiting("ErrImagePull", &e));
                    // As kubelet backs off: 10 s, then twice as long each time, up to 5 min, shown
                    // as ImagePullBackOff meanwhile; not a pull every few seconds.
                    let n = {
                        let mut f = lock(&rt.pull_failures);
                        let n = f.entry(format!("{}/{name}", sb.uid)).or_insert(0);
                        *n += 1;
                        *n
                    };
                    let wait = (10u64 << (n - 1).min(5)).min(300);
                    debug!("pod {}: {name}: next pull in {wait}s", sb.key);
                    event(pod, Some((list_of(kind), name)), false, "BackOff", &format!("Back-off pulling image \"{image}\""));
                    set(&|st| st.state = waiting("ImagePullBackOff", &format!("Back-off pulling image \"{image}\": {e}")));
                    if !image::nap(sb, kind, idx, image, wait) {
                        lock(&rt.pull_failures).remove(&format!("{}/{name}", sb.uid));
                    }
                    return None;
                }
            };
            if quick {
                debug!("pod {}: {name}: image {image} already here", sb.key);
            } else {
                info!("pod {}: {name}: pulled {image} in {:.1}s", sb.key, begun.elapsed().as_secs_f64());
            }
            let said = if quick {
                format!("Container image \"{image}\" already present on machine")
            } else {
                format!("Successfully pulled image \"{image}\" in {:.3}s", begun.elapsed().as_secs_f64())
            };
            event(pod, Some((list_of(kind), name)), false, "Pulled", &said);
            let image_id = fs::read_to_string(lower.with_extension("digest")).ok().map(|d| format!("{image}@{}", d.trim())).unwrap_or_default();
            // What an earlier run left: nothing when there was none, whose config.json comes before
            // anything is mounted or run.
            if cdir.join("config.json").exists() {
                rt.remove_container(&cdir, &id);
                image::unmark(&cdir);
            }
            let env = match rt.environment(pod, c, &ip) {
                Ok(e) => e,
                Err(e) => {
                    { event(pod, Some((list_of(kind), name)), true, "Failed", &format!("Error: {e}")); set(&|st| st.state = waiting("CreateContainerConfigError", &e)); }
                    return None;
                }
            };
            // subPathExpr: the container's variables in the path, which must stay relative and inside.
            let mut c_run = c.clone();
            let mut bad_path = None;
            for m in obj::items_mut(&mut c_run, "volumeMounts") {
                if let Some(expr) = m["subPathExpr"].as_str().filter(|e| !e.is_empty()).map(String::from) {
                    let path = expand_vars(&expr, &env);
                    if path.starts_with('/') || path.split('/').any(|p| p == "..") || path.contains('`') {
                        bad_path = Some(format!("failed to prepare subPath for volumeMount \"{}\" of container \"{}\": subPath {path:?} must be a relative path without '..'", s(&m["name"]), s(&c["name"])));
                        break;
                    }
                    m["subPath"] = json!(path);
                }
                // A subPath stays inside its volume: relative, without '..', and through no link out.
                let vname = s(&m["name"]).to_string();
                if let (Some(sub), Some(v)) = (m["subPath"].as_str().filter(|p| !p.is_empty()), pod["spec"]["volumes"].as_array().and_then(|vs| vs.iter().find(|v| v["name"] == vname.as_str()))) {
                    if let Some(why) = subpath_problem(&volume_source(&sb.dir, pod, v), sub) {
                        bad_path = Some(format!("failed to prepare subPath for volumeMount \"{vname}\" of container \"{}\": {why}", s(&c["name"])));
                        break;
                    }
                }
            }
            if let Some(e) = bad_path {
                { event(pod, Some((list_of(kind), name)), true, "Failed", &format!("Error: {e}")); set(&|st| st.state = waiting("CreateContainerConfigError", &e)); }
                return None;
            }
            let c = &c_run;
            let env: serde_json::Map<String, Value> = env.into_iter().map(|(k, v)| (k, Value::String(v))).collect();
            let image_config: Value = fs::read(lower.with_extension("json")).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or(Value::Null);
            if let Some(e) = root_refused(pod, c, s(&image_config["User"])) {
                warn!("pod {}: {name}: {e}", sb.key);
                event(pod, Some((list_of(kind), name)), true, "Failed", &format!("Error: {e}"));
                set(&|st| st.state = waiting("CreateContainerConfigError", &e));
                return None;
            }
            // Its devices: what its device plugins' Allocate gave, and the CDI devices they or its
            // runtime handler name; their environment over the container's own, as containerd has it.
            let devices = match container_devices(sb, c, &image_config, &env) {
                Ok(d) => d,
                Err(e) => {
                    warn!("pod {}: {name}: devices: {e}", sb.key);
                    event(pod, Some((list_of(kind), name)), true, "Failed", &format!("Error: {e}"));
                    set(&|st| st.state = waiting("CreateContainerError", &e));
                    return None;
                }
            };
            let mut env = env;
            for (k, v) in devices.env_pairs() {
                env.insert(k, Value::String(v));
            }
            let sc = |k: &str| c["securityContext"][k].as_u64().or(pod["spec"]["securityContext"][k].as_u64());
            let groups: Vec<u64> = pod["spec"]["securityContext"]["supplementalGroups"].as_array().into_iter().flatten().filter_map(Value::as_u64)
                .chain(pod["spec"]["securityContext"]["fsGroup"].as_u64()).collect();
            let mut spec = json!({"ip": ip, "command": c["command"], "args": c["args"], "image": image_config, "workingDir": c["workingDir"],
                "uid": sc("runAsUser"), "gid": sc("runAsGroup"), "groups": groups, "tty": c["tty"].as_bool() == Some(true),
                "stopSignal": c["lifecycle"]["stopSignal"]});
            // Put in, not copied: every Service of the namespace has its part in it.
            spec["env"] = Value::Object(env);
            // Whether the command is PID 1, not kib's init; restored, as it was checkpointed.
            let tty = c["tty"].as_bool() == Some(true);
            let (wanted, wrong) = crate::pid1::wanted(pod, name, &spec, &lower);
            if let Some(e) = wrong {
                warn!("pod {}: {name}: {e}", sb.key);
                event(pod, Some((list_of(kind), name)), true, "InvalidAnnotation", &e);
            }
            let pid1 = restore.as_ref().map_or(wanted, |from| crate::pid1::marked(&from.join("spec.dump")));
            spec["pid1"] = json!(pid1);
            let mut alone = None;
            let files = (|| -> std::io::Result<()> {
                // A fresh writable layer for every run.
                let _ = fs::remove_dir_all(cdir.join("upper"));
                let _ = fs::remove_dir_all(cdir.join("work"));
                for d in ["kib", "upper", "work", "rootfs"] {
                    fs::create_dir_all(cdir.join(d))?;
                }
                let _ = fs::remove_file(cdir.join("kib/exit"));
                make_logdir(&cdir, &pod, name);
                let logs = logdir(&cdir);
                if logs.join("console.log").exists() {
                    let _ = fs::rename(logs.join("console.log"), logs.join("previous.log"));
                }
                fs::write(cdir.join("termination-log"), "")?;
                let _ = fs::set_permissions(cdir.join("termination-log"), fs::Permissions::from_mode(0o666));
                write_fresh(&cdir.join("kib/spec"), spec.to_string().as_bytes())?;
                // The init may run as the pod's user: it writes its exit code here.
                let _ = fs::set_permissions(cdir.join("kib"), fs::Permissions::from_mode(0o777));
                // The process's environment as the container has it (the image's, then its
                // own): what `exec` (probes, hooks, kubectl exec) inherits from the runtime.
                if pod["spec"]["shareProcessNamespace"] == true && pod["spec"]["hostPID"] != true {
                    ensure_pidns(dir).map_err(std::io::Error::other)?;
                }
                // Direct start through the small `hold` binary whenever the runtime already sets
                // user, cwd and environment (all non-TTY containers whose USER and cwd are resolved).
                let wd_raw = c["workingDir"].as_str().or(image_config["WorkingDir"].as_str()).unwrap_or("");
                let img_user_str = image_config["User"].as_str().unwrap_or("");
                let img_ids = (c["securityContext"]["runAsUser"].is_null() && pod["spec"]["securityContext"]["runAsUser"].is_null())
                    .then(|| image_user(&lower, img_user_str)).flatten();
                let user_resolved = !c["securityContext"]["runAsUser"].is_null() || !pod["spec"]["securityContext"]["runAsUser"].is_null()
                    || img_user_str.is_empty() || img_ids.is_some();
                let old_ckpt = restore.as_ref().is_some_and(|from| fs::read_to_string(from.join("spec.dump")).unwrap_or_default().contains("\"/.kib/hold\""));
                let direct = !tty && (wd_raw.is_empty() || wd_raw.starts_with('/')) && user_resolved && !old_ckpt && HOLD_AT.get().is_some();
                let mut b = bundle_with(dir, pod, c, sb.octet, direct);
                if let Some(at) = podlevel::make(Path::new(CGROUP_ROOT), pod, &sb.uid, || version(&rt.runtime)).map_err(std::io::Error::other)? {
                    b["linux"]["cgroupsPath"] = json!(format!("{at}/{id}"));
                }
                // Up to 0.5.57 what was mounted inside a bind mount of a pod in a user namespace
                // stayed mounted on the node: kib's init in the container's directory, a subPath
                // over itself. Undone, or a pod that ran through the upgrade could not restart.
                if pod_userns(dir, pod).is_some() {
                    let init = cdir.join("kib/init");
                    let at: Vec<&str> = b["mounts"].as_array().into_iter().flatten().map(|m| s(&m["source"])).filter(|p| Path::new(p).starts_with(dir))
                        .chain(init.to_str()).collect();
                    for m in idmapped_at(&at, &fs::read_to_string("/proc/self/mountinfo").unwrap_or_default()) {
                        umount(Path::new(&m));
                    }
                }
                // No runAsUser: the image's USER, set by the runtime too (before it drops the
                // capabilities, which the init would need to change user itself: drop [ALL]).
                if let Some((uid, gid)) = img_ids {
                    let groups: Vec<u64> = pod["spec"]["securityContext"]["supplementalGroups"].as_array().into_iter().flatten().filter_map(Value::as_u64)
                        .chain(pod["spec"]["securityContext"]["fsGroup"].as_u64()).collect();
                    let gid = c["securityContext"]["runAsGroup"].as_u64().or(pod["spec"]["securityContext"]["runAsGroup"].as_u64()).unwrap_or(gid as u64);
                    b["process"]["user"] = json!({"uid": uid, "gid": gid, "additionalGids": groups});
                }
                // A container run as a user: the capabilities it was given survive kib's init in
                // between (its exec, as a user, would drop them; and with no_new_privs a binary's
                // own capabilities could not raise them back): inheritable and ambient too. The
                // init's alone: it takes them out of both before the command (crate::init), and
                // so does what is run in the container later (exec_process).
                if b["process"]["user"]["uid"].as_u64().unwrap_or(0) != 0 {
                    let caps = b["process"]["capabilities"]["bounding"].clone();
                    b["process"]["capabilities"]["inheritable"] = caps.clone();
                    b["process"]["capabilities"]["ambient"] = caps;
                }
                // Seccomp, for the capabilities it ends up with (containerd's default profile allows
                // mount with CAP_SYS_ADMIN, chroot with CAP_SYS_CHROOT...).
                let caps: Vec<String> = b["process"]["capabilities"]["bounding"].as_array().into_iter().flatten().filter_map(|c| c.as_str()).map(String::from).collect();
                if let Some(p) = crate::seccomp::profile(pod, c, &caps, &crate::seccomp::root()).map_err(std::io::Error::other)? {
                    b["linux"]["seccomp"] = p;
                }
                let mut full: Vec<String> = vec![
                    "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin".into(),
                    format!("HOSTNAME={}", kernel_hostname(pod).unwrap_or_else(|_| hostname(pod))),
                ];
                if tty {
                    full.push("TERM=xterm".into());
                }
                let mut put = |kv: String| {
                    let k = kv.split('=').next().unwrap_or("").to_string();
                    full.retain(|x| x.split('=').next() != Some(k.as_str()));
                    full.push(kv);
                };
                for kv in image_config["Env"].as_array().into_iter().flatten().filter_map(|x| x.as_str()) {
                    put(kv.to_string());
                }
                // Its own over those, all at once: every Service of the namespace has seven or more.
                full.retain(|kv| spec["env"].get(kv.split('=').next().unwrap_or("")).is_none());
                full.extend(spec["env"].as_object().into_iter().flatten().map(|(k, v)| format!("{k}={}", v.as_str().unwrap_or(""))));
                // HOME, as the runtimes under kubelet set it when nothing did: the user's home in
                // the image's /etc/passwd, else / (Argo CD's tools stop without one).
                if !full.iter().any(|kv| kv.starts_with("HOME=")) {
                    let uid = b["process"]["user"]["uid"].as_u64().unwrap_or(0).to_string();
                    let home = fs::read_to_string(lower.join("etc/passwd")).unwrap_or_default().lines()
                        .map(|l| l.split(':').collect::<Vec<_>>()).find(|f| f.len() > 5 && f[2] == uid).map(|f| f[5].to_string())
                        .filter(|h| !h.is_empty()).unwrap_or_else(|| "/".into());
                    full.push(format!("HOME={home}"));
                }
                b["process"]["env"] = Value::Array(full.into_iter().map(Value::String).collect());
                // The runtime enters the working directory, as root before it sets the user (as
                // runc does): one the user may not enter itself still works. It makes one
                // the image lacks, after the volumes are mounted.
                let wd = if wd_raw.starts_with('/') { wd_raw } else { "/" };
                b["process"]["cwd"] = json!(wd);
                if direct {
                    let argv = crate::init::argv(&spec);
                    let stop = if pid1 { 0 } else { crate::sig::stop_signal(&spec) };
                    let mut args = vec![
                        "/.kib/init".to_string(),
                        "-r".to_string(),
                        stop.to_string(),
                        crate::init::passed_on().to_string(),
                        crate::init::park_signal().to_string(),
                        "/.kib/exit".to_string(),
                    ];
                    if argv.is_empty() {
                        args.push("/bin/sh".into());
                    } else {
                        args.extend(argv);
                    }
                    b["process"]["args"] = json!(args);
                }
                crate::cdi::apply(&devices, &mut b).map_err(std::io::Error::other)?;
                if pid1 {
                    crate::pid1::mark(&mut b, tty);
                }
                fs::write(cdir.join("config.json"), b.to_string())?;
                if let Some(from) = &restore {
                    crate::checkpoint::apply_diff(from, &cdir.join("upper"))?;
                    // CRIU mounts on the mount points it finds, not making them as the runtime's
                    // run does: /.kib/init's (and /.kib/hold's for checkpoints made before direct start).
                    fs::write(cdir.join("kib/init"), "")?;
                    if !direct {
                        fs::write(cdir.join("kib/hold"), "")?;
                    }
                    // A terminal's init held the FIFO of its sizes, which CRIU opens again by its path.
                    if c["tty"].as_bool() == Some(true) {
                        let fifo = std::ffi::CString::new(cdir.join("kib/resize").as_os_str().as_encoded_bytes()).map_err(std::io::Error::other)?;
                        if unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) } != 0 {
                            return Err(std::io::Error::last_os_error());
                        }
                        let (uid, gid) = (b["process"]["user"]["uid"].as_u64().unwrap_or(0) as u32, b["process"]["user"]["gid"].as_u64().unwrap_or(0) as u32);
                        std::os::unix::fs::chown(cdir.join("kib/resize"), Some(uid), Some(gid))?;
                    }
                }
                // A pod in a user namespace: the image, shared by every pod, is seen through an
                // idmapped mount (its root's files the pod's root's); the overlay keeps its own
                // hold on it, so that mount goes once the overlay is made. The writable layer is
                // the pod's root's on disk. crun takes no idmapped root itself (only bind mounts).
                let mut layer = lower.clone();
                if let Some(base) = pod_userns(dir, pod) {
                    let at = cdir.join("lower");
                    umount(&at);
                    fs::create_dir_all(&at)?;
                    crate::userns::idmapped(&lower, &at, &dir.join("kib/userns-ns")).map_err(std::io::Error::other)?;
                    own_as(&cdir.join("upper"), Some(base as u32), Some(base as u32));
                    layer = at;
                }
                // Where the runtime mounts what the image has no place for: a layer under it.
                let below = if layer == lower { points::layer(&rt.dir, &lower, &b["mounts"]) } else { None };
                let below = below.map_or_else(String::new, |p| format!(":{}", p.display()));
                let opts = format!("lowerdir={}{below},upperdir={},workdir={}", layer.display(), cdir.join("upper").display(), cdir.join("work").display());
                // The roots it is on, for the image GC: a tag may move meanwhile, before the mount
                // or after, and both are then kept.
                let roots = || std::iter::once(lower.clone()).chain(image_volumes(dir, pod, c)).filter_map(|r| oci::root_id(&r)).map(|i| format!("{i}\n")).collect::<String>();
                let before = roots();
                fs::write(cdir.join(IMAGE_ROOTS), &before)?;
                let made = mount("overlay", &cdir.join("rootfs"), "overlay", &opts);
                let after = roots();
                if after != before {
                    fs::write(cdir.join(IMAGE_ROOTS), before + &after)?;
                }
                if layer != lower {
                    umount(&layer);
                }
                made.map_err(|e| std::io::Error::other(format!("{e}; the state directory must not sit on an overlayfs itself")))?;
                if restore.is_none() && !pid1 && layer == lower {
                    alone = view::mounts(dir, &rt.dir.join("bin"), &b);
                }
                Ok(())
            })();
            if let Err(e) = files {
                warn!("pod {}: {name}: CreateContainerError: {e}", sb.key);
                event(pod, Some((list_of(kind), name)), true, "Failed", &format!("Error: {e}"));
                set(&|st| st.state = waiting("CreateContainerError", &e.to_string()));
                return None;
            }
            // Detached: the container keeps running when kib stops; its output goes straight to the log file.
            let log = fs::OpenOptions::new().create(true).append(true).open(logdir(&cdir).join("console.log"));
            let Some((out, err)) = log.and_then(|f| Ok((f.try_clone()?, f))).ok() else {
                set(&|st| st.state = waiting("CreateContainerError", "cannot open the log file"));
                return None;
            };
            let stdin = match c["stdin"].as_bool() == Some(true) {
                true => match container_stdin(&cdir) {
                    Ok(f) => Stdio::from(f),
                    Err(e) => {
                        set(&|st| st.state = waiting("CreateContainerError", &format!("stdin: {e}")));
                        return None;
                    }
                },
                false => Stdio::null(),
            };
            let console = (pid1 && tty).then(console_socket);
            let mut run = match pid1 {
                false => Command::new(&rt.runtime),
                true => {
                    let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("/proc/self/exe"));
                    let hold = HOLD_AT.get().cloned().unwrap_or_default();
                    crate::pid1::held(&exe, &cdir, crate::sig::stop_signal(&spec), &hold, console.as_deref(), &rt.runtime)
                }
            };
            run.arg(format!("--log=file:{}", cdir.join("runtime.log").display()));
            match &restore {
                None => drop(run.args(["run", "-d"])),
                Some(from) => {
                    let _ = fs::create_dir_all(cdir.join("restore"));
                    run.args(["restore", "-d", "--tcp-established", "--image-path"]).arg(from.join("checkpoint")).arg("--work-path").arg(cdir.join("restore"));
                }
            }
            if let Some(socket) = &console {
                run.arg("--console-socket").arg(socket);
            }
            run.arg("--pid-file").arg(cdir.join("pid")).arg("--bundle").arg(&cdir).arg(&id).stdin(stdin).stdout(out).stderr(err);
            let started = match alone.and_then(|mounts| view::run(mounts, &mut run)) {
                Some(Ok(st)) if st.success() => Ok(st),
                Some(_) => {
                    rt.runtime_delete(&id);
                    let again = run.status();
                    if again.as_ref().is_ok_and(|st| st.success()) {
                        view::give_up();
                    }
                    again
                }
                None => run.status(),
            };
            sb.others_start();
            reap_the_runtimes();
            let pid = fs::read_to_string(cdir.join("pid")).ok().and_then(|p| p.trim().parse::<u32>().ok());
            match (started, pid) {
                (Ok(st), Some(pid)) if st.success() => {
                    if !RECORDS_SEEN.load(SeqCst) && record_of(&rt.runtime, &id).is_some_and(|r| r.is_dir()) {
                        RECORDS_SEEN.store(true, SeqCst);
                    }
                    let root = Path::new(CGROUP_ROOT);
                    if !CGROUPS_SEEN.load(SeqCst) && root.join("cgroup.controllers").exists() && cgroup_places(root, &id).iter().any(|p| p.is_dir()) {
                        CGROUPS_SEEN.store(true, SeqCst);
                    }
                    info!("pod {}: {name}: {} (pid {pid}{})", sb.key, if restore.is_some() { "restored from its checkpoint" } else { "started" },
                        if pid1 { ", its command as PID 1" } else { "" });
                    // Its init was checkpointed holding no log: given this one.
                    if restore.is_some() && !pid1 {
                        if let Err(e) = crate::checkpoint::unpark(&cdir, pid, &logdir(&cdir).join("console.log")) {
                            warn!("pod {}: {name}: the restored init did not take its log: {e}", sb.key);
                        }
                    }
                    // The pod's last container started for the first time: the pod has started.
                    if kind == Kind::Main && lock(list).get(idx).is_some_and(|st| st.restarts == 0) {
                        let all = pod["spec"]["containers"].as_array().map_or(0, |c| c.len());
                        if sb.mains_started.fetch_add(1, SeqCst) + 1 == all {
                            crate::telemetry::pod_started(sb.begun.elapsed());
                        }
                    }
                    event(pod, Some((list_of(kind), name)), false, "Created", &format!("Created container: {name}"));
                    event(pod, Some((list_of(kind), name)), false, "Started", &format!("Started container {name}"));
                    (pid, Some(image_id), crate::sig::name(crate::sig::stop_signal(&spec)))
                }
                (Ok(_), _) => {
                    let why = fs::read_to_string(cdir.join("runtime.log")).unwrap_or_default();
                    let mut why = why.lines().last().unwrap_or("the runtime failed").to_string();
                    if restore.is_some() {
                        let criu = crate::checkpoint::criu_errors(&cdir.join("restore/restore.log"));
                        if !criu.is_empty() {
                            why = format!("{why}: {criu}");
                        }
                    }
                    warn!("pod {}: {name}: the runtime could not run it: {why}", sb.key);
                    rt.remove_container(&cdir, &id);
                    event(pod, Some((list_of(kind), name)), true, "Failed", &format!("Error: {why}"));
                    set(&|st| st.state = waiting("RunContainerError", &why));
                    return None;
                }
                (Err(e), _) => {
                    error!("pod {}: {name}: cannot run {}: {e}", sb.key, rt.runtime);
                    set(&|st| st.state = waiting("RunContainerError", &format!("cannot run {}: {e}", rt.runtime)));
                    return None;
                }
            }
        }
    };
    lock(&sb.pids).insert(name.to_string(), pid);
    // Started while the pod was told to stop. One taken back over was known then: it is being stopped
    // as it should be.
    if adopted_pid.is_none() && sb.stop.load(SeqCst) {
        unsafe { libc::kill(pid as i32, libc::SIGKILL) };
    }
    let started_at = if adopted_pid.is_some() {
        lock(list).get(idx).and_then(|st| st.state["running"]["startedAt"].as_str().map(String::from)).unwrap_or_else(util::now)
    } else {
        util::now()
    };
    let running = json!({"running": {"startedAt": started_at}});
    let has_ready = !init && !c["readinessProbe"].is_null();
    let has_startup = !init && !c["startupProbe"].is_null();
    {
        let running = running.clone();
        let applied = asked(c);
        let adopted = adopted_pid.is_some();
        set(&move |st| {
            if let Some(img) = &new_image_id {
                st.image_id = img.clone();
            }
            st.state = running.clone();
            st.id = id.clone();
            st.applied = applied.clone();
            st.stop_signal = stop_signal.clone();
            // Taken back over: ready and started as the probes last found it.
            if !adopted {
                st.ready = !has_ready && !has_startup && !init;
                st.started = !has_startup;
            }
        });
    }
    // Another image since this one was fetched: to be looked at, though its pod was.
    let current = sb.pod();
    if image::changed(sb, &current) {
        sb.settled.store(0, SeqCst);
    }
    if adopted_pid.is_none() && c["lifecycle"]["postStart"].is_object() && !hook(rt, sb, c, &c["lifecycle"]["postStart"], Duration::from_secs(30)) {
        // A failed postStart hook kills the container, which then restarts per the policy.
        event(pod, Some((list_of(kind), name)), true, "FailedPostStartHook", &format!("PostStartHook failed for container {name}"));
        killing(sb, pod, list_of(kind), name, &format!("Container {name} failed its postStart hook, will be restarted"));
        unsafe { libc::kill(pid as i32, libc::SIGKILL) };
    }
    // The probes' initial delays count from the container's start, as kubelet's: one taken back over
    // by a new kib is probed at once, not after its delay again.
    let since = match adopted_pid {
        Some(_) => Duration::from_secs((util::epoch(&util::now()) - util::epoch(&started_at)).max(0) as u64),
        None => Duration::ZERO,
    };
    let prober = (matches!(kind, Kind::Main | Kind::Sidecar) && has_probes(c)).then(|| Prober::new(sb, c, idx, kind == Kind::Sidecar, ip, since));
    Some(Started { its: Followed::new(pid), at: started_at, prober, fresh: Some(Instant::now()) })
}

/// A container that runs.
struct Started {
    its: Followed,
    at: String,
    prober: Option<Prober>,
    /// Since when it runs, until what is above is copied: once the threads that started the pods
    /// are gone, by one of the few left, beside the others'. Else each small piece keeps a page
    /// of the thread it was made by, for as long as the container runs (`Runtime::gather`).
    fresh: Option<Instant>,
}

/// Longer than the threads of a busier moment stay (crate::waits).
const CALM: Duration = Duration::from_secs(20);

impl Started {
    /// Looks at its probes, if any and unless its pod stops: how long until the next look.
    fn look(&mut self, rt: &Runtime, sb: &Sandbox) -> Option<Duration> {
        let pid = self.its.pid;
        self.prober.as_mut().filter(|_| !sb.stop.load(SeqCst)).map(|p| p.look(rt, sb, pid))
    }

    /// Follows it to its end.
    fn follow(&mut self, rt: &Runtime, sb: &Sandbox) {
        while !{
            let next = self.look(rt, sb);
            if next.is_none_or(|n| n >= Duration::from_secs(5)) {
                crate::heap::rest();
            }
            self.its.gone(next)
        } {}
    }

    /// What it ended with, once it is gone.
    fn over(&self, rt: &Runtime, sb: &Sandbox, c: &Value) -> Exit {
        lock(&sb.pids).remove(s(&c["name"]));
        ended(rt, sb, c, &self.at, &util::now())
    }
}

/// A container started and followed to its end, its probes looked at meanwhile.
fn run_container(rt: &Runtime, pod: &Value, sb: &Sandbox, c: &Value, kind: Kind, idx: usize, adopted_pid: Option<u32>) -> Option<Exit> {
    let mut it = start_container(rt, pod, sb, c, kind, idx, adopted_pid)?;
    it.follow(rt, sb);
    Some(it.over(rt, sb, c))
}

/// How a container that ended while kib was down did, for one `ended_unseen`: finished when its
/// init wrote its exit code, else now at the latest.
fn ended_before(rt: &Runtime, sb: &Sandbox, c: &Value, st: &CState) -> Exit {
    let now = util::unix();
    let wrote = fs::symlink_metadata(sb.dir.join("c").join(s(&c["name"])).join("kib/exit")).and_then(|m| m.modified()).ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok()).map_or(now, |d| (d.as_secs() as i64).min(now));
    let started = st.state["running"]["startedAt"].as_str();
    // The container can write there: never before its start.
    let finished = util::stamp(started.map_or(wrote, |t| wrote.max(util::epoch(t))));
    ended(rt, sb, c, started.unwrap_or(&finished), &finished)
}

/// What a container that is gone ended with; what it leaves on the node is cleared away.
fn ended(rt: &Runtime, sb: &Sandbox, c: &Value, started_at: &str, finished_at: &str) -> Exit {
    let name = s(&c["name"]);
    let cdir = sb.dir.join("c").join(name);
    // The init writes the exit code (or the holder of a command that is PID 1, which is waited
    // for); a container killed outright leaves none.
    crate::pid1::finish(&cdir);
    let code = exit_code(&cdir).unwrap_or(137);
    let mut message = read_capped(&cdir.join("termination-log"), 4096).map(|b| String::from_utf8_lossy(&b).into_owned()).unwrap_or_default();
    // Stopped by kib itself: why, unless the container said something of its own.
    let killed_for = lock(&sb.kill_reasons).remove(name);
    if let Some(why) = killed_for.filter(|_| message.is_empty()) {
        message = why;
    }
    if message.is_empty() && code != 0 && c["terminationMessagePolicy"] == "FallbackToLogsOnError" {
        let log = String::from_utf8_lossy(&util::log_text(&fs::read(logdir(&cdir).join("console.log")).unwrap_or_default())).into_owned();
        let lines: Vec<&str> = log.lines().collect();
        let tail = lines[lines.len().saturating_sub(80)..].join("\n");
        // The last 2048 bytes, cut at a character's start.
        let mut cut = tail.len().saturating_sub(2048);
        while !tail.is_char_boundary(cut) {
            cut += 1;
        }
        message = tail[cut..].to_string();
    }
    // Killed by the kernel for its memory limit: its cgroup counted it (read before the runtime
    // removes the cgroup), as containerd reports OOMKilled.
    let oom = oom_kills(&fs::read_to_string(podlevel::path_of(Path::new(CGROUP_ROOT), &sb.uid, &cid(&sb.uid, name)).join("memory.events")).unwrap_or_default()) > 0;
    rt.remove_container(&cdir, &cid(&sb.uid, name));
    let reason = if oom && code != 0 { "OOMKilled" } else if code == 0 { "Completed" } else { "Error" };
    if oom && code != 0 {
        crate::telemetry::count("oom_kills");
        warn!("pod {}: {name}: killed for its memory limit (OOMKilled, exit {code})", sb.key);
    } else {
        info!("pod {}: {name}: exited {code} ({reason})", sb.key);
    }
    let mut terminated = json!({"exitCode": code, "reason": reason, "startedAt": started_at, "finishedAt": finished_at, "containerID": format!("crun://{}", cid(&sb.uid, name))});
    if !message.is_empty() {
        terminated["message"] = json!(message);
    }
    Exit { code, state: json!({"terminated": terminated}) }
}

/// The `oom_kill` count of a cgroup's memory.events.
fn oom_kills(events: &str) -> u64 {
    events.lines().find_map(|l| l.strip_prefix("oom_kill ")).and_then(|n| n.trim().parse().ok()).unwrap_or(0)
}

/// Whether a container has a probe to run: a startup, readiness or liveness one with a check.
fn has_probes(c: &Value) -> bool {
    ["startupProbe", "readinessProbe", "livenessProbe"].iter().any(|p| probe(&c[*p], c).is_some())
}

/// A probe's result, for /metrics/probes.
fn probed(sb: &Sandbox, container: &str, kind: &'static str, ok: bool) {
    if ok {
        trace!("pod {}: {container}: {kind} probe passed", sb.key);
    } else {
        debug!("pod {}: {container}: {kind} probe failed", sb.key);
        crate::telemetry::probe_failed(kind);
    }
    let (ns, pod) = obj::split_key(&sb.key);
    crate::metrics::probed(ns, pod, &sb.uid, container, kind, ok);
}

/// Between two regular looks of a startup or readiness probe that has not passed yet: 10 ms, then
/// half as long again each time, up to a second, for the container's first minute. A server that
/// listens 50 ms after its container started is ready then, not a whole period (10 s) later.
/// These looks only count when they pass: the thresholds, events and metrics are the regular ones'.
#[derive(Clone)]
struct Eager {
    next: Option<Duration>,
    step: Duration,
}

impl Eager {
    /// Not for a check run inside the container (exec costs a process each time), nor one that
    /// must pass several times, nor a container taken back over.
    fn new(p: Option<&Probe>, since: Duration) -> Eager {
        let fits = since.is_zero() && p.is_some_and(|p| p.successes == 1 && !matches!(p.check, Check::Exec(..)));
        Eager { next: fits.then_some(Duration::ZERO), step: Duration::from_millis(10) }
    }

    /// The regular look failed, or a quick one did: when the next quick one is.
    fn missed(&mut self, now: Duration) {
        if self.next.is_some() {
            self.next = (now < Duration::from_secs(60)).then(|| now + self.step);
            self.step = (self.step * 3 / 2).min(Duration::from_secs(1));
        }
    }

    fn due(&self, now: Duration) -> bool {
        self.next.is_some_and(|n| !n.is_zero() && now >= n)
    }

    /// How long the prober may sleep before the next quick look.
    fn wait(&self, now: Duration) -> Option<Duration> {
        self.next.filter(|n| !n.is_zero()).map(|n| n.saturating_sub(now).max(Duration::from_millis(1)))
    }
}

/// The readiness, liveness and startup probes of a container: what they found so far.
#[derive(Clone)]
struct Prober {
    name: String,
    idx: usize,
    sidecar: bool,
    ip: String,
    startup: Option<Probe>,
    readiness: Option<Probe>,
    liveness: Option<Probe>,
    begun: Instant,
    started: bool,
    ready: Option<bool>,
    /// When each is due, in seconds from `begun`.
    next_s: u64,
    next_r: u64,
    next_l: u64,
    fail_s: u64,
    fail_r: u64,
    ok_r: u64,
    fail_l: u64,
    killed: Option<Instant>,
    quick_s: Eager,
    quick_r: Eager,
}

impl Prober {
    /// Of a container that has probes, started `since` ago when it is taken back over.
    fn new(sb: &Sandbox, c: &Value, idx: usize, sidecar: bool, ip: String, since: Duration) -> Prober {
        let (startup, readiness, liveness) = (probe(&c["startupProbe"], c), probe(&c["readinessProbe"], c), probe(&c["livenessProbe"], c));
        let held = lock(if sidecar { &sb.init } else { &sb.main }).get(idx).map(|st| (st.ready, st.started)).unwrap_or_default();
        let delay = |p: &Option<Probe>| p.as_ref().map_or(0, |p| p.delay);
        Prober {
            name: s(&c["name"]).to_string(),
            idx,
            sidecar,
            ip,
            // Counted from the container's start: `since` ago, for one taken back over.
            begun: Instant::now().checked_sub(since).unwrap_or_else(Instant::now),
            started: startup.is_none() || (since > Duration::ZERO && held.1),
            // What the status already says, for one taken back over: a first success changes nothing.
            ready: (since > Duration::ZERO).then_some(held.0),
            next_s: delay(&startup),
            next_r: delay(&readiness),
            next_l: delay(&liveness),
            fail_s: 0,
            fail_r: 0,
            ok_r: 0,
            fail_l: 0,
            killed: None,
            quick_s: Eager::new(startup.as_ref(), since),
            quick_r: Eager::new(readiness.as_ref(), since),
            startup,
            readiness,
            liveness,
        }
    }

    /// Looks at what is due, `pid` being the container's: how long until the next look.
    fn look(&mut self, rt: &Runtime, sb: &Sandbox, pid: u32) -> Duration {
        let name = self.name.as_str();
        let list = if self.sidecar { &sb.init } else { &sb.main };
        let set = |f: &dyn Fn(&mut CState)| {
            if let Some(st) = lock(list).get_mut(self.idx) {
                f(st);
            }
            report(rt, sb);
        };
        let clist = if self.sidecar { "initContainers" } else { "containers" };
        let kill = |probe: &str| {
            let pod = sb.pod();
            killing(sb, &pod, clist, name, &format!("Container {name} failed {probe} probe, will be restarted"));
            ask_stop(sb, name, pid);
        };
        // kubelet's Unhealthy event, here once per run of failures (kubelet sends one per failure,
        // which its recorder folds into a count; kib's events are not folded).
        let unhealthy = |probe: &str| {
            let pod = sb.pod();
            event(&pod, Some((clist, name)), true, "Unhealthy", &format!("{probe} probe failed"));
        };
        let now = self.begun.elapsed();
        let t = now.as_secs();
        if let Some(when) = self.killed {
            if when.elapsed() > Duration::from_secs(sb.grace.load(SeqCst) as u64) {
                unsafe { libc::kill(pid as i32, libc::SIGKILL) };
            }
        } else if !self.started {
            if let Some(p) = &self.startup {
                let regular = t >= self.next_s;
                if regular || self.quick_s.due(now) {
                    let ok = check(rt, sb, name, &self.ip, &p.check, p.timeout);
                    if !ok {
                        self.quick_s.missed(self.begun.elapsed());
                    }
                    if regular {
                        self.next_s = t + p.period;
                    }
                    if regular || ok {
                        probed(sb, name, "Startup", ok);
                    }
                    if ok {
                        self.started = true;
                        set(&|st| st.started = true);
                        if self.readiness.is_none() {
                            set(&|st| st.ready = true);
                        }
                    } else if regular {
                        self.fail_s += 1;
                        if self.fail_s == 1 {
                            unhealthy("Startup");
                        }
                        if self.fail_s >= p.failures && !asks::spare(sb, name, "Startup", self.fail_s, p.failures) {
                            warn!("pod {}: {name}: startup probe failed {} times, killing it", sb.key, self.fail_s);
                            self.killed = Some(Instant::now());
                            kill("startup");
                        }
                    }
                }
            }
        } else {
            if let Some(p) = &self.readiness {
                let regular = t >= self.next_r;
                if regular || self.quick_r.due(now) {
                    let ok = check(rt, sb, name, &self.ip, &p.check, p.timeout);
                    if ok {
                        self.quick_r.next = None; // ready once: the regular looks from now on
                    } else {
                        self.quick_r.missed(self.begun.elapsed());
                    }
                    if regular || ok {
                        self.next_r = t + p.period;
                        probed(sb, name, "Readiness", ok);
                    }
                    if ok {
                        self.ok_r += 1;
                        self.fail_r = 0;
                    } else if regular {
                        self.fail_r += 1;
                        self.ok_r = 0;
                        if self.fail_r == 1 {
                            unhealthy("Readiness");
                        }
                    }
                    let turned = if ok { (self.ok_r >= p.successes).then_some(true) } else { (self.fail_r >= p.failures || self.ready.is_none()).then_some(false) };
                    if let Some(r) = turned.filter(|r| self.ready != Some(*r)) {
                        info!("pod {}: {name}: {}", sb.key, if r { "ready" } else { "not ready" });
                        self.ready = Some(r);
                        set(&|st| st.ready = r);
                    }
                }
            }
            if let Some(p) = &self.liveness {
                if t >= self.next_l {
                    self.next_l = t + p.period;
                    let ok = check(rt, sb, name, &self.ip, &p.check, p.timeout);
                    probed(sb, name, "Liveness", ok);
                    if ok {
                        self.fail_l = 0;
                    } else {
                        self.fail_l += 1;
                        if self.fail_l == 1 {
                            unhealthy("Liveness");
                        }
                        if self.fail_l >= p.failures && !asks::spare(sb, name, "Liveness", self.fail_l, p.failures) {
                            warn!("pod {}: {name}: liveness probe failed {} times, killing it", sb.key, self.fail_l);
                            self.killed = Some(Instant::now());
                            kill("liveness");
                        }
                    }
                }
            }
        }
        // Until the next look, or the container's end.
        let now = self.begun.elapsed();
        let until = |at: u64| Duration::from_secs(at).saturating_sub(now);
        let next = match self.killed {
            // The grace period may be shortened meanwhile.
            Some(when) => Duration::from_secs(sb.grace.load(SeqCst) as u64).saturating_sub(when.elapsed()).clamp(Duration::from_millis(10), Duration::from_millis(500)),
            None if !self.started => until(self.next_s),
            None => [self.readiness.as_ref().map(|_| self.next_r), self.liveness.as_ref().map(|_| self.next_l)].into_iter().flatten().map(until).min().unwrap_or(Duration::from_secs(3600)),
        };
        let quick = if self.started { &self.quick_r } else { &self.quick_s }.wait(now).filter(|_| self.killed.is_none());
        quick.map_or(next, |q| q.min(next))
    }
}

/// Whether a pod's volumes are files kib writes itself (or none): soon made, and waiting on nothing
/// but the API. Claims, NFS, CSI and image volumes may take long, and wait for the network.
fn quick_volumes(pod: &Value) -> bool {
    pod["spec"]["volumes"].as_array().into_iter().flatten()
        .all(|v| ["emptyDir", "configMap", "secret", "projected", "downwardAPI"].iter().any(|k| v[*k].is_object()))
}

/// Where a pod's life is taken up.
enum From {
    Start,
    /// Its containers found by a new kib, running or ended meanwhile.
    Found,
    /// This one of its containers, started at this time and then left to itself, is gone.
    Ended(usize, String),
}

/// One pod's life: its sandbox, its init containers in order, then its containers side by side.
/// Each is left at rest while it runs, and the pod's life goes on once it ended (`From::Ended`).
/// True when the pod is over; else the ends of its other containers are to come.
fn run_pod(rt_arc: &Arc<Runtime>, pod: &Value, sb_arc: &Arc<Sandbox>, from: From) -> bool {
    let (rt, sb): (&Runtime, &Sandbox) = (rt_arc, sb_arc);
    let adopted = matches!(from, From::Found);
    let rested = match from {
        From::Ended(i, at) => Some((i, at)),
        _ => None,
    };
    let follow = |i: usize, back: Option<u32>| {
        let (rt, its) = (rt_arc.clone(), sb_arc.clone());
        sb.sidecars.fetch_add(1, SeqCst);
        std::thread::spawn(move || rt.beside(its, i, if adopted { From::Found } else { From::Start }, back));
    };
    // The containers that were found running (adopt_from).
    let back = if adopted { lock(&sb.pids).clone() } else { HashMap::new() };
    let dir = &sb.dir;
    let policy = policy_of(pod);
    let host = kernel_hostname(pod);
    // Whether anything in the pod's reported status changed since the initial Pending report
    // (CNI assigning an IP, volume retry messages, or init containers completing).
    let mut status_changed = adopted || rt.cni.is_some() || !inits_of(pod).is_empty() || lock(&sb.main).is_empty();
    if !adopted && rested.is_none() {
        // Deleted while it waited for its turn to start.
        if sb.stop.load(SeqCst) {
            rt.teardown(dir, &sb.uid, Some(sb.octet));
            return true;
        }
        // Volumes made while the network plugins work (a Calico ADD is some 200 ms).
        let mut early: Option<Result<(), String>> = None;
        report(rt, sb);
        if Path::new(&format!("/run/netns/kib{}", sb.octet)).exists() {
            rt.teardown(dir, &sb.uid, Some(sb.octet)); // what an earlier pod on this address left
        }
        let made = (|| -> Result<(), String> {
            // Devices by ResourceClaim (dynamic resource allocation): the drivers that prepare them
            // are kubelet's to ask, and kib does not. Not started without what it asked for.
            if pod["spec"]["resourceClaims"].as_array().is_some_and(|l| !l.is_empty()) {
                let e = "Failed to prepare dynamic resources: kib does not prepare ResourceClaims (dynamic resource allocation)";
                event(pod, None, true, "FailedPrepareDynamicResources", e);
                return Err(e.into());
            }
            if let Err(e) = &host {
                let e = format!("Failed to create pod sandbox: {e}");
                event(pod, None, true, "FailedCreatePodSandBox", &e);
                return Err(e);
            }
            // The runtime handler its RuntimeClass names: this node has crun (and answers to runc);
            // a handler the node maps to CDI devices (--runtime-handler) is crun plus them.
            let mut cdi_kind = None;
            if let Some(rc) = pod["spec"]["runtimeClassName"].as_str().filter(|n| !n.is_empty()) {
                // Not known, it is not the default one: a pod for a GPU would start without it.
                let class = rt.look(&format!("/apis/node.k8s.io/v1/runtimeclasses/{}", crate::client::q(rc))).and_then(|c| c.ok_or_else(|| format!("RuntimeClass \"{rc}\" not found")));
                let class = class.map_err(|e| format!("Failed to create pod sandbox: {e}"))?;
                let handler = s(&class["handler"]).to_string();
                cdi_kind = crate::cdi::handler_kind(&handler);
                if !matches!(handler.as_str(), "" | "runc" | "crun") && cdi_kind.is_none() {
                    let e = format!("Failed to create pod sandbox: rpc error: code = Unknown desc = failed to get sandbox runtime: no runtime for \"{handler}\" is configured");
                    event(pod, None, true, "FailedCreatePodSandBox", &e);
                    return Err(e);
                }
            }
            fs::create_dir_all(dir.join("kib")).map_err(|e| e.to_string())?;
            // The CDI kind kept beside the pod: its containers (restarted ones, after a restart of
            // kib too) get the devices without asking the API again.
            match &cdi_kind {
                Some(k) => fs::write(dir.join("kib/cdi-kind"), k).map_err(|e| e.to_string())?,
                None => {
                    let _ = fs::remove_file(dir.join("kib/cdi-kind"));
                }
            }
            fs::write(dir.join("kib/octet"), sb.octet.to_string()).map_err(|e| e.to_string())?;
            if pod["spec"]["hostUsers"] == false {
                let e = user_namespace(pod, sb).map_err(|e| format!("Failed to create pod sandbox: user namespace: {e}"));
                if let Err(e) = &e {
                    event(pod, None, true, "FailedCreatePodSandBox", e);
                }
                e?;
            }
            let net = || -> Result<(), String> {
                if pod["spec"]["hostNetwork"] != true {
                    match &rt.cni {
                        None => {
                            network(sb.octet, &sb.ip(), &rt.net.gateway(), rt.net.mtu)?;
                            // Isolated before anything of it runs, as the policies say.
                            let current = sb.pod();
                            crate::netpol::admit(&current, sb.octet, &sb.ip(), mac_of(sb.octet), !is_static(pod), || sb.stop.load(SeqCst)).map_err(|e| {
                                let e = format!("Failed to create pod sandbox: {e}");
                                if !sb.stop.load(SeqCst) {
                                    event(pod, None, true, "FailedCreatePodSandBox", &e);
                                }
                                e
                            })?;
                        }
                        Some(cni) => {
                            // The cluster's network plugins make it, in a namespace kib names.
                            let ns = format!("kib{}", sb.octet);
                            if !Path::new(&crate::cni::netns_path(&ns)).exists() {
                                ip_batch(None, &[format!("netns add {ns}")])?;
                            }
                            // The loopback up, as the container runtimes under kubelet bring it up: the
                            // plugins make eth0 only, and 127.0.0.1 must answer in the pod (port-forward,
                            // sidecars, a process talking to itself).
                            ip_batch(Some(&ns), &["link set lo up".to_string()])?;
                            let who = crate::cni::PodRef { namespace: s(&pod["metadata"]["namespace"]), name: s(&pod["metadata"]["name"]), uid: &sb.uid };
                            let turn = net_turn(&sb.uid);
                            let _turn = lock(&turn);
                            let (ip, kept) = cni.add(&format!("kib-{}", sb.uid), &crate::cni::netns_path(&ns), &who, &cni_ports(pod))
                                .map_err(|e| {
                                    crate::telemetry::error("CNIFailure");
                                    format!("Failed to create pod sandbox: plugin error: {e}")
                                })?;
                            // The pod named beside what ADD gave: the DEL needs it (Calico finds the
                            // endpoint by it) and the pod may be gone from the API by then.
                            let mut kept = kept;
                            kept["pod"] = json!({"namespace": s(&pod["metadata"]["namespace"]), "name": s(&pod["metadata"]["name"])});
                            fs::write(dir.join("kib/cni.json"), kept.to_string()).map_err(|e| e.to_string())?;
                            *lock(&sb.ip) = ip;
                        }
                    }
                }
                Ok(())
            };
            if rt.cni.is_some() && quick_volumes(pod) {
                std::thread::scope(|scope| {
                    let current = sb.pod();
                    let volumes = scope.spawn(move || rt.volumes(&current, dir, None, &|| sb.stop.load(SeqCst)));
                    let made = net();
                    early = volumes.join().ok();
                    made
                })?;
            } else {
                net()?;
            }
            let ip = sb.ip();
            fs::write(dir.join("kib/ip"), &ip).map_err(|e| e.to_string())?;
            fs::write(dir.join("kib/hosts"), hosts(pod, &ip, util::cluster_domain())).map_err(|e| e.to_string())?;
            fs::write(dir.join("kib/hostname"), format!("{}\n", host.clone()?)).map_err(|e| e.to_string())?;
            fs::write(dir.join("kib/resolv.conf"), resolv(pod, rt.cni.is_none())).map_err(|e| e.to_string())?;
            ensure_ipc(dir, pod)?;
            Ok(())
        })();
        if let Err(e) = made {
            warn!("pod {}: sandbox: {e}", sb.key);
            for st in lock(&sb.main).iter_mut() {
                st.state = json!({"waiting": {"reason": "ContainerCreating", "message": e}});
            }
            report(rt, sb);
            rt.teardown(dir, &sb.uid, Some(sb.octet));
            // 5 s, then twice as long each time, up to 5 min, as kubelet backs off.
            let n = {
                let mut f = lock(&rt.sandbox_failures);
                let n = f.entry(sb.uid.clone()).or_insert(0);
                *n += 1;
                *n
            };
            nap(sb, (5u64 << (n - 1).min(6)).min(300));
            return true;
        }
        lock(&rt.sandbox_failures).remove(&sb.uid);
        info!("pod {}: sandbox ready, address {}", sb.key, sb.ip());
        if !quick_volumes(pod) {
            sb.others_start();
        }
        // Volumes: a missing ConfigMap or Secret keeps the pod waiting, as with kubelet.
        loop {
            // A copy: the volumes may wait on the API (tokens, certificates) and the pod's lock
            // must not be held meanwhile, for reconcile takes it under the boxes lock.
            let current = sb.pod();
            match early.take().unwrap_or_else(|| rt.volumes(&current, dir, None, &|| sb.stop.load(SeqCst))) {
                Ok(()) => break,
                Err(e) => {
                    debug!("pod {}: volumes not ready: {e}", sb.key);
                    status_changed = true;
                    for st in lock(&sb.main).iter_mut() {
                        st.state = json!({"waiting": {"reason": "ContainerCreating", "message": e}});
                    }
                    report(rt, sb);
                    nap(sb, 2);
                    if sb.stop.load(SeqCst) {
                        rt.teardown(dir, &sb.uid, Some(sb.octet));
                        return true;
                    }
                }
            }
        }
    }
    if !sb.initialized.load(SeqCst) {
        // Init containers: each to completion, in order. Of a pod taken back over at them, those
        // done are not run again, and the one that runs is waited for.
        for (i, c) in inits_of(pod).iter().enumerate() {
            let mut running = back.get(s(&c["name"])).copied();
            if c["restartPolicy"] == "Always" {
                // A sidecar: running from now on; the next one waits until it has started.
                follow(i, running);
                while !sb.stop.load(SeqCst) && !(lock(&sb.init)[i].started && lock(&sb.init)[i].state["running"].is_object()) {
                    std::thread::sleep(Duration::from_millis(50));
                }
                if sb.stop.load(SeqCst) {
                    rt.teardown(dir, &sb.uid, Some(sb.octet));
                    return true;
                }
                continue;
            }
            if adopted && lock(&sb.init)[i].state["terminated"]["exitCode"] == 0 {
                continue;
            }
            let mut unseen = (adopted && running.is_none() && init_ended_unseen(sb, i, c)).then(|| {
                let st = lock(&sb.init)[i].clone();
                ended_before(rt, sb, c, &st)
            });
            loop {
                // One that runs is waited for, even in a pod that is stopping already.
                if sb.stop.load(SeqCst) && running.is_none() {
                    rt.teardown(dir, &sb.uid, Some(sb.octet));
                    return true;
                }
                if running.is_none() && unseen.is_none() {
                    lock(&sb.init)[i].state = json!({"running": {"startedAt": util::now()}});
                }
                let c = &image::now(&sb.pod(), Kind::Init, i, c);
                match unseen.take().or_else(|| run_container(rt, pod, sb, c, Kind::Init, i, running.take())) {
                    Some(Exit { code: 0, state }) => {
                        let mut l = lock(&sb.init);
                        l[i].state = state;
                        l[i].ready = true;
                        break;
                    }
                    Some(Exit { state, .. }) => {
                        if sb.stop.load(SeqCst) {
                            rt.teardown(dir, &sb.uid, Some(sb.octet));
                            return true;
                        }
                        let back_off = back_off_of(&sb.init, i, &state);
                        {
                            let mut l = lock(&sb.init);
                            l[i].last = state.clone();
                            l[i].state = state;
                        }
                        if policy == "Never" {
                            *lock(&sb.phase) = "Failed".into();
                            for st in lock(&sb.main).iter_mut() {
                                st.state = json!({"waiting": {"reason": "PodInitializing"}});
                            }
                            report(rt, sb);
                            rt.teardown(dir, &sb.uid, Some(sb.octet));
                            return true;
                        }
                        lock(&sb.init)[i].restarts += 1;
                        crate::telemetry::count("container_restarts");
                        crate::telemetry::error("CrashLoopBackOff");
                        info!("pod {}: {}: init container restarting in {back_off}s", sb.key, s(&c["name"]));
                        lock(&sb.init)[i].state = json!({"waiting": {"reason": "CrashLoopBackOff", "message": format!("back-off {back_off}s restarting failed container={}", s(&c["name"]))}});
                        report(rt, sb);
                        if !image::nap(sb, Kind::Init, i, s(&c["image"]), back_off) {
                            lock(&sb.init)[i].streak = 0;
                        }
                    }
                    None => {
                        report(rt, sb);
                        image::nap(sb, Kind::Init, i, s(&c["image"]), 5);
                    }
                }
            }
        }
        sb.initialized.store(true, SeqCst);
    } else {
        // The sidecars followed again too. Those of a pod whose containers are all over are only
        // to stop: one that ended is not run again.
        let alive = pod["spec"]["containers"].as_array().into_iter().flatten().any(|c| back.contains_key(s(&c["name"])));
        if !alive && over_for_good(sb, pod) {
            sb.sidecars_off.store(true, SeqCst);
        }
        for (i, c) in inits_of(pod).iter().enumerate().filter(|(_, c)| c["restartPolicy"] == "Always") {
            follow(i, back.get(s(&c["name"])).copied());
        }
    }
    if rested.is_none() {
        // What the annotations asked before kib came back, or what the pod was made with (recorded).
        asks::handle(rt, sb);
        *lock(&sb.phase) = "Running".into();
        for st in lock(&sb.main).iter_mut() {
            if st.state["running"].is_null() && st.state["terminated"].is_null() {
                st.state = json!({"waiting": {"reason": "ContainerCreating"}});
            }
        }
        if status_changed {
            report(rt, sb);
        }
    }
    // The containers, each with its own life and restarts.
    let containers = pod["spec"]["containers"].as_array().map_or(&[][..], Vec::as_slice);
    let ran = &AtomicBool::new(false);
    if rested.is_none() {
        let mut watch = lock(&sb.deadline);
        if let Watch::NotYet = *watch {
            *watch = Watch::Unneeded;
        }
        drop(watch);
        watch_deadline(sb_arc);
    }
    let life = |i: usize, c: &Value| -> Option<Started> {
        let mut adopted_pid = back.get(s(&c["name"])).copied();
        // On adoption, a container that is not running any more had already ended: before
        // kib stopped (its state says so), or since (its exit is still to be handled).
        let mut unseen = rested.as_ref().map(|(_, at)| {
            lock(&sb.pids).remove(s(&c["name"]));
            ended(rt, sb, c, at, &util::now())
        });
        if adopted && adopted_pid.is_none() {
            let st = lock(&sb.main)[i].clone();
            if st.state["terminated"]["exitCode"].as_i64().is_some_and(|code| !restarts_after(c, policy, code)) {
                return None;
            }
            if ended_unseen(&st, &sb.dir.join("c").join(s(&c["name"]))) {
                unseen = Some(ended_before(rt, sb, c, &st));
            }
        }
        loop {
            // One that runs is waited for, even in a pod that is stopping already.
            if sb.stop.load(SeqCst) && adopted_pid.is_none() {
                return None;
            }
            // The pod as it is now: its annotations and labels feed the environment and subPathExpr.
            let current = sb.pod();
            // The container as the pod has it now (a resize changes its resources, and its image may change).
            let now_c = image::now(&current, Kind::Main, i, c);
            let image = s(&now_c["image"]);
            let exit = match unseen.take() {
                None => {
                    ran.store(true, SeqCst);
                    match start_container(rt, &current, sb, &now_c, Kind::Main, i, adopted_pid.take()) {
                        None => None,
                        started => return started,
                    }
                }
                seen => seen,
            };
            if sb.stop.load(SeqCst) {
                return None;
            }
            let Some(Exit { code, state }) = exit else {
                report(rt, sb);
                image::nap(sb, Kind::Main, i, image, 5);
                continue;
            };
            let for_resize = std::mem::take(&mut lock(&sb.main)[i].resize_restart);
            let (for_image, other_image) = image::ended(sb, Kind::Main, i, s(&c["name"]));
            let restart = for_resize || for_image || restarts_after(&now_c, policy, code);
            let back_off = if restart && !other_image { back_off_of(&sb.main, i, &state) } else { 0 };
            let restarts = {
                let mut l = lock(&sb.main);
                l[i].ready = false;
                l[i].started = false;
                l[i].state = state.clone();
                if restart {
                    l[i].last = state;
                }
                l[i].restarts
            };
            if !restart {
                settle(rt, sb);
                return None;
            }
            lock(&sb.main)[i].restarts += 1;
            crate::telemetry::count("container_restarts");
            if other_image {
                info!("pod {}: {}: restarting from its new image (restart {})", sb.key, s(&c["name"]), restarts + 1);
                lock(&sb.main)[i].state = json!({"waiting": {"reason": "ContainerCreating"}});
                report(rt, sb);
                continue;
            }
            crate::telemetry::error("CrashLoopBackOff");
            info!("pod {}: {}: restarting in {back_off}s (restart {})", sb.key, s(&c["name"]), restarts + 1);
            event(pod, Some(("containers", s(&c["name"]))), true, "BackOff", "Back-off restarting failed container");
            lock(&sb.main)[i].state = json!({"waiting": {"reason": "CrashLoopBackOff",
                "message": format!("back-off {back_off}s restarting failed container={} pod={}", s(&c["name"]), s(&pod["metadata"]["name"]))}});
            report(rt, sb);
            if !image::nap(sb, Kind::Main, i, image, back_off) {
                lock(&sb.main)[i].streak = 0;
            }
        }
    };
    // Until it is at rest, or over: whether the pod's others were already.
    let life = &|i: usize| match life(i, &containers[i]) {
        Some(started) => {
            rt_arc.rest(sb_arc, Kind::Main, i, started);
            false
        }
        None => sb.over.fetch_add(1, SeqCst) + 1 == containers.len(),
    };
    let over = match &rested {
        Some((i, _)) => life(*i),
        None => std::thread::scope(|scope| {
            // Each started by a thread of its own but the last, by this one: most pods have one container.
            let others: Vec<_> = (1..containers.len()).map(|i| scope.spawn(move || life(i - 1))).collect();
            let last = containers.len().checked_sub(1).is_none_or(life);
            others.into_iter().fold(last, |over, container| over | container.join().unwrap_or_else(|panic| std::panic::resume_unwind(panic)))
        }),
    };
    if !over {
        return false;
    }
    // The containers over, the deadline's watch is told, not left to find out at its next look.
    let watch = std::mem::replace(&mut *lock(&sb.deadline), Watch::Over);
    if let Watch::By(watch) = watch {
        watch.thread().unpark();
        let _ = watch.join();
    }
    let failed = lock(&sb.failure).is_some();
    if failed {
        // Failed by the node: the containers stopped, as terminated.
        *lock(&sb.phase) = "Failed".into();
        for st in lock(&sb.main).iter_mut().filter(|st| st.state["terminated"].is_null()) {
            let started = st.state["running"]["startedAt"].clone();
            st.ready = false;
            st.started = false;
            st.state = json!({"terminated": {"exitCode": 137, "reason": "Error", "startedAt": started, "finishedAt": util::now()}});
        }
        report(rt, sb);
    } else if !sb.stop.load(SeqCst) {
        settle(rt, sb);
    }
    // The containers done, the sidecars go: SIGTERM, then SIGKILL after the grace period.
    let some = || sb.sidecars.load(SeqCst) > 0;
    if some() {
        sb.sidecars_off.store(true, SeqCst);
        let names: Vec<String> = sidecars_of(pod).iter().map(|c| s(&c["name"]).to_string()).collect();
        let pids = |stop: &dyn Fn(&str, u32)| {
            for (n, pid) in lock(&sb.pids).iter() {
                if names.contains(n) {
                    stop(n, *pid);
                }
            }
        };
        pids(&|n, pid| ask_stop(sb, n, pid));
        let until = Instant::now() + Duration::from_secs(sb.grace.load(SeqCst) as u64);
        while some() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(50));
        }
        pids(&|_, pid| {
            unsafe { libc::kill(pid as i32, libc::SIGKILL) };
        });
        while some() {
            std::thread::sleep(Duration::from_millis(50));
        }
        report(rt, sb);
    }
    // Nothing of it ran since kib started: cleared away as the other pods of before are.
    let left = rt.teardown_with(dir, &sb.uid, Some(sb.octet), adopted && !ran.load(SeqCst));
    if sb.stop.load(SeqCst) && !failed {
        drop_logs(&sb.uid);
        // Never through a mount (one the teardown could not even detach): left to the
        // node's sweep, which removes the directory once nothing is mounted under it.
        if left == 0 || !mounts_under(dir) {
            let _ = fs::remove_dir_all(dir);
        }
    } else {
        // Kept so the logs stay readable until the pod is deleted; its emptyDirs are given back
        // now, as kubelet does once a pod is over: nothing reads them any more.
        for entry in fs::read_dir(dir.join("c")).into_iter().flatten().flatten() {
            let _ = fs::remove_dir_all(entry.path().join("upper"));
        }
        for v in pod["spec"]["volumes"].as_array().into_iter().flatten().filter(|v| v["emptyDir"].is_object()) {
            let its = dir.join("vol").join(s(&v["name"]));
            // Neither through a link nor through a mount.
            if fs::symlink_metadata(&its).is_ok_and(|m| m.is_dir()) && !mounts_under(&its) {
                let _ = fs::remove_dir_all(&its);
            }
        }
    }
    true
}

/// The pod's deadline followed by a thread of its own, once its containers run and if it has
/// one: started here, or told that the deadline changed.
fn watch_deadline(sb: &Arc<Sandbox>) {
    let mut watch = lock(&sb.deadline);
    match &*watch {
        Watch::Unneeded if !sb.pod()["spec"]["activeDeadlineSeconds"].is_null() => {
            let its = sb.clone();
            match std::thread::Builder::new().stack_size(256 << 10).spawn(move || deadline(&its)) {
                Ok(t) => *watch = Watch::By(t),
                Err(e) => error!("pod {}: its deadline is not watched: {e}", sb.key),
            }
        }
        Watch::By(t) => t.thread().unpark(),
        _ => {}
    }
}

/// activeDeadlineSeconds, as the pod has it now (it may be shortened): past it, the pod
/// fails (DeadlineExceeded) and its containers are stopped. Until the pod stops or is done.
fn deadline(sb: &Sandbox) {
    loop {
        if sb.stop.load(SeqCst) || matches!(lock(&sb.phase).as_str(), "Succeeded" | "Failed") {
            return;
        }
        let limit = sb.pod()["spec"]["activeDeadlineSeconds"].as_i64();
        let start = util::epoch(&lock(&sb.started_at));
        let mut next = Duration::from_millis(250);
        if let Some(limit) = limit.filter(|_| start > 0) {
            let left = limit - (util::unix() - start);
            // Its last second is looked at closely, the clock being read in whole ones. And that
            // clock may be set, or the machine sleep: it is looked at every ten seconds at least.
            next = next.max(Duration::from_secs((left - 1).clamp(0, 10) as u64));
            if left <= 0 {
                fail_pod(sb, "DeadlineExceeded", "Pod was active on the node longer than the specified deadline",
                    "the pod was active on the node longer than its activeDeadlineSeconds", Duration::from_secs(sb.grace.load(SeqCst) as u64));
                return;
            }
        }
        // Until the next look, another deadline, or the containers' end (both wake us).
        std::thread::park_timeout(next);
    }
}

fn inits_of(pod: &Value) -> Vec<Value> {
    pod["spec"]["initContainers"].as_array().cloned().unwrap_or_default()
}

/// A pod's sidecars: its init containers that keep running beside the others.
fn sidecars_of(pod: &Value) -> Vec<Value> {
    inits_of(pod).into_iter().filter(|c| c["restartPolicy"] == "Always").collect()
}

/// A sidecar's life: run, and run again when it ends (back-off as kubelet's), until the pod
/// stops or its containers are done: none then. It is given back while it runs. In a pod taken back
/// over (`From::Found`), the one that still runs is followed by its pid (`back`); one that ended
/// while kib was down is told first.
fn sidecar(rt: &Runtime, sb: &Sandbox, c: &Value, i: usize, from: From, mut back: Option<u32>) -> Option<Started> {
    let off = || sb.stop.load(SeqCst) || sb.sidecars_off.load(SeqCst);
    let mut unseen = match from {
        From::Ended(_, at) => {
            lock(&sb.pids).remove(s(&c["name"]));
            Some(ended(rt, sb, c, &at, &util::now()))
        }
        From::Found if back.is_none() => {
            let st = lock(&sb.init)[i].clone();
            ended_unseen(&st, &sb.dir.join("c").join(s(&c["name"]))).then(|| ended_before(rt, sb, c, &st))
        }
        _ => None,
    };
    loop {
        if off() && back.is_none() && unseen.is_none() {
            return None;
        }
        let current = sb.pod();
        let c = &image::now(&current, Kind::Sidecar, i, c);
        let image = s(&c["image"]);
        let exit = match unseen.take() {
            None => match start_container(rt, &current, sb, c, Kind::Sidecar, i, back.take()) {
                None => None,
                started => return started,
            },
            seen => seen,
        };
        if off() {
            // Stopped with the pod: its last state is how it ended.
            if let Some(Exit { state, .. }) = exit {
                let mut l = lock(&sb.init);
                l[i].ready = false;
                l[i].started = false;
                l[i].state = state;
            }
            return None;
        }
        let Some(Exit { state, .. }) = exit else {
            report(rt, sb);
            image::nap(sb, Kind::Sidecar, i, image, 5);
            continue;
        };
        let (_, other_image) = image::ended(sb, Kind::Sidecar, i, s(&c["name"]));
        let back_off = if other_image { 0 } else { back_off_of(&sb.init, i, &state) };
        {
            let mut l = lock(&sb.init);
            l[i].ready = false;
            l[i].started = false;
            l[i].last = state.clone();
            l[i].state = state;
            l[i].restarts += 1;
        }
        crate::telemetry::count("container_restarts");
        if other_image {
            info!("pod {}: {}: restarting from its new image", sb.key, s(&c["name"]));
            lock(&sb.init)[i].state = json!({"waiting": {"reason": "ContainerCreating"}});
            report(rt, sb);
            continue;
        }
        crate::telemetry::error("CrashLoopBackOff");
        info!("pod {}: {}: init container restarting in {back_off}s", sb.key, s(&c["name"]));
        lock(&sb.init)[i].state = json!({"waiting": {"reason": "CrashLoopBackOff", "message": format!("back-off {back_off}s restarting failed container={}", s(&c["name"]))}});
        report(rt, sb);
        let mut stays = image::stays(sb, Kind::Sidecar, i, image);
        for _ in 0..back_off * 10 {
            if off() {
                return None;
            }
            if !stays() {
                lock(&sb.init)[i].streak = 0;
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

/// The pod's phase once a container ended for good: Succeeded or Failed when all have.
fn settle(rt: &Runtime, sb: &Sandbox) {
    let main = lock(&sb.main).clone();
    let all_done = main.iter().all(|c| c.state["terminated"].is_object());
    if all_done {
        let ok = main.iter().all(|c| c.state["terminated"]["exitCode"] == 0);
        *lock(&sb.phase) = if ok { "Succeeded" } else { "Failed" }.into();
    }
    report(rt, sb);
}

/// Of the Services what a container's environment is made from. A namespace may have many, read at
/// each container's start: as trees of maps they took ten times the size of their text.
#[derive(serde::Deserialize, Default)]
#[serde(default)]
struct Services<'a> {
    /// None of an API that writes an empty list as null.
    #[serde(borrow)]
    items: Option<Vec<Service<'a>>>,
}

#[derive(serde::Deserialize, Default)]
#[serde(default)]
struct Service<'a> {
    #[serde(borrow)]
    metadata: ServiceMeta<'a>,
    #[serde(borrow)]
    spec: ServiceSpec<'a>,
}

#[derive(serde::Deserialize, Default)]
#[serde(default)]
struct ServiceMeta<'a> {
    #[serde(borrow)]
    name: Cow<'a, str>,
}

#[derive(serde::Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct ServiceSpec<'a> {
    #[serde(borrow, rename = "clusterIP")]
    cluster_ip: Option<Cow<'a, str>>,
    #[serde(borrow)]
    ports: Option<Vec<ServicePort<'a>>>,
}

#[derive(serde::Deserialize, Default)]
#[serde(default)]
struct ServicePort<'a> {
    #[serde(borrow)]
    name: Option<Cow<'a, str>>,
    port: Value,
    #[serde(borrow)]
    protocol: Option<Cow<'a, str>>,
}

/// The docker-link variables of services, as kubelet sets them: FOO_SERVICE_HOST,
/// FOO_SERVICE_PORT(_NAME), FOO_PORT and FOO_PORT_<port>_<PROTO>(_PROTO, _PORT, _ADDR), for
/// the services with a cluster IP.
fn service_env(mut svcs: Vec<Service>) -> Vec<(String, String)> {
    let mut out = Vec::new();
    svcs.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));
    for v in &svcs {
        let ip = v.spec.cluster_ip.as_deref().unwrap_or("");
        if ip.is_empty() || ip == "None" {
            continue;
        }
        let name = v.metadata.name.to_uppercase().replace('-', "_");
        let ports = v.spec.ports.as_deref().unwrap_or(&[]);
        let Some(first) = ports.first() else { continue };
        let url_host = if ip.contains(':') { format!("[{ip}]") } else { ip.to_string() };
        out.push((format!("{name}_SERVICE_HOST"), ip.to_string()));
        out.push((format!("{name}_SERVICE_PORT"), first.port.to_string()));
        for p in ports {
            if let Some(pn) = p.name.as_deref().filter(|n| !n.is_empty()) {
                out.push((format!("{name}_SERVICE_PORT_{}", pn.to_uppercase().replace('-', "_")), p.port.to_string()));
            }
        }
        let proto = |p: &ServicePort| p.protocol.as_deref().unwrap_or("TCP").to_string();
        out.push((format!("{name}_PORT"), format!("{}://{url_host}:{}", proto(first).to_lowercase(), first.port)));
        for p in ports {
            let (pr, port) = (proto(p), p.port.to_string());
            let base = format!("{name}_PORT_{port}_{}", pr.to_uppercase());
            out.push((base.clone(), format!("{}://{url_host}:{port}", pr.to_lowercase())));
            out.push((format!("{base}_PROTO"), pr.to_lowercase()));
            out.push((format!("{base}_PORT"), port));
            out.push((format!("{base}_ADDR"), ip.to_string()));
        }
    }
    out
}

/// `$(VAR)` replaced by VAR's value when it is defined, kept as it is when not; `$$` is `$`.
pub fn expand_vars(text: &str, vars: &[(String, String)]) -> String {
    let b = text.as_bytes();
    let mut out = String::new();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'$' && i + 1 < b.len() {
            if b[i + 1] == b'$' {
                out.push('$');
                i += 2;
                continue;
            }
            if b[i + 1] == b'(' {
                if let Some(end) = text[i + 2..].find(')') {
                    let name = &text[i + 2..i + 2 + end];
                    match vars.iter().rev().find(|(k, _)| k == name) {
                        Some((_, v)) => out.push_str(v),
                        None => out.push_str(&text[i..i + 3 + end]),
                    }
                    i += 3 + end;
                    continue;
                }
            }
        }
        let ch = text[i..].chars().next().unwrap_or(' ');
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// An env value, with `$(VAR)` references left as they are and the downward API filled in.
fn expand(value: &str, from: &Value, pod: &Value, ip: &str, host: &str) -> String {
    if let Some(path) = from["fieldRef"]["fieldPath"].as_str() {
        return match path {
            "status.podIP" => ip.to_string(),
            "status.podIPs" => ip.to_string(),
            "status.hostIP" | "status.hostIPs" => host.to_string(),
            "spec.nodeName" => s(&pod["spec"]["nodeName"]).to_string(),
            "spec.serviceAccountName" => s(&pod["spec"]["serviceAccountName"]).to_string(),
            p => {
                if let Some(l) = p.strip_prefix("metadata.labels['").and_then(|x| x.strip_suffix("']")) {
                    return s(&pod["metadata"]["labels"][l]).to_string();
                }
                if let Some(a) = p.strip_prefix("metadata.annotations['").and_then(|x| x.strip_suffix("']")) {
                    return s(&pod["metadata"]["annotations"][a]).to_string();
                }
                s(obj::field(pod, p)).to_string()
            }
        };
    }
    value.to_string()
}

/// Routes to the pod networks of the other nodes, through their addresses.
pub fn routes(api: Api, me: String) {
    let routes: Mutex<HashMap<String, (String, String)>> = Mutex::new(HashMap::new());
    let apply = |name: &str, v: Option<&Value>| {
        let mut r = lock(&routes);
        let want = v.and_then(|v| {
            let cidr = v["spec"]["podCIDR"].as_str().filter(|c| !c.is_empty())?.to_string();
            let ip = v["status"]["addresses"].as_array()?.iter().find(|a| a["type"] == "InternalIP")?["address"].as_str()?.to_string();
            // Parsed values only in the route command (split on spaces into `ip`'s arguments).
            let (net, len) = cidr.split_once('/')?;
            net.parse::<std::net::Ipv4Addr>().ok()?;
            len.parse::<u8>().ok().filter(|l| *l <= 32)?;
            ip.parse::<std::net::Ipv4Addr>().ok()?;
            Some((cidr, ip))
        });
        if name == me {
            v.into_iter().for_each(crate::volumes::asked);
            return;
        }
        match (r.get(name).cloned(), want) {
            (Some(old), Some(new)) if old == new => {}
            (old, Some((cidr, ip))) => {
                if let Some((oc, _)) = old {
                    if oc != cidr {
                        sh("ip", &format!("route del {oc}"));
                    }
                }
                if !sh("ip", &format!("route replace {cidr} via {ip}")) {
                    error!("node: cannot route {cidr} via {ip}");
                }
                r.insert(name.to_string(), (cidr, ip));
            }
            (Some((oc, _)), None) => {
                sh("ip", &format!("route del {oc}"));
                r.remove(name);
            }
            (None, None) => {}
        }
    };
    crate::node::follow(&api, "/api/v1/nodes", |items| {
        let names: Vec<String> = items.iter().map(|(_, v)| s(&v["metadata"]["name"]).to_string()).collect();
        let stale: Vec<String> = lock(&routes).keys().filter(|k| !names.contains(k)).cloned().collect();
        for n in stale {
            apply(&n, None);
        }
        for (_, v) in &items {
            apply(s(&v["metadata"]["name"]), Some(v));
        }
    }, |ty, _, v| {
        let name = s(&v["metadata"]["name"]).to_string();
        apply(&name, (ty != "DELETED").then_some(&v));
    });
}

#[cfg(test)]
mod tests {
    /// The copy bound into containers is whole, runs, and is written once.
    #[test]
    fn the_binary_is_copied_whole_once() {
        let d = std::env::temp_dir().join(format!("kib-copy-{}", util::hex(&util::random(4))));
        let bytes: Vec<u8> = (0..100_000u32).flat_map(|i| i.to_le_bytes()).collect();
        let copy = || kept_copy(&d, "init", &mut std::io::Cursor::new(&bytes)).unwrap();
        let path = copy();
        assert_eq!(path, d.join(format!("init-{}", &crate::client::fingerprint(&bytes)[..16])));
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o755);
        let made = fs::metadata(&path).unwrap().modified().unwrap();
        assert_eq!((copy(), fs::metadata(&path).unwrap().modified().unwrap()), (path, made));
        assert_eq!(fs::read_dir(&d).unwrap().count(), 1);
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn static_status_kept() {
        let d = std::env::temp_dir().join(format!("kib-keep-{}", std::process::id()));
        std::fs::create_dir_all(d.join("kib")).unwrap();
        let st = serde_json::json!({"containerStatuses": [{"name": "etcd", "ready": true, "started": true}]});
        super::keep_status(&d, &st);
        let back: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(d.join("kib/status.json")).unwrap()).unwrap();
        assert_eq!(back, st);
        let _ = std::fs::remove_dir_all(&d);
        assert!(super::is_static(&serde_json::json!({"metadata": {"annotations": {"kubernetes.io/config.source": "file"}}})));
        assert!(!super::is_static(&serde_json::json!({"metadata": {}})));
    }

    #[test]
    fn critical_pods() {
        assert!(super::critical(&serde_json::json!({"spec": {"priority": 2000001000}})));
        assert!(super::critical(&serde_json::json!({"metadata": {"annotations": {"kubernetes.io/config.source": "file"}}})));
        assert!(!super::critical(&serde_json::json!({"spec": {"priority": 1000000}})));
        assert!(!super::critical(&serde_json::json!({"metadata": {"annotations": {"kubernetes.io/config.source": "api"}}})));
    }

    #[test]
    fn critical_pulls_first() {
        use std::sync::Arc;
        use std::time::{Duration, Instant};
        let gate = Arc::new(super::PullGate::default());
        let first = gate.enter(true, "calico", &|| false);
        let g = gate.clone();
        let other = std::thread::spawn(move || {
            let begun = Instant::now();
            let _t = g.enter(false, "gitlab", &|| false);
            begun.elapsed()
        });
        std::thread::sleep(Duration::from_millis(300));
        drop(first);
        assert!(other.join().unwrap() >= Duration::from_millis(250), "the other pull waited for the critical one");
        // Others a few at a time: the fifth waits for one of four to end.
        let four: Vec<_> = (0..super::OTHER_PULLS).map(|_| gate.enter(false, "x", &|| false)).collect();
        let g = gate.clone();
        let fifth = std::thread::spawn(move || {
            let begun = Instant::now();
            let _t = g.enter(false, "y", &|| false);
            begun.elapsed()
        });
        std::thread::sleep(Duration::from_millis(300));
        drop(four);
        assert!(fifth.join().unwrap() >= Duration::from_millis(250));
        // A critical one never waits.
        let _many: Vec<_> = (0..super::OTHER_PULLS).map(|_| gate.enter(false, "x", &|| false)).collect();
        let begun = Instant::now();
        let _c = gate.enter(true, "kube-proxy", &|| false);
        assert!(begun.elapsed() < Duration::from_millis(100));
    }

    #[test]
    fn a_privileged_container_has_the_nodes_devices() {
        let devs = super::host_devices(std::path::Path::new("/dev"));
        assert!(devs.iter().all(|d| d["type"] == "c" || d["type"] == "b"));
        // Those the runtime makes itself are left to it; pts and shm are not walked.
        assert!(!devs.iter().any(|d| matches!(d["path"].as_str(), Some("/dev/null" | "/dev/zero" | "/dev/tty" | "/dev/ptmx" | "/dev/console"))));
        assert!(!devs.iter().any(|d| d["path"].as_str().is_some_and(|p| p.starts_with("/dev/pts/") || p.starts_with("/dev/shm/"))));
        if std::path::Path::new("/dev/kvm").exists() {
            assert!(devs.iter().any(|d| d["path"] == "/dev/kvm" && d["major"] == 10 && d["minor"] == 232));
        }
    }

    #[test]
    fn mounts_left_under_a_pod_are_found_deepest_first() {
        let info = "22 1 0:21 / /var/lib/kib/pods/u1 rw - tmpfs t rw\n\
            23 22 0:22 / /var/lib/kib/pods/u1/c/web/rootfs rw - overlay o rw\n\
            24 22 0:23 / /var/lib/kib/pods/u1/vol/my\\040data rw - tmpfs t rw\n\
            25 1 0:24 / /var/lib/kib/pods/u10/vol/x rw - tmpfs t rw\n";
        let m = super::mounts_at_or_under(std::path::Path::new("/var/lib/kib/pods/u1"), info);
        assert_eq!(m.len(), 3, "{m:?}");
        assert_eq!(m.last().map(String::as_str), Some("/var/lib/kib/pods/u1"));
        assert!(m.contains(&"/var/lib/kib/pods/u1/vol/my data".to_string()));
        assert!(!m.iter().any(|x| x.contains("u10")));
    }

    #[test]
    fn processes_left_in_a_container_s_cgroup_are_killed() {
        use std::process::Command;
        let root = std::env::temp_dir().join(format!("kib-cg-{}", crate::util::hex(&crate::util::random(4))));
        let uid = "0b5e6a52-3c1f-4a43-9b8e-1d2f3a4b5c6d";
        let id = format!("kib-{uid}-web");
        // A v1-like hierarchy (pids/) and a fake cgroup whose kill file cannot be written,
        // so that its processes are killed one by one.
        let cg = root.join("pids").join(&id);
        std::fs::create_dir_all(cg.join("cgroup.kill")).unwrap();
        let mut child = Command::new("sleep").arg("60").spawn().unwrap();
        std::fs::write(cg.join("cgroup.procs"), format!("{}\n", child.id())).unwrap();
        std::fs::create_dir_all(root.join(format!("kib-{uid}"))).unwrap();
        std::fs::write(root.join(format!("kib-{uid}")).join("cgroup.procs"), "").unwrap();
        std::fs::create_dir_all(root.join("kib-node.service")).unwrap();
        std::fs::create_dir_all(root.join("kib-e34190c22c1e6c9eca795ed865ec9519-web")).unwrap();
        // A kib in that pod: its own pods' cgroups are not this node's.
        std::fs::create_dir_all(root.join("kib-e34190c22c1e6c9eca795ed865ec9519-web/kib-11111111-3c1f-4a43-9b8e-1d2f3a4b5c6d-inner")).unwrap();
        let mut found = super::pod_cgroups(&root);
        found.sort();
        assert_eq!(found, vec![(uid.to_string(), format!("kib-{uid}")), (uid.to_string(), id.clone()),
            ("e34190c22c1e6c9eca795ed865ec9519".to_string(), "kib-e34190c22c1e6c9eca795ed865ec9519-web".to_string())]);
        assert_eq!(super::kill_cgroups(super::cgroups_named(&root, &id)), 1);
        let st = child.wait().unwrap();
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(st.signal(), Some(libc::SIGKILL));
        assert_eq!(super::kill_cgroups(super::cgroups_named(&root, "kib-none")), 0);
        // Under v2, two places to look in.
        assert_eq!(super::cgroup_places(&root, &id), [root.join(&id), root.join(format!("kib-{uid}")).join(&id)]);
        assert_eq!(super::cgroup_places(&root, "kib-none"), [root.join("kib-none")]);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn oom_kills_of_a_cgroup() {
        assert_eq!(super::oom_kills("low 0\nhigh 0\nmax 12\noom 3\noom_kill 2\noom_group_kill 0\n"), 2);
        assert_eq!(super::oom_kills("low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\n"), 0);
        assert_eq!(super::oom_kills(""), 0);
    }

    #[test]
    fn an_images_user_by_number_or_name() {
        let d = std::env::temp_dir().join(format!("kib-user-{}", std::process::id()));
        let _ = std::fs::create_dir_all(d.join("etc"));
        std::fs::write(d.join("etc/passwd"), "root:x:0:0::/root:/bin/sh\nnonroot:x:65532:65533::/home/nonroot:/sbin/nologin\n").unwrap();
        std::fs::write(d.join("etc/group"), "root:x:0:\nnonroot:x:65533:\nstaff:x:50:\n").unwrap();
        assert_eq!(super::image_user(&d, "65532"), Some((65532, 65533)));
        assert_eq!(super::image_user(&d, "nonroot"), Some((65532, 65533)));
        assert_eq!(super::image_user(&d, "nonroot:staff"), Some((65532, 50)));
        assert_eq!(super::image_user(&d, "1000"), Some((1000, 0)));
        assert_eq!(super::image_user(&d, "1000:1000"), Some((1000, 1000)));
        assert_eq!(super::image_user(&d, "nobody-here"), None);
        assert_eq!(super::image_user(&d, ""), None);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn subpaths_stay_in_their_volume() {
        let d = std::env::temp_dir().join(format!("kib-sub-{}", std::process::id()));
        let _ = std::fs::create_dir_all(d.join("vol/a"));
        std::os::unix::fs::symlink("/etc", d.join("vol/out")).unwrap();
        std::os::unix::fs::symlink("a", d.join("vol/in")).unwrap();
        let base = d.join("vol");
        assert!(super::subpath_problem(&base, "/").is_some());
        assert!(super::subpath_problem(&base, "a/../..").is_some());
        assert!(super::subpath_problem(&base, "out/passwd").is_some());
        assert!(super::subpath_problem(&base, "in/x").is_none());
        assert!(super::subpath_problem(&base, "new/dir").is_none());
        let pods = d.join("pods/u1");
        assert!(super::claim_dir(&pods, "ns", "../other/claim").to_string_lossy().contains("-invalid"));
        assert!(super::claim_dir(&pods, "ns", "data").ends_with("claims/ns/data"));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn node_writes_do_not_follow_container_links() {
        let d = std::env::temp_dir().join(format!("kib-fresh-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&d);
        let victim = d.join("victim");
        std::fs::write(&victim, "host file").unwrap();
        let spec = d.join("spec");
        std::os::unix::fs::symlink(&victim, &spec).unwrap();
        super::write_fresh(&spec, b"{}").unwrap();
        assert_eq!(std::fs::read_to_string(&victim).unwrap(), "host file");
        assert_eq!(std::fs::read_to_string(&spec).unwrap(), "{}");
        let exit = d.join("exit");
        std::os::unix::fs::symlink("/dev/zero", &exit).unwrap();
        assert!(super::read_capped(&exit, 64).is_err());
        std::fs::write(d.join("big"), vec![b'7'; 10_000]).unwrap();
        assert_eq!(super::read_capped(&d.join("big"), 64).unwrap().len(), 64);
        let _ = std::fs::remove_dir_all(&d);
    }

    use super::*;

    #[test]
    fn the_bridge_keeps_its_mac() {
        assert_eq!(bridge_mac(None), "06:00:0a:5a:00:01");
        assert_eq!(bridge_mac(Some("00:00:00:00:00:00\n")), "06:00:0a:5a:00:01");
        assert_eq!(bridge_mac(Some("32:fb:05:fb:96:79\n")), "32:fb:05:fb:96:79");
    }

    #[test]
    fn logs_are_where_kubelet_has_them() {
        let t = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target").join(format!("varlog-{}", std::process::id()));
        let _ = fs::remove_dir_all(&t);
        let (root, cdir) = (t.join("var/log"), t.join("kib/pods/u1/c/web"));
        fs::create_dir_all(&cdir).unwrap();
        // A container an older kib started: its logs in its own directory, and moved at its restart.
        fs::write(cdir.join("console.log"), "old\n").unwrap();
        assert_eq!(logdir(&cdir), cdir);
        let pod = json!({"metadata": {"namespace": "default", "name": "p", "uid": "u1"}});
        make_logdir_in(Some(&root), &cdir, &pod, "web");
        let real = root.join("pods/default_p_u1/web");
        assert_eq!(fs::read_link(cdir.join("log")).unwrap(), real);
        assert_eq!(logdir(&cdir), cdir.join("log"));
        assert_eq!(fs::read_to_string(real.join("console.log")).unwrap(), "old\n");
        let link = root.join("containers/p_default_web-kib-u1-web.log");
        assert_eq!(fs::read_link(&link).unwrap(), real.join("console.log"));
        assert_eq!(fs::read_to_string(&link).unwrap(), "old\n");
        // Another pod's are kept when this one goes.
        fs::create_dir_all(t.join("kib/pods/u2/c/db")).unwrap();
        make_logdir_in(Some(&root), &t.join("kib/pods/u2/c/db"), &json!({"metadata": {"namespace": "default", "name": "q", "uid": "u2"}}), "db");
        // kubelet's link to the same pod's log (a node kib took over), and a link of kib to a log
        // not written yet: the first goes with the pod's directory, the second stays.
        let kubelets = root.join("containers/p_default_web-0123abcd.log");
        std::os::unix::fs::symlink(real.join("0.log"), &kubelets).unwrap();
        let unwritten = root.join("containers/q_default_db-kib-u2-db-early.log");
        std::os::unix::fs::symlink(root.join("pods/default_q_u2/db/console.log.next"), &unwritten).unwrap();
        // Another pod's of kib is left to that pod's own end, even with its directory gone.
        let others = root.join("containers/r_default_c-kib-0b5e6a52-3c1f-4a43-9b8e-1d2f3a4b5c6d-c.log");
        std::os::unix::fs::symlink(root.join("pods/none/c/console.log"), &others).unwrap();
        drop_logs_in(Some(&root), "u1");
        assert!(fs::symlink_metadata(&others).is_ok());
        drop_logs_in(Some(&root), "0b5e6a52-3c1f-4a43-9b8e-1d2f3a4b5c6d");
        assert!(fs::symlink_metadata(&others).is_err());
        assert!(!root.join("pods/default_p_u1").exists() && fs::symlink_metadata(&link).is_err());
        assert!(fs::symlink_metadata(&kubelets).is_err() && fs::symlink_metadata(&unwritten).is_ok());
        assert!(root.join("pods/default_q_u2/db").is_dir() && root.join("containers/q_default_db-kib-u2-db.log").symlink_metadata().is_ok());
        // Without a root (no node): the container's own directory.
        let own = t.join("kib/pods/u3/c/x");
        fs::create_dir_all(&own).unwrap();
        make_logdir_in(None, &own, &pod, "x");
        assert!(own.join("log").is_dir() && fs::symlink_metadata(own.join("log")).unwrap().is_dir());
        let _ = fs::remove_dir_all(&t);
    }

    #[test]
    fn the_mounts_are_read_after_each_asks() {
        std::thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| (0..50).for_each(|_| assert!(super::mounts_now().lines().any(|l| l.split(' ').nth(4) == Some("/")))));
            }
        });
    }

    #[test]
    fn logs_rotate_and_keep_their_count() {
        use std::io::Write;
        // In the target directory (ext4 or the like, with COLLAPSE_RANGE), not a tmpfs.
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target").join(format!("rotate-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let mut w = fs::OpenOptions::new().create(true).append(true).open(dir.join("console.log")).unwrap();
        let mut written = Vec::new();
        for round in 0..6 {
            for i in 0..1000 {
                let l = format!("2026-12-14T00:00:00.000000000Z stdout F round {round} line {i:04} {}\n", "x".repeat(40));
                w.write_all(l.as_bytes()).unwrap();
                written.extend_from_slice(l.as_bytes());
            }
            rotate_log(&dir, 16 << 10, 3);
        }
        // The writer, its file still open, goes on at the new end.
        w.write_all(b"after\n").unwrap();
        written.extend_from_slice(b"after\n");
        let mut names: Vec<String> = fs::read_dir(&dir).unwrap().flatten().map(|e| e.file_name().to_string_lossy().into_owned()).collect();
        names.sort();
        assert_eq!(names, ["console.log", "console.log.5", "console.log.6"]);
        let live = fs::read(dir.join("console.log")).unwrap();
        assert!(live.len() < 16 << 10 && live.ends_with(b"after\n"), "{}", live.len());
        // Nothing lost or doubled: the kept files and the live one end what was written.
        let kept = [fs::read(dir.join("console.log.5")).unwrap(), fs::read(dir.join("console.log.6")).unwrap(), live].concat();
        assert!(written.ends_with(&kept));
        let _ = fs::remove_dir_all(&dir);
    }

    /// A server streaming its page in two parts must not see the probe hang up between them
    /// (it did: Bun's unhandled AbortError killed the process at each probe); one that keeps
    /// the connection open after its Content-Length must not hold the probe.
    #[test]
    fn a_command_starts_in_the_containers_directory() {
        let caps = json!({"bounding": ["CAP_CHOWN"], "effective": ["CAP_CHOWN"], "permitted": ["CAP_CHOWN"], "inheritable": ["CAP_CHOWN"], "ambient": ["CAP_CHOWN"]});
        let config = json!({"process": {"cwd": "/app", "args": ["/.kib/init"], "user": {"uid": 1000}, "env": ["A=1"], "capabilities": caps, "noNewPrivileges": true}});
        let p = exec_process(&config, &["ls".into(), "-l".into()], false);
        assert_eq!((&p["cwd"], &p["args"], &p["user"]["uid"], &p["env"], &p["terminal"]), (&json!("/app"), &json!(["ls", "-l"]), &json!(1000), &json!(["A=1"]), &json!(false)));
        assert_eq!(p["noNewPrivileges"], true);
        // As the container's own command: not what its init holds for itself.
        assert_eq!(p["capabilities"], json!({"bounding": ["CAP_CHOWN"], "effective": ["CAP_CHOWN"], "permitted": ["CAP_CHOWN"]}));
        // On a terminal, TERM unless the container has its own.
        assert_eq!(exec_process(&config, &["sh".into()], true)["env"], json!(["A=1", "TERM=xterm"]));
        assert_eq!(exec_process(&json!({"process": {"env": ["TERM=vt100"]}}), &["sh".into()], true)["env"], json!(["TERM=vt100"]));
        assert_eq!(exec_process(&json!({"process": {}}), &["sh".into()], false)["cwd"], "/");
        // Nothing known of the container: not run as root for want of a user.
        assert!(exec_command("crun", &Value::Null, "id", &["sh".into()], None).is_err());
        // Another process, as the runtime is, reads it while kib has it.
        let (run, process) = exec_command("crun", &config, "id", &["ls".into(), "-l".into()], None).unwrap();
        let args: Vec<_> = run.get_args().collect();
        assert_eq!((args.len(), args[0], args[1], args[3]), (4, "exec".as_ref(), "--process".as_ref(), "id".as_ref()));
        let read = || Command::new("cat").arg(args[2]).output().unwrap().stdout;
        assert_eq!(serde_json::from_slice::<Value>(&read()).unwrap(), p);
        // Closed, its number may be another test's already: looked at, not read, as one of a pipe
        // would be waited for without end.
        let file = || { use std::os::unix::fs::MetadataExt; fs::metadata(args[2]).ok().map(|m| (m.dev(), m.ino())) };
        let was = file();
        drop(process);
        assert!(was.is_some() && file() != was);
    }

    #[test]
    fn a_late_teardown_leaves_the_new_network() {
        let d = std::env::temp_dir().join(format!("kib-late-{}", util::hex(&util::random(6))));
        fs::create_dir_all(&d).unwrap();
        let record = d.join("cni.json");
        // The plugins answer again only once the pod has its new network: nothing given back.
        let mut tries = 0;
        give_back_later("u1", &record, Duration::ZERO, || {
            tries += 1;
            if tries == 3 {
                fs::write(&record, "{}").unwrap();
            }
            assert!(tries <= 3, "given back after the new network was made");
            Err("no API".into())
        });
        assert_eq!(tries, 3);
        // No new one: given back, once.
        let _ = fs::remove_file(&record);
        let mut tries = 0;
        give_back_later("u1", &record, Duration::ZERO, || { tries += 1; if tries < 5 { Err("no API".into()) } else { Ok(()) } });
        assert_eq!(tries, 5);
        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn an_octet_is_its_last_pods() {
        let d = std::env::temp_dir().join(format!("kib-octets-{}", util::hex(&util::random(6))));
        for (i, (uid, o)) in [("new", "74"), ("done", "74"), ("other", "9")].iter().enumerate() {
            fs::create_dir_all(d.join(uid).join("kib")).unwrap();
            fs::write(d.join(uid).join("kib/octet"), o).unwrap();
            let t = std::time::SystemTime::now() - Duration::from_secs(100 * i as u64);
            fs::File::options().write(true).open(d.join(uid).join("kib/octet")).unwrap().set_modified(t).unwrap();
        }
        fs::create_dir_all(d.join("none/kib")).unwrap();
        let o = octet_owners(&d);
        assert_eq!((o.len(), o[&74].as_str(), o[&9].as_str()), (2, "new", "other"));
        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn a_probe_connects_anew_when_its_first_packet_is_lost() {
        use std::os::fd::AsRawFd;
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        // A queue of one, full: the kernel drops what asks to connect until one is accepted.
        assert_eq!(unsafe { libc::listen(l.as_raw_fd(), 0) }, 0);
        let addr = l.local_addr().unwrap();
        let held: Vec<_> = (0..3).filter_map(|_| TcpStream::connect_timeout(&addr, Duration::from_millis(20)).ok()).collect();
        let begun = Instant::now();
        assert!(connect(&addr, Duration::from_millis(120)).is_err(), "still full");
        assert!(begun.elapsed() >= Duration::from_millis(115) && begun.elapsed() < Duration::from_millis(600), "its own timeout: {:?}", begun.elapsed());
        let begun = Instant::now();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(70));
                for _ in 0..held.len() {
                    let _ = l.accept();
                }
            });
            assert!(connect(&addr, Duration::from_secs(3)).is_ok());
        });
        // Left to the kernel, the second packet goes after a second.
        assert!(begun.elapsed() < Duration::from_millis(800), "{:?}", begun.elapsed());
        // Nobody there: known at once.
        drop(l);
        let begun = Instant::now();
        assert!(connect(&addr, Duration::from_secs(3)).is_err() && begun.elapsed() < Duration::from_millis(500));
    }

    #[test]
    fn an_http_probe_reads_the_whole_answer() {
        use std::net::TcpListener;
        let ask = |answer: Box<dyn Fn(&mut TcpStream) -> std::io::Result<()> + Send>| {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = l.local_addr().unwrap().port();
            let server = std::thread::spawn(move || {
                let (mut c, _) = l.accept().unwrap();
                let mut b = [0u8; 1024];
                let _ = c.read(&mut b);
                answer(&mut c)
            });
            let mut c = TcpStream::connect(("127.0.0.1", port)).unwrap();
            c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            c.write_all(b"GET / HTTP/1.0\r\n\r\n").unwrap();
            let mut head = [0u8; 12];
            c.read_exact(&mut head).unwrap();
            let t = Instant::now();
            drain(&mut c, Instant::now() + Duration::from_secs(5));
            drop(c);
            (server.join().unwrap(), t.elapsed())
        };
        let page = vec![b'x'; 100_000];
        let (sent, _) = ask(Box::new(move |c| {
            c.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\n\r\n")?;
            for _ in 0..3 {
                std::thread::sleep(Duration::from_millis(50));
                c.write_all(&page)?;
            }
            Ok(())
        }));
        sent.expect("the page was read to its end");
        let (sent, took) = ask(Box::new(|c| {
            c.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")?;
            let mut b = [0u8; 1];
            c.read(&mut b).map(|_| ())
        }));
        sent.unwrap();
        assert!(took < Duration::from_secs(2), "{took:?}");
    }

    /// Envoy refuses HTTP/1.0 with 426: kourier's gateway (Knative) was killed by its liveness
    /// probe for ever. And an answer in chunks, or without a body, on a connection the server
    /// keeps open does not hold the probe until its timeout.
    #[test]
    fn an_http_probe_speaks_http_1_1() {
        use std::net::TcpListener;
        for (answer, pass) in [
            ("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\n", true),
            ("HTTP/1.1 204 No Content\r\n\r\n", true),
            ("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok", true),
            ("HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n", false),
        ] {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = l.local_addr().unwrap().port();
            let server = std::thread::spawn(move || {
                let (mut c, _) = l.accept().unwrap();
                let (mut asked, mut b) = (Vec::new(), [0u8; 1024]);
                while !asked.ends_with(b"\r\n\r\n") {
                    let n = c.read(&mut b).unwrap();
                    asked.extend_from_slice(&b[..n]);
                }
                let asked = String::from_utf8(asked).unwrap();
                let old = asked.lines().next().unwrap().ends_with("HTTP/1.0");
                c.write_all(if old { "HTTP/1.1 426 Upgrade Required\r\ncontent-length: 0\r\n\r\n" } else { answer }.as_bytes()).unwrap();
                let _ = c.read(&mut b); // kept open until the probe closes it
                asked
            });
            let mut c = TcpStream::connect(("127.0.0.1", port)).unwrap();
            c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let t = Instant::now();
            assert_eq!(http_get(&mut c, "/ready", "10.0.0.7:8081", &[("Host".into(), "internalkourier".into())], Duration::from_secs(5)), pass, "{answer}");
            assert!(t.elapsed() < Duration::from_secs(2), "{answer}: {:?}", t.elapsed());
            drop(c);
            let asked = server.join().unwrap();
            assert!(asked.starts_with("GET /ready HTTP/1.1\r\n") && asked.contains("\r\nHost: internalkourier\r\n") && asked.matches("Host:").count() == 1, "{asked}");
            assert!(asked.contains(&format!("\r\nUser-Agent: kube-probe/1.{}\r\n", crate::k8s::MINOR)), "{asked}");
            assert!(asked.contains("\r\nConnection: close\r\n"), "{asked}");
        }
    }

    #[test]
    fn probes_parse_and_reject() {
        let c = json!({"ports": [{"name": "http", "containerPort": 8080}]});
        let p = probe(&json!({"httpGet": {"port": 80}, "periodSeconds": 2}), &c).unwrap();
        assert!(matches!(p.check, Check::Http { ref path, port: 80, .. } if path == "/"));
        assert_eq!((p.period, p.failures), (2, 3));
        assert!(matches!(probe(&json!({"tcpSocket": {"port": 5432}}), &c).unwrap().check, Check::Tcp(5432, ref h) if h.is_empty()));
        assert!(matches!(probe(&json!({"httpGet": {"host": "localhost", "port": 9099, "path": "/liveness"}}), &c).unwrap().check, Check::Http { port: 9099, ref host, .. } if host == "localhost"));
        assert_eq!(target("", "10.0.0.7", 80), Some("10.0.0.7:80".parse().unwrap()));
        assert_eq!(target("127.0.0.1", "10.0.0.7", 9099), Some("127.0.0.1:9099".parse().unwrap()));
        assert_eq!(target("localhost", "10.0.0.7", 9099).map(|a| a.ip().is_loopback()), Some(true));
        assert!(matches!(probe(&json!({"httpGet": {"port": "http"}}), &c).unwrap().check, Check::Http { port: 8080, .. }));
        assert!(probe(&Value::Null, &c).is_none());
        assert!(matches!(probe(&json!({"exec": {"command": ["cat", "/tmp/health"]}}), &c).unwrap().check, Check::Exec(ref v) if v.len() == 2));
        // Only a probe with a check is one to run.
        assert!(!has_probes(&c) && !has_probes(&json!({"readinessProbe": {}, "livenessProbe": {"periodSeconds": 5}})));
        assert!(has_probes(&json!({"livenessProbe": {"tcpSocket": {"port": 80}}})) && has_probes(&json!({"startupProbe": {"exec": {"command": ["true"]}}})));
    }

    #[test]
    fn run_as_non_root_is_held_to() {
        let pod = |sc: Value| json!({"metadata": {"name": "web", "namespace": "ns", "uid": "u1"}, "spec": {"securityContext": sc}});
        let c = |sc: Value| json!({"name": "c1", "securityContext": sc});
        let (non_root, none) = (pod(json!({"runAsNonRoot": true})), c(Value::Null));
        // The image's user: none is root; a name is not known not to be.
        let who = "(pod: \"web_ns(u1)\", container: c1)";
        for user in ["", "0", "0:1000"] {
            assert_eq!(root_refused(&non_root, &none, user), Some(format!("container has runAsNonRoot and image will run as root {who}")), "{user:?}");
        }
        assert_eq!(root_refused(&non_root, &none, "nginx:nginx"), Some(format!("container has runAsNonRoot and image has non-numeric user (nginx), cannot verify user is non-root {who}")));
        assert_eq!(root_refused(&non_root, &none, "65532:65532"), None);
        // runAsUser, the container's before the pod's, whatever the image says.
        assert_eq!(root_refused(&pod(json!({"runAsNonRoot": true, "runAsUser": 1000})), &none, ""), None);
        assert_eq!(root_refused(&pod(json!({"runAsNonRoot": true, "runAsUser": 1000})), &c(json!({"runAsUser": 0})), "1000"),
            Some(format!("container's runAsUser breaks non-root policy {who}")));
        // Not asked, or the container says otherwise.
        assert_eq!(root_refused(&pod(Value::Null), &none, ""), None);
        assert_eq!(root_refused(&non_root, &c(json!({"runAsNonRoot": false})), ""), None);
        assert!(root_refused(&pod(Value::Null), &c(json!({"runAsNonRoot": true})), "").is_some());
    }

    #[test]
    fn the_bundle_runs_kib_as_init_in_the_pod_network() {
        let pod = json!({"metadata": {"name": "web", "uid": "u1"}, "spec": {"volumes": [{"name": "data", "emptyDir": {}}]}});
        let c = json!({"name": "c1", "resources": {"limits": {"memory": "128Mi", "cpu": "500m"}}, "volumeMounts": [{"name": "data", "mountPath": "/data"}]});
        let b = bundle(Path::new("/var/lib/kib/pods/u1"), &pod, &c, 7);
        assert_eq!(b["process"]["args"], json!(["/.kib/init"]));
        assert_eq!(b["linux"]["resources"]["memory"]["limit"], json!(134217728));
        assert_eq!(b["linux"]["resources"]["cpu"]["quota"], json!(50000));
        assert!(b["linux"]["namespaces"].as_array().unwrap().iter().any(|n| n["path"] == "/run/netns/kib7"));
        let mounts = b["mounts"].as_array().unwrap();
        assert!(mounts.iter().any(|m| m["destination"] == "/etc/hosts" && m["source"] == "/var/lib/kib/pods/u1/kib/hosts"));
        assert!(mounts.iter().any(|m| m["destination"] == "/.kib" && m["source"] == "/var/lib/kib/pods/u1/c/c1/kib"));
        assert!(mounts.iter().any(|m| m["destination"] == "/data" && m["source"] == "/var/lib/kib/pods/u1/vol/data"));
        assert!(!b["linux"]["namespaces"].as_array().unwrap().iter().any(|n| n["type"] == "user"));
        assert!(b["linux"]["maskedPaths"].as_array().unwrap().iter().any(|p| p == "/proc/kcore"));
        // The whole of /proc when asked for; the limits of the pod for a container without.
        let whole = json!({"metadata": {"name": "web", "uid": "u1"}, "spec": {"resources": {"limits": {"memory": "64Mi"}}}});
        let b = bundle(Path::new("/var/lib/kib/pods/u1"), &whole, &json!({"name": "c1", "securityContext": {"procMount": "Unmasked"}}), 7);
        assert_eq!((b["linux"]["maskedPaths"].clone(), b["linux"]["readonlyPaths"].clone()), (json!([]), json!([])));
        assert_eq!(b["linux"]["resources"]["memory"]["limit"], json!(67108864));
    }

    #[test]
    fn a_pod_without_host_users_joins_its_user_namespace() {
        let d = std::env::temp_dir().join(format!("kib-userns-{}", std::process::id()));
        fs::create_dir_all(d.join("kib")).unwrap();
        fs::write(d.join("kib/userns"), "196608\n").unwrap();
        let pod = json!({"metadata": {"name": "web", "uid": "u1"}, "spec": {"hostUsers": false}});
        let c = json!({"name": "c1"});
        let b = bundle(&d, &pod, &c, 7);
        let ns = b["linux"]["namespaces"].as_array().unwrap();
        assert!(ns.iter().any(|n| n["type"] == "user" && n["path"] == d.join("kib/userns-ns").to_string_lossy().as_ref()));
        assert!(ns.iter().any(|n| n["path"] == "/run/netns/kib7"));
        assert_eq!(b["linux"]["uidMappings"], json!([{"containerID": 0, "hostID": 196608, "size": 65536}]));
        assert_eq!(b["linux"]["gidMappings"], b["linux"]["uidMappings"]);
        // Not from a filesystem that cannot be idmapped (here a missing file): bound as it is.
        let hosts = b["mounts"].as_array().unwrap().iter().find(|m| m["destination"] == "/etc/hosts").unwrap();
        assert!(!hosts["options"].as_array().unwrap().contains(&json!("idmap")));
        // hostUsers true, or not said: the node's.
        let b = bundle(&d, &json!({"metadata": {"uid": "u1"}, "spec": {"hostUsers": true}}), &c, 7);
        assert!(b["linux"]["uidMappings"].is_null());
        assert!(!b["mounts"].to_string().contains("rprivate"));
        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn the_images_containers_are_on_are_held() {
        let d = std::env::temp_dir().join(format!("kib-held-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        let pods = d.join("pods");
        for (c, roots) in [("u1/c/a", Some("11\n12\n")), ("u2/c/b", Some("13\n")), ("u3/c/old", None), ("u4/c/over", Some("99\n"))] {
            fs::create_dir_all(pods.join(c)).unwrap();
            if let Some(r) = roots {
                fs::write(pods.join(c).join(IMAGE_ROOTS), r).unwrap();
            }
        }
        // b's is of a pod in a user namespace: its lower directory is not the image's. The container
        // `over` has no root mounted any more; another mount is no container's.
        let p = pods.display();
        let info = format!("1 0 0:1 / {p}/u1/c/a/rootfs rw - overlay overlay rw,lowerdir=/i/app_v1.root,upperdir=/x\n\
                            2 0 0:2 / {p}/u2/c/b/rootfs rw - overlay overlay rw,lowerdir={p}/u2/c/b/lower,upperdir=/x\n\
                            3 0 0:3 / {p}/u3/c/old/rootfs rw - overlay overlay rw,lowerdir=/i/db_17.root,upperdir=/x\n\
                            4 0 0:4 / /elsewhere/rootfs rw - overlay overlay rw,lowerdir=/i/other.root,upperdir=/x\n");
        assert_eq!(held_images(&pods, &info), oci::Held { roots: [11, 12, 13].into(), names: ["db_17".to_string()].into() });
        let pod = json!({"spec": {"volumes": [{"name": "files", "image": {"reference": "app:v1"}}, {"name": "tmp", "emptyDir": {}}]}});
        let c = json!({"volumeMounts": [{"name": "files", "mountPath": "/f"}, {"name": "tmp", "mountPath": "/t"}]});
        assert_eq!(image_volumes(&pods.join("u1"), &pod, &c), [pods.join("u1/vol/files")]);
        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn only_idmapped_mounts_at_the_paths_are_undone() {
        let info = "30 1 8:1 / /p/vol/v rw,relatime shared:1 - ext4 /dev/a rw\n\
                    31 30 8:1 /p/vol/v/sub /p/vol/v/sub rw,relatime,idmapped shared:1 - ext4 /dev/a rw\n\
                    32 31 8:1 /p/vol/v/sub /p/vol/v/sub rw,relatime,idmapped shared:1 - ext4 /dev/a rw\n\
                    33 30 8:1 /p/vol/v/other /p/vol/v/other rw,relatime,idmapped shared:1 - ext4 /dev/a rw\n\
                    34 1 8:1 /p/a /p/a\\040b rw,idmapped - ext4 /dev/a rw\n";
        assert_eq!(idmapped_at(&["/p/vol/v", "/p/vol/v/sub", "/p/a b"], info), ["/p/vol/v/sub", "/p/vol/v/sub", "/p/a b"]);
    }

    /// Its bind mounts are clones of the node's shared ones: private, or what is mounted inside
    /// one is mounted on the node as well, over its own source (a restart then failed, EPERM).
    #[test]
    fn mounts_of_a_pod_without_host_users_do_not_reach_the_node() {
        let d = std::env::temp_dir().join(format!("kib-userns-private-{}", std::process::id()));
        fs::create_dir_all(d.join("kib")).unwrap();
        fs::write(d.join("kib/userns"), "196608\n").unwrap();
        let pod = json!({"metadata": {"name": "web", "uid": "u1"}, "spec": {"hostUsers": false, "volumes": [{"name": "data", "emptyDir": {}}]}});
        let c = json!({"name": "c1", "volumeMounts": [{"name": "data", "mountPath": "/data"}, {"name": "data", "mountPath": "/data/sub", "subPath": "sub"},
            {"name": "data", "mountPath": "/in", "mountPropagation": "HostToContainer"}, {"name": "data", "mountPath": "/both", "mountPropagation": "Bidirectional"}]});
        let b = bundle(&d, &pod, &c, 7);
        let propagation = |dst: &str| -> Vec<String> {
            let m = b["mounts"].as_array().unwrap().iter().find(|m| m["destination"] == dst).unwrap();
            m["options"].as_array().unwrap().iter().map(|o| s(o).to_string()).filter(|o| ["rprivate", "rslave", "rshared"].contains(&o.as_str())).collect()
        };
        for dst in ["/.kib", "/.kib/init", "/etc/hosts", "/dev/termination-log", "/data", "/data/sub"] {
            assert_eq!(propagation(dst), ["rprivate"], "{dst}");
        }
        // What the pod asked for is kept.
        assert_eq!(propagation("/in"), ["rslave"]);
        assert_eq!(propagation("/both"), ["rshared"]);
        // A volume that is a link (an image's, a CSI mount's): crun, in the pod's user namespace,
        // may not enter the pod's directory to read it.
        fs::rename(d.join("vol/data"), d.join("elsewhere")).unwrap();
        std::os::unix::fs::symlink(d.join("elsewhere"), d.join("vol/data")).unwrap();
        let real = fs::canonicalize(d.join("elsewhere")).unwrap();
        let b = bundle(&d, &pod, &c, 7);
        let source = |dst: &str| PathBuf::from(s(&b["mounts"].as_array().unwrap().iter().find(|m| m["destination"] == dst).unwrap()["source"]));
        assert_eq!((source("/data"), source("/data/sub")), (real.clone(), real.join("sub")));
        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn ephemeral_storage_of_a_pod() {
        let d = std::env::temp_dir().join(format!("kib-disk-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        let logs = d.join("var-log-pods/c1");
        for p in [d.join("c/c1/upper/tmp"), logs.clone(), d.join("vol/scratch"), d.join("vol/mem"), d.join("vol/cm")] {
            fs::create_dir_all(p).unwrap();
        }
        fs::write(d.join("c/c1/upper/tmp/f"), vec![0u8; 50_000]).unwrap();
        fs::write(logs.join("console.log"), vec![0u8; 20_000]).unwrap();
        std::os::unix::fs::symlink(&logs, d.join("c/c1/log")).unwrap();
        fs::write(d.join("vol/scratch/x"), vec![0u8; 30_000]).unwrap();
        fs::write(d.join("vol/cm/x"), vec![0u8; 30_000]).unwrap();
        let pod = json!({"spec": {"volumes": [{"name": "scratch", "emptyDir": {}}, {"name": "mem", "emptyDir": {"medium": "Memory"}}, {"name": "cm", "configMap": {"name": "x"}}]}});
        let (containers, volumes) = measure_disk(&d, &pod);
        assert_eq!(containers.len(), 1);
        let (name, upper, log) = &containers[0];
        assert_eq!(name, "c1");
        assert!((50_000..70_000).contains(upper) && (20_000..30_000).contains(log), "{upper} {log}");
        assert_eq!(volumes.iter().map(|v| v.0.as_str()).collect::<Vec<_>>(), vec!["scratch"]);
        assert!((30_000..40_000).contains(&volumes[0].1));
        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn a_pod_beyond_its_disk_limits() {
        let disk = |containers: &[(&str, u64, u64)], volumes: &[(&str, u64)]| crate::metrics::PodDisk {
            containers: containers.iter().map(|c| (c.0.to_string(), c.1, c.2)).collect(),
            volumes: volumes.iter().map(|v| (v.0.to_string(), v.1)).collect(), ..Default::default() };
        const MI: u64 = 1 << 20;
        let limited = |name: &str, l: &str| json!({"name": name, "resources": {"limits": {"ephemeral-storage": l}}});
        let pod = json!({"spec": {"containers": [{"name": "a"}], "volumes": [
            {"name": "free", "emptyDir": {}}, {"name": "v", "emptyDir": {"sizeLimit": "10Mi"}}, {"name": "zero", "emptyDir": {"sizeLimit": "0"}}]}});
        assert_eq!(over_disk(&pod, &disk(&[("a", 99 * MI, 0)], &[("free", 99 * MI), ("v", 10 * MI), ("zero", MI)])), None);
        assert_eq!(over_disk(&pod, &disk(&[], &[("v", 10 * MI + 1)])).unwrap(), "Usage of EmptyDir volume \"v\" exceeds the limit \"10Mi\". ");
        // The containers' limits together, over what all of the pod uses.
        let pod = json!({"spec": {"containers": [limited("a", "10Mi"), limited("b", "20Mi")], "volumes": [{"name": "v", "emptyDir": {}}]}});
        assert_eq!(over_disk(&pod, &disk(&[("a", MI, 0), ("b", MI, 0)], &[("v", 28 * MI)])), None);
        assert_eq!(over_disk(&pod, &disk(&[("a", MI, 0), ("b", MI, MI)], &[("v", 28 * MI)])).unwrap(),
            "Pod ephemeral local storage usage exceeds the total limit of containers 30Mi. ");
        // One container past its own, its logs counted.
        assert_eq!(over_disk(&pod, &disk(&[("a", 9 * MI, 2 * MI), ("b", 0, 0)], &[])).unwrap(), "Container a exceeded its local ephemeral storage limit \"10Mi\". ");
        // An init container's limit is not added to the others'; a sidecar's is.
        let mut init = limited("i", "15Mi");
        let mut pod = json!({"spec": {"initContainers": [init.clone()], "containers": [limited("a", "10Mi")]}});
        assert!(over_disk(&pod, &disk(&[("i", 14 * MI, 0)], &[])).is_none() && over_disk(&pod, &disk(&[("i", 16 * MI, 0)], &[])).unwrap().contains(" 15Mi."));
        init["restartPolicy"] = json!("Always");
        pod["spec"]["initContainers"] = json!([init]);
        assert!(over_disk(&pod, &disk(&[("i", 24 * MI, 0)], &[])).is_none() && over_disk(&pod, &disk(&[("i", 26 * MI, 0)], &[])).unwrap().contains(" 25Mi."));
        assert_eq!([150 << 30, 1536 << 20, 200_000_000, 1000, 1025].map(bytes_as_quantity), ["150Gi", "1536Mi", "200M", "1k", "1025"]);
    }

    #[test]
    fn what_a_pod_wrote_is_read_from_its_containers_cgroups() {
        let d = std::env::temp_dir().join(format!("kib-written-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        let (a, b) = ("8666adb6-3605-4537-85e1-31b691de0439", "6f397fa0-1713-4e6e-9ce2-ec06abf78c8a");
        for (name, io) in [(format!("kib-{a}-docker"), "259:0 rbytes=9 wbytes=100 rios=1\n254:0 rbytes=9 wbytes=100 rios=1\n7:0 \n"), (format!("kib-{a}-web"), ""), (format!("kib-{b}-c"), "8:0 wbytes=5\n")] {
            fs::create_dir_all(d.join(&name)).unwrap();
            fs::write(d.join(&name).join("io.stat"), io).unwrap();
        }
        let sum = |uid: &str| written(&d, uid).map(|w| (w.len(), w.iter().map(|x| x.1).sum::<u64>()));
        assert_eq!((sum(a), sum(b), sum("no-such-pod")), (Some((2, 100)), Some((1, 5)), None));
        // No io controller: not known.
        fs::remove_file(d.join(format!("kib-{a}-web/io.stat"))).unwrap();
        assert_eq!(sum(a), None);
        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn a_long_count_of_a_disk_rests_longer() {
        // The first second it is due at, for a pod of 1,000 bytes that wrote `since` bytes.
        let now = Instant::now();
        let secs = |ms, since: Option<u64>| (0..4000).find(|s| {
            let c = Counted { at: now, took: Duration::from_millis(ms), written: Some(vec![(1, 7), (2, 5)]) };
            disk_due(&c, 1000, now + Duration::from_secs(*s), || since.map(|w| vec![(1, 7 + w), (2, 5)]))
        }).unwrap();
        // A small pod every minute; two seconds of counting every 200 s; never over half an hour.
        assert_eq!([0, 500, 2_000, 60_000].map(|ms| secs(ms, Some(20))), [60, 60, 200, 1800]);
        assert_eq!(secs(2_000, None), 200);
        // One that wrote next to nothing: half an hour, but for the small ones.
        assert_eq!([0, 500, 2_000, 60_000].map(|ms| secs(ms, Some(19))), [60, 60, 1800, 1800]);
        // A container started again, or one more: what it wrote before is not known.
        let c = Counted { at: now, took: Duration::from_secs(2), written: Some(vec![(1, 7)]) };
        for other in [vec![(2, 7)], vec![(1, 7), (2, 0)]] {
            assert!(disk_due(&c, 1000, now + Duration::from_secs(200), || Some(other)));
        }
        let d = std::env::temp_dir().join(format!("kib-disk-round-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(d.join("vol/scratch")).unwrap();
        let pod = Arc::new(json!({"spec": {"volumes": [{"name": "scratch", "emptyDir": {}}]}}));
        let round = |uid: &str, last: &_, due: &mut _| disk_round([("pods/ns/p".to_string(), uid.to_string(), d.clone(), pod.clone())].into_iter(), last, due, |_| None);
        let mut due = BTreeMap::new();
        let mut first = round("u1", &BTreeMap::new(), &mut due);
        assert_eq!((first["u1"].ns.as_str(), first["u1"].pod.as_str()), ("ns", "p"));
        first.get_mut("u1").unwrap().at = 1;
        fs::write(d.join("vol/scratch/x"), vec![0u8; 300_000]).unwrap();
        // Resting: its last figure, under this round's time.
        let resting = round("u1", &first, &mut due);
        assert_eq!(resting["u1"].used(), first["u1"].used());
        assert!(resting["u1"].at > 1);
        // Its rest over: counted again.
        due.get_mut("u1").unwrap().at -= Duration::from_secs(61);
        assert!(round("u1", &resting, &mut due)["u1"].used() >= first["u1"].used() + 300_000);
        // Another pod in its place: counted at once, and the one that left is forgotten.
        let next = round("u2", &resting, &mut due);
        assert!(next["u2"].used() >= 300_000 && next.len() == 1);
        assert_eq!(due.keys().collect::<Vec<_>>(), ["u2"]);
        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn container_restart_rules() {
        let plain = json!({"name": "c"});
        assert!(restarts_after(&plain, "Always", 0) && restarts_after(&plain, "OnFailure", 1) && !restarts_after(&plain, "OnFailure", 0) && !restarts_after(&plain, "Never", 1));
        // Its own policy over the pod's.
        let never = json!({"name": "c", "restartPolicy": "Never"});
        assert!(!restarts_after(&never, "Always", 1));
        assert!(restarts_after(&json!({"restartPolicy": "Always"}), "Never", 0));
        // The rules first: exit 42 restarts, the rest as its policy says.
        let rules = json!({"name": "c", "restartPolicy": "Never", "restartPolicyRules": [{"action": "Restart", "exitCodes": {"operator": "In", "values": [42]}}]});
        assert!(restarts_after(&rules, "Never", 42) && !restarts_after(&rules, "Never", 1) && !restarts_after(&rules, "Always", 0));
        let not_in = json!({"restartPolicy": "Never", "restartPolicyRules": [{"action": "Restart", "exitCodes": {"operator": "NotIn", "values": [0, 3]}}]});
        assert!(restarts_after(&not_in, "Never", 1) && !restarts_after(&not_in, "Never", 3) && !restarts_after(&not_in, "Never", 0));
    }

    #[test]
    fn kill_reasons() {
        let pod = json!({"metadata": {"name": "p", "uid": "u1"}, "spec": {"initContainers": [{"name": "i"}], "containers": [{"name": "c"}]}});
        assert_eq!((list_named(&pod, "i"), list_named(&pod, "c")), ("initContainers", "containers"));
        assert_eq!(stop_reason(&pod, "c"), "Stopping container c");
        let mut preempted = pod.clone();
        preempted["status"]["conditions"] = json!([{"type": "Ready", "status": "True"},
            {"type": "DisruptionTarget", "status": "True", "reason": "PreemptionByScheduler", "message": "web: preempting to accommodate a higher priority pod"}]);
        assert_eq!(stop_reason(&preempted, "c"), "Stopping container c: PreemptionByScheduler (web: preempting to accommodate a higher priority pod)");
        let sb = new_box("pods/ns/p", &Kept::new(pod.clone()), 3, None, PathBuf::from("/nonexistent"), Some("10.0.0.3".into()));
        killing(&sb, &pod, "containers", "c", "Container c failed liveness probe, will be restarted");
        assert_eq!(lock(&sb.kill_reasons).get("c").map(String::as_str), Some("Container c failed liveness probe, will be restarted"));
    }

    #[test]
    fn crash_loop_back_off() {
        let run = |max: u64, rans: &[i64]| -> Vec<u64> {
            let mut streak = 0;
            rans.iter().map(|r| crash_back_off(&mut streak, *r, max)).collect()
        };
        // At once, then 10 s doubling up to five minutes, as kubelet's.
        assert_eq!(run(300, &[0; 8]), vec![1, 10, 20, 40, 80, 160, 300, 300]);
        // --crashloop-max-backoff.
        assert_eq!(run(30, &[0; 5]), vec![1, 10, 20, 30, 30]);
        assert_eq!(run(1, &[0; 3]), vec![1, 1, 1]);
        // A run of 10 minutes starts the count over.
        assert_eq!(run(300, &[0, 0, 0, 600, 5]), vec![1, 10, 20, 1, 10]);
        let mut streak = u32::MAX;
        assert_eq!(crash_back_off(&mut streak, 0, 300), 300);
        assert!(set_crashloop_max_backoff(Some(0)).is_err() && set_crashloop_max_backoff(Some(301)).is_err() && set_crashloop_max_backoff(None).is_ok());
        // From the terminated state's times.
        let list = Mutex::new(vec![CState { streak: 2, ..Default::default() }]);
        let ended = |a: &str, b: &str| json!({"terminated": {"startedAt": a, "finishedAt": b}});
        assert_eq!(back_off_of(&list, 0, &ended("2026-01-01T00:00:00Z", "2026-01-01T00:00:05Z")), 20);
        assert_eq!(back_off_of(&list, 0, &ended("2026-01-01T00:00:00Z", "2026-01-01T00:11:00Z")), 1);
        assert_eq!(lock(&list)[0].streak, 1);
    }

    #[test]
    fn containers_share_the_pods_ipc_namespace_and_shm() {
        let ns_of = |b: &Value| b["linux"]["namespaces"].as_array().unwrap().iter().find(|n| n["type"] == "ipc").cloned();
        let shm_of = |b: &Value| b["mounts"].as_array().unwrap().iter().find(|m| m["destination"] == "/dev/shm").cloned().unwrap();
        let c = json!({"name": "c1"});
        // A sandbox without them (a pod of an older kib, taken back over): its own, as before.
        let pod = json!({"metadata": {"name": "web", "uid": "u1"}, "spec": {}});
        let b = bundle(Path::new("/nonexistent/pods/u1"), &pod, &c, 7);
        assert_eq!(ns_of(&b), Some(json!({"type": "ipc"})));
        assert_eq!(shm_of(&b)["type"], "tmpfs");
        // hostIPC: the node's namespace (none named) and its /dev/shm.
        let host = json!({"metadata": {"name": "web", "uid": "u1"}, "spec": {"hostIPC": true}});
        let b = bundle(Path::new("/nonexistent/pods/u1"), &host, &c, 7);
        assert_eq!(ns_of(&b), None);
        assert_eq!((shm_of(&b)["type"].as_str(), shm_of(&b)["source"].as_str()), (Some("bind"), Some("/dev/shm")));
        assert!(ensure_ipc(Path::new("/nonexistent"), &host).is_ok());
        // The pod's, made by its sandbox: the mounts need root.
        if unsafe { libc::geteuid() } != 0 {
            return;
        }
        let d = std::env::temp_dir().join(format!("kib-ipc-{}", std::process::id()));
        fs::create_dir_all(d.join("kib")).unwrap();
        ensure_ipc(&d, &pod).unwrap();
        ensure_ipc(&d, &pod).unwrap(); // once only
        let b = bundle(&d, &pod, &c, 7);
        assert_eq!(ns_of(&b).unwrap()["path"], json!(d.join("kib/ipc").to_string_lossy()));
        assert_eq!(shm_of(&b)["source"], json!(d.join("kib/shm").to_string_lossy()));
        use std::os::unix::fs::MetadataExt;
        assert_ne!(fs::metadata(d.join("kib/ipc")).unwrap().ino(), fs::metadata("/proc/self/ns/ipc").unwrap().ino());
        release_ipc(&d);
        assert!(!mount_point(&d.join("kib/ipc")) && !d.join("kib/shm").exists());
        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn pod_networks() {
        let n = Net::new("10.90.3.0/24", "10.90.0.0/16").unwrap();
        assert_eq!((n.prefix.as_str(), n.gateway()), ("10.90.3", "10.90.3.1".to_string()));
        assert!(Net::new("10.90.0.0/16", "x").is_err());
    }

    #[test]
    fn downward_api() {
        let pod = json!({"metadata": {"name": "p", "namespace": "ns", "labels": {"app": "w"}}, "spec": {"nodeName": "n1"}});
        assert_eq!(expand("", &json!({"fieldRef": {"fieldPath": "status.podIP"}}), &pod, "10.0.0.2", "h"), "10.0.0.2");
        assert_eq!(expand("", &json!({"fieldRef": {"fieldPath": "metadata.namespace"}}), &pod, "", ""), "ns");
        assert_eq!(expand("", &json!({"fieldRef": {"fieldPath": "metadata.labels['app']"}}), &pod, "", ""), "w");
        assert_eq!(expand("v", &Value::Null, &pod, "", ""), "v");
        let files = downward(&pod, &json!([{"path": "labels", "fieldRef": {"fieldPath": "metadata.labels"}}, {"path": "name", "fieldRef": {"fieldPath": "metadata.name"}}]), 0o644, "");
        assert_eq!(files[0].1, b"app=\"w\"".to_vec());
        assert_eq!(files[1].1, b"p".to_vec());
        let c = json!({"resources": {"limits": {"memory": "64Mi"}}});
        assert_eq!(resource_field(&json!({}), &c, &json!({"resource": "limits.memory", "divisor": "1Mi"})), "64");
        // A limit the container has not is its pod's.
        let whole = json!({"spec": {"resources": {"limits": {"cpu": "2", "memory": "1Gi"}}}});
        assert_eq!(["limits.memory", "limits.cpu", "requests.cpu"].map(|r| resource_field(&whole, &json!({"name": "d"}), &json!({"resource": r}))), ["1073741824", "2", "0"]);
    }

    #[test]
    fn volume_files_update_atomically() {
        let dir = std::env::temp_dir().join(format!("kib-vol-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        atomic_write(&dir, &[("a".into(), b"1".to_vec(), 0o644), ("sub/b".into(), b"2".to_vec(), 0o600)], None).unwrap();
        assert_eq!(fs::read(dir.join("a")).unwrap(), b"1");
        assert_eq!(fs::read(dir.join("sub/b")).unwrap(), b"2");
        assert_eq!(fs::metadata(dir.join("sub/b")).unwrap().permissions().mode() & 0o777, 0o600);
        atomic_write(&dir, &[("a".into(), b"3".to_vec(), 0o644)], None).unwrap();
        assert_eq!(fs::read(dir.join("a")).unwrap(), b"3");
        assert!(fs::symlink_metadata(dir.join("sub")).is_err());
        // The same again: left alone. Anything of it changed (content, mode, a file more): written anew.
        let big = vec![7u8; 10_000];
        let files = [("a".to_string(), b"3".to_vec(), 0o644), ("big".to_string(), big.clone(), 0o644)];
        atomic_write(&dir, &files, None).unwrap();
        let at = || fs::read_link(dir.join("..data")).unwrap();
        let before = at();
        atomic_write(&dir, &files, None).unwrap();
        assert_eq!(at(), before);
        let mut other = big.clone();
        other[9_999] = 8;
        let changes: [&dyn Fn(); 4] = [&|| fs::write(dir.join("..data/big"), &other).unwrap(), &|| fs::write(dir.join("..data/a"), b"33").unwrap(),
            &|| fs::set_permissions(dir.join("..data/a"), fs::Permissions::from_mode(0o600)).unwrap(), &|| fs::write(dir.join("..data/more"), b"").unwrap()];
        for change in changes {
            let before = at();
            change();
            atomic_write(&dir, &files, None).unwrap();
            assert_ne!(at(), before);
            assert_eq!((fs::read(dir.join("a")).unwrap(), fs::read(dir.join("big")).unwrap()), (b"3".to_vec(), big.clone()));
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_child_that_ended_is_seen_and_left_to_its_waiter() {
        let mut child = Command::new("true").spawn().unwrap();
        let end = Instant::now() + Duration::from_secs(10);
        while !a_child_ended() {
            assert!(Instant::now() < end);
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(child.wait().unwrap().success());
    }

    #[test]
    fn a_stub_csr_openssl_accepts() {
        let (key, csr) = stub_pkcs10().unwrap();
        let dir = std::env::temp_dir().join(format!("kib-csr-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("r.pem"), pem("CERTIFICATE REQUEST", &csr)).unwrap();
        fs::write(dir.join("k.pem"), pem("PRIVATE KEY", &key)).unwrap();
        if let Ok(out) = Command::new("openssl").args(["req", "-in"]).arg(dir.join("r.pem")).args(["-verify", "-noout"]).output() {
            assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        }
        if let Ok(out) = Command::new("openssl").args(["pkey", "-in"]).arg(dir.join("k.pem")).args(["-noout"]).output() {
            assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn variables_expand() {
        let vars = vec![("FOO".to_string(), "foo-value".to_string()), ("BAR".to_string(), "bar-value".to_string())];
        assert_eq!(expand_vars("$(FOO);;$(BAR)", &vars), "foo-value;;bar-value");
        let list = json!({"items": [{"metadata": {"name": "headless"}, "spec": {"clusterIP": "None", "ports": [{"port": 1}]}}, {"metadata": {"name": "bare"}, "spec": {"clusterIP": "10.0.0.12", "ports": null}},
            {"metadata": {"name": "fooservice"}, "spec": {"clusterIP": "10.0.0.11", "ports": [{"port": 8765, "protocol": "TCP", "name": "my-port"}]}}, {"metadata": {"name": "external"}, "spec": {"externalName": "a.b"}}]}).to_string();
        // An escape in the text is read as what it stands for.
        let list = list.replace("my-port", r"my-\u0070ort");
        assert!(serde_json::from_str::<Services>(r#"{"items": null}"#).unwrap().items.is_none());
        let env = service_env(serde_json::from_str::<Services>(&list).unwrap().items.unwrap());
        let get = |k: &str| env.iter().find(|(a, _)| a == k).map(|(_, v)| v.as_str());
        assert_eq!(get("FOOSERVICE_SERVICE_HOST"), Some("10.0.0.11"));
        assert_eq!(get("FOOSERVICE_PORT"), Some("tcp://10.0.0.11:8765"));
        assert_eq!(get("FOOSERVICE_PORT_8765_TCP_ADDR"), Some("10.0.0.11"));
        assert_eq!(get("FOOSERVICE_SERVICE_PORT_MY_PORT"), Some("8765"));
        assert_eq!(env.len(), 8, "of the one with an address and a port alone: {env:?}");
        assert_eq!(expand_vars("$(NOPE)-$$(FOO)-$", &vars), "$(NOPE)-$(FOO)-$");
    }

    /// The cases of Kubernetes' third_party/forked/golang/expansion/expand_test.go.
    #[test]
    fn variables_expand_as_upstream() {
        let vars = [("VAR_A", "A"), ("VAR_B", "B"), ("VAR_C", "C"), ("VAR_REF", "$(VAR_A)"), ("VAR_EMPTY", "")].map(|(k, v)| (k.to_string(), v.to_string()));
        for (input, expected) in [
            ("$(VAR_A)", "A"), // whole string
            ("$(VAR_A)-$(VAR_A)", "A-A"), // repeat
            ("$(VAR_A)-1", "A-1"), // beginning
            ("___$(VAR_B)___", "___B___"), // middle
            ("___$(VAR_C)", "___C"), // end
            ("$(VAR_A)_$(VAR_B)_$(VAR_C)", "A_B_C"), // compound
            ("$$(VAR_B)_$(VAR_A)", "$(VAR_B)_A"), // escape & expand
            ("$$(VAR_A)_$$(VAR_B)", "$(VAR_A)_$(VAR_B)"), // compound escape
            ("f000-$$VAR_A", "f000-$VAR_A"), // mixed in escapes
            ("foo\\$(VAR_C)bar", "foo\\Cbar"), // backslash escape ignored
            ("foo\\\\$(VAR_C)bar", "foo\\\\Cbar"), // backslash escape ignored
            ("foo\\\\\\\\$(VAR_A)bar", "foo\\\\\\\\Abar"), // lots of backslashes
            ("$(VAR_A$(VAR_B))", "$(VAR_A$(VAR_B))"), // nested var references
            ("$(VAR_A$(VAR_B)", "$(VAR_A$(VAR_B)"), // nested var references second type
            ("$(VAR_REF)", "$(VAR_A)"), // value is a reference
            ("%%$(VAR_REF)--$(VAR_REF)%%", "%%$(VAR_A)--$(VAR_A)%%"), // value is a reference x 2
            ("foo$(VAR_EMPTY)bar", "foobar"), // empty var
            ("foo$(VAR_Awhoops!", "foo$(VAR_Awhoops!"), // unterminated expression
            ("f00__(VAR_A)__", "f00__(VAR_A)__"), // expression without operator
            ("$?_boo_$!", "$?_boo_$!"), // shell special vars pass through
            ("$VAR_A", "$VAR_A"), // bare operators are ignored
            ("$(VAR_DNE)", "$(VAR_DNE)"), // undefined vars are passed through
            ("$$$$$$(BIG_MONEY)", "$$$(BIG_MONEY)"), // multiple (even) operators, var undefined
            ("$$$$$$(VAR_A)", "$$$(VAR_A)"), // multiple (even) operators, var defined
            ("$$$$$$$(GOOD_ODDS)", "$$$$(GOOD_ODDS)"), // multiple (odd) operators, var undefined
            ("$$$$$$$(VAR_A)", "$$$A"), // multiple (odd) operators, var defined
            ("$VAR_A)", "$VAR_A)"), // missing open expression
            ("${VAR_A}", "${VAR_A}"), // shell syntax ignored
            ("$(VAR_B)_______$(A", "B_______$(A"), // trailing incomplete expression not consumed
            ("$(VAR_C)_______$(", "C_______$("), // trailing incomplete expression, no content, is not consumed
            ("$(VAR_A)foobarzab$", "Afoobarzab$"), // operator at end of input string is preserved
            ("foo-\\$(VAR_A", "foo-\\$(VAR_A"), // shell escaped incomplete expr
            ("--$($($($($--", "--$($($($($--"), // lots of $( in middle
            ("$($($($($--foo$(", "$($($($($--foo$("), // lots of $( in beginning
            ("foo0--$($($($(", "foo0--$($($($("), // lots of $( at end
            ("$(foo$$var)", "$(foo$$var)"), // escaped operators in variable names are not escaped
            ("\n", "\n"), // newline not expanded
            ("$£FOO", "$£FOO"), // dollar sign followed by non-ASCII UTF-8 character
            ("prefix-$€-suffix", "prefix-$€-suffix"), // dollar sign followed by multi-byte UTF-8 character in middle
            ("$中文", "$中文"), // dollar sign followed by Chinese character
        ] {
            assert_eq!(expand_vars(input, &vars), expected, "{input:?}");
        }
        // TestMapReference: each value expanded with those before it.
        let mut env: Vec<(String, String)> = Vec::new();
        for (k, v) in [("FOO", "bar"), ("ZOO", "$(FOO)-1"), ("BLU", "$(ZOO)-2")] {
            let v = expand_vars(v, &env);
            env.push((k.to_string(), v));
        }
        assert_eq!(env.iter().map(|(_, v)| v.as_str()).collect::<Vec<_>>(), ["bar", "bar-1", "bar-1-2"]);
    }

    #[test]
    fn the_mtu_is_that_of_the_way_out() {
        let head = "Iface\tDestination\tGateway \tFlags\tRefCnt\tUse\tMetric\tMask\t\tMTU\tWindow\tIRTT\n";
        let wifi = "wlan0\t00000000\t0100A8C0\t0003\t0\t0\t600\t00000000\t0\t0\t0\n";
        let wire = "eth0\t00000000\t0100000A\t0003\t0\t0\t100\t00000000\t0\t0\t0\n";
        let near = "eth1\t0000000A\t00000000\t0001\t0\t0\t0\t00FFFFFF\t0\t0\t0\n";
        assert_eq!(default_interface(&format!("{head}{near}{wifi}{wire}")).as_deref(), Some("eth0"));
        assert_eq!((default_interface(&format!("{head}{near}")), default_interface("")), (None, None));
        assert_eq!(interface_of("127.0.0.1").as_deref(), Some("lo"));
        // An address none of its interfaces has (a cloud's public one), or not one.
        assert_eq!((interface_of("192.0.2.77"), interface_of("node.example")), (None, None));
        // Loopback's 65536 is not the network's, and never more than Ethernet's.
        assert!((576..=ETHERNET).contains(&pod_mtu("127.0.0.1")));
        for bad in ["", "auto", "100", "70000", "-1"] {
            assert!(set_mtu(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_pod_s_names() {
        let pod = |spec: Value| json!({"metadata": {"name": "web-0", "namespace": "ns"}, "spec": spec});
        assert_eq!(hostname(&pod(json!({}))), "web-0");
        assert_eq!(hostname(&pod(json!({"hostname": "h"}))), "h");
        // The override is the whole of its name, and leaves its Service's domain out of /etc/hosts.
        let over = pod(json!({"hostname": "h", "subdomain": "svc", "hostnameOverride": "db.example.com"}));
        assert_eq!(kernel_hostname(&over).unwrap(), "db.example.com");
        assert!(hosts(&over, "10.0.0.5", "cluster.local").contains("10.0.0.5\tdb.example.com\n"));
        assert_eq!(hostname(&pod(json!({"hostnameOverride": format!("{}.b", "a".repeat(62))}))), "a".repeat(62));
        // setHostnameAsFQDN: with its domain, when it has one; not when the kernel would cut it.
        assert_eq!(kernel_hostname(&pod(json!({"setHostnameAsFQDN": true}))).unwrap(), "web-0");
        let full = pod(json!({"setHostnameAsFQDN": true, "subdomain": "db"}));
        assert_eq!((kernel_hostname(&full).unwrap(), hostname(&full)), (format!("web-0.db.ns.svc.{}", util::cluster_domain()), "web-0".to_string()));
        let long = pod(json!({"setHostnameAsFQDN": true, "subdomain": "db", "hostname": "a".repeat(60)}));
        assert!(kernel_hostname(&long).unwrap_err().contains("is too long (64 characters is the max"));
    }

    #[test]
    fn hosts_and_resolv() {
        let pod = json!({"metadata": {"name": "p", "namespace": "ns"}, "spec": {"hostAliases": [{"ip": "1.2.3.4", "hostnames": ["foo", "bar"]}],
            "dnsPolicy": "None", "dnsConfig": {"nameservers": ["1.1.1.1"], "searches": ["a.b"], "options": [{"name": "ndots", "value": "2"}]}}});
        let h = hosts(&pod, "10.0.0.5", "cluster.local");
        assert!(h.contains("10.0.0.5\tp\n") && h.contains("1.2.3.4\tfoo\tbar"));
        assert_eq!(resolv(&pod, true), "nameserver 1.1.1.1\nsearch a.b\noptions ndots:2\n");
        let none = || None;
        let plain = json!({"metadata": {"name": "p", "namespace": "ns"}, "spec": {"dnsConfig": {"options": [{"name": "ndots", "value": "2"}, {"name": "edns0"}]}}});
        assert_eq!(resolv_with(&plain, Some(("10.96.0.10".into(), "cluster.local")), &none, &["corp.example".into()]),
            "nameserver 10.96.0.10\nsearch ns.svc.cluster.local svc.cluster.local cluster.local corp.example\noptions ndots:2 edns0\n");
        let host = json!({"metadata": {"namespace": "ns"}, "spec": {"hostNetwork": true}});
        assert!(!resolv_with(&host, Some(("10.96.0.10".into(), "cluster.local")), &none, &[]).contains("10.96.0.10"));
        // A cluster of another domain (--cluster-domain): in the search path, and in the pod's own name.
        assert_eq!(resolv_with(&plain, Some(("10.96.0.10".into(), "k8s.corp")), &none, &[]), "nameserver 10.96.0.10\nsearch ns.svc.k8s.corp svc.k8s.corp k8s.corp\noptions ndots:2 edns0\n");
        let named = json!({"metadata": {"name": "db-0", "namespace": "ns"}, "spec": {"subdomain": "db"}});
        assert!(hosts(&named, "10.0.0.5", "k8s.corp").contains("10.0.0.5\tdb-0.db.ns.svc.k8s.corp\tdb-0\n"));
        // The node's resolver: the one found for pods, and no other in its place when there is none.
        let default = json!({"metadata": {"namespace": "ns"}, "spec": {"dnsPolicy": "Default"}});
        assert_eq!(resolv_with(&default, Some(("10.96.0.10".into(), "cluster.local")), &|| Some("192.0.2.1".into()), &["lan".into()]), "nameserver 192.0.2.1\nsearch lan\n");
        assert_eq!(resolv_with(&default, Some(("10.96.0.10".into(), "cluster.local")), &none, &[]), "");
    }

    #[test]
    fn a_command_is_waited_for_until_its_end_or_the_timeout() {
        let run = |script: &str, timeout: Duration| {
            let mut child = Command::new("sh").args(["-c", script]).stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
            let t = Instant::now();
            (wait_for(&mut child, timeout), t.elapsed())
        };
        let (done, took) = run("echo out; echo err >&2; exit 3", Duration::from_secs(20));
        assert_eq!(done, Some((3, b"out\nerr\n".to_vec())));
        assert!(took < Duration::from_secs(10));
        // Known as soon as it ends, not at the next look.
        let (done, took) = run("sleep 0.2", Duration::from_secs(20));
        assert_eq!(done, Some((0, Vec::new())));
        assert!(took >= Duration::from_millis(200) && took < Duration::from_secs(10), "{took:?}");
        // Past the timeout: killed, and no result.
        let (done, took) = run("sleep 30", Duration::from_millis(300));
        assert_eq!(done, None);
        assert!(took >= Duration::from_millis(300) && took < Duration::from_secs(10), "{took:?}");
        // Something it leaves behind holds its output, or fills it: over all the same.
        for left in ["sleep 3", "timeout 3 yes"] {
            let (done, took) = run(&format!("echo out; {left} & exit 4"), Duration::from_secs(20));
            let (code, out) = done.unwrap();
            assert!(code == 4 && out.starts_with(b"out\n"), "{left}: {code}");
            assert!(took < Duration::from_secs(2), "{left}: {took:?}");
        }
        // More than a pipe holds: it ends, and the start of it is kept; or it is killed in time.
        let (done, _) = run("head -c 1000000 /dev/zero; echo end >&2", Duration::from_secs(20));
        assert_eq!(done.map(|(code, out)| (code, out.len())), Some((0, OUTPUT_KEPT + 4)));
        let (done, took) = run("exec yes", Duration::from_millis(300));
        assert!(done.is_none() && took < Duration::from_secs(5), "{took:?}");
    }

    /// A runtime that touches nothing of the host: for what needs one without running pods.
    fn test_runtime(api: Api) -> Arc<Runtime> {
        test_runtime_in(PathBuf::from("/nonexistent"), api)
    }

    fn test_runtime_in(dir: PathBuf, api: Api) -> Arc<Runtime> {
        Arc::new(Runtime { dir, runtime: "false".into(), net: Net::new("10.90.3.0/24", "10.90.0.0/16").unwrap(), host_ip: "192.0.2.1".into(),
            up: Arc::new(Updates::new()), api, boxes: Mutex::new(HashMap::new()), pods: Mutex::new(HashMap::new()), adopted: AtomicBool::new(false), finished: Default::default(), sandbox_failures: Mutex::new(HashMap::new()), pull_failures: Mutex::new(HashMap::new()), pull: Mutex::new(HashMap::new()), pull_gate: PullGate::default(), line: Default::default(), hostports: Mutex::default(), cni: None })
    }

    #[test]
    fn reads_of_the_api_share_a_connection() {
        use std::io::{BufRead, BufReader};
        use std::sync::atomic::AtomicUsize;
        // A server that counts its connections, and closes each after three answers.
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        let opened = Arc::new(AtomicUsize::new(0));
        let count = opened.clone();
        std::thread::spawn(move || {
            for mut c in l.incoming().flatten() {
                count.fetch_add(1, SeqCst);
                std::thread::spawn(move || {
                    let mut rd = BufReader::new(c.try_clone().unwrap());
                    for _ in 0..3 {
                        let mut first = String::new();
                        if rd.read_line(&mut first).unwrap_or(0) == 0 {
                            return;
                        }
                        let mut h = String::new();
                        while rd.read_line(&mut h).unwrap_or(0) > 0 && !h.trim().is_empty() {
                            h.clear();
                        }
                        let body = json!({"path": first.split_whitespace().nth(1)}).to_string();
                        let _ = write!(c, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len());
                    }
                });
            }
        });
        let rt = test_runtime(Api { base: crate::client::Url::parse(&format!("http://127.0.0.1:{port}")).unwrap(), token: None, tls: None });
        // Seven reads: each answered, the fourth and the seventh on a new connection.
        for i in 0..7 {
            assert_eq!(rt.get(&format!("/api/v1/thing/{i}")), Some(json!({"path": format!("/api/v1/thing/{i}")})), "read {i}");
        }
        assert_eq!(opened.load(SeqCst), 3);
        // One kept for long is not trusted (where the clock goes back that far).
        if crate::client::long_unused(&rt.api) {
            assert!(rt.get("/api/v1/thing/8").is_some());
            assert_eq!(opened.load(SeqCst), 4);
        }
        // No server: no answer, and the next read tries again.
        let nowhere = test_runtime(Api { base: crate::client::Url::parse("http://127.0.0.1:1").unwrap(), token: None, tls: None });
        assert_eq!((nowhere.get("/x"), nowhere.get("/x")), (None, None));
    }

    /// A pod kib finds at its init containers when it starts again: taken back there, by what
    /// runs and what is done.
    #[test]
    fn a_pod_is_taken_back_at_its_init_containers() {
        let done = |code: i64| json!({"terminated": {"exitCode": code, "startedAt": "2026-01-01T00:00:00Z", "finishedAt": "2026-01-01T00:00:01Z"}});
        let running = json!({"running": {"startedAt": "2026-01-01T00:00:00Z"}});
        let pod = |wait: Value, migrate: Value, proxy_started: bool| json!({"metadata": {"name": "p", "namespace": "ns", "uid": "u"},
            "spec": {"initContainers": [{"name": "wait"}, {"name": "migrate"}, {"name": "proxy", "restartPolicy": "Always"}], "containers": [{"name": "app"}]},
            "status": {"phase": "Pending", "containerStatuses": [{"name": "app", "restartCount": 0, "state": {"waiting": {"reason": "PodInitializing"}}}],
                "initContainerStatuses": [{"name": "wait", "restartCount": 0, "state": wait}, {"name": "migrate", "restartCount": 0, "state": migrate},
                    {"name": "proxy", "restartCount": 0, "started": proxy_started, "state": {"waiting": {"reason": "PodInitializing"}}}]}});
        let dir = PathBuf::from("/nonexistent/u");
        let look = |p: &Value, runs: &[&str]| {
            let sb = restored(&Kept::new(p.clone()), 7, &dir);
            let pids = runs.iter().map(|n| (n.to_string(), 1u32)).collect();
            (starting(&sb, p, &pids), inits_done(&sb, p))
        };
        // The second runs, the first done: taken back, still to initialize.
        assert_eq!(look(&pod(done(0), running.clone(), false), &["migrate"]), (true, false));
        // Said running, but nothing of it is here (its image was being pulled, or the node was
        // started again): from the start.
        assert_eq!(look(&pod(done(0), running.clone(), false), &[]), (false, false));
        // All done and the sidecar runs: only its containers are left to start.
        assert_eq!(look(&pod(done(0), done(0), true), &["proxy"]), (true, true));
        assert_eq!(look(&pod(done(0), done(0), false), &["proxy"]), (true, false));
        assert_eq!(look(&pod(done(0), done(1), true), &["proxy"]), (true, false));
    }

    /// A pod taken back whose container waits (a Secret that is not there) was said to run, though it
    /// never did; one whose container ran before does.
    #[test]
    fn a_pod_that_never_ran_is_still_pending_once_taken_back() {
        let dir = std::env::temp_dir().join(format!("kib-never-{}", util::hex(&util::random(6))));
        let rt = test_runtime_in(dir.clone(), Api { base: crate::client::Url::parse("http://127.0.0.1:1").unwrap(), token: None, tls: None });
        for (last, phase) in [(json!({}), "Pending"), (Value::Null, "Pending"), (json!({"terminated": {"exitCode": 1}}), "Running")] {
            // A static pod's: what is reported of it is kept in a file.
            let pod = json!({"metadata": {"name": "p", "namespace": "ns", "uid": "u", "annotations": {"kubernetes.io/config.source": "file"}}, "spec": {"containers": [{"name": "c"}]},
                "status": {"phase": "Pending", "containerStatuses": [{"name": "c", "restartCount": 0, "state": {"waiting": {"reason": "CreateContainerConfigError"}}, "lastState": last}]}});
            let sb = restored(&Kept::new(pod), 7, &dir.join("pods/u"));
            *lock(&sb.phase) = "Running".into();
            report(&rt, &sb);
            let said: Value = serde_json::from_str(&fs::read_to_string(dir.join("pods/u/kib/status.json")).unwrap()).unwrap();
            assert_eq!((said["phase"].as_str(), &said["containerStatuses"][0]["lastState"]), (Some(phase), &if last.is_null() { json!({}) } else { last }));
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// An API that cannot say whether an optional ConfigMap is there: the pod waits, rather than
    /// starting without it; and what a running one has of it stays.
    #[test]
    fn an_optional_source_not_read_is_not_absent() {
        use std::io::{BufRead, BufReader};
        use std::sync::atomic::AtomicU16;
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        let code = Arc::new(AtomicU16::new(503));
        let reads = Arc::new(AtomicU16::new(0));
        let (now, count) = (code.clone(), reads.clone());
        std::thread::spawn(move || {
            for mut c in l.incoming().flatten() {
                count.fetch_add(1, SeqCst);
                let mut rd = BufReader::new(c.try_clone().unwrap());
                let (mut first, mut h) = (String::new(), String::new());
                let _ = rd.read_line(&mut first);
                while rd.read_line(&mut h).unwrap_or(0) > 0 && !h.trim().is_empty() {
                    h.clear();
                }
                // `cm` is what the test makes of it; `other`, always there.
                let code = if first.contains("/configmaps/cm ") { now.load(SeqCst) } else { 200 };
                let body = json!({"data": {"k": first.split_whitespace().nth(1)}, "items": []}).to_string();
                let _ = write!(c, "HTTP/1.1 {code} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            }
        });
        let rt = test_runtime(Api { base: crate::client::Url::parse(&format!("http://127.0.0.1:{port}")).unwrap(), token: None, tls: None });
        let d = std::env::temp_dir().join(format!("kib-optional-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        let volume = |n: &str, cm: &str| json!({"name": n, "configMap": {"name": cm, "optional": true}});
        let pod = json!({"metadata": {"name": "p", "namespace": "ns", "uid": "u"}, "spec": {"volumes": [volume("a", "cm"),
            {"name": "b", "projected": {"sources": [{"configMap": {"name": "cm", "optional": true}}]}}, volume("c", "other")]}});
        let c = json!({"name": "c", "envFrom": [{"configMapRef": {"name": "cm", "optional": true}}], "env": [{"name": "K", "valueFrom": {"configMapKeyRef": {"name": "cm", "key": "k", "optional": true}}}]});
        let has = |v: &str| d.join("vol").join(v).join("k").exists();
        for bad in [500, 503, 403] {
            code.store(bad, SeqCst);
            let e = rt.volumes(&pod, &d, None, &|| false).unwrap_err();
            assert!(e.contains(&bad.to_string()), "{e}");
            assert!(rt.environment(&pod, &c, "10.0.0.1").is_err());
        }
        // Absent for sure: empty volumes, and no variable.
        code.store(404, SeqCst);
        rt.volumes(&pod, &d, None, &|| false).unwrap();
        assert_eq!([has("a"), has("b"), has("c")], [false, false, true]);
        assert!(!rt.environment(&pod, &c, "10.0.0.1").unwrap().iter().any(|(k, _)| k == "K" || k == "k"));
        // There since; then not to be read again: it stays, and the volumes after it are refreshed.
        code.store(200, SeqCst);
        rt.volumes(&pod, &d, Some(&Default::default()), &|| false).unwrap();
        assert_eq!([has("a"), has("b"), has("c")], [true, true, true]);
        assert!(rt.environment(&pod, &c, "10.0.0.1").unwrap().iter().any(|(k, _)| k == "K"));
        code.store(503, SeqCst);
        fs::remove_dir_all(d.join("vol/c")).unwrap();
        fs::create_dir_all(d.join("vol/c")).unwrap();
        rt.volumes(&pod, &d, Some(&Default::default()), &|| false).unwrap();
        assert_eq!([has("a"), has("b"), has("c")], [true, true, true]);
        // A round reads `cm` and `other` once each, for however many volumes and pods; the next one, again.
        for status in [200, 503] {
            code.store(status, SeqCst);
            for _ in 0..2 {
                let (round, before) = (Round::default(), reads.load(SeqCst));
                for _ in 0..3 {
                    rt.volumes(&pod, &d, Some(&round), &|| false).unwrap();
                }
                assert_eq!(reads.load(SeqCst) - before, 2);
                // What they were made from is known, unless a part of it could not be read.
                let from = round.from.take();
                assert_eq!(from.as_ref().map(Vec::len), (status == 200).then_some(3));
                let text = |p: &str| rt.text(p);
                for (path, print) in from.iter().flatten() {
                    assert!(round.same(path, *print, || text(path)) && !round.same(path, print + 1, || text(path)));
                    assert!(Round::default().same(path, *print, || text(path)), "the same the next time");
                    assert!(!Round::default().same(path, *print, || Ok(None)) && !Round::default().same(path, *print, || Err("503".into())));
                }
                assert_eq!(reads.load(SeqCst) - before, if status == 200 { 5 } else { 2 });
                let before = reads.load(SeqCst) - 2;
                // One that lasts does not go by what it read long before.
                if status == 200 {
                    std::thread::sleep(Duration::from_millis(1050));
                    rt.volumes(&pod, &d, Some(&round), &|| false).unwrap();
                    assert_eq!(reads.load(SeqCst) - before, 4);
                }
            }
        }
        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn a_sandbox_holds_the_pod_the_runtime_holds() {
        let rt = test_runtime(Api { base: crate::client::Url::parse("http://127.0.0.1:1").unwrap(), token: None, tls: None });
        let pod = |labels: Value| Kept::new(json!({"metadata": {"name": "p", "namespace": "ns", "uid": "u1", "generation": 1, "labels": labels},
            "spec": {"containers": [{"name": "c", "image": "i"}]}}));
        let key = "pods/ns/p";
        let first = pod(json!({"a": "1"}));
        lock(&rt.pods).insert(key.into(), first.clone());
        let sb = new_box(key, &first, 7, None, PathBuf::from("/nonexistent"), Some("10.90.0.7".into()));
        lock(&rt.boxes).insert(key.into(), sb.clone());
        assert!(Arc::ptr_eq(&lock(&sb.pod), &first));
        // The pod changes (its labels: no new generation): the running sandbox has the new one, the same.
        let second = pod(json!({"a": "2"}));
        lock(&rt.pods).insert(key.into(), second.clone());
        rt.reconcile(key);
        assert!(Arc::ptr_eq(&lock(&sb.pod), &second));
        assert_eq!(sb.pod()["metadata"]["labels"]["a"], "2");
        // Nothing else moved: it runs on, and no status was asked for.
        assert!(lock(&rt.boxes).contains_key(key) && !sb.stop.load(SeqCst) && !sb.done.load(SeqCst));
        // Looked at once: nothing to do until another comes, or its Ready is not the one reported.
        let ready = |on: bool| {
            let mut v = (*second.read()).clone();
            v["status"]["conditions"] = json!([{"type": "Ready", "status": if on { "True" } else { "False" }}]);
            Kept::new(v)
        };
        assert!(sb.unchanged(&second) && !sb.unchanged(&first));
        let on = ready(true);
        assert!(!sb.unchanged(&on));
        lock(&rt.pods).insert(key.into(), on.clone());
        rt.reconcile(key);
        assert!(sb.unchanged(&on), "nothing reported yet");
        sb.reported_ready.store(2, SeqCst);
        assert!(sb.unchanged(&on));
        sb.reported_ready.store(1, SeqCst);
        assert!(!sb.unchanged(&on), "the API's Ready is not ours: reported again");
        sb.reported_ready.store(2, SeqCst);
        sb.done.store(true, SeqCst);
        assert!(!sb.unchanged(&on));
        sb.done.store(false, SeqCst);
        // One with ephemeral containers, and one being deleted, are looked at every time.
        let mut eph = (*on.read()).clone();
        eph["spec"]["ephemeralContainers"] = json!([{"name": "e", "image": "i"}]);
        let eph = Kept::new(eph);
        lock(&rt.pods).insert(key.into(), eph.clone());
        rt.reconcile(key);
        assert!(!sb.unchanged(&eph) && Arc::ptr_eq(&lock(&sb.pod), &eph));
        lock(&rt.pods).insert(key.into(), second.clone());
        rt.reconcile(key);
        assert!(sb.unchanged(&second));
        // Gathered: the same one still, with nothing to do for it either, and read as it was. The one
        // it was started with is let go when it asks for the same, else it stays.
        rt.gather(&sb, &second);
        assert!(sb.unchanged(&second) && Arc::ptr_eq(&lock(&rt.pods)[key], &lock(&sb.pod)));
        assert!(!Arc::ptr_eq(&second.read(), &second.read()), "read from its text");
        assert_eq!((&*sb.pod(), &*sb.began()), (&*pod(json!({"a": "2"})).read(), &*pod(json!({"a": "1"})).read()));
        *lock(&sb.began) = on.clone();
        rt.gather(&sb, &second);
        assert!(Arc::ptr_eq(&lock(&sb.began), &second));
        // Another version comes after: it is looked at, and held whole.
        lock(&rt.pods).insert(key.into(), on.clone());
        rt.reconcile(key);
        assert!(Arc::ptr_eq(&lock(&sb.pod), &on) && Arc::ptr_eq(&on.read(), &on.read()));
        lock(&rt.pods).insert(key.into(), second.clone());
        rt.reconcile(key);
        // The log server finds its container's log by the same pod.
        assert_eq!(rt.log("ns", "p", "c", false), Some((PathBuf::from("/nonexistent/pods/u1/c/c/log/console.log"), false)));
        assert_eq!(rt.log("ns", "p", "other", false), None);
    }

    #[test]
    fn an_exit_while_kib_was_down_is_told_not_run_again() {
        let dir = std::env::temp_dir().join(format!("kib-unseen-{}", util::hex(&util::random(6))));
        let mut rt = test_runtime(Api { base: crate::client::Url::parse("http://127.0.0.1:1").unwrap(), token: None, tls: None });
        Arc::get_mut(&mut rt).unwrap().dir = dir.clone();
        let began = "2026-12-19T10:00:00Z";
        let running = json!({"running": {"startedAt": began}});
        // Containers by their state in the API; `exits`: the codes their inits left.
        let pod = |uid: &str, policy: &str, states: &[&Value], exits: &[Option<&str>]| {
            let name = |i: usize| format!("c{i}");
            for (i, e) in exits.iter().enumerate() {
                let kib = dir.join("pods").join(uid).join("c").join(name(i)).join("kib");
                fs::create_dir_all(&kib).unwrap();
                if let Some(e) = e {
                    fs::write(kib.join("exit"), e).unwrap();
                }
            }
            fs::create_dir_all(dir.join("pods").join(uid).join("kib")).unwrap();
            json!({"metadata": {"name": uid, "namespace": "ns", "uid": uid},
                "spec": {"restartPolicy": policy, "hostNetwork": true, "containers": (0..states.len()).map(|i| json!({"name": name(i), "image": "i"})).collect::<Vec<_>>()},
                "status": {"phase": "Running", "containerStatuses": states.iter().enumerate().map(|(i, st)| json!({"name": name(i), "restartCount": 0, "ready": true,
                    "imageID": "sha256:1", "state": st, "lastState": {}})).collect::<Vec<_>>()}})
        };
        let taken = |p: &Value| ended_meanwhile(&restored(&Kept::new(p.clone()), 7, &dir.join("pods").join(s(&p["metadata"]["uid"]))), p);
        let done = json!({"terminated": {"exitCode": 0}});
        let waiting = json!({"waiting": {"reason": "ContainerCreating"}});
        // Over for good: told. To run again, its sandbox gone (nothing mounted): started anew.
        assert!(taken(&pod("a", "Never", &[&running, &done], &[Some("7"), Some("0")])));
        assert!(taken(&pod("b", "Never", &[&running], &[None]))); // killed outright
        assert!(taken(&pod("c", "OnFailure", &[&running], &[Some("0")])));
        assert!(taken(&pod("d", "Never", &[&waiting], &[Some("7")]))); // its start not reported either
        assert!(!taken(&pod("e", "OnFailure", &[&running], &[Some("7")])));
        assert!(!taken(&pod("f", "Always", &[&running], &[Some("0")])));
        assert!(!taken(&pod("g", "Never", &[&done, &waiting], &[Some("0"), None]))); // never ran
        // One waiting for its restart: its exit code is the one already told.
        let st = CState { state: waiting.clone(), last: done.clone(), restarts: 1, ..Default::default() };
        assert!(!ended_unseen(&st, &dir.join("pods/a/c/c0")));

        // Through a pod's life: the exit code told, the pod Failed.
        let p = Arc::new(pod("life", "Never", &[&running, &done], &[Some("7"), Some("0")]));
        let sb = restored(&Kept::new((*p).clone()), 0, &dir.join("pods/life")); // octet 0: no pod's
        live_through(&rt, &sb);
        let st = lock(&sb.main)[0].clone();
        let t = &st.state["terminated"];
        assert_eq!((t["exitCode"].as_i64(), s(&t["reason"]), s(&t["startedAt"])), (Some(7), "Error", began), "{}", st.state);
        assert!(util::epoch(s(&t["finishedAt"])) > util::epoch(began));
        assert_eq!((st.restarts, st.ready, st.image_id.as_str()), (0, false, "sha256:1"));
        assert_eq!(lock(&sb.phase).as_str(), "Failed");
        // And through an adoption.
        let p = pod("whole", "Never", &[&running, &done], &[Some("7"), Some("0")]);
        fs::write(dir.join("pods/whole/kib/octet"), "0").unwrap();
        rt.adopt_from(&[p.clone()], false);
        let begun = Instant::now();
        while !lock(&rt.finished).contains("whole") && begun.elapsed() < Duration::from_secs(20) {
            std::thread::sleep(Duration::from_millis(5));
        }
        // The API's list, still saying Running, does not start it again.
        rt.sync("pods/ns/whole", Some(p));
        assert!(lock(&rt.finished).contains("whole") && lock(&rt.boxes).is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_pod_started_anew_after_the_machine_stopped_counts_a_restart() {
        let dir = std::env::temp_dir().join(format!("kib-stop-{}", util::hex(&util::random(6))));
        let ran = json!({"running": {"startedAt": "2026-12-22T16:54:44Z"}});
        let waits = json!({"waiting": {"reason": "CrashLoopBackOff"}});
        let done = json!({"terminated": {"exitCode": 0, "reason": "Completed"}});
        let failed = json!({"terminated": {"exitCode": 3, "reason": "Error"}});
        let st = |name: &str, n: u64, state: &Value, last: &Value| json!({"name": name, "restartCount": n, "state": state, "lastState": last, "containerID": format!("crun://{name}")});
        let status = json!({"phase": "Running", "initContainerStatuses": [st("init", 0, &done, &json!({}))],
            // Not in the spec's order, as a kubelet before kib may have left them.
            "containerStatuses": [st("crash", 3, &waits, &failed), st("new", 0, &json!({"waiting": {"reason": "ContainerCreating"}}), &json!({})), st("web", 2, &ran, &json!({}))]});
        let pod = |status: Value| Arc::new(json!({"metadata": {"name": "p", "namespace": "ns", "uid": "u"}, "status": status,
            "spec": {"initContainers": [{"name": "init"}], "containers": [{"name": "web"}, {"name": "crash"}, {"name": "new"}]}}));
        let begun = |p: &Arc<Value>| {
            let sb = new_box("pods/ns/p", &Kept::new((**p).clone()), 7, None, dir.clone(), Some("10.90.0.7".into()));
            count_the_stop(&sb, p);
            sb
        };
        let counts = |sb: &Sandbox| (lock(&sb.init).iter().map(|c| c.restarts).collect::<Vec<_>>(), lock(&sb.main).iter().map(|c| c.restarts).collect::<Vec<_>>());
        let sb = begun(&pod(status.clone()));
        assert_eq!(counts(&sb), (vec![1], vec![3, 3, 0]));
        {
            let l = lock(&sb.main);
            let t = &l[0].last["terminated"];
            assert_eq!((t["exitCode"].as_i64(), s(&t["reason"]), s(&t["startedAt"]), s(&t["containerID"])), (Some(255), "Unknown", "2026-12-22T16:54:44Z", "crun://web"), "{t}");
            assert_eq!((&l[1].last, l[2].last["terminated"].is_null()), (&failed, true));
            // Started again, not said to run nor to be ready before it does.
            assert!(l.iter().all(|c| !c.ready && !c.started && c.state["running"].is_null()));
        }
        assert_eq!(lock(&sb.init)[0].last, done);
        // A pod never started: nothing to count.
        assert_eq!(counts(&begun(&pod(Value::Null))), (vec![0], vec![0, 0, 0]));
        // A static pod, whose manifest has no status: from the one kept beside it.
        keep_status(&dir, &status);
        assert_eq!(counts(&begun(&pod(Value::Null))), (vec![1], vec![3, 3, 0]));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn sidecars_are_followed_after_a_restart_of_kib() {
        use std::os::unix::process::ExitStatusExt;
        let dir = std::env::temp_dir().join(format!("kib-sidecars-{}", util::hex(&util::random(6))));
        let mut rt = test_runtime(Api { base: crate::client::Url::parse("http://127.0.0.1:1").unwrap(), token: None, tls: None });
        Arc::get_mut(&mut rt).unwrap().dir = dir.clone();
        let running = json!({"running": {"startedAt": "2026-12-19T10:00:00Z"}});
        let pod = |uid: &str, policy: &str| {
            for c in ["side", "main"] {
                fs::create_dir_all(dir.join("pods").join(uid).join("c").join(c).join("kib")).unwrap();
            }
            fs::create_dir_all(dir.join("pods").join(uid).join("kib")).unwrap();
            let status = |name: &str| json!([{"name": name, "restartCount": 0, "ready": true, "started": true, "state": running, "lastState": {}}]);
            Arc::new(json!({"metadata": {"name": uid, "namespace": "ns", "uid": uid},
                "spec": {"restartPolicy": policy, "hostNetwork": true, "initContainers": [{"name": "side", "image": "i", "restartPolicy": "Always"}], "containers": [{"name": "main", "image": "i"}]},
                "status": {"phase": "Running", "initContainerStatuses": status("side"), "containerStatuses": status("main")}}))
        };
        // The sandbox as adopt_from makes it, octet 0: no pod's.
        let adopted = |p: &Arc<Value>, pids: &[(&str, u32)]| {
            let sb = restored(&Kept::new((**p).clone()), 0, &dir.join("pods").join(s(&p["metadata"]["uid"])));
            sb.initialized.store(true, SeqCst);
            *lock(&sb.pids) = pids.iter().map(|(n, pid)| (n.to_string(), *pid)).collect();
            sb
        };
        let exit = |uid: &str, c: &str, code: &str| fs::write(dir.join("pods").join(uid).join("c").join(c).join("kib/exit"), code).unwrap();
        let until = |what: &str, f: &dyn Fn() -> bool| {
            let begun = Instant::now();
            while !f() {
                assert!(begun.elapsed() < Duration::from_secs(20), "{what}");
                std::thread::sleep(Duration::from_millis(5));
            }
        };
        let sleep = || Command::new("sleep").arg("100").spawn().unwrap();

        // Both run: the sidecar is there for exec, and gets SIGTERM once the container is done.
        let p = pod("runs", "Never");
        let (mut side, mut main) = (sleep(), sleep());
        let sb = adopted(&p, &[("side", side.id()), ("main", main.id())]);
        std::thread::scope(|scope| {
            let life = scope.spawn(|| live_through(&rt, &sb));
            until("followed", &|| !lock(&sb.init)[0].id.is_empty() && !lock(&sb.main)[0].id.is_empty());
            assert_eq!(lock(&sb.pids).get("side"), Some(&side.id()));
            assert!(side.try_wait().unwrap().is_none());
            exit("runs", "side", "0");
            exit("runs", "main", "0");
            main.kill().unwrap();
            life.join().unwrap();
        });
        // Reaped by kib itself or here: when here, its signal shows.
        if let Ok(st) = side.wait() {
            assert_eq!(st.signal(), Some(libc::SIGTERM));
        }
        let _ = main.wait();
        let st = lock(&sb.init)[0].clone();
        assert_eq!((st.state["terminated"]["exitCode"].as_i64(), st.restarts, st.ready), (Some(0), 0, false), "{}", st.state);
        assert_eq!(lock(&sb.phase).as_str(), "Succeeded");

        // The sidecar ended while kib was down, the container runs on: told, then to be run again.
        let p = pod("ended", "Always");
        exit("ended", "side", "7");
        let mut main = sleep();
        let sb = adopted(&p, &[("main", main.id())]);
        std::thread::scope(|scope| {
            let life = scope.spawn(|| live_through(&rt, &sb));
            until("its end told", &|| lock(&sb.init)[0].restarts == 1);
            assert_eq!(lock(&sb.init)[0].last["terminated"]["exitCode"], 7);
            assert_eq!(lock(&sb.main)[0].restarts, 0);
            assert!(main.try_wait().unwrap().is_none());
            sb.stop.store(true, SeqCst);
            main.kill().unwrap();
            life.join().unwrap();
        });
        let _ = main.wait();

        // All over while kib was down: the sidecar's exit code told, and it is not run again.
        let p = pod("over", "Never");
        exit("over", "side", "7");
        exit("over", "main", "0");
        let sb = adopted(&p, &[]);
        assert!(ended_meanwhile(&sb, &p));
        live_through(&rt, &sb);
        let st = lock(&sb.init)[0].clone();
        assert_eq!((st.state["terminated"]["exitCode"].as_i64(), st.restarts), (Some(7), 0), "{}", st.state);
        assert_eq!(lock(&sb.phase).as_str(), "Succeeded");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_pod_is_over_with_the_last_of_its_containers() {
        let dir = std::env::temp_dir().join(format!("kib-two-{}", util::hex(&util::random(6))));
        let rt = test_runtime_in(dir.clone(), Api { base: crate::client::Url::parse("http://127.0.0.1:1").unwrap(), token: None, tls: None });
        let its = dir.join("pods/two");
        fs::create_dir_all(its.join("kib")).unwrap();
        let status: Vec<Value> = ["a", "b"].iter().map(|c| {
            fs::create_dir_all(its.join("c").join(c).join("kib")).unwrap();
            json!({"name": c, "restartCount": 0, "ready": true, "started": true, "state": {"running": {"startedAt": "2026-12-19T10:00:00Z"}}, "lastState": {}})
        }).collect();
        let sb = restored(&Kept::new(json!({"metadata": {"name": "two", "namespace": "ns", "uid": "two"},
            "spec": {"restartPolicy": "Never", "hostNetwork": true, "containers": [{"name": "a", "image": "i"}, {"name": "b", "image": "i"}]},
            "status": {"phase": "Running", "containerStatuses": status}})), 0, &its);
        sb.initialized.store(true, SeqCst);
        let mut both: Vec<_> = ["a", "b"].iter().map(|c| (c, Command::new("sleep").arg("100").spawn().unwrap())).collect();
        *lock(&sb.pids) = both.iter().map(|(c, p)| (c.to_string(), p.id())).collect();
        rt.clone().live(sb.clone(), From::Found);
        // The code each of the two ended with, and whether the pod is over.
        let seen = |sb: &Sandbox| {
            let codes: Vec<_> = lock(&sb.main).iter().map(|st| st.state["terminated"]["exitCode"].as_i64()).collect();
            (codes[0], codes[1], sb.done.load(SeqCst))
        };
        let mut ends = |i: usize, code: &str| {
            let (c, p) = &mut both[i];
            fs::write(its.join("c").join(c).join("kib/exit"), code).unwrap();
            p.kill().unwrap();
        };
        ends(1, "3");
        assert!(within(LONG, || seen(&sb) == (None, Some(3), false)), "{:?}", seen(&sb));
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!((seen(&sb), lock(&sb.phase).as_str()), ((None, Some(3), false), "Running"));
        ends(0, "0");
        assert!(within(LONG, || seen(&sb) == (Some(0), Some(3), true)), "{:?}", seen(&sb));
        assert_eq!(lock(&sb.phase).as_str(), "Failed");
        both.iter_mut().for_each(|(_, p)| drop(p.wait()));
        let _ = fs::remove_dir_all(&dir);
    }

    /// Asked to stop, a container that does not is killed when the grace period is over, not before;
    /// one that does is left alone.
    #[test]
    fn a_container_that_does_not_stop_is_killed_after_the_grace_period() {
        let dir = std::env::temp_dir().join(format!("kib-grace-{}", util::hex(&util::random(6))));
        let rt = test_runtime_in(dir.clone(), Api { base: crate::client::Url::parse("http://127.0.0.1:1").unwrap(), token: None, tls: None });
        for (grace, both) in [(1u64, true), (0, false)] {
            let pod = json!({"metadata": {"name": "p", "namespace": "ns", "uid": "p"}, "spec": {"terminationGracePeriodSeconds": grace, "containers": [{"name": "deaf"}, {"name": "good"}]}});
            let sb = new_box("pods/ns/p", &Kept::new(pod.clone()), 7, None, dir.join("pods/p"), Some("10.90.0.7".into()));
            let file = dir.join("ready");
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).unwrap();
            let mut deaf = Command::new("sh").args(["-c", &format!("trap '' TERM; echo > {}; while :; do sleep 0.05; done", file.display())]).spawn().unwrap();
            let mut good = lasting();
            assert!(within(LONG, || file.exists()));
            *lock(&sb.pids) = [("deaf", deaf.id()), ("good", good.id())].into_iter().filter(|(n, _)| both || *n == "deaf").map(|(n, p)| (n.to_string(), p)).collect();
            let begun = Instant::now();
            terminate(&rt, &sb, Some(&pod));
            // Reaped by whoever comes first, the wait for its end or this one: gone in any case.
            let gone = |pid: u32| !Path::new(&format!("/proc/{pid}")).exists();
            if both {
                assert!(within(Duration::from_millis(700), || gone(good.id())), "asked at once");
                assert!(!gone(deaf.id()));
            }
            // Its end is waited for by the test too, should nobody else reap it.
            let limit = Duration::from_secs(grace);
            while !gone(deaf.id()) && deaf.try_wait().is_ok_and(|st| st.is_none()) {
                assert!(begun.elapsed() < limit + LONG, "it goes on");
                std::thread::sleep(Duration::from_millis(5));
            }
            assert!(begun.elapsed() >= limit, "{:?}", begun.elapsed());
            let _ = good.kill();
            let _ = good.wait();
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// The life of a pod found running, to its end.
    fn live_through(rt: &Arc<Runtime>, sb: &Arc<Sandbox>) {
        rt.clone().live(sb.clone(), From::Found);
        while !sb.done.load(SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// The probes of a container, to its end.
    fn probes(rt: &Runtime, sb: &Sandbox, c: &Value, its: u32, since: Duration) {
        let prober = Some(Prober::new(sb, c, 0, false, "127.0.0.1".into(), since));
        Started { its: Followed::new(its), at: util::now(), prober, fresh: None }.follow(rt, sb);
    }

    /// A container's process, for as long as it is not killed.
    fn lasting() -> std::process::Child {
        Command::new("sleep").arg("600").spawn().unwrap()
    }

    /// Whatever certificate the server has, by the cheap key exchange; one that lacks it is probed
    /// all the same.
    #[test]
    fn an_https_probe_costs_little() {
        use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
        use rustls::NamedGroup::{secp256r1, X25519};
        let (cert, key) = crate::pki::self_signed("app", &[], &["elsewhere".into()], 3600).unwrap();
        let rt = test_runtime(Api { base: crate::client::Url::parse("http://127.0.0.1:1").unwrap(), token: None, tls: None });
        let pod = json!({"metadata": {"name": "p", "namespace": "ns", "uid": "u1"}, "spec": {"containers": [{"name": "c"}]}});
        let sb = new_box("pods/ns/p", &Kept::new(pod), 7, None, PathBuf::from("/nonexistent"), Some("127.0.0.1".into()));
        for (has, status, passes) in [(None, 200, true), (None, 503, false), (Some(secp256r1), 200, true)] {
            let mut p = rustls::crypto::CryptoProvider::clone(&crate::client::provider());
            p.kx_groups.retain(|g| has.is_none_or(|h| g.name() == h));
            let chain = CertificateDer::pem_slice_iter(cert.as_bytes()).collect::<Result<_, _>>().unwrap();
            let cfg = rustls::ServerConfig::builder_with_provider(Arc::new(p)).with_safe_default_protocol_versions().unwrap()
                .with_no_client_auth().with_single_cert(chain, PrivateKeyDer::from_pem_slice(key.as_bytes()).unwrap()).unwrap();
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let p = probe(&json!({"httpGet": {"port": l.local_addr().unwrap().port(), "scheme": "HTTPS"}, "timeoutSeconds": 5}), &json!({})).unwrap();
            let server = std::thread::spawn(move || {
                let mut s = rustls::StreamOwned::new(rustls::ServerConnection::new(Arc::new(cfg)).unwrap(), l.accept().unwrap().0);
                let _ = s.read(&mut [0; 1024]);
                write!(s, "HTTP/1.1 {status} X\r\nContent-Length: 0\r\n\r\n").unwrap();
                s.conn.negotiated_key_exchange_group().unwrap().name()
            });
            assert_eq!(check(&rt, &sb, "c", "127.0.0.1", &p.check, p.timeout), passes);
            assert_eq!(server.join().unwrap(), has.unwrap_or(X25519));
        }
    }

    #[test]
    fn a_server_soon_up_is_ready_soon() {
        let rt = test_runtime(Api { base: crate::client::Url::parse("http://127.0.0.1:1").unwrap(), token: None, tls: None });
        // A port nobody listens on yet, then a server there 200 ms after the container started.
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        for kind in ["readinessProbe", "startupProbe"] {
            let mut c = json!({"name": "c", "image": "i"});
            c[kind] = json!({"tcpSocket": {"port": port}, "periodSeconds": 10, "failureThreshold": 2}); // the quick looks' misses do not count
            let pod = Arc::new(json!({"metadata": {"name": "p", "namespace": "ns", "uid": "u1"}, "spec": {"containers": [c.clone()]}}));
            let sb = new_box("pods/ns/p", &Kept::new((*pod).clone()), 7, None, PathBuf::from("/nonexistent"), Some("10.90.0.7".into()));
            let mut container = lasting();
            let its = container.id();
            let begun = Instant::now();
            std::thread::scope(|scope| {
                let c = &c;
                scope.spawn(|| probes(&rt, &sb, c, its, Duration::ZERO));
                std::thread::sleep(Duration::from_millis(200));
                assert!(!lock(&sb.main)[0].ready);
                let server = std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
                while !lock(&sb.main)[0].ready && begun.elapsed() < Duration::from_secs(9) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                container.kill().unwrap();
                drop(server);
            });
            assert!(lock(&sb.main)[0].ready && begun.elapsed() < Duration::from_secs(2), "{kind}: {:?}", begun.elapsed());
        }
        // Quick looks: none for exec, for several successes, nor for a container taken back over.
        let of = |v: Value, since| Eager::new(probe(&v, &json!({})).as_ref(), since).next.is_some();
        let tcp = json!({"tcpSocket": {"port": 80}});
        assert!(of(tcp.clone(), Duration::ZERO) && !of(tcp, Duration::from_secs(5)));
        assert!(!of(json!({"exec": {"command": ["true"]}}), Duration::ZERO));
        assert!(!of(json!({"tcpSocket": {"port": 80}, "successThreshold": 2}), Duration::ZERO));
        // Never before a regular look has failed, further and further apart, over after a minute.
        let mut e = Eager::new(probe(&json!({"tcpSocket": {"port": 80}}), &json!({})).as_ref(), Duration::ZERO);
        assert!(!e.due(Duration::from_secs(5)) && e.wait(Duration::ZERO).is_none());
        e.missed(Duration::from_millis(1));
        assert!(e.due(Duration::from_millis(11)) && !e.due(Duration::from_millis(10)));
        for _ in 0..30 {
            e.missed(Duration::from_secs(2));
        }
        assert_eq!(e.next, Some(Duration::from_secs(3)));
        e.missed(Duration::from_secs(60));
        assert!(!e.due(Duration::from_secs(90)));
    }

    #[test]
    fn volumes_beside_the_network_are_the_quick_ones() {
        let with = |v: Value| quick_volumes(&json!({"spec": {"volumes": v}}));
        assert!(quick_volumes(&json!({"spec": {}})) && with(json!([{"name": "a", "emptyDir": {}}, {"name": "b", "projected": {"sources": []}}])));
        assert!(!with(json!([{"name": "a", "emptyDir": {}}, {"name": "b", "persistentVolumeClaim": {"claimName": "c"}}])));
        assert!(!with(json!([{"name": "a", "image": {"reference": "i"}}])) && !with(json!([{"name": "a", "hostPath": {"path": "/"}}])));
    }

    #[test]
    fn probes_and_the_deadline_end_when_told() {
        let rt = test_runtime(Api { base: crate::client::Url::parse("http://127.0.0.1:1").unwrap(), token: None, tls: None });
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let c = json!({"name": "c", "image": "i", "readinessProbe": {"tcpSocket": {"port": l.local_addr().unwrap().port()}, "periodSeconds": 1}});
        let pod = |deadline: Value| Kept::new(json!({"metadata": {"name": "p", "namespace": "ns", "uid": "u1"}, "spec": {"activeDeadlineSeconds": deadline, "containers": [c.clone()]}}));
        // Ten containers end 30 ms after their first probe passed: their probes, between two looks, are
        // over at once (left to their next look, each would take some 70 ms more).
        let mut waited = Duration::ZERO;
        for _ in 0..10 {
            let sb = new_box("pods/ns/p", &pod(Value::Null), 7, None, PathBuf::from("/nonexistent"), Some("10.90.0.7".into()));
            let mut container = lasting();
            let its = container.id();
            let mut t = Instant::now();
            std::thread::scope(|scope| {
                scope.spawn(|| probes(&rt, &sb, &c, its, Duration::ZERO));
                let begun = Instant::now();
                while !lock(&sb.main)[0].ready && begun.elapsed() < Duration::from_secs(10) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                assert!(lock(&sb.main)[0].ready);
                std::thread::sleep(Duration::from_millis(30));
                t = Instant::now();
                container.kill().unwrap();
            });
            waited += t.elapsed();
        }
        assert!(waited < Duration::from_millis(350), "{waited:?}");
        // Taken back over (started an hour ago), a container with a 60 s initial delay is probed
        // at once; and ready already, it stays so meanwhile.
        let slow = json!({"name": "c", "image": "i", "readinessProbe": {"tcpSocket": {"port": l.local_addr().unwrap().port()}, "initialDelaySeconds": 60, "periodSeconds": 1}});
        for was_ready in [false, true] {
            let sb = new_box("pods/ns/p", &pod(Value::Null), 7, None, PathBuf::from("/nonexistent"), Some("10.90.0.7".into()));
            lock(&sb.main)[0].ready = was_ready;
            let mut container = lasting();
            let its = container.id();
            std::thread::scope(|scope| {
                scope.spawn(|| probes(&rt, &sb, &slow, its, Duration::from_secs(3600)));
                let begun = Instant::now();
                while !lock(&sb.main)[0].ready && begun.elapsed() < Duration::from_secs(5) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                assert!(lock(&sb.main)[0].ready, "probed at once, not after its delay");
                container.kill().unwrap();
            });
        }
        // The deadline's watch of a pod that is done, likewise.
        let sb = new_box("pods/ns/p", &pod(json!(3600)), 7, None, PathBuf::from("/nonexistent"), Some("10.90.0.7".into()));
        let mut t = Instant::now();
        std::thread::scope(|scope| {
            let watch = scope.spawn(|| deadline(&sb));
            std::thread::sleep(Duration::from_millis(30));
            *lock(&sb.phase) = "Succeeded".into();
            t = Instant::now();
            watch.thread().unpark();
        });
        assert!(t.elapsed() < Duration::from_millis(150), "{:?}", t.elapsed());
        assert!(!sb.stop.load(SeqCst) && lock(&sb.failure).is_none());
        // A pod past its deadline is failed and stopped.
        let sb = new_box("pods/ns/p", &pod(json!(2)), 7, None, PathBuf::from("/nonexistent"), Some("10.90.0.7".into()));
        *lock(&sb.started_at) = util::stamp(util::unix() - 10);
        deadline(&sb);
        assert!(sb.stop.load(SeqCst));
        assert_eq!(lock(&sb.failure).clone().unwrap().0, "DeadlineExceeded");
        // One given while the containers run is watched from then on, and shortened, looked at again.
        let sb = new_box("pods/ns/p", &pod(Value::Null), 7, None, PathBuf::from("/nonexistent"), Some("10.90.0.7".into()));
        *lock(&sb.started_at) = util::stamp(util::unix() - 10);
        *lock(&sb.deadline) = Watch::Unneeded;
        watch_deadline(&sb);
        assert!(matches!(*lock(&sb.deadline), Watch::Unneeded), "none asked, none watched");
        for limit in [3600, 2] {
            *lock(&sb.pod) = pod(json!(limit));
            watch_deadline(&sb);
            assert!(matches!(*lock(&sb.deadline), Watch::By(_)));
            std::thread::sleep(Duration::from_millis(50));
            assert_eq!(sb.stop.load(SeqCst), limit == 2);
        }
        assert_eq!(lock(&sb.failure).clone().unwrap().0, "DeadlineExceeded");
    }
    /// A registry on the loopback with one image, app:v1, of one layer (the file `data`), sent in a
    /// hundred pieces with `pause` ms before each.
    struct SlowRegistry {
        port: u16,
        pause: Arc<std::sync::atomic::AtomicU64>,
        /// How many times the layer was asked for.
        asked: Arc<std::sync::atomic::AtomicUsize>,
        data: Vec<u8>,
    }

    impl SlowRegistry {
        fn start(pause: u64) -> SlowRegistry {
            use sha2::{Digest, Sha256};
            use std::io::{BufRead, BufReader};
            let data = util::random(1 << 20);
            let mut h = tar::Header::new_gnu();
            h.set_size(data.len() as u64);
            h.set_mode(0o644);
            h.set_uid(unsafe { libc::getuid() } as u64);
            h.set_gid(unsafe { libc::getgid() } as u64);
            let mut b = tar::Builder::new(Vec::new());
            b.append_data(&mut h, "data", &data[..]).unwrap();
            let layer = b.into_inner().unwrap();
            let sha = |b: &[u8]| format!("sha256:{}", util::hex(&Sha256::digest(b)));
            let config = br#"{"config": {}}"#.to_vec();
            let manifest = json!({"config": {"digest": sha(&config)},
                "layers": [{"digest": sha(&layer), "mediaType": "application/vnd.oci.image.layer.v1.tar", "size": layer.len()}]}).to_string().into_bytes();
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let r = SlowRegistry { port: l.local_addr().unwrap().port(), pause: Arc::new(pause.into()), asked: Default::default(), data };
            let (pause, asked) = (r.pause.clone(), r.asked.clone());
            let files = Arc::new([("manifests/v1".to_string(), manifest), (format!("blobs/{}", sha(&config)), config), (format!("blobs/{}", sha(&layer)), layer)]);
            std::thread::spawn(move || {
                for mut c in l.incoming().flatten() {
                    let (pause, asked, files) = (pause.clone(), asked.clone(), files.clone());
                    std::thread::spawn(move || {
                        let mut rd = BufReader::new(c.try_clone().unwrap());
                        let mut first = String::new();
                        let _ = rd.read_line(&mut first);
                        let mut h = String::new();
                        while rd.read_line(&mut h).unwrap_or(0) > 0 && !h.trim().is_empty() {
                            h.clear();
                        }
                        let path = first.split_whitespace().nth(1).unwrap_or("").trim_start_matches("/v2/app/");
                        let Some(i) = files.iter().position(|(p, _)| p == path) else { return };
                        let body = &files[i].1;
                        let _ = write!(c, "HTTP/1.1 200 OK\r\nDocker-Content-Digest: {}\r\nContent-Length: {}\r\n\r\n", sha(body), body.len());
                        let slow = i == 2;
                        if slow {
                            asked.fetch_add(1, SeqCst);
                        }
                        for piece in body.chunks(body.len().div_ceil(100)) {
                            if slow {
                                std::thread::sleep(Duration::from_millis(pause.load(SeqCst)));
                            }
                            if c.write_all(piece).is_err() {
                                return;
                            }
                        }
                    });
                }
            });
            r
        }

        fn image(&self) -> String {
            format!("127.0.0.1:{}/app:v1", self.port)
        }
    }

    /// A runtime in a directory of its own, for pulls, and the image's path in it without its extension.
    fn pulling_runtime(registry: &SlowRegistry) -> (Arc<Runtime>, PathBuf) {
        let dir = std::env::temp_dir().join(format!("kib-pull-{}", util::hex(&util::random(6))));
        let image = dir.join("images").join(oci::safe_name(&registry.image()));
        (test_runtime_in(dir, Api { base: crate::client::Url::parse("http://127.0.0.1:1").unwrap(), token: None, tls: None }), image)
    }

    fn with(image: &Path, extension: &str) -> PathBuf {
        PathBuf::from(format!("{}.{extension}", image.display()))
    }

    /// A pod of one container of the image. It goes no further than its pull: its environment
    /// needs a ConfigMap that is not there (CreateContainerConfigError).
    fn pulling_pod(rt: &Runtime, name: &str, image: &str) -> Arc<Sandbox> {
        let pod = Kept::new(json!({"metadata": {"name": name, "namespace": "ns", "uid": name}, "spec": {"enableServiceLinks": false,
            "containers": [{"name": "c", "image": image, "env": [{"name": "X", "valueFrom": {"configMapKeyRef": {"name": "none", "key": "x"}}}]}]}}));
        new_box(&format!("pods/ns/{name}"), &pod, 7, None, rt.dir.join("pods").join(name), Some("10.90.0.7".into()))
    }

    fn start_container(rt: &Arc<Runtime>, sb: &Arc<Sandbox>) -> std::thread::JoinHandle<()> {
        let (rt, sb) = (rt.clone(), sb.clone());
        std::thread::spawn(move || {
            let pod = sb.pod();
            assert!(run_container(&rt, &pod, &sb, &pod["spec"]["containers"][0], Kind::Main, 0, None).is_none());
        })
    }

    fn within(limit: Duration, done: impl Fn() -> bool) -> bool {
        let begun = Instant::now();
        while !done() && begun.elapsed() < limit {
            std::thread::sleep(Duration::from_millis(5));
        }
        done()
    }

    /// Far less than the slow pulls below take, far more than a pod needs to see that it stops.
    const AT_ONCE: Duration = Duration::from_secs(1);
    const LONG: Duration = Duration::from_secs(20);

    #[test]
    fn a_pod_deleted_during_its_pull_goes_at_once() {
        let registry = SlowRegistry::start(50);
        let (rt, image) = pulling_runtime(&registry);
        let a = pulling_pod(&rt, "a", &registry.image());
        let run = start_container(&rt, &a);
        assert!(within(LONG, || with(&image, "tmp").join("data").exists()), "the layer comes in");
        terminate(&rt, &a, None);
        assert!(within(AT_ONCE, || run.is_finished()), "the pod waits for the end of its pull");
        run.join().unwrap();
        // Not a pull that failed, and its turn is given back.
        assert!(!lock(&a.main)[0].state.to_string().contains("Pull"), "{}", lock(&a.main)[0].state);
        assert!(lock(&rt.pull_failures).is_empty());
        assert_eq!(*lock(&rt.pull_gate.n), (0, 0));
        // Nobody else wants it: given up, with nothing left that looks like the image.
        assert!(within(AT_ONCE, || !with(&image, "tmp").exists()), "the pull goes on for nobody");
        assert!(!with(&image, "root").exists() && !with(&image, "json").exists() && !with(&image, "digest").exists());
        // The next pod pulls it whole.
        registry.pause.store(0, SeqCst);
        let b = pulling_pod(&rt, "b", &registry.image());
        start_container(&rt, &b).join().unwrap();
        assert_eq!(lock(&b.main)[0].state["waiting"]["reason"], "CreateContainerConfigError");
        assert!(fs::read(with(&image, "root").join("data")).unwrap() == registry.data);
        assert_eq!(registry.asked.load(SeqCst), 2);
        let _ = fs::remove_dir_all(&rt.dir);
    }

    #[test]
    fn a_pull_goes_on_for_the_pods_that_still_wait_for_it() {
        let registry = SlowRegistry::start(50);
        let (rt, image) = pulling_runtime(&registry);
        let [a, b, c] = ["a", "b", "c"].map(|n| pulling_pod(&rt, n, &registry.image()));
        let pulls = start_container(&rt, &a);
        assert!(within(LONG, || with(&image, "tmp").join("data").exists()));
        let (waits, leaves) = (start_container(&rt, &b), start_container(&rt, &c));
        assert!(within(LONG, || lock(&rt.pull_gate.n).1 == 3));
        // One that waits for another's pull is deleted, then the one that began it.
        terminate(&rt, &c, None);
        assert!(within(AT_ONCE, || leaves.is_finished()), "a pod waits for another's pull though it stops");
        terminate(&rt, &a, None);
        assert!(within(AT_ONCE, || pulls.is_finished()), "the pod waits for the end of its pull");
        assert!(!waits.is_finished() && !with(&image, "root").exists());
        // The third has the image, of the one download.
        registry.pause.store(0, SeqCst);
        waits.join().unwrap();
        assert_eq!(lock(&b.main)[0].state["waiting"]["reason"], "CreateContainerConfigError");
        assert!(fs::read(with(&image, "root").join("data")).unwrap() == registry.data);
        assert_eq!(registry.asked.load(SeqCst), 1);
        assert_eq!(*lock(&rt.pull_gate.n), (0, 0));
        assert!(lock(&rt.pull_failures).is_empty());
        let _ = fs::remove_dir_all(&rt.dir);
    }

    #[test]
    fn a_pod_deleted_while_it_waits_its_turn_to_pull_goes_at_once() {
        let registry = SlowRegistry::start(0);
        let (rt, _) = pulling_runtime(&registry);
        lock(&rt.pull_gate.n).1 = OTHER_PULLS;
        let a = pulling_pod(&rt, "a", &registry.image());
        let run = start_container(&rt, &a);
        std::thread::sleep(Duration::from_millis(100));
        assert!(!run.is_finished());
        terminate(&rt, &a, None);
        assert!(within(AT_ONCE, || run.is_finished()), "the pod waits its turn though it stops");
        assert_eq!(*lock(&rt.pull_gate.n), (0, OTHER_PULLS));
        assert_eq!(registry.asked.load(SeqCst), 0);
        assert!(!lock(&a.main)[0].state.to_string().contains("Pull"));
        let _ = fs::remove_dir_all(&rt.dir);
    }

    #[test]
    fn a_pod_deleted_while_it_waits_its_turn_to_start_goes_at_once() {
        let registry = SlowRegistry::start(0);
        let (rt, _) = pulling_runtime(&registry);
        // Every place taken.
        let taken = Arc::new(Mutex::new(Vec::new()));
        while rt.line.free() {
            let taken = taken.clone();
            rt.line.enter("other", move |place| lock(&taken).push(place));
        }
        let a = pulling_pod(&rt, "a", &registry.image());
        rt.follow(a.clone(), false);
        std::thread::sleep(Duration::from_millis(100));
        assert!(!a.done.load(SeqCst) && !a.dir.exists());
        terminate(&rt, &a, None);
        assert!(within(AT_ONCE, || a.done.load(SeqCst)), "the pod waits its turn though it stops");
        assert!(!a.dir.exists() && registry.asked.load(SeqCst) == 0);
        lock(&taken).clear();
        let _ = fs::remove_dir_all(&rt.dir);
    }

    /// A pod found running, its container (a `sleep`) from the image `ran`, `image` being the one it
    /// has for it: the pod's life goes on in a thread. A container started anew goes no further than its pull, as `pulling_pod`'s.
    struct Swapped {
        rt: Arc<Runtime>,
        sb: Arc<Sandbox>,
        key: String,
        old: std::process::Child,
        life: Option<std::thread::JoinHandle<()>>,
    }

    impl Swapped {
        fn found(rt: &Arc<Runtime>, uid: &str, policy: &str, ran: &str, image: &str) -> Swapped {
            let dir = rt.dir.join("pods").join(uid);
            fs::create_dir_all(dir.join("c/c/kib")).unwrap();
            fs::create_dir_all(dir.join("kib")).unwrap();
            let pod = Kept::new(json!({"metadata": {"name": uid, "namespace": "ns", "uid": uid},
                "spec": {"restartPolicy": policy, "hostNetwork": true, "enableServiceLinks": false, "terminationGracePeriodSeconds": 5,
                    "containers": [{"name": "c", "image": image, "env": [{"name": "X", "valueFrom": {"configMapKeyRef": {"name": "none", "key": "x"}}}]}]},
                "status": {"phase": "Running", "containerStatuses": [{"name": "c", "image": ran, "imageID": format!("{ran}@sha256:1"), "containerID": "crun://x", "restartCount": 0,
                    "ready": true, "started": true, "state": {"running": {"startedAt": util::now()}}, "lastState": {}}]}}));
            let sb = restored(&pod, 0, &dir);
            sb.initialized.store(true, SeqCst);
            sb.grace.store(5, SeqCst);
            let old = Command::new("sleep").arg("100").spawn().unwrap();
            lock(&sb.pids).insert("c".into(), old.id());
            let key = sb.key.clone();
            lock(&rt.boxes).insert(key.clone(), sb.clone());
            lock(&rt.pods).insert(key.clone(), pod.clone());
            let (rt2, sb2) = (rt.clone(), sb.clone());
            let life = Some(std::thread::spawn(move || live_through(&rt2, &sb2)));
            let it = Swapped { rt: rt.clone(), sb, key, old, life };
            assert!(within(LONG, || !it.st().id.is_empty()));
            it
        }

        fn st(&self) -> CState {
            lock(&self.sb.main)[0].clone()
        }

        /// The pod's image changed, as the API says it.
        fn image(&self, image: &str) {
            let mut pod = Value::clone(&self.sb.pod());
            pod["spec"]["containers"][0]["image"] = json!(image);
            lock(&self.rt.pods).insert(self.key.clone(), Kept::new(pod));
            self.rt.reconcile(&self.key);
        }

        fn runs(&mut self) -> bool {
            lock(&self.sb.pids).contains_key("c") && self.old.try_wait().is_ok_and(|st| st.is_none())
        }

        fn over(mut self) {
            self.sb.stop.store(true, SeqCst);
            let _ = self.old.kill();
            let _ = self.old.wait();
            self.life.take().unwrap().join().unwrap();
        }
    }

    #[test]
    fn a_changed_image_replaces_the_container_that_runs() {
        let registry = SlowRegistry::start(20);
        let (rt, image) = pulling_runtime(&registry);
        let mut it = Swapped::found(&rt, "swap", "Never", "old:1", "old:1");
        it.rt.reconcile(&it.key);
        let pod = lock(&it.sb.pod).clone();
        assert!(it.sb.unchanged(&pod) && it.st().swap == image::Swap::No, "its own image: nothing to do");
        // The new one comes in while the container goes on, its image still the one it runs.
        it.image(&registry.image());
        assert!(within(LONG, || with(&image, "tmp").join("data").exists()), "pulled");
        assert!(it.runs() && it.st().restarts == 0);
        assert_eq!(image::ran(&it.st()), Some("old:1"));
        let pod = lock(&it.sb.pod).clone();
        assert!(!it.sb.unchanged(&pod), "looked at until it is done");
        // Then it is stopped, and one of the new image started at once, though its policy is Never.
        registry.pause.store(0, SeqCst);
        assert!(within(LONG, || it.st().state["waiting"]["reason"] == "CreateContainerConfigError"), "{}", it.st().state);
        assert!(!it.runs());
        let st = it.st();
        assert_eq!((st.restarts, st.streak, st.swap == image::Swap::No), (1, 0, true));
        assert_eq!(st.last["terminated"]["message"], "Container c definition changed, will be restarted");
        assert_eq!(registry.asked.load(SeqCst), 1, "pulled once");
        // The next image, asked for while this one cannot start, is tried without waiting; it cannot
        // be had, and the one after is not made to wait for that.
        it.image("127.0.0.1:1/none:1");
        assert!(within(Duration::from_secs(2), || it.st().state["waiting"]["reason"] == "ImagePullBackOff"), "{}", it.st().state);
        it.image(&registry.image());
        assert!(within(Duration::from_secs(2), || it.st().state["waiting"]["reason"] == "CreateContainerConfigError"), "{}", it.st().state);
        assert_eq!(it.st().restarts, 1);
        assert!(lock(&rt.pull_failures).is_empty());
        it.over();
        let _ = fs::remove_dir_all(&rt.dir);
    }

    #[test]
    fn an_image_that_cannot_be_had_stops_the_container_all_the_same() {
        let (rt, _) = pulling_runtime(&SlowRegistry::start(0));
        // Changed while kib was down: seen as the pod is taken back over.
        let mut it = Swapped::found(&rt, "bad", "Always", "old:1", "127.0.0.1:1/none:1");
        it.rt.reconcile(&it.key);
        assert!(within(LONG, || it.st().state["waiting"]["reason"] == "ImagePullBackOff"), "{}", it.st().state);
        assert!(!it.runs() && it.st().restarts == 1);
        assert_eq!(it.st().last["terminated"]["message"], "Container c definition changed, will be restarted");
        // What the status says ran is what did.
        assert_eq!(image::ran(&it.st()), Some("old:1"));
        it.over();
        let _ = fs::remove_dir_all(&rt.dir);
    }

    #[test]
    fn a_container_stopped_for_its_new_image_starts_again_though_kib_stopped_meanwhile() {
        let (rt, _) = pulling_runtime(&SlowRegistry::start(0));
        let it = Swapped::found(&rt, "mark", "Never", "old:1", "old:1");
        let (sb, cdir) = (it.sb.clone(), it.sb.dir.join("c/c"));
        it.image("127.0.0.1:1/none:1");
        assert!(within(LONG, || it.st().restarts == 1));
        assert!(image::marked(&cdir), "until it starts");
        // As a kib that starts finds it: done with 0, by a kib that is not there any more to say why.
        fs::write(cdir.join("kib/exit"), "0").unwrap();
        let pod = sb.pod();
        let again = restored(&lock(&sb.pod).clone(), 0, &sb.dir);
        assert!(!over_for_good(&again, &pod));
        assert_eq!(image::ended(&again, Kind::Main, 0, "c"), (true, true));
        // Not once it has started since: what it ends with is its own.
        image::unmark(&cdir);
        assert!(over_for_good(&again, &pod));
        it.over();
        let _ = fs::remove_dir_all(&rt.dir);
    }

    #[test]
    fn an_image_changed_back_or_a_container_that_ends_meanwhile() {
        let registry = SlowRegistry::start(50);
        let (rt, image) = pulling_runtime(&registry);
        // Its image given back while the other comes in: the container goes on.
        let mut it = Swapped::found(&rt, "back", "Always", "old:1", "old:1");
        it.image(&registry.image());
        assert!(within(LONG, || with(&image, "tmp").join("data").exists()));
        it.image("old:1");
        registry.pause.store(0, SeqCst);
        assert!(within(LONG, || it.st().swap == image::Swap::No));
        assert!(it.runs() && it.st().restarts == 0);
        it.rt.reconcile(&it.key);
        let pod = lock(&it.sb.pod).clone();
        assert!(it.sb.unchanged(&pod));
        it.over();
        // Done by itself while the other image comes in, its policy Never: done, not run again.
        let _ = fs::remove_dir_all(with(&image, "root"));
        for e in ["json", "digest"] {
            let _ = fs::remove_file(with(&image, e));
        }
        registry.pause.store(50, SeqCst);
        let mut it = Swapped::found(&rt, "done", "Never", "old:1", "old:1");
        it.image(&registry.image());
        assert!(within(LONG, || with(&image, "tmp").join("data").exists()));
        fs::write(it.sb.dir.join("c/c/kib/exit"), "0").unwrap();
        it.old.kill().unwrap();
        it.life.take().unwrap().join().unwrap();
        let _ = it.old.wait();
        assert_eq!((it.st().state["terminated"]["exitCode"].as_i64(), it.st().restarts), (Some(0), 0));
        assert_eq!(lock(&it.sb.phase).as_str(), "Succeeded");
        let _ = fs::remove_dir_all(&rt.dir);
    }

    #[test]
    fn which_containers_another_image_replaces() {
        let (rt, _) = pulling_runtime(&SlowRegistry::start(0));
        let pod = |init: &str, side: &str, main: &str| Arc::new(json!({"metadata": {"name": "p", "namespace": "ns", "uid": "p"}, "spec": {
            "initContainers": [{"name": "init", "image": init}, {"name": "side", "image": side, "restartPolicy": "Always"}], "containers": [{"name": "main", "image": main}]}}));
        let sb = new_box("pods/ns/p", &Kept::new((*pod("busybox:1", "busybox:1", "busybox:1")).clone()), 7, None, rt.dir.join("pods/p"), Some("10.90.0.7".into()));
        let running = json!({"running": {"startedAt": util::now()}});
        for (list, i) in [(&sb.init, 0), (&sb.init, 1), (&sb.main, 0)] {
            let mut l = lock(list);
            l[i].image_id = "busybox:1@sha256:1".into();
            l[i].state = running.clone();
        }
        assert!(!image::changed(&sb, &pod("busybox:1", "busybox:1", "busybox:1")));
        // An init container runs to its end, or fails and has the new one then; a sidecar does not end.
        assert!(!image::changed(&sb, &pod("busybox:2", "busybox:1", "busybox:1")));
        assert!(image::changed(&sb, &pod("busybox:1", "busybox:2", "busybox:1")) && image::changed(&sb, &pod("busybox:1", "busybox:1", "busybox:2")));
        // By its name, as kubelet compares it.
        assert!(image::changed(&sb, &pod("busybox:1", "busybox:1", "docker.io/library/busybox:1")));
        // One given by its digest; one whose digest is not known, or that is done.
        let by_digest = "r.example/app@sha256:ab";
        lock(&sb.main)[0].image_id = format!("{by_digest}@sha256:ab");
        assert!(!image::changed(&sb, &pod("busybox:1", "busybox:1", by_digest)));
        lock(&sb.main)[0].image_id = String::new();
        assert!(!image::changed(&sb, &pod("busybox:1", "busybox:1", "busybox:2")));
        lock(&sb.main)[0].image_id = "busybox:1@sha256:1".into();
        lock(&sb.main)[0].state = json!({"terminated": {"exitCode": 0}});
        assert!(!image::changed(&sb, &pod("busybox:1", "busybox:1", "busybox:2")));
        let _ = fs::remove_dir_all(&rt.dir);
    }

    #[test]
    fn a_pod_deleted_during_the_pull_of_an_image_volume_goes_at_once() {
        let registry = SlowRegistry::start(50);
        let (rt, image) = pulling_runtime(&registry);
        let pod = Arc::new(json!({"metadata": {"name": "v", "namespace": "ns", "uid": "v"}, "spec": {"volumes": [{"name": "files", "image": {"reference": registry.image()}}]}}));
        let sb = new_box("pods/ns/v", &Kept::new((*pod).clone()), 7, None, rt.dir.join("pods/v"), Some("10.90.0.7".into()));
        let (rt2, sb2) = (rt.clone(), sb.clone());
        let run = std::thread::spawn(move || rt2.volumes(&pod, &sb2.dir, None, &|| sb2.stop.load(SeqCst)));
        assert!(within(LONG, || with(&image, "tmp").join("data").exists()));
        terminate(&rt, &sb, None);
        assert!(within(AT_ONCE, || run.is_finished()), "the pod waits for the end of its volume's pull");
        assert!(run.join().unwrap().is_err());
        assert!(within(AT_ONCE, || !with(&image, "tmp").exists()) && !with(&image, "root").exists());
        let _ = fs::remove_dir_all(&rt.dir);
    }

    #[test]
    fn direct_bundle_binds_only_hold_at_init() {
        let dir = Path::new("/tmp/kib-test-direct-bundle");
        let pod = json!({"metadata": {"name": "p", "namespace": "default"}, "spec": {"securityContext": {"runAsGroup": 2000, "fsGroup": 3000}}});
        let c = json!({"name": "a", "image": "pause"});
        let direct = bundle_with(dir, &pod, &c, 2, true);
        let fallback = bundle_with(dir, &pod, &c, 2, false);
        let has = |b: &Value, dst: &str| b["mounts"].as_array().unwrap().iter().any(|m| m["destination"] == dst);
        assert!(has(&direct, "/.kib/init") && !has(&direct, crate::init::HOLD));
        assert!(has(&fallback, "/.kib/init") && has(&fallback, crate::init::HOLD));
        // Even without runAsUser, runAsGroup and fsGroup are passed to the runtime.
        assert_eq!(direct["process"]["user"]["gid"], 2000);
        assert_eq!(direct["process"]["user"]["additionalGids"], json!([3000]));
    }

    #[test]
    fn initial_container_reason_matches_whether_init_containers_exist() {
        let plain = Kept::new(json!({"metadata": {"uid": "u1"}, "spec": {"containers": [{"name": "a"}]}}));
        let sb = new_box("pods/ns/p1", &plain, 2, None, PathBuf::from("/tmp/p1"), Some("10.90.0.2".into()));
        assert_eq!(lock(&sb.main)[0].state["waiting"]["reason"], "ContainerCreating");
        let with_init = Kept::new(json!({"metadata": {"uid": "u2"}, "spec": {"initContainers": [{"name": "i"}], "containers": [{"name": "a"}]}}));
        let sb = new_box("pods/ns/p2", &with_init, 3, None, PathBuf::from("/tmp/p2"), Some("10.90.0.3".into()));
        assert_eq!(lock(&sb.init)[0].state["waiting"]["reason"], "PodInitializing");
        assert_eq!(lock(&sb.main)[0].state["waiting"]["reason"], "PodInitializing");
    }
}
