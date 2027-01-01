//! Prometheus metrics, in the text exposition format (0.0.4): the API server's requests and
//! stored objects, the node's containers (what cAdvisor and kubelet's resource metrics give),
//! its probes, and the process's own figures. Names and labels are kube-apiserver's and
//! kubelet's, so the dashboards and alerts made for them read kib's.

use crate::k8s;
use std::borrow::{Borrow, Cow};
use std::collections::HashMap;
use std::fmt::Write as _;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};
use std::sync::{Mutex, OnceLock, RwLock};
use std::time::Duration;

/// The content type of the text format.
pub const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// A page of metrics being written: each family once, its HELP and TYPE first.
#[derive(Default)]
pub struct Page {
    out: String,
    seen: Vec<&'static str>,
}

impl Page {
    pub fn family(&mut self, name: &'static str, kind: &str, help: &str) -> &mut Page {
        if !self.seen.contains(&name) {
            self.seen.push(name);
            let _ = writeln!(self.out, "# HELP {name} {help}\n# TYPE {name} {kind}");
        }
        self
    }

    /// One sample; with `ms`, its time (kubelet's resource metrics carry theirs).
    pub fn sample(&mut self, name: &str, labels: &[(&str, &str)], value: f64, ms: Option<i64>) -> &mut Page {
        self.out.push_str(name);
        if !labels.is_empty() {
            self.out.push('{');
            for (i, (k, v)) in labels.iter().enumerate() {
                if i > 0 {
                    self.out.push(',');
                }
                let _ = write!(self.out, "{k}=\"{}\"", escape(v));
            }
            self.out.push('}');
        }
        let _ = match ms {
            Some(t) => writeln!(self.out, " {} {t}", number(value)),
            None => writeln!(self.out, " {}", number(value)),
        };
        self
    }

    pub fn text(self) -> String {
        self.out
    }
}

fn escape(v: &str) -> String {
    v.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

fn number(v: f64) -> String {
    if v.is_infinite() {
        if v > 0.0 { "+Inf".into() } else { "-Inf".into() }
    } else if v.is_nan() {
        "NaN".into()
    } else if v.fract() == 0.0 && v.abs() < 1e15 {
        format!("{}", v as i64)
    } else {
        format!("{v}")
    }
}

/// kube-apiserver's request duration buckets, in seconds.
const BUCKETS: [f64; 23] = [0.005, 0.025, 0.05, 0.1, 0.2, 0.4, 0.6, 0.8, 1.0, 1.25, 1.5, 2.0, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0, 15.0, 20.0, 30.0, 45.0, 60.0];

/// Borrowed lookup view over a request's 6 labels: verb, group, version, resource, subresource, scope.
trait LabelKey {
    fn parts(&self) -> [&str; 6];
}

impl<'a> PartialEq for dyn LabelKey + 'a {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl<'a> Eq for dyn LabelKey + 'a {}

impl<'a> Hash for dyn LabelKey + 'a {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

impl LabelKey for [&str; 6] {
    fn parts(&self) -> [&str; 6] {
        *self
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct OwnedLabels([Box<str>; 6]);

impl OwnedLabels {
    fn from_parts(parts: [&str; 6]) -> OwnedLabels {
        OwnedLabels(parts.map(Box::from))
    }
}

impl LabelKey for OwnedLabels {
    fn parts(&self) -> [&str; 6] {
        [&self.0[0], &self.0[1], &self.0[2], &self.0[3], &self.0[4], &self.0[5]]
    }
}

impl Hash for OwnedLabels {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

impl<'a> Borrow<dyn LabelKey + 'a> for OwnedLabels {
    fn borrow(&self) -> &(dyn LabelKey + 'a) {
        self
    }
}

const COMMON_CODES: [u16; 8] = [200, 201, 400, 401, 403, 404, 409, 422];

fn common_code_idx(code: u16) -> Option<usize> {
    match code {
        200 => Some(0),
        201 => Some(1),
        400 => Some(2),
        401 => Some(3),
        403 => Some(4),
        404 => Some(5),
        409 => Some(6),
        422 => Some(7),
        _ => None,
    }
}

const SHARDS: usize = 8;

#[repr(align(64))]
struct PaddedI64(AtomicI64);

impl PaddedI64 {
    const fn new() -> PaddedI64 {
        PaddedI64(AtomicI64::new(0))
    }
}

static NEXT_SHARD: AtomicU64 = AtomicU64::new(0);

thread_local! {
    static SHARD: usize = (NEXT_SHARD.fetch_add(1, Relaxed) as usize) & (SHARDS - 1);
    /// Last 2 label sets recorded on this thread: keep-alive connections usually repeat the same
    /// verb/resource, skipping both `REQUESTS.read()` and hashing altogether.
    static LAST_SLOTS: std::cell::RefCell<[Option<(OwnedLabels, &'static Slot)>; 2]> = const { std::cell::RefCell::new([None, None]) };
}

fn shard() -> usize {
    SHARD.with(|s| *s)
}

#[repr(align(64))]
struct Stripe {
    codes: [AtomicU64; COMMON_CODES.len()],
    buckets: [AtomicU64; BUCKETS.len()],
    sum_nanos: AtomicU64,
    count: AtomicU64,
}

impl Default for Stripe {
    fn default() -> Stripe {
        Stripe {
            codes: std::array::from_fn(|_| AtomicU64::new(0)),
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            sum_nanos: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }
}

/// Per-label-set sharded atomic counters: threads update their own cache-line-aligned stripe with
/// zero allocations and minimal cross-core cache-line contention.
struct Slot {
    stripes: [Stripe; SHARDS],
    other_codes: Mutex<Vec<(u16, u64)>>,
}

impl Default for Slot {
    fn default() -> Slot {
        Slot {
            stripes: std::array::from_fn(|_| Stripe::default()),
            other_codes: Mutex::new(Vec::new()),
        }
    }
}

impl Slot {
    fn add(&self, long: bool, code: u16, took: Duration) {
        let st = &self.stripes[shard()];
        if !long {
            let secs = took.as_secs_f64();
            if let Some(i) = BUCKETS.iter().position(|b| secs <= *b) {
                st.buckets[i].fetch_add(1, Relaxed);
            }
            st.sum_nanos.fetch_add(took.as_nanos().min(u64::MAX as u128) as u64, Relaxed);
            st.count.fetch_add(1, Relaxed);
        }
        if let Some(i) = common_code_idx(code) {
            st.codes[i].fetch_add(1, Relaxed);
        } else {
            let mut other = self.other_codes.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((_, n)) = other.iter_mut().find(|(c, _)| *c == code) {
                *n += 1;
            } else {
                other.push((code, 1));
            }
        }
    }
}

static REQUESTS: OnceLock<RwLock<HashMap<OwnedLabels, &'static Slot>>> = OnceLock::new();
static INFLIGHT_READ: [PaddedI64; SHARDS] = [PaddedI64::new(), PaddedI64::new(), PaddedI64::new(), PaddedI64::new(), PaddedI64::new(), PaddedI64::new(), PaddedI64::new(), PaddedI64::new()];
static INFLIGHT_WRITE: [PaddedI64; SHARDS] = [PaddedI64::new(), PaddedI64::new(), PaddedI64::new(), PaddedI64::new(), PaddedI64::new(), PaddedI64::new(), PaddedI64::new(), PaddedI64::new()];

/// A request in progress, counted in apiserver_current_inflight_requests until dropped.
pub struct Inflight {
    write: bool,
    shard: usize,
}

pub fn begin(method: &str) -> Inflight {
    let write = !matches!(method, "GET" | "HEAD" | "OPTIONS");
    let s = shard();
    if write { &INFLIGHT_WRITE[s].0 } else { &INFLIGHT_READ[s].0 }.fetch_add(1, Relaxed);
    Inflight { write, shard: s }
}

impl Drop for Inflight {
    fn drop(&mut self) {
        if self.write { &INFLIGHT_WRITE[self.shard].0 } else { &INFLIGHT_READ[self.shard].0 }.fetch_sub(1, Relaxed);
    }
}

fn upper_non_resource_verb(method: &str) -> Cow<'static, str> {
    match method {
        "GET" | "HEAD" | "get" | "head" => Cow::Borrowed("GET"),
        "POST" | "post" => Cow::Borrowed("POST"),
        "PUT" | "put" => Cow::Borrowed("PUT"),
        "PATCH" | "patch" => Cow::Borrowed("PATCH"),
        "DELETE" | "delete" => Cow::Borrowed("DELETE"),
        "OPTIONS" | "options" => Cow::Borrowed("OPTIONS"),
        m if m.eq_ignore_ascii_case("head") => Cow::Borrowed("GET"),
        m => Cow::Owned(m.to_ascii_uppercase()),
    }
}

/// Extracts the 6 kube-apiserver metric labels directly from the request without allocating.
fn extract_labels<'a>(method: &'a str, path: &'a str, q: &dyn Fn(&str) -> Option<&'a str>, apply: bool) -> (Cow<'static, str>, [&'a str; 5]) {
    let mut seg = [""; 10];
    let mut n = 0;
    for part in path.split('/').filter(|x| !x.is_empty()) {
        if n < seg.len() {
            seg[n] = part;
            n += 1;
        } else {
            break;
        }
    }
    let (group, version, mut rest) = match &seg[..n] {
        ["api", v, rest @ ..] if !rest.is_empty() => ("", *v, rest),
        ["apis", g, v, rest @ ..] if !rest.is_empty() => (*g, *v, rest),
        _ => return (upper_non_resource_verb(method), ["", "", "", "", ""]),
    };
    let mut watch = false;
    if rest.first() == Some(&"watch") {
        watch = true;
        rest = &rest[1..];
    }
    let mut ns = "";
    if rest.first() == Some(&"namespaces") && rest.len() > 1 {
        ns = rest[1];
        if rest.len() > 2 && !matches!(rest[2], "status" | "finalize") {
            rest = &rest[2..];
        }
    }
    let resource = rest.first().copied().unwrap_or("");
    let name = rest.get(1).copied().unwrap_or("");
    let sub = rest.get(2).copied().unwrap_or("");
    if resource.is_empty() {
        return (upper_non_resource_verb(method), ["", "", "", "", ""]);
    }
    watch = watch || q("watch").is_some_and(|w| w == "true" || w == "1");
    let mut has_name = !name.is_empty();
    if !has_name && matches!(method, "GET" | "HEAD") {
        if let Some(fs) = q("fieldSelector") {
            for t in fs.split(',').map(str::trim).filter(|t| !t.is_empty()) {
                if t.contains("!=") {
                    continue;
                }
                let (k, v) = t.split_once("==").or_else(|| t.split_once('=')).unwrap_or((t, ""));
                if k.trim() == "metadata.name" && !v.trim().is_empty() {
                    has_name = true;
                    break;
                }
            }
        }
    }
    let scope = if has_name { "resource" } else if !ns.is_empty() { "namespace" } else { "cluster" };
    let verb = if matches!(sub, "exec" | "attach" | "portforward" | "proxy") {
        Cow::Borrowed("CONNECT")
    } else {
        match method {
            "GET" | "HEAD" if watch => Cow::Borrowed("WATCH"),
            "GET" | "HEAD" if name.is_empty() => Cow::Borrowed("LIST"),
            "GET" | "HEAD" => Cow::Borrowed("GET"),
            "POST" => Cow::Borrowed("POST"),
            "PUT" => Cow::Borrowed("PUT"),
            "PATCH" if apply => Cow::Borrowed("APPLY"),
            "PATCH" => Cow::Borrowed("PATCH"),
            "DELETE" => Cow::Borrowed("DELETE"),
            "OPTIONS" => Cow::Borrowed("options"),
            m => Cow::Owned(m.to_ascii_lowercase()),
        }
    };
    (verb, [group, version, resource, sub, scope])
}

fn slot_for(l: [&str; 6]) -> &'static Slot {
    let hit = LAST_SLOTS.with(|c| {
        let c = c.borrow();
        for entry in c.iter().flatten() {
            if entry.0.parts() == l {
                return Some(entry.1);
            }
        }
        None
    });
    if let Some(slot) = hit {
        return slot;
    }
    let map = REQUESTS.get_or_init(|| RwLock::new(HashMap::new()));
    let slot = {
        let g = map.read().unwrap_or_else(|e| e.into_inner());
        g.get(&l as &dyn LabelKey).copied()
    };
    let slot = slot.unwrap_or_else(|| {
        let mut g = map.write().unwrap_or_else(|e| e.into_inner());
        *g.entry(OwnedLabels::from_parts(l)).or_insert_with(|| Box::leak(Box::new(Slot::default())))
    });
    LAST_SLOTS.with(|c| {
        let mut c = c.borrow_mut();
        c[1] = c[0].take();
        c[0] = Some((OwnedLabels::from_parts(l), slot));
    });
    slot
}

/// A request answered: its code and how long it took (`apply`: a server-side apply).
pub fn record<'a>(method: &'a str, path: &'a str, q: &dyn Fn(&str) -> Option<&'a str>, apply: bool, code: u16, took: Duration, agent: crate::telemetry::Agent) {
    let (verb, [group, version, resource, sub, scope]) = extract_labels(method, path, q, apply);
    let l = [verb.as_ref(), group, version, resource, sub, scope];
    crate::telemetry::api(&l, code, took, agent);
    let long = matches!(l[0], "WATCH" | "CONNECT");
    slot_for(l).add(long, code, took);
}

/// The API server's page: its requests, what it stores, and the process.
pub fn apiserver(objects: &[(String, usize)]) -> String {
    let mut p = Page::default();
    p.family("kubernetes_build_info", "gauge", "A metric with a constant '1' value labeled by major, minor, git version, git commit, git tree state, build date, Go version, and compiler from which Kubernetes was built, and platform on which it is running.");
    p.sample("kubernetes_build_info", &[("major", "1"), ("minor", &k8s::MINOR.to_string()), ("git_version", &k8s::server_version()), ("compiler", "rustc"), ("platform", &format!("linux/{}", std::env::consts::ARCH))], 1.0, None);
    let names = ["verb", "group", "version", "resource", "subresource", "scope"];
    if let Some(map) = REQUESTS.get() {
        let g = map.read().unwrap_or_else(|e| e.into_inner());
        let mut total: Vec<([&str; 6], u16, u64)> = Vec::new();
        let mut durations: Vec<([&str; 6], [u64; BUCKETS.len()], f64, u64)> = Vec::new();
        for (l, slot) in g.iter() {
            let parts = l.parts();
            for (ci, &code) in COMMON_CODES.iter().enumerate() {
                let n: u64 = slot.stripes.iter().map(|st| st.codes[ci].load(Relaxed)).sum();
                if n > 0 {
                    total.push((parts, code, n));
                }
            }
            for &(code, n) in slot.other_codes.lock().unwrap_or_else(|e| e.into_inner()).iter() {
                if n > 0 {
                    total.push((parts, code, n));
                }
            }
            let count: u64 = slot.stripes.iter().map(|st| st.count.load(Relaxed)).sum();
            if count > 0 {
                let buckets = std::array::from_fn(|i| slot.stripes.iter().map(|st| st.buckets[i].load(Relaxed)).sum());
                let sum_nanos: u64 = slot.stripes.iter().map(|st| st.sum_nanos.load(Relaxed)).sum();
                durations.push((parts, buckets, sum_nanos as f64 * 1e-9, count));
            }
        }
        p.family("apiserver_request_total", "counter", "Counter of apiserver requests broken out for each verb, dry run value, group, version, resource, scope, component, and HTTP response code.");
        total.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
        for (l, code, n) in total {
            let code = code.to_string();
            let mut labels: Vec<(&str, &str)> = names.iter().zip(l.iter()).map(|(k, v)| (*k, *v)).collect();
            labels.extend([("code", code.as_str()), ("component", "apiserver"), ("dry_run", "")]);
            p.sample("apiserver_request_total", &labels, n as f64, None);
        }
        p.family("apiserver_request_duration_seconds", "histogram", "Response latency distribution in seconds for each verb, dry run value, group, version, resource, subresource, scope and component.");
        durations.sort_by(|a, b| a.0.cmp(&b.0));
        for (l, buckets, sum, count) in durations {
            let mut labels: Vec<(&str, &str)> = names.iter().zip(l.iter()).map(|(k, v)| (*k, *v)).collect();
            labels.extend([("component", "apiserver"), ("dry_run", "")]);
            let mut acc = 0;
            for (b, n) in BUCKETS.iter().zip(buckets.iter()) {
                acc += n;
                let le = number(*b);
                let mut with = labels.clone();
                with.push(("le", &le));
                p.sample("apiserver_request_duration_seconds_bucket", &with, acc as f64, None);
            }
            let mut with = labels.clone();
            with.push(("le", "+Inf"));
            p.sample("apiserver_request_duration_seconds_bucket", &with, count as f64, None);
            p.sample("apiserver_request_duration_seconds_sum", &labels, sum, None);
            p.sample("apiserver_request_duration_seconds_count", &labels, count as f64, None);
        }
    }
    p.family("apiserver_current_inflight_requests", "gauge", "Maximal number of currently used inflight request limit of this apiserver per request kind in last second.");
    let inflight_write: i64 = INFLIGHT_WRITE.iter().map(|s| s.0.load(Relaxed)).sum();
    let inflight_read: i64 = INFLIGHT_READ.iter().map(|s| s.0.load(Relaxed)).sum();
    p.sample("apiserver_current_inflight_requests", &[("request_kind", "mutating")], inflight_write as f64, None);
    p.sample("apiserver_current_inflight_requests", &[("request_kind", "readOnly")], inflight_read as f64, None);
    p.family("apiserver_storage_objects", "gauge", "Number of stored objects at the time of last check split by kind.");
    for (res, n) in objects {
        p.sample("apiserver_storage_objects", &[("resource", res)], *n as f64, None);
    }
    process(&mut p);
    p.text()
}

/// The process's own figures, as Prometheus's client libraries give them.
#[cfg(unix)]
pub fn process(p: &mut Page) {
    let tick = unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1) as f64;
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(1) as f64;
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    // After the command's name, in parentheses: the fields from the third on.
    let f: Vec<&str> = stat.rsplit_once(')').map_or("", |(_, r)| r).split_whitespace().collect();
    let field = |n: usize| f.get(n - 3).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0);
    let boot = std::fs::read_to_string("/proc/stat").unwrap_or_default().lines()
        .find_map(|l| l.strip_prefix("btime ")).and_then(|v| v.trim().parse::<f64>().ok()).unwrap_or(0.0);
    p.family("process_cpu_seconds_total", "counter", "Total user and system CPU time spent in seconds.");
    p.sample("process_cpu_seconds_total", &[], (field(14) + field(15)) / tick, None);
    p.family("process_resident_memory_bytes", "gauge", "Resident memory size in bytes.");
    p.sample("process_resident_memory_bytes", &[], field(24) * page, None);
    p.family("process_virtual_memory_bytes", "gauge", "Virtual memory size in bytes.");
    p.sample("process_virtual_memory_bytes", &[], field(23), None);
    p.family("process_start_time_seconds", "gauge", "Start time of the process since unix epoch in seconds.");
    p.sample("process_start_time_seconds", &[], boot + field(22) / tick, None);
    p.family("process_open_fds", "gauge", "Number of open file descriptors.");
    p.sample("process_open_fds", &[], std::fs::read_dir("/proc/self/fd").map_or(0, |d| d.count()) as f64, None);
    let limit = std::fs::read_to_string("/proc/self/limits").unwrap_or_default().lines()
        .find(|l| l.starts_with("Max open files")).and_then(|l| l.split_whitespace().nth(3)?.parse::<f64>().ok()).unwrap_or(0.0);
    p.family("process_max_fds", "gauge", "Maximum number of open file descriptors.");
    p.sample("process_max_fds", &[], limit, None);
    p.family("process_threads", "gauge", "Number of OS threads in the process.");
    p.sample("process_threads", &[], field(20), None);
}

/// Probe results by container (`namespace/pod/uid/container`), kind and result: kubelet's
/// prober_probe_total.
static PROBES: Mutex<Option<HashMap<Box<str>, [[u64; 2]; 3]>>> = Mutex::new(None);
const PROBE_KINDS: [&str; 3] = ["Liveness", "Readiness", "Startup"];

/// A probe was run: `kind` Readiness, Liveness or Startup.
pub fn probed(ns: &str, pod: &str, uid: &str, container: &str, kind: &'static str, ok: bool) {
    let Some(kind) = PROBE_KINDS.iter().position(|k| *k == kind) else { return };
    let key = format!("{ns}/{pod}/{uid}/{container}").into_boxed_str();
    let mut g = PROBES.lock().unwrap_or_else(|e| e.into_inner());
    g.get_or_insert_with(HashMap::new).entry(key).or_default()[kind][ok as usize] += 1;
}

/// A pod is gone: its probes are no longer counted.
pub fn forget(uid: &str) {
    if let Some(m) = PROBES.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
        m.retain(|k, _| k.split('/').nth(2) != Some(uid));
    }
}

/// What is kept of a pod copied (`Runtime::gather`).
pub fn gather(uid: &str) {
    if let Some(m) = PROBES.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
        let its: Vec<_> = m.extract_if(|k, _| k.split('/').nth(2) == Some(uid)).collect();
        m.extend(its.iter().map(|(k, n)| (k.clone(), *n)));
    }
}

pub fn probes() -> String {
    let mut p = Page::default();
    p.family("prober_probe_total", "counter", "Cumulative number of a liveness, readiness or startup probe for a container by result.");
    let g = PROBES.lock().unwrap_or_else(|e| e.into_inner());
    let mut all: Vec<(Vec<&str>, &[[u64; 2]; 3])> = g.iter().flat_map(|m| m.iter()).map(|(k, n)| (k.split('/').collect(), n)).collect();
    all.sort();
    for (who, n) in all {
        let [ns, pod, uid, container] = who[..] else { continue };
        for (kind, n) in PROBE_KINDS.iter().zip(n) {
            for (result, n) in ["failed", "successful"].iter().zip(n).filter(|(_, n)| **n > 0) {
                p.sample("prober_probe_total", &[("container", container), ("namespace", ns), ("pod", pod), ("pod_uid", uid), ("probe_type", kind), ("result", result)], *n as f64, None);
            }
        }
    }
    p.text()
}

/// One container's usage, read from its cgroup.
#[derive(Default, Clone)]
pub struct Usage {
    pub ns: String,
    pub pod: String,
    pub container: String,
    pub image: String,
    /// The container's id, crun's.
    pub id: String,
    pub cgroup: String,
    pub cpu: f64,
    pub cpu_user: f64,
    pub cpu_system: f64,
    pub periods: f64,
    pub throttled_periods: f64,
    pub throttled: f64,
    pub memory: f64,
    pub working_set: f64,
    pub rss: f64,
    pub cache: f64,
    pub swap: f64,
    pub pids: f64,
    pub started: f64,
    /// The pod's interfaces, read from its network namespace: name, received, sent (bytes, packets, errors, drops).
    pub net: Vec<(String, [f64; 8])>,
}

/// The cgroup of a process, under /sys/fs/cgroup (cgroup v2).
pub fn cgroup_of(pid: u32) -> Option<String> {
    let text = std::fs::read_to_string(format!("/proc/{pid}/cgroup")).ok()?;
    text.lines().find_map(|l| l.strip_prefix("0::")).map(|p| p.trim().to_string())
}

/// A cgroup's usage (cgroup v2), its path under /sys/fs/cgroup.
pub fn read_cgroup(path: &str, u: &mut Usage) {
    let dir = std::path::Path::new("/sys/fs/cgroup").join(path.trim_start_matches('/'));
    let kv = |file: &str| -> HashMap<String, f64> {
        std::fs::read_to_string(dir.join(file)).unwrap_or_default().lines()
            .filter_map(|l| l.split_once(' ')).filter_map(|(k, v)| Some((k.to_string(), v.trim().parse::<f64>().ok()?))).collect()
    };
    let one = |file: &str| std::fs::read_to_string(dir.join(file)).ok().and_then(|v| v.trim().parse::<f64>().ok());
    let cpu = kv("cpu.stat");
    let g = |m: &HashMap<String, f64>, k: &str| m.get(k).copied().unwrap_or(0.0);
    u.cgroup = path.to_string();
    u.cpu = g(&cpu, "usage_usec") / 1e6;
    u.cpu_user = g(&cpu, "user_usec") / 1e6;
    u.cpu_system = g(&cpu, "system_usec") / 1e6;
    u.periods = g(&cpu, "nr_periods");
    u.throttled_periods = g(&cpu, "nr_throttled");
    u.throttled = g(&cpu, "throttled_usec") / 1e6;
    let mem = kv("memory.stat");
    u.memory = one("memory.current").unwrap_or(0.0);
    u.working_set = (u.memory - g(&mem, "inactive_file")).max(0.0);
    u.rss = g(&mem, "anon");
    u.cache = g(&mem, "file");
    u.swap = one("memory.swap.current").unwrap_or(0.0);
    u.pids = one("pids.current").unwrap_or(0.0);
}

/// When a process started, in seconds since the epoch.
#[cfg(unix)]
pub fn started(pid: u32) -> f64 {
    let tick = unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1) as f64;
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let at = stat.rsplit_once(')').and_then(|(_, r)| r.split_whitespace().nth(19)?.parse::<f64>().ok()).unwrap_or(0.0);
    let boot = std::fs::read_to_string("/proc/stat").unwrap_or_default().lines()
        .find_map(|l| l.strip_prefix("btime ")).and_then(|v| v.trim().parse::<f64>().ok()).unwrap_or(0.0);
    (boot + at / tick).floor()
}

#[cfg(not(unix))]
pub fn process(_p: &mut Page) {}

#[cfg(not(unix))]
pub fn started(_pid: u32) -> f64 {
    0.0
}

/// The interfaces a process sees (its network namespace's), but the loopback.
pub fn net_of(pid: u32) -> Vec<(String, [f64; 8])> {
    let text = std::fs::read_to_string(format!("/proc/{pid}/net/dev")).unwrap_or_default();
    text.lines().skip(2).filter_map(|l| {
        let (name, rest) = l.split_once(':')?;
        let name = name.trim();
        let v: Vec<f64> = rest.split_whitespace().filter_map(|x| x.parse().ok()).collect();
        (name != "lo" && v.len() >= 12).then(|| (name.to_string(), [v[0], v[1], v[2], v[3], v[8], v[9], v[10], v[11]]))
    }).collect()
}

/// The node's own usage: its root cgroup (the node's container, when it runs in one), or /proc.
pub fn node_usage() -> Usage {
    let mut u = Usage::default();
    read_cgroup("/", &mut u);
    #[cfg(unix)]
    if u.cpu == 0.0 {
        let tick = unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1) as f64;
        let line = std::fs::read_to_string("/proc/stat").unwrap_or_default().lines().next().unwrap_or("").to_string();
        let v: Vec<f64> = line.split_whitespace().skip(1).filter_map(|x| x.parse().ok()).collect();
        // All but idle and iowait.
        u.cpu = v.iter().enumerate().filter(|(i, _)| *i != 3 && *i != 4).map(|(_, x)| x).sum::<f64>() / tick;
    }
    if u.memory == 0.0 {
        let info = meminfo();
        u.memory = info.0 - info.1;
        u.working_set = u.memory;
    }
    u
}

/// MemTotal and MemAvailable, in bytes.
pub fn meminfo() -> (f64, f64) {
    let text = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
    let get = |k: &str| text.lines().find_map(|l| l.strip_prefix(k)).and_then(|r| r.split_whitespace().next()?.parse::<f64>().ok()).unwrap_or(0.0) * 1024.0;
    (get("MemTotal:"), get("MemAvailable:"))
}

/// What cAdvisor serves (/metrics/cadvisor): each container's cgroup, each pod's network.
pub fn cadvisor(node: &Usage, all: &[Usage], disks: &[PodDisk]) -> String {
    let mut p = Page::default();
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get()) as f64;
    p.family("machine_cpu_cores", "gauge", "Number of logical CPU cores.");
    p.sample("machine_cpu_cores", &[], cpus, None);
    p.family("machine_memory_bytes", "gauge", "Amount of memory installed on the machine.");
    p.sample("machine_memory_bytes", &[], meminfo().0, None);
    let ms = (std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis()) as i64;
    let rows: Vec<&Usage> = std::iter::once(node).chain(all.iter()).collect();
    let id = |u: &Usage| if u.cgroup.is_empty() { "/".to_string() } else { u.cgroup.clone() };
    let fams: [(&'static str, &str, &str, fn(&Usage) -> f64); 12] = [
        ("container_cpu_usage_seconds_total", "counter", "Cumulative cpu time consumed in seconds.", |u| u.cpu),
        ("container_cpu_user_seconds_total", "counter", "Cumulative user cpu time consumed in seconds.", |u| u.cpu_user),
        ("container_cpu_system_seconds_total", "counter", "Cumulative system cpu time consumed in seconds.", |u| u.cpu_system),
        ("container_cpu_cfs_periods_total", "counter", "Number of elapsed enforcement period intervals.", |u| u.periods),
        ("container_cpu_cfs_throttled_periods_total", "counter", "Number of throttled period intervals.", |u| u.throttled_periods),
        ("container_cpu_cfs_throttled_seconds_total", "counter", "Total time duration the container has been throttled.", |u| u.throttled),
        ("container_memory_usage_bytes", "gauge", "Current memory usage in bytes, including all memory regardless of when it was accessed", |u| u.memory),
        ("container_memory_working_set_bytes", "gauge", "Current working set in bytes.", |u| u.working_set),
        ("container_memory_rss", "gauge", "Size of RSS in bytes.", |u| u.rss),
        ("container_memory_cache", "gauge", "Number of bytes of page cache memory.", |u| u.cache),
        ("container_memory_swap", "gauge", "Container swap usage in bytes.", |u| u.swap),
        ("container_processes", "gauge", "Number of processes running inside the container.", |u| u.pids),
    ];
    for (name, kind, help, get) in fams {
        p.family(name, kind, help);
        for u in &rows {
            let id = id(u);
            let mut l: Vec<(&str, &str)> = vec![("container", &u.container), ("id", &id), ("image", &u.image), ("name", &u.id), ("namespace", &u.ns), ("pod", &u.pod)];
            if name == "container_cpu_usage_seconds_total" {
                l.insert(1, ("cpu", "total"));
            }
            p.sample(name, &l, get(u), Some(ms));
        }
    }
    p.family("container_start_time_seconds", "gauge", "Start time of the container since unix epoch in seconds.");
    for u in all {
        p.sample("container_start_time_seconds", &[("container", &u.container), ("id", &u.cgroup), ("image", &u.image), ("name", &u.id), ("namespace", &u.ns), ("pod", &u.pod)], u.started, Some(ms));
    }
    // The writable layer, as cAdvisor's container_fs_usage_bytes; measured every minute.
    p.family("container_fs_usage_bytes", "gauge", "Number of bytes that are consumed by the container on this filesystem.");
    for u in all {
        let Some((d, c)) = disks.iter().filter(|d| d.at > 0 && d.ns == u.ns && d.pod == u.pod).find_map(|d| Some((d, d.containers.iter().find(|c| c.0 == u.container)?))) else { continue };
        p.sample("container_fs_usage_bytes", &[("container", &u.container), ("device", ""), ("id", &u.cgroup), ("image", &u.image), ("name", &u.id), ("namespace", &u.ns), ("pod", &u.pod)], c.1 as f64, Some(d.at * 1000));
    }
    // A pod's network, once (its first container's view), as cAdvisor gives it for the pause container.
    let nets: [(&'static str, &str, usize); 8] = [
        ("container_network_receive_bytes_total", "Cumulative count of bytes received", 0),
        ("container_network_receive_packets_total", "Cumulative count of packets received", 1),
        ("container_network_receive_errors_total", "Cumulative count of errors encountered while receiving", 2),
        ("container_network_receive_packets_dropped_total", "Cumulative count of packets dropped while receiving", 3),
        ("container_network_transmit_bytes_total", "Cumulative count of bytes transmitted", 4),
        ("container_network_transmit_packets_total", "Cumulative count of packets transmitted", 5),
        ("container_network_transmit_errors_total", "Cumulative count of errors encountered while transmitting", 6),
        ("container_network_transmit_packets_dropped_total", "Cumulative count of packets dropped while transmitting", 7),
    ];
    let mut pods: Vec<&Usage> = Vec::new();
    for u in all {
        if !u.net.is_empty() && !pods.iter().any(|x| x.ns == u.ns && x.pod == u.pod) {
            pods.push(u);
        }
    }
    for (name, help, i) in nets {
        p.family(name, "counter", help);
        for u in &pods {
            for (iface, v) in &u.net {
                p.sample(name, &[("container", ""), ("id", ""), ("image", ""), ("interface", iface), ("name", ""), ("namespace", &u.ns), ("pod", &u.pod)], v[i], Some(ms));
            }
        }
    }
    p.text()
}

/// kubelet's resource metrics (/metrics/resource), what metrics-server reads.
pub fn resource(node: &Usage, all: &[Usage], disks: &[PodDisk]) -> String {
    let mut p = Page::default();
    let ms = (std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis()) as i64;
    p.family("node_cpu_usage_seconds_total", "counter", "[STABLE] Cumulative cpu time consumed by the node in core-seconds");
    p.sample("node_cpu_usage_seconds_total", &[], node.cpu, Some(ms));
    p.family("node_memory_working_set_bytes", "gauge", "[STABLE] Current working set of the node in bytes");
    p.sample("node_memory_working_set_bytes", &[], node.working_set, Some(ms));
    p.family("container_cpu_usage_seconds_total", "counter", "[STABLE] Cumulative cpu time consumed by the container in core-seconds");
    for u in all {
        p.sample("container_cpu_usage_seconds_total", &[("container", &u.container), ("namespace", &u.ns), ("pod", &u.pod)], u.cpu, Some(ms));
    }
    p.family("container_memory_working_set_bytes", "gauge", "[STABLE] Current working set of the container in bytes");
    for u in all {
        p.sample("container_memory_working_set_bytes", &[("container", &u.container), ("namespace", &u.ns), ("pod", &u.pod)], u.working_set, Some(ms));
    }
    p.family("container_start_time_seconds", "gauge", "[STABLE] Start time of the container since unix epoch in seconds");
    for u in all {
        p.sample("container_start_time_seconds", &[("container", &u.container), ("namespace", &u.ns), ("pod", &u.pod)], u.started, Some(ms));
    }
    let mut pods: Vec<(String, String, f64, f64)> = Vec::new();
    for u in all {
        match pods.iter_mut().find(|x| x.0 == u.ns && x.1 == u.pod) {
            Some(x) => {
                x.2 += u.cpu;
                x.3 += u.working_set;
            }
            None => pods.push((u.ns.clone(), u.pod.clone(), u.cpu, u.working_set)),
        }
    }
    p.family("pod_cpu_usage_seconds_total", "counter", "[STABLE] Cumulative cpu time consumed by the pod in core-seconds");
    for (ns, pod, cpu, _) in &pods {
        p.sample("pod_cpu_usage_seconds_total", &[("namespace", ns), ("pod", pod)], *cpu, Some(ms));
    }
    p.family("pod_memory_working_set_bytes", "gauge", "[STABLE] Current working set of the pod in bytes");
    for (ns, pod, _, mem) in &pods {
        p.sample("pod_memory_working_set_bytes", &[("namespace", ns), ("pod", pod)], *mem, Some(ms));
    }
    // Ephemeral storage (kubernetes#69507), not in kubelet's page: what its Summary API has
    // (ephemeral-storage, rootfs plus logs), for Prometheus without an exporter of its own.
    p.family("container_ephemeral_storage_used_bytes", "gauge", "[ALPHA] Writable layer and logs of the container on the node's disk, in bytes, measured every minute");
    for d in disks.iter().filter(|d| d.at > 0) {
        for (c, rootfs, logs) in &d.containers {
            p.sample("container_ephemeral_storage_used_bytes", &[("container", c), ("namespace", &d.ns), ("pod", &d.pod)], (rootfs + logs) as f64, Some(d.at * 1000));
        }
    }
    p.family("pod_ephemeral_storage_used_bytes", "gauge", "[ALPHA] Ephemeral storage of the pod (writable layers, logs, emptyDir volumes on disk) in bytes, measured every minute");
    for d in disks.iter().filter(|d| d.at > 0) {
        p.sample("pod_ephemeral_storage_used_bytes", &[("namespace", &d.ns), ("pod", &d.pod)], d.used() as f64, Some(d.at * 1000));
    }
    p.family("scrape_error", "gauge", "[ALPHA] 1 if there was an error while getting container metrics, 0 otherwise");
    p.sample("scrape_error", &[], 0.0, None);
    p.text()
}

/// A pod's ephemeral storage as kubelet counts it: each container's writable layer and logs,
/// and its emptyDir volumes on disk. Measured by a thread of the runtime every minute; `at`
/// says when (unix seconds), 0 before the first measure.
#[derive(Clone, Default, Debug)]
pub struct PodDisk {
    pub ns: String,
    pub pod: String,
    pub uid: String,
    pub at: i64,
    /// Each container: its name, its writable layer and its logs, in bytes.
    pub containers: Vec<(String, u64, u64)>,
    /// Each emptyDir on disk: its name and bytes.
    pub volumes: Vec<(String, u64)>,
}

impl PodDisk {
    /// The pod's ephemeral storage in use: what kubelet's eviction and summary count.
    pub fn used(&self) -> u64 {
        self.containers.iter().map(|c| c.1 + c.2).sum::<u64>() + self.volumes.iter().map(|v| v.1).sum::<u64>()
    }
}

/// The disk used under `p` as du counts it (blocks allocated, a hard link once), on its own
/// filesystem only and following no link; at most `budget` entries looked at, so that no
/// volume keeps the thread for ever (what is beyond is not counted). Only the directories
/// still to read are kept: a million files in one take no memory here.
#[cfg(unix)]
pub fn du(p: &std::path::Path, budget: &mut u64) -> u64 {
    use std::os::unix::fs::MetadataExt;
    let Ok(top) = std::fs::symlink_metadata(p) else { return 0 };
    if *budget == 0 {
        return 0;
    }
    *budget -= 1;
    let dev = top.dev();
    let mut seen = std::collections::HashSet::new();
    let mut total = top.blocks() * 512;
    let mut dirs = if top.is_dir() { vec![p.to_path_buf()] } else { Vec::new() };
    while let Some(dir) = dirs.pop() {
        for e in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            if *budget == 0 {
                return total;
            }
            *budget -= 1;
            // A DirEntry's metadata is the entry's own: a link is not followed.
            let Ok(m) = e.metadata() else { continue };
            if m.dev() != dev || (m.nlink() > 1 && !m.is_dir() && !seen.insert(m.ino())) {
                continue;
            }
            total += m.blocks() * 512;
            if m.is_dir() {
                dirs.push(e.path());
            }
        }
    }
    total
}

#[cfg(not(unix))]
pub fn du(_p: &std::path::Path, _budget: &mut u64) -> u64 {
    0
}

/// The size, free and used bytes of the filesystem holding `dir` (free: what is available
/// to others than root, as df shows it).
#[cfg(unix)]
pub fn fs_of(dir: &std::path::Path) -> Option<(u64, u64, u64)> {
    let c = std::ffi::CString::new(dir.as_os_str().as_encoded_bytes()).ok()?;
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c.as_ptr(), &mut st) } != 0 {
        return None;
    }
    let f = st.f_frsize as u64;
    Some((st.f_blocks as u64 * f, st.f_bavail as u64 * f, (st.f_blocks - st.f_bfree) as u64 * f))
}

#[cfg(not(unix))]
pub fn fs_of(_dir: &std::path::Path) -> Option<(u64, u64, u64)> {
    None
}

/// kubelet's Summary API (/stats/summary): the node and each pod, their CPU, memory and
/// filesystems, as tools reading ephemeral storage use it (`ephemeral-storage.usedBytes`).
/// No `usageNanoCores`: that is a rate over two reads, which kib does not keep.
pub fn summary(node_name: &str, node: &Usage, fs: Option<(u64, u64, u64)>, all: &[Usage], disks: &[PodDisk]) -> serde_json::Value {
    use serde_json::json;
    let now = crate::util::now();
    let cpu = |u: &Usage| json!({"time": now, "usageCoreNanoSeconds": (u.cpu * 1e9) as u64});
    let mem = |u: &Usage| json!({"time": now, "usageBytes": u.memory as u64, "workingSetBytes": u.working_set as u64, "rssBytes": u.rss as u64});
    let fs_json = |used: u64| match fs {
        Some((cap, avail, _)) => json!({"time": now, "capacityBytes": cap, "availableBytes": avail, "usedBytes": used}),
        None => json!({"time": now, "usedBytes": used}),
    };
    // As kubelet's: what the node has, less its working set.
    let mut node_mem = mem(node);
    node_mem["availableBytes"] = json!((meminfo().0 - node.working_set).max(0.0) as u64);
    let pods: Vec<serde_json::Value> = disks.iter().map(|d| {
        let mine: Vec<&Usage> = all.iter().filter(|u| u.ns == d.ns && u.pod == d.pod).collect();
        let containers: Vec<serde_json::Value> = mine.iter().map(|u| {
            let (rootfs, logs) = d.containers.iter().find(|c| c.0 == u.container).map_or((0, 0), |c| (c.1, c.2));
            json!({"name": u.container, "startTime": crate::util::stamp(u.started as i64), "cpu": cpu(u), "memory": mem(u),
                "rootfs": fs_json(rootfs), "logs": fs_json(logs)})
        }).collect();
        let sum = Usage {
            cpu: mine.iter().map(|u| u.cpu).sum(),
            memory: mine.iter().map(|u| u.memory).sum(),
            working_set: mine.iter().map(|u| u.working_set).sum(),
            rss: mine.iter().map(|u| u.rss).sum(),
            ..Default::default()
        };
        let volumes: Vec<serde_json::Value> = d.volumes.iter().map(|(n, b)| {
            let mut v = fs_json(*b);
            v["name"] = json!(n);
            v
        }).collect();
        json!({"podRef": {"name": d.pod, "namespace": d.ns, "uid": d.uid}, "containers": containers, "cpu": cpu(&sum), "memory": mem(&sum),
            "volume": volumes, "ephemeral-storage": fs_json(d.used())})
    }).collect();
    let used = fs.map_or(0, |f| f.2);
    json!({"node": {"nodeName": node_name, "cpu": cpu(node), "memory": node_mem, "fs": fs_json(used),
        "runtime": {"imageFs": fs_json(used), "containerFs": fs_json(used)}, "systemContainers": []}, "pods": pods})
}

/// kubelet's own page (/metrics): what it runs, and the process.
pub fn kubelet(node: &str, pods: usize, containers: usize) -> String {
    let mut p = Page::default();
    p.family("kubelet_node_name", "gauge", "[ALPHA] The node's name. The count is always 1.");
    p.sample("kubelet_node_name", &[("node", node)], 1.0, None);
    p.family("kubelet_running_pods", "gauge", "[ALPHA] Number of pods that have a running pod sandbox");
    p.sample("kubelet_running_pods", &[], pods as f64, None);
    p.family("kubelet_running_containers", "gauge", "[ALPHA] Number of containers currently running");
    p.sample("kubelet_running_containers", &[("container_state", "running")], containers as f64, None);
    p.family("kubernetes_build_info", "gauge", "A metric with a constant '1' value labeled by major, minor, git version, git commit, git tree state, build date, Go version, and compiler from which Kubernetes was built, and platform on which it is running.");
    p.sample("kubernetes_build_info", &[("major", "1"), ("minor", &k8s::node_minor().to_string()), ("git_version", &k8s::node_version()), ("compiler", "rustc")], 1.0, None);
    process(&mut p);
    p.text()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probes_are_counted_by_container() {
        for (container, kind, ok) in [("web", "Readiness", false), ("web", "Readiness", true), ("web", "Readiness", true), ("db", "Liveness", true), ("db", "Startup", true)] {
            probed("ns", "p", "u-1", container, kind, ok);
        }
        probed("ns", "p", "u-2", "web", "Liveness", true);
        let of = |uid: &str| probes().lines().filter(|l| l.contains(uid)).map(String::from).collect::<Vec<_>>();
        let line = |c: &str, uid: &str, kind: &str, result: &str, n: u32| format!("prober_probe_total{{container=\"{c}\",namespace=\"ns\",pod=\"p\",pod_uid=\"{uid}\",probe_type=\"{kind}\",result=\"{result}\"}} {n}");
        let all = [line("db", "u-1", "Liveness", "successful", 1), line("db", "u-1", "Startup", "successful", 1), line("web", "u-1", "Readiness", "failed", 1), line("web", "u-1", "Readiness", "successful", 2)];
        assert_eq!(of("u-1"), all);
        gather("u-1");
        assert_eq!(of("u-1"), all);
        forget("u-1");
        assert!(of("u-1").is_empty());
        assert_eq!(of("u-2"), [line("web", "u-2", "Liveness", "successful", 1)]);
        forget("u-2");
    }

    #[cfg(unix)]
    #[test]
    fn ephemeral_storage() {
        let d = std::env::temp_dir().join(format!("kib-du-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join("a/b")).unwrap();
        std::fs::write(d.join("a/b/f"), vec![1u8; 100_000]).unwrap();
        std::fs::hard_link(d.join("a/b/f"), d.join("a/g")).unwrap();
        std::os::unix::fs::symlink("/usr", d.join("a/link")).unwrap();
        let mut budget = 1000;
        let used = du(&d, &mut budget);
        // The file once (hard link), the directories, the link itself; not /usr.
        assert!((100_000..200_000).contains(&used), "{used}");
        assert!(budget < 1000 && budget > 990);
        let mut small = 2;
        assert!(du(&d, &mut small) < 100_000);
        assert_eq!(du(&d.join("missing"), &mut 10), 0);
        let _ = std::fs::remove_dir_all(&d);
        let disk = PodDisk { ns: "ns".into(), pod: "p".into(), uid: "u1".into(), at: 1_800_000_000,
            containers: vec![("c".into(), 4096, 8192)], volumes: vec![("scratch".into(), 1 << 20)] };
        assert_eq!(disk.used(), 4096 + 8192 + (1 << 20));
        let u = Usage { ns: "ns".into(), pod: "p".into(), container: "c".into(), cpu: 2.5, memory: 100.0, working_set: 80.0, ..Default::default() };
        let text = resource(&Usage::default(), std::slice::from_ref(&u), std::slice::from_ref(&disk));
        assert!(text.contains("pod_ephemeral_storage_used_bytes{namespace=\"ns\",pod=\"p\"} 1060864 1800000000000"), "{text}");
        assert!(text.contains("container_ephemeral_storage_used_bytes{container=\"c\",namespace=\"ns\",pod=\"p\"} 12288"));
        assert!(cadvisor(&Usage::default(), std::slice::from_ref(&u), std::slice::from_ref(&disk)).contains("container_fs_usage_bytes{container=\"c\",device=\"\""));
        // Not measured yet: no sample.
        let fresh = PodDisk { at: 0, ..disk.clone() };
        assert!(!resource(&Usage::default(), &[], &[fresh]).contains("pod_ephemeral_storage_used_bytes{"));
        let sum = summary("n1", &Usage::default(), Some((1000, 600, 400)), &[u], &[disk]);
        let pod = &sum["pods"][0];
        assert_eq!(pod["podRef"], serde_json::json!({"name": "p", "namespace": "ns", "uid": "u1"}));
        assert_eq!(pod["ephemeral-storage"]["usedBytes"], 1060864);
        assert_eq!(pod["ephemeral-storage"]["capacityBytes"], 1000);
        assert_eq!(pod["containers"][0]["rootfs"]["usedBytes"], 4096);
        assert_eq!(pod["containers"][0]["logs"]["usedBytes"], 8192);
        assert_eq!(pod["containers"][0]["cpu"]["usageCoreNanoSeconds"], 2_500_000_000u64);
        assert_eq!(pod["volume"][0]["name"], "scratch");
        assert_eq!((sum["node"]["nodeName"].as_str(), sum["node"]["fs"]["usedBytes"].as_u64()), (Some("n1"), Some(400)));
    }

    #[test]
    fn page_and_requests() {
        let mut p = Page::default();
        p.family("a_total", "counter", "A.").sample("a_total", &[("x", "q\"\\\n")], 2.0, None).family("a_total", "counter", "A.").sample("a_total", &[], 0.5, Some(7));
        assert_eq!(p.text(), "# HELP a_total A.\n# TYPE a_total counter\na_total{x=\"q\\\"\\\\\\n\"} 2\na_total 0.5 7\n");
        let none = |_: &str| None;
        record("GET", "/apis/kib.test/v1/namespaces/default/widgets", &none, false, 200, Duration::from_millis(30), Default::default());
        record("GET", "/apis/kib.test/v1/namespaces/default/widgets", &|k: &str| (k == "watch").then_some("true"), false, 200, Duration::from_secs(300), Default::default());
        let text = apiserver(&[("pods".into(), 3)]);
        assert!(text.contains("apiserver_request_total{verb=\"LIST\",group=\"kib.test\",version=\"v1\",resource=\"widgets\",subresource=\"\",scope=\"namespace\",code=\"200\",component=\"apiserver\",dry_run=\"\"} 1"), "{text}");
        assert!(text.contains("verb=\"WATCH\",group=\"kib.test\""));
        assert!(text.contains("apiserver_request_duration_seconds_bucket{verb=\"LIST\",group=\"kib.test\",version=\"v1\",resource=\"widgets\",subresource=\"\",scope=\"namespace\",component=\"apiserver\",dry_run=\"\",le=\"0.025\"} 0"));
        assert!(text.contains("resource=\"widgets\",subresource=\"\",scope=\"namespace\",component=\"apiserver\",dry_run=\"\",le=\"0.05\"} 1"));
        assert!(!text.contains("apiserver_request_duration_seconds_count{verb=\"WATCH\",group=\"kib.test\""));
        assert!(text.contains("apiserver_storage_objects{resource=\"pods\"} 3"));
        assert!(text.contains("process_resident_memory_bytes "));
    }

    #[test]
    fn label_extraction_matches_rbac_attrs() {
        let cases: &[(&str, &str, &[(&str, &str)], bool)] = &[
            ("GET", "/healthz", &[], false),
            ("HEAD", "/version", &[], false),
            ("POST", "/api/v1", &[], false),
            ("PROPFIND", "/apis", &[], false),
            ("GET", "/api/v1/pods", &[], false),
            ("GET", "/api/v1/pods", &[("watch", "true")], false),
            ("GET", "/api/v1/pods", &[("watch", "1")], false),
            ("GET", "/api/v1/pods", &[("fieldSelector", "metadata.name=p1")], false),
            ("GET", "/api/v1/pods", &[("fieldSelector", "metadata.name!=p1")], false),
            ("GET", "/api/v1/pods", &[("fieldSelector", "spec.nodeName=n1,metadata.name==p1")], false),
            ("GET", "/api/v1/watch/namespaces/default/pods", &[], false),
            ("GET", "/api/v1/namespaces/default/pods/p1", &[], false),
            ("HEAD", "/api/v1/namespaces/default/pods/p1", &[], false),
            ("POST", "/api/v1/namespaces/default/pods", &[], false),
            ("PUT", "/api/v1/namespaces/default/pods/p1", &[], false),
            ("PATCH", "/api/v1/namespaces/default/pods/p1", &[], false),
            ("PATCH", "/api/v1/namespaces/default/pods/p1", &[], true),
            ("DELETE", "/api/v1/namespaces/default/pods", &[], false),
            ("DELETE", "/api/v1/namespaces/default/pods/p1", &[], false),
            ("GET", "/api/v1/namespaces/default/pods/p1/status", &[], false),
            ("POST", "/api/v1/namespaces/default/pods/p1/exec", &[], false),
            ("GET", "/api/v1/namespaces/default/pods/p1/proxy/a/b/c/d", &[], false),
            ("PUT", "/api/v1/namespaces/default/finalize", &[], false),
            ("PUT", "/api/v1/namespaces/default/status", &[], false),
            ("GET", "/api/v1/namespaces/default", &[], false),
            ("PATCH", "/apis/apps/v1/namespaces/prod/deployments/web/scale", &[], false),
            ("OPTIONS", "/api/v1/namespaces/default/pods/p1", &[], false),
        ];
        for &(method, path, qs, apply) in cases {
            let q_owned = |k: &str| qs.iter().find(|(qk, _)| *qk == k).map(|(_, v)| (*v).to_string());
            let q_ref = |k: &str| qs.iter().find(|(qk, _)| *qk == k).map(|(_, v)| *v);
            let a = crate::rbac::attrs(method, path, &q_owned);
            let seg: Vec<&str> = path.split('/').filter(|x| !x.is_empty()).collect();
            let version = match seg.as_slice() {
                ["api", v, ..] => *v,
                ["apis", _, v, ..] => *v,
                _ => "",
            };
            let expected = if a.path.is_some() {
                [a.verb.to_ascii_uppercase(), String::new(), String::new(), String::new(), String::new(), String::new()]
            } else {
                let scope = if !a.name.is_empty() { "resource" } else if !a.ns.is_empty() { "namespace" } else { "cluster" };
                let verb = match a.verb.as_str() {
                    "get" => "GET", "list" => "LIST", "watch" => "WATCH", "create" => "POST", "update" => "PUT",
                    "patch" if apply => "APPLY", "patch" => "PATCH", "delete" | "deletecollection" => "DELETE", v => v,
                };
                let verb = if matches!(a.sub.as_str(), "exec" | "attach" | "portforward" | "proxy") { "CONNECT" } else { verb };
                [verb.to_string(), a.group, version.to_string(), a.resource, a.sub, scope.to_string()]
            };
            let (v, [g, ver, res, sub, scope]) = extract_labels(method, path, &q_ref, apply);
            let got = [v.into_owned(), g.into(), ver.into(), res.into(), sub.into(), scope.into()];
            assert_eq!(got, expected, "{method} {path} qs={qs:?} apply={apply}");
        }
    }
}
