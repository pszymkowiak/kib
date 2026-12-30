//! What a pod's annotations ask of its node (`kib.io/...`). A node may change its pods' status
//! but not their metadata (the Node authorizer), so a request is a value a user sets
//! (`kubectl annotate`) and the node remembers, in the pod's directory (kib/asked.json), which
//! values it already acted on: each new value is acted on once, whatever restarts of kib.
use super::*;

/// Where the request annotations' values last acted on are kept, in the pod's directory.
const ASKED: &str = "kib/asked.json";

/// The annotations that ask for something once per value, and their values.
fn requests(pod: &Value) -> BTreeMap<String, String> {
    pod["metadata"]["annotations"].as_object().into_iter().flatten()
        .filter(|(k, _)| k.as_str() == "kib.io/signal" || k.starts_with("kib.io/signal-") || k.as_str() == "kib.io/reset-restarts")
        .map(|(k, v)| (k.clone(), s(v).to_string())).collect()
}

/// The requests of `now` that `before` had not acted on yet: a new annotation, or a new value.
fn new_requests(before: &BTreeMap<String, String>, now: &BTreeMap<String, String>) -> Vec<(String, String)> {
    now.iter().filter(|(k, v)| before.get(*k) != Some(*v)).map(|(k, v)| (k.clone(), v.clone())).collect()
}

/// Acts on the pod's new requests. A pod seen for the first time (no record yet) acts on none:
/// what it was made with (a Deployment's template) is no request of the moment.
pub(super) fn handle(rt: &Runtime, sb: &Sandbox) {
    // One look at a time: two must not act on the same new value.
    static ONE: Mutex<()> = Mutex::new(());
    let _one = lock(&ONE);
    let pod = lock(&sb.pod).clone();
    let file = sb.dir.join(ASKED);
    let now = requests(&pod);
    let before: Option<BTreeMap<String, String>> = fs::read(&file).ok().and_then(|b| serde_json::from_slice(&b).ok());
    if before.as_ref() == Some(&now) {
        return;
    }
    for (k, v) in before.as_ref().map(|b| new_requests(b, &now)).unwrap_or_default() {
        if k == "kib.io/signal" {
            signal(sb, &pod, None, &v);
        } else if let Some(c) = k.strip_prefix("kib.io/signal-") {
            signal(sb, &pod, Some(c), &v);
        } else if k == "kib.io/reset-restarts" && !v.is_empty() {
            reset_restarts(rt, sb, &pod);
        }
    }
    if let Err(e) = write_fresh(&file, serde_json::to_string(&now).unwrap_or_default().as_bytes()) {
        debug!("pod {}: {ASKED}: {e}", sb.key);
    }
}

/// `kib.io/reset-restarts`: the containers' restart counts back to 0 (their back-off too).
fn reset_restarts(rt: &Runtime, sb: &Sandbox, pod: &Value) {
    let mut were = Vec::new();
    for (list, specs) in [(&sb.init, &pod["spec"]["initContainers"]), (&sb.main, &pod["spec"]["containers"])] {
        for (st, c) in lock(list).iter_mut().zip(specs.as_array().into_iter().flatten()) {
            if st.restarts > 0 {
                were.push(format!("{}: {}", s(&c["name"]), st.restarts));
                st.restarts = 0;
            }
        }
    }
    let said = if were.is_empty() { "none had restarted".to_string() } else { were.join(", ") };
    info!("pod {}: restart counts set back to 0 ({said})", sb.key);
    event(pod, None, false, "RestartCountReset", &format!("Restart counts set back to 0 ({said}), as kib.io/reset-restarts asked"));
    report(rt, sb);
}

/// Seconds between two liveness restarts of containers of pods with the same controller on
/// this node (`--liveness-restart-spacing`; 0, the default: none, as kubelet).
static SPACING: AtomicU32 = AtomicU32::new(0);

pub fn set_liveness_spacing(seconds: Option<u32>) {
    if let Some(s) = seconds {
        SPACING.store(s, SeqCst);
    }
}

/// The last liveness restart on this node of a container of each controller (its UID).
static LAST_RESTART: Mutex<Option<HashMap<String, Instant>>> = Mutex::new(None);

/// Whether a liveness restart of a pod of `owner` must wait: another of its pods here was
/// restarted less than `spacing` ago. Otherwise this one is counted as the owner's last.
fn staggered(owner: &str, spacing: Duration, now: Instant) -> Option<Duration> {
    let mut last = lock(&LAST_RESTART);
    let map = last.get_or_insert_with(HashMap::new);
    map.retain(|_, t| now.duration_since(*t) < spacing.max(Duration::from_secs(1)));
    if let Some(t) = map.get(owner) {
        return Some(now.duration_since(*t));
    }
    map.insert(owner.to_string(), now);
    None
}

/// Whether a container whose `kind` probe ("Liveness", "Startup") failed `fails` times, its
/// threshold `failures`, is to be spared the restart for now: `kib.io/liveness: paused` (or
/// `kib.io/startup: paused`) on the pod; or, for liveness, another pod of its controller on
/// this node was restarted for its liveness less than `--liveness-restart-spacing` ago (a
/// dependency down fails them all at once: restarted one at a time, those that recover
/// meanwhile are not). Said once per run of failures, when it reaches the threshold; the
/// probe goes on, and the next failure asks again.
pub(super) fn spare(sb: &Sandbox, container: &str, kind: &str, fails: u64, failures: u64) -> bool {
    let pod = lock(&sb.pod).clone();
    let key = format!("kib.io/{}", kind.to_ascii_lowercase());
    let list = || if inits_of(&pod).iter().any(|c| c["name"] == container) { "initContainers" } else { "containers" };
    if pod["metadata"]["annotations"][&key].as_str().map(str::trim) == Some("paused") {
        if fails == failures {
            warn!("pod {}: {container}: {} probe failed {fails} times, not restarted: {key} is paused", sb.key, kind.to_ascii_lowercase());
            event(&pod, Some((list(), container)), true, "Unhealthy", &format!("{kind} probe failed {fails} times; container not restarted: {key} is paused"));
        }
        return true;
    }
    let spacing = SPACING.load(SeqCst);
    let owner = pod["metadata"]["ownerReferences"].as_array().into_iter().flatten().find(|o| o["controller"] == true);
    let (Some(owner), true) = (owner, kind == "Liveness" && spacing > 0) else { return false };
    let Some(ago) = staggered(&format!("{}/{}", s(&owner["uid"]), container), Duration::from_secs(spacing as u64), Instant::now()) else { return false };
    let what = format!("{} {}", s(&owner["kind"]), s(&owner["name"]));
    if fails == failures {
        warn!("pod {}: {container}: liveness probe failed {fails} times, restart delayed: another pod of {what} was restarted here {}s ago", sb.key, ago.as_secs());
        event(&pod, Some((list(), container)), true, "Unhealthy", &format!("Liveness probe failed {fails} times; restart delayed: another pod of {what} was restarted on this node {}s ago \
            (restarts are staggered, one per {spacing}s per controller and container on a node; other nodes are not seen)", ago.as_secs()));
    } else {
        debug!("pod {}: {container}: restart still delayed ({what} restarted {}s ago)", sb.key, ago.as_secs());
    }
    true
}

/// The signal of a `kib.io/signal` value: `HUP`, `SIGHUP@3` (what follows @ only makes the
/// value a new one, so the same signal can be asked again).
fn signal_of(value: &str) -> Option<i32> {
    crate::sig::number(value.split('@').next().unwrap_or(""))
}

/// How a signal reaches a container whose init is `pid`: through the init, which passes it on
/// to the command; SIGKILL to the init itself (the container ends); the others (SIGSTOP,
/// SIGCONT...) to every process of the container but the init.
#[derive(Debug, PartialEq)]
enum Route {
    Init,
    Kill,
    All,
}

fn route(sig: i32, stop: i32) -> Route {
    match sig {
        libc::SIGKILL => Route::Kill,
        // The init turns SIGTERM into the container's stop signal: another one asked as such
        // goes around it.
        libc::SIGTERM if stop != libc::SIGTERM => Route::All,
        s if crate::sig::passed_on(s) => Route::Init,
        _ => Route::All,
    }
}

/// Sends `value`'s signal to the running containers of the pod (to `only`, when named).
fn signal(sb: &Sandbox, pod: &Value, only: Option<&str>, value: &str) {
    let key = match only {
        Some(c) => format!("kib.io/signal-{c}"),
        None => "kib.io/signal".into(),
    };
    let Some(sig) = signal_of(value) else {
        warn!("pod {}: {key}: unknown signal {value:?}", sb.key);
        event(pod, None, true, "FailedSignal", &format!("{key}: unknown signal {value:?}"));
        return;
    };
    let name = crate::sig::name(sig);
    let inits: Vec<String> = inits_of(pod).iter().map(|c| s(&c["name"]).to_string()).collect();
    let eph = lock(&sb.eph_names).clone();
    let mut pids: Vec<(String, u32)> = lock(&sb.pids).iter().filter(|(n, _)| !eph.contains(n)).map(|(n, p)| (n.clone(), *p)).collect();
    pids.sort();
    if let Some(c) = only {
        pids.retain(|(n, _)| n == c);
        if pids.is_empty() {
            warn!("pod {}: {key}: container {c} is not running", sb.key);
            event(pod, None, true, "FailedSignal", &format!("{key}: container {c} is not running, {name} not sent"));
            return;
        }
    }
    for (c, pid) in pids {
        let list = if inits.contains(&c) { "initContainers" } else { "containers" };
        // A command that is PID 1 itself has no init before it: it gets every signal as it is.
        let pid1 = crate::pid1::stop_signal(&sb.dir.join("c").join(&c)).is_some();
        let spec: Value = fs::read(sb.dir.join("c").join(&c).join("kib/spec")).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default();
        let how = route(sig, if pid1 { libc::SIGTERM } else { crate::sig::stop_signal(&spec) });
        let sent = match how {
            Route::Init | Route::Kill => unsafe { libc::kill(pid as i32, sig) == 0 },
            Route::All => {
                let procs = crate::metrics::cgroup_of(pid)
                    .and_then(|cg| fs::read_to_string(Path::new("/sys/fs/cgroup").join(cg.trim_start_matches('/')).join("cgroup.procs")).ok())
                    .unwrap_or_default();
                let others: Vec<i32> = procs.lines().filter_map(|l| l.trim().parse().ok()).filter(|p| pid1 || *p != pid as i32).collect();
                others.iter().map(|p| unsafe { libc::kill(*p, sig) == 0 }).fold(!others.is_empty(), |a, b| a && b)
            }
        };
        if !sent {
            warn!("pod {}: {key}: {name} to {c}: {}", sb.key, std::io::Error::last_os_error());
            event(pod, Some((list, &c)), true, "FailedSignal", &format!("{name} could not be sent to container {c}"));
            continue;
        }
        info!("pod {}: {c}: {name} sent ({key})", sb.key);
        let note = match how {
            Route::Init => String::new(),
            Route::Kill => ": the container is killed, then restarted as its restartPolicy says".into(),
            Route::All if pid1 => ": to each of its processes".into(),
            Route::All => format!(": to each of its processes (kib's init does not pass {name} on)"),
        };
        event(pod, Some((list, &c)), false, "Signaled", &format!("Sent {name} to container {c}{note}"));
    }
}

/// Memory QoS (KEP-2570, kubelet's MemoryQoS gate): off unless the node runs with
/// `--memory-qos`; a pod's `kib.io/memory-qos: "on"`/`"off"` overrides the node's choice.
static MEMORY_QOS: AtomicBool = AtomicBool::new(false);
/// kubelet's memoryThrottlingFactor, in thousandths (0.9).
static THROTTLING: AtomicU32 = AtomicU32::new(900);

pub fn set_memory_qos(on: bool, factor: Option<f64>) {
    MEMORY_QOS.store(on, SeqCst);
    match factor {
        Some(f) if f > 0.0 && f <= 1.0 => THROTTLING.store((f * 1000.0).round() as u32, SeqCst),
        Some(f) => warn!("--memory-throttling-factor {f}: must be above 0 and at most 1; 0.9 kept"),
        None => {}
    }
}

/// memory.min and memory.high of a container, as kubelet sets them with MemoryQoS: memory.min
/// its memory request, memory.high between the request and the limit (or the node's memory,
/// without one) at the throttling factor, in whole pages; none when the request is the limit
/// (Guaranteed: the limit itself is the line), nor one not above the request.
fn memory_qos(request: u64, limit: u64, node: u64, factor: f64, page: u64) -> Vec<(&'static str, String)> {
    let mut out = Vec::new();
    if request != 0 {
        out.push(("memory.min", request.to_string()));
    }
    if request != limit {
        let top = if limit != 0 { limit } else { node };
        if top > 0 {
            let high = ((request as f64 + (top as f64 - request as f64) * factor) / page as f64).floor() as u64 * page;
            if high > request {
                out.push(("memory.high", high.to_string()));
            }
        }
    }
    out
}

/// The node's memory, in bytes.
fn node_memory() -> u64 {
    static MEM: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *MEM.get_or_init(|| {
        fs::read_to_string("/proc/meminfo").unwrap_or_default().lines().find_map(|l| l.strip_prefix("MemTotal:"))
            .and_then(|v| v.split_whitespace().next()?.parse::<u64>().ok()).map_or(0, |kb| kb * 1024)
    })
}

/// Whether the pod's memory requests are kept for it (memory.min): its annotation, else the node's flag.
pub(super) fn memory_qos_of(pod: &Value) -> bool {
    match pod["metadata"]["annotations"]["kib.io/memory-qos"].as_str().map(str::trim) {
        Some("on") => true,
        Some("off") => false,
        _ => MEMORY_QOS.load(SeqCst),
    }
}

/// The burst (cpu.max.burst) the pod's annotation gives something limited to `limit` cores.
pub(super) fn burst_of(pod: &Value, limit: Option<f64>) -> Option<u64> {
    cpu_burst(pod["metadata"]["annotations"]["kib.io/cpu-burst"].as_str()?.trim(), limit).ok().flatten()
}

/// What kib adds to a container's cgroup settings (`cgroup_resources`) from the node's flags and
/// the pod's annotations; `res` is the container's resources (requests and limits), `dir` the
/// pod's directory (its writable layers' disk). With `all`
/// (an update of a running container), what does not apply any more is said too.
pub(super) fn tune(resources: &mut Value, pod: &Value, res: &Value, dir: &Path, all: bool) {
    if !CGROUP_V2.get_or_init(|| Path::new("/sys/fs/cgroup/cgroup.controllers").exists()).to_owned() {
        return; // the unified keys are cgroup v2's
    }
    let ann = |k: &str| pod["metadata"]["annotations"][k].as_str().map(str::trim);
    let mut put = |k: &str, v: String| {
        if !resources["unified"].is_object() {
            resources["unified"] = json!({});
        }
        resources["unified"][k] = json!(v);
    };
    if memory_qos_of(pod) {
        let q = |f: &str| obj::quantity(&res[f]["memory"]).map_or(0, |m| m.max(0.0) as u64);
        let page = (unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).max(4096) as u64;
        let set = memory_qos(q("requests"), q("limits"), node_memory(), THROTTLING.load(SeqCst) as f64 / 1000.0, page);
        if all {
            put("memory.min", "0".into());
            put("memory.high", "max".into());
        }
        for (k, v) in set {
            put(k, v);
        }
    }
    let bad = |what: &str, e: &str| {
        warn!("pod {}: {what}: {e}", s(&pod["metadata"]["name"]));
        if !all {
            event(pod, None, true, "InvalidAnnotation", &format!("{what}: {e}"));
        }
    };
    let io_max_v = ann("kib.io/io-max");
    let io_weight = ann("kib.io/io-weight");
    if (io_max_v.is_some() || io_weight.is_some()) && !io_here() {
        warn!("pod {}: kib.io/io-max, kib.io/io-weight: no io controller in /sys/fs/cgroup; not set", s(&pod["metadata"]["name"]));
    } else {
        if let Some(v) = io_max_v {
            match (io_max(v), disk_of(dir)) {
                (Ok(_), _) if !cgroup_has("io.max") => warn!("pod {}: kib.io/io-max: this kernel has no io.max (blk-throttle); not set", s(&pod["metadata"]["name"])),
                (Ok(line), Some((ma, mi))) => put("io.max", format!("{ma}:{mi} {line}")),
                (Ok(_), None) => warn!("pod {}: kib.io/io-max: no block device found under {}; not set", s(&pod["metadata"]["name"]), dir.display()),
                (Err(e), _) => bad("kib.io/io-max", &e),
            }
        }
        if let Some(w) = io_weight {
            // io.weight is io.cost's (and the I/O schedulers' that read it); BFQ has its own
            // (1 to 1000); a kernel with neither has none, and the runtime would fail on it.
            match w.parse::<u32>() {
                Ok(n) if (1..=10000).contains(&n) && cgroup_has("io.weight") => put("io.weight", format!("default {n}")),
                Ok(n) if (1..=10000).contains(&n) && cgroup_has("io.bfq.weight") => put("io.bfq.weight", format!("default {}", n.min(1000))),
                Ok(n) if (1..=10000).contains(&n) => warn!("pod {}: kib.io/io-weight: this kernel has no io.weight (io.cost) nor io.bfq.weight; not set", s(&pod["metadata"]["name"])),
                _ => bad("kib.io/io-weight", &format!("{w:?}: a weight from 1 to 10000 (100 by default)")),
            }
        }
    }
    if let Some(b) = ann("kib.io/cpu-burst") {
        match cpu_burst(b, obj::quantity(&res["limits"]["cpu"])) {
            // A container of the pod without a cpu limit: none to burst over.
            Ok(None) => debug!("pod {}: kib.io/cpu-burst: a container without a cpu limit; none set", s(&pod["metadata"]["name"])),
            Ok(Some(_)) if !cgroup_has("cpu.max.burst") => warn!("pod {}: kib.io/cpu-burst: this kernel has no cpu.max.burst (5.14 and later); not set", s(&pod["metadata"]["name"])),
            Ok(Some(us)) => put("cpu.max.burst", us.to_string()),
            Err(e) => bad("kib.io/cpu-burst", &e),
        }
    }
}

/// The values of an io.max line from `kib.io/io-max` (`rbps=50M,wbps=20M,riops=1000,wiops=500`,
/// quantities or `max`).
fn io_max(value: &str) -> Result<String, String> {
    let mut out = Vec::new();
    for part in value.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let (k, v) = part.split_once('=').ok_or_else(|| format!("{part:?}: not key=value"))?;
        let k = k.trim();
        if !["rbps", "wbps", "riops", "wiops"].contains(&k) {
            return Err(format!("{k:?}: not one of rbps, wbps, riops, wiops"));
        }
        let v = v.trim();
        let n = if v == "max" {
            "max".to_string()
        } else {
            let q = obj::quantity(&json!(v)).filter(|q| *q >= 1.0).ok_or_else(|| format!("{k}={v}: not a positive quantity (50M, 1000) nor max"))?;
            (q.round() as u64).to_string()
        };
        out.push(format!("{k}={n}"));
    }
    if out.is_empty() {
        return Err("no limit given".into());
    }
    Ok(out.join(" "))
}

/// The whole disk (major, minor) a path is on, as the io controller takes it: the device of its
/// filesystem (or the device its mount names, for btrfs or ZFS's anonymous ones), and for a
/// partition the disk it is part of; a device-mapper or md device (LVM, RAID) is its own.
fn disk_of(path: &Path) -> Option<(u32, u32)> {
    use std::os::unix::fs::MetadataExt;
    let dev = fs::metadata(path).ok()?.dev();
    let (mut ma, mut mi) = (libc::major(dev), libc::minor(dev));
    if ma == 0 {
        let source = mount_source(&fs::read_to_string("/proc/self/mountinfo").ok()?, path)?;
        let rdev = fs::metadata(source.strip_prefix("/dev/").map(|_| source.as_str())?).ok()?.rdev();
        (ma, mi) = (libc::major(rdev), libc::minor(rdev));
    }
    whole_disk(Path::new("/sys/dev/block"), ma, mi)
}

/// The device a path's mount names (its source in mountinfo): the longest mount point over it.
fn mount_source(mountinfo: &str, path: &Path) -> Option<String> {
    let p = path.to_string_lossy();
    mountinfo.lines().filter_map(|l| {
        let f: Vec<&str> = l.split(' ').collect();
        let at = f.get(4)?.replace("\\040", " ");
        let sep = f.iter().position(|x| *x == "-")?;
        let under = p == at || at == "/" || p.starts_with(&format!("{at}/"));
        let source = f.get(sep + 2)?.to_string();
        under.then(|| (at.len(), source))
    }).max_by_key(|(n, _)| *n).map(|(_, s)| s)
}

/// The disk a block device is: itself, or for a partition its parent's (sysfs's `partition`).
fn whole_disk(sys: &Path, ma: u32, mi: u32) -> Option<(u32, u32)> {
    let me = sys.join(format!("{ma}:{mi}"));
    if !me.exists() {
        return None;
    }
    if !me.join("partition").exists() {
        return Some((ma, mi));
    }
    let parent = fs::canonicalize(&me).ok()?.parent()?.join("dev");
    let (a, b) = fs::read_to_string(parent).ok()?.trim().split_once(':').map(|(a, b)| (a.parse().ok(), b.parse().ok()))?;
    Some((a?, b?))
}

/// Whether the io controller is there for the containers' cgroups.
fn io_here() -> bool {
    fs::read_to_string("/sys/fs/cgroup/cgroup.controllers").unwrap_or_default().split_whitespace().any(|c| c == "io")
}

/// cpu.max.burst, in microseconds of each 100 ms period, of a `kib.io/cpu-burst` quantity
/// (200m: 20 ms) for a container whose cpu limit is `limit` cores: only with a limit (none
/// without), and at most the limit's quota, as the kernel takes it.
fn cpu_burst(value: &str, limit: Option<f64>) -> Result<Option<u64>, String> {
    let q = obj::quantity(&json!(value)).filter(|q| *q >= 0.0).ok_or_else(|| format!("{value:?} is not a cpu quantity (200m, 1)"))?;
    let Some(limit) = limit else { return Ok(None) };
    // As cgroup_resources makes the quota: whole millicores, 100 µs each, 1 ms at least.
    let quota = (((limit * 1000.0).round() as u64) * 100).max(1000);
    Ok(Some((((q * 1000.0).round() as u64) * 100).min(quota)))
}

/// Whether the kernel has a cgroup file (cpu.max.burst is 5.14's, io.weight io.cost's...): a
/// cgroup under the root with the controller shows it. The runtime fails a container whose
/// settings name a file that is not there.
fn cgroup_has(file: &str) -> bool {
    static SEEN: Mutex<Option<HashMap<String, bool>>> = Mutex::new(None);
    let mut seen = lock(&SEEN);
    *seen.get_or_insert_with(HashMap::new).entry(file.to_string())
        .or_insert_with(|| fs::read_dir("/sys/fs/cgroup").into_iter().flatten().flatten().any(|e| e.path().join(file).exists()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_qos_as_kubelet() {
        let mi = 1u64 << 20;
        // Burstable with a limit: min the request, high between them at 0.9, in pages.
        assert_eq!(memory_qos(100 * mi, 200 * mi, 0, 0.9, 4096), vec![("memory.min", (100 * mi).to_string()), ("memory.high", (190 * mi).to_string())]);
        // A limit alone: 90 % of it.
        assert_eq!(memory_qos(0, 100 * mi, 0, 0.9, 4096), vec![("memory.high", "94371840".to_string())]);
        // Guaranteed: min only.
        assert_eq!(memory_qos(64 * mi, 64 * mi, 0, 0.9, 4096), vec![("memory.min", (64 * mi).to_string())]);
        // No limit: the node's memory is the top; BestEffort (neither) gets nothing, as with kubelet.
        assert_eq!(memory_qos(200 * mi, 0, 1000 * mi, 0.5, 4096), vec![("memory.min", (200 * mi).to_string()), ("memory.high", (600 * mi).to_string())]);
        assert!(memory_qos(0, 0, 1000 * mi, 0.5, 4096).is_empty());
        // Rounded down to a page.
        assert_eq!(memory_qos(0, 10_001, 0, 1.0, 4096), vec![("memory.high", "8192".to_string())]);
        assert!(memory_qos(0, 0, 0, 0.9, 4096).is_empty());
    }

    #[test]
    fn cpu_burst_of_a_quota() {
        assert_eq!(cpu_burst("200m", Some(1.0)), Ok(Some(20000)));
        assert_eq!(cpu_burst("0.5", Some(2.0)), Ok(Some(50000)));
        // At most the quota.
        assert_eq!(cpu_burst("2", Some(0.5)), Ok(Some(50000)));
        assert_eq!(cpu_burst("200m", None), Ok(None));
        assert!(cpu_burst("lots", Some(1.0)).is_err());
        assert!(cpu_burst("-1", Some(1.0)).is_err());
    }

    #[test]
    fn io_limits_and_their_disk() {
        assert_eq!(io_max("rbps=50M,wbps=20Mi, riops=1000,wiops=max"), Ok("rbps=50000000 wbps=20971520 riops=1000 wiops=max".to_string()));
        assert!(io_max("rbps=fast").is_err());
        assert!(io_max("speed=1").is_err());
        assert!(io_max("").is_err());
        let info = "22 1 8:2 / / rw,relatime shared:1 - ext4 /dev/sda2 rw\n\
            40 22 0:45 / /var/lib/kib rw,relatime shared:2 - btrfs /dev/nvme0n1p3 rw\n\
            41 22 0:46 / /var/lib/kibble rw - tmpfs tmpfs rw\n";
        assert_eq!(mount_source(info, Path::new("/var/lib/kib/pods/x")).as_deref(), Some("/dev/nvme0n1p3"));
        assert_eq!(mount_source(info, Path::new("/var/lib/kibx")).as_deref(), Some("/dev/sda2"));
        assert_eq!(mount_source(info, Path::new("/var/lib/kibble")).as_deref(), Some("tmpfs"));
        // sysfs as the kernel lays it out: a partition under its disk, a dm device on its own.
        let sys = std::env::temp_dir().join(format!("kib-sysblock-{}", std::process::id()));
        let _ = fs::remove_dir_all(&sys);
        let devices = sys.join("devices");
        fs::create_dir_all(devices.join("sda/sda2")).unwrap();
        fs::create_dir_all(devices.join("dm-0")).unwrap();
        fs::write(devices.join("sda/dev"), "8:0\n").unwrap();
        fs::write(devices.join("sda/sda2/dev"), "8:2\n").unwrap();
        fs::write(devices.join("sda/sda2/partition"), "2\n").unwrap();
        fs::write(devices.join("dm-0/dev"), "253:0\n").unwrap();
        let block = sys.join("block");
        fs::create_dir_all(&block).unwrap();
        std::os::unix::fs::symlink(devices.join("sda"), block.join("8:0")).unwrap();
        std::os::unix::fs::symlink(devices.join("sda/sda2"), block.join("8:2")).unwrap();
        std::os::unix::fs::symlink(devices.join("dm-0"), block.join("253:0")).unwrap();
        assert_eq!(whole_disk(&block, 8, 2), Some((8, 0)));
        assert_eq!(whole_disk(&block, 8, 0), Some((8, 0)));
        assert_eq!(whole_disk(&block, 253, 0), Some((253, 0)));
        assert_eq!(whole_disk(&block, 9, 9), None);
        fs::remove_dir_all(&sys).unwrap();
    }

    #[test]
    fn tune_reads_the_pod() {
        if !Path::new("/sys/fs/cgroup/cgroup.controllers").exists() {
            return;
        }
        let res = json!({"limits": {"memory": "100Mi"}});
        let mut r = json!({"unified": {"memory.swap.max": "0"}});
        tune(&mut r, &json!({"metadata": {"annotations": {"kib.io/memory-qos": "on"}}}), &res, Path::new("/"), false);
        assert_eq!(r["unified"]["memory.high"], "94371840");
        assert_eq!(r["unified"]["memory.swap.max"], "0");
        let mut r = json!({});
        tune(&mut r, &json!({"metadata": {"annotations": {"kib.io/memory-qos": "off"}}}), &res, Path::new("/"), false);
        assert!(r["unified"].is_null());
        let mut r = json!({});
        tune(&mut r, &json!({"metadata": {"annotations": {"kib.io/memory-qos": "on"}}}), &json!({}), Path::new("/"), true);
        assert_eq!(r["unified"]["memory.min"], "0");
    }

    #[test]
    fn requests_are_acted_on_once_per_value() {
        let pod = json!({"metadata": {"annotations": {"kib.io/signal": "HUP@3", "kib.io/signal-web": "USR1", "other": "x"}}});
        let now = requests(&pod);
        assert_eq!(now.len(), 2);
        assert!(new_requests(&now, &now).is_empty());
        let mut before = now.clone();
        before.insert("kib.io/signal".into(), "HUP@2".into());
        assert_eq!(new_requests(&before, &now), vec![("kib.io/signal".to_string(), "HUP@3".to_string())]);
        before.remove("kib.io/signal-web");
        assert_eq!(new_requests(&before, &now).len(), 2);
        // Gone: nothing to do (and the same value set again later is a new request).
        assert!(new_requests(&now, &BTreeMap::new()).is_empty());
    }

    #[test]
    fn a_reset_is_a_request() {
        let pod = json!({"metadata": {"annotations": {"kib.io/reset-restarts": "1", "kib.io/liveness": "paused"}}});
        assert_eq!(requests(&pod).keys().collect::<Vec<_>>(), vec!["kib.io/reset-restarts"]);
    }

    #[test]
    fn a_paused_liveness_spares_the_container() {
        let pod = |ann: Value| Arc::new(json!({"metadata": {"name": "p", "uid": "u", "annotations": ann}, "spec": {"containers": [{"name": "c"}]}}));
        let sb = new_box("pods/d/p", &pod(json!({"kib.io/liveness": "paused"})), 2, None, PathBuf::from("/nonexistent"), Some(String::new()));
        assert!(spare(&sb, "c", "Liveness", 3, 3));
        assert!(spare(&sb, "c", "Liveness", 4, 3));
        assert!(!spare(&sb, "c", "Startup", 3, 3));
        *lock(&sb.pod) = pod(json!({"kib.io/startup": " paused "}));
        assert!(!spare(&sb, "c", "Liveness", 3, 3));
        assert!(spare(&sb, "c", "Startup", 3, 3));
        *lock(&sb.pod) = pod(json!({}));
        assert!(!spare(&sb, "c", "Liveness", 3, 3));
    }

    #[test]
    fn liveness_restarts_are_staggered_per_controller() {
        let t0 = Instant::now();
        let gap = Duration::from_secs(30);
        assert_eq!(staggered("rs-a/c", gap, t0), None);
        assert_eq!(staggered("rs-a/c", gap, t0 + Duration::from_secs(10)), Some(Duration::from_secs(10)));
        assert_eq!(staggered("rs-b/c", gap, t0 + Duration::from_secs(10)), None);
        assert_eq!(staggered("rs-a/c", gap, t0 + Duration::from_secs(31)), None);
        // Through spare: a pod of the same ReplicaSet, the next failure; one without a controller never.
        let pod = |name: &str, owner: Value| Arc::new(json!({"metadata": {"name": name, "uid": name, "ownerReferences": owner}, "spec": {"containers": [{"name": "c"}]}}));
        let rs = json!([{"kind": "ReplicaSet", "name": "web-1", "uid": "rs-spare", "controller": true}]);
        let one = new_box("pods/d/a", &pod("a", rs.clone()), 2, None, PathBuf::from("/nonexistent"), Some(String::new()));
        let two = new_box("pods/d/b", &pod("b", rs), 3, None, PathBuf::from("/nonexistent"), Some(String::new()));
        let lone = new_box("pods/d/l", &pod("l", Value::Null), 4, None, PathBuf::from("/nonexistent"), Some(String::new()));
        // Off by default, as kubelet: both restarted at once.
        assert!(!spare(&one, "c", "Liveness", 3, 3));
        assert!(!spare(&two, "c", "Liveness", 3, 3));
        set_liveness_spacing(Some(30));
        let one = new_box("pods/d/a2", &pod("a2", json!([{"kind": "ReplicaSet", "name": "web-2", "uid": "rs-spare-2", "controller": true}])), 5, None, PathBuf::from("/nonexistent"), Some(String::new()));
        let two = new_box("pods/d/b2", &pod("b2", json!([{"kind": "ReplicaSet", "name": "web-2", "uid": "rs-spare-2", "controller": true}])), 6, None, PathBuf::from("/nonexistent"), Some(String::new()));
        assert!(!spare(&one, "c", "Liveness", 3, 3));
        assert!(spare(&two, "c", "Liveness", 3, 3));
        assert!(spare(&two, "c", "Liveness", 4, 3));
        assert!(!spare(&two, "c", "Startup", 3, 3));
        assert!(!spare(&lone, "c", "Liveness", 3, 3));
        assert!(!spare(&lone, "c", "Liveness", 3, 3));
        set_liveness_spacing(Some(0));
    }

    #[test]
    fn signals_and_their_routes() {
        assert_eq!(signal_of("HUP@3"), Some(libc::SIGHUP));
        assert_eq!(signal_of("SIGUSR2"), Some(libc::SIGUSR2));
        assert_eq!(signal_of("nope@1"), None);
        assert_eq!(route(libc::SIGHUP, libc::SIGTERM), Route::Init);
        assert_eq!(route(libc::SIGTERM, libc::SIGTERM), Route::Init);
        assert_eq!(route(libc::SIGTERM, libc::SIGQUIT), Route::All);
        assert_eq!(route(libc::SIGKILL, libc::SIGTERM), Route::Kill);
        assert_eq!(route(libc::SIGSTOP, libc::SIGTERM), Route::All);
        assert_eq!(route(libc::SIGCONT, libc::SIGTERM), Route::All);
        assert_eq!(route(crate::sig::RTMIN, libc::SIGTERM), Route::All);
    }
}
