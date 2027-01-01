//! `kib cluster`: a local cluster in one command, as kind makes one, from the binary alone.
//! One node: `kib serve` on this host, detached, on a loopback port. Several (or --docker):
//! one privileged container per node on a network of the cluster's own, as hack/cluster.sh
//! makes them, from an image built here once around this very binary. Either way a CA, a
//! token, and a context kib-NAME merged into the user's kubeconfig.
use crate::{client, pki, util, yaml};
use serde_json::{json, Value};
use std::fs;
use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

pub const USAGE: &str = "kib cluster create [NAME]  a local cluster (default name kib), as kind makes one; its
                      context kib-NAME merged into the kubeconfig ($KUBECONFIG, ~/.kube/config)
  --nodes N           N nodes, each a privileged container (node 1 the control plane too);
                      without it one node: `kib serve` on this host, which needs root
  --docker            containers even for one node
  --servers N         N of the nodes are control planes sharing the state by Raft (docs/ha.md)
  --sim N             N more nodes, simulated (as kwok's: label type=kwok, a taint)
  --runtime R         docker or podman (default: docker if it answers, else podman)
  --image IMAGE       the node image (default kib-node:VERSION, built here with this binary)
  --node-args ARGS    more flags for every node (default $KIB_NODE_ARGS)
  --wait D            until every node is Ready (default 60s; 0: do not wait)
  --no-switch         leave the kubeconfig's current context as it is
  --retain            keep what was made when the cluster does not get Ready
kib cluster delete [NAME]  stop it and remove its containers, network, volumes, files and contexts
kib cluster list      the clusters: name, mode, nodes, status, API
kib cluster kubeconfig [NAME]  print its kubeconfig";

const VERSION: &str = env!("CARGO_PKG_VERSION");
/// The label every container, network and volume of a cluster carries, with its name.
const LABEL: &str = "kib.cluster";

/// What `create` was asked, and what `list` and `delete` read back: cluster.json.
#[derive(Debug, Clone, PartialEq)]
pub struct Record {
    pub name: String,
    /// process, docker or podman.
    pub mode: String,
    pub nodes: usize,
    pub servers: usize,
    pub sim: usize,
    pub port: u16,
    pub image: String,
    /// The processes of a cluster on this host: `kib serve`, then the simulated nodes' agent.
    pub pids: Vec<u32>,
    /// The kubeconfig's current context before this cluster's, current again once it is deleted.
    pub previous: String,
}

impl Record {
    fn to_json(&self) -> Value {
        json!({"name": self.name, "mode": self.mode, "nodes": self.nodes, "servers": self.servers, "sim": self.sim,
            "port": self.port, "image": self.image, "pids": self.pids, "previous-context": self.previous, "version": VERSION})
    }

    fn from_json(v: &Value) -> Option<Record> {
        let n = |k: &str| v[k].as_u64().unwrap_or(0) as usize;
        Some(Record {
            name: v["name"].as_str()?.to_string(),
            mode: v["mode"].as_str()?.to_string(),
            nodes: n("nodes"),
            servers: n("servers"),
            sim: n("sim"),
            port: v["port"].as_u64()? as u16,
            image: v["image"].as_str().unwrap_or("").to_string(),
            pids: v["pids"].as_array().into_iter().flatten().filter_map(|p| p.as_u64()).map(|p| p as u32).collect(),
            previous: v["previous-context"].as_str().unwrap_or("").to_string(),
        })
    }

    fn api(&self) -> String {
        format!("https://127.0.0.1:{}", self.port)
    }

    fn total(&self) -> usize {
        self.nodes + self.sim
    }
}

pub fn main(args: &[String]) -> Result<(), String> {
    let rest = args.get(1..).unwrap_or(&[]);
    match args.first().map(String::as_str) {
        Some("create") => create(rest),
        Some("delete") => delete(rest),
        Some("list" | "ls") => list(),
        Some("kubeconfig") => {
            let o = Opts::parse(rest)?;
            let f = cluster_dir(&o.name).join("kubeconfig");
            let text = fs::read_to_string(&f).map_err(|_| format!("no cluster {} (kib cluster list)", o.name))?;
            print!("{text}");
            Ok(())
        }
        _ => Err(format!("usage:\n{USAGE}")),
    }
}

/// The options of create, delete and kubeconfig.
#[derive(Debug, Default)]
struct Opts {
    name: String,
    nodes: Option<usize>,
    servers: usize,
    sim: usize,
    docker: bool,
    runtime: Option<String>,
    image: Option<String>,
    node_args: Vec<String>,
    wait: Duration,
    switch: bool,
    retain: bool,
}

impl Opts {
    fn parse(args: &[String]) -> Result<Opts, String> {
        let mut o = Opts { servers: 1, wait: Duration::from_secs(60), switch: true, ..Default::default() };
        o.node_args = std::env::var("KIB_NODE_ARGS").unwrap_or_default().split_whitespace().map(String::from).collect();
        let mut name = None;
        let mut it = args.iter();
        while let Some(a) = it.next() {
            let mut value = || it.next().cloned().ok_or_else(|| format!("{a} takes a value"));
            let count = |v: String| v.parse::<usize>().map_err(|_| format!("{a} {v}: a number expected"));
            match a.as_str() {
                "--nodes" => o.nodes = Some(count(value()?)?),
                "--servers" => o.servers = count(value()?)?,
                "--sim" => o.sim = count(value()?)?,
                "--runtime" => o.runtime = Some(value()?),
                "--image" => o.image = Some(value()?),
                "--node-args" => o.node_args = value()?.split_whitespace().map(String::from).collect(),
                "--wait" => {
                    let v = value()?;
                    o.wait = util::duration(&v).ok_or_else(|| format!("--wait {v}: a duration expected (60s, 2m)"))?;
                }
                "--docker" => o.docker = true,
                "--no-switch" => o.switch = false,
                "--retain" => o.retain = true,
                "--name" => name = Some(value()?),
                x if x.starts_with('-') => return Err(format!("{x}: unknown option\nusage:\n{USAGE}")),
                x if name.is_none() => name = Some(x.to_string()),
                x => return Err(format!("{x}: one cluster name at a time")),
            }
        }
        o.name = name.unwrap_or_else(|| "kib".into());
        valid_name(&o.name)?;
        if let Some(r) = o.runtime.as_deref().filter(|r| !matches!(*r, "docker" | "podman")) {
            return Err(format!("--runtime {r}: docker or podman"));
        }
        Ok(o)
    }
}

/// A cluster's name: it names containers (kib-NAME-1), a network and a context, so a DNS
/// label, short, starting with a letter (never kib-1, the names of hack/cluster.sh's nodes).
pub fn valid_name(n: &str) -> Result<(), String> {
    let ok = !n.is_empty() && n.len() <= 32 && n.starts_with(|c: char| c.is_ascii_lowercase()) && !n.ends_with('-')
        && n.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
    if ok {
        Ok(())
    } else {
        Err(format!("{n:?}: a cluster's name is up to 32 lowercase letters, digits and '-', starting with a letter"))
    }
}

/// A free TCP port on loopback, other than those given (the ports of the other clusters, which
/// take theirs again when they start).
pub fn free_port(avoid: &[u16]) -> Result<u16, String> {
    for _ in 0..64 {
        let l = std::net::TcpListener::bind("127.0.0.1:0").map_err(|e| format!("no free port on 127.0.0.1: {e}"))?;
        let port = l.local_addr().map_err(|e| e.to_string())?.port();
        if !avoid.contains(&port) {
            return Ok(port);
        }
    }
    Err("no free port on 127.0.0.1".into())
}

fn euid() -> u32 {
    #[cfg(unix)]
    {
        unsafe { libc::geteuid() }
    }
    #[cfg(not(unix))]
    1000
}

/// The user kib works for: under sudo the one who ran it (their home, their kubeconfig), with
/// the uid and gid their files are given back to.
fn user() -> (PathBuf, Option<(u32, u32)>) {
    if euid() == 0 {
        if let (Ok(name), Ok(uid), Ok(gid)) = (std::env::var("SUDO_USER"), std::env::var("SUDO_UID"), std::env::var("SUDO_GID")) {
            let home = fs::read_to_string("/etc/passwd").unwrap_or_default().lines()
                .map(|l| l.split(':').collect::<Vec<_>>()).find(|f| f.len() > 5 && f[0] == name).map(|f| PathBuf::from(f[5]));
            if let (Some(home), Ok(uid), Ok(gid)) = (home, uid.parse(), gid.parse()) {
                if uid != 0 {
                    return (home, Some((uid, gid)));
                }
            }
        }
    }
    let home = std::env::var("HOME").or_else(|_| std::env::var("USERPROFILE")).unwrap_or_else(|_| "/root".into());
    (PathBuf::from(home), None)
}

fn give_back(path: &Path) {
    #[cfg(unix)]
    if let (_, Some((uid, gid))) = user() {
        if let Ok(c) = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()) {
            unsafe { libc::chown(c.as_ptr(), uid, gid) };
        }
    }
    #[cfg(not(unix))]
    let _ = path;
}

fn clusters_root() -> PathBuf {
    #[cfg(windows)]
    if let Some(d) = std::env::var_os("LOCALAPPDATA") {
        return PathBuf::from(d).join("kib/clusters");
    }
    let data = std::env::var("XDG_DATA_HOME").ok().filter(|d| d.starts_with('/')).map(PathBuf::from)
        .unwrap_or_else(|| user().0.join(".local/share"));
    data.join("kib/clusters")
}

/// Where `kib telemetry off` is kept for the user kib works for: what their commands and the
/// clusters they make go by.
pub fn telemetry_file() -> PathBuf {
    std::env::var("XDG_STATE_HOME").ok().filter(|d| d.starts_with('/')).map(PathBuf::from)
        .unwrap_or_else(|| user().0.join(".local/state")).join("kib/telemetry")
}

/// Keeps telemetry off, or not any more, for this user: their commands, and the clusters they
/// made in containers, whose nodes see it at once (their pki is mounted as /etc/kib).
pub fn keep_telemetry(off: bool) -> Result<(), String> {
    let own = telemetry_file();
    if off {
        // The directories made on the way are theirs too, under sudo.
        let missing: Vec<&Path> = own.ancestors().skip(1).take_while(|d| !d.exists()).collect();
        fs::create_dir_all(own.parent().unwrap_or(Path::new("/"))).map_err(|e| format!("{}: {e}", own.display()))?;
        missing.into_iter().for_each(give_back);
    }
    let nodes = records().into_iter().map(|r| cluster_dir(&r.name).join("pki")).filter(|d| d.is_dir()).map(|d| d.join("telemetry"));
    for f in std::iter::once(own).chain(nodes) {
        if off {
            write_file(&f, b"off\n", 0o644)?;
            give_back(&f);
        } else if let Err(e) = fs::remove_file(&f) {
            if e.kind() != std::io::ErrorKind::NotFound {
                return Err(format!("{}: {e}", f.display()));
            }
        }
    }
    Ok(())
}

fn cluster_dir(name: &str) -> PathBuf {
    clusters_root().join(name)
}

/// The kubeconfig contexts go to: the first file of $KUBECONFIG, as kubectl writes new
/// entries, else ~/.kube/config.
pub fn kubeconfig_path() -> PathBuf {
    std::env::var("KUBECONFIG").ok().and_then(|k| k.split(':').find(|p| !p.is_empty()).map(PathBuf::from))
        .unwrap_or_else(|| user().0.join(".kube/config"))
}

fn records() -> Vec<Record> {
    let mut out: Vec<Record> = fs::read_dir(clusters_root()).into_iter().flatten().flatten()
        .filter_map(|e| fs::read_to_string(e.path().join("cluster.json")).ok())
        .filter_map(|t| serde_json::from_str::<Value>(&t).ok()).filter_map(|v| Record::from_json(&v)).collect();
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

fn write_file(path: &Path, data: &[u8], mode: u32) -> Result<(), String> {
    // In its place, for a file that is another's or a link; on the disk before anything relies on it.
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    opts.mode(mode);
    let mut f = opts.open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    f.write_all(data).and_then(|_| f.sync_all()).map_err(|e| format!("{}: {e}", path.display()))?;
    #[cfg(unix)]
    let _ = fs::set_permissions(path, fs::Permissions::from_mode(mode));
    #[cfg(not(unix))]
    let _ = mode;
    Ok(())
}

/// A command's output, or what it said on failure.
fn run(cmd: &mut Command) -> Result<String, String> {
    let what = format!("{} {}", cmd.get_program().to_string_lossy(), cmd.get_args().take(2).map(|a| a.to_string_lossy()).collect::<Vec<_>>().join(" "));
    let o = cmd.stdin(Stdio::null()).output().map_err(|e| format!("{what}: {e}"))?;
    if !o.status.success() {
        return Err(format!("{what}: {}", String::from_utf8_lossy(&o.stderr).trim()));
    }
    Ok(String::from_utf8_lossy(&o.stdout).trim().to_string())
}

fn say(msg: &str) {
    eprintln!("{msg}");
}

fn secs(t: Instant) -> String {
    format!("{:.1} s", t.elapsed().as_secs_f64())
}

/// The cluster's CA, its servers' certificate, token and service account key, in `pki`: what
/// hack/cluster.sh makes with openssl. The certificate has the domain `node_args` give the cluster.
fn make_pki(pki_dir: &Path, names: &[String], node_args: &[String]) -> Result<(String, String), String> {
    fs::create_dir_all(pki_dir).map_err(|e| format!("{}: {e}", pki_dir.display()))?;
    let ten_years = 10 * 365 * 86400;
    let (ca, ca_key) = pki::new_ca("kib-ca", ten_years)?;
    let mut all = util::api_names(node_args.windows(2).find(|w| w[0] == "--cluster-domain").map_or(util::DOMAIN, |w| w[1].as_str()));
    all.extend(names.iter().cloned());
    let ips: [std::net::IpAddr; 2] = ["127.0.0.1".parse().unwrap(), "10.96.0.1".parse().unwrap()];
    let (cert, key) = pki::issue_server(&ca, &ca_key, names.first().map_or("kib", |n| n.as_str()), &ips, &all, ten_years)?;
    let token = util::hex(&util::random(24));
    let rng = ring::rand::SystemRandom::new();
    let sa = ring::signature::EcdsaKeyPair::generate_pkcs8(&ring::signature::ECDSA_P256_SHA256_FIXED_SIGNING, &rng).map_err(|_| "cannot make a key")?;
    write_file(&pki_dir.join("ca.pem"), ca.as_bytes(), 0o644)?;
    write_file(&pki_dir.join("ca-key.pem"), ca_key.as_bytes(), 0o600)?;
    write_file(&pki_dir.join("server.pem"), cert.as_bytes(), 0o644)?;
    write_file(&pki_dir.join("server-key.pem"), key.as_bytes(), 0o600)?;
    write_file(&pki_dir.join("token"), token.as_bytes(), 0o600)?;
    write_file(&pki_dir.join("sa.key"), sa.as_ref(), 0o600)?;
    Ok((ca, token))
}

/// A kubeconfig of this one cluster, its context current.
fn kubeconfig_of(ctx: &str, server: &str, ca: &str, token: &str) -> Value {
    let mut cfg = json!({});
    let _ = merge_kubeconfig(&mut cfg, ctx, server, ca, token, true);
    cfg
}

/// The cluster, user and context `ctx` put into a kubeconfig, in place of any of that name;
/// the other entries as they were. `switch`: the context becomes the current one. The current
/// context it replaced, if another.
pub fn merge_kubeconfig(cfg: &mut Value, ctx: &str, server: &str, ca_pem: &str, token: &str, switch: bool) -> String {
    if !cfg.is_object() {
        *cfg = json!({});
    }
    for (k, v) in [("apiVersion", "v1"), ("kind", "Config")] {
        if cfg[k].as_str().map_or(true, str::is_empty) {
            cfg[k] = json!(v);
        }
    }
    let entries = [
        ("clusters", json!({"name": ctx, "cluster": {"server": server, "certificate-authority-data": util::b64(ca_pem.as_bytes())}})),
        ("users", json!({"name": ctx, "user": {"token": token}})),
        ("contexts", json!({"name": ctx, "context": {"cluster": ctx, "user": ctx}})),
    ];
    for (list, entry) in entries {
        if !cfg[list].is_array() {
            cfg[list] = json!([]);
        }
        let items = cfg[list].as_array_mut().unwrap();
        items.retain(|x| x["name"] != ctx);
        items.push(entry);
    }
    let before = cfg["current-context"].as_str().unwrap_or("").to_string();
    if switch || before.is_empty() {
        cfg["current-context"] = json!(ctx);
        if before != ctx {
            return before;
        }
    }
    String::new()
}

/// The cluster, user and context `ctx` taken out of a kubeconfig; if it was the current
/// context, `previous` is again when it is still there, else none is (as kind leaves it).
/// Whether anything changed.
pub fn unmerge_kubeconfig(cfg: &mut Value, ctx: &str, previous: &str) -> bool {
    let mut changed = false;
    for list in ["clusters", "users", "contexts"] {
        if let Some(items) = cfg.get_mut(list).and_then(Value::as_array_mut) {
            let before = items.len();
            items.retain(|x| x["name"] != ctx);
            changed |= items.len() != before;
        }
    }
    if cfg["current-context"] == ctx {
        let back = cfg["contexts"].as_array().into_iter().flatten().any(|c| c["name"] == previous && !previous.is_empty());
        cfg["current-context"] = json!(if back { previous } else { "" });
        changed = true;
    }
    changed
}

/// A kubeconfig changed by `f` (which says whether it changed anything), under kubectl's lock
/// (FILE.lock), written whole to a new file then renamed over it: a reader sees the old or
/// the new, never half. A file kib cannot read is left alone.
pub fn edit_kubeconfig(path: &Path, f: impl FnOnce(&mut Value) -> bool) -> Result<(), String> {
    // A link (dotfiles) is followed: the file it points to is the one written.
    let path = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let dir = path.parent().ok_or("a kubeconfig in no directory")?;
    if !dir.exists() {
        fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        give_back(dir);
    }
    let lock = PathBuf::from(format!("{}.lock", path.display()));
    let start = Instant::now();
    loop {
        match fs::OpenOptions::new().write(true).create_new(true).open(&lock) {
            Ok(_) => break,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists && start.elapsed() < Duration::from_secs(10) => std::thread::sleep(Duration::from_millis(100)),
            Err(e) => return Err(format!("{}: {e} (another kubectl at work? remove it if not)", lock.display())),
        }
    }
    let done = (|| {
        let (mut cfg, mode) = match fs::read_to_string(&path) {
            Ok(text) if text.trim().is_empty() => (json!({}), 0o600),
            Ok(text) => {
                let v = yaml::parse(&text).map_err(|e| format!("{}: {e}; left as it is", path.display()))?.value;
                #[cfg(unix)]
                let mode = fs::metadata(&path).map(|m| m.permissions().mode() & 0o777).unwrap_or(0o600);
                #[cfg(not(unix))]
                let mode = 0o600u32;
                (if v.is_null() { json!({}) } else { v }, mode)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (json!({}), 0o600),
            Err(e) => return Err(format!("{}: {e}", path.display())),
        };
        if !cfg.is_object() {
            return Err(format!("{}: not a kubeconfig; left as it is", path.display()));
        }
        if !f(&mut cfg) {
            return Ok(());
        }
        let tmp = dir.join(format!(".{}.kib-{}", path.file_name().map_or("config".into(), |n| n.to_string_lossy()), std::process::id()));
        let text = yaml::emit(&cfg);
        let wrote = (|| {
            let mut opts = fs::OpenOptions::new();
            opts.write(true).create(true).truncate(true);
            #[cfg(unix)]
            opts.mode(mode);
            #[cfg(not(unix))]
            let _ = mode;
            let mut file = opts.open(&tmp)?;
            file.write_all(text.as_bytes())?;
            file.sync_all()
        })();
        if let Err(e) = wrote {
            let _ = fs::remove_file(&tmp);
            return Err(format!("{}: {e}", tmp.display()));
        }
        // The owner of the file it replaces, else the user's (under sudo).
        #[cfg(unix)]
        match fs::metadata(&path) {
            Ok(m) => {
                use std::os::unix::fs::MetadataExt;
                if let Ok(c) = std::ffi::CString::new(tmp.as_os_str().as_encoded_bytes()) {
                    unsafe { libc::chown(c.as_ptr(), m.uid(), m.gid()) };
                }
            }
            Err(_) => give_back(&tmp),
        }
        fs::rename(&tmp, &path).map_err(|e| format!("{}: {e}", path.display()))
    })();
    let _ = fs::remove_file(&lock);
    done
}

fn api_of(port: u16, ca: &str, token: &str) -> Result<client::Api, String> {
    let base = client::Url::parse(&format!("https://127.0.0.1:{port}")).map_err(|e| e.to_string())?;
    let tls = client::tls_from_pem(ca.as_bytes(), b"", b"", false).map_err(|e| e.to_string())?;
    Ok(client::Api { base, token: Some(token.to_string()), tls: Some(tls) })
}

fn api_of_dir(dir: &Path, port: u16) -> Option<client::Api> {
    let ca = fs::read_to_string(dir.join("pki/ca.pem")).ok()?;
    let token = fs::read_to_string(dir.join("pki/token")).ok()?;
    api_of(port, &ca, token.trim()).ok()
}

/// The nodes the API lists, and how many of them are Ready.
fn nodes_ready(api: &client::Api) -> Option<(usize, usize)> {
    let v = api.conn().json("GET", "/api/v1/nodes", None).ok()?;
    let items = v["items"].as_array()?;
    let ready = items.iter().filter(|n| n["status"]["conditions"].as_array().into_iter().flatten().any(|c| c["type"] == "Ready" && c["status"] == "True")).count();
    Some((items.len(), ready))
}

/// Waits until `want` nodes are Ready; `alive` says whether what serves the cluster still runs.
fn wait_ready(api: &client::Api, want: usize, limit: Duration, mut alive: impl FnMut() -> Result<(), String>) -> Result<(), String> {
    let deadline = Instant::now() + limit;
    let mut last = (0, 0);
    loop {
        if let Some(n) = util::bounded(Duration::from_secs(5), { let api = api.clone(); move || nodes_ready(&api) }).flatten() {
            last = n;
            if n.1 >= want {
                return Ok(());
            }
        }
        alive()?;
        if Instant::now() >= deadline {
            return Err(format!("not Ready within {} s: {} of {want} nodes Ready ({} known)", limit.as_secs(), last.1, last.0));
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn create(args: &[String]) -> Result<(), String> {
    let o = Opts::parse(args)?;
    let containers = o.docker || o.nodes.map_or(false, |n| n != 1) || o.servers > 1;
    let nodes = o.nodes.unwrap_or(1);
    if nodes == 0 {
        return Err("--nodes: at least 1".into());
    }
    if o.servers == 0 || o.servers > nodes {
        return Err(format!("--servers {}: from 1 to the number of nodes ({nodes})", o.servers));
    }
    let dir = cluster_dir(&o.name);
    if dir.join("cluster.json").exists() {
        return Err(format!("cluster {} exists (kib cluster delete {} first)", o.name, o.name));
    }
    let avoid: Vec<u16> = records().iter().map(|r| r.port).collect();
    let port = free_port(&avoid)?;
    let start = Instant::now();
    let mut rec = Record { name: o.name.clone(), mode: "process".into(), nodes, servers: o.servers, sim: o.sim, port, image: String::new(), pids: Vec::new(), previous: String::new() };
    let made = if containers {
        let rt = runtime(o.runtime.as_deref())?;
        rec.mode = rt.clone();
        // Leftovers of a cluster of this name whose files are gone: refuse rather than mix.
        let left = run(Command::new(&rt).args(["ps", "-aq", "--filter", &format!("label={LABEL}={}", o.name)]))?;
        if !left.is_empty() {
            return Err(format!("{rt} still has containers of a cluster {} (kib cluster delete {})", o.name, o.name));
        }
        say(&format!("Creating cluster {}: {nodes} node{} in {rt}{}{}", o.name, if nodes > 1 { "s" } else { "" },
            if o.servers > 1 { format!(", {} of them control planes (Raft)", o.servers) } else { String::new() },
            if o.sim > 0 { format!(", {} simulated", o.sim) } else { String::new() }));
        let image = match &o.image {
            Some(i) => i.clone(),
            None => node_image(&rt)?,
        };
        rec.image = image.clone();
        fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        give_back(&dir);
        create_containers(&o, &rec, &dir, &rt, &image)
    } else {
        if !cfg!(target_os = "linux") {
            return Err(format!("pods need Linux: on this system the nodes run in containers (Docker Desktop, OrbStack, colima or podman).\n  \
                kib cluster create {} --docker        # one node\n  \
                kib cluster create {} --nodes 3       # or three", o.name, o.name));
        }
        if euid() != 0 {
            return Err(format!("one node on this host runs pods with namespaces and cgroups: that needs root.\n  \
                sudo kib cluster create {}            # kib serve here, as root\n  \
                kib cluster create {} --docker        # or the node in a container (docker or podman)\n  \
                kib cluster create {} --nodes 3       # or three", o.name, o.name, o.name));
        }
        if !Command::new("crun").arg("--version").stdout(Stdio::null()).stderr(Stdio::null()).status().map_or(false, |s| s.success()) {
            return Err("kib runs pods with crun, which is not here (apt install crun); or --docker".into());
        }
        // Every node on this host shares its pod bridge (kib0) and service rules.
        if let Some(r) = records().into_iter().find(|r| r.mode == "process" && r.pids.first().map_or(false, |p| ours(*p, &cluster_dir(&r.name)))) {
            return Err(format!("cluster {} already runs on this host, and both would share its pod network: delete it, or use --docker", r.name));
        }
        say(&format!("Creating cluster {}: one node on this host (kib serve)", o.name));
        fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        #[cfg(unix)]
        let _ = fs::set_permissions(&dir, fs::Permissions::from_mode(0o755));
        give_back(&dir);
        create_process(&o, &mut rec, &dir)
    };
    let ready = made.and_then(|(ca, token, mut alive)| {
        write_file(&dir.join("cluster.json"), format!("{:#}\n", rec.to_json()).as_bytes(), 0o644)?;
        let ctx = format!("kib-{}", o.name);
        let own = kubeconfig_of(&ctx, &rec.api(), &ca, &token);
        let f = dir.join("kubeconfig");
        write_file(&f, yaml::emit(&own).as_bytes(), 0o600)?;
        give_back(&f);
        let path = kubeconfig_path();
        let mut previous = String::new();
        edit_kubeconfig(&path, |cfg| {
            previous = merge_kubeconfig(cfg, &ctx, &rec.api(), &ca, &token, o.switch);
            true
        })?;
        if !previous.is_empty() {
            rec.previous = previous;
            write_file(&dir.join("cluster.json"), format!("{:#}\n", rec.to_json()).as_bytes(), 0o644)?;
        }
        if o.wait.is_zero() {
            say(&format!("Started in {} (not waiting for Ready)", secs(start)));
        } else {
            let api = api_of(port, &ca, &token)?;
            wait_ready(&api, rec.total(), o.wait, &mut alive)?;
            say(&format!("Ready in {}: {} node{}", secs(start), rec.total(), if rec.total() > 1 { "s" } else { "" }));
        }
        let hint = if o.switch { String::new() } else { format!(" --context {ctx}") };
        say(&format!("Context {ctx} in {}: kubectl{hint} get nodes", path.display()));
        Ok(())
    });
    if let Err(e) = ready {
        if !o.retain && dir.exists() {
            say(&tail(&rec, &dir));
            let _ = remove(&o.name, true);
            return Err(format!("{e}\ncluster {} removed (--retain keeps it)", o.name));
        }
        return Err(e);
    }
    Ok(())
}

/// The last lines of what the cluster's server wrote, for a cluster that does not come up.
fn tail(rec: &Record, dir: &Path) -> String {
    let text = if rec.mode == "process" {
        fs::read_to_string(dir.join("kib.log")).unwrap_or_default()
    } else {
        Command::new(&rec.mode).args(["logs", "--tail", "20", &format!("kib-{}-1", rec.name)]).output()
            .map(|o| format!("{}{}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr))).unwrap_or_default()
    };
    let lines: Vec<&str> = text.lines().collect();
    format!("last lines of the server:\n{}", lines[lines.len().saturating_sub(20)..].join("\n"))
}

type Alive = Box<dyn FnMut() -> Result<(), String>>;

fn create_process(o: &Opts, rec: &mut Record, dir: &Path) -> Result<(String, String, Alive), String> {
    let pki_dir = dir.join("pki");
    let node = format!("kib-{}", o.name);
    let (ca, token) = make_pki(&pki_dir, &[node.clone()], &o.node_args)?;
    let exe = std::env::current_exe().map_err(|e| format!("this binary: {e}"))?;
    let p = |f: &str| pki_dir.join(f).to_string_lossy().into_owned();
    let data = dir.join("data").to_string_lossy().into_owned();
    let mut args: Vec<String> = vec!["serve".into(), "--dir".into(), data, "--listen".into(), format!("127.0.0.1:{}", rec.port),
        "--tls-cert".into(), p("server.pem"), "--tls-key".into(), p("server-key.pem"), "--token-file".into(), p("token"), "--ca-file".into(), p("ca.pem"),
        "--cluster-signing-cert-file".into(), p("ca.pem"), "--cluster-signing-key-file".into(), p("ca-key.pem"),
        "--name".into(), node, "--labels".into(), "node-role.kubernetes.io/control-plane=".into(),
        "--port".into(), free_port(&[rec.port])?.to_string()];
    args.extend(o.node_args.iter().cloned());
    let mut child = detach(&exe, &args, &dir.join("kib.log"))?;
    rec.pids.push(child.id());
    if o.sim > 0 {
        let sim = vec!["node".into(), "--simulate".into(), "--nodes".into(), o.sim.to_string(), "--name".into(), "sim".into(),
            "--server".into(), rec.api(), "--token-file".into(), p("token"), "--ca-file".into(), p("ca.pem"),
            "--labels".into(), "type=kwok".into(), "--taints".into(), "kwok.x-k8s.io/node=fake:NoSchedule".into(), "--max-pods".into(), "1000".into(),
            "--port".into(), free_port(&[rec.port])?.to_string(), "--dir".into(), dir.join("sim").to_string_lossy().into_owned()];
        rec.pids.push(detach(&exe, &sim, &dir.join("sim.log"))?.id());
    }
    write_file(&dir.join("pid"), format!("{}\n", rec.pids.iter().map(u32::to_string).collect::<Vec<_>>().join("\n")).as_bytes(), 0o644)?;
    let log = dir.join("kib.log");
    let alive: Alive = Box::new(move || match child.try_wait() {
        Ok(Some(st)) => Err(format!("kib serve stopped ({st}); its log: {}", log.display())),
        _ => Ok(()),
    });
    Ok((ca, token, alive))
}

/// A process of its own session (so no terminal's hangup stops it), its output to `log`.
fn detach(exe: &Path, args: &[String], log: &Path) -> Result<std::process::Child, String> {
    let out = fs::File::create(log).map_err(|e| format!("{}: {e}", log.display()))?;
    let err = out.try_clone().map_err(|e| e.to_string())?;
    let mut cmd = Command::new(exe);
    cmd.args(args).stdin(Stdio::null()).stdout(out).stderr(err);
    #[cfg(unix)]
    unsafe {
        use std::os::unix::process::CommandExt;
        cmd.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
    cmd.spawn().map_err(|e| format!("{}: {e}", exe.display()))
}

/// Whether this pid is a kib of the cluster in `dir` (its files are in its arguments), not a
/// pid since given to another program.
fn ours(pid: u32, dir: &Path) -> bool {
    let cmdline = fs::read(format!("/proc/{pid}/cmdline")).unwrap_or_default();
    // dir/ and not dir: clusters/t is not clusters/t3.
    pid > 1 && String::from_utf8_lossy(&cmdline).contains(&format!("{}/", dir.display()))
}

/// docker or podman: the one asked, else docker if its daemon answers, else podman.
fn runtime(asked: Option<&str>) -> Result<String, String> {
    let answers = |rt: &str| Command::new(rt).args(["info", "--format", if rt == "podman" { "{{.Host.Security.Rootless}}" } else { "{{.SecurityOptions}}" }]).stdin(Stdio::null()).output()
        .ok().filter(|o| o.status.success()).map(|o| String::from_utf8_lossy(&o.stdout).to_string());
    let pick = match asked {
        Some(rt) => answers(rt).map(|i| (rt.to_string(), i)).ok_or_else(|| format!("{rt} does not answer ({rt} info)"))?,
        None => match answers("docker") {
            Some(i) => ("docker".into(), i),
            None => answers("podman").map(|i| ("podman".into(), i)).ok_or("neither docker nor podman answers: one of them runs the nodes")?,
        },
    };
    if pick.1.contains("rootless") || pick.1.starts_with("true") {
        say(&format!("{} is rootless: nodes may lack what pods need (cgroup delegation, overlay mounts)", pick.0));
    }
    Ok(pick.0)
}

/// The node image of this binary, kib-node:VERSION, built once from hack/node's Dockerfile;
/// built again when the binary is another one than the image's (a development build).
fn node_image(rt: &str) -> Result<String, String> {
    use sha2::Digest;
    let bin = node_binary(rt)?;
    let sum = util::hex(&sha2::Sha256::digest(&bin))[..16].to_string();
    let tag = format!("kib-node:{VERSION}");
    let has = Command::new(rt).args(["image", "inspect", "--format", "{{index .Config.Labels \"kib.binary\"}}", &tag]).stdin(Stdio::null()).output()
        .ok().filter(|o| o.status.success()).map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string());
    if has.as_deref() == Some(sum.as_str()) {
        return Ok(tag);
    }
    let t = Instant::now();
    say(&format!("Building the node image {tag} (once per kib binary)"));
    let ctx = std::env::temp_dir().join(format!("kib-node-image-{}", std::process::id()));
    let _ = fs::remove_dir_all(&ctx);
    fs::create_dir_all(&ctx).map_err(|e| format!("{}: {e}", ctx.display()))?;
    let built = (|| {
        write_file(&ctx.join("Dockerfile"), include_str!("../hack/node/Dockerfile").as_bytes(), 0o644)?;
        write_file(&ctx.join("entrypoint.sh"), include_str!("../hack/node/entrypoint.sh").as_bytes(), 0o755)?;
        write_file(&ctx.join("kib"), &bin, 0o755)?;
        run(Command::new(rt).args(["build", "-q", "--label", &format!("kib.binary={sum}"), "-t", &tag]).arg(&ctx))
    })();
    let _ = fs::remove_dir_all(&ctx);
    built?;
    // A binary linked to this host's libc may not run on the image's.
    if let Err(e) = run(Command::new(rt).args(["run", "--rm", "--entrypoint", "/usr/local/bin/kib", &tag, "version"])) {
        let _ = Command::new(rt).args(["rmi", &tag]).stdout(Stdio::null()).stderr(Stdio::null()).status();
        return Err(format!("this kib does not run in the node image ({e}): use a static build \
            (cargo build --release --target x86_64-unknown-linux-musl), or --image"));
    }
    say(&format!("Built {tag} in {}", secs(t)));
    Ok(tag)
}

/// The kib binary the node image holds: this one on Linux; elsewhere (macOS) the Linux build of
/// the same version from its GitHub release, for the architecture the container runtime runs.
fn node_binary(rt: &str) -> Result<Vec<u8>, String> {
    if cfg!(target_os = "linux") {
        let exe = std::env::current_exe().map_err(|e| format!("this binary: {e}"))?;
        let bin = fs::read(&exe).map_err(|e| format!("{}: {e}", exe.display()))?;
        // kib is each container's init too, run inside the pod's image: a binary linked to a
        // libc runs only in images with that one (alpine's musl is not glibc).
        if let Some(interp) = elf_interpreter(&bin) {
            return Err(format!("{} is linked dynamically ({interp}): the nodes need a static kib, as released \
                (cargo build --release --target x86_64-unknown-linux-musl), or --image", exe.display()));
        }
        return Ok(bin);
    }
    let out = Command::new(rt).args(["info", "--format", "{{.Architecture}}"]).stdin(Stdio::null()).output()
        .map_err(|e| format!("{rt} info: {e}"))?;
    let arch = match String::from_utf8_lossy(&out.stdout).trim() {
        "x86_64" | "amd64" => "amd64",
        "aarch64" | "arm64" => "arm64",
        a => return Err(format!("{rt} runs {a:?} containers: kib's Linux builds are amd64 and arm64")),
    };
    let asset = format!("kib-{VERSION}-linux-{arch}.tar.gz");
    let url = format!("https://github.com/pszymkowiak/kib/releases/download/v{VERSION}/{asset}");
    let dir = std::env::temp_dir().join(format!("kib-node-binary-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    say(&format!("Fetching kib {VERSION} for Linux {arch}: the nodes run Linux"));
    let got = (|| {
        run(Command::new("curl").args(["-fsSL", "-o"]).arg(dir.join(&asset)).arg(&url))
            .map_err(|e| format!("{url}: {e} (a release of this version for Linux {arch} is needed; or --image)"))?;
        run(Command::new("tar").arg("-xzf").arg(dir.join(&asset)).arg("-C").arg(&dir))?;
        fs::read(dir.join("kib")).map_err(|e| format!("{asset}: no kib in it: {e}"))
    })();
    let _ = fs::remove_dir_all(&dir);
    got
}

/// The program interpreter (PT_INTERP) of a 64-bit little-endian ELF binary: none for a static one.
fn elf_interpreter(b: &[u8]) -> Option<String> {
    let u16_at = |o: usize| b.get(o..o + 2).map(|x| u16::from_le_bytes([x[0], x[1]]) as usize);
    let u64_at = |o: usize| b.get(o..o + 8).map(|x| u64::from_le_bytes(x.try_into().unwrap()) as usize);
    if b.get(..5) != Some(&[0x7f, b'E', b'L', b'F', 2]) {
        return None;
    }
    let (phoff, phentsize, phnum) = (u64_at(0x20)?, u16_at(0x36)?, u16_at(0x38)?);
    (0..phnum).find_map(|i| {
        let h = phoff + i * phentsize;
        (b.get(h..h + 4)? == [3, 0, 0, 0]).then_some(())?;
        let (off, size) = (u64_at(h + 8)?, u64_at(h + 32)?);
        Some(String::from_utf8_lossy(b.get(off..off + size)?).trim_end_matches('\0').to_string())
    })
}

/// The container name of node `i` (from 1).
fn node_name(cluster: &str, i: usize) -> String {
    format!("kib-{cluster}-{i}")
}

/// The command of node `i` of the cluster (what follows the image in `docker run`): a
/// server (serve) for the first `servers`, an agent (node) for the others, as hack/cluster.sh.
fn node_command(cluster: &str, i: usize, servers: usize, extra: &[String]) -> Vec<String> {
    let s = |x: &[&str]| x.iter().map(|a| a.to_string()).collect::<Vec<String>>();
    let tls = s(&["--token-file", "/etc/kib/token", "--ca-file", "/etc/kib/ca.pem"]);
    let signer = s(&["--cluster-signing-cert-file", "/etc/kib/ca.pem", "--cluster-signing-key-file", "/etc/kib/ca-key.pem"]);
    let serving = s(&["--listen", "0.0.0.0:6443", "--log-sync", "fsync", "--tls-cert", "/etc/kib/server.pem", "--tls-key", "/etc/kib/server-key.pem"]);
    // The flags take their first occurrence: a --repair-after of --node-args (a short one, to
    // see self-repair happen) replaces the default here rather than following it unheard.
    let after = extra.windows(2).find(|w| w[0] == "--repair-after").map_or("5m", |w| w[1].as_str());
    let repair = s(&["--service-account-key-file", "/etc/kib/sa.key", "--control-plane-size", &servers.to_string(), "--repair-after", after]);
    let mut cmd: Vec<String>;
    if i <= servers {
        cmd = vec!["serve".into()];
        cmd.extend(serving.iter().cloned().chain(tls.iter().cloned()).chain(signer.iter().cloned()));
        if servers > 1 {
            let peers: Vec<String> = (1..=servers).map(|j| format!("{j}={}:6443", node_name(cluster, j))).collect();
            cmd.extend(["--raft-peers".to_string(), peers.join(",")]);
            cmd.extend(repair.iter().cloned());
            cmd.extend(["--raft-id".to_string(), i.to_string()]);
        }
        cmd.extend(["--name".to_string(), node_name(cluster, i), "--labels".into(), "node-role.kubernetes.io/control-plane=".into()]);
    } else {
        let list: Vec<String> = (1..=servers).map(|j| format!("https://{}:6443", node_name(cluster, j))).collect();
        cmd = vec!["node".into(), "--server".into(), list.join(",")];
        cmd.extend(tls.iter().cloned());
        cmd.extend(["--name".to_string(), node_name(cluster, i)]);
        // With replicated servers, the other nodes may be promoted to the control plane.
        if servers > 1 {
            let args: Vec<String> = serving.iter().cloned().chain(["--dir".into(), "/var/lib/kib/server".into()]).chain(tls.iter().cloned())
                .chain(signer.iter().cloned()).chain(repair.iter().cloned()).collect();
            cmd.extend(["--labels".to_string(), "node-role.kubernetes.io/control-plane-candidate=".into(), "--control-plane-args".into(), args.join(" ")]);
        }
    }
    cmd.extend(extra.iter().cloned());
    cmd
}

fn create_containers(o: &Opts, rec: &Record, dir: &Path, rt: &str, image: &str) -> Result<(String, String, Alive), String> {
    let n = rec.nodes;
    let names: Vec<String> = (1..=n).map(|i| node_name(&o.name, i)).collect();
    let pki_dir = dir.join("pki");
    let (ca, token) = make_pki(&pki_dir, &names, &o.node_args)?;
    if !crate::telemetry::on_here() {
        write_file(&pki_dir.join("telemetry"), b"off\n", 0o644)?;
    }
    let label = format!("{LABEL}={}", o.name);
    let net = format!("kib-{}", o.name);
    run(Command::new(rt).args(["network", "create", "--label", &label, &net]))?;
    for v in &names {
        run(Command::new(rt).args(["volume", "create", "--label", &label, v]))?;
    }
    let t = Instant::now();
    let started: Vec<Result<String, String>> = std::thread::scope(|scope| {
        let handles: Vec<_> = (1..=n).map(|i| {
            let (label, net, name, pki_dir) = (&label, &net, &names[i - 1], &pki_dir);
            scope.spawn(move || {
                let mut c = Command::new(rt);
                c.args(["run", "-d", "--label", label, "--network", net, "--privileged", "--cgroupns=private", "--init", "--tmpfs", "/run", "--tmpfs", "/tmp"]);
                c.arg("-v").arg(format!("{}:/etc/kib:ro", pki_dir.display()));
                c.args(["--name", name, "--hostname", name, "-v", &format!("{name}:/var/lib/kib")]);
                if i == 1 {
                    c.args(["-p", &format!("127.0.0.1:{}:6443", rec.port)]);
                }
                // A replicated server that loses the lead exits to start over from the committed
                // state: the runtime starts it again.
                if rec.servers > 1 && i <= rec.servers {
                    c.args(["--restart", "on-failure"]);
                }
                c.arg(image).args(node_command(&o.name, i, rec.servers, &o.node_args));
                run(&mut c)
            })
        }).collect();
        handles.into_iter().map(|h| h.join().unwrap_or_else(|_| Err("a node did not start".into()))).collect()
    });
    for r in started {
        r?;
    }
    say(&format!("{} {} started in {}", if n > 1 { "Nodes" } else { "Node" }, names.join(", "), secs(t)));
    if o.sim > 0 {
        // One agent for every simulated node, as kwok, on the second node (else the first).
        let host = names.get(1).unwrap_or(&names[0]);
        let cmd = format!("exec kib node --simulate --nodes {} --name sim --workers 48 --server https://{}:6443 --token-file /etc/kib/token --ca-file /etc/kib/ca.pem \
            --labels type=kwok --taints kwok.x-k8s.io/node=fake:NoSchedule --max-pods 1000 --port 10251 --dir /tmp/sim > /tmp/sim.log 2>&1", o.sim, names[0]);
        run(Command::new(rt).args(["exec", "-d", host, "sh", "-c", &cmd]))?;
    }
    let (rt, first) = (rt.to_string(), names[0].clone());
    let alive: Alive = Box::new(move || {
        let state = run(Command::new(&rt).args(["inspect", "--format", "{{.State.Status}}", &first]))?;
        if state == "exited" || state == "dead" {
            return Err(format!("{first} stopped: {rt} logs {first}"));
        }
        Ok(())
    });
    Ok((ca, token, alive))
}

fn delete(args: &[String]) -> Result<(), String> {
    let o = Opts::parse(args)?;
    remove(&o.name, false)
}

/// Everything of the cluster `name` removed: what runs it, its containers, network and
/// volumes (by their label), its contexts, its files.
fn remove(name: &str, quiet: bool) -> Result<(), String> {
    let dir = cluster_dir(name);
    let rec = fs::read_to_string(dir.join("cluster.json")).ok().and_then(|t| serde_json::from_str::<Value>(&t).ok()).and_then(|v| Record::from_json(&v));
    let mut gone = Vec::new();
    if let Some(r) = rec.as_ref().filter(|r| r.mode == "process") {
        stop_process(r, &dir, &mut gone)?;
    }
    // Containers of this name in either runtime (its record may be lost), by the label's value.
    let label = format!("label={LABEL}={name}");
    let rts: Vec<String> = match rec.as_ref().filter(|r| r.mode != "process") {
        Some(r) => vec![r.mode.clone()],
        None => ["docker", "podman"].iter().filter(|rt| Command::new(rt).arg("--version").stdout(Stdio::null()).stderr(Stdio::null()).status().is_ok()).map(|s| s.to_string()).collect(),
    };
    for rt in &rts {
        let ids = run(Command::new(rt).args(["ps", "-aq", "--filter", &label])).unwrap_or_default();
        let ids: Vec<&str> = ids.split_whitespace().collect();
        if !ids.is_empty() {
            run(Command::new(rt).args(["rm", "-f", "-v"]).args(&ids))?;
            gone.push(format!("{} container{}", ids.len(), if ids.len() > 1 { "s" } else { "" }));
        }
        let vols = run(Command::new(rt).args(["volume", "ls", "-q", "--filter", &label])).unwrap_or_default();
        let vols: Vec<&str> = vols.split_whitespace().collect();
        if !vols.is_empty() {
            run(Command::new(rt).args(["volume", "rm", "-f"]).args(&vols))?;
            gone.push(format!("{} volume{}", vols.len(), if vols.len() > 1 { "s" } else { "" }));
        }
        let nets = run(Command::new(rt).args(["network", "ls", "-q", "--filter", &label])).unwrap_or_default();
        let nets: Vec<&str> = nets.split_whitespace().collect();
        if !nets.is_empty() {
            run(Command::new(rt).args(["network", "rm"]).args(&nets))?;
            gone.push(format!("network kib-{name}"));
        }
    }
    let ctx = format!("kib-{name}");
    let path = kubeconfig_path();
    let mut unmerged = false;
    if path.exists() {
        edit_kubeconfig(&path, |cfg| {
            unmerged = unmerge_kubeconfig(cfg, &ctx, rec.as_ref().map_or("", |r| r.previous.as_str()));
            unmerged
        })?;
    }
    if unmerged {
        gone.push(format!("context {ctx}"));
    }
    if dir.exists() {
        remove_dir(&dir)?;
        gone.push(format!("{}", dir.display()));
    }
    if !quiet {
        if gone.is_empty() {
            say(&format!("No cluster {name}"));
        } else {
            say(&format!("Deleted cluster {name}: {}", gone.join(", ")));
        }
    }
    Ok(())
}

/// A cluster on this host stopped: its pods first (kib leaves them running when it stops, as
/// kubelet does), then its processes, then whatever container is left of its pods.
fn stop_process(rec: &Record, dir: &Path, gone: &mut Vec<String>) -> Result<(), String> {
    let running: Vec<u32> = rec.pids.iter().copied().filter(|p| ours(*p, dir)).collect();
    if !running.is_empty() && euid() != 0 {
        return Err(format!("cluster {} runs as root: sudo kib cluster delete {}", rec.name, rec.name));
    }
    let pods = dir.join("data/pods");
    if rec.pids.first().map_or(false, |p| running.contains(p)) {
        if let Some(api) = api_of_dir(dir, rec.port) {
            // The workloads, so that nothing makes the pods again, then the pods, at once.
            let collections = ["/apis/apps/v1/deployments", "/apis/apps/v1/statefulsets", "/apis/apps/v1/daemonsets", "/apis/apps/v1/replicasets",
                "/apis/batch/v1/cronjobs", "/apis/batch/v1/jobs", "/api/v1/replicationcontrollers", "/api/v1/pods?gracePeriodSeconds=0"];
            let mut conn = api.conn();
            for c in collections {
                let _ = conn.call("DELETE", c, "application/json", b"");
            }
            let deadline = Instant::now() + Duration::from_secs(30);
            while Instant::now() < deadline && fs::read_dir(&pods).map_or(false, |mut d| d.next().is_some()) {
                std::thread::sleep(Duration::from_millis(300));
            }
        }
    }
    #[cfg(unix)]
    for pid in &running {
        unsafe { libc::kill(-(*pid as i32), libc::SIGTERM) };
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && running.iter().any(|p| ours(*p, dir)) {
        std::thread::sleep(Duration::from_millis(100));
    }
    #[cfg(unix)]
    for pid in running.iter().filter(|p| ours(**p, dir)) {
        unsafe { libc::kill(-(*pid as i32), libc::SIGKILL) };
    }
    if !running.is_empty() {
        gone.push(format!("process{} {}", if running.len() > 1 { "es" } else { "" }, running.iter().map(u32::to_string).collect::<Vec<_>>().join(", ")));
    }
    // Containers of pods not stopped in time: crun's, by kib's names (kib-<pod uid>-<container>).
    for pod in fs::read_dir(&pods).into_iter().flatten().flatten() {
        let uid = pod.file_name().to_string_lossy().into_owned();
        for c in fs::read_dir(pod.path().join("c")).into_iter().flatten().flatten() {
            let id = format!("kib-{uid}-{}", c.file_name().to_string_lossy());
            let _ = Command::new("crun").args(["delete", "-f", &id]).stdout(Stdio::null()).stderr(Stdio::null()).status();
        }
    }
    Ok(())
}

/// The mount points under `dir`, deepest first (/proc/self/mountinfo's fifth field).
fn mounts_under(dir: &Path, mountinfo: &str) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = mountinfo.lines().filter_map(|l| l.split(' ').nth(4))
        .map(|m| PathBuf::from(m.replace("\\040", " ").replace("\\011", "\t").replace("\\012", "\n").replace("\\134", "\\")))
        .filter(|m| m.starts_with(dir)).collect();
    out.sort_by_key(|m| std::cmp::Reverse(m.components().count()));
    out
}

/// A cluster's directory removed, once nothing is mounted in it any more: removing through a
/// pod's mounts would delete what they show (a hostPath, a volume).
fn remove_dir(dir: &Path) -> Result<(), String> {
    let dir = fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    for m in mounts_under(&dir, &fs::read_to_string("/proc/self/mountinfo").unwrap_or_default()) {
        #[cfg(target_os = "linux")]
        if let Ok(c) = std::ffi::CString::new(m.as_os_str().as_encoded_bytes()) {
            unsafe { libc::umount2(c.as_ptr(), libc::MNT_DETACH) };
        }
        #[cfg(not(target_os = "linux"))]
        let _ = m;
    }
    let left = mounts_under(&dir, &fs::read_to_string("/proc/self/mountinfo").unwrap_or_default());
    if let Some(m) = left.first() {
        return Err(format!("{} is still mounted: {} left as it is", m.display(), dir.display()));
    }
    fs::remove_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))
}

fn list() -> Result<(), String> {
    let recs = records();
    if recs.is_empty() {
        say("No clusters (kib cluster create)");
        return Ok(());
    }
    let rows: Vec<[String; 5]> = util::par_map(&recs, |r| {
        let dir = cluster_dir(&r.name);
        let up = if r.mode == "process" {
            r.pids.first().map_or(false, |p| ours(*p, &dir))
        } else {
            run(Command::new(&r.mode).args(["inspect", "--format", "{{.State.Running}}", &node_name(&r.name, 1)])).map_or(false, |s| s == "true")
        };
        let status = if !up {
            "stopped".to_string()
        } else {
            match api_of_dir(&dir, r.port).and_then(|api| util::bounded(Duration::from_secs(3), move || nodes_ready(&api)).flatten()) {
                Some((_, ready)) if ready >= r.total() => format!("Ready {ready}/{}", r.total()),
                Some((_, ready)) => format!("NotReady {ready}/{}", r.total()),
                None => "no API".into(),
            }
        };
        let mut nodes = r.nodes.to_string();
        if r.servers > 1 {
            nodes += &format!(" ({} servers)", r.servers);
        }
        if r.sim > 0 {
            nodes += &format!(" +{} sim", r.sim);
        }
        [r.name.clone(), r.mode.clone(), nodes, status, r.api()]
    });
    let head = ["NAME", "MODE", "NODES", "STATUS", "API"].map(String::from);
    let width: Vec<usize> = (0..5).map(|i| rows.iter().chain([&head]).map(|r| r[i].len()).max().unwrap_or(0)).collect();
    for r in [&head].into_iter().chain(rows.iter()) {
        let line: Vec<String> = (0..5).map(|i| format!("{:w$}", r[i], w = width[i])).collect();
        println!("{}", line.join("   ").trim_end());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_dynamic_binary_is_told_from_a_static_one() {
        let ours = fs::read(std::env::current_exe().unwrap()).unwrap();
        let shell = fs::read("/bin/sh").unwrap();
        assert!(elf_interpreter(&shell).is_some_and(|i| i.contains("ld-")), "/bin/sh is dynamic");
        // The test binary is built as kib is: static for musl, dynamic for gnu.
        assert_eq!(elf_interpreter(&ours).is_none(), cfg!(target_env = "musl"));
        assert_eq!(elf_interpreter(b"not an elf"), None);
    }

    const KIND: &str = "apiVersion: v1
clusters:
- cluster:
    certificate-authority-data: QUJD
    server: https://127.0.0.1:39123
  name: kind-kind
contexts:
- context:
    cluster: kind-kind
    user: kind-kind
  name: kind-kind
current-context: kind-kind
kind: Config
preferences: {}
users:
- name: kind-kind
  user:
    client-certificate-data: REVG
    client-key-data: R0hJ
";

    fn names(cfg: &Value, list: &str) -> Vec<String> {
        cfg[list].as_array().into_iter().flatten().map(|x| x["name"].as_str().unwrap_or("").to_string()).collect()
    }

    #[test]
    fn a_context_is_merged_beside_the_others_and_taken_out_alone() {
        let mut cfg = yaml::parse(KIND).unwrap().value;
        let kind = cfg.clone();
        assert_eq!(merge_kubeconfig(&mut cfg, "kib-t1", "https://127.0.0.1:40000", "CA", "tok", true), "kind-kind");
        for list in ["clusters", "users", "contexts"] {
            assert_eq!(names(&cfg, list), ["kind-kind", "kib-t1"]);
        }
        assert_eq!(cfg["current-context"], "kib-t1");
        assert_eq!(cfg["users"][1]["user"]["token"], "tok");
        assert_eq!(cfg["clusters"][1]["cluster"]["certificate-authority-data"], util::b64(b"CA"));
        // Again (a cluster made anew): replaced, not doubled; --no-switch leaves the current one.
        cfg["current-context"] = json!("kind-kind");
        assert_eq!(merge_kubeconfig(&mut cfg, "kib-t1", "https://127.0.0.1:40001", "CA", "tok2", false), "");
        assert_eq!(names(&cfg, "clusters"), ["kind-kind", "kib-t1"]);
        assert_eq!(cfg["clusters"][1]["cluster"]["server"], "https://127.0.0.1:40001");
        assert_eq!(cfg["current-context"], "kind-kind");
        assert!(unmerge_kubeconfig(&mut cfg, "kib-t1", ""));
        assert_eq!(cfg, kind);
        assert!(!unmerge_kubeconfig(&mut cfg, "kib-t1", ""));
        // The current context taken out: the one before it current again, if still there.
        let previous = merge_kubeconfig(&mut cfg, "kib-t2", "https://127.0.0.1:40002", "CA", "t", true);
        assert!(unmerge_kubeconfig(&mut cfg, "kib-t2", &previous));
        assert_eq!(cfg, kind);
        merge_kubeconfig(&mut cfg, "kib-t2", "https://127.0.0.1:40002", "CA", "t", true);
        assert!(unmerge_kubeconfig(&mut cfg, "kib-t2", "gone"));
        assert_eq!(cfg["current-context"], "");
        // An empty file gets a whole kubeconfig.
        let mut empty = json!({});
        merge_kubeconfig(&mut empty, "kib-x", "https://127.0.0.1:1", "CA", "t", false);
        assert_eq!((empty["apiVersion"].as_str(), empty["kind"].as_str(), empty["current-context"].as_str()), (Some("v1"), Some("Config"), Some("kib-x")));
    }

    #[test]
    fn the_kubeconfig_file_keeps_other_entries_and_is_left_alone_when_unreadable() {
        let dir = std::env::temp_dir().join(format!("kib-cluster-kc-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("sub/config");
        // A file that is not there yet is made, in a directory made too.
        edit_kubeconfig(&path, |c| {
            merge_kubeconfig(c, "kib-a", "https://127.0.0.1:1", "CA", "t", true);
            true
        }).unwrap();
        #[cfg(unix)]
        assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        fs::write(&path, KIND).unwrap();
        edit_kubeconfig(&path, |c| {
            merge_kubeconfig(c, "kib-a", "https://127.0.0.1:1", "CA", "t", true);
            true
        }).unwrap();
        let v = yaml::parse(&fs::read_to_string(&path).unwrap()).unwrap().value;
        assert_eq!(names(&v, "users"), ["kind-kind", "kib-a"]);
        assert_eq!(v["users"][0]["user"]["client-key-data"], "R0hJ");
        assert!(!dir.join("sub/config.lock").exists());
        edit_kubeconfig(&path, |c| unmerge_kubeconfig(c, "kib-a", "")).unwrap();
        let back = yaml::parse(&fs::read_to_string(&path).unwrap()).unwrap().value;
        let mut kind = yaml::parse(KIND).unwrap().value;
        kind["current-context"] = json!("");
        assert_eq!(back, kind);
        // Not YAML kib reads: an error, the file as it was.
        fs::write(&path, "clusters: [unclosed\n").unwrap();
        assert!(edit_kubeconfig(&path, |c| {
            merge_kubeconfig(c, "kib-a", "https://127.0.0.1:1", "CA", "t", true);
            true
        }).is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), "clusters: [unclosed\n");
        // Through a link, the file it points to.
        #[cfg(unix)]
        {
            let real = dir.join("real");
            fs::write(&real, KIND).unwrap();
            let link = dir.join("link");
            std::os::unix::fs::symlink(&real, &link).unwrap();
            edit_kubeconfig(&link, |c| unmerge_kubeconfig(c, "kind-kind", "")).unwrap();
            assert!(fs::symlink_metadata(&link).unwrap().file_type().is_symlink());
            assert_eq!(names(&yaml::parse(&fs::read_to_string(&real).unwrap()).unwrap().value, "clusters"), Vec::<String>::new());
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cluster_names_are_dns_labels_starting_with_a_letter() {
        for ok in ["kib", "t1", "dev-2", "a"] {
            assert!(valid_name(ok).is_ok(), "{ok}");
        }
        for bad in ["", "1", "kib-", "-a", "Kib", "a_b", "a.b", "a/b", &"a".repeat(33)] {
            assert!(valid_name(bad).is_err(), "{bad}");
        }
        let o = Opts::parse(&["t3".into(), "--nodes".into(), "3".into(), "--wait".into(), "2m".into(), "--no-switch".into()]).unwrap();
        assert_eq!((o.name.as_str(), o.nodes, o.wait, o.switch), ("t3", Some(3), Duration::from_secs(120), false));
        assert_eq!(Opts::parse(&[]).unwrap().name, "kib");
        assert!(Opts::parse(&["--nodes".into()]).is_err());
        assert!(Opts::parse(&["--bogus".into()]).is_err());
        assert!(Opts::parse(&["a".into(), "b".into()]).is_err());
        assert!(Opts::parse(&["--runtime".into(), "lxc".into()]).is_err());
    }

    #[test]
    fn a_free_port_is_free_and_not_one_of_the_others() {
        let p = free_port(&[]).unwrap();
        assert!(p > 0);
        std::net::TcpListener::bind(("127.0.0.1", p)).unwrap();
        let taken: Vec<u16> = (0..20).map(|_| free_port(&[]).unwrap()).collect();
        let q = free_port(&taken).unwrap();
        assert!(!taken.contains(&q));
    }

    #[test]
    fn nodes_run_as_hack_cluster_sh_runs_them() {
        let one = node_command("t", 1, 1, &[]);
        assert_eq!(one[0], "serve");
        assert!(!one.contains(&"--raft-peers".to_string()));
        assert!(one.windows(2).any(|w| w == ["--name", "kib-t-1"]));
        let two = node_command("t", 2, 1, &["--max-pods".into(), "50".into()]);
        assert_eq!(&two[..3], ["node", "--server", "https://kib-t-1:6443"]);
        assert!(!two.contains(&"--control-plane-args".to_string()));
        assert_eq!(&two[two.len() - 2..], ["--max-pods", "50"]);
        let ha = node_command("ha", 3, 3, &[]);
        assert!(ha.windows(2).any(|w| w == ["--raft-peers", "1=kib-ha-1:6443,2=kib-ha-2:6443,3=kib-ha-3:6443"]));
        assert!(ha.windows(2).any(|w| w == ["--raft-id", "3"]));
        let cand = node_command("ha", 4, 3, &[]);
        assert_eq!(cand[2], "https://kib-ha-1:6443,https://kib-ha-2:6443,https://kib-ha-3:6443");
        let args = cand.iter().position(|a| a == "--control-plane-args").map(|i| &cand[i + 1]).unwrap();
        assert!(args.contains("--dir /var/lib/kib/server") && args.contains("--control-plane-size 3") && args.contains("--repair-after 5m"), "{args}");
        let quick = node_command("ha", 1, 3, &["--repair-after".into(), "20s".into()]);
        assert_eq!(quick.iter().position(|a| a == "--repair-after").map(|i| quick[i + 1].as_str()), Some("20s"));
        let cand = node_command("ha", 4, 3, &["--repair-after".into(), "20s".into()]);
        assert!(cand.iter().any(|a| a.contains("--repair-after 20s")));
    }

    #[test]
    fn mounts_under_a_directory_come_deepest_first() {
        let info = "22 1 0:21 / / rw - ext4 /dev/sda rw
30 22 0:40 / /home/u/.local/share/kib/clusters/a/data/pods/x/rootfs rw - overlay overlay rw
31 30 0:41 / /home/u/.local/share/kib/clusters/a/data/pods/x/rootfs/data rw - ext4 /dev/sda rw
32 22 0:42 / /home/u/.local/share/kib/clusters/ab rw - tmpfs tmpfs rw
33 22 0:43 / /home/u/with\\040space rw - tmpfs tmpfs rw
";
        let m = mounts_under(Path::new("/home/u/.local/share/kib/clusters/a"), info);
        assert_eq!(m, [PathBuf::from("/home/u/.local/share/kib/clusters/a/data/pods/x/rootfs/data"), PathBuf::from("/home/u/.local/share/kib/clusters/a/data/pods/x/rootfs")]);
        assert_eq!(mounts_under(Path::new("/home/u/with space"), info), [PathBuf::from("/home/u/with space")]);
    }

    #[test]
    fn a_record_reads_back() {
        let r = Record { name: "t3".into(), mode: "docker".into(), nodes: 3, servers: 3, sim: 2, port: 40000, image: "kib-node:x".into(), pids: vec![], previous: "kind-kind".into() };
        assert_eq!(Record::from_json(&r.to_json()), Some(r.clone()));
        assert_eq!((r.api(), r.total()), ("https://127.0.0.1:40000".to_string(), 5));
    }
}
