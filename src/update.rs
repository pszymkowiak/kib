//! kib updates itself: once a day, at a time drawn for each installation (a fleet does not
//! restart at once), it asks the releases (GitHub's, or --update-url) for a newer version
//! within its channel, downloads the archive for this architecture with SHA256SUMS and
//! SHA256SUMS.sig, and takes it only if the Ed25519 signature of SHA256SUMS checks with the
//! public key compiled into this binary and the archive's SHA-256 is the one listed. The new
//! binary goes next to the old (which is kept), the services restart (pods keep running: kib
//! takes them back), and a guard, a process of the old binary outside the services, waits for
//! each to report healthy; failing that within 120 s, it puts the old binary back, restarts
//! the services again and records the version as skipped. See docs/update.md.
//!
//! Every running kib server or node writes how it is, every 5 s, to /run/kib/health/<pid>.json:
//! its version, role, unit, binary, arguments, and whether it is healthy (the API's /readyz
//! answers, the node's Lease was renewed lately). The updater reads those to know what to
//! restart and whether it may; the guard, to know whether the new version works.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// The release public key (Ed25519, raw 32 bytes in base64), from hack/sign-release.sh keygen;
/// its private key is kept out of the repository (GCP Secret Manager) and signs every release.
pub const RELEASE_KEY: &str = "5IUqq9IwqDeAARtMFGS8f6m3ziIpY1bs0cf8xiEYDzM=";

/// The releases asked by default: GitHub's API for the project's releases.
pub const DEFAULT_URL: &str = "https://api.github.com/repos/pszymkowiak/kib/releases";

/// How long a new version has to report healthy, and to stay so.
const HEALTH_WAIT: Duration = Duration::from_secs(120);
const STABLE_FOR: Duration = Duration::from_secs(10);

/// A pending update older than this has lost its guard (the machine rebooted meanwhile).
const PENDING_STALE: i64 = 900;

/// The key to verify releases with: KIB_UPDATE_PUBKEY at build time (test builds, forks
/// that sign their own releases), else the release key; None when neither is set.
pub fn public_key() -> Option<Vec<u8>> {
    let k = option_env!("KIB_UPDATE_PUBKEY").filter(|k| !k.is_empty()).unwrap_or(RELEASE_KEY);
    crate::util::unb64(k.trim()).filter(|b| b.len() == 32)
}

fn run_dir() -> PathBuf {
    PathBuf::from(std::env::var("KIB_RUN_DIR").unwrap_or_else(|_| "/run/kib".into()))
}

// ---- Versions and channels ----

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Version(pub u64, pub u64, pub u64);

impl Version {
    /// "1.2.3" or "v1.2.3"; a pre-release ("1.2.3-rc1") or anything else is None.
    pub fn parse(s: &str) -> Option<Version> {
        let mut it = s.trim().trim_start_matches('v').split('.').map(|p| p.parse::<u64>().ok());
        let v = Version(it.next()??, it.next()??, it.next()??);
        it.next().is_none().then_some(v)
    }
}

impl std::fmt::Display for Version {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}.{}.{}", self.0, self.1, self.2)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Channel {
    /// Only x.y.(z+n).
    Patch,
    /// Only x.(y+n).*: never a new major version.
    Minor,
    /// Any newer version.
    Latest,
}

impl Channel {
    pub fn parse(s: &str) -> Option<Channel> {
        Some(match s.trim() {
            "patch" => Channel::Patch,
            "minor" => Channel::Minor,
            "latest" => Channel::Latest,
            _ => return None,
        })
    }

    fn allows(self, cur: Version, v: Version) -> bool {
        v > cur && match self {
            Channel::Patch => (v.0, v.1) == (cur.0, cur.1),
            Channel::Minor => v.0 == cur.0,
            Channel::Latest => true,
        }
    }
}

/// The version to move to: the highest the channel allows that is not skipped.
pub fn pick(cur: Version, available: &[Version], ch: Channel, skipped: &[Version]) -> Option<Version> {
    available.iter().copied().filter(|v| ch.allows(cur, *v) && !skipped.contains(v)).max()
}

// ---- Settings ----

#[derive(Clone, Debug)]
pub struct Settings {
    pub auto: bool,
    pub channel: Channel,
    pub url: String,
    pub token_file: Option<String>,
    /// Where the schedule, the skipped versions and a pending update are kept.
    pub state: PathBuf,
}

fn given(args: &[String], name: &str) -> Option<String> {
    args.iter().position(|a| a == name).and_then(|i| args.get(i + 1)).cloned()
}

fn off(v: &str) -> bool {
    matches!(v.trim().to_ascii_lowercase().as_str(), "off" | "false" | "no" | "0" | "disabled")
}

impl Settings {
    /// From the flags (the configuration file's keys among them): --auto-update off,
    /// --update-channel, --update-url, --update-token-file, --dir; KIB_AUTO_UPDATE=0 wins.
    pub fn from_args(args: &[String]) -> Result<Settings, String> {
        let channel = match given(args, "--update-channel") {
            Some(c) => Channel::parse(&c).ok_or_else(|| format!("--update-channel {c}: patch, minor or latest"))?,
            None => Channel::Minor,
        };
        let env_off = std::env::var("KIB_AUTO_UPDATE").is_ok_and(|v| off(&v));
        Ok(Settings {
            auto: !env_off && !given(args, "--auto-update").is_some_and(|v| off(&v)),
            channel,
            url: given(args, "--update-url").unwrap_or_else(|| DEFAULT_URL.into()),
            token_file: given(args, "--update-token-file"),
            state: PathBuf::from(given(args, "--dir").unwrap_or_else(|| "/var/lib/kib".into())).join("update"),
        })
    }
}

// ---- State: the time of day, the last check, the versions skipped ----

#[derive(Serialize, Deserialize, Default, Debug, PartialEq)]
struct State {
    /// The minute of the day (UTC) this installation checks at, drawn once.
    #[serde(default)]
    minute: Option<u32>,
    /// The day (days since the epoch) of the last daily check.
    #[serde(default)]
    last_day: Option<i64>,
    /// Versions that failed here, with why: never tried again.
    #[serde(default)]
    skipped: std::collections::BTreeMap<String, String>,
}

impl State {
    fn load(dir: &Path) -> State {
        std::fs::read(dir.join("state.json")).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default()
    }

    fn save(&self, dir: &Path) -> std::io::Result<()> {
        write_atomic(&dir.join("state.json"), &serde_json::to_vec_pretty(self).unwrap_or_default(), 0o644)
    }

    fn skipped(&self) -> Vec<Version> {
        self.skipped.keys().filter_map(|v| Version::parse(v)).collect()
    }

    /// The minute of the day, drawn now if it never was.
    fn minute(&mut self) -> u32 {
        *self.minute.get_or_insert_with(|| {
            let r = crate::util::random(4);
            u32::from_le_bytes([r[0], r[1], r[2], r[3]]) % 1440
        })
    }
}

/// Seconds from `now` (unix) to the next time of day at `minute` (UTC), at least one.
pub fn until_next(now: i64, minute: u32) -> i64 {
    let at = now - now.rem_euclid(86400) + minute as i64 * 60;
    if at > now { at - now } else { at + 86400 - now }
}

pub fn write_atomic(path: &Path, data: &[u8], mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    if let Some(d) = path.parent() {
        std::fs::create_dir_all(d)?;
    }
    let tmp = path.with_extension(format!("tmp{}", std::process::id()));
    let mut f = std::fs::OpenOptions::new().write(true).create(true).truncate(true).mode(mode).open(&tmp)?;
    f.write_all(data)?;
    f.sync_all()?;
    drop(f);
    std::fs::rename(&tmp, path)
}

/// One line in the update history, beside the logs: what was decided and when.
fn note(state: &Path, what: &str) {
    let _ = std::fs::create_dir_all(state);
    if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(state.join("history")) {
        let _ = writeln!(f, "{} {what}", crate::util::now());
    }
}

// ---- Health reports ----

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Health {
    pub pid: u32,
    pub version: String,
    /// server, node or serve.
    pub role: String,
    /// The systemd unit it runs as, if any.
    pub unit: Option<String>,
    pub exe: PathBuf,
    /// Its command line, to exec again, and its flags with its configuration file's.
    pub args: Vec<String>,
    #[serde(default)]
    pub flags: Vec<String>,
    pub ok: bool,
    #[serde(default)]
    pub why: String,
    /// Whether the Raft group (if any) has a leader and, seen from the leader, every voter
    /// follows: an update waits otherwise.
    #[serde(default = "yes")]
    pub group_ok: bool,
    pub at: i64,
}

fn yes() -> bool {
    true
}

/// The systemd service this process runs in, from its cgroup.
fn own_unit() -> Option<String> {
    unit_of_cgroup(&std::fs::read_to_string("/proc/self/cgroup").ok()?)
}

fn unit_of_cgroup(text: &str) -> Option<String> {
    text.lines().filter_map(|l| l.splitn(3, ':').nth(2)).flat_map(|p| p.split('/')).filter(|s| s.ends_with(".service")).last().map(String::from)
}

/// What a health check says: healthy or why not.
pub type Check = Box<dyn Fn() -> Result<(), String> + Send + Sync>;

/// When the node last renewed its Lease (unix seconds), set by node.rs's heartbeat.
pub static LEASE_RENEWED: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// The node's check: its Lease renewed in the last 40 s (its duration).
pub fn node_check() -> Check {
    Box::new(|| {
        let at = LEASE_RENEWED.load(std::sync::atomic::Ordering::Relaxed);
        let age = crate::util::unix() - at;
        if at == 0 { Err("not registered yet".into()) } else if age > 40 { Err(format!("Lease not renewed for {age} s")) } else { Ok(()) }
    })
}

/// The server's check: its own /readyz, as a client would ask it.
pub fn server_check(listen: String, tls: bool) -> Check {
    Box::new(move || readyz(&listen, tls))
}

fn readyz(listen: &str, tls: bool) -> Result<(), String> {
    let (host, port) = listen.rsplit_once(':').ok_or("no port")?;
    let host = match host.trim_matches(['[', ']']) {
        "" | "0.0.0.0" => "127.0.0.1",
        "::" => "::1",
        h => h,
    };
    let port: u16 = port.parse().map_err(|_| "bad port")?;
    let addr = std::net::ToSocketAddrs::to_socket_addrs(&(host, port)).map_err(|e| e.to_string())?.next().ok_or("no address")?;
    let t = Duration::from_secs(5);
    let code = if tls {
        // Its own certificate need not name 127.0.0.1: this only asks whether it answers.
        crate::client::request_once(addr, "localhost", b"", true, "GET", "/readyz", "", b"", t).map_err(|e| e.to_string())?.0
    } else {
        let mut s = std::net::TcpStream::connect_timeout(&addr, t).map_err(|e| e.to_string())?;
        s.set_read_timeout(Some(t)).map_err(|e| e.to_string())?;
        write!(s, "GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").map_err(|e| e.to_string())?;
        let mut head = [0u8; 12];
        s.read_exact(&mut head).map_err(|e| e.to_string())?;
        std::str::from_utf8(&head[9..12]).ok().and_then(|c| c.parse().ok()).unwrap_or(0)
    };
    if code == 200 { Ok(()) } else { Err(format!("/readyz answered {code}")) }
}

/// The Raft group's state, for a replicated server: whether an update may restart it now.
fn group_check() -> Result<(), String> {
    let Some(n) = crate::replica::node() else { return Ok(()) };
    let st = n.status();
    if st["leader"].is_null() {
        return Err("the Raft group has no leader".into());
    }
    if st["role"] == "Leader" {
        let me = st["id"].as_u64().unwrap_or(0).to_string();
        for (id, m) in st["members"].as_object().into_iter().flatten() {
            if *id != me && m["voter"] == true && m["state"] != "Replicate" {
                return Err(format!("Raft member {id} is not following (restarting or updating?)"));
            }
        }
    }
    Ok(())
}

/// Starts writing this process's health, and the daily check unless auto-update is off.
pub fn start(role: &str, flags: Vec<String>, checks: Vec<Check>) {
    let args = flags;
    // Settings that do not parse turn the daily update off, not the health reports.
    let s = Settings::from_args(&args).map_err(|e| warn!("auto-update: {e}; off")).ok();
    let role = role.to_string();
    let unit = own_unit();
    let exe = std::fs::read_link("/proc/self/exe").unwrap_or_default();
    let full: Vec<String> = std::env::args().collect();
    let dir = run_dir().join("health");
    if let Ok(list) = std::fs::read_dir(&dir) {
        // Reports of processes gone.
        for e in list.flatten() {
            let pid = e.file_name().to_string_lossy().trim_end_matches(".json").to_string();
            if !Path::new("/proc").join(&pid).exists() {
                let _ = std::fs::remove_file(e.path());
            }
        }
    }
    std::thread::Builder::new().name("health".into()).spawn(move || loop {
        let why: Vec<String> = checks.iter().filter_map(|c| c().err()).collect();
        let h = Health { pid: std::process::id(), version: env!("CARGO_PKG_VERSION").into(), role: role.clone(), unit: unit.clone(), exe: exe.clone(),
            args: full.clone(), flags: args.clone(), ok: why.is_empty(), why: why.join("; "), group_ok: group_check().is_ok(), at: crate::util::unix() };
        if let Err(e) = write_atomic(&dir.join(format!("{}.json", h.pid)), &serde_json::to_vec(&h).unwrap_or_default(), 0o644) {
            debug!("health report: {e}");
        }
        std::thread::sleep(Duration::from_secs(5));
    }).ok();
    let Some(s) = s.filter(|s| s.auto) else {
        info!("auto-update: off");
        return;
    };
    if public_key().is_none() {
        info!("auto-update: no release key compiled in; off");
        return;
    }
    std::thread::Builder::new().name("update".into()).spawn(move || daily(s)).ok();
}

fn daily(s: Settings) {
    // Drawn under a lock: a server and a node starting together share one minute.
    let minute = {
        let _l = flock(&s.state.join("state.lock"), true);
        let mut st = State::load(&s.state);
        let m = st.minute();
        if let Err(e) = st.save(&s.state) {
            warn!("auto-update: {}: {e}", s.state.display());
        }
        m
    };
    info!("auto-update: on, channel {:?}, daily at {:02}:{:02} UTC", s.channel, minute / 60, minute % 60);
    loop {
        let now = crate::util::unix();
        let wait = until_next(now, minute);
        // In steps: a clock set or a machine suspended meanwhile is noticed.
        std::thread::sleep(Duration::from_secs(wait.min(600) as u64));
        if wait > 600 {
            continue;
        }
        let day = crate::util::unix().div_euclid(86400);
        {
            // One check a day for the installation, whichever of its kibs wakes first.
            let _l = flock(&s.state.join("state.lock"), true);
            let mut st = State::load(&s.state);
            if st.last_day == Some(day) {
                continue;
            }
            st.last_day = Some(day);
            let _ = st.save(&s.state);
        }
        match run(&s, false) {
            Ok(m) => info!("auto-update: {m}"),
            Err(e) => warn!("auto-update: {e}; trying again tomorrow"),
        }
    }
}

// ---- The releases ----

#[derive(Debug, Clone)]
pub struct Release {
    pub version: Version,
    /// Asset name to its download URL.
    pub assets: Vec<(String, String)>,
}

pub fn arch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        a => a,
    }
}

fn headers(s: &Settings, accept: &str) -> Result<Vec<(String, String)>, String> {
    let mut h = vec![("User-Agent".to_string(), format!("kib/{}", env!("CARGO_PKG_VERSION"))), ("Accept".to_string(), accept.to_string())];
    if let Some(f) = &s.token_file {
        let t = std::fs::read_to_string(f).map_err(|e| format!("{f}: {e}"))?;
        h.push(("Authorization".into(), format!("Bearer {}", t.trim())));
    }
    Ok(h)
}

fn fetch(s: &Settings, url: &str, accept: &str, limit: u64) -> Result<Vec<u8>, String> {
    let h = headers(s, accept)?;
    let hs: Vec<(&str, &str)> = h.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let (resp, r) = crate::client::get(url, &hs).map_err(|e| format!("{url}: {e}"))?;
    if resp.status != 200 {
        return Err(format!("{url}: {}", resp.status));
    }
    let mut out = Vec::new();
    r.take(limit + 1).read_to_end(&mut out).map_err(|e| format!("{url}: {e}"))?;
    if out.len() as u64 > limit {
        return Err(format!("{url}: larger than {limit} bytes"));
    }
    Ok(out)
}

/// The releases, as GitHub's API lists them (drafts and pre-releases left out).
pub fn parse_releases(body: &[u8]) -> Result<Vec<Release>, String> {
    let v: Value = serde_json::from_slice(body).map_err(|e| format!("the releases: {e}"))?;
    let list = v.as_array().ok_or("the releases: not a list")?;
    Ok(list.iter().filter(|r| r["draft"] != true && r["prerelease"] != true).filter_map(|r| {
        let version = Version::parse(r["tag_name"].as_str()?)?;
        // The API's URL of each asset (a private repository's needs it, with the token);
        // else the browser's.
        let assets = r["assets"].as_array().into_iter().flatten().filter_map(|a| {
            Some((a["name"].as_str()?.to_string(), a["url"].as_str().or(a["browser_download_url"].as_str())?.to_string()))
        }).collect();
        Some(Release { version, assets })
    }).collect())
}

fn releases(s: &Settings) -> Result<Vec<Release>, String> {
    let sep = if s.url.contains('?') { '&' } else { '?' };
    let url = if s.url.contains("api.github.com") { format!("{}{sep}per_page=100", s.url) } else { s.url.clone() };
    parse_releases(&fetch(s, &url, "application/vnd.github+json", 16 << 20)?)
}

// ---- Verification ----

/// SHA256SUMS's signature, base64 of the raw 64 bytes, checked with the Ed25519 key `key`.
pub fn verify_signature(key: &[u8], sums: &[u8], sig: &[u8]) -> Result<(), String> {
    let text = std::str::from_utf8(sig).map_err(|_| "SHA256SUMS.sig: not text")?;
    let raw = crate::util::unb64(text.trim()).filter(|b| b.len() == 64).ok_or("SHA256SUMS.sig: not a base64 Ed25519 signature")?;
    ring::signature::UnparsedPublicKey::new(&ring::signature::ED25519, key).verify(sums, &raw).map_err(|_| "SHA256SUMS: bad signature".to_string())
}

/// The SHA-256 SHA256SUMS lists for `name`.
pub fn listed_sum(sums: &[u8], name: &str) -> Option<String> {
    std::str::from_utf8(sums).ok()?.lines().find_map(|l| {
        let (hash, file) = l.split_once(char::is_whitespace)?;
        (file.trim().trim_start_matches('*') == name && hash.len() == 64).then(|| hash.to_ascii_lowercase())
    })
}

/// The archive checked against SHA256SUMS (itself checked with the signature).
pub fn verify(key: &[u8], sums: &[u8], sig: &[u8], name: &str, archive: &[u8]) -> Result<(), String> {
    verify_signature(key, sums, sig)?;
    let want = listed_sum(sums, name).ok_or_else(|| format!("SHA256SUMS does not list {name}"))?;
    use sha2::Digest;
    let got = crate::util::hex(&sha2::Sha256::digest(archive));
    if got != want {
        return Err(format!("{name}: SHA-256 {got}, SHA256SUMS says {want}"));
    }
    Ok(())
}

/// The `kib` binary in the archive.
fn binary_of(archive: &[u8]) -> Result<Vec<u8>, String> {
    let mut a = tar::Archive::new(flate2::read::GzDecoder::new(archive));
    for e in a.entries().map_err(|e| e.to_string())? {
        let mut e = e.map_err(|e| e.to_string())?;
        let p = e.path().map_err(|e| e.to_string())?.to_string_lossy().trim_start_matches("./").to_string();
        if p == "kib" {
            let mut out = Vec::new();
            e.by_ref().take(512 << 20).read_to_end(&mut out).map_err(|e| e.to_string())?;
            return Ok(out);
        }
    }
    Err("no kib in the archive".into())
}

// ---- Where the binary is and how it is switched ----

/// How the binary a service runs is laid out, so the new one goes in the same way.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub enum Layout {
    /// /usr/bin/kib: replaced by a rename, the old kept as kib.previous.
    Replace,
    /// /usr/local/bin/kib-0.5.38 named by the unit: kib-<new> beside it, the unit's ExecStart changed.
    Versioned,
    /// /usr/local/bin/kib -> kib-0.5.38: kib-<new> beside the target, the link changed.
    Symlink,
}

pub fn layout_of(path: &Path) -> Layout {
    if std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink()) {
        return Layout::Symlink;
    }
    let name = path.file_name().map(|n| n.to_string_lossy().to_string()).unwrap_or_default();
    match name.strip_prefix("kib-") {
        Some(v) if Version::parse(v).is_some() => Layout::Versioned,
        _ => Layout::Replace,
    }
}

/// The program of a unit's ExecStart, as `systemctl show -p ExecStart --value` gives it.
pub fn exec_path(show: &str) -> Option<String> {
    let i = show.find("path=")? + 5;
    let rest = &show[i..];
    Some(rest[..rest.find([' ', ';']).unwrap_or(rest.len())].to_string())
}

/// `text` with the program `old` (a whole word) made `new`; None when it is not there.
pub fn replace_program(text: &str, old: &str, new: &str) -> Option<String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    let mut found = false;
    while let Some(i) = rest.find(old) {
        let end = i + old.len();
        // A whole program: after `=`, a space or ExecStart's prefixes (-@+!:), and then a space.
        let before_ok = i == 0 || rest[..i].ends_with([' ', '=', '\t', '"', '-', '@', '+', '!', ':']);
        let after_ok = rest[end..].chars().next().map_or(true, |c| c.is_whitespace() || c == '"');
        out.push_str(&rest[..i]);
        if before_ok && after_ok {
            out.push_str(new);
            found = true;
        } else {
            out.push_str(old);
        }
        rest = &rest[end..];
    }
    out.push_str(rest);
    found.then_some(out)
}

pub fn systemctl(args: &[&str]) -> Result<String, String> {
    let out = std::process::Command::new("systemctl").args(args).output().map_err(|e| format!("systemctl: {e}"))?;
    if !out.status.success() {
        return Err(format!("systemctl {}: {}", args.join(" "), String::from_utf8_lossy(&out.stderr).trim()));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// The binary a target is started from: its unit's ExecStart program, else its own.
fn program_of(h: &Health) -> Result<PathBuf, String> {
    match &h.unit {
        Some(u) => exec_path(&systemctl(&["show", "-p", "ExecStart", "--value", u])?).map(PathBuf::from).ok_or_else(|| format!("{u}: no ExecStart")),
        None => Ok(PathBuf::from(h.exe.to_string_lossy().trim_end_matches(" (deleted)"))),
    }
}

/// A unit file changed for the switch: its text before and after.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Edit {
    pub file: PathBuf,
    pub before: String,
    pub after: String,
}

/// What the switch did, to be undone.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Install {
    pub layout: Layout,
    /// The program the services start (ExecStart's, or the process's own).
    pub path: PathBuf,
    /// The new binary, and the old one, kept.
    pub new: PathBuf,
    pub previous: PathBuf,
    pub edits: Vec<Edit>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Pending {
    pub from: String,
    pub to: String,
    pub state: PathBuf,
    pub install: Install,
    /// The units to restart, servers first.
    pub units: Vec<String>,
    /// Not under systemd: the process that execs the new binary, with its arguments.
    pub exec: Option<(u32, Vec<String>)>,
    pub started: i64,
}

/// Puts `binary` (version `to`) in place for the services started from `path`.
fn install(path: &Path, units: &[String], to: Version, binary: &[u8]) -> Result<Install, String> {
    use std::os::unix::fs::PermissionsExt;
    let layout = layout_of(path);
    let real = std::fs::canonicalize(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let dir = real.parent().ok_or("no directory")?.to_path_buf();
    let new = match layout {
        Layout::Replace => dir.join(format!(".kib-{to}.new")),
        _ => dir.join(format!("kib-{to}")),
    };
    if layout != Layout::Replace && new == real {
        return Err(format!("{} is already the running binary", new.display()));
    }
    write_atomic(&new, binary, 0o755).map_err(|e| format!("{}: {e}", new.display()))?;
    let _ = std::fs::set_permissions(&new, std::fs::Permissions::from_mode(0o755));
    let fail = |e: String| {
        let _ = std::fs::remove_file(&new);
        e
    };
    // The new binary must at least run here, and be the version it says.
    let out = std::process::Command::new(&new).arg("version").stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::null()).spawn()
        .map_err(|e| fail(format!("{}: {e}", new.display())))?;
    let out = crate::util::output_within(out, Duration::from_secs(20)).map_err(|e| fail(format!("{} version: {e}", new.display())))?;
    let said = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if said != format!("kib {to}") {
        return Err(fail(format!("{} version says {said:?}, not kib {to}", new.display())));
    }
    match layout {
        Layout::Replace => {
            let previous = PathBuf::from(format!("{}.previous", path.display()));
            // The old binary kept (a hard link, or a copy across file systems), then the new
            // one renamed over the program: never a moment without one.
            let _ = std::fs::remove_file(&previous);
            if std::fs::hard_link(path, &previous).is_err() {
                std::fs::copy(path, &previous).map_err(|e| fail(format!("{}: {e}", previous.display())))?;
            }
            std::fs::rename(&new, path).map_err(|e| fail(format!("{}: {e}", path.display())))?;
            Ok(Install { layout, path: path.into(), new: path.into(), previous, edits: vec![] })
        }
        Layout::Symlink => {
            let link = dir.join(format!(".kib-link-{}", std::process::id()));
            let _ = std::fs::remove_file(&link);
            std::os::unix::fs::symlink(&new, &link).map_err(|e| fail(e.to_string()))?;
            std::fs::rename(&link, path).map_err(|e| fail(format!("{}: {e}", path.display())))?;
            Ok(Install { layout, path: path.into(), new, previous: real, edits: vec![] })
        }
        Layout::Versioned => {
            let mut edits = Vec::new();
            let (old_s, new_s) = (path.to_string_lossy().to_string(), new.to_string_lossy().to_string());
            for u in units {
                let mut files: Vec<String> = vec![systemctl(&["show", "-p", "FragmentPath", "--value", u]).map_err(fail)?];
                files.extend(systemctl(&["show", "-p", "DropInPaths", "--value", u]).unwrap_or_default().split_whitespace().map(String::from));
                for f in files.iter().filter(|f| !f.is_empty()) {
                    let f = PathBuf::from(f);
                    if edits.iter().any(|e: &Edit| e.file == f) {
                        continue;
                    }
                    let before = std::fs::read_to_string(&f).unwrap_or_default();
                    if let Some(after) = replace_program(&before, &old_s, &new_s) {
                        edits.push(Edit { file: f, before, after });
                    }
                }
            }
            if edits.is_empty() {
                return Err(fail(format!("no unit file names {old_s}: cannot switch")));
            }
            for e in &edits {
                if let Err(err) = write_atomic(&e.file, e.after.as_bytes(), 0o644) {
                    for d in &edits {
                        let _ = write_atomic(&d.file, d.before.as_bytes(), 0o644);
                    }
                    return Err(fail(format!("{}: {err}", e.file.display())));
                }
            }
            let _ = systemctl(&["daemon-reload"]);
            Ok(Install { layout, path: path.into(), new, previous: path.into(), edits })
        }
    }
}

/// The old binary back where it was.
fn undo(i: &Install) -> Result<(), String> {
    match i.layout {
        Layout::Replace => {
            let tmp = PathBuf::from(format!("{}.restore", i.path.display()));
            let _ = std::fs::remove_file(&tmp);
            std::fs::hard_link(&i.previous, &tmp).or_else(|_| std::fs::copy(&i.previous, &tmp).map(|_| ())).map_err(|e| format!("{}: {e}", i.previous.display()))?;
            std::fs::rename(&tmp, &i.path).map_err(|e| format!("{}: {e}", i.path.display()))
        }
        Layout::Symlink => {
            let link = PathBuf::from(format!("{}.restore", i.path.display()));
            let _ = std::fs::remove_file(&link);
            std::os::unix::fs::symlink(&i.previous, &link).map_err(|e| e.to_string())?;
            std::fs::rename(&link, &i.path).map_err(|e| format!("{}: {e}", i.path.display()))?;
            let _ = std::fs::remove_file(&i.new);
            Ok(())
        }
        Layout::Versioned => {
            for e in &i.edits {
                write_atomic(&e.file, e.before.as_bytes(), 0o644).map_err(|err| format!("{}: {err}", e.file.display()))?;
            }
            let _ = systemctl(&["daemon-reload"]);
            let _ = std::fs::remove_file(&i.new);
            Ok(())
        }
    }
}

// ---- One update ----

/// The kib servers and nodes running here (their fresh health reports), by pid.
pub fn running() -> Vec<Health> {
    let now = crate::util::unix();
    let mut out: Vec<Health> = std::fs::read_dir(run_dir().join("health")).into_iter().flatten().flatten().filter_map(|e| {
        let h: Health = serde_json::from_slice(&std::fs::read(e.path()).ok()?).ok()?;
        (now - h.at <= 30 && Path::new("/proc").join(h.pid.to_string()).exists()).then_some(h)
    }).collect();
    out.sort_by_key(|h| h.pid);
    out
}

/// What an update would do, or why it would not, for `--check` and the logs.
pub struct Plan {
    pub to: Option<Release>,
    pub why_not: Option<String>,
}

fn plan(s: &Settings, current: Version) -> Result<Plan, String> {
    let st = State::load(&s.state);
    let list = releases(s)?;
    let versions: Vec<Version> = list.iter().map(|r| r.version).collect();
    let skipped = st.skipped();
    let to = pick(current, &versions, s.channel, &skipped);
    let newest = versions.iter().max().copied();
    let why_not = match (to, newest) {
        (Some(_), _) => None,
        (None, Some(n)) if n > current && skipped.contains(&n) => Some(format!("{n} is skipped here ({})", st.skipped.get(&n.to_string()).map_or("", |s| s.as_str()))),
        (None, Some(n)) if n > current => Some(format!("{n} is beyond the {:?} channel", s.channel)),
        _ => Some("up to date".into()),
    };
    Ok(Plan { to: to.and_then(|v| list.into_iter().find(|r| r.version == v)), why_not })
}

/// An exclusive lock on `path`, held while the file is open; waited for when `wait`.
fn flock(path: &Path, wait: bool) -> Result<std::fs::File, String> {
    if let Some(d) = path.parent() {
        let _ = std::fs::create_dir_all(d);
    }
    let f = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    use std::os::unix::io::AsRawFd;
    if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | if wait { 0 } else { libc::LOCK_NB }) } != 0 {
        return Err("another update runs".into());
    }
    Ok(f)
}

/// A lock for the whole host: one update at a time.
fn lock() -> Result<std::fs::File, String> {
    flock(&run_dir().join("update.lock"), false)
}

/// Checks, downloads, verifies and switches; the guard then restarts and watches. `own`:
/// called from a running kib (the daily check), which execs the new binary itself when it
/// is not under systemd. The services updated: every kib server and node here started from
/// the same program as this one (`own`), or all of them (`kib update --now`).
pub fn run(s: &Settings, cli: bool) -> Result<String, String> {
    let key = public_key().ok_or("no release key compiled in (see docs/update.md)")?;
    let _lock = lock()?;
    if let Some(p) = std::fs::read(s.state.join("pending.json")).ok().and_then(|b| serde_json::from_slice::<Pending>(&b).ok()) {
        if crate::util::unix() - p.started < PENDING_STALE {
            return Err(format!("the update to {} is still being checked", p.to));
        }
        warn!("update: the update to {} started at {} was left unfinished (its guard is gone); forgetting it", p.to, p.started);
        let _ = std::fs::remove_file(s.state.join("pending.json"));
    }
    let all = running();
    let me = std::process::id();
    let targets: Vec<Health> = if cli {
        all
    } else {
        let mine = all.iter().find(|h| h.pid == me).ok_or("this process has not reported its health yet")?;
        let p = program_of(mine)?;
        all.iter().filter(|h| program_of(h).is_ok_and(|q| q == p)).cloned().collect()
    };
    let first = targets.first().ok_or("no kib server or node runs here")?;
    let path = program_of(first)?;
    if let Some(h) = targets.iter().find(|h| program_of(h).ok().as_ref() != Some(&path)) {
        return Err(format!("pid {} runs {}, not {}: update one program at a time", h.pid, program_of(h).unwrap_or_default().display(), path.display()));
    }
    let current = targets.iter().filter_map(|h| Version::parse(&h.version)).min().ok_or("no version")?;
    let p = plan(s, current)?;
    let Some(rel) = p.to else {
        return Ok(format!("{current}: {}", p.why_not.unwrap_or_default()));
    };
    let to = rel.version;
    info!("update: {current} -> {to} ({:?} channel)", s.channel);
    // Only a working installation is updated: what fails afterwards is then the new version's.
    for h in &targets {
        if !h.ok {
            return Err(format!("{} (pid {}) is not healthy ({}): not updating now", h.role, h.pid, h.why));
        }
        if !h.group_ok {
            return Err(format!("{} (pid {}): its Raft group is not whole: not updating now", h.role, h.pid));
        }
        if h.unit.is_none() && (cli || h.pid != me) {
            return Err(format!("{} (pid {}) is not under systemd: it updates itself at its daily time", h.role, h.pid));
        }
    }
    let name = format!("kib-{to}-linux-{}.tar.gz", arch());
    let asset = |n: &str| rel.assets.iter().find(|(a, _)| a == n).map(|(_, u)| u.clone()).ok_or_else(|| format!("release {to} has no {n}"));
    let (a_url, s_url, sig_url) = (asset(&name)?, asset("SHA256SUMS")?, asset("SHA256SUMS.sig").map_err(|e| format!("{e}: unsigned, refused"))?);
    let oct = "application/octet-stream";
    let sums = fetch(s, &s_url, oct, 1 << 20)?;
    let sig = fetch(s, &sig_url, oct, 4 << 10)?;
    verify_signature(&key, &sums, &sig).map_err(|e| format!("release {to}: {e}: refused"))?;
    info!("update: SHA256SUMS of {to}: signature verified");
    info!("update: downloading {name}");
    let archive = fetch(s, &a_url, oct, 256 << 20)?;
    verify(&key, &sums, &sig, &name, &archive).map_err(|e| format!("release {to}: {e}: refused"))?;
    info!("update: {name}: SHA-256 matches the signed SHA256SUMS ({} bytes)", archive.len());
    let binary = binary_of(&archive).map_err(|e| format!("{name}: {e}"))?;
    // Servers restart first: nodes then find their API.
    let mut order = targets.clone();
    order.sort_by_key(|h| if h.role == "node" { 1 } else { 0 });
    let units: Vec<String> = order.iter().filter_map(|h| h.unit.clone()).fold(Vec::new(), |mut v, u| {
        if !v.contains(&u) {
            v.push(u);
        }
        v
    });
    let inst = install(&path, &units, to, &binary)?;
    info!("update: {} in place ({:?}; the old kept as {})", inst.new.display(), inst.layout, inst.previous.display());
    let exec = order.iter().find(|h| h.unit.is_none() && h.pid == me).map(|h| (h.pid, h.args.clone()));
    let pending = Pending { from: current.to_string(), to: to.to_string(), state: s.state.clone(), install: inst.clone(), units, exec: exec.clone(), started: crate::util::unix() };
    let file = s.state.join("pending.json");
    let fail = |e: String| {
        let _ = undo(&inst);
        let _ = std::fs::remove_file(&file);
        e
    };
    write_atomic(&file, &serde_json::to_vec_pretty(&pending).unwrap_or_default(), 0o600).map_err(|e| fail(format!("{}: {e}", file.display())))?;
    note(&s.state, &format!("switch {current} -> {to} ({})", inst.new.display()));
    // The guard runs the old binary, which works, outside the services it restarts.
    let guard_bin = inst.previous.clone();
    let fstr = file.to_string_lossy().to_string();
    if exec.is_none() {
        let unit = format!("kib-update-guard-{}", crate::util::unix());
        let gb = guard_bin.to_string_lossy().to_string();
        systemctl_run(&unit, &gb, &fstr).map_err(fail)?;
        info!("update: the guard {unit} restarts {} and watches their health", pending.units.join(", "));
        return Ok(format!("switching {current} -> {to}; the guard checks the health (journalctl -u {unit})"));
    }
    use std::os::unix::process::CommandExt;
    std::process::Command::new(&guard_bin).args(["update-guard", &fstr]).process_group(0).stdin(std::process::Stdio::null()).spawn()
        .map_err(|e| fail(format!("the guard: {e}")))?;
    let (_, args) = exec.unwrap_or_default();
    let prog = if inst.layout == Layout::Versioned { inst.new.clone() } else { inst.path.clone() };
    info!("update: not under systemd: exec {}", prog.display());
    let e = std::process::Command::new(&prog).args(args.iter().skip(1)).exec();
    Err(fail(format!("exec {}: {e}", prog.display())))
}

fn systemctl_run(unit: &str, bin: &str, file: &str) -> Result<(), String> {
    let out = std::process::Command::new("systemd-run").args(["--unit", unit, "--collect", "--quiet", "--service-type=exec", bin, "update-guard", file])
        .output().map_err(|e| format!("systemd-run: {e}"))?;
    if !out.status.success() {
        return Err(format!("systemd-run: {}", String::from_utf8_lossy(&out.stderr).trim()));
    }
    Ok(())
}

// ---- The guard ----

fn main_pid(unit: &str) -> u32 {
    systemctl(&["show", "-p", "MainPID", "--value", unit]).ok().and_then(|p| p.parse().ok()).unwrap_or(0)
}

fn health_of(pid: u32) -> Option<Health> {
    let h: Health = serde_json::from_slice(&std::fs::read(run_dir().join("health").join(format!("{pid}.json"))).ok()?).ok()?;
    (crate::util::unix() - h.at <= 15).then_some(h)
}

/// Waits for the process `pid()` names to report healthy at `version`, and to stay so.
fn healthy(pid: &dyn Fn() -> u32, version: &str, within: Duration) -> Result<(), String> {
    let deadline = std::time::Instant::now() + within;
    let mut last = String::from("no health report");
    while std::time::Instant::now() < deadline {
        let p = pid();
        match health_of(p).filter(|_| p != 0) {
            Some(h) if h.version == version && h.ok => {
                std::thread::sleep(STABLE_FOR);
                let again = health_of(p).filter(|h| h.version == version && h.ok);
                if pid() == p && again.is_some() {
                    return Ok(());
                }
                last = format!("pid {p} did not stay healthy");
            }
            Some(h) if h.version == version => last = format!("pid {p}: {}", h.why),
            Some(h) => last = format!("pid {p} still runs {}", h.version),
            None => last = if p == 0 { "not running".into() } else { format!("pid {p}: no health report") },
        }
        std::thread::sleep(Duration::from_secs(2));
    }
    Err(last)
}

fn restart(unit: &str) -> Result<(), String> {
    systemctl(&["restart", "--no-block", unit]).map(|_| ())
}

/// `kib update-guard PENDING`: restarts the services on the new binary, waits for their
/// health, and puts the old binary back if they do not report healthy in time.
pub fn guard(file: &str) -> ! {
    let p: Pending = match std::fs::read(file).ok().and_then(|b| serde_json::from_slice(&b).ok()) {
        Some(p) => p,
        None => {
            error!("update-guard: {file}: no pending update");
            std::process::exit(1)
        }
    };
    let mut restarted = Vec::new();
    let outcome = watch(&p, &mut restarted);
    match &outcome {
        Ok(()) => {
            info!("update: {} -> {} done: every service healthy", p.from, p.to);
            note(&p.state, &format!("healthy {}", p.to));
        }
        Err(e) => {
            warn!("update: {} failed: {e}; rolling back to {}", p.to, p.from);
            note(&p.state, &format!("failed {}: {e}; rollback to {}", p.to, p.from));
            if let Err(e) = undo(&p.install) {
                error!("update: rollback: {e}");
            }
            let mut st = State::load(&p.state);
            st.skipped.insert(p.to.clone(), format!("{} at {}", e, crate::util::now()));
            let _ = st.save(&p.state);
            info!("update: {} recorded as skipped", p.to);
            rollback(&p, &restarted);
        }
    }
    let _ = std::fs::remove_file(file);
    std::process::exit(if outcome.is_ok() { 0 } else { 1 })
}

fn watch(p: &Pending, restarted: &mut Vec<String>) -> Result<(), String> {
    if let Some((pid, _)) = &p.exec {
        // It execs itself: the same pid comes back as the new version.
        let pid = *pid;
        return healthy(&|| pid, &p.to, HEALTH_WAIT);
    }
    for u in &p.units {
        info!("update: restarting {u} on {}", p.to);
        restart(u)?;
        restarted.push(u.clone());
        healthy(&|| main_pid(u), &p.to, HEALTH_WAIT).map_err(|e| format!("{u}: {e}"))?;
        info!("update: {u} healthy on {}", p.to);
    }
    Ok(())
}

fn rollback(p: &Pending, restarted: &[String]) {
    if let Some((pid, args)) = &p.exec {
        // Not under systemd: the failed process stopped, the old binary started as it was.
        unsafe {
            libc::kill(*pid as i32, libc::SIGTERM);
        }
        for _ in 0..50 {
            if !Path::new("/proc").join(pid.to_string()).exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        unsafe {
            libc::kill(*pid as i32, libc::SIGKILL);
        }
        use std::os::unix::process::CommandExt;
        let prog = if p.install.layout == Layout::Versioned { &p.install.previous } else { &p.install.path };
        match std::process::Command::new(prog).args(args.iter().skip(1)).process_group(0).stdin(std::process::Stdio::null()).spawn() {
            Ok(c) => {
                let pid = c.id();
                match healthy(&|| pid, &p.from, HEALTH_WAIT) {
                    Ok(()) => info!("update: back on {}, healthy (pid {pid})", p.from),
                    Err(e) => error!("update: back on {}, but not healthy: {e}", p.from),
                }
            }
            Err(e) => error!("update: cannot start {} again: {e}", prog.display()),
        }
        return;
    }
    // The services restarted on the new version, and any other not on the old one (restarted
    // by systemd meanwhile, on the new binary); the others never left the old one.
    for u in p.units.iter().filter(|u| restarted.contains(u) || health_of(main_pid(u)).map_or(true, |h| h.version != p.from)) {
        if let Err(e) = restart(u) {
            error!("update: {u}: {e}");
            continue;
        }
        match healthy(&|| main_pid(u), &p.from, HEALTH_WAIT) {
            Ok(()) => info!("update: {u} back on {}, healthy", p.from),
            Err(e) => error!("update: {u} back on {}, but not healthy: {e}", p.from),
        }
    }
}

// ---- The command ----

/// `kib update --check|--now`.
pub fn cli(args: &[String]) -> i32 {
    let all = running();
    // The settings of the kib running here (its configuration file's), those given winning.
    let mut with: Vec<String> = args.to_vec();
    if let Some(h) = all.first() {
        with.extend(h.flags.iter().skip(1).cloned());
    }
    let s = match Settings::from_args(&with) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("kib update: {e}");
            return 2;
        }
    };
    let now = args.iter().any(|a| a == "--now");
    if !now && !args.iter().any(|a| a == "--check") {
        eprintln!("usage: kib update --check|--now [--config FILE] [--update-channel C] [--update-url URL] [--update-token-file F] [--dir DIR]");
        return 2;
    }
    let st = State::load(&s.state);
    println!("auto-update: {}{}", if s.auto { "on" } else { "off" }, if public_key().is_none() { " (but no release key compiled in: never runs)" } else { "" });
    if let Some(m) = st.minute {
        println!("daily at {:02}:{:02} UTC", m / 60, m % 60);
    }
    println!("channel: {:?}; releases: {}", s.channel, s.url);
    for (v, why) in &st.skipped {
        println!("skipped: {v} ({why})");
    }
    if all.is_empty() {
        println!("no kib server or node runs here");
    }
    for h in &all {
        println!("pid {} {} {} {} from {}: {}{}", h.pid, h.role, h.version, h.unit.as_deref().unwrap_or("(not under systemd)"),
            program_of(h).map(|p| p.display().to_string()).unwrap_or_else(|e| e),
            if h.ok { "healthy".to_string() } else { format!("not healthy: {}", h.why) }, if h.group_ok { "" } else { "; Raft group not whole" });
    }
    if !now {
        let current = all.iter().filter_map(|h| Version::parse(&h.version)).min().unwrap_or(Version::parse(env!("CARGO_PKG_VERSION")).unwrap_or(Version(0, 0, 0)));
        return match plan(&s, current) {
            Ok(Plan { to: Some(r), .. }) => {
                println!("would update {current} -> {}", r.version);
                0
            }
            Ok(p) => {
                println!("{current}: {}", p.why_not.unwrap_or_default());
                0
            }
            Err(e) => {
                eprintln!("kib update: {e}");
                1
            }
        };
    }
    match run(&s, true) {
        Ok(m) => {
            println!("{m}");
            0
        }
        Err(e) => {
            eprintln!("kib update: {e}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The compiled-in key is the release key: a text signed with its private key (kept out of
    /// the repository) verifies, and the same text changed does not.
    #[test]
    fn the_release_key_verifies_what_its_private_key_signed() {
        let text = b"kib release key: this text is signed by the key kept in Secret Manager\n";
        let sig = b"uL8t+dNIgwkyAcHSBJXjFKNyvPk7b5eJeWIEVbYirCdfeWNs83KaycTD3Gamk4lDzpAYFb3UvMcuwRHyv6CdCQ==\n";
        let key = crate::util::unb64(RELEASE_KEY).unwrap();
        assert_eq!(key.len(), 32);
        verify_signature(&key, text, sig).unwrap();
        assert!(verify_signature(&key, b"another text", sig).is_err());
    }
    use serde_json::json;

    /// A TEST key only (its seed is public, here): never the release key.
    const TEST_SEED: [u8; 32] = [7u8; 32];

    fn test_key() -> (ring::signature::Ed25519KeyPair, Vec<u8>) {
        use ring::signature::KeyPair;
        let kp = ring::signature::Ed25519KeyPair::from_seed_unchecked(&TEST_SEED).unwrap();
        let public = kp.public_key().as_ref().to_vec();
        (kp, public)
    }

    fn v(s: &str) -> Version {
        Version::parse(s).unwrap()
    }

    #[test]
    fn versions() {
        assert_eq!(Version::parse("v0.5.38"), Some(Version(0, 5, 38)));
        assert_eq!(Version::parse("1.2.3"), Some(Version(1, 2, 3)));
        for bad in ["1.2", "1.2.3.4", "1.2.3-rc1", "x", "", "v1..3"] {
            assert_eq!(Version::parse(bad), None, "{bad}");
        }
        assert!(v("0.5.10") > v("0.5.9"));
        assert!(v("0.10.0") > v("0.9.99"));
        assert!(v("1.0.0") > v("0.99.99"));
    }

    #[test]
    fn channels() {
        let all = [v("0.5.37"), v("0.5.39"), v("0.5.40"), v("0.6.0"), v("0.7.2"), v("1.0.0"), v("1.2.0")];
        let cur = v("0.5.38");
        assert_eq!(pick(cur, &all, Channel::Patch, &[]), Some(v("0.5.40")));
        assert_eq!(pick(cur, &all, Channel::Minor, &[]), Some(v("0.7.2")));
        assert_eq!(pick(cur, &all, Channel::Latest, &[]), Some(v("1.2.0")));
        // Never back, never the same.
        assert_eq!(pick(v("0.7.2"), &[v("0.7.2"), v("0.5.40")], Channel::Latest, &[]), None);
        // A major version is not taken by minor.
        assert_eq!(pick(v("0.7.2"), &all, Channel::Minor, &[]), None);
        assert_eq!(Channel::parse("minor"), Some(Channel::Minor));
        assert_eq!(Channel::parse("major"), None);
    }

    #[test]
    fn skip_list() {
        let all = [v("0.9.1"), v("0.9.2")];
        assert_eq!(pick(v("0.9.0"), &all, Channel::Minor, &[v("0.9.2")]), Some(v("0.9.1")));
        assert_eq!(pick(v("0.9.1"), &all, Channel::Minor, &[v("0.9.2")]), None);
        let dir = std::env::temp_dir().join(format!("kib-update-skip-{}", std::process::id()));
        let mut st = State::default();
        st.skipped.insert("0.9.2".into(), "unhealthy".into());
        st.save(&dir).unwrap();
        let back = State::load(&dir);
        assert_eq!(back.skipped(), vec![v("0.9.2")]);
        assert_eq!(back, st);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn schedule() {
        let mut st = State::default();
        let m = st.minute();
        assert!(m < 1440);
        assert_eq!(st.minute(), m, "drawn once, then kept");
        // Drawn per installation: 20 draws are not all the same.
        let draws: std::collections::BTreeSet<u32> = (0..20).map(|_| State::default().minute()).collect();
        assert!(draws.len() > 1);
        let day = 20_000 * 86400;
        assert_eq!(until_next(day, 60), 3600);
        assert_eq!(until_next(day + 3600, 60), 86400, "at the minute itself: tomorrow");
        assert_eq!(until_next(day + 3601, 60), 86399);
        assert_eq!(until_next(day + 7200, 0), 86400 - 7200);
    }

    #[test]
    fn signatures() {
        let (kp, public) = test_key();
        let archive = b"not really a tarball".to_vec();
        use sha2::Digest;
        let name = "kib-0.9.1-linux-amd64.tar.gz";
        let sums = format!("{}  {name}\n{}  other\n", crate::util::hex(&sha2::Sha256::digest(&archive)), "0".repeat(64));
        let sig = crate::util::b64(kp.sign(sums.as_bytes()).as_ref());
        assert_eq!(verify(&public, sums.as_bytes(), sig.as_bytes(), name, &archive), Ok(()));
        // A tampered archive.
        let mut bad = archive.clone();
        bad[0] ^= 1;
        assert!(verify(&public, sums.as_bytes(), sig.as_bytes(), name, &bad).unwrap_err().contains("SHA-256"));
        // SHA256SUMS changed after signing.
        let forged = sums.replace(&sums[..4], "ffff");
        assert!(verify(&public, forged.as_bytes(), sig.as_bytes(), name, &archive).unwrap_err().contains("bad signature"));
        // Another key's signature.
        let other = ring::signature::Ed25519KeyPair::from_seed_unchecked(&[9u8; 32]).unwrap();
        let sig2 = crate::util::b64(other.sign(sums.as_bytes()).as_ref());
        assert!(verify(&public, sums.as_bytes(), sig2.as_bytes(), name, &archive).is_err());
        // Not a signature at all, or a name not listed.
        assert!(verify(&public, sums.as_bytes(), b"", name, &archive).is_err());
        assert!(verify(&public, sums.as_bytes(), sig.as_bytes(), "kib-0.9.1-linux-arm64.tar.gz", &archive).unwrap_err().contains("does not list"));
        assert_eq!(listed_sum(b"ABCD  x\n", "x"), None, "not a SHA-256");
        assert_eq!(listed_sum(format!("{}  *x\n", "a".repeat(64)).as_bytes(), "x"), Some("a".repeat(64)));
    }

    /// What hack/sign-release.sh makes (OpenSSL), with a TEST key made by its keygen: the
    /// formats of the public key and of SHA256SUMS.sig are the ones kib reads.
    #[test]
    fn openssl_signature() {
        let public = crate::util::unb64("hkfrkYikoj0WI/UxRXjxLG39d+ZFZD/J2TVezMNnlGg=").unwrap();
        let sig = b"2bTd26pJ9jBb6kqDJTGvlZEBiueWP7jlcEZI63NxBDr3O82Upco8z+7JaoR8U07VSgKjht4w5DAmVOmEsbGUCQ==\n";
        assert_eq!(verify_signature(&public, b"hello\n", sig), Ok(()));
        assert!(verify_signature(&public, b"hello!\n", sig).is_err());
    }

    #[test]
    fn releases_list() {
        let body = json!([
            {"tag_name": "v0.9.2", "draft": false, "prerelease": true, "assets": []},
            {"tag_name": "v0.9.1", "draft": false, "prerelease": false, "assets": [{"name": "SHA256SUMS", "url": "https://api/1", "browser_download_url": "https://dl/1"}]},
            {"tag_name": "v0.9.0", "draft": true, "assets": []},
            {"tag_name": "nightly", "assets": []},
        ]).to_string();
        let r = parse_releases(body.as_bytes()).unwrap();
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].version, v("0.9.1"));
        assert_eq!(r[0].assets, vec![("SHA256SUMS".to_string(), "https://api/1".to_string())]);
    }

    #[test]
    fn settings() {
        let a = |s: &str| s.split_whitespace().map(String::from).collect::<Vec<_>>();
        let s = Settings::from_args(&a("node --dir /x")).unwrap();
        assert!(s.auto || std::env::var("KIB_AUTO_UPDATE").is_ok());
        assert_eq!(s.channel, Channel::Minor);
        assert_eq!(s.url, DEFAULT_URL);
        assert_eq!(s.state, PathBuf::from("/x/update"));
        assert!(!Settings::from_args(&a("node --auto-update off")).unwrap().auto);
        assert!(!Settings::from_args(&a("node --auto-update false")).unwrap().auto);
        assert_eq!(Settings::from_args(&a("node --update-channel patch")).unwrap().channel, Channel::Patch);
        assert!(Settings::from_args(&a("node --update-channel major")).is_err());
    }

    #[test]
    fn layouts() {
        assert_eq!(exec_path("{ path=/usr/local/bin/kib-0.5.38 ; argv[]=/usr/local/bin/kib-0.5.38 node --config /etc/kib/node.toon ; ignore_errors=no }").as_deref(),
            Some("/usr/local/bin/kib-0.5.38"));
        assert_eq!(exec_path(""), None);
        assert_eq!(layout_of(Path::new("/nonexistent/kib-0.5.38")), Layout::Versioned);
        assert_eq!(layout_of(Path::new("/nonexistent/kib")), Layout::Replace);
        assert_eq!(layout_of(Path::new("/nonexistent/kib-dev")), Layout::Replace);
        let unit = "[Service]\nExecStart=/usr/local/bin/kib-0.5.38 node --config /etc/kib/node.toon\nExecStartPre=-/usr/local/bin/kib-0.5.38.sh\n";
        assert_eq!(replace_program(unit, "/usr/local/bin/kib-0.5.38", "/usr/local/bin/kib-0.5.39").unwrap(),
            "[Service]\nExecStart=/usr/local/bin/kib-0.5.39 node --config /etc/kib/node.toon\nExecStartPre=-/usr/local/bin/kib-0.5.38.sh\n");
        assert_eq!(replace_program(unit, "/usr/bin/kib", "/x"), None);
        assert_eq!(unit_of_cgroup("0::/system.slice/kib-node.service\n").as_deref(), Some("kib-node.service"));
        assert_eq!(unit_of_cgroup("0::/user.slice/user-1000.slice/session-2.scope\n"), None);
    }
}
