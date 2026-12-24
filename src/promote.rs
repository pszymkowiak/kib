//! `kib promote`: a control plane of one server grown to several that share the state
//! (docs/ha.md), on machines install.sh or the packages set up (systemd, /etc/kib). The same
//! command each time, without settings: on the server there is, then on each node that is to
//! run one too.
//!
//! On the server: its configuration gets the settings of a set of one (`raft-id`,
//! `raft-peers`, the CA and its key) and it is started again; its objects become the first
//! snapshot of the replicated log (replica.rs). On a node: the control plane is asked to take a
//! new member (POST /raft/v1/members, with the token the node has), which answers with the keys
//! its servers share; the node makes itself a certificate, a configuration and the kib-server
//! service, and waits to be a voter. The pods of both go on: their agent, kib-node, is not
//! touched.
use crate::{client, cluster, pki, toon, update, util};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const USAGE: &str = "usage: sudo kib promote [--address IP] [--token-file FILE]

Makes this machine one of the servers of a control plane that share its state: first on
the server there is, then on a node, and on another (three survive the loss of one).
Pods keep running. For machines set up by install.sh or the packages (docs/ha.md).
  --address IP       where the other servers reach this one (default: found)
  --token-file FILE  on a node that does not hold the administrator's token: a copy of
                     /etc/kib/token of a server, or - to read it from the standard input.
                     The servers share it: it is kept in /etc/kib/token here too";

const TEMPLATE: &str = include_str!("../packaging/kib.toon");
const UNIT: &str = include_str!("../packaging/systemd/kib-server.service");
const UNITS: &str = "/etc/systemd/system";

fn say(m: &str) {
    println!("{m}");
}

pub fn main(args: &[String]) -> Result<(), String> {
    let (mut address, mut given) = (None, None);
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--address" => address = Some(it.next().ok_or("--address IP")?.clone()),
            "--token-file" => given = Some(it.next().ok_or("--token-file FILE")?.clone()),
            "-h" | "--help" => {
                say(USAGE);
                return Ok(());
            }
            other => return Err(format!("promote: {other}?\n{USAGE}")),
        }
    }
    if unsafe { libc::geteuid() } != 0 {
        return Err("run it as root: sudo kib promote".into());
    }
    if !Path::new("/run/systemd/system").exists() {
        return Err("systemd does not run here: start the servers with --raft-id and --raft-peers by hand (docs/ha.md)".into());
    }
    let etc = Path::new("/etc/kib");
    let runs = |unit: &str| update::systemctl(&["is-active", unit]).is_ok() || update::systemctl(&["is-enabled", unit]).is_ok();
    if runs("kib-server") {
        server(etc, address)
    } else if etc.join("node.toon").exists() {
        node(etc, address, given)
    } else {
        Err("kib is not set up here. Make this machine a node first (install.sh with KIB_ROLE=node: the first server's install printed the command), then: sudo kib promote".into())
    }
}

/// A configuration file read: its text and its settings.
fn config(file: &Path) -> Result<(String, Value), String> {
    let text = std::fs::read_to_string(file).map_err(|e| format!("{}: {e}", file.display()))?;
    let v = toon::parse(&text).map_err(|e| format!("{}: {e}", file.display()))?;
    Ok((text, v))
}

fn setting<'a>(cfg: &'a Value, k: &str) -> Option<&'a str> {
    cfg[k].as_str().filter(|s| !s.is_empty())
}

fn read(file: &Path) -> Result<String, String> {
    std::fs::read_to_string(file).map_err(|e| format!("{}: {e}", file.display()))
}

fn write(file: &Path, data: &[u8], mode: u32) -> Result<(), String> {
    update::write_atomic(file, data, mode).map_err(|e| format!("{}: {e}", file.display()))
}

/// The configuration with these settings: each in place of its line, commented out or not,
/// else after `dir:` (or first).
fn with_settings(text: &str, settings: &[(&str, String)]) -> String {
    let mut lines: Vec<String> = text.lines().map(String::from).collect();
    let is = |l: &str, k: &str| l.strip_prefix(k).is_some_and(|r| r.starts_with(':'));
    let mut more = Vec::new();
    for (k, v) in settings {
        let set = format!("{k}: {v}");
        let at = lines.iter().position(|l| is(l, k)).or_else(|| lines.iter().position(|l| l.strip_prefix('#').is_some_and(|c| is(c.trim_start(), k))));
        match at {
            Some(i) => lines[i] = set,
            None => more.push(set),
        }
    }
    let at = lines.iter().position(|l| is(l, "dir")).map_or(0, |i| i + 1);
    lines.splice(at..at, more);
    lines.join("\n") + "\n"
}

fn api_at(servers: &str, token: &str, ca: &Path) -> Result<client::Api, String> {
    let base = client::set_servers(servers).map_err(|e| e.to_string())?;
    let tls = client::tls_config(Some(&ca.to_string_lossy())).map_err(|e| format!("{}: {e}", ca.display()))?;
    Ok(client::Api { base, token: Some(token.trim().to_string()), tls: Some(tls) })
}

fn at_port(host: &str, port: u16) -> String {
    if host.contains(':') { format!("[{host}]:{port}") } else { format!("{host}:{port}") }
}

/// What the unit last said, for a server that does not come up.
fn last_words() -> String {
    let out = std::process::Command::new("journalctl").args(["-u", "kib-server", "-n", "8", "--no-pager", "-o", "cat"]).output();
    out.map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string()).unwrap_or_default()
}

/// Waits for `done` to say so; an error once the time is up, or while kib-server cannot stay up.
fn wait(limit: Duration, mut done: impl FnMut() -> bool) -> Result<(), String> {
    let began = Instant::now();
    let restarts = || update::systemctl(&["show", "-p", "NRestarts", "--value", "kib-server"]).ok().and_then(|n| n.parse::<u64>().ok()).unwrap_or(0);
    let first = restarts();
    while !done() {
        if restarts() >= first + 3 || began.elapsed() > limit {
            return Err(format!("the server does not come up ({} s). It says:\n{}", began.elapsed().as_secs(), last_words()));
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    Ok(())
}

/// How many servers there are, and what to do next.
fn sum_up(status: &Value) {
    let n = crate::replica::voters(status).len();
    match n {
        0 | 1 => say("\nOne server shares its state so far. On two of the nodes, one after the other:\n\n  sudo kib promote\n"),
        2 => say("\n2 servers share the state: the loss of either still stops writes. On a third machine:\n\n  sudo kib promote\n"),
        n => say(&format!("\n{n} servers share the state: writes go on after the loss of {}.\nkubectl get --raw /raft/v1/status shows them.", (n - 1) / 2)),
    }
}

/// The server there is becomes the first of a set of one; if it is one already, says where it is.
fn server(etc: &Path, address: Option<String>) -> Result<(), String> {
    let file = etc.join("kib.toon");
    let (text, cfg) = config(&file)?;
    let listen = setting(&cfg, "listen").unwrap_or("127.0.0.1:8080").to_string();
    let (host, port) = listen.rsplit_once(':').and_then(|(h, p)| Some((h, p.parse::<u16>().ok()?))).ok_or(format!("listen: {listen}: no port"))?;
    let local = host.starts_with("127.") || host == "localhost" || host == "[::1]";
    let (Some(_), Some(token), false) = (setting(&cfg, "tls-cert"), setting(&cfg, "token-file"), local) else {
        return Err(format!("this server listens on {listen} without TLS and a token, so no other machine reaches it. Open it first: install.sh again with KIB_TLS=self-signed KIB_RECONFIGURE=1"));
    };
    let token = read(Path::new(token))?;
    let or = |k: &str, d: &str| setting(&cfg, k).map(PathBuf::from).unwrap_or_else(|| etc.join(d));
    let (ca, ca_key) = (or("cluster-signing-cert-file", "ca.pem"), or("cluster-signing-key-file", "ca-key.pem"));
    if let Some(peers) = setting(&cfg, "raft-peers") {
        let api = api_at(&format!("https://127.0.0.1:{port}"), &token, &ca)?;
        let st = api.conn().json("GET", "/raft/v1/status", None).map_err(|e| format!("this server is one of several already ({peers}), and does not answer: {e}\n{}", last_words()))?;
        let me = &st["members"][st["id"].to_string()];
        say(&format!("This server is member {} already{}.", st["id"], if me["voter"] == true { "" } else { ", not a voter yet (it catches up)" }));
        if st["leader"].is_null() {
            say("No server leads: too few of them answer each other, or this one was taken out of the control plane\n(then stop it: sudo systemctl disable --now kib-server).");
            return Ok(());
        }
        sum_up(&st);
        return Ok(());
    }
    for f in [&ca, &ca_key] {
        if !f.exists() {
            return Err(format!("{}: missing. The servers of a control plane sign their certificates with one CA: set cluster-signing-cert-file and cluster-signing-key-file in {}", f.display(), file.display()));
        }
    }
    let address = address.or_else(|| setting(&cfg, "advertise-address").map(String::from))
        .or_else(|| (!matches!(host, "0.0.0.0" | "[::]" | "")).then(|| host.trim_matches(['[', ']']).to_string()))
        .unwrap_or_else(|| util::local_address("1.1.1.1", 53));
    // The others reach it there, and check its certificate: tried before anything is changed.
    let at = at_port(&address, port);
    let url = format!("https://{at}");
    api_at(&url, &token, &ca)?.conn().json("GET", "/raft/v1/status", None).map_err(|e| format!("the other servers would not reach this one at {url}: {e}\n\
        Another address: --address IP. A certificate that names this one: install.sh again with KIB_TLS=self-signed KIB_SANS={address}"))?;
    say(&format!("This server, at {address}, starts again as the first of several, with all it has. Pods keep running."));
    let mut set = vec![("raft-id", "1".to_string()), ("raft-peers", format!("\"1={at}\""))];
    for (k, f) in [("ca-file", &ca), ("cluster-signing-cert-file", &ca), ("cluster-signing-key-file", &ca_key)] {
        if setting(&cfg, k).is_none() {
            set.push((k, f.display().to_string()));
        }
    }
    write(&etc.join("kib.toon.bak"), text.as_bytes(), 0o644)?;
    write(&file, with_settings(&text, &set).as_bytes(), 0o644)?;
    update::systemctl(&["restart", "kib-server"])?;
    let api = api_at(&url, &token, &ca)?;
    let mut st = Value::Null;
    let up = wait(Duration::from_secs(120), || {
        st = api.conn().json("GET", "/raft/v1/status", None).unwrap_or_default();
        st["role"] == "Leader"
    });
    if let Err(e) = up {
        // As it was: a set of one may also run without Raft.
        write(&file, text.as_bytes(), 0o644)?;
        let _ = update::systemctl(&["restart", "kib-server"]);
        return Err(format!("{e}\n{} put back as it was, and the server started with it", file.display()));
    }
    sum_up(&st);
    Ok(())
}

/// The administrator's token a node joins the servers with, and the file it is kept in on this
/// machine: the one given (`--token-file`), else the node's own. A node does not always have it:
/// it may be let in by something that makes it a node and no more.
fn admin_token(etc: &Path, cfg: &Value, given: Option<&str>, input: &mut dyn std::io::Read) -> Result<(String, PathBuf), String> {
    let own = setting(cfg, "token-file").map(PathBuf::from);
    let token = match (given, &own) {
        (Some("-"), _) => {
            let mut t = String::new();
            input.read_to_string(&mut t).map_err(|e| format!("the token on the standard input: {e}"))?;
            t
        }
        (Some(f), _) => read(Path::new(f))?,
        (None, Some(f)) => read(f)?,
        (None, None) => return Err("this node does not hold the administrator's token, which the servers of a control plane share. Copy /etc/kib/token of a server here, then:\n\n  \
            sudo kib promote --token-file FILE\n\nor send it from there without a file: sudo cat /etc/kib/token | ssh THIS-MACHINE sudo kib promote --token-file -".into()),
    };
    let token = token.trim().to_string();
    if token.is_empty() {
        return Err("the administrator's token given is empty".into());
    }
    Ok((token, own.unwrap_or_else(|| etc.join("token"))))
}

/// Whether a server's state directory holds objects already.
fn has_state(dir: &Path) -> bool {
    std::fs::read_dir(dir.join("state")).into_iter().flatten().flatten()
        .any(|e| e.file_name().to_string_lossy().strip_prefix("snap.").and_then(|n| n.parse::<u64>().ok()).is_some_and(|n| n > 0))
}

/// The configuration of the server a node gets: the packages', with what the control plane
/// answered, and the node's choices that are the machine's (updates, usage statistics).
fn server_config(etc: &Path, dir: &str, ca: &str, token_file: &str, port: u16, joined: &Value, node: &Value) -> String {
    let p = |f: &str| etc.join(f).display().to_string();
    let t = |k: &str| joined[k].as_str().unwrap_or("").to_string();
    let mut set = vec![("listen", format!("0.0.0.0:{port}")), ("dir", dir.to_string()), ("tls-cert", p("server.pem")), ("tls-key", p("server-key.pem")),
        ("token-file", token_file.to_string()), ("root-ca-file", ca.to_string()), ("ca-file", ca.to_string()), ("cluster-signing-cert-file", ca.to_string()),
        ("cluster-signing-key-file", p("ca-key.pem")), ("pod-network", format!("\"{}\"", t("podNetwork"))), ("service-network", format!("\"{}\"", t("serviceNetwork"))),
        ("raft-id", joined["id"].to_string()), ("raft-peers", format!("\"{}\"", t("peers"))), ("raft-join", "true".into())];
    // Those the control plane has and its default is not.
    for (k, from) in [("claims-dir", "claimsDir"), ("cluster-domain", "clusterDomain"), ("service-account-issuer", "serviceAccountIssuer")] {
        if let Some(v) = joined[from].as_str().filter(|v| !v.is_empty() && *v != util::DOMAIN) {
            set.push((k, format!("\"{v}\"")));
        }
    }
    for k in ["telemetry", "auto-update", "update-channel", "update-url", "update-token-file"] {
        match &node[k] {
            Value::Null => {}
            Value::String(s) => set.push((k, format!("\"{s}\""))),
            v => set.push((k, v.to_string())),
        }
    }
    with_settings(TEMPLATE, &set)
}

/// A node gets a server beside its agent, which joins the control plane the node is in.
fn node(etc: &Path, address: Option<String>, given: Option<String>) -> Result<(), String> {
    let file = etc.join("node.toon");
    let (_, cfg) = config(&file)?;
    let servers = setting(&cfg, "server").ok_or(format!("{}: no server", file.display()))?;
    let (Some(ca_file), true) = (setting(&cfg, "ca-file"), servers.starts_with("https://")) else {
        return Err(format!("{}: server ({servers}) and ca-file must name a control plane reached with TLS", file.display()));
    };
    let (token, token_file) = admin_token(etc, &cfg, given.as_deref(), &mut std::io::stdin())?;
    let ca = read(Path::new(ca_file))?;
    let dir = PathBuf::from(setting(&cfg, "dir").unwrap_or("/var/lib/kib"));
    if has_state(&dir) {
        return Err(format!("{}/state holds the objects of another control plane, which joining this one would replace: move it away first", dir.display()));
    }
    // The servers it knows by now too: the one of its configuration may be gone.
    let kept = std::fs::read_to_string(dir.join("servers")).unwrap_or_default();
    let api = api_at(servers, &token, Path::new(ca_file))?;
    client::learn_servers(&api.base, &kept.lines().map(String::from).collect::<Vec<_>>());
    let mut c = api.conn();
    let st = c.json("GET", "/raft/v1/status", None).map_err(|e| format!("{servers}: {e}"))?;
    if !st["members"].is_object() {
        return Err(format!("the control plane ({servers}) is a single server that no other can join yet. On that machine first:\n\n  sudo kib promote\n\nthen here again"));
    }
    let port = crate::replica::voters(&st).first().and_then(|a| a.rsplit(':').next()?.parse().ok()).unwrap_or(api.base.port);
    if std::net::TcpStream::connect_timeout(&std::net::SocketAddr::from(([127, 0, 0, 1], port)), Duration::from_secs(1)).is_ok() {
        return Err(format!("something listens on port {port} of this machine already: a server of the control plane needs it"));
    }
    let address = address.or_else(|| setting(&cfg, "address").map(String::from)).unwrap_or_else(|| util::local_address(&api.base.host, api.base.port));
    say(&format!("This machine, at {address}, joins the control plane of {servers}. Pods keep running."));
    let joined = c.json("POST", "/raft/v1/members", Some(&json!({"addr": at_port(&address, port)}))).map_err(|e| e.message)?;
    let id = joined["id"].to_string();
    let text = |k: &str| joined[k].as_str().ok_or(format!("the control plane's answer has no {k}"));
    let ca_key = text("caKey")?;
    // Files that differ in line breaks only are the same certificate.
    let bare = |s: &str| s.split_whitespace().collect::<String>();
    if bare(text("ca")?) != bare(&ca) {
        return Err(format!("{ca_file} is not the CA the control plane signs with: its servers would not know each other"));
    }
    // The token let this machine in: it is the right one.
    write(&token_file, format!("{token}\n").as_bytes(), 0o600)?;
    write(&etc.join("ca-key.pem"), ca_key.as_bytes(), 0o600)?;
    write(&dir.join("sa.key"), &util::unb64(text("serviceAccountKey")?).ok_or("the service account key is not base64")?, 0o600)?;
    let (cert, key) = certificate(&ca, ca_key, &address, text("serviceNetwork")?, joined["clusterDomain"].as_str().unwrap_or(util::DOMAIN))?;
    write(&etc.join("server.pem"), cert.as_bytes(), 0o644)?;
    write(&etc.join("server-key.pem"), key.as_bytes(), 0o600)?;
    let file = etc.join("kib.toon");
    if file.exists() {
        std::fs::copy(&file, etc.join("kib.toon.bak")).map_err(|e| format!("{}: {e}", file.display()))?;
    }
    write(&file, server_config(etc, &dir.to_string_lossy(), ca_file, &token_file.to_string_lossy(), port, &joined, &cfg).as_bytes(), 0o644)?;
    if update::systemctl(&["cat", "kib-server"]).is_err() {
        // The program kib-node's unit runs, wherever it was installed.
        let show = update::systemctl(&["show", "-p", "ExecStart", "--value", "kib-node"]).unwrap_or_default();
        let bin = update::exec_path(&show).or_else(|| std::env::current_exe().ok().map(|p| p.display().to_string())).ok_or("where kib is installed is not known")?;
        write(&Path::new(UNITS).join("kib-server.service"), UNIT.replace("/usr/bin/kib", &bin).as_bytes(), 0o644)?;
        update::systemctl(&["daemon-reload"])?;
    }
    let mut kc = json!({});
    cluster::merge_kubeconfig(&mut kc, "kib", &format!("https://127.0.0.1:{port}"), &ca, &token, true);
    write(&etc.join("admin.kubeconfig"), crate::yaml::emit(&kc).as_bytes(), 0o600)?;
    update::systemctl(&["enable", "--now", "kib-server"])?;
    say(&format!("Member {id} is started; it gets the state of the others, then votes."));
    let mut st = Value::Null;
    wait(Duration::from_secs(600), || {
        st = c.json("GET", "/raft/v1/status", None).unwrap_or_default();
        st["members"][&id]["voter"] == true
    }).map_err(|e| format!("{e}\nIt is looked for again by: sudo kib promote (port {port} must be open between the servers)"))?;
    sum_up(&st);
    Ok(())
}

/// A server certificate for this machine's addresses and names, and the `kubernetes` Service's
/// (`domain`: the cluster's).
fn certificate(ca: &str, ca_key: &str, address: &str, services: &str, domain: &str) -> Result<(String, String), String> {
    let out = |args: &[&str]| std::process::Command::new("hostname").args(args).output().ok().filter(|o| o.status.success()).map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string()).unwrap_or_default();
    let mut ips: Vec<std::net::IpAddr> = vec![[127, 0, 0, 1].into()];
    for a in [address, &format!("{services}.0.1")].into_iter().chain(out(&["-I"]).split_whitespace()) {
        if let Some(ip) = a.parse().ok().filter(|ip| !ips.contains(ip)) {
            ips.push(ip);
        }
    }
    let mut names = util::api_names(domain);
    for n in [std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap_or_default().trim().to_string(), out(&["-f"]), address.to_string()] {
        if !n.is_empty() && n.parse::<std::net::IpAddr>().is_err() && !names.contains(&n) {
            names.push(n);
        }
    }
    pki::issue_server(ca, ca_key, "kib-server", &ips, &names, 10 * 365 * 86400)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_take_the_place_of_their_line() {
        let set = |k: &'static str, v: &str| (k, v.to_string());
        // As install.sh leaves it: comments, a nested block at the end.
        let text = "# kib\nlisten: 0.0.0.0:6443\ndir: /var/lib/kib\nroot-ca-file: /etc/kib/ca.pem\n# telemetry: off\nlog:\n  level: info\n  dir: x\n";
        let new = with_settings(text, &[set("raft-id", "1"), set("raft-peers", "\"1=10.0.0.1:6443\""), set("telemetry", "off"), set("listen", "0.0.0.0:7443")]);
        assert_eq!(new, "# kib\nlisten: 0.0.0.0:7443\ndir: /var/lib/kib\nraft-id: 1\nraft-peers: \"1=10.0.0.1:6443\"\nroot-ca-file: /etc/kib/ca.pem\ntelemetry: off\nlog:\n  level: info\n  dir: x\n");
        // Again: nothing twice.
        assert_eq!(with_settings(&new, &[set("raft-id", "1")]), new);
        assert_eq!(with_settings("listen: a\n", &[set("raft-id", "1")]), "raft-id: 1\nlisten: a\n");
    }

    #[test]
    fn a_nodes_server_has_the_control_planes_settings_and_the_machines_choices() {
        let joined = json!({"id": 3, "peers": "1=10.0.0.1:6443,2=10.0.0.2:6443,3=10.0.0.3:6443", "podNetwork": "10.90", "serviceNetwork": "10.96", "claimsDir": "/data/claims",
            "clusterDomain": "k8s.corp", "serviceAccountIssuer": "https://a.example,https://b.example"});
        let node = toon::parse("server: https://10.0.0.1:6443\ntelemetry: off\nauto-update: false\nupdate-channel: patch\n").unwrap();
        let text = server_config(Path::new("/etc/kib"), "/var/lib/kib", "/etc/kib/ca.pem", "/etc/kib/token", 6443, &joined, &node);
        let v = toon::parse(&text).unwrap_or_else(|e| panic!("{e}\n{text}"));
        let want = [("listen", "0.0.0.0:6443"), ("dir", "/var/lib/kib"), ("tls-cert", "/etc/kib/server.pem"), ("token-file", "/etc/kib/token"), ("root-ca-file", "/etc/kib/ca.pem"),
            ("cluster-signing-key-file", "/etc/kib/ca-key.pem"), ("raft-peers", "1=10.0.0.1:6443,2=10.0.0.2:6443,3=10.0.0.3:6443"), ("telemetry", "off"), ("update-channel", "patch"),
            ("pod-network", "10.90"), ("service-network", "10.96"), ("claims-dir", "/data/claims"),
            ("cluster-domain", "k8s.corp"), ("service-account-issuer", "https://a.example,https://b.example")];
        for (k, w) in want {
            assert_eq!(v[k], w, "{k} in\n{text}");
        }
        assert_eq!((&v["raft-id"], &v["raft-join"], &v["auto-update"], &v["log"]["level"]), (&json!(3), &json!(true), &json!(false), &json!("info")));
    }

    #[test]
    fn a_certificate_names_this_machine_and_the_service() {
        let (ca, key) = pki::new_ca("kib-ca", 3600).unwrap();
        let (cert, _) = certificate(&ca, &key, "10.1.2.3", "10.96", "k8s.corp").unwrap();
        let der = util::unb64(&cert.lines().filter(|l| !l.starts_with('-')).collect::<String>()).unwrap();
        for ip in [[10u8, 1, 2, 3], [10, 96, 0, 1], [127, 0, 0, 1]] {
            assert!(der.windows(6).any(|w| w[..2] == [0x87, 4] && w[2..] == ip), "{ip:?}");
        }
        for name in ["kubernetes.default.svc", "kubernetes.default.svc.k8s.corp"] {
            assert!(der.windows(name.len() + 2).any(|w| w[..2] == [0x82, name.len() as u8] && &w[2..] == name.as_bytes()), "{name}");
        }
    }

    #[test]
    fn the_token_is_the_one_given_else_the_nodes_own() {
        let d = std::env::temp_dir().join(format!("kib-promote-{}", util::hex(&util::random(6))));
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join("own"), "mine\n").unwrap();
        std::fs::write(d.join("copy"), "copied\n").unwrap();
        let (with, without) = (json!({"token-file": d.join("own").to_str().unwrap()}), json!({"join-key-file": "/etc/kib/join-key"}));
        let copy = d.join("copy").display().to_string();
        let ask = |cfg: &Value, given: Option<&str>, input: &str| admin_token(&d, cfg, given, &mut input.as_bytes());
        assert_eq!(ask(&with, None, "").unwrap(), ("mine".into(), d.join("own")));
        assert_eq!(ask(&with, Some(&copy), "").unwrap(), ("copied".into(), d.join("own")));
        assert_eq!(ask(&without, Some(&copy), "").unwrap(), ("copied".into(), d.join("token")));
        assert_eq!(ask(&without, Some("-"), "piped\n").unwrap(), ("piped".into(), d.join("token")));
        assert!(ask(&without, Some("-"), "\n").unwrap_err().contains("empty"));
        let e = ask(&without, None, "").unwrap_err();
        assert!(e.contains("--token-file FILE") && e.contains("--token-file -"), "{e}");
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn a_state_with_objects_is_seen() {
        let d = std::env::temp_dir().join(format!("kib-promote-{}", util::hex(&util::random(6))));
        assert!(!has_state(&d));
        std::fs::create_dir_all(d.join("state")).unwrap();
        std::fs::write(d.join("state/snap.0"), "").unwrap();
        assert!(!has_state(&d));
        std::fs::write(d.join("state/snap.12"), "").unwrap();
        assert!(has_state(&d));
        std::fs::remove_dir_all(&d).unwrap();
    }
}
