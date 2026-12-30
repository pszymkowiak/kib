//! The store as the state machine of a replicated control plane (ha.rs): what the leader's
//! store writes goes through Raft before it is acknowledged, and every server's store applies
//! what Raft committed. Only the leader runs the controllers and the scheduler; a server that
//! loses the lead after holding it starts over (its memory may hold changes Raft never
//! committed), as a process exit its supervisor restarts.
use crate::store::Store;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// The replicated log, once this server is one of several.
static NODE: OnceLock<Arc<crate::ha::Node>> = OnceLock::new();

pub fn node() -> Option<&'static Arc<crate::ha::Node>> {
    NODE.get()
}

/// The CA of the servers' certificates and this server's peer certificate and key: what a
/// follower reaches the leader with.
static PEER: OnceLock<(Vec<u8>, String, String)> = OnceLock::new();

pub fn peer_tls() -> Option<&'static (Vec<u8>, String, String)> {
    PEER.get()
}

pub fn set_peer_tls(ca: Vec<u8>, cert: String, key: String) {
    let _ = PEER.set((ca, cert, key));
}

/// The addresses of the API servers the leader hears from (itself included), sorted, for the
/// `kubernetes` Service; None when this server is alone or does not lead.
pub fn api_ips() -> Option<Vec<String>> {
    let n = NODE.get().filter(|n| n.is_leader())?;
    let st = n.status();
    let me = st["id"].as_u64();
    let mut ips: Vec<String> = st["members"].as_object()?.iter().filter(|(id, m)| {
        m["voter"] == true && (id.parse::<u64>().ok() == me || m["active"] == true)
    }).filter_map(|(_, m)| {
        let addr = m["addr"].as_str()?;
        std::net::ToSocketAddrs::to_socket_addrs(addr).ok()?.find(|a| a.is_ipv4()).map(|a| a.ip().to_string())
    }).collect();
    ips.sort();
    ips.dedup();
    Some(ips)
}

/// The API servers' port, from this server's own address among the members.
pub fn api_port() -> Option<u16> {
    let n = NODE.get()?;
    let st = n.status();
    let me = st["id"].as_u64()?.to_string();
    st["members"][&me]["addr"].as_str()?.rsplit(':').next()?.parse().ok()
}

/// Whether this server may write its store itself: alone, or the leader.
pub fn writable() -> bool {
    NODE.get().is_none_or(|n| n.is_leader())
}

pub struct StoreSm {
    st: Arc<Store>,
    /// What the leader starts: the controllers, the scheduler, the aggregator.
    on_lead: Box<dyn Fn() + Send + Sync>,
    /// What a leader does that no longer is one: the server starts over (a test's does not).
    on_lost: fn(),
    led: AtomicBool,
    /// The store's writes go through Raft from now on (`start` is done).
    wired: Arc<AtomicBool>,
}

impl crate::ha::StateMachine for StoreSm {
    fn apply(&self, index: u64, payload: &[u8]) {
        // Not waiting for the disk here (the driver's thread; the committer may be waiting on
        // this very entry): the marker follows the lines in the log, and a crash before it is
        // written only means these entries are applied again, which changes nothing.
        let r = self.st.write_async(|g| {
            let r = g.apply_replicated(payload);
            g.mark_applied(index);
            r
        });
        if let Err(e) = r {
            error!("replica: entry {index} cannot be applied: {e}");
        }
    }

    fn applied(&self) -> u64 {
        self.st.lock().raft_applied
    }

    fn snapshot(&self) -> (u64, Vec<u8>) {
        let g = self.st.lock();
        (g.raft_applied, g.snapshot_bytes())
    }

    fn restore(&self, index: u64, data: &[u8]) {
        match self.st.restore(data) {
            Ok(_) => self.st.write_async(|g| g.mark_applied(index)),
            Err(e) => {
                error!("replica: the snapshot at {index} cannot be restored: {e}");
                std::process::exit(75);
            }
        }
    }

    fn unlogged(&self, snap: Option<&[u8]>, first: Option<&[u8]>, last: Option<&[u8]>) -> bool {
        unlogged(self.st.lock().rv, snap, first, last)
    }

    fn role_changed(&self, leader: bool, leader_id: Option<u64>) {
        if leader {
            // A server alone in its set leads at once, maybe before `start` returned: what the
            // controllers write must not miss the log.
            while !self.wired.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
            info!("replica: this server leads; the controllers start");
            if !self.led.swap(true, SeqCst) {
                (self.on_lead)();
            }
        } else if self.led.load(SeqCst) {
            // Its memory may hold writes Raft did not commit: it starts over from what did.
            error!("replica: this server no longer leads (leader {leader_id:?}); it restarts from the committed state");
            (self.on_lost)();
        }
    }
}

/// Whether a store at version `rv` holds changes the Raft log beside it does not: `snap`, the
/// snapshot the log follows (None: the empty one a set of several starts from), `first` and
/// `last`, its first and last batches. Every write goes to the log first, so a store ahead of it
/// was written without Raft; and a log that does not begin at version 1 follows objects it lacks.
fn unlogged(rv: u64, snap: Option<&[u8]>, first: Option<&[u8]>, last: Option<&[u8]>) -> bool {
    let base = snap.and_then(crate::store::snapshot_version).unwrap_or(0);
    let first = first.and_then(crate::store::versions).map(|v| v.0);
    let last = last.and_then(crate::store::versions).map_or(base, |v| v.1.max(base));
    rv > last || (snap.is_none() && first.is_some_and(|f| f > 1))
}

/// A server's first start as one of several, with the state it has: refused where it would make
/// a second history of the objects.
fn admit(st: &Store, cfg: &crate::ha::Config) -> Result<(), String> {
    let (n, rv, applied) = {
        let g = st.lock();
        let n = g.list("").count();
        (n, g.rv, g.raft_applied)
    };
    if rv == 0 {
        return Ok(());
    }
    let base = cfg.dir.parent().unwrap_or(&cfg.dir).display();
    if cfg.join {
        return Err(format!("--raft-join: this server has a state of its own ({n} objects in {base}/state), which the control plane it joins would replace. \
            To join, start with none: move {base}/state away first. To keep these objects instead, start this server alone (docs/ha.md) and let the others join it"));
    }
    if cfg.force_new {
        return Ok(());
    }
    if applied > 0 {
        return Err(format!("the state in {base}/state was that of one of several servers, and {base}/raft-state, its part in their log, is gone: started as a new one, it would \
            go on beside them with another history. If they are gone for good, add --force-new-cluster, once; else move {base}/state away and let this server join them (--raft-join)"));
    }
    if let Some(me) = cfg.peers.iter().find(|p| p.id == cfg.id).filter(|_| cfg.peers.len() > 1) {
        return Err(format!("this server has {n} objects that the others of --raft-peers do not have: started together, they would never get them. Start it first as a set of one, \
            --raft-id {} --raft-peers {}={}, then let the others join it with --raft-join: they get everything (docs/ha.md; `sudo kib promote` on each does both)", me.id, me.id, me.addr));
    }
    Ok(())
}

/// A server started without `--raft-peers`: refused if it is one of several (`dir`, its part in
/// their log), which would go on without it. One that already did is only told.
pub fn check_alone(st: &Store, dir: &std::path::Path) -> Result<(), String> {
    let Some(p) = crate::ha::peek(dir).map_err(|e| format!("{}: {e}", dir.display()))? else { return Ok(()) };
    if p.members.len() < 2 {
        // Its own state is on disk a moment after the log: a power cut may leave it behind.
        let (rv, logged) = (st.lock().rv, p.last.as_ref().and_then(|b| crate::store::versions(b)).map_or(0, |v| v.1));
        if logged > rv {
            return Err(format!("the last writes (versions {} to {logged}) are in {} only: start this server once more with its --raft-id and --raft-peers, which puts them back in its state, \
                and then without. To go on without them, move that directory away", rv + 1, dir.display()));
        }
        return Ok(());
    }
    let ran = unlogged(st.lock().rv, p.snap.as_deref(), p.first.as_ref().map(|b| b.as_slice()), p.last.as_ref().map(|b| b.as_slice()));
    if ran {
        warn!("replica: this server was one of {} sharing the state ({}) and has run alone since: it cannot go back among them with this state", p.members.len(), dir.display());
        return Ok(());
    }
    Err(format!("this server is one of {} sharing the state ({}): started without --raft-peers, it and the others would each go on with a history of their own. \
        Give it its --raft-id and --raft-peers again; if the others are gone for good, start it once with --force-new-cluster as well, and only then without them", p.members.len(), dir.display()))
}

/// The store replicated: the Raft node started with it as its state machine, and the store's
/// committer made to put every batch of the leader's through Raft before it is on disk.
pub fn start(st: Arc<Store>, cfg: crate::ha::Config, on_lead: Box<dyn Fn() + Send + Sync>) -> std::io::Result<()> {
    if crate::ha::is_new(&cfg.dir) {
        admit(&st, &cfg).map_err(std::io::Error::other)?;
    }
    let wired = Arc::new(AtomicBool::new(false));
    let sm = Arc::new(StoreSm { st: st.clone(), on_lead, on_lost: || std::process::exit(75), led: AtomicBool::new(false), wired: wired.clone() });
    let node = crate::ha::Node::start(cfg, sm)?;
    let _ = NODE.set(node.clone());
    replicate(&st, node);
    wired.store(true, SeqCst);
    Ok(())
}

/// Every batch of the store goes through this node's log before it is on disk.
fn replicate(st: &Store, node: Arc<crate::ha::Node>) {
    st.set_replicate(Box::new(move |batch: &[u8]| {
        if !node.is_leader() {
            return Ok(()); // a follower writes what it applied
        }
        // The applied markers are this server's own: what goes to the others is the changes.
        let payload: Vec<u8> = batch.split_inclusive(|b| *b == b'\n').filter(|l| !l.starts_with(b"{\"raft\":")).flatten().copied().collect();
        if payload.is_empty() {
            return Ok(());
        }
        node.propose(payload, Duration::from_secs(10)).map(|_| ()).map_err(|e| e.to_string())
    }));
}

/// Self-repair, the leader's: a voting member unreachable for longer than `after` is replaced
/// by a node of the cluster promoted to the control plane, so the set is back to its size
/// before a second loss can cost the majority. The order keeps a majority at every step: the
/// new member joins as a learner, is promoted once it has caught up, and only then is the
/// lost one removed. A candidate is a Ready node labelled
/// node-role.kubernetes.io/control-plane-candidate that is not a member; it is told to start
/// a server by an annotation on its Node (kib.io/raft-join: its id and the members), which
/// its kib agent acts on (`--control-plane-args`).
pub fn repair(st: Arc<Store>, size: usize, after: Duration) {
    std::thread::Builder::new().name("raft-repair".into()).spawn(move || {
        let mut lost_since: std::collections::HashMap<u64, std::time::Instant> = Default::default();
        loop {
            std::thread::sleep(Duration::from_secs(5));
            let Some(n) = NODE.get().filter(|n| n.is_leader()) else { continue };
            let status = n.status();
            let me = status["id"].as_u64().unwrap_or(0);
            let members = status["members"].as_object().cloned().unwrap_or_default();
            let voters: Vec<u64> = members.iter().filter(|(_, m)| m["voter"] == true).filter_map(|(id, _)| id.parse().ok()).collect();
            let now = std::time::Instant::now();
            for (id, m) in &members {
                let Ok(id) = id.parse::<u64>() else { continue };
                // Not heard from (`active`): a member that died stays Replicate in the
                // leader's progress, so that alone never found it lost.
                if id == me || m["voter"] != true || m["active"] == true {
                    lost_since.remove(&id);
                } else {
                    lost_since.entry(id).or_insert(now);
                }
            }
            // Short of voters (a cluster of one made by --force-new-cluster): grow back to the
            // size, one node at a time, removing none. Else replace a member lost too long.
            let short = voters.len() < size;
            let lost = match lost_since.iter().find(|(_, t)| now.duration_since(**t) > after) {
                _ if short => None,
                Some((&lost, _)) => Some(lost),
                None => continue,
            };
            let names: Vec<String> = members.values().filter_map(|m| m["addr"].as_str()).map(|a| a.rsplit_once(':').map_or(a, |(h, _)| h).to_string()).collect();
            let candidate = {
                let g = st.lock();
                let nodes: Vec<serde_json::Value> = g.list("nodes/").map(|(_, o)| o.value()).collect();
                let renewed = |name: &str| g.value(&crate::obj::key("leases", "kube-node-lease", name)).and_then(|l| l["spec"]["renewTime"].as_str().map(crate::util::epoch));
                nodes.into_iter().find(|v| is_candidate(v, &names, renewed(v["metadata"]["name"].as_str().unwrap_or("")), crate::util::unix()))
            };
            let Some(node) = candidate else {
                match lost {
                    Some(lost) => {
                        warn!("raft repair: member {lost} has been unreachable for {}s and no node is labelled node-role.kubernetes.io/control-plane-candidate to replace it", after.as_secs());
                        lost_since.insert(lost, now); // said again after another delay
                    }
                    None => debug!("raft repair: {} of {size} voters, and no node labelled node-role.kubernetes.io/control-plane-candidate to add", voters.len()),
                }
                continue;
            };
            let name = node["metadata"]["name"].as_str().unwrap_or("").to_string();
            let port = api_port().unwrap_or(6443);
            let id = next_id(&status);
            let peers = peers_with(&status, id, &format!("{name}:{port}"));
            match lost {
                Some(lost) => info!("raft repair: member {lost} unreachable for {}s; node {name} joins as member {id}", after.as_secs()),
                None => info!("raft repair: {} of {size} voters; node {name} joins as member {id}", voters.len()),
            }
            let join = serde_json::json!({"id": id, "peers": peers}).to_string();
            let k = crate::obj::key("nodes", "", &name);
            let _ = st.write(|g| {
                if let Some(mut v) = g.value(&k) {
                    v["metadata"]["annotations"]["kib.io/raft-join"] = serde_json::json!(join);
                    g.put(&k, v);
                }
            });
            let steps = n.add_learner(id, &format!("{name}:{port}"), Duration::from_secs(30))
                .and_then(|_| n.promote(id, Duration::from_secs(600)).inspect_err(|_| {
                    // Never caught up: not left a learner forever (another node is tried next).
                    let _ = n.remove(id, Duration::from_secs(30));
                }))
                .and_then(|i| lost.map_or(Ok(i), |lost| n.remove(lost, Duration::from_secs(30))));
            match (steps, lost) {
                (Ok(_), Some(lost)) => {
                    info!("raft repair: member {id} ({name}) votes, member {lost} removed");
                    lost_since.remove(&lost);
                }
                (Ok(_), None) => info!("raft repair: member {id} ({name}) votes"),
                (Err(e), _) => warn!("raft repair: adding {name} as member {id}{}: {e}; tried again later", lost.map_or(String::new(), |l| format!(" in place of member {l}"))),
            }
        }
    }).expect("raft repair thread");
}

/// The id of a new member: above every id ever known (the address book keeps removed
/// members'), as a member removed (or dropped by --force-new-cluster) may come back with its
/// old state, and must never be taken for the new one.
fn next_id(status: &Value) -> u64 {
    let known = status["known_ids"].as_array().into_iter().flatten().filter_map(|i| i.as_u64());
    let members = status["members"].as_object().into_iter().flatten().filter_map(|(k, _)| k.parse().ok());
    members.chain(known).max().unwrap_or(0) + 1
}

/// The `--raft-peers` a new member starts with: the members, and itself.
fn peers_with(status: &Value, id: u64, addr: &str) -> String {
    let members = status["members"].as_object().into_iter().flatten().filter(|(k, _)| **k != id.to_string());
    let mut peers: Vec<String> = members.filter_map(|(k, m)| Some(format!("{k}={}", m["addr"].as_str()?))).collect();
    peers.push(format!("{id}={addr}"));
    peers.join(",")
}

/// What a request to change the members is refused with: a status and why.
type Refused = (u16, String);

fn leading() -> Result<&'static Arc<crate::ha::Node>, Refused> {
    let n = NODE.get().ok_or((409, "this control plane is a single server that no other can join yet: run `sudo kib promote` on it first (docs/ha.md)".to_string()))?;
    if n.is_leader() { Ok(n) } else { Err((503, "this server does not lead the control plane (an election is under way)".into())) }
}

/// A server joins, reached by the others at `addr` (POST /raft/v1/members): a learner at once,
/// a voter once it has caught up. The answer is what it starts with: its id, the members, and
/// what the servers of a control plane share (the CA and its key, the service accounts' key,
/// the networks, the settings whoever leads must have). Asked again by one that did not get to start, the same id.
pub fn join(addr: &str) -> Result<Value, Refused> {
    static ONE: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let n = leading()?;
    let port = addr.rsplit_once(':').filter(|(h, _)| !h.is_empty()).and_then(|(_, p)| p.parse::<u16>().ok());
    if port.is_none() || !addr.bytes().all(|b| b.is_ascii_alphanumeric() || b".:-[]".contains(&b)) {
        return Err((400, format!("addr: {addr:?}: the new server's host:port expected")));
    }
    let (ca, ca_key, sa) = crate::pki::ca_pem().zip(crate::pki::ca_key_pem()).zip(crate::sa::key()).map(|((a, b), c)| (a, b, c))
        .ok_or((409, "this server has no CA key to give (--cluster-signing-key-file)".to_string()))?;
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let status = n.status();
    let here = status["members"].as_object().into_iter().flatten().find(|(_, m)| m["addr"] == addr);
    let id = match here {
        Some((id, m)) if m["voter"] == true => return Err((409, format!("member {id} of the control plane has the address {addr} already. If that server lost its state, take it out first: \
            kubectl delete --raw /raft/v1/members/{id}"))),
        Some((id, _)) => id.parse().unwrap_or(0),
        None => {
            let id = next_id(&status);
            n.add_learner(id, addr, Duration::from_secs(30)).map_err(|e| (503, format!("adding {addr}: {e}")))?;
            id
        }
    };
    info!("replica: the server at {addr} joins as member {id}, given the cluster's CA key and service account key");
    let on = n.clone();
    std::thread::spawn(move || match on.promote(id, Duration::from_secs(600)) {
        Ok(_) => info!("replica: member {id} votes"),
        // It never caught up: not left a learner forever.
        Err(crate::ha::HaError::Timeout) if on.status()["members"][id.to_string()]["voter"] == false => {
            warn!("replica: member {id} did not catch up in 10 minutes: taken out again");
            let _ = on.remove(id, Duration::from_secs(30));
        }
        Err(e) => warn!("replica: member {id} is not made a voter: {e}"),
    });
    let net = crate::api::net();
    Ok(json!({"id": id, "peers": peers_with(&status, id, addr), "ca": ca, "caKey": ca_key, "serviceAccountKey": crate::util::b64(sa),
        "podNetwork": net.pods, "serviceNetwork": net.services, "claimsDir": crate::ctl::claims_dir(),
        "clusterDomain": crate::util::cluster_domain(), "serviceAccountIssuer": crate::sa::given_issuers()}))
}

/// Takes a member out (DELETE /raft/v1/members/N): a server gone for good, or no longer wanted.
pub fn remove(id: u64) -> Result<Value, Refused> {
    let n = leading()?;
    may_leave(&n.status(), id)?;
    n.remove(id, Duration::from_secs(30)).map_err(|e| (503, format!("removing member {id}: {e}")))?;
    info!("replica: member {id} taken out of the control plane");
    Ok(json!({"removed": id}))
}

/// Whether the control plane still has a majority without this member. Not for the leader (whose
/// status this is): it would stop with the answer to give.
fn may_leave(status: &Value, id: u64) -> Result<(), Refused> {
    let key = id.to_string();
    let Some(m) = status["members"].get(&key) else { return Err((400, format!("the control plane has no member {key}"))) };
    let left: Vec<bool> = status["members"].as_object().into_iter().flatten().filter(|(k, m)| **k != key && m["voter"] == true).map(|(_, m)| m["active"] == true).collect();
    if status["id"] == id && !left.is_empty() {
        return Err((409, format!("member {id} leads the control plane: stop its server first (sudo systemctl disable --now kib-server), another takes over, then take it out")));
    }
    if m["voter"] == true && left.iter().filter(|a| **a).count() < left.len() / 2 + 1 {
        return Err((409, format!("without member {id}, too few of the {} servers left answer to make a majority: bring them back, or take out one that is gone", left.len())));
    }
    Ok(())
}

/// A node learns every server of the control plane from the one it was given, and keeps them
/// beside its state (`servers`): it moves to another when that one is gone, even if it starts
/// after. Servers added later need no change of its settings.
pub fn follow_servers(api: crate::client::Api, dir: std::path::PathBuf) {
    let file = dir.join("servers");
    let kept: Vec<String> = std::fs::read_to_string(&file).unwrap_or_default().lines().map(String::from).collect();
    crate::client::learn_servers(&api.base, &kept);
    std::thread::Builder::new().name("servers".into()).spawn(move || {
        let mut c = api.conn();
        loop {
            match c.json("GET", "/raft/v1/status", None) {
                Ok(v) => {
                    let found = voters(&v);
                    if !found.is_empty() && crate::client::learn_servers(&api.base, &found) {
                        info!("client: the servers of the control plane: {}", found.join(", "));
                        if let Err(e) = std::fs::write(&file, found.join("\n") + "\n") {
                            warn!("{}: {e}", file.display());
                        }
                    }
                }
                // Not kib's: the node joined a Kubernetes control plane.
                Err(e) if e.code == 404 || e.code == 403 => return,
                Err(e) => debug!("client: the servers of the control plane: {e}"),
            }
            std::thread::sleep(Duration::from_secs(30));
        }
    }).expect("servers thread");
}

/// The addresses of the voting members, of a /raft/v1/status; none for a single server.
pub fn voters(status: &Value) -> Vec<String> {
    status["members"].as_object().into_iter().flatten().filter(|(_, m)| m["voter"] == true).filter_map(|(_, m)| m["addr"].as_str().map(String::from)).collect()
}

/// Whether a Node may be asked to join the control plane: labelled
/// node-role.kubernetes.io/control-plane-candidate, not a member (`members`: their host
/// names), never asked before (a node that was, holds a server's state of another id), Ready,
/// and its kubelet Lease renewed in the last 30 s (`renewed`, epoch seconds; `now`): Ready
/// stays True for 40 s after a node dies, and a dead node asked would hold the repair up.
fn is_candidate(node: &serde_json::Value, members: &[String], renewed: Option<i64>, now: i64) -> bool {
    let name = node["metadata"]["name"].as_str().unwrap_or("");
    node["metadata"]["labels"]["node-role.kubernetes.io/control-plane-candidate"].is_string()
        && !members.iter().any(|m| m == name)
        && node["metadata"]["annotations"]["kib.io/raft-join"].is_null()
        && node["status"]["conditions"].as_array().into_iter().flatten().any(|c| c["type"] == "Ready" && c["status"] == "True")
        && renewed.is_some_and(|t| now - t < 30)
}

/// A kib node asked to join the control plane (the kib.io/raft-join annotation on its Node,
/// written by the leader's repair): it starts and keeps a server beside it, the same binary,
/// with `args` (its certificates, directory...) and the id and members it was given.
pub fn serve_when_asked(api: crate::client::Api, node: String, args: Vec<String>) {
    std::thread::Builder::new().name("raft-join".into()).spawn(move || {
        let mut child: Option<std::process::Child> = None;
        let mut c = api.conn();
        loop {
            std::thread::sleep(Duration::from_secs(5));
            if let Some(ch) = child.as_mut() {
                if matches!(ch.try_wait(), Ok(None)) {
                    continue; // running
                }
                warn!("raft join: the server of this node stopped; starting it again");
                child = None;
            }
            let Ok(v) = c.json("GET", &format!("/api/v1/nodes/{node}"), None) else {
                c = api.conn();
                continue;
            };
            let Some(join) = v["metadata"]["annotations"]["kib.io/raft-join"].as_str().and_then(|j| serde_json::from_str::<serde_json::Value>(j).ok()) else { continue };
            let (Some(id), Some(peers)) = (join["id"].as_u64(), join["peers"].as_str()) else { continue };
            let exe = std::env::current_exe().unwrap_or_else(|_| "/proc/self/exe".into());
            info!("raft join: this node joins the control plane as member {id}");
            match std::process::Command::new(exe).arg("server").args(&args).args(["--raft-id", &id.to_string(), "--raft-peers", peers, "--raft-join"]).spawn() {
                Ok(ch) => child = Some(ch),
                Err(e) => error!("raft join: cannot start the server: {e}"),
            }
        }
    }).expect("raft join thread");
}

/// What every server of a replicated control plane keeps from its copy of the store, leader
/// or not: the kinds the CRDs define (a follower serves their objects too). Looked at every
/// 300 ms, set again when a CRD changed.
pub fn follow_registries(st: Arc<Store>) {
    std::thread::Builder::new().name("registries".into()).spawn(move || {
        let mut seen = crate::ctl::crd::Seen::default();
        loop {
            std::thread::sleep(Duration::from_millis(300));
            seen.refresh(&st);
        }
    }).expect("registries thread");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ha::{Config, Node, Peer};
    use std::path::{Path, PathBuf};

    fn tmp(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("kib-replica-{name}-{}", crate::util::hex(&crate::util::random(6))));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn wait(what: &str, f: impl Fn() -> bool) {
        let end = std::time::Instant::now() + Duration::from_secs(20);
        while !f() {
            assert!(std::time::Instant::now() < end, "timed out: {what}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn put(st: &Store, name: &str) {
        st.write(|g| g.put(&format!("configmaps/default/{name}"), json!({"metadata": {"name": name, "uid": crate::util::uid()}, "data": {"k": name}}))).unwrap();
    }

    /// Everything a server's store holds: keys and texts (names, uids, versions, data).
    fn all(st: &Store) -> Vec<(String, String)> {
        st.lock().list("").map(|(k, o)| (k.to_string(), o.raw.to_string())).collect()
    }

    fn cfg(id: u64, peers: &[(u64, &str)], dir: &Path) -> Config {
        let mut c = Config::new(id, peers.iter().map(|(id, a)| Peer { id: *id, addr: a.to_string() }).collect(), dir.join("raft-state"));
        (c.tick, c.election_ticks) = (Duration::from_millis(10), 100);
        c
    }

    /// A server as `start` makes it (but not the process's own), its transport on `l`.
    fn server(st: &Arc<Store>, c: Config, l: std::net::TcpListener) -> std::io::Result<(Arc<Node>, crate::ha::Server)> {
        if crate::ha::is_new(&c.dir) {
            admit(st, &c).map_err(std::io::Error::other)?;
        }
        let sm = Arc::new(StoreSm { st: st.clone(), on_lead: Box::new(|| {}), on_lost: || {}, led: AtomicBool::new(false), wired: Arc::new(AtomicBool::new(true)) });
        let node = Node::start(c, sm)?;
        replicate(st, node.clone());
        let s = node.serve(l, None)?;
        Ok((node, s))
    }

    fn listener() -> (std::net::TcpListener, String) {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let a = l.local_addr().unwrap().to_string();
        (l, a)
    }

    #[test]
    fn a_single_server_with_its_objects_becomes_one_of_three() {
        let d = tmp("grow");
        let dir = |i: u64| d.join(format!("s{i}"));
        // Alone, without Raft: objects made, changed and deleted.
        let st1 = Store::open(&dir(1).join("state"), None).unwrap();
        (0..50).for_each(|i| put(&st1, &format!("before-{i}")));
        put(&st1, "before-7");
        st1.write(|g| g.del("configmaps/default/before-9")).unwrap();
        let before = all(&st1);
        let ((l1, a1), (l2, a2), (l3, a3)) = (listener(), listener(), listener());
        // Then the first of a set of one: it leads, with what it had.
        let (n1, s1) = server(&st1, cfg(1, &[(1, &a1)], &dir(1)), l1).unwrap();
        wait("server 1 to lead", || n1.is_leader());
        assert_eq!(all(&st1), before);
        put(&st1, "alone");
        // Two others join it, while it writes.
        let mut others = Vec::new();
        for (id, l, a) in [(2, l2, a2), (3, l3, a3)] {
            let st = Store::open(&dir(id).join("state"), None).unwrap();
            let mut c = cfg(id, &[(1, &a1), (id, &a)], &dir(id));
            c.join = true;
            let (n, s) = server(&st, c, l).unwrap();
            n1.add_learner(id, &a, Duration::from_secs(5)).unwrap();
            put(&st1, &format!("while-{id}"));
            n1.promote(id, Duration::from_secs(10)).unwrap();
            others.push((st, n, s));
        }
        put(&st1, "last");
        let want = all(&st1);
        assert_eq!(want.len(), 49 + 4);
        for (st, n, _) in &others {
            wait("the others to have it all", || st.lock().rv == st1.lock().rv);
            assert_eq!(all(st), want);
            assert_eq!(n.status()["snapshot"]["installed"], 1, "sent the first snapshot");
        }
        // The first one lost: another leads, with every object, and writes.
        drop(s1);
        n1.stop();
        wait("a new leader", || others.iter().any(|o| o.1.is_leader()));
        let lead = others.iter().position(|o| o.1.is_leader()).unwrap();
        assert_eq!(all(&others[lead].0), want);
        put(&others[lead].0, "after");
        wait("the other to follow", || others[1 - lead].0.get("configmaps/default/after").is_some());
        assert_eq!(all(&others[0].0), all(&others[1].0));
        drop(others);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn a_start_that_would_make_a_second_history_is_refused() {
        let d = tmp("refuse");
        let st = Store::open(&d.join("state"), None).unwrap();
        let several = [(1, "a:1"), (2, "b:1"), (3, "c:1")];
        let mut join = cfg(2, &several, &d);
        join.join = true;
        // With no object, every start is fine.
        for c in [cfg(1, &several, &d), cfg(1, &[(1, "a:1")], &d), join.clone()] {
            admit(&st, &c).unwrap();
        }
        put(&st, "mine");
        let e = admit(&st, &cfg(1, &several, &d)).unwrap_err();
        assert!(e.contains("1 objects that the others") && e.contains("--raft-id 1 --raft-peers 1=a:1,"), "{e}");
        let e = admit(&st, &join).unwrap_err();
        assert!(e.contains("would replace") && e.contains("move "), "{e}");
        admit(&st, &cfg(1, &[(1, "a:1")], &d)).unwrap();
        // It was a member (applied up to 9) and its log is gone.
        st.write(|g| g.mark_applied(9)).unwrap();
        let mut one = cfg(1, &[(1, "a:1")], &d);
        assert!(admit(&st, &one).unwrap_err().contains("--force-new-cluster"));
        one.force_new = true;
        admit(&st, &one).unwrap();
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn a_member_is_not_started_alone_and_what_was_written_alone_is_kept() {
        let d = tmp("alone");
        let raft = d.join("raft-state");
        let ((l1, a1), (_l2, a2)) = (listener(), listener());
        let st = Store::open(&d.join("state"), None).unwrap();
        check_alone(&st, &raft).unwrap();
        put(&st, "one");
        let (n, s) = server(&st, cfg(1, &[(1, &a1)], &d), l1).unwrap();
        wait("it to lead", || n.is_leader());
        put(&st, "two");
        let version = |n: &Node| n.status()["snapshot"]["index"].as_u64().unwrap();
        assert_eq!(version(&n), 1);
        (n.stop(), drop(s));
        // Alone in its set, it may run without Raft; what it writes then is in the snapshot the
        // next start with Raft takes.
        let st = Store::open(&d.join("state"), None).unwrap();
        check_alone(&st, &raft).unwrap();
        // But not with a state that a power cut left behind the log.
        let behind = Store::open(&d.join("behind"), None).unwrap();
        put(&behind, "one");
        let e = check_alone(&behind, &raft).unwrap_err();
        assert!(e.contains("(versions 2 to 2)") && e.contains("--raft-peers"), "{e}");
        put(&st, "three");
        let l1 = std::net::TcpListener::bind(&a1).unwrap();
        let (n, s) = server(&st, cfg(1, &[(1, &a1)], &d), l1).unwrap();
        wait("it to lead again", || n.is_leader());
        assert!(version(&n) > 1);
        assert!(crate::ha::peek(&raft).unwrap().unwrap().snap.unwrap().windows(17).any(|w| w == b"\"name\":\"three\",\"r"));
        // With a second member (even not yet a voter), it may not.
        n.add_learner(2, &a2, Duration::from_secs(5)).unwrap();
        put(&st, "four");
        (n.stop(), drop(s));
        let st = Store::open(&d.join("state"), None).unwrap();
        let e = check_alone(&st, &raft).unwrap_err();
        assert!(e.contains("one of 2 sharing the state") && e.contains("--raft-peers"), "{e}");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn members_join_with_a_new_id_and_leave_with_a_majority_left() {
        let m = |voter: bool, active: bool, a: &str| json!({"addr": a, "voter": voter, "active": active});
        let st = json!({"members": {"1": m(true, true, "a:1"), "2": m(true, true, "b:1"), "3": m(true, false, "c:1"), "5": m(false, true, "e:1")}, "known_ids": [1, 2, 3, 5, 7]});
        assert_eq!(next_id(&st), 8);
        assert_eq!(peers_with(&st, 8, "h:1"), "1=a:1,2=b:1,3=c:1,5=e:1,8=h:1");
        assert_eq!(peers_with(&st, 5, "e:1"), "1=a:1,2=b:1,3=c:1,5=e:1", "asked again");
        assert_eq!(voters(&st), ["a:1", "b:1", "c:1"]);
        assert!(voters(&json!({"members": 1, "replicated": false})).is_empty());
        // The lost one or a learner may go; a live one of three with one lost may not.
        assert!(may_leave(&st, 3).is_ok() && may_leave(&st, 5).is_ok());
        assert_eq!(may_leave(&st, 2).unwrap_err().0, 409);
        assert_eq!(may_leave(&st, 9).unwrap_err().0, 400);
        assert_eq!(may_leave(&json!({"members": {"1": m(true, true, "a:1")}}), 1).unwrap_err().0, 409, "the only one");
        // The leader itself is stopped first; the other of two may go.
        let two = json!({"id": 1, "members": {"1": m(true, true, "a:1"), "2": m(true, true, "b:1")}});
        assert!(may_leave(&two, 1).unwrap_err().1.contains("leads") && may_leave(&two, 2).is_ok());
    }

    #[test]
    fn what_the_log_lacks_is_told_by_the_versions() {
        let batch = |a: u64, b: u64| (a..=b).map(|rv| format!("{{\"rv\":{rv},\"k\":\"x\",\"o\":null}}\n")).collect::<String>().into_bytes();
        let (one, late) = (batch(1, 4), batch(40, 44));
        let snap = b"{\"rv\":9,\"k\":\"x\",\"o\":{}}\n{\"end\":9}\n";
        assert_eq!((crate::store::versions(&late), crate::store::snapshot_version(snap)), (Some((40, 44)), Some(9)));
        // A log from version 1, a store as far as it or behind; nothing at all.
        for rv in [0, 3, 4] {
            assert!(!unlogged(rv, None, Some(&one), Some(&one)));
        }
        assert!(!unlogged(0, None, None, None));
        // A snapshot and what follows.
        assert!(!unlogged(9, Some(snap), None, None) && !unlogged(44, Some(snap), Some(&late), Some(&late)));
        // Objects from before an empty first snapshot; writes past the log's.
        assert!(unlogged(39, None, None, None) && unlogged(44, None, Some(&late), Some(&late)));
        assert!(unlogged(5, None, Some(&one), Some(&one)) && unlogged(10, Some(snap), None, None));
    }

    #[test]
    fn a_candidate_is_a_live_labelled_node_never_asked_before() {
        let node = |name: &str, annotated: bool, ready: &str| {
            let mut v = json!({"metadata": {"name": name, "labels": {"node-role.kubernetes.io/control-plane-candidate": ""}, "annotations": {}},
                "status": {"conditions": [{"type": "Ready", "status": ready}]}});
            if annotated {
                v["metadata"]["annotations"]["kib.io/raft-join"] = json!("{}");
            }
            v
        };
        let members = vec!["kib-a-1".to_string()];
        assert!(super::is_candidate(&node("kib-a-4", false, "True"), &members, Some(1000), 1010));
        assert!(!super::is_candidate(&node("kib-a-1", false, "True"), &members, Some(1000), 1010), "a member");
        assert!(!super::is_candidate(&node("kib-a-4", true, "True"), &members, Some(1000), 1010), "asked before");
        assert!(!super::is_candidate(&node("kib-a-4", false, "False"), &members, Some(1000), 1010), "not Ready");
        assert!(!super::is_candidate(&node("kib-a-4", false, "True"), &members, Some(1000), 1035), "Ready, but its lease not renewed for 35 s: dead");
        assert!(!super::is_candidate(&node("kib-a-4", false, "True"), &members, None, 1010), "no lease");
        let mut unlabelled = node("kib-a-4", false, "True");
        unlabelled["metadata"]["labels"] = json!({});
        assert!(!super::is_candidate(&unlabelled, &members, Some(1000), 1010));
    }
}
