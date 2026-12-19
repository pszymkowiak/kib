//! The store as the state machine of a replicated control plane (ha.rs): what the leader's
//! store writes goes through Raft before it is acknowledged, and every server's store applies
//! what Raft committed. Only the leader runs the controllers and the scheduler; a server that
//! loses the lead after holding it starts over (its memory may hold changes Raft never
//! committed), as a process exit its supervisor restarts.
use crate::store::Store;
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
    led: AtomicBool,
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

    fn role_changed(&self, leader: bool, leader_id: Option<u64>) {
        if leader {
            info!("replica: this server leads; the controllers start");
            if !self.led.swap(true, SeqCst) {
                (self.on_lead)();
            }
        } else if self.led.load(SeqCst) {
            // Its memory may hold writes Raft did not commit: it starts over from what did.
            error!("replica: this server no longer leads (leader {leader_id:?}); it restarts from the committed state");
            std::process::exit(75);
        }
    }
}

/// The store replicated: the Raft node started with it as its state machine, and the store's
/// committer made to put every batch of the leader's through Raft before it is on disk.
pub fn start(st: Arc<Store>, cfg: crate::ha::Config, on_lead: Box<dyn Fn() + Send + Sync>) -> std::io::Result<()> {
    let sm = Arc::new(StoreSm { st: st.clone(), on_lead, led: AtomicBool::new(false) });
    let node = crate::ha::Node::start(cfg, sm)?;
    let _ = NODE.set(node.clone());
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
    Ok(())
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
            // Above every id ever known (the address book keeps removed members'): a member
            // removed (or dropped by --force-new-cluster) may come back with its old state, and
            // must never be taken for the new one.
            let known = status["known_ids"].as_array().into_iter().flatten().filter_map(|i| i.as_u64());
            let id = members.keys().filter_map(|k| k.parse::<u64>().ok()).chain(known).max().unwrap_or(0) + 1;
            let mut peers: Vec<String> = members.iter().filter_map(|(k, m)| Some(format!("{k}={}", m["addr"].as_str()?))).collect();
            peers.push(format!("{id}={name}:{port}"));
            match lost {
                Some(lost) => info!("raft repair: member {lost} unreachable for {}s; node {name} joins as member {id}", after.as_secs()),
                None => info!("raft repair: {} of {size} voters; node {name} joins as member {id}", voters.len()),
            }
            let join = serde_json::json!({"id": id, "peers": peers.join(",")}).to_string();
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
/// or not: the kinds the CRDs define (a follower serves their objects too). Followed every
/// 300 ms by what the CRDs are (keys and versions), set again when that changes.
pub fn follow_registries(st: Arc<Store>) {
    std::thread::Builder::new().name("registries".into()).spawn(move || {
        let mut seen = String::new();
        loop {
            std::thread::sleep(Duration::from_millis(300));
            let (now, crds) = {
                let g = st.lock();
                let mut sig = String::new();
                let mut crds = Vec::new();
                for (k, o) in g.list("customresourcedefinitions/") {
                    sig.push_str(k);
                    sig.push_str(&o.raw.len().to_string());
                    sig.push(';');
                    crds.push(o.value());
                }
                (sig, crds)
            };
            if now == seen {
                continue;
            }
            seen = now;
            let live: Vec<serde_json::Value> = crds.into_iter().filter(|c| c["metadata"]["deletionTimestamp"].is_null()).collect();
            crate::obj::set_custom(crate::ctl::crd::table(&live));
        }
    }).expect("registries thread");
}

#[cfg(test)]
mod tests {
    use serde_json::json;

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
