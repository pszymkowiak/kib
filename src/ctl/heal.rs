//! What keeps objects from staying stuck when their node is lost, as kube-controller-manager's
//! pod garbage collector and non-graceful node shutdown (KEP-2268) do: pods of nodes that
//! are no more, terminating pods of nodes that will not confirm their end, terminated pods
//! past a threshold, and the volumes of nodes declared out of service.
use super::{Ctl, Phase, Pod};
use crate::api::{self, DelOpts};
use crate::obj::{self, key, s};
use crate::util;
use crate::volumes::{DATA_ON, TO_REMOVE};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

/// The taint that declares a node shut down for good (non-graceful node shutdown).
pub(super) const OUT_OF_SERVICE: &str = "node.kubernetes.io/out-of-service";
/// How often the pod garbage collector looks (kube-controller-manager's gcCheckPeriod).
const GC_PERIOD: i64 = 20;
/// How long a pod's node must stay missing before the pod goes: a node may be on its way.
const QUARANTINE: i64 = 40;
/// Terminated pods kept, the oldest deleted past it (--terminated-pod-gc-threshold).
pub(super) const TERMINATED_THRESHOLD: usize = 12500;

/// What the pod garbage collector remembers between two looks.
#[derive(Default)]
pub(super) struct Gc {
    last: i64,
    /// Pods whose node was missing, since when.
    orphans: HashMap<Arc<str>, i64>,
}

/// What a pod garbage collection does to one pod.
#[derive(Debug, PartialEq)]
enum Why {
    /// Bound to a node that is no more.
    Orphaned,
    /// Terminating, never scheduled.
    Unscheduled,
    /// Terminating on a node out of service.
    OutOfService,
    /// Terminated, past the threshold.
    Terminated,
}

impl Ctl {
    /// The pod garbage collector, every 20 s, as kube-controller-manager's PodGC.
    pub(super) fn pod_gc(&mut self, now: i64) {
        if now - self.gc.last < GC_PERIOD {
            return;
        }
        self.pod_gc_now(now, TERMINATED_THRESHOLD);
    }

    pub(super) fn pod_gc_now(&mut self, now: i64, threshold: usize) {
        self.gc.last = now;
        let mut doomed: Vec<(Arc<str>, Why)> = Vec::new();
        // Pods of nodes that are not there, twice QUARANTINE apart; a node seen again clears them.
        let mut missing: HashSet<Arc<str>> = HashSet::new();
        for (k, p) in &self.pods {
            let Some(n) = p.node.as_deref() else {
                if p.deleting {
                    doomed.push((k.clone(), Why::Unscheduled));
                }
                continue;
            };
            if !self.nodes.contains_key(n) {
                missing.insert(k.clone());
                continue;
            }
            if !p.deleting || p.phase == Phase::Done {
                continue;
            }
            let node = &self.nodes[n];
            if node.ready {
                continue;
            }
            // Only a node declared shut down (the out-of-service taint), as upstream: a node that
            // is only cut off may still run the pod, and a StatefulSet's replacement would then
            // run beside it (two writers of the same volume, the same identity).
            if node.taints.iter().any(|t| t["key"] == OUT_OF_SERVICE && t["effect"] == "NoExecute") {
                doomed.push((k.clone(), Why::OutOfService));
            }
        }
        self.gc.orphans.retain(|k, _| missing.contains(k));
        for k in missing {
            let since = *self.gc.orphans.entry(k.clone()).or_insert(now);
            // The store says, not only the controllers' index: a node made meanwhile keeps its pods.
            let node = self.pods.get(&k).and_then(|p| p.node.clone()).unwrap_or_default();
            if now - since >= QUARANTINE && !self.st.lock().contains(&key("nodes", "", &node)) {
                doomed.push((k, Why::Orphaned));
            }
        }
        // Terminated pods past the threshold, the oldest first.
        let mut done: Vec<(&Arc<str>, &Pod)> = self.pods.iter().filter(|(_, p)| p.phase == Phase::Done && !p.deleting).collect();
        if done.len() > threshold {
            done.sort_by(|a, b| (a.1.created, a.0).cmp(&(b.1.created, b.0)));
            let over = done.len() - threshold;
            info!("pod gc: {} terminated pods, over the threshold of {threshold}: the {over} oldest deleted", done.len());
            doomed.extend(done.into_iter().take(over).map(|(k, _)| (k.clone(), Why::Terminated)));
        }
        for (k, why) in doomed {
            let node = self.pods.get(&k).and_then(|p| p.node.as_deref()).unwrap_or("").to_string();
            let cond = (why == Why::Orphaned).then_some(("DeletionByPodGC", "PodGC: node no longer exists"));
            if !self.force_delete(&k, why != Why::Terminated, cond) {
                debug!("pod gc: {k}: deleted, waits on its finalizers");
                continue;
            }
            match why {
                Why::Orphaned => info!("pod gc: {k}: its node {node} is no more, deleted"),
                Why::Unscheduled => info!("pod gc: {k}: terminating and never scheduled, deleted"),
                Why::OutOfService => info!("pod gc: {k}: terminating on node {node}, out of service, deleted"),
                Why::Terminated => debug!("pod gc: {k}: terminated, deleted"),
            }
        }
        self.out_of_service_detach();
    }

    /// A pod deleted at once, without its node: marked Failed first when `fail` and it has
    /// not ended (with a DisruptionTarget condition when given), in one write, as PodGC does.
    fn force_delete(&mut self, k: &Arc<str>, fail: bool, cond: Option<(&str, &str)>) -> bool {
        let kk = k.to_string();
        let (gone, rv) = self.st.clone().write_async(|g| {
            let Some(mut v) = g.value(&kk) else { return (true, 0) };
            if fail && !matches!(s(&v["status"]["phase"]), "Succeeded" | "Failed") {
                v["status"]["phase"] = json!("Failed");
                if let Some((reason, message)) = cond {
                    let mut conds: Vec<Value> = v["status"]["conditions"].as_array().cloned().unwrap_or_default();
                    conds.retain(|c| c["type"] != "DisruptionTarget");
                    conds.push(json!({"type": "DisruptionTarget", "status": "True", "reason": reason, "message": message, "lastTransitionTime": util::now()}));
                    v["status"]["conditions"] = json!(conds);
                }
                g.put(&kk, v);
            }
            match api::delete(g, obj::res("pods"), &kk, &DelOpts { grace: Some(0), ..Default::default() }) {
                Ok(_) => (!g.contains(&kk), g.rv),
                Err((404, _)) => (true, 0),
                Err((_, e)) => {
                    warn!("pod gc: {kk}: not deleted: {}", e["message"]);
                    (false, 0)
                }
            }
        });
        if gone {
            self.gc.orphans.remove(k);
            self.mark_ahead(k, rv);
            self.observe_pod(k, None);
        }
        gone
    }

    /// The attach/detach controller's force detach of non-graceful node shutdown: on a node
    /// out of service and not Ready, the VolumeAttachments no pod still bound there needs
    /// are deleted (the CSI attacher detaches them), so their volumes attach elsewhere.
    fn out_of_service_detach(&mut self) {
        let gone: Vec<String> = self.nodes.iter().filter(|(_, n)| !n.ready && n.taints.iter().any(|t| t["key"] == OUT_OF_SERVICE && t["effect"] == "NoExecute"))
            .map(|(name, _)| name.clone()).collect();
        if gone.is_empty() {
            return;
        }
        let attachments: Vec<(String, Value)> = self.st.lock().list("volumeattachments/").map(|(k, o)| (k.to_string(), o.value()))
            .filter(|(_, v)| v["metadata"]["deletionTimestamp"].is_null() && gone.iter().any(|n| v["spec"]["nodeName"] == n.as_str())).collect();
        for (k, va) in attachments {
            let node = s(&va["spec"]["nodeName"]);
            let pv = s(&va["spec"]["source"]["persistentVolumeName"]);
            if !pv.is_empty() && self.volumes_needed_on(node).contains(pv) {
                continue;
            }
            info!("node {node} out of service: volume {pv} detached from it ({k} deleted)");
            self.remove(&k, &DelOpts::default());
        }
    }

    /// The PersistentVolumes the pods bound to `node` (and not ended) use, by their claims.
    fn volumes_needed_on(&self, node: &str) -> HashSet<String> {
        let keys: Vec<Arc<str>> = self.pods.iter().filter(|(_, p)| p.node.as_deref() == Some(node) && p.phase != Phase::Done).map(|(k, _)| k.clone()).collect();
        let g = self.st.lock();
        let mut out = HashSet::new();
        for k in keys {
            let Some(p) = g.value(&k) else { continue };
            let ns = s(&p["metadata"]["namespace"]);
            for v in p["spec"]["volumes"].as_array().into_iter().flatten() {
                let Some(claim) = v["persistentVolumeClaim"]["claimName"].as_str() else { continue };
                if let Some(c) = g.value(&key("persistentvolumeclaims", ns, claim)) {
                    out.insert(s(&c["spec"]["volumeName"]).to_string());
                }
            }
        }
        out
    }
}

/// The finalizers of StorageObjectInUseProtection: a claim stays while a pod uses it, a
/// volume while a claim is bound to it.
pub(crate) const PVC_PROTECTION: &str = "kubernetes.io/pvc-protection";
pub(crate) const PV_PROTECTION: &str = "kubernetes.io/pv-protection";
/// How often the volumes are looked at.
const STORAGE_PERIOD: i64 = 5;
/// How long a released volume of `Delete` waits for its provisioner before that is said.
const PROVISIONER_WAIT: i64 = 60;

/// What the volume controllers remember between two looks.
#[derive(Default)]
pub(super) struct Storage {
    last: i64,
    /// Volumes released and waiting for their provisioner, since when; those already reported.
    waiting: HashMap<String, i64>,
    told: HashSet<String>,
    /// The nodes asked to remove volumes' data (volumes::TO_REMOVE); none before the first look.
    asked: Option<BTreeSet<String>>,
}

/// A pod's claims: its `persistentVolumeClaim` volumes and its ephemeral ones (`<pod>-<volume>`).
fn claims_of(pod: &Value) -> Vec<String> {
    let name = s(&pod["metadata"]["name"]);
    pod["spec"]["volumes"].as_array().into_iter().flatten().filter_map(|v| {
        if let Some(c) = v["persistentVolumeClaim"]["claimName"].as_str() {
            Some(c.to_string())
        } else if v["ephemeral"].is_object() {
            Some(format!("{name}-{}", s(&v["name"])))
        } else {
            None
        }
    }).collect()
}

/// An Event about a cluster-scoped object (in `default`, as the controllers record them).
#[allow(clippy::too_many_arguments)]
fn record(g: &mut crate::store::Inner, kind: &str, apiv: &str, name: &str, uid: &str, warning: bool, reason: &str, message: &str) {
    let now = util::now();
    let ev = json!({"metadata": {"name": format!("{name}.{}", util::hex(&util::random(8))), "namespace": "default"},
        "involvedObject": {"kind": kind, "name": name, "uid": uid, "apiVersion": apiv},
        "reason": reason, "message": message, "type": if warning { "Warning" } else { "Normal" },
        "source": {"component": "persistentvolume-controller"}, "reportingComponent": "persistentvolume-controller",
        "firstTimestamp": now, "lastTimestamp": now, "count": 1});
    if let Err((_, e)) = api::create(g, obj::res("events"), "default", ev) {
        debug!("event {reason} about {kind} {name} not recorded: {}", e["message"]);
    }
}

/// The nodes a released volume's data is to be removed from: none when its policy keeps it.
fn data_to_remove(pv: &Value) -> Vec<&str> {
    let delete = pv["spec"]["persistentVolumeReclaimPolicy"] == "Delete" && pv["metadata"]["annotations"]["pv.kubernetes.io/provisioned-by"] == "kib.io/local";
    if delete { crate::volumes::data_on(pv) } else { Vec::new() }
}

/// Without its finalizer `f`, in place.
fn without(v: &mut Value, f: &str) {
    if let Some(l) = v["metadata"].get_mut("finalizers").and_then(Value::as_array_mut) {
        l.retain(|x| x != f);
    }
}

fn has_finalizer(v: &Value, f: &str) -> bool {
    v["metadata"]["finalizers"].as_array().is_some_and(|l| l.iter().any(|x| x == f))
}

impl Ctl {
    /// The volume controllers, every few seconds: pvc-protection and pv-protection (their
    /// finalizers taken off once nothing uses the object), and the PV controller's reclaim
    /// of a volume whose claim is gone (Released, then Retain, Delete or Recycle).
    pub(super) fn storage(&mut self, now: i64) {
        if now - self.vols.last < STORAGE_PERIOD {
            return;
        }
        self.storage_now(now);
    }

    pub(super) fn storage_now(&mut self, now: i64) {
        self.vols.last = now;
        let st = self.st.clone();
        // Claims being deleted: their finalizer goes once no pod that has not ended uses them.
        let claims: Vec<(String, Value)> = st.lock().list("persistentvolumeclaims/").filter(|(_, o)| o.raw.contains("\"deletionTimestamp\""))
            .map(|(k, o)| (k.to_string(), o.value())).filter(|(_, v)| !v["metadata"]["deletionTimestamp"].is_null() && has_finalizer(v, PVC_PROTECTION)).collect();
        for (k, c) in claims {
            let (ns, name) = obj::split_key(&k);
            let users: Vec<String> = {
                let g = st.lock();
                g.list(&format!("pods/{ns}/")).map(|(_, o)| o.value())
                    .filter(|p| !matches!(s(&p["status"]["phase"]), "Succeeded" | "Failed") && claims_of(p).iter().any(|x| x == name))
                    .map(|p| s(&p["metadata"]["name"]).to_string()).collect()
            };
            if !users.is_empty() {
                debug!("persistentvolumeclaim {ns}/{name}: deleted, still used by pods {}", users.join(", "));
                continue;
            }
            let uid = c["metadata"]["uid"].clone();
            st.write_async(|g| {
                if let Some(mut v) = g.value(&k).filter(|v| v["metadata"]["uid"] == uid) {
                    without(&mut v, PVC_PROTECTION);
                    info!("persistentvolumeclaim {ns}/{name}: no pod uses it any more, its protection finalizer removed");
                    g.put(&k, v);
                    // Gone now, unless other finalizers hold it.
                    let _ = api::delete(g, obj::res("persistentvolumeclaims"), &k, &DelOpts::default());
                }
            });
        }
        // Volumes whose claim is gone: Released, then reclaimed as their policy says.
        let volumes: Vec<(String, Value)> = st.lock().list("persistentvolumes/").map(|(k, o)| (k.to_string(), o.value())).collect();
        let mut live = HashSet::new();
        let mut ask: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for (k, pv) in volumes {
            let name = s(&pv["metadata"]["name"]).to_string();
            let cref = &pv["spec"]["claimRef"];
            let phase = s(&pv["status"]["phase"]).to_string();
            // Pre-bound to a claim not made yet (no uid): it waits for it, as upstream.
            let claim_gone = !s(&cref["uid"]).is_empty() && st.lock().value(&key("persistentvolumeclaims", s(&cref["namespace"]), s(&cref["name"])))
                .map_or(true, |c| c["metadata"]["uid"] != cref["uid"]);
            let released = claim_gone && !matches!(phase.as_str(), "Released" | "Failed");
            if released {
                info!("persistentvolume {name}: its claim {}/{} is gone, Released", s(&cref["namespace"]), s(&cref["name"]));
                st.write_async(|g| {
                    if let Some(mut v) = g.value(&k) {
                        v["status"]["phase"] = json!("Released");
                        g.put(&k, v);
                    }
                });
            }
            if released || claim_gone && phase == "Released" {
                // Its data first, on each node that has some; the volume says which until then.
                let left: Vec<String> = data_to_remove(&pv).into_iter().filter(|n| self.nodes.contains_key(*n)).map(String::from).collect();
                if !left.is_empty() {
                    live.insert(name.clone());
                    let since = *self.vols.waiting.entry(name.clone()).or_insert(now);
                    if now - since >= PROVISIONER_WAIT && self.vols.told.insert(name.clone()) {
                        self.say_data_left(&pv, &left);
                    }
                    for n in left {
                        ask.entry(n).or_default().insert(name.clone());
                    }
                    continue;
                }
                self.reclaim(&k, now, &mut live);
            }
            // Being deleted: pv-protection holds it only while it is Bound.
            let pv = st.lock().value(&k).unwrap_or(Value::Null);
            if !pv["metadata"]["deletionTimestamp"].is_null() {
                if has_finalizer(&pv, PV_PROTECTION) && pv["status"]["phase"] != "Bound" {
                    info!("persistentvolume {name}: deleted and not bound, its protection finalizer removed");
                    st.write_async(|g| {
                        if let Some(mut v) = g.value(&k) {
                            without(&mut v, PV_PROTECTION);
                            g.put(&k, v);
                            let _ = api::delete(g, obj::res("persistentvolumes"), &k, &DelOpts::default());
                        }
                    });
                }
                // What else holds it: a provisioner's finalizer, for a provisioner that is gone.
                if let Some(v) = st.lock().value(&k) {
                    let others: Vec<String> = v["metadata"]["finalizers"].as_array().into_iter().flatten().map(|f| s(f).to_string()).filter(|f| f != PV_PROTECTION).collect();
                    let prov = s(&v["metadata"]["annotations"]["pv.kubernetes.io/provisioned-by"]).to_string();
                    if !others.is_empty() && !prov.is_empty() && !self.provisioner_present(&prov) {
                        live.insert(name.clone());
                        let since = *self.vols.waiting.entry(name.clone()).or_insert(now);
                        if now - since >= PROVISIONER_WAIT && self.vols.told.insert(name.clone()) {
                            let msg = format!("persistentvolume {name} is being deleted and waits on its finalizers {}, but its provisioner \"{prov}\" is not running (no CSIDriver, no node registers it): it stays until the provisioner is back, or its finalizers are removed by hand once its storage is freed", others.join(", "));
                            warn!("{msg}");
                            let uid = s(&v["metadata"]["uid"]).to_string();
                            st.write_async(|g| record(g, "PersistentVolume", "v1", &name, &uid, true, "ProvisionerMissing", &msg));
                        }
                    }
                }
            }
        }
        self.vols.waiting.retain(|n, _| live.contains(n));
        self.vols.told.retain(|n| live.contains(n));
        self.ask(ask);
    }

    /// Each node asked, in its Node, to remove the data of these volumes, and of no other: it
    /// takes itself off the volume once that is done (volumes::DATA_ON).
    fn ask(&mut self, ask: BTreeMap<String, BTreeSet<String>>) {
        let now: BTreeSet<String> = ask.keys().cloned().collect();
        // Those asked before too: there is less, or nothing more, to ask them. At first any may be.
        let look: BTreeSet<String> = match self.vols.asked.replace(now.clone()) {
            Some(before) => before.union(&now).cloned().collect(),
            None => self.nodes.keys().cloned().collect(),
        };
        if look.is_empty() {
            return;
        }
        self.st.clone().write_async(|g| {
            for n in look {
                let k = key("nodes", "", &n);
                // (A few at a time: what an object's annotations may hold has an end.)
                let want = ask.get(&n).map(|l| l.iter().take(1000).cloned().collect::<Vec<_>>().join(","));
                if want.is_none() && g.get(&k).is_none_or(|o| !o.raw.contains(TO_REMOVE)) {
                    continue;
                }
                let Some(mut node) = g.value(&k).filter(|v| v["metadata"]["annotations"][TO_REMOVE].as_str() != want.as_deref()) else { continue };
                match want {
                    Some(l) => node["metadata"]["annotations"][TO_REMOVE] = json!(l),
                    None => drop(node["metadata"]["annotations"].as_object_mut().and_then(|a| a.remove(TO_REMOVE))),
                }
                g.put(&k, node);
            }
        });
    }

    /// A released volume whose data a node does not remove: said, in its status and an event.
    fn say_data_left(&self, pv: &Value, on: &[String]) {
        let (name, uid) = (s(&pv["metadata"]["name"]).to_string(), s(&pv["metadata"]["uid"]).to_string());
        let nodes = on.join(", ");
        let msg = format!("waiting for its data to be removed from {nodes}: kib's log there says why if the node runs; if a machine is gone for good, delete its Node (kubectl delete node)");
        warn!("persistentvolume {name}: {msg}");
        self.st.clone().write_async(|g| {
            let k = key("persistentvolumes", "", &name);
            if let Some(mut v) = g.value(&k) {
                v["status"]["reason"] = json!("DataNotRemoved");
                v["status"]["message"] = json!(msg);
                g.put(&k, v);
            }
            record(g, "PersistentVolume", "v1", &name, &uid, true, "DataNotRemoved", &msg);
        });
    }

    /// A released volume reclaimed as its policy says: Retain keeps it; Delete deletes it,
    /// kib's own (its local storage) at once, another provisioner's by that provisioner (a
    /// provisioner that is gone is said, in an event and the volume's status); Recycle,
    /// deprecated, is not done: the volume Fails, as upstream's without a recycler.
    fn reclaim(&mut self, k: &str, now: i64, live: &mut HashSet<String>) {
        let st = self.st.clone();
        let Some(pv) = st.lock().value(k) else { return };
        if !pv["metadata"]["deletionTimestamp"].is_null() {
            return;
        }
        let name = s(&pv["metadata"]["name"]).to_string();
        let uid = s(&pv["metadata"]["uid"]).to_string();
        let prov = s(&pv["metadata"]["annotations"]["pv.kubernetes.io/provisioned-by"]).to_string();
        let fail = |reason: &str, msg: String| {
            warn!("persistentvolume {name}: {msg}");
            st.write_async(|g| {
                if let Some(mut v) = g.value(k) {
                    v["status"] = json!({"phase": "Failed", "reason": reason, "message": msg});
                    g.put(k, v);
                }
                record(g, "PersistentVolume", "v1", &name, &uid, true, reason, &msg);
            });
        };
        match pv["spec"]["persistentVolumeReclaimPolicy"].as_str().unwrap_or("Retain") {
            "Delete" if prov == "kib.io/local" => {
                match pv["metadata"]["annotations"][DATA_ON].as_str() {
                    Some("") => info!("persistentvolume {name}: released, deleted (reclaim policy Delete)"),
                    Some(gone) => info!("persistentvolume {name}: released, deleted (reclaim policy Delete); {gone} had its data and is no longer a node of the cluster"),
                    None => info!("persistentvolume {name}: released, deleted (reclaim policy Delete); made as up to kib 0.5.68, its data stays on its node, in {}", s(&pv["spec"]["local"]["path"])),
                }
                self.remove(k, &DelOpts::default());
            }
            "Delete" if prov.is_empty() => fail("VolumeFailedDelete", "error getting deleter volume plugin for volume: no deletable volume plugin matched (it was not provisioned: delete its storage and the volume by hand)".into()),
            "Delete" => {
                // The provisioner deletes it (its own finalizer, or its watch); said if it is gone.
                if self.provisioner_present(&prov) {
                    return;
                }
                live.insert(name.clone());
                let since = *self.vols.waiting.entry(name.clone()).or_insert(now);
                if now - since >= PROVISIONER_WAIT && self.vols.told.insert(name.clone()) {
                    let msg = format!("waiting for the volume to be deleted by its provisioner \"{prov}\", which is not running (no CSIDriver, no node registers it): start it again, or delete the volume by hand once its storage is freed");
                    warn!("persistentvolume {name}: {msg}");
                    st.write_async(|g| {
                        if let Some(mut v) = g.value(k) {
                            v["status"]["reason"] = json!("ProvisionerMissing");
                            v["status"]["message"] = json!(msg);
                            g.put(k, v);
                        }
                        record(g, "PersistentVolume", "v1", &name, &uid, true, "ProvisionerMissing", &msg);
                    });
                }
            }
            "Recycle" => fail("VolumeFailedRecycle", "Recycle is not supported by kib (deprecated upstream): use Delete, or Retain and clean the volume by hand".into()),
            _ => debug!("persistentvolume {name}: released, retained (reclaim policy Retain)"),
        }
    }

    /// Whether a provisioner runs: kib's own, or a CSI driver the cluster knows (its CSIDriver,
    /// or a node that registers it), or an out-of-tree one whose name says nothing (assumed).
    fn provisioner_present(&self, prov: &str) -> bool {
        if prov == "kib.io/local" || prov.starts_with("kubernetes.io/") {
            return true;
        }
        let g = self.st.lock();
        g.contains(&key("csidrivers", "", prov)) || g.list("csinodes/").any(|(_, o)| {
            o.value()["spec"]["drivers"].as_array().is_some_and(|d| d.iter().any(|x| x["name"] == prov))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{bench_store, pump};
    use super::*;

    fn node(st: &crate::store::Store, name: &str, ready: bool, taints: Value) {
        st.write_async(|g| {
            let n = json!({"metadata": {"name": name}, "spec": {"taints": taints},
                "status": {"allocatable": {"cpu": "8", "memory": "8Gi", "pods": "110"},
                    "conditions": [{"type": "Ready", "status": if ready { "True" } else { "False" }, "lastHeartbeatTime": util::now()}]}});
            api::create(g, obj::res("nodes"), "", n).unwrap();
        });
    }

    fn pod(st: &crate::store::Store, name: &str, node: &str, extra: Value) {
        st.write_async(|g| {
            let mut p = json!({"metadata": {"name": name}, "spec": {"containers": [{"name": "c", "image": "i"}]}});
            if !node.is_empty() {
                p["spec"]["nodeName"] = json!(node);
            }
            obj::merge(&mut p, &extra, false);
            let mut p = api::create(g, obj::res("pods"), "default", p).unwrap().value();
            p["status"]["phase"] = extra["status"]["phase"].as_str().map_or(json!("Running"), |x| json!(x));
            g.put(&key("pods", "default", name), p);
        });
    }

    fn set_ready(st: &crate::store::Store, name: &str, ready: bool, taints: Value) {
        st.write_async(|g| {
            let k = key("nodes", "", name);
            let mut n = g.value(&k).unwrap();
            n["status"]["conditions"][0]["status"] = json!(if ready { "True" } else { "False" });
            n["spec"]["taints"] = taints;
            g.put(&k, n);
        });
    }

    fn pods(st: &crate::store::Store) -> Vec<String> {
        st.lock().list("pods/default/").map(|(k, _)| k.to_string()).collect()
    }

    /// Marks a pod terminating at `ago` seconds in the past, as a graceful deletion its node never confirmed.
    fn terminating(st: &crate::store::Store, name: &str, ago: i64) {
        st.write_async(|g| {
            let k = key("pods", "default", name);
            let mut p = g.value(&k).unwrap();
            p["metadata"]["deletionTimestamp"] = json!(util::stamp(util::unix() - ago));
            p["metadata"]["deletionGracePeriodSeconds"] = json!(30);
            g.put(&k, p);
        });
    }

    #[test]
    fn pods_of_lost_nodes_are_collected_as_podgc_does() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        node(&st, "up", true, json!([]));
        node(&st, "down", true, json!([]));
        node(&st, "oos", true, json!([]));
        pod(&st, "running", "up", json!({}));
        pod(&st, "ghost", "nowhere", json!({}));
        pod(&st, "lost-old", "down", json!({}));
        pod(&st, "lost-new", "down", json!({}));
        pod(&st, "on-up", "up", json!({}));
        pod(&st, "oos-pod", "oos", json!({}));
        pod(&st, "pending", "", json!({"metadata": {"finalizers": ["example.com/hold"]}, "spec": {"nodeSelector": {"nowhere": "true"}}}));
        pump(&mut c);
        // Deleted gracefully while their nodes were up; then the nodes go.
        terminating(&st, "lost-old", 600);
        terminating(&st, "lost-new", 10);
        terminating(&st, "on-up", 600);
        terminating(&st, "oos-pod", 5);
        st.write_async(|g| {
            let k = key("pods", "default", "pending");
            let mut p = g.value(&k).unwrap();
            p["metadata"]["deletionTimestamp"] = json!(util::now());
            g.put(&k, p);
        });
        set_ready(&st, "down", false, json!([]));
        set_ready(&st, "oos", false, json!([{"key": OUT_OF_SERVICE, "value": "nodeshutdown", "effect": "NoExecute"}]));
        pump(&mut c);
        let now = util::unix();
        c.pod_gc_now(now, TERMINATED_THRESHOLD);
        pump(&mut c);
        // The terminating pod of the node out of service goes at once; those of the node only
        // NotReady stay, however long (it may still run them: no taint, no force); the orphan
        // waits out its quarantine; the one with a finalizer stays for it.
        assert_eq!(pods(&st), ["pods/default/ghost", "pods/default/lost-new", "pods/default/lost-old", "pods/default/on-up", "pods/default/pending", "pods/default/running"]);
        c.pod_gc_now(now + QUARANTINE, TERMINATED_THRESHOLD);
        pump(&mut c);
        assert_eq!(pods(&st), ["pods/default/lost-new", "pods/default/lost-old", "pods/default/on-up", "pods/default/pending", "pods/default/running"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_lost_nodes_pods_go_as_their_tolerations_say() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        // Unreachable for 10 s.
        let since = util::stamp(util::unix() - 10);
        node(&st, "lost", false, json!([{"key": "node.kubernetes.io/unreachable", "effect": "NoExecute", "timeAdded": since}]));
        let tol = |secs: Value| json!({"spec": {"tolerations": [{"key": "node.kubernetes.io/unreachable", "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": secs}]}});
        pod(&st, "quick", "lost", tol(json!(5)));
        pod(&st, "usual", "lost", json!({}));
        // A DaemonSet's: tolerated without a time.
        pod(&st, "daemon", "lost", json!({"spec": {"tolerations": [{"key": "node.kubernetes.io/unreachable", "operator": "Exists", "effect": "NoExecute"}]}}));
        pump(&mut c);
        c.taint_evictions();
        pump(&mut c);
        let g = st.lock();
        // Evicted: gone, or going (its node, lost, cannot confirm it stopped).
        let evicted = |n: &str| g.value(&key("pods", "default", n)).map_or(true, |v| !v["metadata"]["deletionTimestamp"].is_null());
        // 5 s are past; the default 300 s are not; the daemon's never are.
        assert_eq!((evicted("quick"), evicted("usual"), evicted("daemon")), (true, false, false));
        drop(g);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_pod_of_a_lost_node_is_not_ready() {
        let mut status = json!({"conditions": [{"type": "Initialized", "status": "True"}, {"type": "Ready", "status": "True", "lastTransitionTime": "2026-12-01T00:00:00Z"}]});
        assert!(crate::ctl::mark_not_ready(&mut status));
        assert_eq!(status["conditions"][1]["status"], "False");
        assert_ne!(status["conditions"][1]["lastTransitionTime"], "2026-12-01T00:00:00Z");
        assert_eq!(status["conditions"][0]["status"], "True");
        // Not ready already: nothing to write.
        assert!(!crate::ctl::mark_not_ready(&mut status));
    }

    #[test]
    fn an_orphan_is_marked_failed_and_a_node_back_in_time_keeps_its_pods() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        pod(&st, "orphan", "gone", json!({}));
        pod(&st, "early", "late", json!({}));
        pump(&mut c);
        let now = util::unix();
        c.pod_gc_now(now, TERMINATED_THRESHOLD);
        // The node registers within the quarantine: its pod stays.
        node(&st, "late", true, json!([]));
        pump(&mut c);
        // Watched: the orphan's last state before it goes.
        let mut last = Value::Null;
        let before = st.lock().rv;
        c.pod_gc_now(now + QUARANTINE, TERMINATED_THRESHOLD);
        pump(&mut c);
        assert_eq!(pods(&st), ["pods/default/early"]);
        let g = st.lock();
        if let Some(evs) = g.since(before) {
            for e in evs {
                if &*e.key == "pods/default/orphan" && e.kind == crate::store::Kind::Modified {
                    last = e.obj().value();
                }
            }
        }
        drop(g);
        assert_eq!(last["status"]["phase"], "Failed", "{last}");
        assert!(last["status"]["conditions"].as_array().unwrap().iter().any(|c| c["type"] == "DisruptionTarget" && c["reason"] == "DeletionByPodGC"), "{last}");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn terminated_pods_past_the_threshold_go_oldest_first() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        node(&st, "n", true, json!([]));
        for (i, name) in ["a", "b", "c", "d"].iter().enumerate() {
            pod(&st, name, "n", json!({"status": {"phase": if i == 3 { "Running" } else { "Succeeded" }}}));
        }
        st.write_async(|g| {
            // Their creation times as given (create sets its own).
            for (i, name) in ["a", "b", "c", "d"].iter().enumerate() {
                let k = key("pods", "default", name);
                let mut p = g.value(&k).unwrap();
                p["metadata"]["creationTimestamp"] = json!(util::stamp(1_700_000_000 + 10 * (3 - i as i64)));
                g.put(&k, p);
            }
        });
        pump(&mut c);
        c.pod_gc_now(util::unix(), 1);
        pump(&mut c);
        // a, b, c terminated (c the oldest, then b): one is kept, the newest.
        assert_eq!(pods(&st), ["pods/default/a", "pods/default/d"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_node_out_of_service_has_its_volumes_detached() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        node(&st, "oos", true, json!([]));
        st.write_async(|g| {
            for (claim, pv) in [("data", "pv-data"), ("kept", "pv-kept")] {
                let mut pvc = api::create(g, obj::res("persistentvolumeclaims"), "default", json!({"metadata": {"name": claim}, "spec": {"storageClassName": "manual", "volumeName": pv, "accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "1Gi"}}}})).unwrap().value();
                pvc["status"]["phase"] = json!("Bound");
                g.put(&key("persistentvolumeclaims", "default", claim), pvc);
                api::create(g, obj::res("volumeattachments"), "", json!({"metadata": {"name": format!("csi-{pv}"), "finalizers": ["external-attacher/x"]},
                    "spec": {"attacher": "x", "nodeName": "oos", "source": {"persistentVolumeName": pv}}})).unwrap();
            }
        });
        pod(&st, "db", "oos", json!({"spec": {"volumes": [{"name": "d", "persistentVolumeClaim": {"claimName": "data"}}]}}));
        // A pod tolerating the taint stays, and its volume with it.
        pod(&st, "agent", "oos", json!({"spec": {"tolerations": [{"key": OUT_OF_SERVICE, "operator": "Exists", "effect": "NoExecute"}],
            "volumes": [{"name": "d", "persistentVolumeClaim": {"claimName": "kept"}}]}}));
        pump(&mut c);
        set_ready(&st, "oos", false, json!([{"key": OUT_OF_SERVICE, "value": "nodeshutdown", "effect": "NoExecute"}]));
        pump(&mut c);
        // The taint manager deletes the pod that does not tolerate the taint (at once: its node
        // is not Ready); the volume nothing needs any more is detached.
        c.taint_evictions();
        pump(&mut c);
        c.pod_gc_now(util::unix(), TERMINATED_THRESHOLD);
        pump(&mut c);
        assert_eq!(pods(&st), ["pods/default/agent"]);
        let g = st.lock();
        let detaching = |n: &str| g.value(&key("volumeattachments", "", n)).is_some_and(|v| !v["metadata"]["deletionTimestamp"].is_null());
        assert!(detaching("csi-pv-data"));
        assert!(!detaching("csi-pv-kept"));
        drop(g);
        let _ = std::fs::remove_dir_all(dir);
    }

    fn conditions_of(st: &crate::store::Store, ns: &str) -> HashMap<String, (String, String, String)> {
        let n = st.lock().value(&key("namespaces", "", ns)).unwrap_or(Value::Null);
        n["status"]["conditions"].as_array().into_iter().flatten()
            .map(|c| (s(&c["type"]).to_string(), (s(&c["status"]).to_string(), s(&c["reason"]).to_string(), s(&c["message"]).to_string()))).collect()
    }

    #[test]
    fn a_namespace_being_deleted_says_what_holds_it() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        node(&st, "n", true, json!([]));
        st.write_async(|g| {
            api::create(g, obj::res("namespaces"), "", json!({"metadata": {"name": "going"}})).unwrap();
            api::create(g, obj::res("configmaps"), "going", json!({"metadata": {"name": "held", "finalizers": ["example.com/x"]}})).unwrap();
            api::create(g, obj::res("secrets"), "going", json!({"metadata": {"name": "plain"}})).unwrap();
            // An aggregated API that does not answer.
            api::create(g, obj::res("apiservices"), "", json!({"metadata": {"name": "v1beta1.metrics.k8s.io"},
                "spec": {"group": "metrics.k8s.io", "version": "v1beta1", "service": {"namespace": "kube-system", "name": "metrics-server"}},
                "status": {"conditions": [{"type": "Available", "status": "False", "reason": "MissingEndpoints"}]}})).unwrap();
        });
        for p in ["a", "b"] {
            st.write_async(|g| {
                let mut v = api::create(g, obj::res("pods"), "going", json!({"metadata": {"name": p}, "spec": {"nodeName": "n", "containers": [{"name": "c", "image": "i"}]}})).unwrap().value();
                v["status"]["phase"] = json!("Running");
                g.put(&key("pods", "going", p), v);
            });
        }
        pump(&mut c);
        st.write_async(|g| drop(api::delete(g, obj::res("namespaces"), "namespaces//going", &DelOpts::default()).unwrap()));
        pump(&mut c);
        c.namespace("going");
        pump(&mut c);
        // The pods terminate on their node, gracefully: the rest waits for them. Two ConfigMaps:
        // the test's, held by its finalizer, and kube-root-ca.crt, published in every namespace
        // even without a CA (and not put back once the namespace is going).
        let conds = conditions_of(&st, "going");
        assert_eq!(conds["NamespaceContentRemaining"], ("True".into(), "SomeResourcesRemain".into(),
            "Some resources are remaining: configmaps. has 2 resource instances, pods. has 2 resource instances, secrets. has 1 resource instances, serviceaccounts. has 1 resource instances".into()), "{conds:?}");
        assert_eq!(conds["NamespaceFinalizersRemaining"], ("True".into(), "SomeFinalizersRemain".into(),
            "Some content in the namespace has finalizers remaining: example.com/x in 1 resource instances".into()));
        assert_eq!(conds["NamespaceDeletionDiscoveryFailure"].0, "True");
        assert!(conds["NamespaceDeletionDiscoveryFailure"].2.contains("metrics.k8s.io/v1beta1"), "{conds:?}");
        assert_eq!(conds["NamespaceDeletionContentFailure"], ("False".into(), "ContentDeleted".into(), "All content successfully deleted, may be waiting on finalization".into()));
        assert_eq!(conds["NamespaceDeletionGroupVersionParsingFailure"].0, "False");
        // The node confirms the pods' end; the rest is deleted, the finalizer holds one.
        st.write_async(|g| {
            for p in ["a", "b"] {
                drop(api::delete(g, obj::res("pods"), &key("pods", "going", p), &DelOpts { grace: Some(0), ..Default::default() }));
            }
        });
        pump(&mut c);
        c.namespace("going");
        pump(&mut c);
        let conds = conditions_of(&st, "going");
        assert_eq!(conds["NamespaceContentRemaining"].2, "Some resources are remaining: configmaps. has 1 resource instances", "{conds:?}");
        assert_eq!(conds["NamespaceFinalizersRemaining"].0, "True");
        // Its finalizer done, the namespace goes.
        st.write_async(|g| {
            let k = key("configmaps", "going", "held");
            let mut v = g.value(&k).unwrap();
            v["metadata"]["finalizers"] = json!([]);
            g.put(&k, v);
            drop(api::delete(g, obj::res("configmaps"), &k, &DelOpts::default()));
        });
        pump(&mut c);
        c.namespace("going");
        pump(&mut c);
        c.namespace("going");
        assert!(!st.lock().contains(&key("namespaces", "", "going")));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_failed_deletion_is_a_content_failure() {
        let mut left = std::collections::BTreeMap::new();
        left.insert("widgets.example.com".to_string(), 1);
        let c = super::super::namespace_conditions(&[], &["failed to delete example.com/v1, Resource=widgets: denied".into()], &left, &Default::default());
        let f = c.as_array().unwrap().iter().find(|c| c["type"] == "NamespaceDeletionContentFailure").unwrap();
        assert_eq!(f["status"], "True");
        assert_eq!(f["reason"], "ContentDeletionFailed");
        assert_eq!(f["message"], "Failed to delete all resource types, 1 remaining: failed to delete example.com/v1, Resource=widgets: denied");
        let ok = c.as_array().unwrap().iter().find(|c| c["type"] == "NamespaceFinalizersRemaining").unwrap();
        assert_eq!((ok["status"].as_str(), ok["reason"].as_str()), (Some("False"), Some("ContentHasNoFinalizers")));
    }

    fn exists(st: &crate::store::Store, k: &str) -> Option<Value> {
        st.lock().value(k)
    }

    fn events_about(st: &crate::store::Store, name: &str) -> Vec<(String, String)> {
        st.lock().list("events/default/").map(|(_, o)| o.value()).filter(|e| e["involvedObject"]["name"] == name)
            .map(|e| (s(&e["reason"]).to_string(), s(&e["message"]).to_string())).collect()
    }

    #[test]
    fn a_claim_stays_while_a_pod_uses_it_and_its_volume_is_reclaimed_after() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        node(&st, "n", true, json!([]));
        st.write_async(|g| drop(api::create(g, obj::res("persistentvolumeclaims"), "default", json!({"metadata": {"name": "data"},
            "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "1Gi"}}}})).unwrap()));
        pump(&mut c);
        // Bound by kib's provisioner, both protected.
        let pvc = exists(&st, "persistentvolumeclaims/default/data").unwrap();
        let pv_name = s(&pvc["spec"]["volumeName"]).to_string();
        let pvk = key("persistentvolumes", "", &pv_name);
        assert_eq!(pvc["metadata"]["finalizers"], json!([PVC_PROTECTION]));
        assert_eq!(exists(&st, &pvk).unwrap()["metadata"]["finalizers"], json!([PV_PROTECTION]));
        pod(&st, "db", "n", json!({"spec": {"volumes": [{"name": "d", "persistentVolumeClaim": {"claimName": "data"}}]}}));
        pump(&mut c);
        // The volume deleted first: it stays while it is bound.
        st.write_async(|g| drop(api::delete(g, obj::res("persistentvolumes"), &pvk, &DelOpts::default()).unwrap()));
        st.write_async(|g| drop(api::delete(g, obj::res("persistentvolumeclaims"), "persistentvolumeclaims/default/data", &DelOpts::default()).unwrap()));
        pump(&mut c);
        let now = util::unix();
        c.storage_now(now);
        pump(&mut c);
        assert!(exists(&st, "persistentvolumeclaims/default/data").is_some_and(|v| !v["metadata"]["deletionTimestamp"].is_null()));
        assert!(exists(&st, &pvk).is_some_and(|v| v["status"]["phase"] == "Bound"));
        // The pod ends: the claim goes, its volume is released and, kib's own, deleted.
        st.write_async(|g| drop(api::delete(g, obj::res("pods"), "pods/default/db", &DelOpts { grace: Some(0), ..Default::default() })));
        pump(&mut c);
        c.storage_now(now + 5);
        pump(&mut c);
        assert!(exists(&st, "persistentvolumeclaims/default/data").is_none());
        c.storage_now(now + 10);
        pump(&mut c);
        assert!(exists(&st, &pvk).is_none(), "{:?}", exists(&st, &pvk));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Released, a volume waits for its nodes to remove its data, and goes once none has any.
    #[test]
    fn a_volumes_data_goes_before_the_volume() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        let version = |name: &str, runs: &str| st.write_async(|g| {
            let mut n = g.value(&key("nodes", "", name)).unwrap();
            n["metadata"]["annotations"][crate::volumes::OWN_DIRS] = json!("1.2.3");
            n["status"]["nodeInfo"]["kubeletVersion"] = json!(format!("v1.37.0-kib.{runs}"));
            g.put(&key("nodes", "", name), n);
        });
        // Bound: its volume's name and what it says.
        let bound = |c: &mut Ctl, claim: &str| {
            st.write_async(|g| drop(api::create(g, obj::res("persistentvolumeclaims"), "default", json!({"metadata": {"name": claim},
                "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "1Gi"}}}})).unwrap()));
            pump(c);
            let name = s(&exists(&st, &format!("persistentvolumeclaims/default/{claim}")).unwrap()["spec"]["volumeName"]).to_string();
            (name.clone(), exists(&st, &key("persistentvolumes", "", &name)).unwrap())
        };
        let delete = |k: &str| st.write_async(|g| drop(api::delete(g, obj::res(k.split('/').next().unwrap()), k, &DelOpts::default()).unwrap()));
        let has_data = |pv: &str, on: &str| st.write_async(|g| {
            let mut v = g.value(&key("persistentvolumes", "", pv)).unwrap();
            v["metadata"]["annotations"][DATA_ON] = json!(on);
            g.put(&key("persistentvolumes", "", pv), v);
        });
        let asked = |node: &str| exists(&st, &key("nodes", "", node)).unwrap()["metadata"]["annotations"][TO_REMOVE].clone();
        node(&st, "a", true, json!([]));
        node(&st, "b", true, json!([]));
        version("a", "1.2.3");
        pump(&mut c);

        // One node does not know the volumes' own directories, or no longer (it went back to an
        // older version): the volume is made as before, and its data stays.
        let (old, pv) = bound(&mut c, "old");
        assert_eq!((s(&pv["spec"]["local"]["path"]), &pv["metadata"]["annotations"][DATA_ON]), ("/var/lib/kib/claims/default/old", &Value::Null));
        version("b", "1.2.2");
        pump(&mut c);
        assert_eq!(bound(&mut c, "back").1["spec"]["local"]["path"], "/var/lib/kib/claims/default/back");
        let mut now = util::unix();
        let mut look = |c: &mut Ctl, after: i64| {
            now += after;
            c.storage_now(now);
            pump(c);
        };
        delete("persistentvolumeclaims/default/old");
        look(&mut c, 0); // its protection off
        look(&mut c, 5);
        assert!(exists(&st, &key("persistentvolumes", "", &old)).is_none());
        assert!(asked("a").is_null() && asked("b").is_null());

        // Every node knows: a directory no other volume has, that says who has data in it.
        version("b", "1.2.3");
        pump(&mut c);
        let (name, pv) = bound(&mut c, "db");
        let pvk = key("persistentvolumes", "", &name);
        assert_eq!(pv["spec"]["local"]["path"], json!(format!("/var/lib/kib/claims/default/db_{name}")));
        assert_eq!(pv["metadata"]["annotations"][DATA_ON], "");
        has_data(&name, "a,b,left-the-cluster");
        let (kept, _) = bound(&mut c, "kept");
        has_data(&kept, "a");
        st.write_async(|g| {
            let mut v = g.value(&key("persistentvolumes", "", &kept)).unwrap();
            v["spec"]["persistentVolumeReclaimPolicy"] = json!("Retain");
            g.put(&key("persistentvolumes", "", &kept), v);
        });
        delete("persistentvolumeclaims/default/db");
        delete("persistentvolumeclaims/default/kept");
        look(&mut c, 5);
        look(&mut c, 5);
        // Nothing is asked of a volume that is kept, and the other is there until its data is not:
        // deleted by hand too.
        assert_eq!((asked("a"), asked("b")), (json!(name), json!(name)));
        delete(&pvk);
        look(&mut c, 5);
        assert_eq!(exists(&st, &pvk).unwrap()["status"]["phase"], "Released");
        assert!(events_about(&st, &name).is_empty());
        // A claim made again meanwhile has nothing of it.
        let (again, pv) = bound(&mut c, "db");
        assert_eq!(pv["spec"]["local"]["path"], json!(format!("/var/lib/kib/claims/default/db_{again}")));
        // One node has removed it; the other does not, which is said once.
        has_data(&name, "a,left-the-cluster");
        look(&mut c, 5);
        assert_eq!((asked("a"), asked("b")), (json!(name), Value::Null));
        look(&mut c, PROVISIONER_WAIT);
        look(&mut c, 5);
        let ev = events_about(&st, &name);
        assert!(ev.len() == 1 && ev[0].0 == "DataNotRemoved" && ev[0].1.contains("removed from a:"), "{ev:?}");
        has_data(&name, "left-the-cluster");
        look(&mut c, 5);
        assert!(exists(&st, &pvk).is_none());
        assert!(asked("a").is_null());
        assert_eq!(exists(&st, &key("persistentvolumes", "", &kept)).unwrap()["status"]["phase"], "Released");
        assert_eq!(exists(&st, &key("persistentvolumes", "", &again)).unwrap()["status"]["phase"], "Bound");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn released_volumes_follow_their_reclaim_policy() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        let volume = |name: &str, policy: &str, prov: &str, extra_finalizer: bool| {
            st.write_async(|g| {
                let mut pv = json!({"metadata": {"name": name}, "spec": {"capacity": {"storage": "1Gi"}, "accessModes": ["ReadWriteOnce"],
                    "persistentVolumeReclaimPolicy": policy, "hostPath": {"path": "/tmp/x"},
                    "claimRef": {"namespace": "default", "name": format!("claim-{name}"), "uid": format!("uid-{name}")}}});
                if !prov.is_empty() {
                    pv["metadata"]["annotations"] = json!({"pv.kubernetes.io/provisioned-by": prov});
                }
                if extra_finalizer {
                    pv["metadata"]["finalizers"] = json!(["external-provisioner.volume.kubernetes.io/finalizer"]);
                }
                let mut v = api::create(g, obj::res("persistentvolumes"), "", pv).unwrap().value();
                v["status"] = json!({"phase": "Bound"});
                g.put(&key("persistentvolumes", "", name), v);
            });
        };
        volume("kept", "Retain", "", false);
        volume("orphan", "Delete", "driver.longhorn.io", true);
        volume("manual", "Delete", "", false);
        volume("old", "Recycle", "", false);
        // Pre-bound to a claim not made yet: it waits.
        st.write_async(|g| {
            let mut v = api::create(g, obj::res("persistentvolumes"), "", json!({"metadata": {"name": "prebound"}, "spec": {"capacity": {"storage": "1Gi"},
                "persistentVolumeReclaimPolicy": "Delete", "hostPath": {"path": "/tmp/y"}, "claimRef": {"namespace": "default", "name": "later"}}})).unwrap().value();
            v["status"] = json!({"phase": "Available"});
            g.put("persistentvolumes//prebound", v);
        });
        pump(&mut c);
        let now = util::unix();
        c.storage_now(now);
        pump(&mut c);
        let phase = |n: &str| s(&exists(&st, &key("persistentvolumes", "", n)).unwrap()["status"]["phase"]).to_string();
        assert_eq!(phase("kept"), "Released");
        assert_eq!(phase("orphan"), "Released");
        assert_eq!(phase("manual"), "Failed");
        assert_eq!(phase("old"), "Failed");
        assert_eq!(phase("prebound"), "Available");
        assert_eq!(events_about(&st, "old")[0].0, "VolumeFailedRecycle");
        assert_eq!(events_about(&st, "manual")[0].0, "VolumeFailedDelete");
        // The provisioner gone: said after a minute, once.
        assert!(events_about(&st, "orphan").is_empty());
        c.storage_now(now + PROVISIONER_WAIT);
        c.storage_now(now + PROVISIONER_WAIT + 5);
        pump(&mut c);
        let ev = events_about(&st, "orphan");
        assert_eq!(ev.len(), 1, "{ev:?}");
        assert_eq!(ev[0].0, "ProvisionerMissing");
        assert!(ev[0].1.contains("driver.longhorn.io"), "{ev:?}");
        assert_eq!(exists(&st, "persistentvolumes//orphan").unwrap()["status"]["reason"], "ProvisionerMissing");
        // A retained volume deleted by hand goes: released, nothing protects it any more.
        st.write_async(|g| drop(api::delete(g, obj::res("persistentvolumes"), "persistentvolumes//kept", &DelOpts::default()).unwrap()));
        pump(&mut c);
        c.storage_now(now + 100);
        pump(&mut c);
        assert!(exists(&st, "persistentvolumes//kept").is_none());
        // With its provisioner back, nothing more is said of it.
        st.write_async(|g| drop(api::create(g, obj::res("csidrivers"), "", json!({"metadata": {"name": "driver.longhorn.io"}, "spec": {}})).unwrap()));
        c.storage_now(now + 200);
        pump(&mut c);
        assert_eq!(events_about(&st, "orphan").len(), 1);
        let _ = std::fs::remove_dir_all(dir);
    }
}
