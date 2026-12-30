//! The DaemonSet and StatefulSet controllers (apps/v1).
use super::{key, Ctl, Need, Node, Pod};
use crate::api::{self, DelOpts};
use crate::obj::{self, s};
use crate::util;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;

/// What kube-controller-manager adds to every DaemonSet pod: its pods stay on nodes that
/// are not ready, unreachable, under pressure or cordoned.
fn daemon_tolerations(spec: &mut Value) {
    if !spec["tolerations"].is_array() {
        spec["tolerations"] = json!([]);
    }
    let host_network = spec["hostNetwork"] == true;
    let have: Vec<(String, String)> = spec["tolerations"].as_array().into_iter().flatten().map(|t| (s(&t["key"]).to_string(), s(&t["effect"]).to_string())).collect();
    let mut add = |k: &str, effect: &str| {
        if !have.iter().any(|(hk, he)| hk == k && he == effect) {
            if let Some(t) = spec["tolerations"].as_array_mut() {
                t.push(json!({"key": k, "operator": "Exists", "effect": effect}));
            }
        }
    };
    add("node.kubernetes.io/not-ready", "NoExecute");
    add("node.kubernetes.io/unreachable", "NoExecute");
    add("node.kubernetes.io/disk-pressure", "NoSchedule");
    add("node.kubernetes.io/memory-pressure", "NoSchedule");
    add("node.kubernetes.io/pid-pressure", "NoSchedule");
    add("node.kubernetes.io/unschedulable", "NoSchedule");
    if host_network {
        add("node.kubernetes.io/network-unavailable", "NoSchedule");
    }
}

/// A template's revision: the hash its pods are labelled with.
/// A pod template as Go's typed encoding writes it: the fields it always writes, even empty
/// (metadata.creationTimestamp, each container's resources).
fn go_shape(t: &mut Value) {
    if !t["metadata"].is_object() {
        t["metadata"] = json!({});
    }
    for list in ["initContainers", "containers", "ephemeralContainers"] {
        for c in t["spec"][list].as_array_mut().into_iter().flatten() {
            if !c["resources"].is_object() {
                c["resources"] = json!({});
            }
        }
    }
}

/// A template without its empty parts (null, {}, []): two of the same content compare equal
/// however they were written (protobuf drops what JSON may keep).
fn bare(v: &Value) -> Value {
    match v {
        Value::Object(m) => Value::Object(m.iter().filter(|(k, _)| *k != "$patch").map(|(k, x)| (k.clone(), bare(x)))
            .filter(|(_, x)| !(x.is_null() || x.as_object().map_or(false, |o| o.is_empty()) || x.as_array().map_or(false, |a| a.is_empty()))).collect()),
        Value::Array(a) => Value::Array(a.iter().map(bare).collect()),
        x => x.clone(),
    }
}

pub fn template_hash(template: &Value) -> String {
    util::hex(&util::sha1(template.to_string().as_bytes())[..5])
}

/// Whether a DaemonSet pod belongs on the node: its selector, affinity and taints (readiness aside).
fn daemon_fits(name: &str, n: &Node, need: &Need) -> bool {
    need.selector.iter().all(|(k, v)| n.labels.get(*k).map(String::as_str) == Some(*v))
        && need.terms.map_or(true, |t| super::node_terms_match(t, name, &n.labels))
        && n.taints.iter().all(|t| !matches!(s(&t["effect"]), "NoSchedule" | "NoExecute") || need.tolerates(t))
}

impl Ctl {
    /// A DaemonSet: one pod on every node it fits, of its current template; failed pods replaced,
    /// old ones rolled over `maxUnavailable` at a time.
    pub(super) fn daemonset(&mut self, k: &str) {
        let Some(ds) = self.st.lock().value(k) else { return };
        if !ds["metadata"]["deletionTimestamp"].is_null() {
            return;
        }
        let (ns, name) = obj::split_key(k);
        let (ns, name) = (ns.to_string(), name.to_string());
        let uid = s(&ds["metadata"]["uid"]).to_string();
        let mut template = ds["spec"]["template"].clone();
        daemon_tolerations(&mut template["spec"]);
        let hash = self.revision_hash(&ns, &name, &uid, &ds["spec"]["template"]);
        self.revision(&ns, &name, &uid, "DaemonSet", &hash, &ds["spec"]["template"]);
        let need_src = template.clone();
        let need = Need::of(&need_src);
        let mut by_node: HashMap<String, Vec<(Arc<str>, Pod)>> = HashMap::new();
        for (pk, p) in self.owned_pods(&uid) {
            by_node.entry(p.node.as_deref().map(String::from).unwrap_or_default()).or_default().push((pk, p.clone()));
        }
        let wanted: Vec<String> = self.nodes.iter().filter(|(n, node)| daemon_fits(n, node, &need)).map(|(n, _)| n.clone()).collect();
        let mut to_delete: Vec<Arc<str>> = Vec::new();
        let mut to_create: Vec<String> = Vec::new();
        let mut misscheduled = 0;
        let max_unavailable = obj::int_or_percent(&ds["spec"]["updateStrategy"]["rollingUpdate"]["maxUnavailable"], wanted.len() as i64, true).max(1);
        let rolling = ds["spec"]["updateStrategy"]["type"] != "OnDelete";
        let mut unavailable = 0i64;
        let (mut current, mut ready, mut updated) = (0, 0, 0);
        for node in &wanted {
            let pods = by_node.remove(node).unwrap_or_default();
            let live: Vec<&(Arc<str>, Pod)> = pods.iter().filter(|(_, p)| p.active()).collect();
            // Failed pods go, and are made again.
            for (pk, p) in &pods {
                if p.phase == super::Phase::Done && !p.deleting {
                    to_delete.push(pk.clone());
                }
            }
            match live.len() {
                0 => {
                    // The last one gone first, not only told to go: two pods of a DaemonSet never
                    // share a node (nor its host ports, its sockets, its data directory).
                    if !pods.iter().any(|(_, p)| p.deleting) {
                        to_create.push(node.clone());
                    }
                    unavailable += 1;
                }
                _ => {
                    current += 1;
                    for (pk, _) in live.iter().skip(1) {
                        to_delete.push(pk.clone()); // one per node
                    }
                    let (pk, p) = live[0];
                    if p.ready {
                        ready += 1;
                    } else {
                        unavailable += 1;
                    }
                    if self.pod_hash(pk).as_deref() == Some(hash.as_str()) {
                        updated += 1;
                    } else if rolling && !p.ready {
                        // An outdated pod that is unavailable anyway goes at once (a roll back
                        // from an image that never ran, say): it takes nothing from the budget.
                        to_delete.push(pk.clone());
                    } else if rolling && unavailable < max_unavailable && p.ready {
                        to_delete.push(pk.clone());
                        unavailable += 1;
                    }
                }
            }
        }
        // Pods on nodes the DaemonSet no longer fits.
        for (_, pods) in by_node {
            for (pk, p) in pods {
                if p.active() {
                    misscheduled += 1;
                    to_delete.push(pk);
                }
            }
        }
        for pk in &to_delete {
            self.remove(pk, &DelOpts::default());
        }
        if !to_create.is_empty() {
            let gen = ds["metadata"]["generation"].as_i64().unwrap_or(1);
            let st = self.st.clone();
            let failed = std::cell::RefCell::new(None::<String>);
            let made: Vec<(Arc<str>, Value)> = st.write_async(|g| {
                to_create.iter().filter_map(|node| {
                    // The others are the same pod: refused too.
                    if failed.borrow().is_some() {
                        return None;
                    }
                    let mut pod = json!({"metadata": {"generateName": format!("{name}-"), "labels": template["metadata"]["labels"], "annotations": template["metadata"]["annotations"],
                        "ownerReferences": [{"apiVersion": "apps/v1", "kind": "DaemonSet", "name": name, "uid": uid, "controller": true, "blockOwnerDeletion": true}]},
                        "spec": template["spec"]});
                    if !pod["metadata"]["labels"].is_object() {
                        pod["metadata"]["labels"] = json!({});
                    }
                    pod["metadata"]["labels"]["controller-revision-hash"] = json!(hash);
                    pod["metadata"]["labels"]["pod-template-generation"] = json!(gen.to_string());
                    // Placed by the scheduler, on this node only.
                    let field = json!({"key": "metadata.name", "operator": "In", "values": [node]});
                    let terms = &mut pod["spec"]["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]["nodeSelectorTerms"];
                    match terms.as_array_mut().filter(|t| !t.is_empty()) {
                        Some(list) => {
                            for t in list {
                                t["matchFields"] = json!([field.clone()]);
                            }
                        }
                        None => *terms = json!([{"matchFields": [field]}]),
                    }
                    match api::create(g, obj::res("pods"), &ns, pod) {
                        Ok(o) => {
                            let v = o.value();
                            Some((Arc::from(obj::key_of(obj::res("pods"), &v)), v))
                        }
                        Err((_, e)) => {
                            *failed.borrow_mut() = Some(s(&e["message"]).to_string());
                            None
                        }
                    }
                }).collect()
            });
            for (pk, v) in made {
                self.observe_own(&pk, &v, true);
            }
            if let Some(why) = failed.into_inner() {
                self.refused(k, &ds, "DaemonSet", "apps/v1", &why);
            }
        }
        let desired = wanted.len() as i64;
        let status = json!({"currentNumberScheduled": current, "desiredNumberScheduled": desired, "numberMisscheduled": misscheduled,
            "numberReady": ready, "numberAvailable": ready, "numberUnavailable": (desired - ready).max(0), "updatedNumberScheduled": updated,
            "observedGeneration": ds["metadata"]["generation"]});
        let mut status = status;
        for z in ["numberAvailable", "numberUnavailable", "updatedNumberScheduled"] {
            if status[z] == 0 {
                status.as_object_mut().map(|m| m.remove(z));
            }
        }
        self.write_status(k, &ds, status);
    }

    /// The revision label of a pod.
    pub(super) fn pod_hash(&self, pk: &str) -> Option<String> {
        self.pods.get(pk).and_then(|p| p.label("controller-revision-hash").map(String::from))
    }

    /// Sets a workload's status when it changed.
    pub(super) fn write_status(&self, k: &str, cur: &Value, status: Value) {
        let mut merged = cur["status"].clone();
        if !merged.is_object() {
            merged = json!({});
        }
        let conditions = merged["conditions"].clone();
        let mut next = status;
        if conditions.is_array() && next["conditions"].is_null() {
            next["conditions"] = conditions;
        }
        if cur["status"] != next {
            let st = self.st.clone();
            let k = k.to_string();
            st.write_async(|g| {
                if let Some(mut v) = g.value(&k) {
                    v["status"] = next;
                    g.put(&k, v);
                }
            });
        }
    }

    /// The ControllerRevision of a template: made once per hash, numbered after the others.
    /// The revision of a template: an earlier one of the same content when there is one (a roll
    /// back goes back to it), else a new one by the template's hash.
    pub(super) fn revision_hash(&self, ns: &str, name: &str, uid: &str, template: &Value) -> String {
        let fresh = template_hash(template);
        let want = bare(template);
        let g = self.st.lock();
        if g.contains(&key("controllerrevisions", ns, &format!("{name}-{fresh}"))) {
            return fresh;
        }
        let found = g.list(&format!("controllerrevisions/{ns}/{name}-")).map(|(_, o)| o.value())
            .find(|r| r["metadata"]["ownerReferences"][0]["uid"] == uid && bare(&r["data"]["spec"]["template"]) == want)
            .and_then(|r| s(&r["metadata"]["name"]).strip_prefix(&format!("{name}-")).map(String::from));
        found.unwrap_or(fresh)
    }

    pub(super) fn revision(&self, ns: &str, owner: &str, uid: &str, kind: &str, hash: &str, template: &Value) {
        let rk = key("controllerrevisions", ns, &format!("{owner}-{hash}"));
        let st = self.st.clone();
        st.write_async(|g| {
            if g.contains(&rk) {
                return;
            }
            // The next revision: one past the highest of its owner's (some may have been deleted).
            let n = g.list(&format!("controllerrevisions/{ns}/")).filter(|(_, o)| o.raw.contains(uid))
                .filter_map(|(_, o)| o.value()["revision"].as_i64()).max().unwrap_or(0) + 1;
            // A DaemonSet's revision holds its template as the patch the DaemonSet controller
            // writes ({"spec":{"template":{..., "$patch":"replace"}}}, as Go encodes it), which
            // clients compare byte for byte.
            let mut template = template.clone();
            if kind == "DaemonSet" {
                if !crate::proto::go_normalize(&mut template, "apps/v1", "DaemonSet", &["spec", "template"]) {
                    go_shape(&mut template);
                }
                template["$patch"] = json!("replace");
            }
            // Labelled as its pods are (the template's labels), and by its hash.
            let mut labels = template["metadata"]["labels"].as_object().cloned().unwrap_or_default();
            labels.insert("controller-revision-hash".into(), json!(hash));
            let rev = json!({"metadata": {"name": format!("{owner}-{hash}"), "labels": labels,
                "ownerReferences": [{"apiVersion": "apps/v1", "kind": kind, "name": owner, "uid": uid, "controller": true, "blockOwnerDeletion": true}]},
                "data": {"spec": {"template": template}}, "revision": n});
            let _ = api::create(g, obj::res("controllerrevisions"), ns, rev);
        });
    }
}


/// The opt-in to KEP-4650's in-place update of a StatefulSet's claims, as an annotation (the
/// API's schema has no `spec.volumeClaimUpdatePolicy` yet: a strict client would refuse the
/// field), or the field itself when it was stored.
pub const CLAIM_UPDATE_POLICY: &str = "kib.io/volume-claim-update-policy";

fn claims_in_place(ss: &Value) -> bool {
    ss["metadata"]["annotations"][CLAIM_UPDATE_POLICY] == "InPlace" || ss["spec"]["volumeClaimUpdatePolicy"] == "InPlace"
}

/// Brings a StatefulSet's claim to its template, in place: the labels and annotations the
/// template names, and a larger storage request when its class allows expansion (the
/// external resizer then grows the volume). A claim is never shrunk. What could not be done,
/// as the reason and message of a condition.
fn update_claim(g: &mut crate::store::Inner, pk: &str, tmpl: &Value) -> Option<(&'static str, String)> {
    let mut pvc = g.value(pk)?;
    if !pvc["metadata"]["deletionTimestamp"].is_null() {
        return None;
    }
    let mut changed = false;
    for field in ["labels", "annotations"] {
        for (k, v) in tmpl["metadata"][field].as_object().into_iter().flatten() {
            if pvc["metadata"][field][k] != *v {
                if !pvc["metadata"][field].is_object() {
                    pvc["metadata"][field] = json!({});
                }
                pvc["metadata"][field][k] = v.clone();
                changed = true;
            }
        }
    }
    let want_q = &tmpl["spec"]["resources"]["requests"]["storage"];
    let have_q = &pvc["spec"]["resources"]["requests"]["storage"].clone();
    let mut blocked = None;
    if let (Some(want), Some(have)) = (obj::quantity(want_q), obj::quantity(have_q)) {
        let name = obj::split_key(pk).1;
        if want < have {
            blocked = Some(("ShrinkNotSupported", format!("claim {name} requests {}: a claim is not shrunk to {}", s(have_q), s(want_q))));
        } else if want > have {
            // Its class: a claim bound before kib wrote it there has its volume's.
            let its = obj::class_of(&pvc).map(String::from).or_else(|| g.value(&super::key("persistentvolumes", "", s(&pvc["spec"]["volumeName"]))).map(|pv| super::claims::class_of(&pv).into()));
            let class = its.as_ref().and_then(|c| g.value(&super::key("storageclasses", "", c)));
            if class.as_ref().map_or(false, |c| c["allowVolumeExpansion"] == true) {
                pvc["spec"]["resources"]["requests"]["storage"] = want_q.clone();
                changed = true;
                info!("{pk}: storage request {} to {}", s(have_q), s(want_q));
            } else {
                let c = its.unwrap_or_default();
                blocked = Some(("ExpansionNotAllowed", format!("claim {name} cannot grow to {}: its StorageClass {c} does not allow volume expansion", s(want_q))));
            }
        }
    }
    if changed {
        g.put(pk, pvc);
    }
    blocked
}

impl Ctl {
    /// A StatefulSet: pods `name-0` to `name-(n-1)`, made in order (each once the ones before are
    /// ready) or all at once, removed from the highest; rolled over from the highest ordinal down
    /// to the partition, one at a time; a PersistentVolumeClaim per claim template and pod.
    pub(super) fn statefulset(&mut self, k: &str) {
        let Some(ss) = self.st.lock().value(k) else { return };
        if !ss["metadata"]["deletionTimestamp"].is_null() {
            return;
        }
        let (ns, name) = obj::split_key(k);
        let (ns, name) = (ns.to_string(), name.to_string());
        let uid = s(&ss["metadata"]["uid"]).to_string();
        let spec = &ss["spec"];
        let replicas = spec["replicas"].as_i64().unwrap_or(1).max(0) as usize;
        let parallel = spec["podManagementPolicy"] == "Parallel";
        let hash = self.revision_hash(&ns, &name, &uid, &spec["template"]);
        self.revision(&ns, &name, &uid, "StatefulSet", &hash, &spec["template"]);
        let partition = spec["updateStrategy"]["rollingUpdate"]["partition"].as_i64().unwrap_or(0).max(0) as usize;
        let rolling = spec["updateStrategy"]["type"] != "OnDelete";
        // Its pods by ordinal.
        let mut by_ord: HashMap<usize, (Arc<str>, Pod)> = HashMap::new();
        let mut strays: Vec<Arc<str>> = Vec::new();
        for (pk, p) in self.owned_pods(&uid) {
            let pname = obj::split_key(&pk).1;
            match pname.strip_prefix(&format!("{name}-")).and_then(|o| o.parse::<usize>().ok()) {
                Some(o) => drop(by_ord.insert(o, (pk.clone(), p.clone()))),
                None => strays.push(pk.clone()),
            }
        }
        let mut to_delete: Vec<Arc<str>> = strays;
        let mut to_create: Vec<usize> = Vec::new();
        let healthy = |p: &Pod| p.active() && p.ready && p.phase == super::Phase::Running;
        // Up: in order, each only once all the ones before run and are ready (or all at once).
        for o in 0..replicas {
            match by_ord.get(&o) {
                None => {
                    to_create.push(o);
                    if !parallel {
                        break;
                    }
                }
                Some((pk, p)) => {
                    if p.phase == super::Phase::Done && !p.deleting {
                        to_delete.push(pk.clone()); // failed: made again
                        if !parallel {
                            break;
                        }
                    } else if !parallel && !healthy(p) {
                        break;
                    }
                }
            }
        }
        // Down: the highest ordinals first, one at a time unless parallel.
        let mut extra: Vec<usize> = by_ord.keys().copied().filter(|o| *o >= replicas).collect();
        extra.sort_unstable_by(|a, b| b.cmp(a));
        let all_up = (0..replicas).all(|o| by_ord.get(&o).map_or(false, |(_, p)| healthy(p)));
        // OrderedReady scales down only while every pod there is healthy, as the controller's
        // monotonic update: an unhealthy one halts it.
        let none_unhealthy = by_ord.values().all(|(_, p)| p.deleting || healthy(p));
        if !extra.is_empty() && (parallel || (all_up && none_unhealthy)) {
            let busy = by_ord.values().any(|(_, p)| p.deleting);
            for o in extra.iter().take(if parallel { extra.len() } else if busy { 0 } else { 1 }) {
                if let Some((pk, _)) = by_ord.get(o) {
                    to_delete.push(pk.clone());
                }
            }
        }
        // Rolling update: from the highest ordinal down to the partition, one at a time.
        if rolling && to_create.is_empty() && extra.is_empty() && all_up {
            for o in (partition..replicas).rev() {
                if let Some((pk, _)) = by_ord.get(&o) {
                    if self.pod_hash(pk).as_deref() != Some(format!("{name}-{hash}").as_str()) {
                        to_delete.push(pk.clone());
                        break;
                    }
                }
            }
        }
        for pk in &to_delete {
            self.remove(pk, &DelOpts::default());
        }
        if !to_create.is_empty() {
            let t = spec["template"].clone();
            // Below the partition, a pod made again is of the current revision, not the update's.
            let update_rev = format!("{name}-{hash}");
            let current = s(&ss["status"]["currentRevision"]).to_string();
            let old_t = (rolling && partition > 0 && !current.is_empty() && current != update_rev)
                .then(|| self.st.lock().value(&key("controllerrevisions", &ns, &current)))
                .flatten()
                .map(|r| r["data"]["spec"]["template"].clone())
                .filter(Value::is_object);
            let claims = spec["volumeClaimTemplates"].as_array().cloned().unwrap_or_default();
            let service = s(&spec["serviceName"]).to_string();
            let st = self.st.clone();
            let taken = std::cell::Cell::new(false);
            let failed = std::cell::RefCell::new(None::<String>);
            let made: Vec<(Arc<str>, Value)> = st.write_async(|g| {
                to_create.iter().filter_map(|o| {
                    if failed.borrow().is_some() {
                        return None;
                    }
                    let (t, rev) = match &old_t {
                        Some(ot) if *o < partition => (ot, current.as_str()),
                        _ => (&t, update_rev.as_str()),
                    };
                    let pname = format!("{name}-{o}");
                    let mut pod = json!({"metadata": {"name": pname, "labels": t["metadata"]["labels"], "annotations": t["metadata"]["annotations"],
                        "ownerReferences": [{"apiVersion": "apps/v1", "kind": "StatefulSet", "name": name, "uid": uid, "controller": true, "blockOwnerDeletion": true}]},
                        "spec": t["spec"]});
                    if !pod["metadata"]["labels"].is_object() {
                        pod["metadata"]["labels"] = json!({});
                    }
                    pod["metadata"]["labels"]["controller-revision-hash"] = json!(rev);
                    pod["metadata"]["labels"]["statefulset.kubernetes.io/pod-name"] = json!(pname);
                    pod["metadata"]["labels"]["apps.kubernetes.io/pod-index"] = json!(o.to_string());
                    pod["spec"]["hostname"] = json!(pname);
                    if !service.is_empty() {
                        pod["spec"]["subdomain"] = json!(service);
                    }
                    // A claim per template, kept across the pod's lives, and mounted as such.
                    for c in &claims {
                        let cname = format!("{}-{pname}", s(&c["metadata"]["name"]));
                        if !g.contains(&key("persistentvolumeclaims", &ns, &cname)) {
                            let mut pvc = json!({"metadata": {"name": cname, "labels": t["metadata"]["labels"]}, "spec": c["spec"]});
                            if spec["persistentVolumeClaimRetentionPolicy"]["whenDeleted"] == "Delete" {
                                pvc["metadata"]["ownerReferences"] = json!([{"apiVersion": "apps/v1", "kind": "StatefulSet", "name": name, "uid": uid, "controller": true, "blockOwnerDeletion": true}]);
                            }
                            let _ = api::create(g, obj::res("persistentvolumeclaims"), &ns, pvc);
                        }
                        let vol = json!({"name": c["metadata"]["name"], "persistentVolumeClaim": {"claimName": cname}});
                        if !pod["spec"]["volumes"].is_array() {
                            pod["spec"]["volumes"] = json!([]);
                        }
                        if let Some(v) = pod["spec"]["volumes"].as_array_mut() {
                            v.retain(|x| x["name"] != c["metadata"]["name"]);
                            v.push(vol);
                        }
                    }
                    match api::create(g, obj::res("pods"), &ns, pod) {
                        Ok(o) => {
                            let v = o.value();
                            Some((Arc::from(obj::key_of(obj::res("pods"), &v)), v))
                        }
                        Err((code, e)) => {
                            if code == 409 {
                                taken.set(true);
                            } else {
                                *failed.borrow_mut() = Some(s(&e["message"]).to_string());
                            }
                            None
                        }
                    }
                }).collect()
            });
            // The name is still another's pod (one of a StatefulSet deleted, ending): looked at
            // again by the clock, as its going wakes only its own owner, not this one.
            if taken.get() {
                self.retry_ss.insert(k.to_string());
            }
            if let Some(why) = failed.into_inner() {
                self.refused(k, &ss, "StatefulSet", "apps/v1", &why);
            }
            for (pk, v) in made {
                self.observe_own(&pk, &v, true);
            }
        }
        // KEP-4650's InPlace policy: the claims of the pods there follow their templates.
        let mut blocked: Vec<(&'static str, String)> = Vec::new();
        if claims_in_place(&ss) {
            let claims = spec["volumeClaimTemplates"].as_array().cloned().unwrap_or_default();
            let mut ords: Vec<usize> = by_ord.keys().copied().filter(|o| *o < replicas).collect();
            ords.sort_unstable();
            let st = self.st.clone();
            blocked = st.write_async(|g| {
                claims.iter().flat_map(|c| ords.iter().map(move |o| (c, *o)))
                    .filter_map(|(c, o)| update_claim(g, &key("persistentvolumeclaims", &ns, &format!("{}-{name}-{o}", s(&c["metadata"]["name"]))), c))
                    .collect()
            });
        }
        let pods: Vec<&(Arc<str>, Pod)> = by_ord.values().filter(|(_, p)| p.active()).collect();
        let ready = pods.iter().filter(|(_, p)| p.ready).count();
        let updated = pods.iter().filter(|(pk, _)| self.pod_hash(pk).as_deref() == Some(format!("{name}-{hash}").as_str())).count();
        let current_rev = ss["status"]["currentRevision"].as_str().map(String::from).unwrap_or_else(|| format!("{name}-{hash}"));
        let current_rev = if updated == pods.len() && pods.len() == replicas { format!("{name}-{hash}") } else { current_rev };
        let mut status = json!({"replicas": pods.len(), "readyReplicas": ready, "availableReplicas": ready, "currentReplicas": pods.len() - updated + if current_rev.ends_with(&hash) { updated } else { 0 },
            "updatedReplicas": updated, "currentRevision": current_rev, "updateRevision": format!("{name}-{hash}"),
            "observedGeneration": ss["metadata"]["generation"], "collisionCount": 0});
        for z in ["readyReplicas", "availableReplicas", "currentReplicas", "updatedReplicas"] {
            if status[z] == 0 {
                status.as_object_mut().map(|m| m.remove(z));
            }
        }
        // A condition while a claim cannot follow its template, and an event when it starts.
        const BLOCKED: &str = "VolumeClaimUpdateBlocked";
        let had = ss["status"]["conditions"].as_array().into_iter().flatten().find(|c| c["type"] == BLOCKED).cloned();
        let mut conds: Vec<Value> = ss["status"]["conditions"].as_array().into_iter().flatten().filter(|c| c["type"] != BLOCKED).cloned().collect();
        if let Some((reason, _)) = blocked.first() {
            let message = blocked.iter().map(|(_, m)| m.as_str()).collect::<Vec<_>>().join("; ");
            let since = had.as_ref().filter(|c| c["reason"] == *reason).map(|c| c["lastTransitionTime"].clone()).unwrap_or_else(|| json!(util::now()));
            if had.as_ref().map_or(true, |c| c["message"] != message.as_str()) {
                warn!("statefulset {ns}/{name}: {message}");
                self.event(&ss, "StatefulSet", "apps/v1", reason, &message);
            }
            conds.push(json!({"type": BLOCKED, "status": "True", "reason": reason, "message": message, "lastTransitionTime": since}));
        }
        if had.is_some() || !blocked.is_empty() {
            status["conditions"] = json!(conds);
        }
        self.write_status(k, &ss, status);
    }

    /// A pod a workload could not make (Pod Security, a quota, a namespace being deleted): tried
    /// again on the tick, not in a loop that would starve every other controller. Said in the log
    /// and in an event at the 1st, 2nd, 4th, 8th... time in a row, then every quarter of an hour.
    pub(super) fn refused(&mut self, k: &str, v: &Value, kind: &str, api_version: &str, why: &str) {
        self.recheck.insert(k.to_string());
        let times = self.refused.entry(k.to_string()).or_insert(0);
        *times = times.saturating_add(1);
        if (*times < 512 && times.is_power_of_two()) || *times % 512 == 0 {
            warn!("{}: no pod made: {why}", k);
            self.event(v, kind, api_version, "FailedCreate", &format!("Error creating: {why}"));
        }
    }

    /// A Warning event about an object, from the controllers.
    fn event(&self, v: &Value, kind: &str, api_version: &str, reason: &str, message: &str) {
        let (ns, name) = (s(&v["metadata"]["namespace"]).to_string(), s(&v["metadata"]["name"]).to_string());
        let from = format!("{}-controller", kind.to_ascii_lowercase());
        let ev = json!({"metadata": {"name": format!("{name}.{}", util::hex(&util::random(8)))},
            "involvedObject": {"kind": kind, "namespace": ns, "name": name, "uid": v["metadata"]["uid"], "apiVersion": api_version},
            "reason": reason, "message": message, "type": "Warning", "eventTime": util::now_micro(),
            "reportingComponent": from, "reportingInstance": "kib", "source": {"component": from},
            "count": 1, "firstTimestamp": util::now(), "lastTimestamp": util::now()});
        self.st.clone().write_async(|g| {
            if let Err((_, e)) = api::create(g, obj::res("events"), &ns, ev) {
                debug!("{kind} {ns}/{name}: no event: {}", e["message"]);
            }
        });
    }
}
