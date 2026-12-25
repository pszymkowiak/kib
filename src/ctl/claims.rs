//! Claims and the volumes made for no claim in particular (by hand, or by a provisioner that is
//! not kib's), as kube-controller-manager's PV controller binds them: a claim to the volume it
//! names, else to the one kept for it (`claimRef`), else to the smallest one Available that fits.
use super::{Ctl, Kind};
use crate::api;
use crate::obj::{self, key, s};
use crate::store::Inner;
use crate::util;
use serde_json::{json, Value};
use std::collections::BTreeSet;

/// What is not bound, by what the events say: the volumes (their names) and the claims (their
/// keys). Few at any time, whatever the cluster holds.
#[derive(Default)]
pub(super) struct Unbound {
    volumes: BTreeSet<String>,
    claims: BTreeSet<String>,
}

/// The size a volume has, or a claim asks for.
fn size(q: &Value) -> f64 {
    obj::quantity(&q["storage"]).unwrap_or(0.0)
}

/// Whether the volume is kept for this claim: by its name, and by its uid once it has been bound.
fn is_for(pv: &Value, claim: &Value) -> bool {
    let (r, m) = (&pv["spec"]["claimRef"], &claim["metadata"]);
    r["name"] == m["name"] && r["namespace"] == m["namespace"] && (s(&r["uid"]).is_empty() || r["uid"] == m["uid"])
}

/// A volume's class: none is "", but for one kib made for a claim that said none.
pub(super) fn class_of(pv: &Value) -> &str {
    let its = pv["metadata"]["annotations"]["pv.kubernetes.io/provisioned-by"] == "kib.io/local";
    obj::class_of(pv).unwrap_or(if its { "standard" } else { "" })
}

/// Why the volume cannot hold what the claim asks for, in upstream's words. Its class, which a
/// volume kept for the claim need not have, apart.
fn unfit(pv: &Value, claim: &Value) -> Option<&'static str> {
    let modes = |v: &Value| -> Vec<Value> { v["spec"]["accessModes"].as_array().cloned().unwrap_or_default() };
    let (offered, kind) = (modes(pv), |v: &Value| v["spec"]["volumeMode"].as_str().unwrap_or("Filesystem").to_string());
    if size(&pv["spec"]["capacity"]) < size(&claim["spec"]["resources"]["requests"]) {
        Some("requested PV is too small")
    } else if kind(pv) != kind(claim) {
        Some("incompatible volumeMode")
    } else if !modes(claim).iter().all(|m| offered.contains(m)) {
        Some("incompatible accessMode")
    } else {
        None
    }
}

/// The volume of `among` for a claim of this class that names none.
fn choose<'a>(claim: &Value, class: &str, among: &'a [Value]) -> Option<&'a Value> {
    let selector = &claim["spec"]["selector"];
    let selected = |pv: &Value| !selector.is_object() || obj::selector_reqs(selector).is_some_and(|r| obj::req_matches(&r, |k| pv["metadata"]["labels"][k].as_str()));
    among.iter().filter(|pv| pv["metadata"]["deletionTimestamp"].is_null() && unfit(pv, claim).is_none())
        .filter(|pv| match pv["spec"]["claimRef"].is_object() {
            true => is_for(pv, claim),
            false => pv["status"]["phase"] == "Available" && class_of(pv) == class && selected(pv),
        })
        .min_by(|a, b| {
            let rank = |pv: &Value| (!pv["spec"]["claimRef"].is_object(), size(&pv["spec"]["capacity"]));
            rank(a).partial_cmp(&rank(b)).unwrap_or(std::cmp::Ordering::Equal)
        })
}

/// The claim's volume: the one it names, or the one chosen for it among these. None when there is
/// none, or why it cannot have the one it names (an event's reason and message).
fn find(g: &Inner, claim: &Value, class: &str, among: &[String]) -> Result<Option<Value>, (&'static str, String)> {
    let named = s(&claim["spec"]["volumeName"]);
    if named.is_empty() {
        let among: Vec<Value> = among.iter().filter_map(|n| g.value(&key("persistentvolumes", "", n))).collect();
        return Ok(choose(claim, class, &among).cloned());
    }
    let Some(pv) = g.value(&key("persistentvolumes", "", named)) else { return Err(("FailedBinding", format!("volume \"{named}\" not found."))) };
    if pv["spec"]["claimRef"].is_object() {
        return if is_for(&pv, claim) { Ok(Some(pv)) } else { Err(("FailedBinding", format!("volume \"{named}\" already bound to a different claim."))) };
    }
    let why = unfit(&pv, claim).or((class_of(&pv) != class).then_some("storageClassName does not match"));
    why.map_or(Ok(Some(pv)), |why| Err(("VolumeMismatch", format!("Cannot bind to requested volume \"{named}\": {why}"))))
}

/// Both told of each other, and Bound.
fn bind(g: &mut Inner, k: &str, mut claim: Value, mut pv: Value) {
    let (m, name) = (claim["metadata"].clone(), s(&pv["metadata"]["name"]).to_string());
    info!("persistentvolumeclaim {}/{} bound to {name}", s(&m["namespace"]), s(&m["name"]));
    pv["spec"]["claimRef"] = json!({"apiVersion": "v1", "kind": "PersistentVolumeClaim", "namespace": m["namespace"], "name": m["name"], "uid": m["uid"]});
    pv["status"] = json!({"phase": "Bound"});
    claim["spec"]["volumeName"] = json!(name);
    claim["status"] = json!({"phase": "Bound", "accessModes": pv["spec"]["accessModes"], "capacity": pv["spec"]["capacity"]});
    g.put(&key("persistentvolumes", "", &name), pv);
    g.put(k, claim);
}

/// Why a claim waits, in an event of it.
fn say(g: &mut Inner, claim: &Value, reason: &str, message: &str) {
    let (m, now) = (&claim["metadata"], util::now());
    let ev = json!({"metadata": {"name": format!("{}.{}", s(&m["name"]), util::hex(&util::random(8)))},
        "involvedObject": {"kind": "PersistentVolumeClaim", "namespace": m["namespace"], "name": m["name"], "uid": m["uid"], "apiVersion": "v1"},
        "reason": reason, "message": message, "type": if reason == "VolumeMismatch" { "Warning" } else { "Normal" },
        "source": {"component": "persistentvolume-controller"}, "reportingComponent": "persistentvolume-controller",
        "firstTimestamp": now, "lastTimestamp": now, "count": 1});
    if let Err((_, e)) = api::create(g, obj::res("events"), s(&m["namespace"]), ev) {
        debug!("persistentvolumeclaim {}/{}: no event: {}", s(&m["namespace"]), s(&m["name"]), e["message"]);
    }
}

impl Ctl {
    /// A claim made, changed or gone.
    pub(super) fn observe_claim(&mut self, kind: Kind, k: &str, v: &Value) {
        if kind == Kind::Deleted || v["status"]["phase"] == "Bound" {
            self.unbound.claims.remove(k);
            return;
        }
        self.unbound.claims.insert(k.to_string());
        let among: Vec<String> = self.unbound.volumes.iter().cloned().collect();
        if !self.bind_static(k, &among, true) {
            self.bind_claim(k, v);
        }
    }

    /// A StorageClass made or changed: the claims that wait and say none get it, if it is the default one.
    pub(super) fn observe_class(&mut self) {
        let waiting: Vec<String> = self.unbound.claims.iter().cloned().collect();
        for k in waiting {
            let claim = self.st.lock().value(&k);
            if let Some(c) = claim.filter(|c| obj::class_of(c).is_none()) {
                self.observe_claim(Kind::Modified, &k, &c);
            }
        }
    }

    /// A volume made, changed or gone. One no claim has (any more, its `claimRef` taken off by
    /// hand after a `Retain`) is Available, and tried for the claims that wait.
    pub(super) fn observe_volume(&mut self, kind: Kind, k: &str, v: &Value) {
        let name = s(&v["metadata"]["name"]);
        let phase = s(&v["status"]["phase"]);
        let held = !s(&v["spec"]["claimRef"]["uid"]).is_empty();
        if kind == Kind::Deleted || !v["metadata"]["deletionTimestamp"].is_null() || phase == "Bound" || held && matches!(phase, "Released" | "Failed") {
            self.unbound.volumes.remove(name);
            return;
        }
        if !held && phase != "Available" {
            let (k, rv) = (k.to_string(), v["metadata"]["resourceVersion"].clone());
            self.st.clone().write_async(move |g| {
                if let Some(mut pv) = g.value(&k).filter(|pv| pv["metadata"]["resourceVersion"] == rv) {
                    pv["status"] = json!({"phase": "Available"});
                    g.put(&k, pv);
                }
            });
            return;
        }
        self.unbound.volumes.insert(name.to_string());
        let claims: Vec<String> = self.unbound.claims.iter().cloned().collect();
        let _ = claims.iter().any(|c| self.bind_static(c, &[name.to_string()], false));
    }

    /// Binds a claim to a volume that is there; false when none is for it. `tell`: why, if it
    /// names one or only such a volume can be its own. A claim that says no class is first for a
    /// volume of none, then of the default class: written in it, it comes back here with it.
    fn bind_static(&self, k: &str, among: &[String], tell: bool) -> bool {
        self.st.clone().write_async(|g| {
            let Some(mut claim) = g.value(k).filter(|c| c["status"]["phase"] != "Bound") else { return true };
            let class = obj::class_of(&claim).map(String::from);
            let found = find(g, &claim, class.as_deref().unwrap_or(""), among);
            if let Ok(Some(pv)) = found {
                bind(g, k, claim, pv);
                return true;
            }
            if let Some(c) = (tell && class.is_none()).then(|| api::default_class(g)).flatten() {
                info!("persistentvolumeclaim {k}: of the default class, {}", s(&c["metadata"]["name"]));
                claim["spec"]["storageClassName"] = c["metadata"]["name"].clone();
                g.put(k, claim);
                return true;
            }
            match found {
                Ok(None) if tell && class.unwrap_or_default().is_empty() => say(g, &claim, "FailedBinding", "no persistent volumes available for this claim and no storage class is set"),
                Err((reason, why)) if tell => say(g, &claim, reason, &why),
                _ => {}
            }
            false
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{bench_store, pump};
    use super::*;
    use crate::store::Store;

    fn volume(st: &Store, name: &str, more: Value) {
        let mut pv = json!({"metadata": {"name": name}, "spec": {"capacity": {"storage": "5Gi"}, "accessModes": ["ReadWriteOnce", "ReadOnlyMany"], "persistentVolumeReclaimPolicy": "Retain", "hostPath": {"path": "/x"}}});
        obj::merge(&mut pv, &more, false);
        st.write_async(|g| drop(api::create(g, obj::res("persistentvolumes"), "", pv).unwrap()));
    }

    fn claim(st: &Store, name: &str, more: Value) {
        let mut c = json!({"metadata": {"name": name}, "spec": {"storageClassName": "", "accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "2Gi"}}}});
        obj::merge(&mut c, &more, false);
        st.write_async(|g| drop(api::create(g, obj::res("persistentvolumeclaims"), "default", c).unwrap()));
    }

    /// A claim's phase and volume, a volume's phase and claim.
    fn of_claim(st: &Store, name: &str) -> (String, String) {
        let c = st.get(&key("persistentvolumeclaims", "default", name)).unwrap().value();
        (s(&c["status"]["phase"]).into(), s(&c["spec"]["volumeName"]).into())
    }

    fn of_volume(st: &Store, name: &str) -> (String, String) {
        let v = st.get(&key("persistentvolumes", "", name)).unwrap().value();
        (s(&v["status"]["phase"]).into(), s(&v["spec"]["claimRef"]["name"]).into())
    }

    fn said(st: &Store, name: &str) -> Vec<String> {
        st.lock().list("events/default/").map(|(_, o)| o.value()).filter(|e| e["involvedObject"]["name"] == name).map(|e| format!("{}: {}", s(&e["reason"]), s(&e["message"]))).collect()
    }

    fn pair(a: &str, b: &str) -> (String, String) {
        (a.into(), b.into())
    }

    #[test]
    fn a_claim_is_bound_to_the_volume_it_names() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        for v in ["one", "other", "small"] {
            volume(&st, v, json!({"spec": {"capacity": {"storage": if v == "small" { "1Gi" } else { "5Gi" }}}}));
        }
        volume(&st, "classed", json!({"spec": {"storageClassName": "fast"}}));
        pump(&mut c);
        assert_eq!(of_volume(&st, "one"), pair("Available", ""));
        claim(&st, "a", json!({"spec": {"volumeName": "one"}}));
        pump(&mut c);
        assert_eq!((of_claim(&st, "a"), of_volume(&st, "one")), (pair("Bound", "one"), pair("Bound", "a")));
        let bound = st.get("persistentvolumeclaims/default/a").unwrap().value();
        assert_eq!(bound["status"]["capacity"]["storage"], "5Gi", "the volume's size, not what was asked for");
        assert_eq!(bound["status"]["accessModes"], json!(["ReadWriteOnce", "ReadOnlyMany"]));
        assert_eq!(st.get("persistentvolumes//one").unwrap().value()["spec"]["claimRef"]["uid"], bound["metadata"]["uid"]);
        // One that cannot be: it waits, and says why.
        for (name, more, why) in [
            ("taken", json!({"volumeName": "one"}), "FailedBinding: volume \"one\" already bound to a different claim."),
            ("none", json!({"volumeName": "later"}), "FailedBinding: volume \"later\" not found."),
            ("large", json!({"volumeName": "small"}), "VolumeMismatch: Cannot bind to requested volume \"small\": requested PV is too small"),
            ("many", json!({"volumeName": "other", "accessModes": ["ReadWriteMany"]}), "VolumeMismatch: Cannot bind to requested volume \"other\": incompatible accessMode"),
            ("block", json!({"volumeName": "other", "volumeMode": "Block"}), "VolumeMismatch: Cannot bind to requested volume \"other\": incompatible volumeMode"),
            ("unclassed", json!({"volumeName": "classed"}), "VolumeMismatch: Cannot bind to requested volume \"classed\": storageClassName does not match"),
            ("default", json!({"volumeName": "other", "storageClassName": null}), "VolumeMismatch: Cannot bind to requested volume \"other\": storageClassName does not match"),
        ] {
            claim(&st, name, json!({"spec": more}));
            pump(&mut c);
            assert_eq!(of_claim(&st, name).0, "Pending", "{name}");
            assert_eq!(said(&st, name), [why], "{name}");
        }
        // Its volume made after it.
        volume(&st, "later", json!({}));
        pump(&mut c);
        assert_eq!((of_claim(&st, "none"), of_volume(&st, "later")), (pair("Bound", "later"), pair("Bound", "none")));
        assert_eq!(of_volume(&st, "other"), pair("Available", ""));
        let _ = std::fs::remove_dir_all(dir);
    }

    fn class(st: &Store, name: &str, default: bool) {
        st.write_async(|g| {
            let k = key("storageclasses", "", name);
            let mark = json!({"storageclass.kubernetes.io/is-default-class": default.to_string()});
            match g.value(&k) {
                Some(mut c) => {
                    c["metadata"]["annotations"] = mark;
                    g.put(&k, c);
                }
                None => {
                    let mut c = api::create(g, obj::res("storageclasses"), "", json!({"metadata": {"name": name, "annotations": mark}, "provisioner": "example.com/disk"})).unwrap().value();
                    // Made after `standard`, by more than the second a timestamp counts.
                    c["metadata"]["creationTimestamp"] = json!("2999-01-01T00:00:00Z");
                    g.put(&k, c);
                }
            }
        });
    }

    #[test]
    fn a_claim_that_says_no_class_is_of_the_default_one() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        let none = json!({"spec": {"storageClassName": null}});
        let said_class = |name: &str| st.get(&key("persistentvolumeclaims", "default", name)).unwrap().value()["spec"]["storageClassName"].clone();
        claim(&st, "kib", none.clone());
        assert_eq!(said_class("kib"), "standard", "written when it is made");
        pump(&mut c);
        let kib = of_claim(&st, "kib");
        assert!(kib.0 == "Bound" && kib.1.starts_with("pvc-"), "{kib:?}");
        // No class is the default: it waits, or has a volume of no class.
        class(&st, "standard", false);
        claim(&st, "waits", none.clone());
        pump(&mut c);
        assert_eq!((said_class("waits"), of_claim(&st, "waits")), (Value::Null, pair("Pending", "")));
        assert_eq!(said(&st, "waits"), ["FailedBinding: no persistent volumes available for this claim and no storage class is set"]);
        volume(&st, "free", json!({}));
        pump(&mut c);
        assert_eq!((said_class("waits"), of_claim(&st, "waits")), (Value::Null, pair("Bound", "free")));
        // One becomes the default: the claims that wait and say none get it, and wait for its provisioner.
        claim(&st, "later", none.clone());
        claim(&st, "static", json!({}));
        pump(&mut c);
        class(&st, "mine", true);
        pump(&mut c);
        assert_eq!((said_class("later"), of_claim(&st, "later")), (json!("mine"), pair("Pending", "")));
        assert_eq!((said_class("static"), of_claim(&st, "static")), (json!(""), pair("Pending", "")), "\"\" asks for no class");
        // Two of them: the latest made.
        class(&st, "standard", true);
        claim(&st, "new", none.clone());
        claim(&st, "ours", json!({"spec": {"storageClassName": "standard"}}));
        pump(&mut c);
        assert_eq!((said_class("new"), of_claim(&st, "new")), (json!("mine"), pair("Pending", "")));
        assert_eq!(of_claim(&st, "ours").0, "Bound");
        // What was bound is as it was, for a controller that starts anew too.
        let mut c = Ctl::new(st.clone());
        c.resync();
        pump(&mut c);
        assert_eq!((said_class("kib"), of_claim(&st, "kib"), of_claim(&st, "waits")), (json!("standard"), kib, pair("Bound", "free")));
        // `standard`, taken off, comes back at the next start, but not as a second default.
        let back = |st: &std::sync::Arc<Store>| {
            st.write_async(|g| drop(g.del("storageclasses//standard")));
            super::super::bootstrap(st, None);
            st.get("storageclasses//standard").unwrap().value()["metadata"]["annotations"]["storageclass.kubernetes.io/is-default-class"].clone()
        };
        assert_eq!(back(&st), "false");
        class(&st, "mine", false);
        assert_eq!(back(&st), "true");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_claim_that_names_none_has_the_smallest_volume_that_fits() {
        let (st, dir) = bench_store();
        let mut c = Ctl::new(st.clone());
        c.resync();
        claim(&st, "first", json!({}));
        pump(&mut c);
        assert_eq!(of_claim(&st, "first"), pair("Pending", ""));
        assert_eq!(said(&st, "first"), ["FailedBinding: no persistent volumes available for this claim and no storage class is set"]);
        // None of these is for it: kept for another, of a class, too small, or another provisioner's.
        volume(&st, "kept", json!({"spec": {"claimRef": {"namespace": "default", "name": "second"}}}));
        volume(&st, "classed", json!({"spec": {"storageClassName": "standard"}}));
        volume(&st, "small", json!({"spec": {"capacity": {"storage": "1Gi"}}}));
        volume(&st, "made", json!({"spec": {"claimRef": {"namespace": "default", "name": "first", "uid": "another"}}}));
        pump(&mut c);
        assert_eq!(of_claim(&st, "first").0, "Pending");
        assert_eq!(of_volume(&st, "kept"), pair("Available", "second"));
        volume(&st, "v9", json!({"spec": {"capacity": {"storage": "9Gi"}}}));
        pump(&mut c);
        assert_eq!(of_claim(&st, "first"), pair("Bound", "v9"));
        // The one kept for it, though a smaller one would do; then the smallest; then by labels.
        volume(&st, "v3", json!({"spec": {"capacity": {"storage": "3Gi"}}}));
        volume(&st, "v4", json!({"metadata": {"labels": {"disk": "ssd"}}, "spec": {"capacity": {"storage": "4Gi"}}}));
        volume(&st, "v5", json!({}));
        pump(&mut c);
        claim(&st, "second", json!({}));
        claim(&st, "ssd", json!({"spec": {"selector": {"matchLabels": {"disk": "ssd"}}}}));
        claim(&st, "third", json!({}));
        pump(&mut c);
        assert_eq!((of_claim(&st, "second").1, of_claim(&st, "ssd").1, of_claim(&st, "third").1), ("kept".into(), "v4".into(), "v3".into()));
        // kib's own class: a volume of that class that is there, else one is made.
        claim(&st, "std", json!({"spec": {"storageClassName": null}}));
        claim(&st, "std2", json!({"spec": {"storageClassName": "standard"}}));
        pump(&mut c);
        let (a, b) = (of_claim(&st, "std"), of_claim(&st, "std2"));
        assert_eq!((a.0, b.0), ("Bound".to_string(), "Bound".to_string()));
        assert!(a.1 == "classed" && b.1.starts_with("pvc-"), "{} {}", a.1, b.1);
        // The class is written down, for `kubectl get`: in the claim that named none, in the volume made.
        for k in ["persistentvolumeclaims/default/std".to_string(), key("persistentvolumes", "", &b.1)] {
            assert_eq!(st.get(&k).unwrap().value()["spec"]["storageClassName"], "standard", "{k}");
        }
        // A provisioner's volume, made for this very claim: bound to it.
        claim(&st, "csi", json!({"spec": {"storageClassName": "other"}}));
        let uid = st.get("persistentvolumeclaims/default/csi").unwrap().value()["metadata"]["uid"].clone();
        volume(&st, "pvc-csi", json!({"spec": {"storageClassName": "other", "claimRef": {"namespace": "default", "name": "csi", "uid": uid}}}));
        pump(&mut c);
        assert_eq!((of_claim(&st, "csi"), of_volume(&st, "pvc-csi")), (pair("Bound", "pvc-csi"), pair("Bound", "csi")));
        // A retained volume of kib's given to another claim: its claimRef taken off by hand.
        let own = b.1;
        st.write_async(|g| {
            let mut v = g.value(&key("persistentvolumes", "", &own)).unwrap();
            v["spec"]["persistentVolumeReclaimPolicy"] = json!("Retain");
            g.put(&key("persistentvolumes", "", &own), v);
            let _ = api::delete(g, obj::res("persistentvolumeclaims"), "persistentvolumeclaims/default/std2", &api::DelOpts::default());
        });
        let now = util::unix();
        for i in 0..3 {
            c.storage_now(now + 5 * i);
            pump(&mut c);
        }
        assert_eq!(of_volume(&st, &own), pair("Released", "std2"));
        st.write_async(|g| {
            let mut v = g.value(&key("persistentvolumes", "", &own)).unwrap();
            v["spec"].as_object_mut().unwrap().remove("claimRef");
            g.put(&key("persistentvolumes", "", &own), v);
        });
        c.storage_now(now + 20);
        pump(&mut c);
        assert_eq!(of_volume(&st, &own), pair("Available", ""));
        claim(&st, "heir", json!({"spec": {"storageClassName": null, "volumeName": own}}));
        pump(&mut c);
        assert_eq!((of_claim(&st, "heir"), of_volume(&st, &own)), (pair("Bound", &own), pair("Bound", "heir")));
        // What is bound is bound still for controllers that start anew.
        let mut c = Ctl::new(st.clone());
        c.resync();
        pump(&mut c);
        assert_eq!((of_claim(&st, "third").1, of_volume(&st, "v5")), ("v3".into(), pair("Available", "")));
        let _ = std::fs::remove_dir_all(dir);
    }
}
