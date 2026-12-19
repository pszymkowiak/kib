//! Rollouts on a change of configuration (kubernetes#22368): a Deployment, StatefulSet or
//! DaemonSet annotated `kib.io/rollout-on-config-change: "true"` gets in its pod template the
//! hash of the ConfigMaps and Secrets its pods refer to (`kib.io/config-hash`), so a change of
//! their data is a change of its template: an ordinary rollout, by its own strategy.
use super::Ctl;
use crate::obj::{self, key, s};
use crate::util;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

/// The workload's opt-in, in its own metadata.
pub const OPT_IN: &str = "kib.io/rollout-on-config-change";
/// The hash, in its pod template's annotations.
pub const HASH: &str = "kib.io/config-hash";

/// What the index keeps of a workload that opted in.
pub(super) struct User {
    /// The keys of the ConfigMaps and Secrets its template refers to.
    refs: BTreeSet<String>,
    /// The hash its template had, or was given, last.
    hash: String,
}

/// The keys of the ConfigMaps and Secrets a pod spec refers to: volumes (projected ones
/// included), env and envFrom of every container.
pub fn refs(spec: &Value, ns: &str) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let mut add = |res: &str, name: &Value| {
        if let Some(n) = name.as_str().filter(|n| !n.is_empty()) {
            out.insert(key(res, ns, n));
        }
    };
    for v in spec["volumes"].as_array().into_iter().flatten() {
        add("configmaps", &v["configMap"]["name"]);
        add("secrets", &v["secret"]["secretName"]);
        for p in v["projected"]["sources"].as_array().into_iter().flatten() {
            add("configmaps", &p["configMap"]["name"]);
            add("secrets", &p["secret"]["name"]);
        }
    }
    for list in ["initContainers", "containers", "ephemeralContainers"] {
        for c in spec[list].as_array().into_iter().flatten() {
            for e in c["env"].as_array().into_iter().flatten() {
                add("configmaps", &e["valueFrom"]["configMapKeyRef"]["name"]);
                add("secrets", &e["valueFrom"]["secretKeyRef"]["name"]);
            }
            for e in c["envFrom"].as_array().into_iter().flatten() {
                add("configmaps", &e["configMapRef"]["name"]);
                add("secrets", &e["secretRef"]["name"]);
            }
        }
    }
    out
}

/// The hash of the data of the objects named, in a stable order; one that is not there
/// (an optional reference, or one the pods wait for) counts as absent.
pub fn hash(refs: &BTreeSet<String>, get: impl Fn(&str) -> Option<Value>) -> String {
    let mut text = String::new();
    for k in refs {
        text.push_str(k);
        text.push('\0');
        match get(k) {
            // (Sorted by key: the hash does not follow the order the data was written in.)
            Some(o) => {
                let data: BTreeMap<&String, &Value> = o["data"].as_object().into_iter().flatten().collect();
                let binary: BTreeMap<&String, &Value> = o["binaryData"].as_object().into_iter().flatten().collect();
                text.push_str(&json!([data, binary]).to_string());
            }
            None => text.push('-'),
        }
        text.push('\0');
    }
    util::hex(&util::sha1(text.as_bytes())[..8])
}

fn opted_in(v: &Value) -> bool {
    v["metadata"]["annotations"][OPT_IN] == "true"
}

impl Ctl {
    /// A change of a Deployment, StatefulSet or DaemonSet: indexed by the configuration it
    /// refers to when it opted in; looked at when what it refers to or its hash changed
    /// (not on each of its status writes).
    pub(super) fn observe_config_user(&mut self, k: &str, v: &Value, gone: bool) {
        let refs = (!gone && opted_in(v)).then(|| refs(&v["spec"]["template"]["spec"], obj::split_key(k).0));
        let had = self.cfg_users.get(k);
        let now_hash = s(&v["spec"]["template"]["metadata"]["annotations"][HASH]);
        let changed = match (&refs, had) {
            (None, None) => return,
            (Some(r), Some(u)) => *r != u.refs || now_hash != u.hash,
            _ => true,
        };
        if !changed {
            return;
        }
        if let Some(old) = self.cfg_users.remove(k) {
            for c in &old.refs {
                if let Some(set) = self.cfg_index.get_mut(c) {
                    set.remove(k);
                    if set.is_empty() {
                        self.cfg_index.remove(c);
                    }
                }
            }
        }
        if let Some(refs) = refs {
            for c in &refs {
                self.cfg_index.entry(c.clone()).or_default().insert(k.to_string());
            }
            self.cfg_users.insert(k.to_string(), User { refs, hash: now_hash.to_string() });
            self.dirty_cfg.insert(k.to_string());
        }
    }

    /// A ConfigMap or Secret changed: the workloads that refer to it look again.
    pub(super) fn observe_config(&mut self, k: &str) {
        if let Some(set) = self.cfg_index.get(k) {
            self.dirty_cfg.extend(set.iter().cloned());
        }
    }

    /// A workload's hash computed again, and written into its template when it changed: its
    /// own controller then rolls it out as any change of its template.
    pub(super) fn config_hash(&mut self, k: &str) {
        let Some(u) = self.cfg_users.get(k) else { return };
        let fresh = {
            let g = self.st.lock();
            hash(&u.refs, |c| g.value(c))
        };
        // A workload that refers to nothing has nothing to roll out on: no hash is added.
        if fresh == u.hash || (u.refs.is_empty() && u.hash.is_empty()) {
            return;
        }
        let k2 = k.to_string();
        let f = fresh.clone();
        let wrote = self.st.clone().write_async(move |g| {
            let Some(mut v) = g.value(&k2) else { return false };
            if !opted_in(&v) || !v["metadata"]["deletionTimestamp"].is_null() || v["spec"]["template"]["metadata"]["annotations"][HASH] == f.as_str() {
                return false;
            }
            let t = &mut v["spec"]["template"];
            if !t["metadata"].is_object() {
                t["metadata"] = json!({});
            }
            if !t["metadata"]["annotations"].is_object() {
                t["metadata"]["annotations"] = json!({});
            }
            t["metadata"]["annotations"][HASH] = json!(f);
            // A new template: a new generation, as the API server gives it.
            v["metadata"]["generation"] = json!(v["metadata"]["generation"].as_i64().unwrap_or(1) + 1);
            g.put(&k2, v);
            true
        });
        if wrote {
            info!("{k}: configuration hash {fresh}: rolled out");
        }
        if let Some(u) = self.cfg_users.get_mut(k) {
            u.hash = fresh;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_configuration_a_pod_spec_refers_to() {
        let spec = json!({
            "volumes": [{"name": "a", "configMap": {"name": "cm-vol"}}, {"name": "b", "secret": {"secretName": "sec-vol"}},
                {"name": "c", "projected": {"sources": [{"configMap": {"name": "cm-proj"}}, {"secret": {"name": "sec-proj"}}, {"serviceAccountToken": {"path": "t"}}]}},
                {"name": "d", "emptyDir": {}}],
            "initContainers": [{"name": "i", "envFrom": [{"configMapRef": {"name": "cm-from"}}, {"secretRef": {"name": "sec-from"}}]}],
            "containers": [{"name": "c", "env": [{"name": "X", "valueFrom": {"configMapKeyRef": {"name": "cm-key", "key": "x"}}},
                {"name": "Y", "valueFrom": {"secretKeyRef": {"name": "sec-key", "key": "y", "optional": true}}}, {"name": "Z", "value": "z"},
                {"name": "F", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}}]}]});
        let got: Vec<String> = refs(&spec, "ns").into_iter().collect();
        assert_eq!(got, ["configmaps/ns/cm-from", "configmaps/ns/cm-key", "configmaps/ns/cm-proj", "configmaps/ns/cm-vol",
            "secrets/ns/sec-from", "secrets/ns/sec-key", "secrets/ns/sec-proj", "secrets/ns/sec-vol"]);
        assert!(refs(&json!({"containers": [{"name": "c"}]}), "ns").is_empty());
    }

    #[test]
    fn the_hash_follows_the_data_alone() {
        let r: BTreeSet<String> = ["configmaps/ns/a".to_string(), "secrets/ns/b".to_string()].into_iter().collect();
        let a = json!({"metadata": {"name": "a", "resourceVersion": "1"}, "data": {"x": "1", "y": "2"}});
        let a_reordered = json!({"metadata": {"name": "a", "resourceVersion": "9", "labels": {"l": "v"}}, "data": {"y": "2", "x": "1"}});
        let a_changed = json!({"metadata": {"name": "a"}, "data": {"x": "1", "y": "3"}});
        let b = json!({"data": {"k": "dg=="}});
        let of = |a: &Value, b: Option<&Value>| hash(&r, |k| if k.ends_with("/a") { Some(a.clone()) } else { b.cloned() });
        let base = of(&a, Some(&b));
        assert_eq!(base.len(), 16);
        // Its metadata and the order of its data change nothing.
        assert_eq!(of(&a_reordered, Some(&b)), base);
        assert_ne!(of(&a_changed, Some(&b)), base);
        // Absent is not the same as empty, and is stable.
        assert_ne!(of(&a, None), base);
        assert_eq!(of(&a, None), of(&a, None));
        assert_ne!(of(&a, None), of(&a, Some(&json!({}))));
    }
}
