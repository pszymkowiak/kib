//! CustomResourceDefinitions: the custom kinds kib serves, from the CRDs in the store, and
//! the CRDs' status (names accepted, established, stored versions); a CRD being deleted
//! takes its objects with it first (the customresourcecleanup finalizer).
use super::Ctl;
use crate::obj::{self, s, Custom, Res};
use crate::store::{Store, O};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

pub const FINALIZER: &str = "customresourcecleanup.apiextensions.k8s.io";

/// The CRDs as they were last read, by their keys, and the kinds of each (none once it is going).
#[derive(Default)]
pub struct Seen(BTreeMap<Arc<str>, (O, &'static [Res])>);

impl Seen {
    /// The CRDs that changed since the last time, parsed: only those are, out of the store's lock.
    /// The table of custom kinds is set again from all of them.
    pub fn refresh(&mut self, st: &Store) -> Vec<Value> {
        let now: Vec<(Arc<str>, O)> = st.lock().list("customresourcedefinitions/").map(|(k, o)| (k.clone(), o.clone())).collect();
        let changed = self.update(now);
        obj::set_custom(self.0.values().flat_map(|(_, kinds)| kinds.iter().copied()).collect());
        changed
    }

    fn update(&mut self, now: Vec<(Arc<str>, O)>) -> Vec<Value> {
        let mut changed = Vec::new();
        let mut before = std::mem::take(&mut self.0);
        for (k, o) in now {
            let kinds = match before.remove(&k) {
                Some((was, kinds)) if crate::store::same(&was, &o) => kinds,
                _ => {
                    let crd = o.value();
                    let kinds = if crd["metadata"]["deletionTimestamp"].is_null() { kinds_of(&crd["spec"]) } else { &[] };
                    changed.push(crd);
                    kinds
                }
            };
            self.0.insert(k, (o, kinds));
        }
        changed
    }
}

/// The kinds a CRD's spec defines, one per served version. They are never freed (a request may
/// hold them for as long as it likes), so they are made once for a spec, whatever else changes:
/// the CRD's status or labels, the other CRDs, or the CRD removed and installed again.
fn kinds_of(spec: &Value) -> &'static [Res] {
    static MADE: Mutex<BTreeMap<[u8; 32], &'static [Res]>> = Mutex::new(BTreeMap::new());
    let id: [u8; 32] = Sha256::digest(spec.to_string()).into();
    MADE.lock().unwrap_or_else(|e| e.into_inner()).entry(id).or_insert_with(|| Box::leak(table(spec).into_boxed_slice()))
}

/// One entry per served version.
fn table(spec: &Value) -> Vec<Res> {
    let mut out = Vec::new();
    let group = s(&spec["group"]);
    let plural = s(&spec["names"]["plural"]);
    let kind = s(&spec["names"]["kind"]);
    if group.is_empty() || plural.is_empty() || kind.is_empty() {
        return out;
    }
    let leak = |x: &str| -> &'static str { Box::leak(x.to_string().into_boxed_str()) };
    let short: Vec<&'static str> = spec["names"]["shortNames"].as_array().into_iter().flatten().map(|n| leak(s(n))).collect();
    let short: &'static [&'static str] = Box::leak(short.into_boxed_slice());
    let storage = spec["versions"].as_array().into_iter().flatten().find(|v| v["storage"] == true).map(|v| s(&v["name"]).to_string()).unwrap_or_default();
    for v in spec["versions"].as_array().into_iter().flatten().filter(|v| v["served"] == true) {
        let sub = &v["subresources"];
        let custom: &'static Custom = Box::leak(Box::new(Custom {
            store: format!("{plural}.{group}"),
            schema: v["schema"]["openAPIV3Schema"].clone(),
            storage: storage.clone(),
            conversion: spec["conversion"].clone(),
            versions: spec["versions"].as_array().map_or(0, Vec::len),
            columns: crate::table::columns_of(&v["additionalPrinterColumns"]),
        }));
        out.push(Res {
            group: leak(group),
            version: leak(s(&v["name"])),
            name: leak(plural),
            kind: leak(kind),
            namespaced: spec["scope"] != "Cluster",
            short,
            status: sub["status"].is_object(),
            scale: sub["scale"].is_object(),
            review: false,
            custom: Some(custom),
        });
    }
    out
}

/// A new CRD's checks and defaults: its names, one storage version, the cleanup finalizer.
pub fn admit(o: &mut Value) -> Result<(), String> {
    let spec = &mut o["spec"];
    let (group, plural, kind) = (s(&spec["group"]).to_string(), s(&spec["names"]["plural"]).to_string(), s(&spec["names"]["kind"]).to_string());
    if group.is_empty() || !group.contains('.') {
        return Err(format!("spec.group: Invalid value: {group:?}: should be a domain with at least one dot"));
    }
    if plural.is_empty() || kind.is_empty() {
        return Err("spec.names.plural and spec.names.kind: Required value".into());
    }
    let name = s(&o["metadata"]["name"]).to_string();
    if name != format!("{plural}.{group}") {
        return Err(format!("metadata.name: Invalid value: {name:?}: must be spec.names.plural+\".\"+spec.group"));
    }
    // Defaulted as the API server does: controllers that set a conversion webhook's service
    // (external-secrets) look for the strategy and skip a CRD whose strategy is None.
    if !o["spec"]["conversion"].is_object() {
        o["spec"]["conversion"] = serde_json::json!({"strategy": "None"});
    }
    if !matches!(s(&o["spec"]["scope"]), "Namespaced" | "Cluster") {
        return Err("spec.scope: Unsupported value: supported values: \"Cluster\", \"Namespaced\"".into());
    }
    // Validation rules: compiled, their fields declared, their estimated cost within limits.
    for v in o["spec"]["versions"].as_array().into_iter().flatten() {
        if v["schema"]["openAPIV3Schema"].is_object() {
            crate::schema::check_rules(&v["schema"]["openAPIV3Schema"], "spec.validation.openAPIV3Schema")?;
        }
    }
    for (i, v) in o["spec"]["versions"].as_array().into_iter().flatten().enumerate() {
        for (j, c) in v["additionalPrinterColumns"].as_array().into_iter().flatten().enumerate() {
            check_column(c).map_err(|e| format!("spec.versions[{i}].additionalPrinterColumns[{j}].{e}"))?;
        }
    }
    let storage = o["spec"]["versions"].as_array().map_or(0, |v| v.iter().filter(|x| x["storage"] == true).count());
    if storage != 1 {
        return Err("spec.versions: Invalid value: must have exactly one version marked as storage version".into());
    }
    let names = &mut o["spec"]["names"];
    if names["singular"].as_str().map_or(true, str::is_empty) {
        names["singular"] = json!(kind.to_lowercase());
    }
    if names["listKind"].as_str().map_or(true, str::is_empty) {
        names["listKind"] = json!(format!("{kind}List"));
    }
    let fin = &mut o["metadata"]["finalizers"];
    if !fin.is_array() {
        *fin = json!([]);
    }
    if let Some(f) = fin.as_array_mut() {
        if !f.iter().any(|x| x == FINALIZER) {
            f.push(json!(FINALIZER));
        }
    }
    o["status"] = json!({});
    Ok(())
}

/// A column of `kubectl get`, as the API server takes it.
fn check_column(c: &Value) -> Result<(), String> {
    const TYPES: &[&str] = &["boolean", "date", "integer", "number", "string"];
    const FORMATS: &[&str] = &["byte", "date", "date-time", "double", "float", "int32", "int64", "password"];
    let (kind, format, path) = (s(&c["type"]), s(&c["format"]), s(&c["jsonPath"]));
    if s(&c["name"]).is_empty() {
        return Err("name: Required value".into());
    }
    if !TYPES.contains(&kind) {
        let what = if kind.is_empty() { "Required value".to_string() } else { format!("Invalid value: {kind:?}") };
        return Err(format!("type: {what}: must be one of {}", TYPES.join(",")));
    }
    if !format.is_empty() && !FORMATS.contains(&format) {
        return Err(format!("format: Invalid value: {format:?}: must be one of {}", FORMATS.join(",")));
    }
    match path.chars().next() {
        None => Err("JSONPath: Required value".into()),
        Some('.') => Ok(()),
        _ => Err(format!("JSONPath: Invalid value: {path:?}: must be a simple json path starting with .")),
    }
}

impl Ctl {
    /// A CRD changed: the custom kinds again, its status, or its cleanup when it is going.
    pub(super) fn crds_changed(&mut self) {
        for crd in &self.crds.refresh(&self.st) {
            let k = obj::key("customresourcedefinitions", "", s(&crd["metadata"]["name"]));
            if !crd["metadata"]["deletionTimestamp"].is_null() {
                self.crd_cleanup(&k, crd);
                continue;
            }
            let storage: Vec<Value> = crd["spec"]["versions"].as_array().into_iter().flatten().filter(|v| v["storage"] == true).map(|v| v["name"].clone()).collect();
            let mut stored: Vec<Value> = crd["status"]["storedVersions"].as_array().cloned().unwrap_or_default();
            for v in storage {
                if !stored.contains(&v) {
                    stored.push(v);
                }
            }
            let now = crate::util::now();
            let cond = |t: &str, reason: &str, msg: &str| {
                let since = crd["status"]["conditions"].as_array().into_iter().flatten().find(|c| c["type"] == t && c["status"] == "True")
                    .and_then(|c| c["lastTransitionTime"].as_str()).unwrap_or(&now).to_string();
                json!({"type": t, "status": "True", "reason": reason, "message": msg, "lastTransitionTime": since})
            };
            let status = json!({"acceptedNames": crd["spec"]["names"], "storedVersions": stored,
                "conditions": [cond("NamesAccepted", "NoConflicts", "no conflicts found"), cond("Established", "InitialNamesAccepted", "the initial names have been accepted")]});
            if crd["status"] != status {
                let st = self.st.clone();
                st.write_async(|g| {
                    if let Some(mut c) = g.value(&k) {
                        c["status"] = status;
                        g.put(&k, c);
                    }
                });
            }
        }
    }

    /// Every object of a CRD being deleted, then the CRD itself.
    fn crd_cleanup(&mut self, k: &str, crd: &Value) {
        let prefix = format!("{}.{}/", s(&crd["spec"]["names"]["plural"]), s(&crd["spec"]["group"]));
        let st = self.st.clone();
        let k = k.to_string();
        st.write_async(|g| {
            let objs: Vec<String> = g.list(&prefix).map(|(k, _)| k.to_string()).collect();
            for o in objs {
                g.del(&o);
            }
            if let Some(mut c) = g.value(&k) {
                if let Some(f) = c["metadata"]["finalizers"].as_array_mut() {
                    f.retain(|x| x != FINALIZER);
                }
                if c["metadata"]["finalizers"].as_array().map_or(true, Vec::is_empty) {
                    g.del(&k);
                } else {
                    g.put(&k, c);
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_column_is_checked_as_the_api_server_does() {
        let of = |c: Value| admit(&mut json!({"metadata": {"name": "ts.t.example.com"}, "spec": {"group": "t.example.com", "scope": "Namespaced", "names": {"plural": "ts", "kind": "T"},
            "versions": [{"name": "v1", "served": true, "storage": true, "additionalPrinterColumns": [{"name": "Age", "type": "date", "jsonPath": ".metadata.creationTimestamp"}, c]}]}}));
        assert_eq!(of(json!({"name": "N", "type": "integer", "format": "int32", "jsonPath": ".spec.n"})), Ok(()));
        for (column, why) in [
            (json!({"type": "string", "jsonPath": ".a"}), "name: Required value"),
            (json!({"name": "N", "jsonPath": ".a"}), "type: Required value: must be one of boolean,date,integer,number,string"),
            (json!({"name": "N", "type": "int", "jsonPath": ".a"}), "type: Invalid value: \"int\": must be one of boolean,date,integer,number,string"),
            (json!({"name": "N", "type": "string", "format": "x", "jsonPath": ".a"}), "format: Invalid value: \"x\": must be one of byte,date,date-time,double,float,int32,int64,password"),
            (json!({"name": "N", "type": "string"}), "JSONPath: Required value"),
            (json!({"name": "N", "type": "string", "jsonPath": "spec.a"}), "JSONPath: Invalid value: \"spec.a\": must be a simple json path starting with ."),
        ] {
            assert_eq!(of(column), Err(format!("spec.versions[0].additionalPrinterColumns[1].{why}")));
        }
    }

    /// A CRD's kinds are made once for its spec: what they were before is never freed, and with
    /// some operators' schemas each round over all of them was tens of megabytes.
    #[test]
    fn a_definition_seen_again_costs_nothing() {
        let d = std::env::temp_dir().join(format!("kib-crd-{}", crate::util::hex(&crate::util::random(6))));
        let st = Store::open(&d, None).unwrap();
        let crd = |name: &str, more: &str| json!({"metadata": {"name": format!("{name}.t.example.com"), "labels": {"l": more}}, "spec": {"group": "t.example.com", "scope": "Namespaced",
            "names": {"plural": name, "kind": "T"}, "versions": [{"name": "v1", "served": true, "storage": true, "schema": {"openAPIV3Schema": {"type": "object"}}}, {"name": "v2", "served": false}]}});
        let put = |o: Value| st.write(|g| drop(g.put(&obj::key("customresourcedefinitions", "", s(&o["metadata"]["name"])), o))).unwrap();
        let mut seen = Seen::default();
        let mut look = || {
            let now = st.lock().list("customresourcedefinitions/").map(|(k, o)| (k.clone(), o.clone())).collect();
            let changed: Vec<String> = seen.update(now).iter().map(|c| s(&c["spec"]["names"]["plural"]).to_string()).collect();
            let kinds: Vec<(&str, &str, *const Custom)> = seen.0.values().flat_map(|(_, k)| k.iter()).map(|r| (r.name, r.version, r.custom.unwrap() as *const Custom)).collect();
            (changed, kinds)
        };
        put(crd("as", "1"));
        put(crd("bs", "1"));
        let (changed, first) = look();
        assert_eq!(changed, ["as", "bs"]);
        assert_eq!(first.iter().map(|k| (k.0, k.1)).collect::<Vec<_>>(), [("as", "v1"), ("bs", "v1")]);
        assert_eq!(look(), (vec![], first.clone()));
        // Its labels or its status: read again, the same kinds.
        put(crd("as", "2"));
        assert_eq!(look(), (vec!["as".to_string()], first.clone()));
        // Its spec, of the same length even: its kinds alone are new.
        let mut other = crd("as", "2");
        other["spec"]["versions"][0]["name"] = json!("v3");
        put(other);
        let (changed, now) = look();
        assert_eq!((changed, now[0].1, now[1]), (vec!["as".to_string()], "v3", first[1]));
        // Going, it is served no more; installed again, it is what it was.
        let mut going = crd("bs", "1");
        going["metadata"]["deletionTimestamp"] = json!("2026-12-22T00:00:00Z");
        put(going);
        assert_eq!(look().1.len(), 1);
        st.write(|g| g.del("customresourcedefinitions//bs.t.example.com")).unwrap();
        assert_eq!(look().0.len(), 0);
        put(crd("bs", "1"));
        assert_eq!(look().1[1], first[1]);
        std::fs::remove_dir_all(&d).unwrap();
    }
}
