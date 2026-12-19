//! CustomResourceDefinitions: the custom kinds kib serves, from the CRDs in the store, and
//! the CRDs' status (names accepted, established, stored versions); a CRD being deleted
//! takes its objects with it first (the customresourcecleanup finalizer).
use super::Ctl;
use crate::obj::{self, s, Custom, Res};
use serde_json::{json, Value};

pub const FINALIZER: &str = "customresourcecleanup.apiextensions.k8s.io";

/// The table of custom kinds from the CRDs given: one entry per served version.
pub fn table(crds: &[Value]) -> Vec<Res> {
    let mut out = Vec::new();
    for crd in crds {
        let spec = &crd["spec"];
        let group = s(&spec["group"]);
        let plural = s(&spec["names"]["plural"]);
        let kind = s(&spec["names"]["kind"]);
        if group.is_empty() || plural.is_empty() || kind.is_empty() {
            continue;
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

impl Ctl {
    /// A CRD changed: the custom kinds again, its status, or its cleanup when it is going.
    pub(super) fn crds_changed(&mut self) {
        let crds: Vec<Value> = self.st.lock().list("customresourcedefinitions/").map(|(_, o)| o.value()).collect();
        let live: Vec<Value> = crds.iter().filter(|c| c["metadata"]["deletionTimestamp"].is_null()).cloned().collect();
        obj::set_custom(table(&live));
        for crd in &crds {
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
