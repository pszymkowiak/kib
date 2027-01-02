//! What kib knows about Kubernetes objects: the kinds it serves, selectors,
//! the patch formats, and the defaults and checks the API server applies
//! when an object is created.
use crate::util;
use serde_json::{json, Value};
use std::collections::HashMap;

#[derive(Clone, Copy)]
pub struct Res {
    pub group: &'static str,
    pub version: &'static str,
    pub name: &'static str,
    pub kind: &'static str,
    pub namespaced: bool,
    pub short: &'static [&'static str],
    /// Has a status subresource: writes to the object leave its status alone, and the reverse.
    pub status: bool,
    pub scale: bool,
    /// Made to be answered, never stored: access and token reviews.
    pub review: bool,
    /// A custom resource: its CRD's version (schema, subresources) and where it is stored.
    pub custom: Option<&'static Custom>,
}

/// What a CustomResourceDefinition says of one served version of its resource.
pub struct Custom {
    /// `<plural>.<group>`: the store prefix every version shares.
    pub store: String,
    /// The version's openAPIV3Schema.
    pub schema: Value,
    /// The version objects are stored in, and the CRD's spec.conversion.
    pub storage: String,
    pub conversion: Value,
    /// How many versions the CRD has: with more than one, what is stored may be of any of them.
    pub versions: usize,
    /// What `kubectl get` shows of it beside its name (additionalPrinterColumns).
    pub columns: Vec<crate::table::Column>,
}

const fn r(group: &'static str, name: &'static str, kind: &'static str, namespaced: bool, short: &'static [&'static str], status: bool) -> Res {
    Res { group, version: "v1", name, kind, namespaced, short, status, scale: false, review: false, custom: None }
}

/// Every kind kib stores. Keys in the store start with `name`, so names are unique here.
pub const RES: &[Res] = &[
    r("", "namespaces", "Namespace", false, &["ns"], true),
    r("", "nodes", "Node", false, &["no"], true),
    r("", "componentstatuses", "ComponentStatus", false, &["cs"], false),
    r("", "pods", "Pod", true, &["po"], true),
    r("", "services", "Service", true, &["svc"], true),
    r("", "endpoints", "Endpoints", true, &["ep"], false),
    r("", "configmaps", "ConfigMap", true, &["cm"], false),
    r("", "secrets", "Secret", true, &[], false),
    r("", "serviceaccounts", "ServiceAccount", true, &["sa"], false),
    r("", "events", "Event", true, &["ev"], false),
    Res { scale: true, ..r("apps", "deployments", "Deployment", true, &["deploy"], true) },
    Res { scale: true, ..r("apps", "replicasets", "ReplicaSet", true, &["rs"], true) },
    r("coordination.k8s.io", "leases", "Lease", true, &[], false),
    // The rest of Kubernetes' built-in kinds: stored and served like the others (CRUD, watch,
    // selectors, patches, status), with controllers where kib has them.
    r("", "limitranges", "LimitRange", true, &["limits"], false),
    r("", "persistentvolumeclaims", "PersistentVolumeClaim", true, &["pvc"], true),
    r("", "persistentvolumes", "PersistentVolume", false, &["pv"], true),
    r("", "podtemplates", "PodTemplate", true, &[], false),
    Res { scale: true, ..r("", "replicationcontrollers", "ReplicationController", true, &["rc"], true) },
    r("", "resourcequotas", "ResourceQuota", true, &["quota"], true),
    r("apps", "controllerrevisions", "ControllerRevision", true, &[], false),
    r("apps", "daemonsets", "DaemonSet", true, &["ds"], true),
    Res { scale: true, ..r("apps", "statefulsets", "StatefulSet", true, &["sts"], true) },
    r("batch", "jobs", "Job", true, &[], true),
    r("batch", "cronjobs", "CronJob", true, &["cj"], true),
    Res { version: "v2", ..r("autoscaling", "horizontalpodautoscalers", "HorizontalPodAutoscaler", true, &["hpa"], true) },
    Res { version: "v1", ..r("autoscaling", "horizontalpodautoscalers", "HorizontalPodAutoscaler", true, &["hpa"], true) },
    r("policy", "poddisruptionbudgets", "PodDisruptionBudget", true, &["pdb"], true),
    r("networking.k8s.io", "ingresses", "Ingress", true, &["ing"], true),
    r("networking.k8s.io", "ingressclasses", "IngressClass", false, &[], false),
    r("networking.k8s.io", "networkpolicies", "NetworkPolicy", true, &["netpol"], false),
    r("networking.k8s.io", "servicecidrs", "ServiceCIDR", false, &[], true),
    r("networking.k8s.io", "ipaddresses", "IPAddress", false, &["ip"], false),
    r("discovery.k8s.io", "endpointslices", "EndpointSlice", true, &[], false),
    r("rbac.authorization.k8s.io", "roles", "Role", true, &[], false),
    r("rbac.authorization.k8s.io", "rolebindings", "RoleBinding", true, &[], false),
    r("rbac.authorization.k8s.io", "clusterroles", "ClusterRole", false, &[], false),
    r("rbac.authorization.k8s.io", "clusterrolebindings", "ClusterRoleBinding", false, &[], false),
    r("storage.k8s.io", "storageclasses", "StorageClass", false, &["sc"], false),
    r("storage.k8s.io", "volumeattachments", "VolumeAttachment", false, &[], true),
    r("storage.k8s.io", "csidrivers", "CSIDriver", false, &[], false),
    r("storage.k8s.io", "csinodes", "CSINode", false, &[], false),
    r("storage.k8s.io", "csistoragecapacities", "CSIStorageCapacity", true, &[], false),
    r("scheduling.k8s.io", "priorityclasses", "PriorityClass", false, &["pc"], false),
    // Workload-aware scheduling (KEP-4671, alpha): PodGroups the scheduler places whole.
    Res { version: "v1alpha3", ..r("scheduling.k8s.io", "workloads", "Workload", true, &[], false) },
    Res { version: "v1alpha3", ..r("scheduling.k8s.io", "podgroups", "PodGroup", true, &[], true) },
    r("node.k8s.io", "runtimeclasses", "RuntimeClass", false, &[], false),
    r("certificates.k8s.io", "certificatesigningrequests", "CertificateSigningRequest", false, &["csr"], true),
    r("certificates.k8s.io", "clustertrustbundles", "ClusterTrustBundle", false, &[], false),
    r("certificates.k8s.io", "podcertificaterequests", "PodCertificateRequest", true, &[], true),
    r("admissionregistration.k8s.io", "validatingwebhookconfigurations", "ValidatingWebhookConfiguration", false, &[], false),
    r("admissionregistration.k8s.io", "mutatingwebhookconfigurations", "MutatingWebhookConfiguration", false, &[], false),
    r("admissionregistration.k8s.io", "validatingadmissionpolicies", "ValidatingAdmissionPolicy", false, &[], true),
    r("admissionregistration.k8s.io", "validatingadmissionpolicybindings", "ValidatingAdmissionPolicyBinding", false, &[], false),
    r("admissionregistration.k8s.io", "mutatingadmissionpolicies", "MutatingAdmissionPolicy", false, &[], false),
    r("admissionregistration.k8s.io", "mutatingadmissionpolicybindings", "MutatingAdmissionPolicyBinding", false, &[], false),
    r("storage.k8s.io", "volumeattributesclasses", "VolumeAttributesClass", false, &["vac"], false),
    r("resource.k8s.io", "resourceclaims", "ResourceClaim", true, &[], true),
    r("resource.k8s.io", "resourceclaimtemplates", "ResourceClaimTemplate", true, &[], false),
    r("resource.k8s.io", "resourceslices", "ResourceSlice", false, &[], false),
    r("resource.k8s.io", "deviceclasses", "DeviceClass", false, &[], false),
    r("resource.k8s.io", "devicetaintrules", "DeviceTaintRule", false, &[], true),
    r("storagemigration.k8s.io", "storageversionmigrations", "StorageVersionMigration", false, &[], true),
    r("flowcontrol.apiserver.k8s.io", "flowschemas", "FlowSchema", false, &[], true),
    r("flowcontrol.apiserver.k8s.io", "prioritylevelconfigurations", "PriorityLevelConfiguration", false, &[], true),
    r("apiregistration.k8s.io", "apiservices", "APIService", false, &[], true),
    r("apiextensions.k8s.io", "customresourcedefinitions", "CustomResourceDefinition", false, &["crd", "crds"], true),
    r("events.k8s.io", "events", "Event", true, &[], false),
    Res { review: true, ..r("authorization.k8s.io", "subjectaccessreviews", "SubjectAccessReview", false, &[], false) },
    Res { review: true, ..r("authorization.k8s.io", "selfsubjectaccessreviews", "SelfSubjectAccessReview", false, &[], false) },
    Res { review: true, ..r("authorization.k8s.io", "localsubjectaccessreviews", "LocalSubjectAccessReview", true, &[], false) },
    Res { review: true, ..r("authorization.k8s.io", "selfsubjectrulesreviews", "SelfSubjectRulesReview", false, &[], false) },
    Res { review: true, ..r("authentication.k8s.io", "tokenreviews", "TokenReview", false, &[], false) },
    Res { review: true, ..r("authentication.k8s.io", "selfsubjectreviews", "SelfSubjectReview", false, &[], false) },
];

impl Res {
    /// Where its objects sit in the store: its plural (events of events.k8s.io are the core
    /// ones, stored once, as the API server keeps them; see `event_to_v1`).
    /// What is particular to a built-in kind goes by this, not by `name`: a custom resource may
    /// have the same plural (Knative's services, Volcano's jobs).
    pub fn store(&self) -> &str {
        match self.custom {
            Some(c) => &c.store,
            None => self.name,
        }
    }

    pub fn gv(&self) -> std::borrow::Cow<'static, str> {
        if self.group.is_empty() {
            std::borrow::Cow::Borrowed(self.version)
        } else {
            std::borrow::Cow::Owned(format!("{}/{}", self.group, self.version))
        }
    }
}

/// The custom resources, one per served version of each CRD; rebuilt when CRDs change. Old
/// tables are leaked rather than freed, as requests may still hold them: small ones, whose
/// entries (the schemas) are made once for each definition (ctl/crd.rs), and only when they differ.
static CUSTOM: std::sync::RwLock<&'static [Res]> = std::sync::RwLock::new(&[]);

pub fn set_custom(list: Vec<Res>) {
    let same = |a: &Res, b: &Res| matches!((a.custom, b.custom), (Some(a), Some(b)) if std::ptr::eq(a, b));
    let now = custom();
    if now.len() == list.len() && now.iter().zip(&list).all(|(a, b)| same(a, b)) {
        return;
    }
    let leaked: &'static [Res] = Box::leak(list.into_boxed_slice());
    *CUSTOM.write().unwrap_or_else(|e| e.into_inner()) = leaked;
}

pub fn custom() -> &'static [Res] {
    *CUSTOM.read().unwrap_or_else(|e| e.into_inner())
}

/// Every kind served: the built-in ones, then the custom ones.
pub fn all() -> impl Iterator<Item = &'static Res> {
    RES.iter().chain(custom().iter())
}

/// The kind served at `group`/`version` under `plural`.
pub fn lookup(group: &str, version: &str, plural: &str) -> Option<&'static Res> {
    RES.iter().find(|r| r.group == group && r.name == plural && r.version == version)
        .or_else(|| RES.iter().find(|r| r.group == group && r.name == plural && version.is_empty()))
        .or_else(|| custom().iter().find(|r| r.group == group && r.name == plural && r.version == version))
}

pub fn res(name: &str) -> &'static Res {
    all().find(|r| r.store() == name).expect("known resource")
}


/// The versions a group is served at (several for a CRD), the preferred first.
pub fn group_versions(group: &str) -> Vec<&'static str> {
    let mut v: Vec<&'static str> = Vec::new();
    for r in all().filter(|r| r.group == group) {
        if !v.contains(&r.version) {
            v.push(r.version);
        }
    }
    v
}

/// The API groups, each once, in the table's order.
pub fn groups() -> Vec<&'static str> {
    let mut g: Vec<&str> = Vec::new();
    for r in all().filter(|r| !r.group.is_empty()) {
        if !g.contains(&r.group) {
            g.push(r.group);
        }
    }
    g
}

pub fn key(res: &str, ns: &str, name: &str) -> String {
    format!("{res}/{ns}/{name}")
}

/// Calls `f` with `"{res}/{ns}/{name}"` formatted on the stack when it fits, avoiding a heap allocation.
pub fn with_key<R>(res: &str, ns: &str, name: &str, f: impl FnOnce(&str) -> R) -> R {
    let need = res.len() + ns.len() + name.len() + 2;
    if need <= 256 {
        let mut buf = [0u8; 256];
        let mut at = 0;
        buf[at..at + res.len()].copy_from_slice(res.as_bytes());
        at += res.len();
        buf[at] = b'/';
        at += 1;
        buf[at..at + ns.len()].copy_from_slice(ns.as_bytes());
        at += ns.len();
        buf[at] = b'/';
        at += 1;
        buf[at..at + name.len()].copy_from_slice(name.as_bytes());
        at += name.len();
        let s = unsafe { std::str::from_utf8_unchecked(&buf[..at]) };
        f(s)
    } else {
        let k = key(res, ns, name);
        f(&k)
    }
}

/// Namespace and name back out of a key.
pub fn split_key(key: &str) -> (&str, &str) {
    let mut it = key.splitn(3, '/').skip(1);
    (it.next().unwrap_or(""), it.next().unwrap_or(""))
}

pub fn key_of(res: &Res, v: &Value) -> String {
    let ns = if res.namespaced { v["metadata"]["namespace"].as_str().unwrap_or("default") } else { "" };
    key(res.store(), ns, v["metadata"]["name"].as_str().unwrap_or(""))
}

/// The items of a list field, if it is there; unlike `v[k]`, does not add the field.
pub fn items_mut<'a>(v: &'a mut Value, k: &str) -> impl Iterator<Item = &'a mut Value> {
    v.get_mut(k).and_then(Value::as_array_mut).into_iter().flatten()
}

pub fn s<'a>(v: &'a Value) -> &'a str {
    v.as_str().unwrap_or("")
}

// ---------------------------------------------------------------- storage classes

/// The StorageClass a claim or a volume says, by its annotation of old first; none when it says
/// nothing ("" is a claim's way to ask for no class).
pub fn class_of(o: &Value) -> Option<&str> {
    o["metadata"]["annotations"]["volume.beta.kubernetes.io/storage-class"].as_str().or(o["spec"]["storageClassName"].as_str())
}

/// The default StorageClass, for the claims that say none: of those marked so the latest made,
/// then the first by name, as the API server chooses.
pub fn default_class(classes: &[Value]) -> Option<&Value> {
    let marked = |c: &&Value| ["storageclass.kubernetes.io/is-default-class", "storageclass.beta.kubernetes.io/is-default-class"].iter().any(|a| c["metadata"]["annotations"][*a] == "true");
    let made = |c: &Value| util::epoch(s(&c["metadata"]["creationTimestamp"]));
    classes.iter().filter(marked).min_by_key(|c| (-made(c), s(&c["metadata"]["name"])))
}

// ---------------------------------------------------------------- selectors

#[derive(Debug, Clone, PartialEq)]
pub enum Req {
    Eq(String, String),
    Ne(String, String),
    In(String, Vec<String>),
    NotIn(String, Vec<String>),
    Exists(String),
    Absent(String),
}

/// A label selector as written in a query: `a=b,c!=d,e in (f,g),!h`.
pub fn parse_labels(sel: &str) -> Result<Vec<Req>, String> {
    let mut out = Vec::new();
    let mut parts = Vec::new();
    let (mut depth, mut start) = (0, 0);
    for (i, c) in sel.char_indices() {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => {
                parts.push(&sel[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&sel[start..]);
    for p in parts.into_iter().map(str::trim).filter(|p| !p.is_empty()) {
        let set = |rest: &str| -> Result<Vec<String>, String> {
            let inner = rest.trim().strip_prefix('(').and_then(|x| x.strip_suffix(')')).ok_or(format!("bad set in selector: {p}"))?;
            Ok(inner.split(',').map(|x| x.trim().to_string()).filter(|x| !x.is_empty()).collect())
        };
        let req = if let Some(k) = p.strip_prefix('!') {
            Req::Absent(k.trim().to_string())
        } else if let Some((k, v)) = p.split_once("!=") {
            Req::Ne(k.trim().into(), v.trim().into())
        } else if let Some((k, v)) = p.split_once("==").or_else(|| p.split_once('=')) {
            Req::Eq(k.trim().into(), v.trim().into())
        } else if let Some((k, rest)) = p.split_once(" notin ") {
            Req::NotIn(k.trim().into(), set(rest)?)
        } else if let Some((k, rest)) = p.split_once(" in ") {
            Req::In(k.trim().into(), set(rest)?)
        } else if p.chars().all(|c| c.is_ascii_alphanumeric() || "-_./".contains(c)) {
            Req::Exists(p.to_string())
        } else {
            return Err(format!("unable to parse requirement: {p}"));
        };
        out.push(req);
    }
    Ok(out)
}

/// Whether the labels `get` gives satisfy every requirement; a label may be given as it is
/// kept (`&str`), with no copy made of it.
pub fn req_matches<S: AsRef<str>>(reqs: &[Req], get: impl Fn(&str) -> Option<S>) -> bool {
    let is = |k: &str, v: &str| get(k).is_some_and(|x| x.as_ref() == v);
    let among = |k: &str, vs: &[String]| get(k).is_some_and(|x| vs.iter().any(|v| v == x.as_ref()));
    reqs.iter().all(|r| match r {
        Req::Eq(k, v) => is(k, v),
        Req::Ne(k, v) => !is(k, v),
        Req::In(k, vs) => among(k, vs),
        Req::NotIn(k, vs) => !among(k, vs),
        Req::Exists(k) => get(k).is_some(),
        Req::Absent(k) => get(k).is_none(),
    })
}

pub fn labels_match(o: &Value, reqs: &[Req]) -> bool {
    let labels = &o["metadata"]["labels"];
    req_matches(reqs, |k| labels[k].as_str())
}

/// The structured selector of a Deployment, ReplicaSet or Service, as requirements.
pub fn selector_reqs(sel: &Value) -> Option<Vec<Req>> {
    let mut out = Vec::new();
    let labels = if sel["matchLabels"].is_object() || sel["matchExpressions"].is_array() { &sel["matchLabels"] } else { sel };
    for (k, v) in labels.as_object().into_iter().flatten() {
        out.push(Req::Eq(k.clone(), s(v).to_string()));
    }
    for e in sel["matchExpressions"].as_array().into_iter().flatten() {
        let k = s(&e["key"]).to_string();
        let vals: Vec<String> = e["values"].as_array().into_iter().flatten().map(|v| s(v).to_string()).collect();
        out.push(match s(&e["operator"]) {
            "In" => Req::In(k, vals),
            "NotIn" => Req::NotIn(k, vals),
            "Exists" => Req::Exists(k),
            "DoesNotExist" => Req::Absent(k),
            _ => return None,
        });
    }
    Some(out)
}

/// A field selector: `metadata.name=x,spec.nodeName!=y`.
pub fn parse_fields(sel: &str) -> Vec<(String, String, bool)> {
    sel.split(',').map(str::trim).filter(|t| !t.is_empty()).map(|t| match t.split_once("!=") {
        Some((k, v)) => (k.trim().to_string(), v.trim().to_string(), false),
        None => {
            let (k, v) = t.split_once("==").or_else(|| t.split_once('=')).unwrap_or((t, ""));
            (k.trim().to_string(), v.trim().to_string(), true)
        }
    }).collect()
}

pub fn field<'a>(o: &'a Value, path: &str) -> &'a Value {
    path.split('.').fold(o, |o, part| &o[part])
}

/// What a JSON text has at a path, as far as a field selector looks at it.
#[derive(Debug, Clone, PartialEq)]
pub enum Leaf<'a> {
    /// Null, or nothing there.
    Null,
    Bool(bool),
    Number(serde_json::Number),
    Str(std::borrow::Cow<'a, str>),
    /// A list or an object.
    Other,
}

impl Leaf<'_> {
    /// Its text if it is a string, as `s` of a value.
    pub fn text(&self) -> &str {
        match self {
            Leaf::Str(t) => t,
            _ => "",
        }
    }

    fn of(v: &Value) -> Leaf<'static> {
        match v {
            Value::Null => Leaf::Null,
            Value::Bool(b) => Leaf::Bool(*b),
            Value::Number(n) => Leaf::Number(n.clone()),
            Value::String(t) => Leaf::Str(t.clone().into()),
            _ => Leaf::Other,
        }
    }
}

/// What the JSON text `raw` has at each of the dotted `paths`: what `field` finds there in
/// the text parsed whole, read in one pass that builds nothing (strings are borrowed from
/// the text, the rest is skipped over). Null all over for a text that is not JSON, as
/// `Obj::value`. For selectors on fields, matched against every object of a list or a watch.
pub fn pluck<'a, 'p>(raw: &'a str, paths: impl Iterator<Item = &'p str>) -> Vec<Leaf<'a>> {
    let want: Vec<(usize, &str)> = paths.enumerate().collect();
    let mut out = vec![Leaf::Null; want.len()];
    let mut de = serde_json::Deserializer::from_str(raw);
    let read = serde::de::DeserializeSeed::deserialize(Pluck { want: &want, out: &mut out }, &mut de);
    if read.is_err() || de.end().is_err() {
        out.fill(Leaf::Null);
    }
    out
}

/// A string of a JSON text: borrowed from it when it has no escapes (serde's own `Cow` always
/// copies), for the keys of objects that are only looked at.
pub struct Text;

impl<'de> serde::de::DeserializeSeed<'de> for Text {
    type Value = std::borrow::Cow<'de, str>;
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        d.deserialize_str(self)
    }
}

impl<'de> serde::de::Visitor<'de> for Text {
    type Value = std::borrow::Cow<'de, str>;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a string")
    }
    fn visit_borrowed_str<E>(self, t: &'de str) -> Result<Self::Value, E> {
        Ok(std::borrow::Cow::Borrowed(t))
    }
    fn visit_str<E>(self, t: &str) -> Result<Self::Value, E> {
        Ok(std::borrow::Cow::Owned(t.to_string()))
    }
}

/// The value where the paths of `want` start, each with the place its leaf goes to in `out`.
/// Only an object's fields lead anywhere: anything else leaves the leaves as they are, null.
struct Pluck<'w, 'o, 'de> {
    want: &'w [(usize, &'w str)],
    out: &'o mut [Leaf<'de>],
}

impl<'de> serde::de::DeserializeSeed<'de> for Pluck<'_, '_, 'de> {
    type Value = ();
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> serde::de::Visitor<'de> for Pluck<'_, '_, 'de> {
    type Value = ();
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("JSON")
    }
    fn visit_bool<E>(self, _: bool) -> Result<(), E> {
        Ok(())
    }
    fn visit_i64<E>(self, _: i64) -> Result<(), E> {
        Ok(())
    }
    fn visit_u64<E>(self, _: u64) -> Result<(), E> {
        Ok(())
    }
    fn visit_f64<E>(self, _: f64) -> Result<(), E> {
        Ok(())
    }
    fn visit_str<E>(self, _: &str) -> Result<(), E> {
        Ok(())
    }
    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
        Ok(())
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        while let Some(key) = map.next_key_seed(Text)? {
            // The paths through this field: whether one ends here, and the others, each without it.
            let (mut ends, mut on) = (false, Vec::new());
            for (slot, p) in self.want {
                // Most fields are on no path: told apart by their first letter.
                if key.as_bytes().first().is_some_and(|c| p.as_bytes().first() != Some(c)) {
                    continue;
                }
                match p.strip_prefix(&*key) {
                    Some("") => ends = true,
                    Some(rest) if rest.starts_with('.') => on.push((*slot, &rest[1..])),
                    _ => {}
                }
            }
            // A path's part has no dot in it: a field with one is on no path.
            if (ends || !on.is_empty()) && key.contains('.') {
                (ends, on) = (false, Vec::new());
            }
            // A field given twice counts as given last: what the first one led to is forgotten.
            for (slot, _) in &on {
                self.out[*slot] = Leaf::Null;
            }
            match (ends, on.is_empty()) {
                (false, true) => drop(map.next_value::<serde::de::IgnoredAny>()?),
                (false, false) => map.next_value_seed(Pluck { want: &on, out: &mut *self.out })?,
                (true, true) => {
                    let leaf = map.next_value_seed(LeafOf)?;
                    for (slot, _) in self.want.iter().filter(|(_, p)| *p == key) {
                        self.out[*slot] = leaf.clone();
                    }
                }
                // Wanted itself and for what is in it: read whole, for once.
                (true, false) => {
                    let v: Value = map.next_value()?;
                    for (slot, _) in self.want.iter().filter(|(_, p)| *p == key) {
                        self.out[*slot] = Leaf::of(&v);
                    }
                    for (slot, rest) in on {
                        self.out[slot] = Leaf::of(field(&v, rest));
                    }
                }
            }
        }
        Ok(())
    }
}

/// One value as a leaf.
struct LeafOf;

impl<'de> serde::de::DeserializeSeed<'de> for LeafOf {
    type Value = Leaf<'de>;
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<Leaf<'de>, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> serde::de::Visitor<'de> for LeafOf {
    type Value = Leaf<'de>;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("JSON")
    }
    fn visit_bool<E>(self, b: bool) -> Result<Leaf<'de>, E> {
        Ok(Leaf::Bool(b))
    }
    fn visit_i64<E>(self, n: i64) -> Result<Leaf<'de>, E> {
        Ok(Leaf::Number(n.into()))
    }
    fn visit_u64<E>(self, n: u64) -> Result<Leaf<'de>, E> {
        Ok(Leaf::Number(n.into()))
    }
    fn visit_f64<E>(self, n: f64) -> Result<Leaf<'de>, E> {
        Ok(serde_json::Number::from_f64(n).map_or(Leaf::Null, Leaf::Number))
    }
    fn visit_borrowed_str<E>(self, t: &'de str) -> Result<Leaf<'de>, E> {
        Ok(Leaf::Str(t.into()))
    }
    fn visit_str<E>(self, t: &str) -> Result<Leaf<'de>, E> {
        Ok(Leaf::Str(t.to_string().into()))
    }
    fn visit_unit<E>(self) -> Result<Leaf<'de>, E> {
        Ok(Leaf::Null)
    }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Leaf<'de>, A::Error> {
        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
        Ok(Leaf::Other)
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Leaf<'de>, A::Error> {
        while map.next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?.is_some() {}
        Ok(Leaf::Other)
    }
}

// ---------------------------------------------------------------- patches

/// The key that identifies items of a list in a strategic merge patch.
fn merge_key(field: &str, items: &[Value]) -> Option<&'static str> {
    let k = match field {
        "containers" | "initContainers" | "env" | "volumes" | "imagePullSecrets" | "ephemeralContainers" => "name",
        "ports" if items.iter().all(|i| i.get("containerPort").is_some()) => "containerPort",
        "ports" if items.iter().all(|i| i.get("port").is_some()) => "port",
        "volumeMounts" => "mountPath",
        "volumeDevices" => "devicePath",
        "conditions" => "type",
        "ownerReferences" => "uid",
        "hostAliases" => "ip",
        "topologySpreadConstraints" => "topologyKey",
        _ if items.iter().all(|i| i["name"].is_string()) && !items.is_empty() => "name",
        _ => return None,
    };
    Some(k)
}

/// A JSON merge patch (RFC 7386) applied in place; whether anything changed. No copy of
/// the target, no comparison of it afterwards: for the status updates nodes send all the time.
pub fn merge_changed(a: &mut Value, p: &Value) -> bool {
    let Value::Object(pm) = p else {
        if a != p {
            *a = p.clone();
            return true;
        }
        return false;
    };
    let mut changed = false;
    if !a.is_object() {
        *a = Value::Object(serde_json::Map::new());
        changed = true;
    }
    let Value::Object(am) = a else { return changed };
    for (k, v) in pm {
        if v.is_null() {
            changed |= am.remove(k).is_some();
        } else if v.is_object() {
            changed |= merge_changed(am.entry(k.as_str()).or_insert(Value::Null), v);
        } else {
            match am.get_mut(k) {
                Some(old) if old == v => {}
                Some(old) => {
                    *old = v.clone();
                    changed = true;
                }
                None => {
                    am.insert(k.clone(), v.clone());
                    changed = true;
                }
            }
        }
    }
    changed
}

/// JSON merge patch (RFC 7386), or with `strategic` the strategic merge patch
/// of kubectl: lists of keyed items merge by key, `$patch: delete|replace`,
/// `$deleteFromPrimitiveList/x`, `$retainKeys`, `$setElementOrder/x`.
pub fn merge(a: &mut Value, p: &Value, strategic: bool) {
    merge_in(a, p, strategic, "")
}

fn merge_in(a: &mut Value, p: &Value, strategic: bool, field: &str) {
    match (a, p) {
        (Value::Object(a), Value::Object(p)) => {
            if strategic && p.get("$patch").and_then(Value::as_str) == Some("replace") {
                *a = p.clone();
                a.remove("$patch");
                return;
            }
            if let (true, Some(keep)) = (strategic, p.get("$retainKeys").and_then(Value::as_array)) {
                let keep: Vec<&str> = keep.iter().filter_map(Value::as_str).collect();
                a.retain(|k, _| keep.contains(&k.as_str()) || p.contains_key(k));
            }
            for (k, v) in p {
                if strategic {
                    if let Some(list) = k.strip_prefix("$deleteFromPrimitiveList/") {
                        if let (Some(Value::Array(cur)), Some(del)) = (a.get_mut(list), v.as_array()) {
                            cur.retain(|x| !del.contains(x));
                        }
                        continue;
                    }
                    if k.starts_with('$') {
                        continue;
                    }
                }
                if v.is_null() {
                    a.remove(k);
                } else {
                    merge_in(a.entry(k.as_str()).or_insert(Value::Null), v, strategic, k);
                }
            }
            // $setElementOrder/<list>: the order the client wants, the others after.
            if strategic {
                for (k, order) in p.iter().filter_map(|(k, v)| Some((k.strip_prefix("$setElementOrder/")?, v.as_array()?))) {
                    let Some(Value::Array(list)) = a.get_mut(k) else { continue };
                    let pos = |x: &Value| order.iter().position(|o| match o {
                        Value::Object(m) => m.iter().all(|(mk, mv)| x[mk] == *mv),
                        other => x == other,
                    });
                    let mut keyed: Vec<(usize, Value)> = list.drain(..).enumerate().map(|(i, x)| (pos(&x).unwrap_or(order.len() + i), x)).collect();
                    keyed.sort_by_key(|(i, _)| *i);
                    *list = keyed.into_iter().map(|(_, x)| x).collect();
                }
            }
        }
        (Value::Array(a), Value::Array(p)) if strategic => match merge_key(field, p).or_else(|| merge_key(field, a)) {
            Some(mk) if p.iter().all(|e| e.is_object()) => {
                if p.iter().any(|e| e["$patch"] == "replace") {
                    *a = p.iter().filter(|e| e["$patch"] != "replace").cloned().collect();
                    return;
                }
                // As the API server orders them: the patch's items (merged into the ones they
                // match) and the server's own, interleaved by the server's order where both
                // are known, a patch item first where it is new.
                let server_order: Vec<Value> = a.iter().map(|x| x[mk].clone()).collect();
                let mut items: Vec<Value> = Vec::new();
                for e in p {
                    if e["$patch"] == "delete" {
                        continue;
                    }
                    let merged = match a.iter().position(|x| x[mk] == e[mk]) {
                        Some(i) => {
                            let mut cur = a[i].clone();
                            merge_in(&mut cur, e, strategic, "");
                            cur
                        }
                        None => {
                            let mut e = e.clone();
                            if let Some(m) = e.as_object_mut() {
                                m.retain(|k, v| !k.starts_with('$') && !v.is_null());
                            }
                            e
                        }
                    };
                    items.push(merged);
                }
                let server_only: Vec<Value> = a.iter().filter(|x| !p.iter().any(|e| e[mk] == x[mk])).cloned().collect();
                let at = |v: &Value| server_order.iter().position(|k| *k == v[mk]);
                let (mut i, mut j) = (0, 0);
                let mut out = Vec::with_capacity(items.len() + server_only.len());
                while i < server_only.len() || j < items.len() {
                    let take_left = j >= items.len() || (i < server_only.len() && matches!((at(&server_only[i]), at(&items[j])), (Some(l), Some(r)) if l < r));
                    if take_left {
                        out.push(server_only[i].clone());
                        i += 1;
                    } else {
                        out.push(items[j].clone());
                        j += 1;
                    }
                }
                *a = out;
            }
            _ => *a = p.clone(),
        },
        (a, p) => {
            let mut p = p.clone();
            if strategic {
                strip(&mut p);
            }
            *a = p;
        }
    }
}

/// Drops directives and nulls from a value that replaces another whole.
fn strip(v: &mut Value) {
    match v {
        Value::Object(m) => {
            m.retain(|k, v| !k.starts_with('$') && !v.is_null());
            m.values_mut().for_each(strip);
        }
        Value::Array(a) => a.iter_mut().for_each(strip),
        _ => {}
    }
}

/// JSON patch (RFC 6902).
/// The deepest an object may nest (a JSON body cannot pass serde_json's 128).
pub const MAX_DEPTH: usize = 100;

/// How deep a value nests, without recursing.
pub fn depth(v: &Value) -> usize {
    let (mut max, mut stack) = (0, vec![(v, 1usize)]);
    while let Some((v, d)) = stack.pop() {
        max = max.max(d);
        match v {
            Value::Array(a) => stack.extend(a.iter().map(|x| (x, d + 1))),
            Value::Object(m) => stack.extend(m.values().map(|x| (x, d + 1))),
            _ => {}
        }
    }
    max
}

pub fn json_patch(doc: &mut Value, ops: &Value) -> Result<(), String> {
    fn ptr(path: &str) -> Vec<String> {
        path.split('/').skip(1).map(|t| t.replace("~1", "/").replace("~0", "~")).collect()
    }
    fn parent<'a>(doc: &'a mut Value, toks: &[String]) -> Result<&'a mut Value, String> {
        let mut cur = doc;
        for t in toks {
            cur = match cur {
                Value::Object(m) => m.get_mut(t).ok_or(format!("path not found: {t}"))?,
                Value::Array(a) => a.get_mut(t.parse::<usize>().map_err(|_| format!("bad index {t}"))?).ok_or(format!("index out of range: {t}"))?,
                _ => return Err(format!("cannot descend into {t}")),
            };
        }
        Ok(cur)
    }
    fn add(doc: &mut Value, path: &str, v: Value) -> Result<(), String> {
        let toks = ptr(path);
        let Some((last, init)) = toks.split_last() else {
            *doc = v;
            return Ok(());
        };
        match parent(doc, init)? {
            Value::Object(m) => {
                m.insert(last.clone(), v);
            }
            Value::Array(a) if last == "-" => a.push(v),
            Value::Array(a) => {
                let i = last.parse::<usize>().map_err(|_| format!("bad index {last}"))?;
                if i > a.len() {
                    return Err(format!("index out of range: {i}"));
                }
                a.insert(i, v);
            }
            _ => return Err(format!("cannot add at {path}")),
        }
        Ok(())
    }
    fn remove(doc: &mut Value, path: &str) -> Result<Value, String> {
        let toks = ptr(path);
        let (last, init) = toks.split_last().ok_or("cannot remove the root")?;
        match parent(doc, init)? {
            Value::Object(m) => m.remove(last).ok_or(format!("path not found: {path}")),
            Value::Array(a) => {
                let i = last.parse::<usize>().map_err(|_| format!("bad index {last}"))?;
                (i < a.len()).then(|| a.remove(i)).ok_or(format!("index out of range: {i}"))
            }
            _ => Err(format!("cannot remove {path}")),
        }
    }
    for op in ops.as_array().ok_or("a JSON patch is a list of operations")? {
        let path = op["path"].as_str().ok_or("an operation needs a path")?;
        match s(&op["op"]) {
            "add" => add(doc, path, op["value"].clone())?,
            "remove" => drop(remove(doc, path)?),
            "replace" => {
                remove(doc, path)?;
                add(doc, path, op["value"].clone())?;
            }
            "move" | "copy" => {
                let from = op["from"].as_str().ok_or("move and copy need from")?;
                let v = if s(&op["op"]) == "move" { remove(doc, from)? } else { parent(doc, &ptr(from))?.clone() };
                add(doc, path, v)?;
            }
            "test" => {
                if *parent(doc, &ptr(path))? != op["value"] {
                    return Err(format!("test failed at {path}"));
                }
            }
            o => return Err(format!("unknown operation {o}")),
        }
    }
    Ok(())
}

// ---------------------------------------------------------------- names and defaults

/// RFC 1123 subdomain: what most object names must be.
pub fn valid_name(n: &str, label: bool) -> bool {
    let max = if label { 63 } else { 253 };
    !n.is_empty() && n.len() <= max
        && n.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || (b == b'.' && !label))
        && n.as_bytes()[0].is_ascii_alphanumeric() && n.as_bytes()[n.len() - 1].is_ascii_alphanumeric()
}

fn set_default(o: &mut Value, k: &str, v: Value) {
    if o.get(k).map_or(true, Value::is_null) {
        o[k] = v;
    }
}

/// On a Node: who makes its pods' network when no plugin does. The API server reads it to say
/// that a NetworkPolicy is applied by nobody there.
pub const POLICY_ANNOTATION: &str = "kib.io/network-policy";
pub const NOT_ENFORCED: &str = "not-enforced";

/// The pod's own requests, not said beside its limits: what its containers ask, else the limits
/// (kube-apiserver's defaultPodRequests). Of pods alone: a controller's template stays as written.
fn default_pod_requests(spec: &mut Value) {
    let own: Vec<(String, Value)> = spec["resources"]["limits"].as_object().into_iter().flatten().filter(|(k, _)| pod_level(k)).map(|(k, v)| (k.clone(), v.clone())).collect();
    if !own.is_empty() {
        for k in ["cpu", "memory"] {
            if let Some(q) = containers_ask(spec, "requests", k).filter(|_| spec["resources"]["requests"][k].is_null()) {
                spec["resources"]["requests"][k] = json!(written(k, q));
            }
        }
        for (k, v) in own {
            if spec["resources"]["requests"][&k].is_null() {
                spec["resources"]["requests"][&k] = v;
            }
        }
    }
}

/// The defaults of a pod spec, as the API server fills them.
pub fn default_pod_spec(spec: &mut Value) {
    // A container's requests default to its limits, as the API server's pod defaulting.
    for list in ["initContainers", "containers"] {
        for c in spec[list].as_array_mut().into_iter().flatten() {
            let lims: Vec<(String, Value)> = c["resources"]["limits"].as_object().into_iter().flatten().map(|(k, v)| (k.clone(), v.clone())).collect();
            for (k, v) in lims {
                if c["resources"]["requests"][&k].is_null() {
                    if !c["resources"]["requests"].is_object() {
                        c["resources"]["requests"] = json!({});
                    }
                    c["resources"]["requests"][&k] = v;
                }
            }
        }
    }
    if !spec.is_object() {
        *spec = json!({});
    }
    set_default(spec, "restartPolicy", json!("Always"));
    set_default(spec, "terminationGracePeriodSeconds", json!(30));
    set_default(spec, "dnsPolicy", json!("ClusterFirst"));
    set_default(spec, "schedulerName", json!("default-scheduler"));
    set_default(spec, "securityContext", json!({}));
    set_default(spec, "enableServiceLinks", json!(true));
    for list in ["containers", "initContainers"] {
        for c in items_mut(spec, list) {
            let latest = c["image"].as_str().map_or(false, |i| !i.rsplit('/').next().unwrap_or("").contains(':') || i.ends_with(":latest"));
            set_default(c, "imagePullPolicy", json!(if latest { "Always" } else { "IfNotPresent" }));
            set_default(c, "terminationMessagePath", json!("/dev/termination-log"));
            set_default(c, "terminationMessagePolicy", json!("File"));
            set_default(c, "resources", json!({}));
            for p in items_mut(c, "ports") {
                set_default(p, "protocol", json!("TCP"));
            }
        }
    }
}

/// The two tolerations every pod gets, so it leaves a lost node after five minutes.
fn default_tolerations(spec: &mut Value) {
    let mut list = spec["tolerations"].as_array().cloned().unwrap_or_default();
    for key in ["node.kubernetes.io/not-ready", "node.kubernetes.io/unreachable"] {
        if !list.iter().any(|t| t["key"] == key || (t["operator"] == "Exists" && t["key"].is_null())) {
            list.push(json!({"key": key, "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": 300}));
        }
    }
    spec["tolerations"] = Value::Array(list);
}

fn default_template(t: &mut Value) {
    if !t["metadata"].is_object() {
        t["metadata"] = json!({});
    }
    default_pod_spec(&mut t["spec"]);
}

/// The fields of a core Event and their names in events.k8s.io/v1, as the API server
/// converts between them: one stored object, two views.
const EVENT_FIELDS: &[(&str, &str)] = &[("involvedObject", "regarding"), ("message", "note"), ("source", "deprecatedSource"),
    ("firstTimestamp", "deprecatedFirstTimestamp"), ("lastTimestamp", "deprecatedLastTimestamp"), ("count", "deprecatedCount"),
    ("reportingComponent", "reportingController")];

/// A stored (core) Event as events.k8s.io/v1 shows it.
pub fn event_to_v1(mut o: Value) -> Value {
    if let Some(m) = o.as_object_mut() {
        for (core, v1) in EVENT_FIELDS {
            if let Some(v) = m.remove(*core) {
                m.insert(v1.to_string(), v);
            }
        }
        m.insert("apiVersion".into(), json!("events.k8s.io/v1"));
        // events.k8s.io's series is count and lastObservedTime; core's the same names.
    }
    o
}

/// An events.k8s.io/v1 Event as it is stored (core).
pub fn event_from_v1(mut o: Value) -> Value {
    if let Some(m) = o.as_object_mut() {
        for (core, v1) in EVENT_FIELDS {
            if let Some(v) = m.remove(*v1) {
                m.insert(core.to_string(), v);
            }
        }
        m.insert("apiVersion".into(), json!("v1"));
    }
    o
}

/// A stored (autoscaling/v2) HorizontalPodAutoscaler as autoscaling/v1 shows it: the CPU
/// utilization target and current value; other metrics in the annotations, as kube does.
pub fn hpa_to_v1(mut o: Value) -> Value {
    let metrics = o["spec"]["metrics"].as_array().cloned().unwrap_or_default();
    let cpu = metrics.iter().find(|m| m["type"] == "Resource" && m["resource"]["name"] == "cpu" && m["resource"]["target"]["type"] == "Utilization");
    let target = cpu.and_then(|m| m["resource"]["target"]["averageUtilization"].as_i64());
    let current = o["status"]["currentMetrics"].as_array().and_then(|l| l.iter().find(|m| m["type"] == "Resource" && m["resource"]["name"] == "cpu"))
        .and_then(|m| m["resource"]["current"]["averageUtilization"].as_i64());
    if let Some(spec) = o["spec"].as_object_mut() {
        spec.remove("metrics");
        spec.remove("behavior");
        if let Some(t) = target {
            spec.insert("targetCPUUtilizationPercentage".into(), json!(t));
        }
    }
    if let Some(st) = o["status"].as_object_mut() {
        st.remove("currentMetrics");
        st.remove("conditions");
        if let Some(c) = current {
            st.insert("currentCPUUtilizationPercentage".into(), json!(c));
        }
    }
    o["apiVersion"] = json!("autoscaling/v1");
    o
}

/// An autoscaling/v1 HorizontalPodAutoscaler as it is stored (autoscaling/v2).
pub fn hpa_from_v1(mut o: Value) -> Value {
    if let Some(spec) = o["spec"].as_object_mut() {
        if let Some(t) = spec.remove("targetCPUUtilizationPercentage") {
            spec.insert("metrics".into(), json!([{"type": "Resource", "resource": {"name": "cpu", "target": {"type": "Utilization", "averageUtilization": t}}}]));
        }
    }
    if let Some(st) = o["status"].as_object_mut() {
        if let Some(c) = st.remove("currentCPUUtilizationPercentage") {
            st.insert("currentMetrics".into(), json!([{"type": "Resource", "resource": {"name": "cpu", "current": {"averageUtilization": c}}}]));
        }
    }
    o["apiVersion"] = json!("autoscaling/v2");
    o
}

/// For a kind served as a view of another version: the stored kind's resource, and the
/// conversions to the view and back.
pub fn view_of(res: &Res) -> Option<(&'static Res, fn(Value) -> Value, fn(Value) -> Value)> {
    match (res.group, res.version, res.name) {
        ("events.k8s.io", _, "events") => Some((self::res("events"), event_to_v1, event_from_v1)),
        ("autoscaling", "v1", "horizontalpodautoscalers") => {
            let stored = all().find(|r| r.group == "autoscaling" && r.version == "v2" && r.store() == "horizontalpodautoscalers")?;
            Some((stored, hpa_to_v1, hpa_from_v1))
        }
        _ => None,
    }
}

/// An object's, a list's or a watch event's text as the view shows it.
pub fn view_text(to: fn(Value) -> Value, text: &str) -> String {
    let Ok(mut v) = serde_json::from_str::<Value>(text) else { return text.to_string() };
    if let Some(items) = v.get_mut("items").and_then(Value::as_array_mut) {
        let mut gv = None;
        for it in items.iter_mut() {
            *it = to(it.take());
            gv = it["apiVersion"].as_str().map(String::from);
        }
        if let Some(g) = gv {
            v["apiVersion"] = json!(g);
        }
    } else if v["metadata"].is_object() && v["kind"] != "Status" && v["kind"] != "Table" {
        v = to(v);
    }
    v.to_string()
}


/// The checks of an object as sent, on create and on update (kube-apiserver's validation).
pub fn validate(res: &Res, o: &Value) -> Result<(), String> {
    match res.store() {
        "validatingwebhookconfigurations" | "mutatingwebhookconfigurations" => {
            // Every matchCondition must be CEL that compiles.
            let mut errs = Vec::new();
            for (i, w) in o["webhooks"].as_array().into_iter().flatten().enumerate() {
                for (j, c) in w["matchConditions"].as_array().into_iter().flatten().enumerate() {
                    let expr = s(&c["expression"]);
                    if let Err(e) = crate::cel::compile(expr) {
                        errs.push(format!("webhooks[{i}].matchConditions[{j}].expression: Invalid value: {}: {e}", Value::String(expr.into())));
                    }
                }
            }
            if errs.is_empty() { Ok(()) } else if errs.len() == 1 { Err(errs.remove(0)) } else { Err(format!("[{}]", errs.join(", "))) }
        }
        "horizontalpodautoscalers" if res.custom.is_none() => crate::hpa::validate(o),
        "workloads" if res.custom.is_none() => crate::valid::workload(o),
        "podgroups" if res.custom.is_none() => crate::valid::pod_group(o),
        "networkpolicies" => crate::valid::network_policy(o),
        "configmaps" => crate::valid::config("ConfigMap", o),
        "secrets" => crate::valid::config("Secret", o),
        "pods" => crate::valid::pod_spec(&o["spec"], "spec"),
        "podtemplates" => crate::valid::pod_spec(&o["template"]["spec"], "template.spec"),
        "statefulsets" if o["spec"]["template"]["spec"].is_object() => {
            let claims: Vec<&str> = o["spec"]["volumeClaimTemplates"].as_array().into_iter().flatten().map(|c| s(&c["metadata"]["name"])).collect();
            crate::valid::pod_spec_with(&o["spec"]["template"]["spec"], "spec.template.spec", &claims)
        }
        "deployments" | "replicasets" | "replicationcontrollers" | "daemonsets" | "jobs"
            if o["spec"]["template"]["spec"].is_object() => crate::valid::pod_spec(&o["spec"]["template"]["spec"], "spec.template.spec"),
        _ => Ok(()),
    }
}

/// A new Job's defaults and generated selector, once it has its uid (batch/v1's defaulting).
pub fn job_defaults(o: &mut Value) -> Result<(), String> {
    let uid = s(&o["metadata"]["uid"]).to_string();
    let name = s(&o["metadata"]["name"]).to_string();
    if !o["spec"]["template"].is_object() {
        return Err("spec.template: Required value".into());
    }
    let policy = s(&o["spec"]["template"]["spec"]["restartPolicy"]).to_string();
    if policy != "Never" && policy != "OnFailure" {
        return Err(format!("spec.template.spec.restartPolicy: {}", if policy.is_empty() { "Required value: valid values: \"OnFailure\", \"Never\"".to_string() } else { format!("Unsupported value: \"{policy}\": supported values: \"OnFailure\", \"Never\"") }));
    }
    let spec = &mut o["spec"];
    if spec["parallelism"].is_null() && spec["completions"].is_null() {
        spec["completions"] = json!(1);
    }
    set_default(spec, "parallelism", json!(1));
    set_default(spec, "backoffLimit", json!(6));
    set_default(spec, "completionMode", json!("NonIndexed"));
    set_default(spec, "suspend", json!(false));
    set_default(spec, "manualSelector", json!(false));
    set_default(spec, "podReplacementPolicy", json!("TerminatingOrFailed"));
    if spec["completionMode"] == "Indexed" && spec["completions"].is_null() {
        return Err("spec.completions: Required value: when completion mode is Indexed".into());
    }
    if spec["manualSelector"] != true {
        // The selector is the Job's own uid, put in its template's labels.
        spec["selector"] = json!({"matchLabels": {"batch.kubernetes.io/controller-uid": uid}});
        let labels = &mut spec["template"]["metadata"]["labels"];
        if !labels.is_object() {
            *labels = json!({});
        }
        for (k, v) in [("batch.kubernetes.io/controller-uid", &uid), ("batch.kubernetes.io/job-name", &name), ("controller-uid", &uid), ("job-name", &name)] {
            labels[k] = json!(v);
        }
    }
    default_template(&mut o["spec"]["template"]);
    o["status"] = json!({});
    Ok(())
}

/// Checks a new object of `res` and fills in what the API server defaults.
pub fn admit(res: &Res, o: &mut Value) -> Result<(), String> {
    validate(res, o)?;
    if let Some(c) = res.custom {
        let unknown = crate::schema::apply(&c.schema, o)?;
        crate::api::unknown_fields(unknown)?;
        crate::schema::rules(&c.schema, o, None)?;
        return Ok(());
    }
    if res.store() == "customresourcedefinitions" {
        return crate::ctl::crd::admit(o);
    }
    let spec_obj = |o: &Value| o["spec"].is_object();
    match res.store() {
        "pods" => {
            let n = o["spec"]["containers"].as_array().map_or(0, Vec::len);
            if n == 0 {
                return Err("spec.containers: Required value".into());
            }
            for c in o["spec"]["containers"].as_array().into_iter().flatten() {
                if !c["name"].as_str().map_or(false, |n| valid_name(n, true)) {
                    return Err("spec.containers[].name: a lowercase RFC 1123 label is required".into());
                }
                if c["image"].as_str().map_or(true, str::is_empty) {
                    return Err("spec.containers[].image: Required value".into());
                }
            }
            default_pod_spec(&mut o["spec"]);
            default_pod_requests(&mut o["spec"]);
            default_tolerations(&mut o["spec"]);
            set_default(&mut o["spec"], "serviceAccountName", json!("default"));
            o["spec"]["priority"] = json!(o["spec"]["priority"].as_i64().unwrap_or(0));
            set_default(&mut o["spec"], "preemptionPolicy", json!("PreemptLowerPriority"));
            o["status"] = json!({"phase": "Pending", "qosClass": qos(&o["spec"])});
        }
        // A new claim, or volume, waits until bound: Pending, as the API server defaults it.
        "persistentvolumeclaims" | "persistentvolumes" => {
            if o["status"]["phase"].as_str().map_or(true, str::is_empty) {
                if !o["status"].is_object() {
                    o["status"] = json!({});
                }
                o["status"]["phase"] = json!("Pending");
            }
            if spec_obj(o) {
                set_default(&mut o["spec"], "volumeMode", json!("Filesystem"));
                if res.store() == "persistentvolumes" {
                    set_default(&mut o["spec"], "persistentVolumeReclaimPolicy", json!("Retain"));
                }
            }
        }
        "cronjobs" if spec_obj(o) => {
            for (k, v) in [("suspend", json!(false)), ("concurrencyPolicy", json!("Allow")), ("successfulJobsHistoryLimit", json!(3)), ("failedJobsHistoryLimit", json!(1))] {
                set_default(&mut o["spec"], k, v);
            }
        }
        "horizontalpodautoscalers" if spec_obj(o) => set_default(&mut o["spec"], "minReplicas", json!(1)),
        "networkpolicies" if spec_obj(o) => {
            for rule in ["ingress", "egress"].iter().flat_map(|k| o["spec"][*k].as_array().cloned().unwrap_or_default().into_iter().enumerate().map(move |(i, _)| (*k, i))).collect::<Vec<_>>() {
                for p in items_mut(&mut o["spec"][rule.0][rule.1], "ports") {
                    set_default(p, "protocol", json!("TCP"));
                }
            }
            if o["spec"]["policyTypes"].as_array().is_none_or(Vec::is_empty) {
                let out = o["spec"]["egress"].as_array().is_some_and(|l| !l.is_empty());
                o["spec"]["policyTypes"] = if out { json!(["Ingress", "Egress"]) } else { json!(["Ingress"]) };
            }
        }
        "daemonsets" | "statefulsets" => {
            if !spec_obj(o) || !o["spec"]["template"].is_object() {
                return Err("spec.template: Required value".into());
            }
            let reqs = selector_reqs(&o["spec"]["selector"]).ok_or("spec.selector: invalid")?;
            if reqs.is_empty() {
                return Err("spec.selector: Required value".into());
            }
            if !labels_match(&o["spec"]["template"], &reqs) {
                return Err("spec.template.metadata.labels: Invalid value: `selector` does not match template `labels`".into());
            }
            set_default(&mut o["spec"], "revisionHistoryLimit", json!(10));
            if res.store() == "daemonsets" {
                set_default(&mut o["spec"], "updateStrategy", json!({"type": "RollingUpdate"}));
                if o["spec"]["updateStrategy"]["type"] == "RollingUpdate" {
                    set_default(&mut o["spec"]["updateStrategy"], "rollingUpdate", json!({}));
                    set_default(&mut o["spec"]["updateStrategy"]["rollingUpdate"], "maxUnavailable", json!(1));
                    set_default(&mut o["spec"]["updateStrategy"]["rollingUpdate"], "maxSurge", json!(0));
                }
            } else {
                set_default(&mut o["spec"], "replicas", json!(1));
                set_default(&mut o["spec"], "podManagementPolicy", json!("OrderedReady"));
                set_default(&mut o["spec"], "updateStrategy", json!({"type": "RollingUpdate"}));
                if o["spec"]["updateStrategy"]["type"] == "RollingUpdate" {
                    set_default(&mut o["spec"]["updateStrategy"], "rollingUpdate", json!({}));
                    set_default(&mut o["spec"]["updateStrategy"]["rollingUpdate"], "partition", json!(0));
                }
                set_default(&mut o["spec"], "persistentVolumeClaimRetentionPolicy", json!({"whenDeleted": "Retain", "whenScaled": "Retain"}));
            }
            default_template(&mut o["spec"]["template"]);
            o["status"] = json!({});
        }
        "replicationcontrollers" => {
            if !spec_obj(o) || !o["spec"]["template"].is_object() {
                return Err("spec.template: Required value".into());
            }
            // The selector defaults to the template's labels, and must match them.
            if !o["spec"]["selector"].is_object() || o["spec"]["selector"].as_object().map_or(true, |m| m.is_empty()) {
                o["spec"]["selector"] = o["spec"]["template"]["metadata"]["labels"].clone();
            }
            let reqs = selector_reqs(&json!({"matchLabels": o["spec"]["selector"]})).unwrap_or_default();
            if reqs.is_empty() || !labels_match(&o["spec"]["template"], &reqs) {
                return Err("spec.template.metadata.labels: Invalid value: `selector` does not match template `labels`".into());
            }
            set_default(&mut o["spec"], "replicas", json!(1));
            if o["spec"]["replicas"].as_i64().map_or(true, |r| r < 0) {
                return Err("spec.replicas: must be a non-negative integer".into());
            }
            default_template(&mut o["spec"]["template"]);
            o["status"] = json!({"replicas": 0});
        }
        "deployments" | "replicasets" => {
            if !spec_obj(o) || !o["spec"]["template"].is_object() {
                return Err("spec.template: Required value".into());
            }
            let sel = &o["spec"]["selector"];
            let reqs = selector_reqs(sel).ok_or("spec.selector: invalid")?;
            if reqs.is_empty() {
                return Err("spec.selector: Required value".into());
            }
            if !labels_match(&o["spec"]["template"], &reqs) {
                return Err("spec.template.metadata.labels: Invalid value: `selector` does not match template `labels`".into());
            }
            set_default(&mut o["spec"], "replicas", json!(1));
            if o["spec"]["replicas"].as_i64().map_or(true, |r| r < 0) {
                return Err("spec.replicas: must be a non-negative integer".into());
            }
            default_template(&mut o["spec"]["template"]);
            if res.store() == "deployments" {
                set_default(&mut o["spec"], "revisionHistoryLimit", json!(10));
                set_default(&mut o["spec"], "progressDeadlineSeconds", json!(600));
                set_default(&mut o["spec"], "strategy", json!({"type": "RollingUpdate"}));
                if o["spec"]["strategy"]["type"] == "RollingUpdate" {
                    set_default(&mut o["spec"]["strategy"], "rollingUpdate", json!({}));
                    set_default(&mut o["spec"]["strategy"]["rollingUpdate"], "maxSurge", json!("25%"));
                    set_default(&mut o["spec"]["strategy"]["rollingUpdate"], "maxUnavailable", json!("25%"));
                }
            }
            o["status"] = json!({});
        }
        "services" => {
            if !spec_obj(o) {
                o["spec"] = json!({});
            }
            set_default(&mut o["spec"], "type", json!("ClusterIP"));
            set_default(&mut o["spec"], "sessionAffinity", json!("None"));
            let ty = s(&o["spec"]["type"]).to_string();
            if !["ClusterIP", "NodePort", "LoadBalancer", "ExternalName"].contains(&ty.as_str()) {
                return Err(format!("spec.type: Unsupported value: \"{ty}\""));
            }
            for p in items_mut(&mut o["spec"], "ports") {
                set_default(p, "protocol", json!("TCP"));
                if p["port"].as_u64().map_or(true, |n| n == 0 || n > 65535) {
                    return Err("spec.ports[].port: must be between 1 and 65535".into());
                }
                let port = p["port"].clone();
                set_default(p, "targetPort", port);
            }
            // Ports are required but for ExternalName and headless Services (clusterIP None).
            let headless = o["spec"]["clusterIP"] == "None";
            if ty != "ExternalName" && !headless && o["spec"]["ports"].as_array().map_or(true, Vec::is_empty) {
                return Err("spec.ports: Required value".into());
            }
            o["status"] = json!({"loadBalancer": {}});
        }
        "namespaces" => {
            if !valid_name(s(&o["metadata"]["name"]), true) {
                return Err("metadata.name: a lowercase RFC 1123 label is required".into());
            }
            o["spec"] = json!({"finalizers": ["kubernetes"]});
            o["status"] = json!({"phase": "Active"});
            let name = s(&o["metadata"]["name"]).to_string();
            if !o["metadata"]["labels"].is_object() {
                o["metadata"]["labels"] = json!({});
            }
            o["metadata"]["labels"]["kubernetes.io/metadata.name"] = json!(name);
        }
        "secrets" => {
            set_default(o, "type", json!("Opaque"));
            string_data(o, &Value::Null);
        }
        _ => {}
    }
    Ok(())
}

/// A Secret's `stringData` is only written: it lands in `data`, in base64, over what is there.
/// `cur` is the Secret before an update. Up to 0.5.73 an update stored `stringData` as it came: what
/// is left of one says nothing of the keys that `data` has since.
pub fn string_data(o: &mut Value, cur: &Value) {
    let Some(Value::Object(sd)) = o.as_object_mut().and_then(|m| m.remove("stringData")) else { return };
    for (k, v) in sd {
        if cur["stringData"][&k] == v && !o["data"][&k].is_null() {
            continue;
        }
        o["data"][k] = json!(util::b64(s(&v).as_bytes()));
    }
}

/// An amount of a resource as it is written: `2` or `1500m` of cpu, `128Mi` of memory.
pub fn written(what: &str, q: f64) -> String {
    let n = if what == "cpu" { (q * 1000.0).ceil() as u64 } else { q as u64 };
    if what == "cpu" {
        return if n % 1000 == 0 { (n / 1000).to_string() } else { format!("{n}m") };
    }
    match [("Gi", 30), ("Mi", 20), ("Ki", 10)].iter().find(|(_, b)| n > 0 && n % (1 << b) == 0) {
        Some((unit, b)) => format!("{}{unit}", n >> b),
        None => n.to_string(),
    }
}

/// Whether a resource may be set for a pod as a whole (`spec.resources`): kubelet's
/// IsSupportedPodLevelResource.
pub fn pod_level(what: &str) -> bool {
    matches!(what, "cpu" | "memory") || what.starts_with("hugepages-")
}

/// Whether the pod has resources of its own (`spec.resources`), beside its containers'.
pub fn has_pod_level(spec: &Value) -> bool {
    ["requests", "limits"].iter().any(|f| spec["resources"][f].as_object().into_iter().flatten().any(|(k, _)| pod_level(k)))
}

/// A pod's service class: from its own resources when it has some, else from its containers',
/// init ones included (kube-apiserver's ComputePodQOS).
pub fn qos(spec: &Value) -> &'static str {
    // 0 best effort, 1 burstable, 2 guaranteed: of one resource, of a set, of the whole.
    let of = |r: &Value| -> u8 {
        let one = |k: &str| match (quantity(&r["requests"][k]).unwrap_or(0.0), quantity(&r["limits"][k]).unwrap_or(0.0)) {
            (req, lim) if req != lim => 1,
            (0.0, _) => 0,
            _ => 2,
        };
        match (one("cpu"), one("memory")) {
            (a, b) if a == b => a,
            _ => 1,
        }
    };
    let class = if has_pod_level(spec) {
        of(&spec["resources"])
    } else {
        ["initContainers", "containers"].iter().flat_map(|l| spec[l].as_array().into_iter().flatten()).map(|c| of(&c["resources"]))
            .reduce(|a, b| if a == b { a } else { 1 }).unwrap_or(0)
    };
    ["BestEffort", "Burstable", "Guaranteed"][class as usize]
}

/// A Kubernetes quantity (`500m`, `256Mi`, `1e3`) in base units, from its string form.
pub fn quantity_str(raw: &str) -> Option<f64> {
    let s = raw.trim();
    let split = s.find(|c: char| !(c.is_ascii_digit() || c == '.' || c == '-' || c == '+')).unwrap_or(s.len());
    let unit = match &s[split..] {
        "" => 1.0,
        "m" => 1e-3,
        "k" => 1e3,
        "M" => 1e6,
        "G" => 1e9,
        "T" => 1e12,
        "Ki" => 1024.0,
        "Mi" => 1048576.0,
        "Gi" => 1073741824.0,
        "Ti" => 1099511627776.0,
        e if e.starts_with('e') || e.starts_with('E') => 10f64.powi(e[1..].parse().ok()?),
        _ => return None,
    };
    Some(s[..split].parse::<f64>().ok()? * unit)
}

/// A Kubernetes quantity (`500m`, `256Mi`, `1e3`) in base units.
pub fn quantity(v: &Value) -> Option<f64> {
    if let Some(f) = v.as_f64() {
        return Some(f);
    }
    quantity_str(v.as_str()?)
}

/// What a pod's containers ask of a resource (`kind`: requests or limits) together: those that
/// run side by side, sidecars among them, or the init container that asks more than they do with
/// the sidecars started before it (kube-scheduler's AggregateContainerRequests). None when none
/// asks for it.
pub fn containers_ask(spec: &Value, kind: &str, what: &str) -> Option<f64> {
    let of = |c: &Value| quantity(&c["resources"][kind][what]).or_else(|| if kind == "requests" { quantity(&c["resources"]["limits"][what]) } else { None });
    let (mut any, mut sidecars, mut peak) = (false, 0.0, 0.0f64);
    for c in spec["initContainers"].as_array().into_iter().flatten() {
        let q = of(c);
        any |= q.is_some();
        let q = q.unwrap_or(0.0);
        if c["restartPolicy"] == "Always" {
            sidecars += q;
            peak = peak.max(sidecars);
        } else {
            peak = peak.max(sidecars + q);
        }
    }
    let mut sum = sidecars;
    for q in spec["containers"].as_array().into_iter().flatten().filter_map(of) {
        any = true;
        sum += q;
    }
    any.then(|| sum.max(peak))
}

/// What a pod asks of a resource: what it says for itself as a whole (`spec.resources`), else its
/// containers'; and the overhead of its RuntimeClass on top (on a limit, only when there is one).
/// None when nothing says it.
pub fn pod_asks(spec: &Value, kind: &str, what: &str) -> Option<f64> {
    let own = |kind: &str| Some(&spec["resources"]).filter(|r| r.is_object() && pod_level(what)).and_then(|r| quantity(&r[kind][what]));
    // Requests not said are the containers', else the pod's limit, as kube-apiserver fills them.
    let asks = own(kind).or_else(|| containers_ask(spec, kind, what)).or_else(|| if kind == "requests" { own("limits") } else { None });
    match quantity(&spec["overhead"][what]) {
        Some(over) if kind == "requests" || asks.is_some_and(|q| q > 0.0) => Some(asks.unwrap_or(0.0) + over),
        _ => asks,
    }
}

/// A pod's requests, as the scheduler counts them: millicores and bytes.
pub fn requests(spec: &Value) -> (u64, u64) {
    let get = |k: &str| pod_asks(spec, "requests", k).unwrap_or(0.0);
    // (100m and 50m add up to a hair over 150m: not a millicore more.)
    ((get("cpu") * 1000.0 - 1e-6).ceil() as u64, get("memory") as u64)
}

/// An int-or-percent (`25%`, `2`) of `total`, rounded up or down.
pub fn int_or_percent(v: &Value, total: i64, up: bool) -> i64 {
    match v {
        Value::Number(n) => n.as_i64().unwrap_or(0),
        Value::String(s) if s.ends_with('%') => {
            let p: f64 = s.trim_end_matches('%').parse().unwrap_or(0.0);
            let x = p * total as f64 / 100.0;
            (if up { x.ceil() } else { x.floor() }) as i64
        }
        Value::String(s) => s.parse().unwrap_or(0),
        _ => 0,
    }
}

/// An object's metadata fields that no write may change.
pub fn keep_meta(new: &mut Value, cur: &Value) {
    for f in ["uid", "name", "namespace", "creationTimestamp", "generation", "deletionTimestamp", "deletionGracePeriodSeconds"] {
        match cur["metadata"].get(f) {
            Some(v) if !v.is_null() => new["metadata"][f] = v.clone(),
            _ => {
                if let Some(m) = new["metadata"].as_object_mut() {
                    m.remove(f);
                }
            }
        }
    }
}

/// Whether two objects are the same in everything but metadata and status: what a
/// generation counts. Told field by field, in the order both keep them, with no copy of either.
pub fn same_spec(a: &Value, b: &Value) -> bool {
    fn part(o: &Value) -> impl Iterator<Item = (&String, &Value)> {
        o.as_object().into_iter().flatten().filter(|(k, _)| !matches!(k.as_str(), "metadata" | "status" | "kind" | "apiVersion"))
    }
    part(a).eq(part(b))
}

pub fn labels_of(o: &Value) -> HashMap<String, String> {
    o["metadata"]["labels"].as_object().into_iter().flatten().map(|(k, v)| (k.clone(), s(v).to_string())).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_changed_says_when_nothing_moved() {
        let mut a = json!({"phase": "Running", "conditions": [{"type": "Ready"}], "podIP": "1"});
        assert!(!merge_changed(&mut a, &json!({"phase": "Running", "conditions": [{"type": "Ready"}]})));
        assert!(merge_changed(&mut a, &json!({"phase": "Failed", "podIP": null, "x": {"y": 1}})));
        assert_eq!(a, json!({"phase": "Failed", "conditions": [{"type": "Ready"}], "x": {"y": 1}}));
    }

    #[test]
    fn merge_patch_replaces_lists_and_removes_nulls() {
        let mut a = json!({"a": 1, "b": {"c": 2, "d": 3}, "l": [{"name": "x", "v": 1}]});
        merge(&mut a, &json!({"b": {"c": null, "e": 4}, "l": [{"name": "x"}]}), false);
        assert_eq!(a, json!({"a": 1, "b": {"d": 3, "e": 4}, "l": [{"name": "x"}]}));
    }

    #[test]
    fn events_have_two_views() {
        let core = json!({"apiVersion": "v1", "kind": "Event", "metadata": {"name": "e"}, "involvedObject": {"kind": "Pod", "name": "p"},
            "message": "hi", "source": {"component": "test-controller"}, "count": 2, "reportingComponent": "c", "reason": "R"});
        let v1 = event_to_v1(core.clone());
        assert_eq!((v1["regarding"]["name"].clone(), v1["note"].clone(), v1["deprecatedSource"]["component"].clone(), v1["reportingController"].clone()),
            (json!("p"), json!("hi"), json!("test-controller"), json!("c")));
        assert!(v1["involvedObject"].is_null() && v1["apiVersion"] == "events.k8s.io/v1");
        assert_eq!(event_from_v1(v1), core);
        // What kubectl prints of them is no Event: it stays as it is.
        let table = r#"{"apiVersion":"meta.k8s.io/v1","kind":"Table","metadata":{},"rows":[]}"#;
        assert_eq!(view_text(event_to_v1, table), table);
        let hpa = json!({"apiVersion": "autoscaling/v2", "kind": "HorizontalPodAutoscaler", "metadata": {"name": "h"},
            "spec": {"minReplicas": 1, "maxReplicas": 5, "metrics": [{"type": "Resource", "resource": {"name": "cpu", "target": {"type": "Utilization", "averageUtilization": 50}}}]}});
        let v1 = hpa_to_v1(hpa.clone());
        assert_eq!(v1["spec"]["targetCPUUtilizationPercentage"], 50);
        assert_eq!(hpa_from_v1(v1)["spec"], hpa["spec"]);
    }

    #[test]
    fn strategic_patch_merges_keyed_items() {
        let mut a = json!({"containers": [{"name": "web", "image": "a", "env": [{"name": "K", "value": "1"}]}, {"name": "old"}]});
        let p = json!({"$setElementOrder/containers": [{"name": "web"}], "containers": [{"name": "web", "image": "b"}, {"name": "old", "$patch": "delete"}, {"name": "new"}]});
        merge(&mut a, &p, true);
        assert_eq!(a, json!({"containers": [{"name": "web", "image": "b", "env": [{"name": "K", "value": "1"}]}, {"name": "new"}]}));
        let mut a = json!({"ports": [{"containerPort": 80, "name": "http"}], "finalizers": ["a", "b"]});
        merge(&mut a, &json!({"ports": [{"containerPort": 443}], "$deleteFromPrimitiveList/finalizers": ["a"]}), true);
        assert_eq!(a, json!({"ports": [{"containerPort": 443}, {"containerPort": 80, "name": "http"}], "finalizers": ["b"]}));
        // A new item comes before the server's own; known ones keep the server's order.
        let mut a = json!({"containers": [{"name": "agnhost", "image": "x"}, {"name": "b"}]});
        merge(&mut a, &json!({"containers": [{"name": "test-rs", "image": "pause"}, {"name": "b", "image": "y"}]}), true);
        assert_eq!(a, json!({"containers": [{"name": "test-rs", "image": "pause"}, {"name": "agnhost", "image": "x"}, {"name": "b", "image": "y"}]}));
    }

    #[test]
    fn json_patches() {
        let mut d = json!({"spec": {"replicas": 1, "l": [1, 2]}});
        json_patch(&mut d, &json!([{"op": "replace", "path": "/spec/replicas", "value": 3}, {"op": "add", "path": "/spec/l/-", "value": 9},
            {"op": "remove", "path": "/spec/l/0"}, {"op": "add", "path": "/metadata", "value": {"a~b": 1}}])).unwrap();
        assert_eq!(d, json!({"spec": {"replicas": 3, "l": [2, 9]}, "metadata": {"a~b": 1}}));
        assert!(json_patch(&mut d, &json!([{"op": "test", "path": "/spec/replicas", "value": 4}])).is_err());
    }

    #[test]
    fn label_selectors() {
        let o = json!({"metadata": {"labels": {"app": "web", "tier": "front"}}});
        let m = |s: &str| labels_match(&o, &parse_labels(s).unwrap());
        assert!(m("app=web,tier==front"));
        assert!(m("app!=db,tier"));
        assert!(m("app in (web, db),tier notin (back)"));
        assert!(m("!missing"));
        assert!(!m("app=db"));
        assert!(!m("missing"));
        assert!(!m("app notin (web)"));
        let sel = json!({"matchLabels": {"app": "web"}, "matchExpressions": [{"key": "tier", "operator": "In", "values": ["front"]}]});
        assert!(labels_match(&o, &selector_reqs(&sel).unwrap()));
        assert!(labels_match(&o, &selector_reqs(&json!({"app": "web"})).unwrap()));
    }

    #[test]
    fn plucked_fields_are_those_of_the_text_parsed_whole() {
        let texts = [
            r#"{"metadata":{"name":"p","labels":{"a.b/c":"d","e":"f"},"generation":3},"spec":{"nodeName":"n1","unschedulable":false,"replicas":-2,"ratio":1.50,"big":1e3,"list":[1,{"x":1}],"none":null},"status":{"phase":"Running"}}"#,
            // Given twice: the last one counts, whatever the first led to.
            r#"{"status":{"phase":"Pending","x":1},"spec":"text","status":{"x":2},"spec":{"a":{"b":"c"}},"a.b":"dotted","a":{"b":"nested","":{"":"empty"}}}"#,
            r#"{"status":{"phase":"Pending"},"status":7,"e\"s\u0063":{"k\n":"v\t\u00e9"},"":"top"}"#,
            r#"{"involvedObject":{"kind":"Pod","name":"web","uid":"u"},"source":{"component":"kubelet"},"reportingComponent":"","count":2,"type":"Normal"}"#,
            r#"[{"status":{"phase":"x"}}]"#,
            r#""text""#,
            "null",
            "",
            r#"{"status":{"phase":"cut"}"#,
            r#"{"status":{"phase":"more"}} {}"#,
            r#"{"status":{"phase":"Running"},"bad":tru}"#,
        ];
        let paths = ["status.phase", "status", "status.x", "spec.nodeName", "spec.unschedulable", "spec.replicas", "spec.ratio", "spec.big", "spec.list", "spec.list.x", "spec.none", "spec.none.x",
            "spec.a.b", "spec.a", "metadata.labels.e", "metadata.labels.a.b/c", "metadata.generation", "a.b", "a", "a..", "a.", "", ".", "e\"sc.k\n", "involvedObject.name", "involvedObject.uid",
            "source.component", "source", "reportingComponent", "count", "type", "missing", "missing.deeper", "metadata.name.deeper", "metadata"];
        for text in texts {
            let whole: Value = serde_json::from_str(text).unwrap_or(Value::Null);
            // All at once, one at a time, and in pairs, where one path may be the start of the other.
            let all = pluck(text, paths.iter().copied());
            for (i, p) in paths.iter().enumerate() {
                let want = Leaf::of(field(&whole, p));
                assert_eq!(all[i], want, "{p} of {text}");
                assert_eq!(pluck(text, [*p].into_iter()), vec![want.clone()], "{p} alone of {text}");
                for q in paths {
                    assert_eq!(pluck(text, [q, *p].into_iter())[1], want, "{p} after {q} of {text}");
                }
            }
        }
        assert_eq!(pluck(r#"{"a":"plain","b":"esc\"aped"}"#, ["a", "b"].into_iter()), vec![Leaf::Str("plain".into()), Leaf::Str("esc\"aped".into())]);
        assert_eq!((Leaf::Str("x".into()).text(), Leaf::Bool(true).text(), Leaf::Other.text()), ("x", "", ""));
    }

    #[test]
    fn the_spec_is_all_but_metadata_and_status() {
        let a = json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "a"}, "data": {"k": "v"}, "immutable": true, "status": {"x": 1}});
        assert!(same_spec(&a, &json!({"data": {"k": "v"}, "immutable": true, "metadata": {"name": "b"}, "status": {}, "kind": "X"})));
        assert!(!same_spec(&a, &json!({"data": {"k": "w"}, "immutable": true})));
        assert!(!same_spec(&a, &json!({"data": {"k": "v"}})));
        assert!(!same_spec(&a, &json!({"data": {"k": "v"}, "immutable": true, "more": null})));
        assert!(!same_spec(&json!({"data": {"k": "v"}}), &a));
        assert!(same_spec(&json!({"metadata": {}}), &json!("not an object")) && same_spec(&Value::Null, &json!([1])));
        assert!(!same_spec(&json!({"spec": {}}), &Value::Null));
    }

    #[test]
    fn what_a_pod_asks_for() {
        let c = |req: &str, lim: &str| json!({"name": "c", "resources": {"requests": {"cpu": req}, "limits": {"cpu": lim}}});
        let side = |req: &str| json!({"name": "s", "restartPolicy": "Always", "resources": {"requests": {"cpu": req}}});
        // Side by side, sidecars among them; or the init container that asks more than they do.
        let spec = json!({"initContainers": [side("100m"), c("300m", "1"), side("50m")], "containers": [c("100m", "1"), c("100m", "2")]});
        assert_eq!(requests(&spec), (400, 0));
        assert_eq!(pod_asks(&spec, "limits", "cpu"), Some(3.0));
        let mut spec = json!({"initContainers": [side("100m"), side("50m")], "containers": [c("100m", "1"), c("200m", "2")]});
        assert_eq!(requests(&spec), (450, 0));
        // The overhead of its RuntimeClass on top; on a limit, only when there is one.
        spec["overhead"] = json!({"cpu": "50m", "memory": "10Mi"});
        assert_eq!(requests(&spec), (500, 10 << 20));
        assert_eq!((pod_asks(&spec, "limits", "cpu"), pod_asks(&spec, "limits", "memory")), (Some(3.05), None));
        // What the pod says for itself is what counts.
        spec["resources"] = json!({"requests": {"cpu": "1"}, "limits": {"memory": "64Mi"}});
        assert_eq!(requests(&spec), (1050, 74 << 20));
        // To the millicore, whatever the sum is as a float; a part of one counts as one.
        for (cpus, sum) in [(vec!["100m", "50m"], 150), (vec!["0.1", "0.2", "0.3"], 600), (vec!["1100m"], 1100), (vec!["0.0001"], 1), (vec!["0"], 0)] {
            let c: Vec<Value> = cpus.iter().map(|c| json!({"resources": {"requests": {"cpu": c}}})).collect();
            assert_eq!(requests(&json!({"containers": c})).0, sum, "{cpus:?}");
        }
        assert_eq!(pod_asks(&json!({"containers": [{"name": "c"}]}), "requests", "cpu"), None);
    }

    #[test]
    fn a_pod_s_own_requests_are_filled_in() {
        let mut spec = json!({"resources": {"limits": {"cpu": "2", "memory": "1Gi"}}, "containers": [{"name": "a", "resources": {"requests": {"cpu": "1500m"}}}, {"name": "b", "resources": {"limits": {"cpu": "500m"}}}]});
        default_pod_spec(&mut spec);
        default_pod_requests(&mut spec);
        // What its containers ask, else its limit.
        assert_eq!(spec["resources"]["requests"], json!({"cpu": "2", "memory": "1Gi"}));
        assert_eq!(qos(&spec), "Guaranteed");
        let mut spec = json!({"resources": {"requests": {"cpu": "1"}}, "containers": [{"name": "a"}]});
        default_pod_spec(&mut spec);
        default_pod_requests(&mut spec);
        assert_eq!(spec["resources"], json!({"requests": {"cpu": "1"}}));
        assert_eq!(["cpu", "cpu", "memory", "memory", "memory"].iter().zip([2.0, 0.25, 134217728.0, 1000.0, 0.0]).map(|(k, q)| written(k, q)).collect::<Vec<_>>(), ["2", "250m", "128Mi", "1000", "0"]);
    }

    #[test]
    fn service_classes() {
        let of = |r: Value| json!({"name": "c", "resources": r});
        let full = json!({"requests": {"cpu": "1", "memory": "1Gi"}, "limits": {"cpu": "1000m", "memory": "1Gi"}});
        let some = json!({"requests": {"cpu": "1"}});
        let class = |init: Value, main: Value, own: Value| qos(&json!({"initContainers": init, "containers": main, "resources": own}));
        assert_eq!(class(json!([]), json!([of(full.clone())]), Value::Null), "Guaranteed");
        assert_eq!(class(json!([]), json!([of(some.clone())]), Value::Null), "Burstable");
        assert_eq!(class(json!([]), json!([of(json!({"limits": {"example.com/gpu": "1"}}))]), Value::Null), "BestEffort");
        // One container of another class makes the pod burstable, an init one too.
        assert_eq!(class(json!([]), json!([of(full.clone()), of(Value::Null)]), Value::Null), "Burstable");
        assert_eq!(class(json!([of(Value::Null)]), json!([of(full.clone())]), Value::Null), "Burstable");
        // The pod's own, when it has some, and nothing of its containers'.
        assert_eq!(class(json!([]), json!([of(some)]), full), "Guaranteed");
        assert_eq!(class(json!([]), json!([of(Value::Null)]), json!({"limits": {"memory": "1Gi"}})), "Burstable");
    }

    #[test]
    fn quantities_and_percents() {
        assert_eq!(quantity(&json!("500m")), Some(0.5));
        assert_eq!(quantity(&json!("2")), Some(2.0));
        assert_eq!(quantity(&json!(3)), Some(3.0));
        assert_eq!(quantity(&json!("128Mi")), Some(134217728.0));
        assert_eq!(quantity(&json!("1e3")), Some(1000.0));
        assert_eq!(quantity(&Value::Null), None);
        assert_eq!(quantity(&json!("abc")), None);
        assert_eq!(int_or_percent(&json!("25%"), 6, true), 2);
        assert_eq!(int_or_percent(&json!("25%"), 6, false), 1);
        assert_eq!(int_or_percent(&json!(3), 6, false), 3);
    }

    /// What `kubectl get` shows of an object that did not say it.
    #[test]
    fn claims_cron_jobs_and_autoscalers_get_their_defaults() {
        for (kind, spec, want) in [
            ("persistentvolumeclaims", json!({"accessModes": ["ReadWriteOnce"]}), json!({"accessModes": ["ReadWriteOnce"], "volumeMode": "Filesystem"})),
            ("persistentvolumeclaims", json!({"volumeMode": "Block"}), json!({"volumeMode": "Block"})),
            ("persistentvolumes", json!({}), json!({"volumeMode": "Filesystem", "persistentVolumeReclaimPolicy": "Retain"})),
            ("cronjobs", json!({"suspend": true}), json!({"suspend": true, "concurrencyPolicy": "Allow", "successfulJobsHistoryLimit": 3, "failedJobsHistoryLimit": 1})),
        ] {
            let mut o = json!({"metadata": {"name": "a"}, "spec": spec});
            admit(res(kind), &mut o).unwrap();
            assert_eq!(o["spec"], want, "{kind}");
        }
        let mut hpa = json!({"metadata": {"name": "a"}, "spec": {"maxReplicas": 3, "scaleTargetRef": {"kind": "Deployment", "name": "web"}}});
        admit(res("horizontalpodautoscalers"), &mut hpa).unwrap();
        assert_eq!(hpa["spec"]["minReplicas"], 1);
    }

    #[test]
    fn pods_get_the_defaults_of_the_api_server() {
        let mut p = json!({"metadata": {"name": "p"}, "spec": {"containers": [{"name": "c", "image": "nginx"}]}});
        admit(res("pods"), &mut p).unwrap();
        assert_eq!(p["spec"]["restartPolicy"], "Always");
        assert_eq!(p["spec"]["containers"][0]["imagePullPolicy"], "Always");
        assert_eq!(p["spec"]["tolerations"].as_array().unwrap().len(), 2);
        assert_eq!(p["status"]["qosClass"], "BestEffort");
        let mut bad = json!({"metadata": {"name": "p"}, "spec": {"containers": []}});
        assert!(admit(res("pods"), &mut bad).is_err());
        let mut d = json!({"metadata": {"name": "d"}, "spec": {"selector": {"matchLabels": {"a": "b"}}, "template": {"metadata": {"labels": {"a": "c"}}, "spec": {"containers": [{"name": "c", "image": "x"}]}}}});
        assert!(admit(res("deployments"), &mut d).is_err());
        assert!(valid_name("web-1.x", false) && !valid_name("Web", false) && !valid_name("a.b", true) && !valid_name("-a", true));
    }
}
