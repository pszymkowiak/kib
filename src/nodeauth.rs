//! What a node may do with its own certificate (`system:node:<name>`, group `system:nodes`):
//! its own objects, the pods bound to it, and what those pods use. Two halves, as in
//! kube-apiserver: the Node authorizer (`allows`), which looks at what is asked and at what the
//! node's pods name, and the NodeRestriction admission plugin (`create`, `update`, `delete`,
//! `token`), which looks at the objects themselves. A node broken into then gives what runs on
//! it, not the cluster.
//!
//! Where kib differs from Kubernetes: a node reads every Node (kib's agents route the pods'
//! networks themselves, with no network plugin to do it), the Services and their endpoints (the
//! service proxy is in the agent), the NetworkPolicies, the namespaces' labels and where every pod
//! is on the network (podview.rs: the agent applies the policies), and may delete its own Node
//! (`delete`), so that a machine of an autoscaling group leaves by itself.

use crate::obj::{self, s};
use crate::rbac::Attrs;
use crate::store::Inner;
use serde_json::{json, Value};
use std::sync::OnceLock;

pub const PREFIX: &str = "system:node:";
pub const GROUP: &str = "system:nodes";

/// The taints a node registered itself with: written when it makes its Node, never by it.
const REGISTERED_TAINTS: &str = "kib.io/registered-taints";

/// What a Node says of itself that the node may not write: the server does.
const NOT_ITS_OWN: [&str; 3] = [REGISTERED_TAINTS, "kib.io/raft-join", crate::voldata::TO_REMOVE];

/// The node a user is, by its certificate's name and group.
pub fn name(user: &Value) -> Option<&str> {
    let name = user["username"].as_str()?.strip_prefix(PREFIX).filter(|n| !n.is_empty())?;
    user["groups"].as_array()?.iter().any(|g| g == GROUP).then_some(name)
}

/// What every node may do, whatever runs on it.
fn rules() -> &'static [Value] {
    static RULES: OnceLock<Vec<Value>> = OnceLock::new();
    RULES.get_or_init(|| {
        let rule = |groups: &[&str], resources: &[&str], verbs: &[&str]| json!({"apiGroups": groups, "resources": resources, "verbs": verbs});
        let read = &["get", "list", "watch"];
        vec![
            // Whoever asks the node for logs or metrics is checked with the API server.
            rule(&["authentication.k8s.io"], &["tokenreviews"], &["create"]),
            rule(&["authorization.k8s.io"], &["subjectaccessreviews", "localsubjectaccessreviews"], &["create"]),
            rule(&[""], &["nodes", "services", "endpoints"], read),
            rule(&["networking.k8s.io"], &["networkpolicies"], read),
            rule(&["discovery.k8s.io"], &["endpointslices"], read),
            rule(&["storage.k8s.io"], &["csidrivers", "storageclasses"], read),
            rule(&["node.k8s.io"], &["runtimeclasses"], read),
            rule(&["", "events.k8s.io"], &["events"], &["create", "patch", "update"]),
            // Its certificate, asked for again before it expires; the authorities pods trust.
            rule(&["certificates.k8s.io"], &["certificatesigningrequests"], &["create", "get", "list", "watch"]),
            rule(&["certificates.k8s.io"], &["clustertrustbundles"], read),
            // The servers of the control plane, to move to another when one is gone.
            json!({"nonResourceURLs": ["/raft/v1/status"], "verbs": ["get"]}),
        ]
    })
}

/// The Node authorizer: whether node `node` may do it. What is not allowed here may still be by
/// RBAC. The writes to pods, to its Node and of tokens are looked at again with the object they
/// are about (`create`, `update`, `delete`, `token`).
pub fn allows(g: &Inner, node: &str, a: &Attrs) -> bool {
    if rules().iter().any(|r| crate::rbac::rule_allows(r, a)) {
        return true;
    }
    if a.path.is_some() {
        return false;
    }
    // One object, read: by its name, or a list or watch of it alone by a field selector.
    let read = matches!(a.verb.as_str(), "get" | "list" | "watch") && !a.name.is_empty() && a.sub.is_empty();
    let change = matches!(a.verb.as_str(), "update" | "patch");
    match (a.group.as_str(), a.resource.as_str()) {
        ("", "nodes") => a.verb == "create" && a.sub.is_empty()
            || a.name == node && (change && matches!(a.sub.as_str(), "" | "status") || a.verb == "delete" && a.sub.is_empty()),
        ("", "pods") => match a.sub.as_str() {
            "" => match a.verb.as_str() {
                "create" | "delete" => true,
                "list" | "watch" if a.on == node || a.network_view => true,
                _ => read && g.get(&obj::key("pods", &a.ns, &a.name)).is_some_and(|p| p.node.as_deref() == Some(node)),
            },
            "status" => change,
            "eviction" => a.verb == "create",
            _ => false,
        },
        ("", "namespaces") => a.network_view && matches!(a.verb.as_str(), "list" | "watch"),
        ("", "secrets") => read && uses_secret(g, node, &a.ns, &a.name),
        ("", "configmaps") => read && names_it(g, node, &a.ns, &a.name, false),
        ("", "persistentvolumeclaims") => (read || change && a.sub == "status") && uses_claim(g, node, &a.ns, &a.name),
        // Read, and written among those that have its data or taken off (`update`).
        ("", "persistentvolumes") => (read || a.verb == "patch" && a.sub.is_empty()) && (uses_volume(g, node, &a.name) || has_data(g, node, &a.name)),
        ("", "serviceaccounts") => (read || a.verb == "create" && a.sub == "token") && pods_naming(g, node, &a.ns, &a.name).any(|p| p["spec"]["serviceAccountName"] == a.name.as_str()),
        ("coordination.k8s.io", "leases") => a.ns == "kube-node-lease" && own(a, node),
        ("storage.k8s.io", "csinodes") => own(a, node),
        ("storage.k8s.io", "volumeattachments") => read && on_node(g, "volumeattachments", "", &a.name, node),
        ("certificates.k8s.io", "podcertificaterequests") => a.verb == "create" && a.sub.is_empty() || read && on_node(g, "podcertificaterequests", &a.ns, &a.name, node),
        _ => false,
    }
}

/// An object of the node's own name, all of whose verbs it has (its Lease, its CSINode).
fn own(a: &Attrs, node: &str) -> bool {
    a.sub.is_empty() && (a.verb == "create" || a.name == node && matches!(a.verb.as_str(), "get" | "list" | "watch" | "update" | "patch" | "delete"))
}

/// An object whose spec names the node.
fn on_node(g: &Inner, store: &str, ns: &str, name: &str, node: &str) -> bool {
    g.get(&obj::key(store, ns, name)).is_some_and(|o| o.value()["spec"]["nodeName"] == node)
}

/// The pods bound to the node in a namespace whose text has `name` as a whole value: the few
/// that may name it are parsed, no other. Mirror pods name nothing: the node writes them itself.
fn pods_naming(g: &Inner, node: &str, ns: &str, name: &str) -> impl Iterator<Item = Value> {
    let prefix = format!("pods/{ns}/");
    let whole = format!("\"{name}\"");
    let found: Vec<crate::store::O> = g.list(&prefix).filter(|(_, o)| o.node.as_deref() == Some(node) && o.raw.contains(&whole)).map(|(_, o)| o.clone()).collect();
    found.into_iter().map(|o| o.value()).filter(|p| !mirror(p))
}

fn mirror(pod: &Value) -> bool {
    pod["metadata"]["annotations"]["kubernetes.io/config.mirror"].is_string()
}

/// The Secrets (or ConfigMaps) a pod names: its pull secrets, its containers' environment, its
/// volumes.
fn named(pod: &Value, secrets: bool) -> Vec<&str> {
    let spec = &pod["spec"];
    let list = |v: &'static str| spec[v].as_array().into_iter().flatten();
    let mut out: Vec<&Value> = Vec::new();
    if secrets {
        out.extend(list("imagePullSecrets").map(|r| &r["name"]));
    }
    for c in list("initContainers").chain(list("containers")).chain(list("ephemeralContainers")) {
        let (whole, key) = if secrets { ("secretRef", "secretKeyRef") } else { ("configMapRef", "configMapKeyRef") };
        out.extend(c["envFrom"].as_array().into_iter().flatten().map(|f| &f[whole]["name"]));
        out.extend(c["env"].as_array().into_iter().flatten().map(|e| &e["valueFrom"][key]["name"]));
    }
    for v in list("volumes") {
        let sources = v["projected"]["sources"].as_array().into_iter().flatten();
        if secrets {
            out.extend(sources.map(|x| &x["secret"]["name"]));
            out.extend([&v["secret"]["secretName"], &v["azureFile"]["secretName"], &v["csi"]["nodePublishSecretRef"]["name"]]);
            out.extend(["cephfs", "cinder", "flexVolume", "iscsi", "rbd", "scaleIO", "storageos"].iter().map(|k| &v[*k]["secretRef"]["name"]));
        } else {
            out.extend(sources.map(|x| &x["configMap"]["name"]));
            out.push(&v["configMap"]["name"]);
        }
    }
    out.into_iter().filter_map(|v| v.as_str()).filter(|n| !n.is_empty()).collect()
}

/// Whether a pod of the node names this Secret (or ConfigMap).
fn names_it(g: &Inner, node: &str, ns: &str, name: &str, secret: bool) -> bool {
    pods_naming(g, node, ns, name).any(|p| named(&p, secret).contains(&name))
}

/// The claims a pod mounts: those it names, and those made for its ephemeral volumes.
fn claims(pod: &Value) -> Vec<String> {
    pod["spec"]["volumes"].as_array().into_iter().flatten().filter_map(|v| match v["persistentVolumeClaim"]["claimName"].as_str() {
        Some(c) => Some(c.to_string()),
        None => v["ephemeral"].is_object().then(|| format!("{}-{}", s(&pod["metadata"]["name"]), s(&v["name"]))),
    }).collect()
}

/// Whether a pod of the node mounts this claim.
fn uses_claim(g: &Inner, node: &str, ns: &str, claim: &str) -> bool {
    pods_naming(g, node, ns, claim).any(|p| claims(&p).iter().any(|c| c == claim))
        || pods_naming(g, node, ns, "ephemeral").any(|p| claims(&p).iter().any(|c| c == claim))
}

/// The claim a volume is bound to, both saying so, when a pod of the node mounts it.
fn uses_volume(g: &Inner, node: &str, volume: &str) -> bool {
    let Some(pv) = g.value(&obj::key("persistentvolumes", "", volume)) else { return false };
    let (ns, claim) = (s(&pv["spec"]["claimRef"]["namespace"]), s(&pv["spec"]["claimRef"]["name"]));
    !claim.is_empty() && g.value(&obj::key("persistentvolumeclaims", ns, claim)).is_some_and(|c| c["spec"]["volumeName"] == volume) && uses_claim(g, node, ns, claim)
}

/// Whether the node has data of this volume, which it removes when the volume is released.
fn has_data(g: &Inner, node: &str, volume: &str) -> bool {
    g.value(&obj::key("persistentvolumes", "", volume)).is_some_and(|pv| crate::voldata::data_on(&pv).contains(&node))
}

/// Whether a pod of the node uses this Secret: by its name, or through a volume whose driver
/// needs it on the node.
fn uses_secret(g: &Inner, node: &str, ns: &str, name: &str) -> bool {
    if names_it(g, node, ns, name, true) {
        return true;
    }
    let whole = format!("\"{name}\"");
    g.list("persistentvolumes/").filter(|(_, o)| o.raw.contains(&whole)).map(|(_, o)| o.value()).any(|pv| {
        let spec = &pv["spec"];
        // Its namespace, or the claim's when it says none.
        let is = |r: &Value, name_of: &str, ns_of: &str| r[name_of] == name && r[ns_of].as_str().filter(|n| !n.is_empty()).unwrap_or(s(&spec["claimRef"]["namespace"])) == ns;
        let csi = ["nodeStageSecretRef", "nodePublishSecretRef", "nodeExpandSecretRef"].iter().any(|r| is(&spec["csi"][*r], "name", "namespace"));
        let other = ["cephfs", "cinder", "flexVolume", "iscsi", "rbd", "scaleIO", "storageos"].iter().any(|v| is(&spec[*v]["secretRef"], "name", "namespace"));
        (csi || other || is(&spec["azureFile"], "secretName", "secretNamespace")) && uses_volume(g, node, s(&pv["metadata"]["name"]))
    })
}

/// Whether a node may give itself this label, as NodeRestriction: any but those of
/// kubernetes.io and k8s.io, where only what kubelet says of itself is left. An administrator
/// can then trust `node-role.kubernetes.io/` and `node-restriction.kubernetes.io/` ones.
pub fn may_label(label: &str) -> bool {
    let Some((domain, _)) = label.split_once('/') else { return true };
    let within = |d: &str| domain == d || domain.strip_suffix(d).is_some_and(|x| x.ends_with('.'));
    if !within("kubernetes.io") && !within("k8s.io") {
        return true;
    }
    if within("node-restriction.kubernetes.io") {
        return false;
    }
    within("kubelet.kubernetes.io") || within("node.kubernetes.io")
        || matches!(label, "kubernetes.io/hostname" | "kubernetes.io/os" | "kubernetes.io/arch"
            | "beta.kubernetes.io/os" | "beta.kubernetes.io/arch" | "beta.kubernetes.io/instance-type"
            | "topology.kubernetes.io/zone" | "topology.kubernetes.io/region"
            | "failure-domain.beta.kubernetes.io/zone" | "failure-domain.beta.kubernetes.io/region")
}

/// The labels that differ, that a node may not write itself.
fn forbidden_labels(new: &Value, cur: &Value) -> Vec<String> {
    let empty = serde_json::Map::new();
    let (new, cur) = (new.as_object().unwrap_or(&empty), cur.as_object().unwrap_or(&empty));
    let mut bad: Vec<String> = new.iter().filter(|(k, v)| cur.get(*k) != Some(v)).map(|(k, _)| k)
        .chain(cur.keys().filter(|k| !new.contains_key(*k))).filter(|k| !may_label(k)).cloned().collect();
    bad.sort();
    bad
}

/// A Node as its own node writes it: no label nor annotation that is not its to say.
fn own_node(node: &str, new: &Value, cur: &Value) -> Result<(), String> {
    if new["metadata"]["name"] != node {
        return Err(format!("node \"{node}\" is not allowed to modify node \"{}\"", s(&new["metadata"]["name"])));
    }
    let bad = forbidden_labels(&new["metadata"]["labels"], &cur["metadata"]["labels"]);
    if !bad.is_empty() {
        return Err(format!("is not allowed to modify labels: {} (an administrator sets them: kubectl label node {node} ...)", bad.join(", ")));
    }
    if let Some(a) = NOT_ITS_OWN.iter().find(|a| new["metadata"]["annotations"][**a] != cur["metadata"]["annotations"][**a]) {
        return Err(format!("is not allowed to modify annotation {a}"));
    }
    if new["metadata"]["ownerReferences"] != cur["metadata"]["ownerReferences"] {
        return Err("is not allowed to modify ownerReferences".into());
    }
    Ok(())
}

/// The first and last address of an IPv4 network.
pub fn range(cidr: &str) -> Option<(u32, u32)> {
    let (ip, len) = cidr.split_once('/')?;
    let (ip, len) = (u32::from(ip.parse::<std::net::Ipv4Addr>().ok()?), len.parse::<u32>().ok().filter(|l| *l <= 32)?);
    let host = u32::MAX.checked_shr(len).unwrap_or(0);
    Some((ip & !host, ip | host))
}

/// The pods' network a node gives itself (`--pod-cidr`), which every other node routes to it: one
/// of the cluster's, and no other node's. Any other would bring it traffic that is not its own.
fn pod_range(g: &Inner, node: &str, spec: &Value) -> Result<(), String> {
    let all: Vec<&str> = spec["podCIDR"].as_str().into_iter().chain(spec["podCIDRs"].as_array().into_iter().flatten().map(s)).filter(|c| !c.is_empty()).collect();
    let Some(cidr) = all.first() else { return Ok(()) };
    let whole = format!("{}.0.0/16", crate::api::net().pods);
    let (Some((from, to)), Some((first, last))) = (range(cidr), range(&whole)) else { return Err(format!("spec.podCIDR {cidr}: not an IPv4 network")) };
    if all.iter().any(|c| c != cidr) || from < first || to > last {
        return Err(format!("node \"{node}\" can only have pods in the cluster's network, {whole} (kib server --pod-network), not {}", all.join(", ")));
    }
    let other = g.list("nodes/").map(|(_, o)| o.value()).find(|n| n["metadata"]["name"] != node && range(s(&n["spec"]["podCIDR"])).is_some_and(|(a, b)| a <= to && from <= b));
    other.map_or(Ok(()), |n| Err(format!("the pods' network {cidr} is that of node \"{0}\": if its machine is gone, delete it (kubectl delete node {0})", s(&n["metadata"]["name"]))))
}

/// An object a node makes, before anything is filled in: its own Node, Lease and CSINode, a
/// mirror pod of a static pod it runs, a certificate request for itself or for a pod of its own.
pub fn create(g: &Inner, node: &str, store: &str, ns: &str, o: &mut Value) -> Result<(), String> {
    match store {
        "nodes" => {
            own_node(node, o, &Value::Null)?;
            pod_range(g, node, &o["spec"])?;
            let taints: Vec<String> = o["spec"]["taints"].as_array().into_iter().flatten().map(taint).collect();
            if !taints.is_empty() {
                o["metadata"]["annotations"][REGISTERED_TAINTS] = json!(json!(taints).to_string());
            }
            Ok(())
        }
        "leases" if ns != "kube-node-lease" => Err(format!("node \"{node}\" can only make a lease in the namespace kube-node-lease")),
        "leases" | "csinodes" if o["metadata"]["name"] != node => Err(format!("node \"{node}\" can only make {store} with its own name")),
        "pods" => mirror_pod(g, node, o),
        "certificatesigningrequests" => {
            let kubelet = matches!(s(&o["spec"]["signerName"]), "kubernetes.io/kube-apiserver-client-kubelet" | "kubernetes.io/kubelet-serving");
            let cn = crate::pki::requested(&o["spec"]).map(|(cn, _)| cn).unwrap_or_default();
            if kubelet && cn.strip_prefix(PREFIX) != Some(node) {
                return Err(format!("node \"{node}\" can only ask for its own certificate, CN={PREFIX}{node}"));
            }
            Ok(())
        }
        "podcertificaterequests" => {
            let spec = &o["spec"];
            let pod = g.value(&obj::key("pods", ns, s(&spec["podName"]))).filter(|p| p["metadata"]["uid"] == spec["podUID"] && p["spec"]["nodeName"] == node && !mirror(p));
            if spec["nodeName"] != node || pod.is_none_or(|p| p["spec"]["serviceAccountName"] != spec["serviceAccountName"]) {
                return Err(format!("node \"{node}\" can only ask for a certificate for a pod that runs on it"));
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// A pod a node makes: the mirror of a static pod it runs already, owned by its Node, which
/// names nothing of the cluster (it would otherwise be a way to any Secret).
fn mirror_pod(g: &Inner, node: &str, o: &Value) -> Result<(), String> {
    let spec = &o["spec"];
    if !mirror(o) {
        return Err(format!("pod does not have \"kubernetes.io/config.mirror\" annotation, node \"{node}\" can only create mirror pods"));
    }
    if spec["nodeName"] != node {
        return Err(format!("node \"{node}\" can only create pods with spec.nodeName set to itself"));
    }
    let uid = g.value(&obj::key("nodes", "", node)).map(|n| n["metadata"]["uid"].clone());
    let owner = &o["metadata"]["ownerReferences"];
    if owner.as_array().map_or(0, Vec::len) != 1 || owner[0]["kind"] != "Node" || owner[0]["apiVersion"] != "v1" || owner[0]["name"] != node || Some(&owner[0]["uid"]) != uid.as_ref() {
        return Err(format!("node \"{node}\" can only create pods with an owner reference set to itself"));
    }
    let what = if [&spec["serviceAccountName"], &spec["serviceAccount"]].iter().any(|a| !s(a).is_empty()) {
        "a service account"
    } else if !named(o, true).is_empty() {
        "secrets"
    } else if !named(o, false).is_empty() {
        "configmaps"
    } else if !claims(o).is_empty() {
        "persistentvolumeclaims"
    } else if spec["resourceClaims"].as_array().is_some_and(|l| !l.is_empty()) {
        "resourceclaims"
    } else if spec["volumes"].as_array().into_iter().flatten().flat_map(|v| v["projected"]["sources"].as_array().into_iter().flatten())
        .any(|x| x["serviceAccountToken"].is_object() || x["podCertificate"].is_object()) {
        "service account tokens"
    } else {
        return Ok(());
    };
    Err(format!("node \"{node}\" can not create pods that reference {what}"))
}

/// An object a node changes: `cur` as it is, `new` as it would be.
pub fn update(node: &str, store: &str, sub: &str, cur: &Value, new: &Value) -> Result<(), String> {
    match store {
        "nodes" => {
            own_node(node, new, cur)?;
            if new["spec"]["taints"] != cur["spec"]["taints"] {
                return Err("is not allowed to modify taints".into());
            }
            // Of its spec, whether it takes pods; the rest (its pods' network) was said when it was made.
            let rest = |v: &Value| v["spec"].as_object().into_iter().flatten().filter(|(k, _)| *k != "unschedulable").map(|(k, v)| (k.clone(), v.clone())).collect::<Vec<_>>();
            if rest(new) != rest(cur) {
                return Err("is not allowed to modify its spec, but for unschedulable".into());
            }
            Ok(())
        }
        "pods" => {
            if cur["spec"]["nodeName"] != node {
                return Err(format!("node \"{node}\" can only update pod status for pods with spec.nodeName set to itself"));
            }
            if new["metadata"]["labels"] != cur["metadata"]["labels"] {
                return Err(format!("node \"{node}\" cannot update labels through pod status"));
            }
            Ok(())
        }
        // Whether it has the volume's data itself, on a volume that says who has.
        "persistentvolumes" => {
            use crate::voldata::{data_on, DATA_ON};
            let mut as_it_was = new.clone();
            as_it_was["metadata"]["annotations"][DATA_ON] = cur["metadata"]["annotations"][DATA_ON].clone();
            let others = |v: &Value| data_on(v).into_iter().filter(|n| *n != node).map(String::from).collect::<Vec<_>>();
            if !cur["metadata"]["annotations"][DATA_ON].is_string() || as_it_was != *cur || others(new) != others(cur) {
                return Err(format!("node \"{node}\" can only write in {DATA_ON} whether it has the volume's data"));
            }
            Ok(())
        }
        // What growing a volume changes: its size and how far that is.
        "persistentvolumeclaims" if sub == "status" => {
            let rest = |v: &Value| {
                let mut v = v.clone();
                for f in ["capacity", "conditions", "allocatedResources", "allocatedResourceStatuses"] {
                    v["status"].as_object_mut().map(|m| m.remove(f));
                }
                (v["status"].clone(), v["metadata"]["labels"].clone(), v["metadata"]["annotations"].clone())
            };
            if rest(new) != rest(cur) {
                return Err(format!("node \"{node}\" is not allowed to update fields other than status.capacity and status.conditions"));
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// A taint as one text.
fn taint(t: &Value) -> String {
    format!("{}={}:{}", s(&t["key"]), s(&t["value"]), s(&t["effect"]))
}

/// An object a node deletes, or a pod it evicts. Its own Node too, which Kubernetes refuses: a
/// node that makes its Node again has left the taints on it behind. So not with a taint someone
/// else put there; those of the node's life (`node.kubernetes.io/`) and those it registered with
/// come back.
pub fn delete(node: &str, store: &str, cur: &Value) -> Result<(), String> {
    match store {
        "pods" if cur["spec"]["nodeName"] != node => Err(format!("node \"{node}\" can only delete pods with spec.nodeName set to itself")),
        "nodes" => {
            let own: Vec<String> = serde_json::from_str(s(&cur["metadata"]["annotations"][REGISTERED_TAINTS])).unwrap_or_default();
            match cur["spec"]["taints"].as_array().into_iter().flatten().find(|t| !s(&t["key"]).starts_with("node.kubernetes.io/") && !own.contains(&taint(t))) {
                Some(t) => Err(format!("node \"{node}\" can not delete its Node while it has the taint {}, which it did not register with", taint(t))),
                None => Ok(()),
            }
        }
        _ => Ok(()),
    }
}

/// A service account's token a node asks for: bound to a pod of its own that runs as that
/// account, for an audience the pod (or the driver of one of its volumes) asks for.
pub fn token(g: &Inner, node: &str, ns: &str, account: &str, spec: &Value) -> Result<(), String> {
    let bound = &spec["boundObjectRef"];
    if bound["kind"] != "Pod" || s(&bound["name"]).is_empty() {
        return Err(format!("node \"{node}\" requested token not bound to a pod"));
    }
    if s(&bound["uid"]).is_empty() {
        return Err(format!("node \"{node}\" requested token with a pod binding without a uid"));
    }
    let Some(pod) = g.value(&obj::key("pods", ns, s(&bound["name"]))) else { return Err(format!("pod \"{}\" not found", s(&bound["name"]))) };
    if pod["metadata"]["uid"] != bound["uid"] {
        return Err(format!("the UID in the bound object reference ({}) does not match the UID in record", s(&bound["uid"])));
    }
    if pod["spec"]["nodeName"] != node || mirror(&pod) || pod["spec"]["serviceAccountName"] != account {
        return Err(format!("node \"{node}\" requested token bound to a pod scheduled on a different node, or of another service account"));
    }
    for audience in spec["audiences"].as_array().into_iter().flatten().map(s).filter(|a| !a.is_empty() && !crate::sa::is_api(a)) {
        if !asks_for(g, &pod, ns, audience) {
            return Err(format!("audience \"{audience}\" not found in pod spec volume"));
        }
    }
    Ok(())
}

/// Whether a volume of the pod wants tokens for this audience: a projected one, or a CSI
/// driver's (its CSIDriver's tokenRequests).
fn asks_for(g: &Inner, pod: &Value, ns: &str, audience: &str) -> bool {
    let volumes = || pod["spec"]["volumes"].as_array().into_iter().flatten();
    if volumes().flat_map(|v| v["projected"]["sources"].as_array().into_iter().flatten()).any(|x| x["serviceAccountToken"]["audience"] == audience) {
        return true;
    }
    let of_claims = claims(pod).into_iter().filter_map(|c| {
        let volume = g.value(&obj::key("persistentvolumeclaims", ns, &c))?["spec"]["volumeName"].as_str()?.to_string();
        g.value(&obj::key("persistentvolumes", "", &volume))?["spec"]["csi"]["driver"].as_str().map(String::from)
    });
    volumes().filter_map(|v| v["csi"]["driver"].as_str().map(String::from)).chain(of_claims).any(|d| {
        g.value(&obj::key("csidrivers", "", &d)).is_some_and(|d| d["spec"]["tokenRequests"].as_array().into_iter().flatten().any(|t| t["audience"] == audience))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Store;
    use std::sync::Arc;

    /// Two nodes, n1 and n2, with a pod each (`web` in `app`, `db` in `data`) and what it uses.
    fn cluster() -> (Arc<Store>, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("kib-nodeauth-{}", crate::util::hex(&crate::util::random(6))));
        let st = Store::open(&dir, None).unwrap();
        let pod = |name: &str, node: &str, more: Value| {
            let mut p = json!({"metadata": {"name": name, "uid": format!("uid-{name}"), "labels": {"app": name}},
                "spec": {"nodeName": node, "serviceAccountName": name, "imagePullSecrets": [{"name": "pull"}],
                    "containers": [{"name": "c", "image": "i", "env": [{"name": "A", "valueFrom": {"secretKeyRef": {"name": "env", "key": "k"}}}], "envFrom": [{"configMapRef": {"name": "from"}}]}],
                    "volumes": [{"name": "s", "secret": {"secretName": "files"}}, {"name": "d", "persistentVolumeClaim": {"claimName": "disk"}}, {"name": "scratch", "ephemeral": {"volumeClaimTemplate": {"spec": {}}}},
                        {"name": "p", "projected": {"sources": [{"configMap": {"name": "root-ca"}}, {"serviceAccountToken": {"audience": "vault", "path": "t"}}]}}]}});
            obj::merge(&mut p, &more, false);
            p
        };
        st.write(|g| {
            for n in ["n1", "n2"] {
                g.put(&format!("nodes//{n}"), json!({"metadata": {"name": n, "uid": format!("uid-{n}")}, "spec": {"podCIDR": if n == "n1" { "10.90.1.0/24" } else { "10.90.2.0/24" }}}));
            }
            g.put("pods/app/web", pod("web", "n1", json!({"metadata": {"namespace": "app"}})));
            g.put("pods/data/db", pod("db", "n2", json!({"metadata": {"namespace": "data"}})));
            // A mirror pod gives its node nothing, whatever it says it uses.
            g.put("pods/kube-system/etcd-n1", pod("etcd-n1", "n1", json!({"metadata": {"namespace": "kube-system", "annotations": {"kubernetes.io/config.mirror": "x"}}})));
            for (ns, pv) in [("app", "pv-app"), ("data", "pv-data")] {
                g.put(&format!("persistentvolumeclaims/{ns}/disk"), json!({"metadata": {"name": "disk", "namespace": ns}, "spec": {"volumeName": pv}}));
                g.put(&format!("persistentvolumes//{pv}"), json!({"metadata": {"name": pv}, "spec": {"claimRef": {"namespace": ns, "name": "disk"},
                    "csi": {"driver": "csi.example", "nodeStageSecretRef": {"name": format!("stage-{ns}"), "namespace": "csi"}, "controllerPublishSecretRef": {"name": format!("attach-{ns}"), "namespace": "csi"}}}}));
            }
            // Bound to a claim that is another volume's.
            g.put("persistentvolumes//pv-liar", json!({"metadata": {"name": "pv-liar"}, "spec": {"claimRef": {"namespace": "app", "name": "disk"}, "csi": {"driver": "d", "nodeStageSecretRef": {"name": "lie", "namespace": "data"}}}}));
            // Released: its claim is gone, the data still on n1 (and not on n2).
            g.put("persistentvolumes//pvc-gone", json!({"metadata": {"name": "pvc-gone", "annotations": {crate::voldata::DATA_ON: "n0,n1"}}, "spec": {"claimRef": {"namespace": "app", "name": "gone"}}}));
            g.put("csidrivers//csi.example", json!({"metadata": {"name": "csi.example"}, "spec": {"tokenRequests": [{"audience": "storage"}]}}));
            g.put("volumeattachments//a1", json!({"metadata": {"name": "a1"}, "spec": {"nodeName": "n1"}}));
            g.put("volumeattachments//a2", json!({"metadata": {"name": "a2"}, "spec": {"nodeName": "n2"}}));
        }).unwrap();
        (st, dir)
    }

    fn user(node: &str) -> Value {
        json!({"username": format!("system:node:{node}"), "groups": ["system:nodes", "system:authenticated"]})
    }

    #[test]
    fn a_node_reaches_what_its_pods_use_and_nothing_else() {
        let (st, dir) = cluster();
        let g = st.lock();
        // As the API server asks: the request's method and path, of node n1.
        let may = |method: &str, target: &str| {
            let (path, query) = target.split_once('?').unwrap_or((target, ""));
            let q = |k: &str| query.split('&').find_map(|p| p.split_once('=').filter(|(x, _)| *x == k)).map(|(_, v)| v.to_string());
            crate::rbac::authorize(&g, &user("n1"), &crate::rbac::attrs(method, path, &q)).is_ok()
        };
        for (method, path) in [
            ("GET", "/api/v1/nodes"), ("GET", "/api/v1/nodes/n2"), ("POST", "/api/v1/nodes"), ("PATCH", "/api/v1/nodes/n1"), ("PATCH", "/api/v1/nodes/n1/status"), ("DELETE", "/api/v1/nodes/n1"),
            ("GET", "/api/v1/pods?fieldSelector=spec.nodeName=n1"), ("GET", "/api/v1/pods?watch=true&fieldSelector=spec.nodeName=n1"), ("GET", "/api/v1/namespaces/app/pods/web"),
            ("PATCH", "/api/v1/namespaces/app/pods/web/status"), ("DELETE", "/api/v1/namespaces/app/pods/web"), ("POST", "/api/v1/namespaces/app/pods/web/eviction"),
            // Its pod's Secrets: to pull its image, in its environment, as files; its driver's.
            ("GET", "/api/v1/namespaces/app/secrets/pull"), ("GET", "/api/v1/namespaces/app/secrets/env"), ("GET", "/api/v1/namespaces/app/secrets/files"), ("GET", "/api/v1/namespaces/csi/secrets/stage-app"),
            ("GET", "/api/v1/namespaces/app/secrets?watch=true&fieldSelector=metadata.name=env"),
            ("GET", "/api/v1/namespaces/app/configmaps/from"), ("GET", "/api/v1/namespaces/app/configmaps/root-ca"),
            ("GET", "/api/v1/namespaces/app/persistentvolumeclaims/disk"), ("GET", "/api/v1/namespaces/app/persistentvolumeclaims/web-scratch"), ("PATCH", "/api/v1/namespaces/app/persistentvolumeclaims/disk/status"),
            ("GET", "/api/v1/persistentvolumes/pv-app"), ("PATCH", "/api/v1/persistentvolumes/pv-app"), ("GET", "/api/v1/persistentvolumes/pvc-gone"), ("PATCH", "/api/v1/persistentvolumes/pvc-gone"), ("GET", "/api/v1/namespaces/app/serviceaccounts/web"), ("POST", "/api/v1/namespaces/app/serviceaccounts/web/token"),
            ("GET", "/apis/storage.k8s.io/v1/volumeattachments/a1"), ("PUT", "/apis/storage.k8s.io/v1/csinodes/n1"), ("PATCH", "/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases/n1"),
            ("GET", "/api/v1/pods?kibView=network"), ("GET", "/api/v1/pods?watch=1&kibView=network"), ("GET", "/api/v1/namespaces?watch=1&kibView=network"), ("GET", "/apis/networking.k8s.io/v1/networkpolicies"),
            ("GET", "/api/v1/services"), ("GET", "/apis/discovery.k8s.io/v1/endpointslices?watch=1"), ("POST", "/api/v1/namespaces/app/events"), ("GET", "/raft/v1/status"),
            ("POST", "/apis/authentication.k8s.io/v1/tokenreviews"), ("POST", "/apis/certificates.k8s.io/v1/certificatesigningrequests"),
        ] {
            assert!(may(method, path), "{method} {path} refused");
        }
        for (method, path) in [
            ("PATCH", "/api/v1/nodes/n2"), ("PATCH", "/api/v1/nodes/n2/status"), ("DELETE", "/api/v1/nodes/n2"), ("DELETE", "/api/v1/nodes"), ("GET", "/api/v1/nodes/n2/proxy/metrics"),
            ("GET", "/api/v1/pods?kibView=network&fieldSelector=spec.serviceAccountName%3Dadmin"), ("GET", "/api/v1/namespaces?kibView=network&fieldSelector=metadata.annotations.k%3Dv"),
            ("GET", "/api/v1/pods"), ("GET", "/api/v1/pods?fieldSelector=spec.nodeName=n2"), ("GET", "/api/v1/pods?fieldSelector=spec.nodeName!=n1"), ("GET", "/api/v1/namespaces/data/pods/db"), ("GET", "/api/v1/namespaces/data/pods?watch=true"),
            ("PATCH", "/api/v1/namespaces/app/pods/web"), ("PUT", "/api/v1/namespaces/app/pods/web/ephemeralcontainers"), ("POST", "/api/v1/namespaces/app/pods/web/binding"), ("POST", "/api/v1/namespaces/data/pods/db/exec"), ("GET", "/api/v1/namespaces/data/pods/db/log"),
            // The other node's pod's Secrets, all of them, or one nobody uses; the mirror pod's.
            ("GET", "/api/v1/secrets"), ("GET", "/api/v1/namespaces/app/secrets"), ("GET", "/api/v1/namespaces/data/secrets/env"), ("GET", "/api/v1/namespaces/data/secrets/files"), ("GET", "/api/v1/namespaces/app/secrets/other"),
            ("GET", "/api/v1/namespaces/kube-system/secrets/env"), ("GET", "/api/v1/namespaces/csi/secrets/stage-data"), ("GET", "/api/v1/namespaces/csi/secrets/attach-app"), ("GET", "/api/v1/namespaces/data/secrets/lie"),
            ("PATCH", "/api/v1/namespaces/app/secrets/env"), ("DELETE", "/api/v1/namespaces/app/secrets/env"), ("POST", "/api/v1/namespaces/app/secrets"),
            ("GET", "/api/v1/namespaces/data/configmaps/from"), ("GET", "/api/v1/namespaces/app/configmaps/env"), ("GET", "/api/v1/namespaces/app/secrets/from"),
            ("GET", "/api/v1/namespaces/data/persistentvolumeclaims/disk"), ("PATCH", "/api/v1/namespaces/app/persistentvolumeclaims/disk"), ("GET", "/api/v1/persistentvolumes/pv-data"), ("GET", "/api/v1/persistentvolumes/pv-liar"), ("GET", "/api/v1/persistentvolumes"),
            ("PATCH", "/api/v1/persistentvolumes/pv-data"), ("PATCH", "/api/v1/persistentvolumes/pv-liar"), ("PATCH", "/api/v1/persistentvolumes/pv-app/status"), ("PUT", "/api/v1/persistentvolumes/pv-app"), ("DELETE", "/api/v1/persistentvolumes/pvc-gone"),
            ("POST", "/api/v1/namespaces/data/serviceaccounts/db/token"), ("POST", "/api/v1/namespaces/kube-system/serviceaccounts/etcd-n1/token"), ("GET", "/api/v1/namespaces/app/serviceaccounts"),
            ("GET", "/apis/storage.k8s.io/v1/volumeattachments/a2"), ("PUT", "/apis/storage.k8s.io/v1/csinodes/n2"), ("PATCH", "/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases/n2"),
            ("PATCH", "/apis/coordination.k8s.io/v1/namespaces/kube-system/leases/n1"),
            ("POST", "/apis/apps/v1/namespaces/app/deployments"), ("GET", "/apis/apps/v1/deployments"), ("POST", "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings"), ("GET", "/api/v1/namespaces"),
            ("PUT", "/apis/certificates.k8s.io/v1/certificatesigningrequests/x/approval"), ("POST", "/raft/v1/members"), ("DELETE", "/raft/v1/members/1"), ("GET", "/metrics"),
        ] {
            assert!(!may(method, path), "{method} {path} allowed");
        }
        // The name alone, or the group alone, is no node's.
        for not in [json!({"username": "system:node:n1", "groups": ["system:authenticated"]}), json!({"username": "jane", "groups": ["system:nodes"]}), json!({"username": "system:node:", "groups": ["system:nodes"]})] {
            assert_eq!(name(&not), None);
            assert!(crate::rbac::authorize(&g, &not, &crate::rbac::attrs("GET", "/api/v1/nodes", &|_| None)).is_err());
        }
        drop(g);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_node_says_of_itself_only_what_is_its_own() {
        for ok in ["kubernetes.io/hostname", "topology.kubernetes.io/zone", "node.kubernetes.io/instance-type", "kubelet.kubernetes.io/x", "a.node.kubernetes.io/x", "kib.io/group", "topology.ebs.csi.aws.com/zone", "plain", "notkubernetes.io/x"] {
            assert!(may_label(ok), "{ok}");
        }
        for no in ["node-role.kubernetes.io/control-plane", "node-role.kubernetes.io/control-plane-candidate", "node-restriction.kubernetes.io/secure", "x.node-restriction.kubernetes.io/y", "kubernetes.io/other", "foo.k8s.io/x"] {
            assert!(!may_label(no), "{no}");
        }
        let (st, dir) = cluster();
        let g = st.lock();
        let mut mine = json!({"metadata": {"name": "n1", "labels": {"kubernetes.io/hostname": "n1"}}, "spec": {"taints": [{"key": "gpu", "value": "yes", "effect": "NoSchedule"}]}});
        create(&g, "n1", "nodes", "", &mut mine).unwrap();
        assert_eq!(mine["metadata"]["annotations"][REGISTERED_TAINTS], "[\"gpu=yes:NoSchedule\"]");
        for more in [json!({"metadata": {"name": "n3"}}), json!({"metadata": {"labels": {"node-role.kubernetes.io/control-plane": ""}}}), json!({"metadata": {"ownerReferences": [{"uid": "x"}]}}),
            json!({"metadata": {"annotations": {"kib.io/raft-join": "{}"}}}), json!({"metadata": {"annotations": {REGISTERED_TAINTS: "[]"}}}),
            // Another node's pods, more than the pods' network, or two things at once.
            json!({"spec": {"podCIDR": "10.90.2.0/24"}}), json!({"spec": {"podCIDR": "10.90.2.128/25"}}), json!({"spec": {"podCIDR": "10.90.0.0/16"}}), json!({"spec": {"podCIDR": "0.0.0.0/0"}}), json!({"spec": {"podCIDR": "10.96.0.0/24"}}),
            json!({"spec": {"podCIDR": "10.90.0.0/15"}}), json!({"spec": {"podCIDR": "10.90.3.0/24", "podCIDRs": ["10.90.3.0/24", "0.0.0.0/0"]}}), json!({"spec": {"podCIDRs": ["10.90.2.0/24"]}}), json!({"spec": {"podCIDR": "x"}})] {
            let mut o = json!({"metadata": {"name": "n1"}});
            obj::merge(&mut o, &more, false);
            assert!(create(&g, "n1", "nodes", "", &mut o).is_err(), "made with {more}");
        }
        for ok in ["10.90.1.0/24", "10.90.3.0/24", "10.90.4.0/22"] {
            create(&g, "n1", "nodes", "", &mut json!({"metadata": {"name": "n1"}, "spec": {"podCIDR": ok, "podCIDRs": [ok]}})).unwrap_or_else(|e| panic!("{ok}: {e}"));
        }
        // Its own Node, as an administrator labelled and tainted it.
        let cur = json!({"metadata": {"name": "n1", "labels": {"node-role.kubernetes.io/worker": ""}, "annotations": {REGISTERED_TAINTS: "[\"gpu=yes:NoSchedule\"]"}}, "spec": {"taints": [{"key": "gpu", "value": "yes", "effect": "NoSchedule"}]}});
        let change = |patch: Value| {
            let mut new = cur.clone();
            obj::merge(&mut new, &patch, false);
            update("n1", "nodes", "", &cur, &new)
        };
        for ok in [json!({"metadata": {"labels": {"topology.kubernetes.io/zone": "a"}, "annotations": {"kib.io/serving-cert-sha256": "x"}}}), json!({"spec": {"unschedulable": true}})] {
            change(ok.clone()).unwrap_or_else(|e| panic!("{ok}: {e}"));
        }
        for no in [json!({"metadata": {"labels": {"node-role.kubernetes.io/worker": null}}}), json!({"metadata": {"labels": {"node-restriction.kubernetes.io/x": "1"}}}), json!({"spec": {"taints": null}}), json!({"spec": {"podCIDR": "10.90.2.0/24"}}),
            json!({"metadata": {"annotations": {REGISTERED_TAINTS: null}}}), json!({"metadata": {"ownerReferences": [{"uid": "x"}]}})] {
            assert!(change(no.clone()).is_err(), "{no}");
        }
        // It leaves the cluster by itself, unless it would leave a taint put on it behind.
        let taint = |t: Value| {
            let mut n = cur.clone();
            n["spec"]["taints"].as_array_mut().unwrap().push(t);
            n
        };
        delete("n1", "nodes", &cur).unwrap();
        delete("n1", "nodes", &taint(json!({"key": "node.kubernetes.io/unschedulable", "effect": "NoSchedule"}))).unwrap();
        assert!(delete("n1", "nodes", &taint(json!({"key": "quarantine", "effect": "NoExecute"}))).unwrap_err().contains("quarantine"));
        drop(g);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_node_writes_its_own_pods_only() {
        let (st, dir) = cluster();
        let g = st.lock();
        let (web, db) = (g.value("pods/app/web").unwrap(), g.value("pods/data/db").unwrap());
        let running = |p: &Value| { let mut p = p.clone(); p["status"] = json!({"phase": "Running"}); p };
        update("n1", "pods", "status", &web, &running(&web)).unwrap();
        assert!(update("n1", "pods", "status", &db, &running(&db)).is_err());
        let mut relabelled = web.clone();
        relabelled["metadata"]["labels"]["app"] = json!("db");
        assert!(update("n1", "pods", "status", &web, &relabelled).is_err(), "a pod made to answer for another service");
        assert!(delete("n1", "pods", &web).is_ok() && delete("n1", "pods", &db).is_err());
        // Pods it makes: mirrors, of its own, that name nothing.
        let mirror = json!({"metadata": {"name": "etcd-n1", "annotations": {"kubernetes.io/config.mirror": "h"}, "ownerReferences": [{"apiVersion": "v1", "kind": "Node", "name": "n1", "uid": "uid-n1", "controller": true}]},
            "spec": {"nodeName": "n1", "containers": [{"name": "c", "image": "i"}], "volumes": [{"name": "d", "hostPath": {"path": "/d"}}]}});
        create(&g, "n1", "pods", "kube-system", &mut mirror.clone()).unwrap();
        for more in [json!({"metadata": {"annotations": null}}), json!({"spec": {"nodeName": "n2"}}), json!({"metadata": {"ownerReferences": null}}), json!({"metadata": {"ownerReferences": [{"apiVersion": "v1", "kind": "Node", "name": "n1", "uid": "other"}]}}),
            json!({"spec": {"serviceAccountName": "admin"}}), json!({"spec": {"serviceAccount": "admin"}}), json!({"spec": {"imagePullSecrets": [{"name": "s"}]}}), json!({"spec": {"volumes": [{"name": "v", "secret": {"secretName": "s"}}]}}),
            json!({"spec": {"volumes": [{"name": "v", "configMap": {"name": "s"}}]}}), json!({"spec": {"volumes": [{"name": "v", "persistentVolumeClaim": {"claimName": "s"}}]}}),
            json!({"spec": {"volumes": [{"name": "v", "projected": {"sources": [{"serviceAccountToken": {"path": "t"}}]}}]}})] {
            let mut o = mirror.clone();
            obj::merge(&mut o, &more, false);
            assert!(create(&g, "n1", "pods", "kube-system", &mut o).is_err(), "made with {more}");
        }
        // Tokens: for its pod, as that pod's account, for what the pod asks.
        let bound = |pod: &str, uid: &str, audiences: Value| json!({"audiences": audiences, "boundObjectRef": {"kind": "Pod", "apiVersion": "v1", "name": pod, "uid": uid}});
        for audiences in [json!([]), json!([crate::sa::issuer()]), json!(["vault"]), json!(["storage"])] {
            token(&g, "n1", "app", "web", &bound("web", "uid-web", audiences.clone())).unwrap_or_else(|e| panic!("{audiences}: {e}"));
        }
        assert!(token(&g, "n1", "app", "web", &bound("web", "uid-web", json!(["elsewhere"]))).is_err());
        assert!(token(&g, "n1", "app", "web", &bound("web", "uid-old", json!([]))).is_err());
        assert!(token(&g, "n1", "app", "other", &bound("web", "uid-web", json!([]))).is_err());
        assert!(token(&g, "n1", "data", "db", &bound("db", "uid-db", json!([]))).is_err());
        assert!(token(&g, "n1", "app", "web", &json!({"audiences": []})).is_err());
        assert!(token(&g, "n1", "kube-system", "etcd-n1", &bound("etcd-n1", "uid-etcd-n1", json!([]))).is_err());
        // A claim's status: the size a volume was grown to, nothing else of it.
        let claim = json!({"metadata": {"name": "disk"}, "status": {"phase": "Bound", "capacity": {"storage": "1Gi"}}});
        let mut grown = claim.clone();
        grown["status"]["capacity"]["storage"] = json!("2Gi");
        update("n1", "persistentvolumeclaims", "status", &claim, &grown).unwrap();
        grown["status"]["phase"] = json!("Lost");
        assert!(update("n1", "persistentvolumeclaims", "status", &claim, &grown).is_err());
        // A volume: whether the node itself has its data, on one that says who has; nothing else.
        let volume = |on: Value, path: &str| json!({"metadata": {"name": "pvc-1", "annotations": {"a": "b", crate::voldata::DATA_ON: on}}, "spec": {"local": {"path": path}}});
        let cur = volume(json!("n0"), "/v");
        update("n1", "persistentvolumes", "", &cur, &volume(json!("n0,n1"), "/v")).unwrap();
        update("n0", "persistentvolumes", "", &cur, &volume(json!(""), "/v")).unwrap();
        for new in [volume(json!("n0,n2"), "/v"), volume(json!(""), "/v"), volume(json!("n1"), "/v"), volume(json!("n0,n1"), "/etc"), volume(Value::Null, "/v")] {
            assert!(update("n1", "persistentvolumes", "", &cur, &new).is_err(), "{new}");
        }
        assert!(update("n1", "persistentvolumes", "", &volume(Value::Null, "/v"), &volume(json!("n1"), "/v")).is_err());
        // Its Lease, its CSINode and its own certificate, no other's.
        assert!(create(&g, "n1", "leases", "kube-node-lease", &mut json!({"metadata": {"name": "n1"}})).is_ok());
        assert!(create(&g, "n1", "leases", "kube-node-lease", &mut json!({"metadata": {"name": "n2"}})).is_err());
        assert!(create(&g, "n1", "leases", "kube-system", &mut json!({"metadata": {"name": "n1"}})).is_err());
        assert!(create(&g, "n1", "csinodes", "", &mut json!({"metadata": {"name": "n2"}})).is_err());
        let csr = |cn: &str| json!({"metadata": {"name": "x"}, "spec": {"signerName": crate::join::SIGNER, "request": crate::pki::tests::request(cn, &["system:nodes"])}});
        assert!(create(&g, "n1", "certificatesigningrequests", "", &mut csr("system:node:n1")).is_ok());
        assert!(create(&g, "n1", "certificatesigningrequests", "", &mut csr("system:node:n2")).is_err());
        drop(g);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
