//! Static pods: a node's own pods, from manifest files (kubelet's staticPodPath, kubeadm's
//! /etc/kubernetes/manifests), run without the API: a control plane's etcd and API server are
//! some. As kubelet makes them: named `<name>-<node>`, on this node, a UID from the file and the
//! node; once the API answers, each gets a mirror pod there (`kubernetes.io/config.mirror`,
//! owned by the Node) that shows it, gets its status, and is not run from the API.

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::Path;

pub const SOURCE: &str = "kubernetes.io/config.source";
pub const HASH: &str = "kubernetes.io/config.hash";
pub const MIRROR: &str = "kubernetes.io/config.mirror";

/// The pods of the manifests in `dir` (`.yaml`, `.yml`, `.json`, and kib's `.toml` and
/// `.toon`; dotfiles left out, as kubelet leaves them), made the node's own; a file that is not
/// one Pod is skipped, with a warning.
pub fn read(dir: &Path, node: &str) -> Vec<Value> {
    let mut files: Vec<_> = std::fs::read_dir(dir).into_iter().flatten().flatten().map(|e| e.path())
        .filter(|p| p.file_name().and_then(|n| n.to_str()).is_some_and(|n| !n.starts_with('.')))
        .filter(|p| crate::formats::Format::of_path(p).is_some())
        .collect();
    files.sort();
    let mut out: Vec<Value> = Vec::new();
    for f in files {
        let Ok(text) = std::fs::read_to_string(&f) else { continue };
        let parsed = crate::formats::parse(&text, crate::formats::Format::of_path(&f).unwrap_or(crate::formats::Format::Yaml));
        match parsed {
            Ok(v) if v["kind"] == "Pod" && v["metadata"]["name"].is_string() => {
                let pod = own(v, &text, node);
                // Two files for one pod: the first, as kubelet keeps one.
                if out.iter().any(|p| p["metadata"]["name"] == pod["metadata"]["name"] && p["metadata"]["namespace"] == pod["metadata"]["namespace"]) {
                    warn!("static pods: {}: a pod of that name comes from another file; left out", f.display());
                    continue;
                }
                out.push(pod);
            }
            Ok(_) => warn!("static pods: {}: not a Pod; left out", f.display()),
            Err(e) => warn!("static pods: {}: {e}", f.display()),
        }
    }
    out
}

/// A manifest's pod made the node's: its name, namespace, node, UID and annotations.
fn own(mut pod: Value, text: &str, node: &str) -> Value {
    let name = format!("{}-{node}", pod["metadata"]["name"].as_str().unwrap_or(""));
    // A manifest's kib.io/ annotations (requests to the node: kib.io/signal...) are left out of
    // its UID, so that changing one is not another pod. A manifest without any keeps the UID of
    // its text, as before.
    let asks = |p: &Value| p["metadata"]["annotations"].as_object().is_some_and(|a| a.keys().any(|k| k.starts_with("kib.io/")));
    let basis = if asks(&pod) {
        let mut p = pod.clone();
        if let Some(a) = p["metadata"]["annotations"].as_object_mut() {
            a.retain(|k, _| !k.starts_with("kib.io/"));
        }
        format!("kib.io/\n{p}")
    } else {
        text.to_string()
    };
    let uid = crate::util::hex(&Sha256::digest(format!("{node}\n{basis}").as_bytes()))[..32].to_string();
    pod["metadata"]["name"] = json!(name);
    if pod["metadata"]["namespace"].as_str().is_none_or(|n| n.is_empty()) {
        pod["metadata"]["namespace"] = json!("default");
    }
    pod["metadata"]["uid"] = json!(uid);
    if !pod["metadata"]["annotations"].is_object() {
        pod["metadata"]["annotations"] = json!({});
    }
    pod["metadata"]["annotations"][SOURCE] = json!("file");
    pod["metadata"]["annotations"][HASH] = json!(uid);
    pod["spec"]["nodeName"] = json!(node);
    pod["status"] = json!({"phase": "Pending"});
    pod
}

/// The mirror pod of a static pod, as kubelet posts it: the same pod, without its UID and status,
/// marked a mirror (by the static pod's hash) and owned by the Node.
pub fn mirror(pod: &Value, node: &str, node_uid: &str) -> Value {
    let mut m = pod.clone();
    if let Some(meta) = m["metadata"].as_object_mut() {
        meta.remove("uid");
        meta.remove("resourceVersion");
        meta.remove("creationTimestamp");
    }
    m.as_object_mut().map(|o| o.remove("status"));
    let hash = pod["metadata"]["uid"].clone();
    m["metadata"]["annotations"][MIRROR] = hash;
    m["metadata"]["ownerReferences"] = json!([{"apiVersion": "v1", "kind": "Node", "name": node, "uid": node_uid, "controller": true}]);
    m
}

/// Whether a pod of the API is a mirror pod (run here from its file, not from the API).
pub fn is_mirror(pod: &Value) -> bool {
    pod["metadata"]["annotations"][MIRROR].is_string()
}

/// The key of a pod, as the runtime keeps it.
pub fn key(pod: &Value) -> String {
    format!("pods/{}/{}", pod["metadata"]["namespace"].as_str().unwrap_or(""), pod["metadata"]["name"].as_str().unwrap_or(""))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifests_become_the_nodes_pods() {
        let d = std::env::temp_dir().join(format!("kib-static-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join("etcd.yaml"), "apiVersion: v1\nkind: Pod\nmetadata:\n  name: etcd\n  namespace: kube-system\nspec:\n  hostNetwork: true\n  containers:\n  - name: etcd\n    image: registry.k8s.io/etcd:3.6.5-0\n").unwrap();
        std::fs::write(d.join("web.json"), r#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"web"},"spec":{"containers":[{"name":"c","image":"nginx"}]}}"#).unwrap();
        std::fs::write(d.join(".hidden.yaml"), "kind: Pod\nmetadata: {name: x}\n").unwrap();
        std::fs::write(d.join("svc.yaml"), "apiVersion: v1\nkind: Service\nmetadata: {name: s}\n").unwrap();
        std::fs::write(d.join("notes.txt"), "kind: Pod").unwrap();
        std::fs::write(d.join("x.toml"), "apiVersion = \"v1\"\nkind = \"Pod\"\n[metadata]\nname = \"tp\"\n[[spec.containers]]\nname = \"c\"\nimage = \"nginx\"\n").unwrap();
        std::fs::write(d.join("y.toon"), "apiVersion: v1\nkind: Pod\nmetadata:\n  name: np\nspec:\n  containers[1]{name,image}:\n    c,nginx\n").unwrap();
        let pods = read(&d, "cp1");
        assert_eq!(pods.iter().map(key).collect::<Vec<_>>(), vec!["pods/kube-system/etcd-cp1", "pods/default/web-cp1", "pods/default/tp-cp1", "pods/default/np-cp1"]);
        assert_eq!(pods[3]["spec"]["containers"], json!([{"name": "c", "image": "nginx"}]));
        let etcd = &pods[0];
        assert_eq!(etcd["spec"]["nodeName"], "cp1");
        assert_eq!(etcd["metadata"]["annotations"][SOURCE], "file");
        assert_eq!(etcd["metadata"]["annotations"][HASH], etcd["metadata"]["uid"]);
        // The same file on another node, or changed: another UID; the same, the same one.
        assert_ne!(read(&d, "cp2")[0]["metadata"]["uid"], etcd["metadata"]["uid"]);
        assert_eq!(read(&d, "cp1")[0]["metadata"]["uid"], etcd["metadata"]["uid"]);
        let m = mirror(etcd, "cp1", "node-uid");
        assert!(is_mirror(&m) && !is_mirror(etcd));
        assert_eq!(m["metadata"]["annotations"][MIRROR], etcd["metadata"]["uid"]);
        assert!(m["metadata"]["uid"].is_null() && m["status"].is_null());
        assert_eq!(m["metadata"]["ownerReferences"][0]["kind"], "Node");
        // kib.io/ annotations changed: the same pod (UID), its annotations new.
        let with = |v: &str| format!("kind: Pod\nmetadata:\n  name: w\n  annotations:\n    kib.io/signal: {v}\n    a: b\nspec:\n  containers:\n  - name: c\n    image: busybox\n");
        std::fs::write(d.join("web.json"), "{}").unwrap();
        std::fs::write(d.join("w.yaml"), with("HUP@1")).unwrap();
        let one = read(&d, "cp1").into_iter().find(|p| key(p) == "pods/default/w-cp1").unwrap();
        std::fs::write(d.join("w.yaml"), with("HUP@2")).unwrap();
        let two = read(&d, "cp1").into_iter().find(|p| key(p) == "pods/default/w-cp1").unwrap();
        assert_eq!(one["metadata"]["uid"], two["metadata"]["uid"]);
        assert_eq!(two["metadata"]["annotations"]["kib.io/signal"], "HUP@2");
        std::fs::write(d.join("w.yaml"), with("HUP@2").replace("a: b", "a: c")).unwrap();
        let three = read(&d, "cp1").into_iter().find(|p| key(p) == "pods/default/w-cp1").unwrap();
        assert_ne!(three["metadata"]["uid"], two["metadata"]["uid"]);
        std::fs::remove_dir_all(&d).unwrap();
    }
}
