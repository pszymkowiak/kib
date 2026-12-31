//! The pods as a node's network policies need them (`GET /api/v1/pods?kibView=network`, listed or
//! watched): where each is on the pods' network, its labels and the names of its ports. Nothing of
//! what it runs, which a node has no right to know of another's, and an event only when one of
//! those changes: a pod's status is written many times in its life, its address once. And the
//! namespaces, whose names and labels the policies go by.
use crate::store::{Kind, Obj};
use serde::Deserialize;
use serde_json::{json, Value};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

pub const PARAMETER: &str = "kibView";
pub const NETWORK: &str = "network";

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct Pod<'a> {
    #[serde(borrow)]
    metadata: Meta<'a>,
    #[serde(borrow)]
    spec: Spec<'a>,
    #[serde(borrow)]
    status: Status<'a>,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct Meta<'a> {
    #[serde(borrow)]
    name: Cow<'a, str>,
    #[serde(borrow)]
    namespace: Cow<'a, str>,
    #[serde(borrow)]
    resource_version: Cow<'a, str>,
    #[serde(borrow)]
    labels: Option<BTreeMap<Cow<'a, str>, Value>>,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct Spec<'a> {
    host_network: Option<bool>,
    #[serde(borrow)]
    node_name: Option<Cow<'a, str>>,
    containers: Vec<Container>,
    init_containers: Option<Vec<Container>>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct Container {
    ports: Option<Vec<Value>>,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct Status<'a> {
    #[serde(borrow)]
    phase: Option<Cow<'a, str>>,
    #[serde(borrow, rename = "podIP")]
    pod_ip: Option<Cow<'a, str>>,
}

/// The view of a pod; none while it has no address on the pods' network, and once it is over
/// (another has its address then). Of a namespace, always.
pub fn of(raw: &str, pods: bool) -> Option<String> {
    let p: Pod = serde_json::from_str(raw).ok()?;
    if !pods {
        return Some(json!({"metadata": {"name": p.metadata.name, "resourceVersion": p.metadata.resource_version, "labels": p.metadata.labels.unwrap_or_default()}}).to_string());
    }
    let ip = p.status.pod_ip.filter(|ip| !ip.is_empty())?;
    if p.spec.host_network == Some(true) || matches!(p.status.phase.as_deref(), Some("Succeeded" | "Failed")) {
        return None;
    }
    let ports: Vec<Value> = p.spec.init_containers.unwrap_or_default().into_iter().chain(p.spec.containers).flat_map(|c| c.ports.unwrap_or_default())
        .filter(|p| p["name"].is_string()).map(|p| json!({"name": p["name"], "containerPort": p["containerPort"], "protocol": p["protocol"]})).collect();
    let mut o = json!({"metadata": {"name": p.metadata.name, "namespace": p.metadata.namespace, "resourceVersion": p.metadata.resource_version},
        "spec": {"nodeName": p.spec.node_name}, "status": {"podIP": ip}});
    if let Some(l) = p.metadata.labels.filter(|l| !l.is_empty()) {
        o["metadata"]["labels"] = json!(l);
    }
    if !ports.is_empty() {
        o["spec"]["containers"] = json!([{"ports": ports}]);
    }
    Some(o.to_string())
}

/// Every place a pod's text has a phase or an address: read without parsing it. Those of a
/// container's environment or of a label may be among them: two alike have the same, whatever
/// they are.
fn marks(raw: &str) -> impl Iterator<Item = &str> {
    ["\"phase\":\"", "\"podIP\":\""].into_iter().flat_map(move |k| raw.match_indices(k).filter_map(move |(i, _)| raw[i + k.len()..].split('"').next()))
}

/// What a watch of the view is told of a change, if anything.
pub fn event(kind: Kind, o: &Obj, prev: Option<&Obj>, rv: u64, pods: bool) -> Option<(&'static str, Arc<str>)> {
    if let (Kind::Modified, Some(p)) = (kind, prev) {
        if o.same_labels(p) && (!pods || marks(&o.raw).eq(marks(&p.raw))) {
            return None;
        }
    }
    // One change is told to every node that watches, at about the same time: made once.
    type Told = Option<(&'static str, Arc<str>)>;
    static LAST: Mutex<Vec<((u64, usize), Told)>> = Mutex::new(Vec::new());
    let id = (rv, o.raw.as_ptr() as usize);
    let last = || LAST.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((_, told)) = last().iter().find(|(v, _)| *v == id) {
        return told.clone();
    }
    let was = || prev.is_some_and(|p| of(&p.raw, pods).is_some());
    let told: Told = match (kind, if kind == Kind::Deleted { None } else { of(&o.raw, pods) }) {
        (Kind::Added, now) => now.map(|t| ("ADDED", t.into())),
        (_, Some(t)) => Some((if was() { "MODIFIED" } else { "ADDED" }, t.into())),
        // Deleted, over, or without its address: gone from here if it was here.
        (_, None) if kind == Kind::Deleted && of(&o.raw, pods).is_some() || was() => serde_json::from_str::<Pod>(&o.raw).ok()
            .map(|p| ("DELETED", json!({"metadata": {"name": p.metadata.name, "namespace": p.metadata.namespace, "resourceVersion": rv.to_string()}}).to_string().into())),
        _ => None,
    };
    let mut l = last();
    if l.len() >= 64 {
        l.remove(0);
    }
    l.push((id, told.clone()));
    told
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pod(ip: &str, phase: &str, labels: Value) -> Obj {
        let o = json!({"kind": "Pod", "metadata": {"name": "a", "namespace": "x", "resourceVersion": "7", "labels": labels, "annotations": {"note": "\"phase\":\"Failed\""}},
            "spec": {"nodeName": "n1", "containers": [{"name": "c", "image": "i", "env": [{"name": "SECRET", "value": "s3cret"}], "ports": [{"name": "web", "containerPort": 80, "protocol": "TCP"}, {"containerPort": 81}]}]},
            "status": {"phase": phase, "podIP": ip, "podIPs": [{"ip": ip}]}});
        Obj::new(o.to_string().into(), None)
    }

    #[test]
    fn a_pod_is_seen_by_its_address_labels_and_ports_only() {
        let seen: Value = serde_json::from_str(&of(&pod("10.90.1.2", "Running", json!({"app": "web"})).raw, true).unwrap()).unwrap();
        assert_eq!(seen, json!({"metadata": {"name": "a", "namespace": "x", "resourceVersion": "7", "labels": {"app": "web"}},
            "spec": {"nodeName": "n1", "containers": [{"ports": [{"name": "web", "containerPort": 80, "protocol": "TCP"}]}]}, "status": {"podIP": "10.90.1.2"}}));
        assert!(of(&pod("", "Pending", json!({})).raw, true).is_none() && of(&pod("10.90.1.2", "Succeeded", json!({})).raw, true).is_none());
        assert!(of(r#"{"metadata":{"name":"a"},"spec":{"hostNetwork":true,"containers":[]},"status":{"podIP":"192.0.2.1"}}"#, true).is_none());
        assert!(of(r#"{"metadata":{"name":"a","labels":null},"spec":{"containers":[{"ports":null}],"initContainers":null},"status":{"podIP":"10.90.1.2","phase":null}}"#, true).is_some());
        let ns = of(r#"{"kind":"Namespace","metadata":{"name":"a","resourceVersion":"3","labels":{"x":"y"},"annotations":{"owner":"someone"}},"spec":{"finalizers":["kubernetes"]}}"#, false).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&ns).unwrap(), json!({"metadata": {"name": "a", "resourceVersion": "3", "labels": {"x": "y"}}}));
    }

    #[test]
    fn a_change_is_told_when_it_is_one_of_the_view() {
        let mut rv = 1_000_000;
        let mut tell = |kind, o: &Obj, prev: Option<&Obj>| {
            rv += 1;
            let told = event(kind, o, prev, rv, true);
            assert_eq!(event(kind, o, prev, rv, true), told, "the same for the next watch");
            told.map(|(k, _)| k)
        };
        let (none, up, other) = (pod("", "Pending", json!({"a": "1"})), pod("10.90.1.2", "Running", json!({"a": "1"})), pod("10.90.1.2", "Running", json!({"a": "2"})));
        let over = pod("10.90.1.2", "Succeeded", json!({"a": "1"}));
        assert_eq!([tell(Kind::Added, &none, None), tell(Kind::Added, &up, None)], [None, Some("ADDED")]);
        assert_eq!([tell(Kind::Modified, &up, Some(&none)), tell(Kind::Modified, &up, Some(&up)), tell(Kind::Modified, &other, Some(&up))], [Some("ADDED"), None, Some("MODIFIED")]);
        // Over: its address is another's from then on; its deletion later says nothing more.
        assert_eq!([tell(Kind::Modified, &over, Some(&up)), tell(Kind::Deleted, &over, Some(&over))], [Some("DELETED"), None]);
        assert_eq!([tell(Kind::Deleted, &up, Some(&up)), tell(Kind::Deleted, &none, Some(&none))], [Some("DELETED"), None]);
    }
}
