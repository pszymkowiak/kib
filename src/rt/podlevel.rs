//! A pod's own resources (`spec.resources`, KEP-2837): what its containers may use together,
//! beside what each may. The containers of such a pod are in a cgroup of the pod's, which has its
//! limits, as under kubelet every pod's are; any other pod's containers have no cgroup around
//! them, each being held to its own limits.
use super::*;

/// Whether the pod is given a cgroup: it has resources of its own, and the node is of cgroup v2
/// (under v1 each container is held to the pod's limits, and the pod as a whole is not).
fn wanted(pod: &Value) -> bool {
    obj::has_pod_level(&pod["spec"]) && CGROUP_V2.get_or_init(|| Path::new("/sys/fs/cgroup/cgroup.controllers").exists()).to_owned()
}

/// A container's resources as its cgroup has them: a limit it does not have is its pod's, and its
/// cpu request is then that limit when it says none (kubelet's getCPULimit, getMemoryLimit).
pub(super) fn container(pod: &Value, resources: &Value) -> Value {
    let mut r = resources.clone();
    if !obj::has_pod_level(&pod["spec"]) {
        return r;
    }
    if !r.is_object() {
        r = json!({});
    }
    for k in ["cpu", "memory"] {
        let own = &pod["spec"]["resources"]["limits"][k];
        if obj::quantity(own).is_some_and(|q| q > 0.0) && obj::quantity(&r["limits"][k]).is_none_or(|q| q == 0.0) {
            r["limits"][k] = own.clone();
        }
    }
    if r["requests"]["cpu"].is_null() && !r["limits"]["cpu"].is_null() {
        r["requests"]["cpu"] = r["limits"]["cpu"].clone();
    }
    r
}

/// A limit of the pod as a whole: its own, else its containers' together when each has one
/// (kubelet's ResourceConfigForPod): one without a limit leaves the pod without.
fn limit(spec: &Value, what: &str) -> Option<f64> {
    let set = |r: &Value| obj::quantity(&r["limits"][what]).is_some_and(|q| q > 0.0);
    let all = || ["initContainers", "containers"].iter().flat_map(|l| spec[l].as_array().into_iter().flatten()).all(|c| set(&c["resources"]));
    (set(&spec["resources"]) || all()).then(|| obj::pod_asks(spec, "limits", what)).flatten()
}

/// The files of the pod's cgroup and what they are set to. `log2` for the way a cpu request
/// becomes a weight: the runtime's own, for the pod to weigh against other pods' containers.
fn files(pod: &Value, log2: bool) -> Vec<(&'static str, String)> {
    let spec = &pod["spec"];
    let max = |v: Option<i64>| v.map_or_else(|| "max".to_string(), |v| v.to_string());
    // As a container's (cgroup_resources), from the same amounts.
    let r = cgroup_resources(&json!({"requests": {"cpu": obj::pod_asks(spec, "requests", "cpu")},
        "limits": {"cpu": limit(spec, "cpu"), "memory": limit(spec, "memory")}}), false);
    let mut out = vec![
        ("memory.max", max(r["memory"]["limit"].as_i64())),
        ("cpu.max", format!("{} 100000", max(r["cpu"]["quota"].as_i64()))),
        ("cpu.weight", weight(r["cpu"]["shares"].as_u64().unwrap_or(2), log2).to_string()),
    ];
    // What a container is owed (memory.min) holds only as far as the cgroup around it is owed it.
    out.push(("memory.min", if asks::memory_qos_of(pod) { (obj::pod_asks(spec, "requests", "memory").unwrap_or(0.0) as u64).to_string() } else { "0".into() }));
    if let Some(us) = asks::burst_of(pod, limit(spec, "cpu")) {
        out.push(("cpu.max.burst", us.to_string()));
    }
    out
}

/// The weight (cgroup v2, 1 to 10000) of cpu shares (2 to 262144): in a straight line, and since
/// crun 1.23 and runc 1.3.2 on a curve on which 1024 shares are a weight of 100.
fn weight(shares: u64, log2: bool) -> u64 {
    let shares = shares.clamp(2, 262_144);
    if !log2 {
        return 1 + (shares - 2) * 9999 / 262_142;
    }
    let l = (shares as f64).log2();
    (10f64.powf((l * l + 125.0 * l) / 612.0 - 7.0 / 34.0).ceil() as u64).clamp(1, 10_000)
}

/// Whether a runtime (`crun://1.21`) has the curve.
fn on_a_curve(runtime: &str) -> bool {
    let (name, version) = runtime.split_once("://").unwrap_or(("crun", ""));
    let mut n = version.split(|c: char| !c.is_ascii_digit()).filter_map(|p| p.parse::<u32>().ok());
    let v = (n.next().unwrap_or(0), n.next().unwrap_or(0), n.next().unwrap_or(0));
    if name == "runc" { v >= (1, 3, 2) } else { v >= (1, 23, 0) }
}

/// The cgroup of a container under the root: in its pod's, or beside those of other pods'.
pub(super) fn path_of(root: &Path, uid: &str, id: &str) -> PathBuf {
    let inside = root.join(format!("kib-{uid}")).join(id);
    if inside.exists() { inside } else { root.join(id) }
}

/// Makes the pod's cgroup, with its limits, for its containers to be started in: its path from the
/// root (none for a pod that needs none); `runtime` says the runtime and its version. One that cannot be made is an error, and nothing is
/// started: a limit that was asked for is not to be passed in silence.
pub(super) fn make(root: &Path, pod: &Value, uid: &str, runtime: impl FnOnce() -> String) -> Result<Option<String>, String> {
    if !wanted(pod) {
        return Ok(None);
    }
    let name = format!("kib-{uid}");
    let dir = root.join(&name);
    // The controllers it needs, had by the cgroups under the root: the runtime does it too, for
    // the containers, but later.
    let on = fs::read_to_string(root.join("cgroup.subtree_control")).unwrap_or_default();
    for c in ["cpu", "memory"].iter().filter(|c| !on.split_whitespace().any(|o| o == **c)) {
        fs::write(root.join("cgroup.subtree_control"), format!("+{c}")).map_err(|e| format!("pod cgroup: controller {c}: {e}"))?;
    }
    match fs::create_dir(&dir) {
        Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => return Err(format!("pod cgroup {}: {e}", dir.display())),
        _ => {}
    }
    for (f, v) in files(pod, on_a_curve(&runtime())) {
        match fs::write(dir.join(f), &v) {
            // Not in every kernel (5.14), and no limit.
            Err(e) if f == "cpu.max.burst" => debug!("pod cgroup {name}: {f}: {e}"),
            Err(e) => return Err(format!("pod cgroup {name}: {f}={v}: {e}")),
            Ok(()) => {}
        }
    }
    Ok(Some(format!("/{name}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pod(resources: Value, containers: Value) -> Value {
        json!({"metadata": {"name": "p", "uid": "u"}, "spec": {"resources": resources, "containers": containers}})
    }

    #[test]
    fn a_container_without_a_limit_has_its_pod_s() {
        let p = pod(json!({"limits": {"cpu": "1", "memory": "200Mi"}}), json!([]));
        assert_eq!(container(&p, &Value::Null), json!({"limits": {"cpu": "1", "memory": "200Mi"}, "requests": {"cpu": "1"}}));
        assert_eq!(container(&p, &json!({"limits": {"memory": "50Mi"}, "requests": {"cpu": "100m"}})),
            json!({"limits": {"cpu": "1", "memory": "50Mi"}, "requests": {"cpu": "100m"}}));
        // Any other pod's is as it says.
        let own = json!({"requests": {"memory": "1Mi"}});
        assert_eq!(container(&pod(Value::Null, json!([])), &own), own);
    }

    #[test]
    fn a_pod_s_cgroup_has_its_limits() {
        let of = |r: Value, c: Value| files(&pod(r, c), false).into_iter().collect::<BTreeMap<_, _>>();
        let f = of(json!({"limits": {"cpu": "500m", "memory": "100Mi"}, "requests": {"cpu": "250m"}}), json!([{"name": "a"}, {"name": "b"}]));
        assert_eq!((f["memory.max"].as_str(), f["cpu.max"].as_str(), f["cpu.weight"].as_str()), ("104857600", "50000 100000", "10"));
        // A limit the pod has not is its containers' when each has one, else none.
        let f = of(json!({"requests": {"cpu": "1"}}), json!([{"name": "a", "resources": {"limits": {"memory": "10Mi"}}}, {"name": "b", "resources": {"limits": {"memory": "20Mi", "cpu": "1"}}}]));
        assert_eq!((f["memory.max"].as_str(), f["cpu.max"].as_str()), ("31457280", "max 100000"));
        // The overhead of its RuntimeClass comes on top.
        let mut p = pod(json!({"limits": {"memory": "100Mi"}}), json!([{"name": "a"}]));
        p["spec"]["overhead"] = json!({"memory": "28Mi"});
        assert_eq!(files(&p, false)[0], ("memory.max", "134217728".to_string()));
    }

    #[test]
    fn weights_are_the_runtime_s() {
        assert_eq!([2, 102, 1024, 262_144].map(|s| weight(s, false)), [1, 4, 39, 10_000]);
        assert_eq!([2, 102, 1024, 262_144].map(|s| weight(s, true)), [1, 17, 100, 10_000]);
        assert_eq!(["crun://1.21", "crun://1.23.1", "crun://1.32", "runc://1.3.0", "runc://1.4.0", ""].map(on_a_curve), [false, true, true, false, true, false]);
    }

    #[test]
    fn a_container_s_cgroup_is_found_in_its_pod_s() {
        let root = std::env::temp_dir().join(format!("kib-podcg-{}", util::hex(&util::random(6))));
        fs::create_dir_all(root.join("kib-u/kib-u-a")).unwrap();
        fs::create_dir_all(root.join("kib-u-b")).unwrap();
        assert_eq!(path_of(&root, "u", "kib-u-a"), root.join("kib-u/kib-u-a"));
        assert_eq!(path_of(&root, "u", "kib-u-b"), root.join("kib-u-b"));
        let _ = fs::remove_dir_all(&root);
    }
}
