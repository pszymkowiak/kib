//! ResourceQuotas: what a namespace uses, counted from the store, and the admission check
//! that refuses what would go past a quota (kube-apiserver's ResourceQuota admission).
use crate::obj::{self, s, Res};
use crate::store::Inner;
use serde_json::{json, Map, Value};

/// Whether a pod counts for a quota with these scopes.
fn in_scope(quota: &Value, pod: &Value) -> bool {
    let terminating = pod["spec"]["activeDeadlineSeconds"].is_i64();
    let best_effort = obj::requests(&pod["spec"]) == (0, 0) && pod["spec"]["containers"].as_array().into_iter().flatten().all(|c| c["resources"]["limits"].is_null());
    let scopes: Vec<&str> = quota["spec"]["scopes"].as_array().into_iter().flatten().map(s).collect();
    let ok = scopes.iter().all(|sc| match *sc {
        "Terminating" => terminating,
        "NotTerminating" => !terminating,
        "BestEffort" => best_effort,
        "NotBestEffort" => !best_effort,
        _ => true,
    });
    let selector = quota["spec"]["scopeSelector"]["matchExpressions"].as_array().into_iter().flatten().all(|e| {
        let vals: Vec<&str> = e["values"].as_array().into_iter().flatten().map(s).collect();
        let got = match s(&e["scopeName"]) {
            "PriorityClass" => s(&pod["spec"]["priorityClassName"]),
            "Terminating" => return terminating,
            "NotTerminating" => return !terminating,
            "BestEffort" => return best_effort,
            "NotBestEffort" => return !best_effort,
            _ => return true,
        };
        match s(&e["operator"]) {
            "In" => vals.contains(&got),
            "NotIn" => !vals.contains(&got),
            "Exists" => !got.is_empty(),
            "DoesNotExist" => got.is_empty(),
            _ => true,
        }
    });
    ok && selector
}

fn pod_active(p: &Value) -> bool {
    !matches!(s(&p["status"]["phase"]), "Succeeded" | "Failed") && p["metadata"]["deletionTimestamp"].is_null()
}

/// The amount of `name` one object uses: 1 for a count, its requests or limits for a pod.
fn uses(name: &str, res: &Res, o: &Value, quota: &Value) -> f64 {
    let count_name = if res.group.is_empty() { res.name.to_string() } else { format!("{}.{}", res.name, res.group) };
    let counted = |r: &str| r == res.name && res.group.is_empty();
    if res.store() == "pods" && (!pod_active(o) || !in_scope(quota, o)) {
        return 0.0;
    }
    match name {
        n if n == format!("count/{count_name}") => 1.0,
        "pods" | "services" | "configmaps" | "secrets" | "persistentvolumeclaims" | "replicationcontrollers" | "resourcequotas" if counted(name) => 1.0,
        "services.nodeports" if res.store() == "services" && matches!(s(&o["spec"]["type"]), "NodePort" | "LoadBalancer") => {
            o["spec"]["ports"].as_array().map_or(0, Vec::len) as f64
        }
        "services.loadbalancers" if res.store() == "services" && o["spec"]["type"] == "LoadBalancer" => 1.0,
        "requests.storage" if res.store() == "persistentvolumeclaims" => obj::quantity(&o["spec"]["resources"]["requests"]["storage"]).unwrap_or(0.0),
        _ if res.store() == "pods" => {
            let (what, kind) = match name.split_once('.') {
                Some(("requests", w)) => (w, "requests"),
                Some(("limits", w)) => (w, "limits"),
                _ if matches!(name, "cpu" | "memory" | "ephemeral-storage") => (name, "requests"),
                _ => return 0.0,
            };
            o["spec"]["containers"].as_array().into_iter().flatten().map(|c| {
                obj::quantity(&c["resources"][kind][what]).or_else(|| if kind == "requests" { obj::quantity(&c["resources"]["limits"][what]) } else { None }).unwrap_or(0.0)
            }).sum()
        }
        _ => 0.0,
    }
}

/// Which kinds a quota's resource name counts.
fn kinds_of(name: &str) -> Vec<&'static Res> {
    obj::RES.iter().filter(|r| {
        let cn = if r.group.is_empty() { r.name.to_string() } else { format!("{}.{}", r.name, r.group) };
        name == format!("count/{cn}") || (r.group.is_empty() && name == r.name)
            || (r.store() == "services" && name.starts_with("services."))
            || (r.store() == "persistentvolumeclaims" && name == "requests.storage")
            || (r.store() == "pods" && (name.starts_with("requests.") || name.starts_with("limits.") || matches!(name, "cpu" | "memory" | "ephemeral-storage")))
    }).collect()
}

/// A quantity as the API writes it: a count, millicores, or bytes.
fn format_q(name: &str, v: f64) -> Value {
    if name.ends_with("cpu") || name == "cpu" {
        let m = (v * 1000.0).round() as i64;
        return json!(if m % 1000 == 0 { (m / 1000).to_string() } else { format!("{m}m") });
    }
    json!((v.round() as i64).to_string())
}

/// What the namespace uses of every resource the quota names.
pub fn used(g: &Inner, ns: &str, quota: &Value) -> Map<String, Value> {
    let mut out = Map::new();
    for name in quota["spec"]["hard"].as_object().into_iter().flatten().map(|(k, _)| k) {
        let mut total = 0.0;
        for r in kinds_of(name) {
            for (_, o) in g.list(&format!("{}/{ns}/", r.store())) {
                total += uses(name, r, &o.value(), quota);
            }
        }
        out.insert(name.clone(), format_q(name, total));
    }
    out
}

/// Whether `o`, about to be made in `ns`, keeps within every quota there: the API's 403 if not.
pub fn admit(g: &Inner, res: &Res, ns: &str, o: &Value) -> Result<(), String> {
    for (_, q) in g.list(&format!("resourcequotas/{ns}/")) {
        let quota = q.value();
        let name = s(&quota["metadata"]["name"]);
        let now = used(g, ns, &quota);
        let mut over = Vec::new();
        for (r, hard) in quota["spec"]["hard"].as_object().into_iter().flatten() {
            let add = uses(r, res, o, &quota);
            if add == 0.0 {
                continue;
            }
            let have = obj::quantity(&now[r]).unwrap_or(0.0);
            let limit = obj::quantity(hard).unwrap_or(0.0);
            if have + add > limit + 1e-9 {
                over.push((r.clone(), add, have, s(hard).to_string()));
            }
        }
        if !over.is_empty() {
            let list = |f: &dyn Fn(&(String, f64, f64, String)) -> String| over.iter().map(f).collect::<Vec<_>>().join(",");
            return Err(format!("exceeded quota: {name}, requested: {}, used: {}, limited: {}",
                list(&|(r, a, _, _)| format!("{r}={}", s(&format_q(r, *a)))), list(&|(r, _, h, _)| format!("{r}={}", s(&format_q(r, *h)))),
                list(&|(r, _, _, l)| format!("{r}={l}"))));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantities_as_written() {
        assert_eq!(format_q("requests.cpu", 0.5), json!("500m"));
        assert_eq!(format_q("cpu", 2.0), json!("2"));
        assert_eq!(format_q("pods", 3.0), json!("3"));
        let q = json!({"spec": {"hard": {"pods": "2"}, "scopes": ["BestEffort"]}});
        let pod = json!({"spec": {"containers": [{"name": "c", "resources": {}}]}, "status": {"phase": "Running"}});
        assert_eq!(uses("pods", obj::res("pods"), &pod, &q), 1.0);
        let burstable = json!({"spec": {"containers": [{"name": "c", "resources": {"requests": {"cpu": "100m"}}}]}, "status": {"phase": "Running"}});
        assert_eq!(uses("pods", obj::res("pods"), &burstable, &q), 0.0);
    }
}
