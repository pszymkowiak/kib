//! The HorizontalPodAutoscaler controller (kube-controller-manager's), on a thread of its own:
//! its metrics come from the extension API servers behind the aggregation layer (metrics.k8s.io,
//! custom.metrics.k8s.io, external.metrics.k8s.io), which may take seconds to answer, and the
//! controllers' loop must not wait on them. Every 15 seconds, as upstream's sync period, each
//! HPA's metrics give a replica count for its target, kept within the HPA's bounds and its
//! behavior (stabilization windows, scaling policies), and written to the target's spec.replicas.
//!
//! Scale to zero (HPAScaleToZero, beta and on by default in 1.37): minReplicas 0 is accepted
//! when the HPA has an Object or External metric, the only ones that still have a value with
//! no pod running; from zero, their value alone says how many pods to start.
use crate::obj::{self, s, Req};
use crate::store::Store;
use crate::util;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

/// How far from 1 a usage ratio may be with nothing done (upstream's default tolerance).
const TOLERANCE: f64 = 0.1;
/// Who the controller asks the metrics servers as: the identity of upstream's HPA controller,
/// which metrics adapters (KEDA, prometheus-adapter) bind their roles to.
const USER: &str = "system:serviceaccount:kube-system:horizontal-pod-autoscaler";

/// A GET of the metrics APIs: (group, version, path and query) to the parsed answer.
pub type Fetch<'a> = &'a dyn Fn(&str, &str, &str) -> Result<Value, String>;

/// What the controller remembers of one HPA between its passes, as upstream keeps in memory:
/// its recent recommendations (for the stabilization windows) and scale changes (for the
/// policies' periods), each (epoch seconds, replicas).
#[derive(Default)]
pub struct Memory {
    recs: Vec<(i64, i64)>,
    ups: Vec<(i64, i64)>,
    downs: Vec<(i64, i64)>,
}

pub fn run(st: Arc<Store>) {
    let spawned = std::thread::Builder::new().name("hpa".into()).spawn(move || {
        let mut mem: HashMap<String, Memory> = HashMap::new();
        let live = |g: &str, v: &str, pq: &str| crate::aggr::get(&st, g, v, pq, USER);
        loop {
            std::thread::sleep(Duration::from_secs(15));
            // Scaling is the leader's to do, as the other controllers.
            if !crate::replica::writable() {
                mem.clear();
                continue;
            }
            let hpas: Vec<(String, String)> = st.lock().list("horizontalpodautoscalers/").map(|(k, o)| (k.to_string(), s(&o.value()["metadata"]["uid"]).to_string())).collect();
            mem.retain(|uid, _| hpas.iter().any(|(_, u)| u == uid));
            for (k, _) in hpas {
                if let Err(e) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sync(&st, &k, &live, util::unix(), &mut mem))) {
                    error!("hpa: {k}: {e:?}");
                }
            }
        }
    });
    if let Err(e) = spawned {
        error!("hpa: cannot start its thread: {e}; nothing is autoscaled");
    }
}

/// One scaling rule set of spec.behavior (scaleUp or scaleDown), with upstream's defaults.
#[derive(Debug, Clone, PartialEq)]
struct Rules {
    window: i64,
    /// Max, Min or Disabled.
    select: String,
    /// (Pods or Percent, value, period seconds)
    policies: Vec<(bool, i64, i64)>,
    tolerance: f64,
}

impl Rules {
    fn of(b: &Value, up: bool) -> Rules {
        let policies: Vec<(bool, i64, i64)> = match b["policies"].as_array() {
            Some(l) => l.iter().map(|p| (p["type"] == "Pods", p["value"].as_i64().unwrap_or(0), p["periodSeconds"].as_i64().unwrap_or(15))).collect(),
            None if up => vec![(true, 4, 15), (false, 100, 15)],
            None => vec![(false, 100, 15)],
        };
        Rules {
            window: b["stabilizationWindowSeconds"].as_i64().unwrap_or(if up { 0 } else { 300 }),
            select: b["selectPolicy"].as_str().unwrap_or("Max").to_string(),
            policies,
            tolerance: obj::quantity(&b["tolerance"]).unwrap_or(TOLERANCE),
        }
    }
}

/// Whether a usage ratio is close enough to 1 to change nothing.
fn within(ratio: f64, up: &Rules, down: &Rules) -> bool {
    ratio <= 1.0 + up.tolerance && ratio >= 1.0 - down.tolerance
}

/// Replicas for a usage ratio against a target value (upstream's getUsageRatioReplicaCount):
/// the ready pods scaled by it, or from zero pods, the ratio itself rounded up.
fn ratio_replicas(current: i64, ratio: f64, ready: i64, up: &Rules, down: &Rules) -> i64 {
    if current == 0 {
        return ratio.ceil() as i64;
    }
    if within(ratio, up, down) {
        return current;
    }
    (ratio * ready as f64).ceil() as i64
}

/// Replicas for a value to share out at a target average (Object and External AverageValue).
fn average_replicas(current: i64, total: f64, average: f64, up: &Rules, down: &Rules) -> i64 {
    if current > 0 && within(total / (average * current as f64), up, down) {
        return current;
    }
    (total / average).ceil() as i64
}

/// The change one policy set allows from `current`, given the changes of its periods.
fn limit(current: i64, rules: &Rules, mem: &Memory, now: i64, up: bool) -> i64 {
    if rules.select == "Disabled" {
        return current;
    }
    let changed = |events: &[(i64, i64)], period: i64| events.iter().filter(|(t, _)| *t > now - period).map(|(_, n)| n).sum::<i64>();
    // Up: the most a policy allows (Max) or the least (Min); down, the reverse.
    let most = (rules.select == "Max") == up;
    let mut out: Option<i64> = None;
    for &(pods, value, period) in &rules.policies {
        let start = current - changed(&mem.ups, period) + changed(&mem.downs, period);
        let proposed = match (up, pods) {
            (true, true) => start + value,
            (true, false) => (start as f64 * (1.0 + value as f64 / 100.0)).ceil() as i64,
            (false, true) => start - value,
            (false, false) => (start as f64 * (1.0 - value as f64 / 100.0)) as i64,
        };
        out = Some(out.map_or(proposed, |o| if most { o.max(proposed) } else { o.min(proposed) }));
    }
    out.unwrap_or(current)
}

/// The recommendation kept within the behavior (upstream's normalizeDesiredReplicasWithBehaviors):
/// stabilized over the windows, then held within the policies' rates and the HPA's bounds. With
/// the ScalingLimited condition's reason and message when a limit applied.
fn normalize(mem: &mut Memory, current: i64, desired: i64, min: i64, max: i64, up: &Rules, down: &Rules, now: i64) -> (i64, Option<(&'static str, &'static str)>) {
    // Stabilization: the lowest recommendation of the up window, the highest of the down one.
    let (mut up_rec, mut down_rec) = (desired, desired);
    for &(t, r) in &mem.recs {
        if t > now - up.window {
            up_rec = up_rec.min(r);
        }
        if t > now - down.window {
            down_rec = down_rec.max(r);
        }
    }
    let longest = up.window.max(down.window);
    mem.recs.retain(|(t, _)| *t > now - longest);
    mem.recs.push((now, desired));
    let stable = current.max(up_rec).min(down_rec);
    if stable > current {
        let rate = limit(current, up, mem, now, true).max(current);
        let (cap, why) = if max > rate {
            (rate, ("ScaleUpLimit", "the desired replica count is increasing faster than the maximum scale rate"))
        } else {
            (max, ("TooManyReplicas", "the desired replica count is more than the maximum replica count"))
        };
        if stable > cap {
            return (cap, Some(why));
        }
    } else if stable < current {
        let rate = limit(current, down, mem, now, false).min(current);
        let (floor, why) = if min < rate {
            (rate, ("ScaleDownLimit", "the desired replica count is decreasing faster than the maximum scale rate"))
        } else {
            (min, ("TooFewReplicas", "the desired replica count is less than the minimum replica count"))
        };
        if stable < floor {
            return (floor, Some(why));
        }
    }
    (stable, None)
}

/// A label selector as a query writes it.
fn selector_text(reqs: &[Req]) -> String {
    reqs.iter().map(|r| match r {
        Req::Eq(k, v) => format!("{k}={v}"),
        Req::Ne(k, v) => format!("{k}!={v}"),
        Req::In(k, vs) => format!("{k} in ({})", vs.join(",")),
        Req::NotIn(k, vs) => format!("{k} notin ({})", vs.join(",")),
        Req::Exists(k) => k.clone(),
        Req::Absent(k) => format!("!{k}"),
    }).collect::<Vec<_>>().join(",")
}

/// A metric's own selector (metric.selector) as the metricLabelSelector of a query.
fn metric_query(metric: &Value, param: &str) -> String {
    match obj::selector_reqs(&metric["selector"]).filter(|r| !r.is_empty()) {
        Some(reqs) => format!("{param}={}", util::pct_encode(&selector_text(&reqs))),
        None => String::new(),
    }
}

/// A quantity as the API writes it: whole, or in thousandths.
fn qty(v: f64) -> String {
    if (v - v.round()).abs() < 1e-9 { format!("{}", v.round() as i64) } else { format!("{}m", (v * 1000.0).round() as i64) }
}

/// The custom metrics API's version to ask: v1beta2, or v1beta1 where only it is served.
fn custom_version() -> &'static str {
    if crate::aggr::target("custom.metrics.k8s.io", "v1beta2").is_none() && crate::aggr::target("custom.metrics.k8s.io", "v1beta1").is_some() { "v1beta1" } else { "v1beta2" }
}

/// What one metric of the spec proposes: replicas, and its entry of status.currentMetrics.
struct Proposal {
    replicas: i64,
    status: Value,
    name: String,
}

struct Target<'a> {
    ns: &'a str,
    current: i64,
    /// status.currentReplicas of the HPA: what the per-pod averages are against.
    status_replicas: i64,
    selector: &'a [Req],
    pods: &'a [Value],
}

fn ready(p: &Value) -> bool {
    p["status"]["phase"] == "Running" && p["metadata"]["deletionTimestamp"].is_null()
        && p["status"]["conditions"].as_array().into_iter().flatten().any(|c| c["type"] == "Ready" && c["status"] == "True")
}

fn propose(m: &Value, t: &Target, fetch: Fetch, up: &Rules, down: &Rules) -> Result<Proposal, (String, String)> {
    let kind = s(&m["type"]);
    let ns = t.ns;
    let ready_count = t.pods.iter().filter(|p| ready(p)).count() as i64;
    match kind {
        "Object" => {
            let o = &m["object"];
            let (metric, target, desc) = (&o["metric"], &o["target"], &o["describedObject"]);
            let name = s(&metric["name"]);
            let fail = |e: String| ("FailedGetObjectMetric".to_string(), format!("the HPA was unable to compute the replica count: unable to get metric {name}: {}/{} {e}", s(&desc["kind"]), s(&desc["name"])));
            let group = s(&desc["apiVersion"]).rsplit_once('/').map_or("", |(g, _)| g);
            let plural = obj::all().find(|r| r.kind == s(&desc["kind"]) && r.group == group).map(|r| r.name.to_string())
                .unwrap_or_else(|| format!("{}s", s(&desc["kind"]).to_ascii_lowercase()));
            let res = if group.is_empty() { plural } else { format!("{plural}.{group}") };
            let ver = custom_version();
            let path = if res == "namespaces" {
                format!("/apis/custom.metrics.k8s.io/{ver}/namespaces/{}/metrics/{name}", s(&desc["name"]))
            } else {
                format!("/apis/custom.metrics.k8s.io/{ver}/namespaces/{ns}/{res}/{}/{name}", s(&desc["name"]))
            };
            let q = metric_query(metric, "metricLabelSelector");
            let list = fetch("custom.metrics.k8s.io", ver, &if q.is_empty() { path } else { format!("{path}?{q}") }).map_err(fail)?;
            let value = list["items"].as_array().and_then(|l| l.first()).and_then(|i| obj::quantity(&i["value"]))
                .ok_or_else(|| fail("no metric value returned".into()))?;
            let (replicas, current) = if target["type"] == "AverageValue" {
                let avg = obj::quantity(&target["averageValue"]).filter(|a| *a > 0.0).ok_or_else(|| fail("invalid target averageValue".into()))?;
                (average_replicas(t.status_replicas, value, avg, up, down), json!({"averageValue": qty(value / t.status_replicas.max(1) as f64)}))
            } else {
                let tv = obj::quantity(&target["value"]).filter(|a| *a > 0.0).ok_or_else(|| fail("invalid target value".into()))?;
                (ratio_replicas(t.current, value / tv, ready_count, up, down), json!({"value": qty(value)}))
            };
            Ok(Proposal { replicas, name: format!("{name} on {}/{}", s(&desc["kind"]), s(&desc["name"])),
                status: json!({"type": "Object", "object": {"metric": metric, "describedObject": desc, "current": current}}) })
        }
        "External" => {
            let e = &m["external"];
            let (metric, target) = (&e["metric"], &e["target"]);
            let name = s(&metric["name"]);
            let fail = |err: String| ("FailedGetExternalMetric".to_string(), format!("the HPA was unable to compute the replica count: unable to get external metric {ns}/{name}/{}: {err}",
                selector_text(&obj::selector_reqs(&metric["selector"]).unwrap_or_default())));
            let path = format!("/apis/external.metrics.k8s.io/v1beta1/namespaces/{ns}/{name}");
            let q = metric_query(metric, "labelSelector");
            let list = fetch("external.metrics.k8s.io", "v1beta1", &if q.is_empty() { path } else { format!("{path}?{q}") }).map_err(fail)?;
            let items = list["items"].as_array().cloned().unwrap_or_default();
            if items.is_empty() {
                return Err(fail("no metrics returned from external metrics API".into()));
            }
            let total: f64 = items.iter().filter_map(|i| obj::quantity(&i["value"])).sum();
            let (replicas, current) = if target["type"] == "AverageValue" {
                let avg = obj::quantity(&target["averageValue"]).filter(|a| *a > 0.0).ok_or_else(|| fail("invalid target averageValue".into()))?;
                (average_replicas(t.status_replicas, total, avg, up, down), json!({"averageValue": qty(total / t.status_replicas.max(1) as f64)}))
            } else {
                let tv = obj::quantity(&target["value"]).filter(|a| *a > 0.0).ok_or_else(|| fail("invalid target value".into()))?;
                (ratio_replicas(t.current, total / tv, ready_count, up, down), json!({"value": qty(total)}))
            };
            Ok(Proposal { replicas, name: format!("external metric {name}"), status: json!({"type": "External", "external": {"metric": metric, "current": current}}) })
        }
        "Pods" => {
            let pm = &m["pods"];
            let (metric, target) = (&pm["metric"], &pm["target"]);
            let name = s(&metric["name"]);
            let fail = |e: String| ("FailedGetPodsMetric".to_string(), format!("the HPA was unable to compute the replica count: unable to get metric {name}: {e}"));
            let ver = custom_version();
            let mut q = format!("labelSelector={}", util::pct_encode(&selector_text(t.selector)));
            let mq = metric_query(metric, "metricLabelSelector");
            if !mq.is_empty() {
                q = format!("{q}&{mq}");
            }
            let list = fetch("custom.metrics.k8s.io", ver, &format!("/apis/custom.metrics.k8s.io/{ver}/namespaces/{ns}/pods/*/{name}?{q}")).map_err(fail)?;
            let values: Vec<f64> = list["items"].as_array().into_iter().flatten().filter_map(|i| obj::quantity(&i["value"])).collect();
            if values.is_empty() {
                return Err(fail("no metrics returned from custom metrics API".into()));
            }
            let avg = values.iter().sum::<f64>() / values.len() as f64;
            let tv = obj::quantity(&target["averageValue"]).filter(|a| *a > 0.0).ok_or_else(|| fail("invalid target averageValue".into()))?;
            let ratio = avg / tv;
            let replicas = if within(ratio, up, down) { t.current } else { (ratio * values.len() as f64).ceil() as i64 };
            Ok(Proposal { replicas, name: format!("pods metric {name}"), status: json!({"type": "Pods", "pods": {"metric": metric, "current": {"averageValue": qty(avg)}}}) })
        }
        "Resource" | "ContainerResource" => {
            let r = if kind == "Resource" { &m["resource"] } else { &m["containerResource"] };
            let (res, target) = (s(&r["name"]), &r["target"]);
            let only = r["container"].as_str().filter(|_| kind == "ContainerResource");
            let fail = |e: String| ("FailedGetResourceMetric".to_string(), format!("the HPA was unable to compute the replica count: failed to get {res} utilization: {e}"));
            let list = fetch("metrics.k8s.io", "v1beta1", &format!("/apis/metrics.k8s.io/v1beta1/namespaces/{ns}/pods?labelSelector={}", util::pct_encode(&selector_text(t.selector)))).map_err(fail)?;
            let usage: HashMap<&str, f64> = list["items"].as_array().into_iter().flatten().map(|i| {
                let sum = i["containers"].as_array().into_iter().flatten().filter(|c| only.map_or(true, |o| c["name"] == o))
                    .filter_map(|c| obj::quantity(&c["usage"][res])).sum::<f64>();
                (s(&i["metadata"]["name"]), sum)
            }).collect();
            // The running pods with a usage: what upstream counts, but for its corrections of
            // pods still starting or with no metrics yet.
            let (mut used, mut requested, mut count) = (0.0, 0.0, 0i64);
            for p in t.pods.iter().filter(|p| p["status"]["phase"] == "Running" && p["metadata"]["deletionTimestamp"].is_null()) {
                let pname = s(&p["metadata"]["name"]);
                let Some(u) = usage.get(pname) else { continue };
                // The pod's own request (`spec.resources`) is of all its containers.
                let own = if only.is_none() { obj::quantity(&p["spec"]["resources"]["requests"][res]) } else { None };
                requested += own.unwrap_or(0.0);
                for c in p["spec"]["containers"].as_array().into_iter().flatten().filter(|c| own.is_none() && only.map_or(true, |o| c["name"] == o)) {
                    match obj::quantity(&c["resources"]["requests"][res]) {
                        Some(q) => requested += q,
                        None if target["type"] == "Utilization" => return Err(fail(format!("missing request for {res} in container {} of Pod {pname}", s(&c["name"])))),
                        None => {}
                    }
                }
                used += u;
                count += 1;
            }
            if count == 0 {
                return Err(fail("did not receive metrics for targeted pods (pods might be unready)".into()));
            }
            let (ratio, current) = if target["type"] == "Utilization" {
                let util_pct = if requested > 0.0 { (used * 100.0 / requested) as i64 } else { 0 };
                let tv = target["averageUtilization"].as_i64().filter(|v| *v > 0).ok_or_else(|| fail("invalid target averageUtilization".into()))?;
                (util_pct as f64 / tv as f64, json!({"averageUtilization": util_pct, "averageValue": qty(used / count as f64)}))
            } else {
                let tv = obj::quantity(&target["averageValue"]).filter(|a| *a > 0.0).ok_or_else(|| fail("invalid target averageValue".into()))?;
                (used / count as f64 / tv, json!({"averageValue": qty(used / count as f64)}))
            };
            let replicas = if within(ratio, up, down) { t.current } else { (ratio * count as f64).ceil() as i64 };
            let mut st = json!({"name": res, "current": current});
            if let Some(c) = only {
                st["container"] = json!(c);
            }
            let field = if kind == "Resource" { "resource" } else { "containerResource" };
            Ok(Proposal { replicas, name: format!("{res} resource utilization (percentage of request)"), status: json!({"type": kind, field: st}) })
        }
        other => Err(("InvalidMetricSourceType".to_string(), format!("the HPA was unable to compute the replica count: unknown metric source type \"{other}\""))),
    }
}

/// Sets a condition of type `t`, its transition time kept while its status stays.
fn set_cond(conds: &mut Vec<Value>, t: &str, status: bool, reason: &str, message: &str) {
    let status = if status { "True" } else { "False" };
    let since = conds.iter().find(|c| c["type"] == t && c["status"] == status).map(|c| c["lastTransitionTime"].clone()).unwrap_or_else(|| json!(util::now()));
    let c = json!({"type": t, "status": status, "reason": reason, "message": message, "lastTransitionTime": since});
    match conds.iter_mut().find(|c| c["type"] == t) {
        Some(old) => *old = c,
        None => conds.push(c),
    }
}

/// The scale target of an HPA: its resource, among those with a scale subresource.
fn target_res(r: &Value) -> Option<&'static obj::Res> {
    let group = s(&r["apiVersion"]).rsplit_once('/').map_or("", |(g, _)| g);
    obj::all().find(|x| x.scale && x.kind == s(&r["kind"]) && x.group == group)
}

/// One pass over the HPA at `k`.
pub fn sync(st: &Store, k: &str, fetch: Fetch, now: i64, mems: &mut HashMap<String, Memory>) {
    let Some(hpa) = st.lock().value(k) else { return };
    if !hpa["metadata"]["deletionTimestamp"].is_null() {
        return;
    }
    let (ns, name) = obj::split_key(k);
    let spec = &hpa["spec"];
    let mem = mems.entry(s(&hpa["metadata"]["uid"]).to_string()).or_default();
    let mut conds: Vec<Value> = hpa["status"]["conditions"].as_array().cloned().unwrap_or_default();
    let mut status = hpa["status"].clone();
    if !status.is_object() {
        status = json!({});
    }
    status["observedGeneration"] = hpa["metadata"]["generation"].clone();
    let r = &spec["scaleTargetRef"];
    let found = target_res(r).and_then(|res| Some((res, st.lock().value(&obj::key(res.store(), ns, s(&r["name"])))?)));
    let Some((res, target)) = found else {
        let what = target_res(r).map_or(s(&r["kind"]).to_ascii_lowercase(), |x| if x.group.is_empty() { x.name.to_string() } else { format!("{}.{}", x.name, x.group) });
        set_cond(&mut conds, "AbleToScale", false, "FailedGetScale", &format!("the HPA controller was unable to get the target's current scale: {what} \"{}\" not found", s(&r["name"])));
        status["conditions"] = json!(conds);
        write_status(st, k, &hpa, status);
        return;
    };
    let tk = obj::key(res.store(), ns, s(&r["name"]));
    let current = target["spec"]["replicas"].as_i64().unwrap_or(1);
    let min = spec["minReplicas"].as_i64().unwrap_or(1);
    let max = spec["maxReplicas"].as_i64().unwrap_or(1);
    let behavior = &spec["behavior"];
    let (up, down) = (Rules::of(&behavior["scaleUp"], true), Rules::of(&behavior["scaleDown"], false));
    status["currentReplicas"] = json!(target["status"]["replicas"].as_i64().unwrap_or(current));
    let selector = if target["spec"]["selector"].is_object() { obj::selector_reqs(&target["spec"]["selector"]) } else { obj::parse_labels(s(&target["status"]["selector"])).ok() };
    let selector = selector.unwrap_or_default();
    set_cond(&mut conds, "AbleToScale", true, "SucceededGetScale", "the HPA controller was able to get the target's current scale");
    let (desired, why) = if current == 0 && min != 0 {
        // A target scaled to zero by hand, with an HPA that may not go there: left alone.
        set_cond(&mut conds, "ScalingActive", false, "ScalingDisabled", "scaling is disabled since the replica count of the target is zero");
        status["desiredReplicas"] = json!(0);
        status["conditions"] = json!(conds);
        write_status(st, k, &hpa, status);
        return;
    } else if current > max {
        (max, "Current number of replicas above Spec.MaxReplicas".to_string())
    } else if current < min {
        (min, "Current number of replicas below Spec.MinReplicas".to_string())
    } else {
        let pods: Vec<Value> = if selector.is_empty() { Vec::new() } else {
            st.lock().list(&format!("pods/{ns}/")).map(|(_, o)| o.value()).filter(|p| obj::labels_match(p, &selector)).collect()
        };
        let t = Target { ns, current, status_replicas: hpa["status"]["currentReplicas"].as_i64().unwrap_or(current), selector: &selector, pods: &pods };
        let specs = spec["metrics"].as_array().cloned().unwrap_or_default();
        let (mut best, mut metrics, mut errors): (Option<Proposal>, Vec<Value>, Vec<(String, String)>) = (None, Vec::new(), Vec::new());
        for m in &specs {
            match propose(m, &t, fetch, &up, &down) {
                Ok(p) => {
                    metrics.push(p.status.clone());
                    if best.as_ref().map_or(true, |b| p.replicas > b.replicas) {
                        best = Some(p);
                    }
                }
                Err(e) => {
                    metrics.push(json!({"type": m["type"]}));
                    errors.push(e);
                }
            }
        }
        status["currentMetrics"] = json!(metrics);
        // As upstream: with a metric missing, only a scale up is trusted.
        let usable = best.as_ref().filter(|b| errors.is_empty() || b.replicas >= current);
        match usable {
            Some(b) if !specs.is_empty() => {
                set_cond(&mut conds, "ScalingActive", true, "ValidMetricFound", &format!("the HPA was able to successfully calculate a replica count from {}", b.name));
                let (out, limited) = normalize(mem, current, b.replicas, min, max, &up, &down, now);
                match limited {
                    Some((reason, msg)) => set_cond(&mut conds, "ScalingLimited", true, reason, msg),
                    None => set_cond(&mut conds, "ScalingLimited", false, "DesiredWithinRange", "the desired count is within the acceptable range"),
                }
                (out, if out > current { format!("{} above target", b.name) } else { "All metrics below target".to_string() })
            }
            _ => {
                let (reason, msg) = errors.into_iter().next().unwrap_or(("FailedGetResourceMetric".into(), "the HPA has no metric to compute a replica count from".into()));
                warn!("hpa: {ns}/{name}: {msg}");
                set_cond(&mut conds, "ScalingActive", false, &reason, &msg);
                status["desiredReplicas"] = json!(current);
                status["conditions"] = json!(conds);
                write_status(st, k, &hpa, status);
                return;
            }
        }
    };
    status["desiredReplicas"] = json!(desired);
    if desired != current {
        let wrote = st.write(|g| {
            let Some(mut t) = g.value(&tk) else { return false };
            if t["spec"]["replicas"].as_i64().unwrap_or(1) != current {
                return false;
            }
            t["spec"]["replicas"] = json!(desired);
            t["metadata"]["generation"] = json!(t["metadata"]["generation"].as_i64().unwrap_or(1) + 1);
            g.put(&tk, t);
            let ev = json!({"metadata": {"name": format!("{name}.{}", util::hex(&util::random(8)))},
                "involvedObject": {"kind": "HorizontalPodAutoscaler", "namespace": ns, "name": name, "uid": hpa["metadata"]["uid"], "apiVersion": "autoscaling/v2"},
                "reason": "SuccessfulRescale", "message": format!("New size: {desired}; reason: {why}"), "type": "Normal",
                "source": {"component": "horizontal-pod-autoscaler"}, "reportingComponent": "horizontal-pod-autoscaler", "count": 1, "firstTimestamp": util::now(), "lastTimestamp": util::now()});
            let _ = crate::api::create(g, obj::res("events"), ns, ev);
            true
        }).unwrap_or(false);
        if wrote {
            info!("hpa: {ns}/{name}: {tk} from {current} to {desired} replicas ({why})");
            let longest = up.policies.iter().chain(down.policies.iter()).map(|p| p.2).max().unwrap_or(15);
            if desired > current { &mut mem.ups } else { &mut mem.downs }.push((now, (desired - current).abs()));
            mem.ups.retain(|(t, _)| *t > now - longest);
            mem.downs.retain(|(t, _)| *t > now - longest);
            status["lastScaleTime"] = json!(util::stamp(now));
            set_cond(&mut conds, "AbleToScale", true, "SucceededRescale", &format!("the HPA controller was able to update the target scale to {desired}"));
        } else {
            set_cond(&mut conds, "AbleToScale", false, "FailedUpdateScale", "the HPA controller was unable to update the target scale: the target changed meanwhile");
        }
    } else {
        set_cond(&mut conds, "AbleToScale", true, "ReadyForNewScale", "recommended size matches current size");
    }
    status["conditions"] = json!(conds);
    write_status(st, k, &hpa, status);
}

/// Writes an HPA's status when it changed, unless the HPA changed meanwhile.
fn write_status(st: &Store, k: &str, read: &Value, status: Value) {
    if read["status"] == status {
        return;
    }
    let _ = st.write(|g| {
        let Some(mut h) = g.value(k) else { return };
        if h["metadata"]["resourceVersion"] != read["metadata"]["resourceVersion"] {
            return;
        }
        h["status"] = status;
        g.put(k, h);
    });
}

/// The checks of an autoscaling/v2 HPA (upstream's ValidateHorizontalPodAutoscaler, in part):
/// its bounds, its target and the metrics minReplicas 0 needs.
pub fn validate(o: &Value) -> Result<(), String> {
    let spec = &o["spec"];
    let mut errs = Vec::new();
    let r = &spec["scaleTargetRef"];
    if s(&r["kind"]).is_empty() {
        errs.push("spec.scaleTargetRef.kind: Required value".to_string());
    }
    if s(&r["name"]).is_empty() {
        errs.push("spec.scaleTargetRef.name: Required value".to_string());
    }
    let metrics = spec["metrics"].as_array().cloned().unwrap_or_default();
    let min = spec["minReplicas"].as_i64();
    let lower = if metrics.iter().any(|m| m["type"] == "Object" || m["type"] == "External") { 0 } else { 1 };
    if let Some(m) = min.filter(|m| *m < 0) {
        errs.push(format!("spec.minReplicas: Invalid value: {m}: must be greater than or equal to 0"));
    } else if min == Some(0) && lower == 1 {
        errs.push("spec.metrics: Forbidden: must specify at least one Object or External metric to support scaling to zero replicas".to_string());
    }
    let max = spec["maxReplicas"].as_i64().unwrap_or(0);
    if max < 1 {
        errs.push(format!("spec.maxReplicas: Invalid value: {max}: must be greater than or equal to 1"));
    } else if min.is_some_and(|m| max < m) {
        errs.push(format!("spec.maxReplicas: Invalid value: {max}: must be greater than or equal to `minReplicas`"));
    }
    for (i, m) in metrics.iter().enumerate() {
        let t = s(&m["type"]);
        if !matches!(t, "Object" | "Pods" | "Resource" | "ContainerResource" | "External") {
            errs.push(format!("spec.metrics[{i}].type: Unsupported value: {}: supported values: \"ContainerResource\", \"External\", \"Object\", \"Pods\", \"Resource\"", Value::String(t.into())));
        }
    }
    match errs.len() {
        0 => Ok(()),
        1 => Err(errs.remove(0)),
        _ => Err(format!("[{}]", errs.join(", "))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    fn hpa(min: i64, metrics: Value) -> Value {
        json!({"metadata": {"name": "h"}, "spec": {"scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": "web"},
            "minReplicas": min, "maxReplicas": 10, "metrics": metrics}})
    }

    fn external(target: Value) -> Value {
        json!([{"type": "External", "external": {"metric": {"name": "queue", "selector": {"matchLabels": {"q": "jobs"}}}, "target": target}}])
    }

    #[test]
    fn min_replicas_zero_needs_an_object_or_external_metric() {
        let cpu = json!([{"type": "Resource", "resource": {"name": "cpu", "target": {"type": "Utilization", "averageUtilization": 50}}}]);
        assert_eq!(validate(&hpa(0, cpu.clone())).unwrap_err(), "spec.metrics: Forbidden: must specify at least one Object or External metric to support scaling to zero replicas");
        assert_eq!(validate(&hpa(0, json!(null))).unwrap_err(), "spec.metrics: Forbidden: must specify at least one Object or External metric to support scaling to zero replicas");
        assert!(validate(&hpa(1, cpu.clone())).is_ok());
        assert!(validate(&hpa(0, external(json!({"type": "Value", "value": "5"})))).is_ok());
        let object = json!([{"type": "Object", "object": {"metric": {"name": "rps"}, "describedObject": {"apiVersion": "networking.k8s.io/v1", "kind": "Ingress", "name": "main"}, "target": {"type": "Value", "value": "10"}}}]);
        let mut both = cpu.as_array().unwrap().clone();
        both.extend(object.as_array().unwrap().iter().cloned());
        assert!(validate(&hpa(0, json!(both))).is_ok());
        assert_eq!(validate(&hpa(-1, object)).unwrap_err(), "spec.minReplicas: Invalid value: -1: must be greater than or equal to 0");
        let mut h = hpa(3, cpu);
        h["spec"]["maxReplicas"] = json!(2);
        assert_eq!(validate(&h).unwrap_err(), "spec.maxReplicas: Invalid value: 2: must be greater than or equal to `minReplicas`");
        h["spec"]["scaleTargetRef"] = json!({});
        assert!(validate(&h).unwrap_err().starts_with("[spec.scaleTargetRef.kind: Required value, spec.scaleTargetRef.name: Required value, "));
    }

    #[test]
    fn replicas_follow_the_usage_ratio_and_from_zero_the_value_alone() {
        let (up, down) = (Rules::of(&Value::Null, true), Rules::of(&Value::Null, false));
        // Within the tolerance: nothing changes.
        assert_eq!(ratio_replicas(4, 1.05, 4, &up, &down), 4);
        assert_eq!(ratio_replicas(4, 2.0, 3, &up, &down), 6);
        assert_eq!(ratio_replicas(4, 0.0, 4, &up, &down), 0);
        // From zero, no pod to scale: the ratio itself.
        assert_eq!(ratio_replicas(0, 0.0, 0, &up, &down), 0);
        assert_eq!(ratio_replicas(0, 0.2, 0, &up, &down), 1);
        assert_eq!(ratio_replicas(0, 2.4, 0, &up, &down), 3);
        assert_eq!(average_replicas(0, 25.0, 10.0, &up, &down), 3);
        assert_eq!(average_replicas(3, 31.0, 10.0, &up, &down), 3);
        assert_eq!(average_replicas(3, 0.0, 10.0, &up, &down), 0);
    }

    #[test]
    fn behavior_limits_the_rate_and_stabilizes_scale_down() {
        let (up, down) = (Rules::of(&Value::Null, true), Rules::of(&Value::Null, false));
        let mut mem = Memory::default();
        // Up from zero: at most 4 pods (the Pods policy; 100% of nothing is nothing).
        assert_eq!(normalize(&mut mem, 0, 10, 0, 10, &up, &down, 1000), (4, Some(("ScaleUpLimit", "the desired replica count is increasing faster than the maximum scale rate"))));
        mem.ups.push((1000, 4));
        // Within the same 15 s period, nothing more.
        assert_eq!(normalize(&mut mem, 4, 10, 0, 10, &up, &down, 1010).0, 4);
        // Then doubling, up to maxReplicas.
        assert_eq!(normalize(&mut mem, 4, 20, 0, 10, &up, &down, 1020), (8, Some(("ScaleUpLimit", "the desired replica count is increasing faster than the maximum scale rate"))));
        assert_eq!(normalize(&mut mem, 8, 20, 0, 10, &up, &down, 1040), (10, Some(("TooManyReplicas", "the desired replica count is more than the maximum replica count"))));
        // Down: the highest recommendation of the last five minutes holds.
        assert_eq!(normalize(&mut mem, 10, 0, 0, 10, &up, &down, 1100).0, 10);
        assert_eq!(normalize(&mut mem, 10, 0, 0, 10, &up, &down, 1400).0, 0);
        // A window of 0 and a policy of one pod a minute.
        let slow = Rules::of(&json!({"stabilizationWindowSeconds": 0, "policies": [{"type": "Pods", "value": 1, "periodSeconds": 60}]}), false);
        let mut mem = Memory::default();
        assert_eq!(normalize(&mut mem, 3, 0, 0, 10, &up, &slow, 0), (2, Some(("ScaleDownLimit", "the desired replica count is decreasing faster than the maximum scale rate"))));
        mem.downs.push((0, 1));
        assert_eq!(normalize(&mut mem, 2, 0, 0, 10, &up, &slow, 30).0, 2);
        let disabled = Rules::of(&json!({"selectPolicy": "Disabled"}), true);
        assert_eq!(normalize(&mut Memory::default(), 2, 8, 0, 10, &disabled, &down, 0).0, 2);
    }

    #[test]
    fn an_external_metric_scales_a_deployment_to_zero_and_back() {
        let dir = std::env::temp_dir().join(format!("kib-hpa-{}", util::hex(&util::random(6))));
        let st = Store::open(&dir, None).unwrap();
        let mk = |res: &str, ns: &str, o: Value| st.write(|g| crate::api::create(g, obj::res(res), ns, o).map(|_| ()).map_err(|e| e.1.to_string())).unwrap();
        mk("namespaces", "", json!({"metadata": {"name": "default"}})).unwrap();
        mk("deployments", "default", json!({"metadata": {"name": "web"}, "spec": {"replicas": 2, "selector": {"matchLabels": {"app": "web"}},
            "template": {"metadata": {"labels": {"app": "web"}}, "spec": {"containers": [{"name": "c", "image": "i"}]}}}})).unwrap();
        // Through the API's checks: refused with a CPU metric alone, taken with an external one.
        let cpu = json!([{"type": "Resource", "resource": {"name": "cpu", "target": {"type": "Utilization", "averageUtilization": 50}}}]);
        assert!(mk("horizontalpodautoscalers", "default", hpa(0, cpu)).unwrap_err().contains("must specify at least one Object or External metric"));
        let mut h = hpa(0, external(json!({"type": "Value", "value": "5"})));
        h["spec"]["behavior"] = json!({"scaleDown": {"stabilizationWindowSeconds": 0}});
        mk("horizontalpodautoscalers", "default", h).unwrap();
        let value = RefCell::new(Ok("0".to_string()));
        let asked = RefCell::new(Vec::new());
        let fetch = |g: &str, v: &str, pq: &str| -> Result<Value, String> {
            asked.borrow_mut().push(format!("{g}/{v} {pq}"));
            value.borrow().clone().map(|x| json!({"kind": "ExternalMetricValueList", "items": [{"metricName": "queue", "value": x}]}))
        };
        let replicas = || st.lock().value("deployments/default/web").unwrap()["spec"]["replicas"].as_i64().unwrap();
        let hpa_now = || st.lock().value("horizontalpodautoscalers/default/h").unwrap();
        let cond = |t: &str| hpa_now()["status"]["conditions"].as_array().unwrap().iter().find(|c| c["type"] == t).cloned().unwrap();
        let mut mem = HashMap::new();
        // An empty queue: down to zero.
        sync(&st, "horizontalpodautoscalers/default/h", &fetch, 1000, &mut mem);
        assert_eq!(asked.borrow()[0], "external.metrics.k8s.io/v1beta1 /apis/external.metrics.k8s.io/v1beta1/namespaces/default/queue?labelSelector=q%3Djobs");
        assert_eq!(replicas(), 0);
        assert_eq!((hpa_now()["status"]["desiredReplicas"].clone(), cond("ScalingActive")["reason"].clone()), (json!(0), json!("ValidMetricFound")));
        assert_eq!(hpa_now()["status"]["currentMetrics"][0]["external"]["current"]["value"], "0");
        // Still empty: stays at zero, scaling still active.
        sync(&st, "horizontalpodautoscalers/default/h", &fetch, 1015, &mut mem);
        assert_eq!((replicas(), cond("AbleToScale")["reason"].clone()), (0, json!("ReadyForNewScale")));
        // 12 jobs against 5 a pod: from zero, 3 pods.
        *value.borrow_mut() = Ok("12".into());
        sync(&st, "horizontalpodautoscalers/default/h", &fetch, 1030, &mut mem);
        assert_eq!(replicas(), 3);
        assert_eq!(hpa_now()["status"]["lastScaleTime"], util::stamp(1030));
        let events: Vec<Value> = st.lock().list("events/default/").map(|(_, o)| o.value()).filter(|e| e["reason"] == "SuccessfulRescale").collect();
        assert!(events.iter().any(|e| e["message"] == "New size: 3; reason: external metric queue above target"), "{events:?}");
        // The metrics server gone: nothing changes, and the HPA says why.
        *value.borrow_mut() = Err("the server answered 503: unavailable".into());
        sync(&st, "horizontalpodautoscalers/default/h", &fetch, 1045, &mut mem);
        assert_eq!((replicas(), cond("ScalingActive")["reason"].clone()), (3, json!("FailedGetExternalMetric")));
        // An HPA of minReplicas 1 leaves a target scaled to zero by hand alone.
        st.write(|g| {
            let mut d = g.value("deployments/default/web").unwrap();
            d["spec"]["replicas"] = json!(0);
            g.put("deployments/default/web", d);
            let mut h = g.value("horizontalpodautoscalers/default/h").unwrap();
            h["spec"]["minReplicas"] = json!(1);
            g.put("horizontalpodautoscalers/default/h", h);
        }).unwrap();
        *value.borrow_mut() = Ok("12".into());
        sync(&st, "horizontalpodautoscalers/default/h", &fetch, 1060, &mut mem);
        assert_eq!((replicas(), cond("ScalingActive")["reason"].clone()), (0, json!("ScalingDisabled")));
        drop(st);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn object_and_resource_metrics_are_read_from_their_apis() {
        let dir = std::env::temp_dir().join(format!("kib-hpa-{}", util::hex(&util::random(6))));
        let st = Store::open(&dir, None).unwrap();
        let mk = |res: &str, ns: &str, o: Value| st.write(|g| crate::api::create(g, obj::res(res), ns, o).map(|_| ()).map_err(|e| e.1.to_string())).unwrap();
        mk("namespaces", "", json!({"metadata": {"name": "default"}})).unwrap();
        mk("deployments", "default", json!({"metadata": {"name": "web"}, "spec": {"replicas": 2, "selector": {"matchLabels": {"app": "web"}},
            "template": {"metadata": {"labels": {"app": "web"}}, "spec": {"containers": [{"name": "c", "image": "i"}]}}}})).unwrap();
        for i in 0..2 {
            mk("pods", "default", json!({"metadata": {"name": format!("web-{i}"), "labels": {"app": "web"}},
                "spec": {"containers": [{"name": "c", "image": "i", "resources": {"requests": {"cpu": "100m"}}}]}})).unwrap();
            st.write(|g| {
                let k = format!("pods/default/web-{i}");
                let mut p = g.value(&k).unwrap();
                p["status"] = json!({"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}]});
                g.put(&k, p);
            }).unwrap();
        }
        let mut h = hpa(1, json!([
            {"type": "Resource", "resource": {"name": "cpu", "target": {"type": "Utilization", "averageUtilization": 50}}},
            {"type": "Object", "object": {"metric": {"name": "rps"}, "describedObject": {"apiVersion": "networking.k8s.io/v1", "kind": "Ingress", "name": "main"}, "target": {"type": "Value", "value": "10"}}}]));
        h["spec"]["behavior"] = json!({"scaleUp": {"policies": [{"type": "Pods", "value": 10, "periodSeconds": 15}]}});
        mk("horizontalpodautoscalers", "default", h).unwrap();
        let asked = RefCell::new(Vec::new());
        let fetch = |g: &str, _: &str, pq: &str| -> Result<Value, String> {
            asked.borrow_mut().push(pq.to_string());
            Ok(match g {
                // 150m and 50m used of 100m each: 100% against 50%, so 4 pods.
                "metrics.k8s.io" => json!({"items": [{"metadata": {"name": "web-0"}, "containers": [{"name": "c", "usage": {"cpu": "150m"}}]},
                    {"metadata": {"name": "web-1"}, "containers": [{"name": "c", "usage": {"cpu": "50m"}}]}]}),
                // 25 against 10, with 2 ready pods: 5 pods.
                _ => json!({"items": [{"value": "25"}]}),
            })
        };
        let mut mem = HashMap::new();
        sync(&st, "horizontalpodautoscalers/default/h", &fetch, 1000, &mut mem);
        assert_eq!(*asked.borrow(), ["/apis/metrics.k8s.io/v1beta1/namespaces/default/pods?labelSelector=app%3Dweb",
            "/apis/custom.metrics.k8s.io/v1beta2/namespaces/default/ingresses.networking.k8s.io/main/rps"]);
        let h = st.lock().value("horizontalpodautoscalers/default/h").unwrap();
        assert_eq!(st.lock().value("deployments/default/web").unwrap()["spec"]["replicas"], 5);
        assert_eq!(h["status"]["currentMetrics"][0]["resource"]["current"]["averageUtilization"], 100);
        assert_eq!(h["status"]["currentMetrics"][1]["object"]["current"]["value"], "25");
        drop(st);
        let _ = std::fs::remove_dir_all(dir);
    }
}
