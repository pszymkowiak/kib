//! Admission webhooks (admissionregistration.k8s.io/v1): before an object is stored, the
//! mutating webhooks that match the request may patch it, in order, then the validating
//! ones may refuse it, as kube-apiserver calls them. A webhook is a service of the cluster
//! (or a URL) reached over HTTPS, its certificate checked against its caBundle and the
//! service's name, and sent an AdmissionReview.
use crate::obj::{self, s, Res};
use crate::store::Store;
use crate::util;
use serde_json::{json, Value};
use std::time::Duration;

/// A refusal: the HTTP code and the message the client gets.
pub type Refusal = (u16, String);

struct Hook {
    config: String,
    hook: Value,
    mutating: bool,
}

/// Whether a webhook's rules take this request.
fn rule_matches(hook: &Value, res: &Res, sub: &str, op: &str) -> bool {
    let resource = if sub.is_empty() { res.name.to_string() } else { format!("{}/{sub}", res.name) };
    hook["rules"].as_array().into_iter().flatten().any(|r| {
        let has = |field: &str, v: &str| r[field].as_array().into_iter().flatten().any(|x| x == "*" || x == v);
        let res_ok = r["resources"].as_array().into_iter().flatten().any(|x| {
            let x = s(x);
            x == resource || x == "*/*" || (x == "*" && sub.is_empty())
                || x.strip_suffix("/*").map_or(false, |base| base == res.name && !sub.is_empty())
                || x.strip_prefix("*/").map_or(false, |sb| sb == sub)
        });
        let scope_ok = match s(&r["scope"]) {
            "Namespaced" => res.namespaced,
            "Cluster" => !res.namespaced,
            _ => true,
        };
        has("operations", op) && has("apiGroups", res.group) && has("apiVersions", res.version) && res_ok && scope_ok
    })
}

fn selector_matches(sel: &Value, labels: &Value) -> bool {
    if !sel.is_object() || sel.as_object().map_or(true, |m| m.is_empty()) {
        return true;
    }
    match obj::selector_reqs(sel) {
        Some(reqs) => obj::req_matches(&reqs, |k| labels[k].as_str().map(String::from)),
        None => false,
    }
}

/// The reason of a refusal's code, as the API server words it.
pub fn reason_of(code: u16) -> &'static str {
    match code {
        400 => "BadRequest",
        401 => "Unauthorized",
        403 => "Forbidden",
        413 => "RequestEntityTooLarge",
        422 => "Invalid",
        429 => "TooManyRequests",
        _ => "InternalError",
    }
}

/// Runs admission for a request: policies, webhooks, Pod Security. `object` is patched by the
/// mutating ones. A dry run is admitted as the write it tries, by all of them; those that ask
/// are told it is one.
#[allow(clippy::too_many_arguments)]
pub fn run(st: &Store, res: &Res, sub: &str, op: &str, ns: &str, name: &str, object: Option<&mut Value>, old: Option<&Value>, dry: bool) -> Result<(), Refusal> {
    // Webhook configurations are never sent to webhooks, nor are reviews.
    if res.group == "admissionregistration.k8s.io" || res.review {
        return Ok(());
    }
    let mut object = object;
    hooks(st, res, sub, op, ns, name, object.as_deref_mut(), old, dry, true)?;
    // The object as the mutating webhooks leave it (a pod with a sidecar added), before those that
    // only say yes or no; the webhooks last, not asked of what is refused without them.
    crate::podsec::admit(st, res, sub, op, ns, name, object.as_deref(), old)?;
    validating_policies(st, res, sub, op, ns, name, object.as_deref(), old, dry)?;
    hooks(st, res, sub, op, ns, name, object.as_deref_mut(), old, dry, false)
}

/// The kind a request is of: a subresource may have its own, which its object says (a Scale, an
/// Eviction, the options of an exec).
fn kind_of(res: &Res, sub: &str, o: Option<&Value>) -> Value {
    let (gv, kind) = match o.and_then(|o| Some((o["apiVersion"].as_str()?, o["kind"].as_str()?))).filter(|_| !sub.is_empty()) {
        Some(own) => own,
        None => return json!({"group": res.group, "version": res.version, "kind": res.kind}),
    };
    let (group, version) = gv.rsplit_once('/').unwrap_or(("", gv));
    json!({"group": group, "version": version, "kind": kind})
}

/// ValidatingAdmissionPolicies: for each binding whose policy and resources match, its
/// validations (CEL, with variables and params) hold, or the request is refused (Deny),
/// warned about (Warn) or only audited.
#[allow(clippy::too_many_arguments)]
fn validating_policies(st: &Store, res: &Res, sub: &str, op: &str, ns: &str, name: &str, o: Option<&Value>, old: Option<&Value>, dry: bool) -> Result<(), Refusal> {
    if !st.any("validatingadmissionpolicybindings") {
        return Ok(());
    }
    let (bindings, policies, ns_labels) = {
        let g = st.lock();
        let b: Vec<Value> = g.list("validatingadmissionpolicybindings/").map(|(_, o)| o.value()).collect();
        if b.is_empty() {
            return Ok(());
        }
        let p: Vec<Value> = g.list("validatingadmissionpolicies/").map(|(_, o)| o.value()).collect();
        let l = if res.store() == "namespaces" {
            o.or(old).map(|x| x["metadata"]["labels"].clone()).unwrap_or(Value::Null)
        } else {
            g.value(&obj::key("namespaces", "", ns)).map(|n| n["metadata"]["labels"].clone()).unwrap_or(Value::Null)
        };
        (b, p, l)
    };
    let object = o.cloned().unwrap_or(Value::Null);
    let labels_of = if object.is_object() { &object } else { old.unwrap_or(&Value::Null) };
    let user = crate::api::request_user();
    let request = json!({"kind": kind_of(res, sub, o),
        "resource": {"group": res.group, "version": res.version, "resource": res.name}, "subResource": sub, "name": name, "namespace": ns,
        "operation": op, "userInfo": user, "dryRun": dry});
    let matches = |m: &Value| -> bool {
        if m.is_null() {
            return true;
        }
        let rules = json!({"rules": m["resourceRules"]});
        let excluded = !m["excludeResourceRules"].is_null() && rule_matches(&json!({"rules": m["excludeResourceRules"]}), res, sub, op);
        (m["resourceRules"].is_null() || rule_matches(&rules, res, sub, op)) && !excluded
            && (!res.namespaced || selector_matches(&m["namespaceSelector"], &ns_labels))
            && selector_matches(&m["objectSelector"], &labels_of["metadata"]["labels"])
    };
    for b in &bindings {
        let Some(p) = policies.iter().find(|p| p["metadata"]["name"] == b["spec"]["policyName"]) else { continue };
        if p["spec"]["matchConstraints"].is_null() || !matches(&p["spec"]["matchConstraints"]) || !matches(&b["spec"]["matchResources"]) {
            continue;
        }
        let (pname, bname) = (s(&p["metadata"]["name"]).to_string(), s(&b["metadata"]["name"]).to_string());
        let actions: Vec<String> = b["spec"]["validationActions"].as_array().into_iter().flatten().filter_map(|a| a.as_str().map(String::from)).collect();
        let fail_closed = p["spec"]["failurePolicy"] != "Ignore";
        let refuse = |msg: String, code: u16| -> Result<(), Refusal> {
            let text = format!("ValidatingAdmissionPolicy '{pname}' with binding '{bname}' denied request: {msg}");
            if actions.iter().any(|a| a == "Warn") {
                crate::api::warn_client(format!("Validation failed for ValidatingAdmissionPolicy '{pname}' with binding '{bname}': {msg}"));
            }
            // Not the message: a messageExpression may quote the object.
            debug!("validatingadmissionpolicy {pname} (binding {bname}): {op} {} {ns}/{name} failed a validation ({code}), actions {actions:?}", res.name);
            if actions.iter().any(|a| a == "Deny") { Err((code, text)) } else { Ok(()) }
        };
        let mut base = crate::cel::Vars::new();
        base.insert("object".into(), object.clone());
        base.insert("oldObject".into(), old.cloned().unwrap_or(Value::Null));
        base.insert("request".into(), request.clone());
        base.insert("namespaceObject".into(), if res.namespaced { json!({"metadata": {"name": ns, "labels": ns_labels}}) } else { Value::Null });
        base.insert("authorizer".into(), Value::Null);
        // The params: the objects the binding's paramRef names, of the policy's paramKind.
        let params: Vec<Value> = match (&p["spec"]["paramKind"], &b["spec"]["paramRef"]) {
            (kind, pref) if kind.is_object() && pref.is_object() => {
                let (av, k) = (s(&kind["apiVersion"]), s(&kind["kind"]));
                let Some(pres) = obj::all().find(|r| r.kind == k && r.gv() == av) else {
                    if fail_closed {
                        refuse(format!("failed to configure binding: paramKind {av}/{k} is not served"), 403)?;
                    }
                    continue;
                };
                let pns = if pres.namespaced { pref["namespace"].as_str().filter(|x| !x.is_empty()).unwrap_or(ns).to_string() } else { String::new() };
                let g = st.lock();
                let found: Vec<Value> = match pref["name"].as_str().filter(|x| !x.is_empty()) {
                    Some(n) => g.value(&obj::key(pres.store(), &pns, n)).into_iter().collect(),
                    None => {
                        let sel = &pref["selector"];
                        let prefix = if pns.is_empty() { format!("{}/", pres.store()) } else { format!("{}/{pns}/", pres.store()) };
                        g.list(&prefix).map(|(_, x)| x.value()).filter(|x| selector_matches(sel, &x["metadata"]["labels"])).collect()
                    }
                };
                drop(g);
                if found.is_empty() {
                    if pref["parameterNotFoundAction"] == "Allow" {
                        continue;
                    }
                    refuse("failed to configure binding: no params found for policy binding with `Deny` parameterNotFoundAction".into(), 403)?;
                    continue;
                }
                found
            }
            _ => vec![Value::Null],
        };
        'params: for param in params {
            let mut vars = base.clone();
            vars.insert("params".into(), param);
            for c in p["spec"]["matchConditions"].as_array().into_iter().flatten() {
                match crate::cel::compile(s(&c["expression"])).and_then(|e| crate::cel::test(&e, &vars)) {
                    Ok(true) => {}
                    Ok(false) => continue 'params,
                    Err(e) if fail_closed => {
                        refuse(format!("expression '{}' resulted in error: {e}", s(&c["expression"])), 403)?;
                        continue 'params;
                    }
                    Err(_) => continue 'params,
                }
            }
            // Variables, in order: each may use those before it.
            let mut variables = serde_json::Map::new();
            for v in p["spec"]["variables"].as_array().into_iter().flatten() {
                vars.insert("variables".into(), Value::Object(variables.clone()));
                let value = crate::cel::compile(s(&v["expression"])).and_then(|e| crate::cel::eval(&e, &vars)).unwrap_or(Value::Null);
                variables.insert(s(&v["name"]).to_string(), value);
            }
            vars.insert("variables".into(), Value::Object(variables));
            for v in p["spec"]["validations"].as_array().into_iter().flatten() {
                let expr = s(&v["expression"]);
                let code = match s(&v["reason"]) {
                    "Unauthorized" => 401,
                    "Forbidden" => 403,
                    "RequestEntityTooLarge" => 413,
                    _ => 422,
                };
                match crate::cel::compile(expr).and_then(|e| crate::cel::test(&e, &vars)) {
                    Ok(true) => {}
                    Ok(false) => {
                        let from_expr = v["messageExpression"].as_str().filter(|m| !m.is_empty())
                            .and_then(|m| crate::cel::compile(m).and_then(|e| crate::cel::eval(&e, &vars)).ok())
                            .and_then(|m| m.as_str().map(String::from)).filter(|m| !m.trim().is_empty());
                        let msg = from_expr.or_else(|| v["message"].as_str().filter(|m| !m.is_empty()).map(String::from))
                            .unwrap_or_else(|| format!("failed expression: {expr}"));
                        refuse(msg, code)?;
                    }
                    Err(e) if fail_closed => refuse(format!("expression '{expr}' resulted in error: {e}"), 403)?,
                    Err(_) => {}
                }
            }
        }
    }
    Ok(())
}

/// Whether a webhook, or any admission policy, may have something to say of such a request.
pub fn concerns(st: &Store, res: &Res, sub: &str, op: &str) -> bool {
    let hooks = ["mutatingwebhookconfigurations", "validatingwebhookconfigurations"];
    if st.any("mutatingadmissionpolicybindings") || st.any("validatingadmissionpolicybindings") {
        return true;
    }
    if !hooks.iter().any(|r| st.any(r)) {
        return false;
    }
    let g = st.lock();
    hooks.iter().any(|r| g.list(&format!("{r}/")).any(|(_, o)| o.value()["webhooks"].as_array().into_iter().flatten().any(|h| rule_matches(h, res, sub, op))))
}

/// The mutating webhooks, after the mutating policies; or the validating ones.
#[allow(clippy::too_many_arguments)]
fn hooks(st: &Store, res: &Res, sub: &str, op: &str, ns: &str, name: &str, object: Option<&mut Value>, old: Option<&Value>, dry: bool, mutating: bool) -> Result<(), Refusal> {
    let mut object = object;
    if let Some(o) = object.as_deref_mut().filter(|_| mutating) {
        mutating_policies(st, res, sub, op, ns, name, o, old, dry)?;
    }
    let configs = if mutating { "mutatingwebhookconfigurations" } else { "validatingwebhookconfigurations" };
    if !st.any(configs) {
        return Ok(());
    }
    let (hooks, ns_labels) = {
        let g = st.lock();
        let mut hooks = Vec::new();
        let mut configs: Vec<Value> = g.list(&format!("{configs}/")).map(|(_, o)| o.value()).collect();
        configs.sort_by(|a, b| s(&a["metadata"]["name"]).cmp(s(&b["metadata"]["name"])));
        for c in configs {
            for h in c["webhooks"].as_array().into_iter().flatten() {
                hooks.push(Hook { config: s(&c["metadata"]["name"]).to_string(), hook: h.clone(), mutating });
            }
        }
        if hooks.is_empty() {
            return Ok(());
        }
        let ns_labels = if res.store() == "namespaces" {
            object.as_deref().or(old).map(|o| o["metadata"]["labels"].clone()).unwrap_or(Value::Null)
        } else if res.namespaced {
            g.value(&obj::key("namespaces", "", ns)).map(|n| n["metadata"]["labels"].clone()).unwrap_or(Value::Null)
        } else {
            Value::Null
        };
        (hooks, ns_labels)
    };
    let kind = kind_of(res, sub, object.as_deref());
    for h in hooks {
        let w = &h.hook;
        if !rule_matches(w, res, sub, op) {
            continue;
        }
        if (res.namespaced || res.store() == "namespaces") && !selector_matches(&w["namespaceSelector"], &ns_labels) {
            continue;
        }
        let labels = object.as_deref().map(|o| o["metadata"]["labels"].clone()).filter(|l| !l.is_null()).or_else(|| old.map(|o| o["metadata"]["labels"].clone())).unwrap_or(Value::Null);
        if !selector_matches(&w["objectSelector"], &labels) {
            continue;
        }
        // matchConditions: CEL over the object, the old object and the request; all must hold.
        if let Some(conds) = w["matchConditions"].as_array().filter(|c| !c.is_empty()) {
            let mut vars = crate::cel::Vars::new();
            vars.insert("object".into(), object.as_deref().cloned().unwrap_or(Value::Null));
            vars.insert("oldObject".into(), old.cloned().unwrap_or(Value::Null));
            vars.insert("request".into(), json!({"kind": kind,
                "resource": {"group": res.group, "version": res.version, "resource": res.name}, "subResource": sub, "name": name, "namespace": ns,
                "operation": op, "userInfo": crate::api::request_user(), "dryRun": dry}));
            let mut matched = true;
            for c in conds {
                match crate::cel::compile(s(&c["expression"])).and_then(|e| crate::cel::test(&e, &vars)) {
                    Ok(true) => {}
                    Ok(false) => {
                        matched = false;
                        break;
                    }
                    Err(e) if w["failurePolicy"] == "Ignore" => {
                        warn!("webhook {} matchCondition {}: {e}; skipped by its failurePolicy", s(&w["name"]), s(&c["name"]));
                        matched = false;
                        break;
                    }
                    Err(e) => {
                        warn!("webhook {} matchCondition {}: {e}; {op} {} {ns}/{name} refused by its failurePolicy", s(&w["name"]), s(&c["name"]), res.name);
                        return Err((500, format!("Internal error occurred: failed calling webhook \"{}\": matchCondition {}: {e}", s(&w["name"]), s(&c["name"]))));
                    }
                }
            }
            if !matched {
                continue;
            }
        }
        let hook_name = s(&w["name"]).to_string();
        let failure = |e: String| -> Result<(), Refusal> {
            if w["failurePolicy"] == "Ignore" {
                warn!("webhook {hook_name} ({}): {e}; ignored by its failurePolicy", h.config);
                Ok(())
            } else {
                warn!("webhook {hook_name} ({}): {e}; {op} {} {ns}/{name} refused by its failurePolicy", h.config, res.name);
                Err((500, format!("Internal error occurred: failed calling webhook \"{hook_name}\": {e}")))
            }
        };
        // One that may act for real on a dry run is not called: the dry run is refused, whatever
        // the webhook's failurePolicy.
        if dry && !matches!(s(&w["sideEffects"]), "None" | "NoneOnDryRun") {
            if w["sideEffects"].is_null() {
                failure("Webhook SideEffects is nil".into())?;
                continue;
            }
            return Err((400, format!("admission webhook \"{hook_name}\" does not support dry run")));
        }
        let uid = util::uid();
        let mut options = json!({"apiVersion": "meta.k8s.io/v1", "kind": format!("{}{}Options", &op[..1], op[1..].to_ascii_lowercase())});
        if dry {
            options["dryRun"] = json!(["All"]);
        }
        let review = json!({"apiVersion": "admission.k8s.io/v1", "kind": "AdmissionReview", "request": {
            "uid": uid, "kind": kind,
            "resource": {"group": res.group, "version": res.version, "resource": res.name}, "subResource": sub,
            "requestKind": kind,
            "requestResource": {"group": res.group, "version": res.version, "resource": res.name}, "requestSubResource": sub,
            "name": name, "namespace": ns, "operation": op,
            "userInfo": crate::api::request_user(),
            "object": object.as_deref().cloned().unwrap_or(Value::Null), "oldObject": old.cloned().unwrap_or(Value::Null), "dryRun": dry,
            "options": options}});
        let began = std::time::Instant::now();
        let called = call(st, w, &review);
        trace!("webhook {hook_name} ({}): {op} {} {ns}/{name} answered in {}ms", h.config, res.name, began.elapsed().as_millis());
        let answer = match called {
            Ok(a) => a,
            Err(e) => {
                failure(e)?;
                continue;
            }
        };
        let resp = &answer["response"];
        if resp["uid"] != uid.as_str() {
            failure(format!("expected response.uid={uid:?}, got {}", resp["uid"]))?;
            continue;
        }
        if resp["allowed"] != true {
            let code = resp["status"]["code"].as_u64().filter(|c| *c >= 400).unwrap_or(403) as u16;
            // Its status's message, or else its reason, as the API server words it.
            let msg = [&resp["status"]["message"], &resp["status"]["reason"]].iter().find_map(|m| m.as_str().filter(|m| !m.is_empty()))
                .map(|m| format!(": {m}")).unwrap_or_default();
            debug!("webhook {hook_name} ({}): {op} {} {ns}/{name} denied ({code})", h.config, res.name);
            return Err((code, format!("admission webhook \"{hook_name}\" denied the request{msg}")));
        }
        if let (true, Some(patch)) = (h.mutating, resp["patch"].as_str()) {
            let ops = patch_ops(patch);
            let Some(obj) = object.as_deref_mut() else {
                // A delete: there is nothing to change.
                if ops.as_array().is_some_and(Vec::is_empty) {
                    continue;
                }
                return Err((500, format!("Internal error occurred: admission webhook \"{hook_name}\" attempted to modify the object, which is not supported for this operation")));
            };
            if let Err(e) = obj::json_patch(obj, &ops) {
                failure(format!("its patch does not apply: {e}"))?;
            } else {
                debug!("webhook {hook_name} ({}): {op} {} {ns}/{name} mutated, {} operations", h.config, res.name, ops.as_array().map_or(0, Vec::len));
                // What the patch added gets its defaults, as an object fresh from a client would.
                defaulted(res, op, obj).map_err(|e| (422u16, format!("{} is invalid after mutation by webhook \"{hook_name}\": {e}", res.kind)))?;
            }
        }
    }
    Ok(())
}

/// An object that admission changed, checked and with its defaults again; a subresource's own kind
/// (a Scale, an Eviction) has none. Those of a new object start its status over: not one that lives.
fn defaulted(res: &Res, op: &str, o: &mut Value) -> Result<(), String> {
    if o["kind"] != res.kind {
        return Ok(());
    }
    let status = (op != "CREATE").then(|| o.get("status").cloned());
    let out = obj::admit(res, o);
    match status {
        Some(Some(was)) => o["status"] = was,
        Some(None) => drop(o.as_object_mut().map(|m| m.remove("status"))),
        None => {}
    }
    out
}

/// The operations of a webhook's base64 patch. None, or `null`, is nothing to change (Knative's
/// webhooks answer so); what is not JSON is null, which is no patch and is refused.
fn patch_ops(patch: &str) -> Value {
    match util::unb64(patch) {
        Some(b) if b.trim_ascii().is_empty() || b.trim_ascii() == b"null" => serde_json::json!([]),
        Some(b) => serde_json::from_slice(&b).unwrap_or(Value::Null),
        None => Value::Null,
    }
}

/// MutatingAdmissionPolicies: for each binding, its policy when the request matches them both
/// (resource rules, namespace and object selectors, CEL match conditions), and its mutations in
/// order, CEL that gives an apply configuration (merged in) or a JSON patch.
#[allow(clippy::too_many_arguments)]
fn mutating_policies(st: &Store, res: &Res, sub: &str, op: &str, ns: &str, name: &str, o: &mut Value, old: Option<&Value>, dry: bool) -> Result<(), Refusal> {
    if !st.any("mutatingadmissionpolicybindings") {
        return Ok(());
    }
    let (bindings, policies, ns_labels) = {
        let g = st.lock();
        let b: Vec<Value> = g.list("mutatingadmissionpolicybindings/").map(|(_, o)| o.value()).collect();
        if b.is_empty() {
            return Ok(());
        }
        let p: Vec<Value> = g.list("mutatingadmissionpolicies/").map(|(_, o)| o.value()).collect();
        let l = g.value(&obj::key("namespaces", "", ns)).map(|n| n["metadata"]["labels"].clone()).unwrap_or(Value::Null);
        (b, p, l)
    };
    let request = json!({"kind": kind_of(res, sub, Some(o)),
        "resource": {"group": res.group, "version": res.version, "resource": res.name}, "subResource": sub, "name": name, "namespace": ns,
        "operation": op, "userInfo": crate::api::request_user(), "dryRun": dry});
    let matches = |m: &Value, o: &Value| -> bool {
        if m.is_null() {
            return true;
        }
        let rules = json!({"rules": m["resourceRules"]});
        (m["resourceRules"].is_null() || rule_matches(&rules, res, sub, op))
            && (!res.namespaced || selector_matches(&m["namespaceSelector"], &ns_labels))
            && selector_matches(&m["objectSelector"], &o["metadata"]["labels"])
    };
    for b in &bindings {
        let Some(p) = policies.iter().find(|p| p["metadata"]["name"] == b["spec"]["policyName"]) else { continue };
        if !matches(&p["spec"]["matchConstraints"], o) || !matches(&b["spec"]["matchResources"], o) || p["spec"]["matchConstraints"].is_null() {
            continue;
        }
        let mut vars = crate::cel::Vars::new();
        vars.insert("object".into(), o.clone());
        vars.insert("oldObject".into(), old.cloned().unwrap_or(Value::Null));
        vars.insert("request".into(), request.clone());
        vars.insert("namespaceObject".into(), json!({"metadata": {"name": ns, "labels": ns_labels}}));
        let fail_closed = p["spec"]["failurePolicy"] != "Ignore";
        let err = |e: String| -> Result<(), Refusal> {
            if fail_closed { Err((400, format!("policy '{}' with binding '{}' denied request: {e}", s(&p["metadata"]["name"]), s(&b["metadata"]["name"])))) } else { Ok(()) }
        };
        let mut matched = true;
        for c in p["spec"]["matchConditions"].as_array().into_iter().flatten() {
            match crate::cel::compile(s(&c["expression"])).and_then(|e| crate::cel::test(&e, &vars)) {
                Ok(true) => {}
                Ok(false) => matched = false,
                Err(e) => {
                    err(e)?;
                    matched = false;
                }
            }
        }
        if !matched {
            continue;
        }
        for m in p["spec"]["mutations"].as_array().into_iter().flatten() {
            vars.insert("object".into(), o.clone());
            let (expr, apply) = match s(&m["patchType"]) {
                "ApplyConfiguration" => (s(&m["applyConfiguration"]["expression"]), true),
                "JSONPatch" => (s(&m["jsonPatch"]["expression"]), false),
                other => {
                    err(format!("unsupported patchType {other:?}"))?;
                    continue;
                }
            };
            match crate::cel::compile(expr).and_then(|e| crate::cel::eval(&e, &vars)) {
                Ok(v) if apply => obj::merge(o, &v, false),
                Ok(v) => {
                    if let Err(e) = obj::json_patch(o, &v) {
                        err(e)?;
                    }
                }
                Err(e) => err(e)?,
            }
        }
        // What the mutation added gets its defaults.
        if let Err(e) = defaulted(res, op, o) {
            debug!("mutatingadmissionpolicy {}: {op} {} {ns}/{name}: not valid once mutated: {e}", s(&p["metadata"]["name"]), res.name);
        }
    }
    Ok(())
}

/// Custom resources from one version of their CRD to another: their apiVersion changed
/// (strategy None), or by the CRD's conversion webhook (a ConversionReview).
pub fn convert(st: &Store, group: &str, conversion: &Value, objects: Vec<Value>, desired: &str) -> Result<Vec<Value>, String> {
    let want = format!("{group}/{desired}");
    let (same, other): (Vec<Value>, Vec<Value>) = objects.into_iter().partition(|o| o["apiVersion"] == want.as_str());
    if other.is_empty() {
        return Ok(same);
    }
    if conversion["strategy"] != "Webhook" {
        return Ok(same.into_iter().chain(other.into_iter().map(|mut o| {
            o["apiVersion"] = json!(want);
            o
        })).collect());
    }
    let uid = util::uid();
    let n = other.len();
    let review = json!({"apiVersion": "apiextensions.k8s.io/v1", "kind": "ConversionReview",
        "request": {"uid": uid, "desiredAPIVersion": want, "objects": other}});
    let hook = json!({"clientConfig": conversion["webhook"]["clientConfig"], "timeoutSeconds": 10});
    let answer = call(st, &hook, &review).map_err(|e| {
        warn!("conversion webhook for {group}: {e}");
        format!("conversion webhook for {group}: {e}")
    })?;
    let resp = &answer["response"];
    if resp["result"]["status"] != "Success" {
        debug!("conversion webhook for {group}: {n} objects to {desired} not converted: {}", s(&resp["result"]["message"]));
        return Err(format!("conversion webhook for {group} failed: {}", s(&resp["result"]["message"])));
    }
    let converted: Vec<Value> = resp["convertedObjects"].as_array().cloned().unwrap_or_default();
    if converted.len() != n {
        return Err(format!("conversion webhook for {group} returned {} objects, expected {n}", converted.len()));
    }
    Ok(same.into_iter().chain(converted).collect())
}

/// Sends the review to the webhook's service (one ready endpoint) or URL.
fn call(st: &Store, w: &Value, review: &Value) -> Result<Value, String> {
    let cc = &w["clientConfig"];
    let ca = cc["caBundle"].as_str().and_then(util::unb64).unwrap_or_default();
    let timeout = Duration::from_secs(w["timeoutSeconds"].as_u64().unwrap_or(10).clamp(1, 30));
    let (addr, server_name, path) = if cc["service"].is_object() {
        let svc = &cc["service"];
        let (ns, name) = (s(&svc["namespace"]), s(&svc["name"]));
        let port = svc["port"].as_u64().unwrap_or(443);
        let (addr, server_name) = service_target(st, ns, name, port)?;
        let path = svc["path"].as_str().filter(|p| !p.is_empty()).unwrap_or("/").to_string();
        (addr, server_name, path)
    } else {
        let url = crate::client::Url::parse(s(&cc["url"])).map_err(|e| e.to_string())?;
        let addr = std::net::ToSocketAddrs::to_socket_addrs(&(url.host.as_str(), url.port)).map_err(|e| e.to_string())?.next().ok_or("the webhook's host has no address")?;
        (addr, url.host.clone(), url.path.clone())
    };
    call_at(addr, &server_name, &path, &ca, timeout, review)
}

/// A service's port as one of its ready endpoints, and the name its certificate is for
/// (`name.namespace.svc`): where the API server calls webhooks and extension API servers.
pub fn service_target(st: &Store, ns: &str, name: &str, port: u64) -> Result<(std::net::SocketAddr, String), String> {
    {
        let g = st.lock();
        let sv = g.value(&obj::key("services", ns, name)).ok_or(format!("service \"{ns}/{name}\" not found"))?;
        let sp = sv["spec"]["ports"].as_array().into_iter().flatten().find(|p| p["port"].as_u64() == Some(port)).cloned().ok_or(format!("service {ns}/{name} has no port {port}"))?;
        let ep = g.value(&obj::key("endpoints", ns, name)).unwrap_or(Value::Null);
        let mut target = None;
        for sub in ep["subsets"].as_array().into_iter().flatten() {
            let Some(ip) = sub["addresses"].as_array().and_then(|a| a.first()).and_then(|a| a["ip"].as_str()) else { continue };
            let p = sub["ports"].as_array().into_iter().flatten().find(|p| p["name"] == sp["name"] || sub["ports"].as_array().map_or(0, Vec::len) == 1)
                .and_then(|p| p["port"].as_u64());
            if let Some(p) = p {
                target = Some(format!("{ip}:{p}"));
                break;
            }
        }
        let target = target.ok_or(format!("no endpoints available for service \"{name}\""))?;
        Ok((target.parse::<std::net::SocketAddr>().map_err(|e| e.to_string())?, format!("{name}.{ns}.svc")))
    }
}

fn call_at(addr: std::net::SocketAddr, server_name: &str, path: &str, ca: &[u8], timeout: Duration, review: &Value) -> Result<Value, String> {
    let (code, body) = crate::client::post_once(addr, &server_name, &ca, &path, review.to_string().as_bytes(), timeout).map_err(|e| {
        // A webhook slower than its timeout, in the API server's words.
        if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) {
            format!("failed to call webhook: Post \"https://{server_name}:{}{path}?timeout={}s\": context deadline exceeded", addr.port(), timeout.as_secs())
        } else {
            format!("failed to call webhook: {e}")
        }
    })?;
    if !(200..300).contains(&code) {
        return Err(format!("the webhook answered {code}"));
    }
    serde_json::from_slice(&body).map_err(|e| format!("the webhook's answer is not an AdmissionReview: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_null_patch_changes_nothing() {
        let apply = |p: &str| {
            let mut o = serde_json::json!({"a": 1});
            obj::json_patch(&mut o, &patch_ops(p)).map(|_| o)
        };
        let same = Ok(serde_json::json!({"a": 1}));
        assert_eq!((apply("bnVsbA=="), apply(""), apply("W10=")), (same.clone(), same.clone(), same)); // null, nothing, []
        assert_eq!(apply("W3sib3AiOiJhZGQiLCJwYXRoIjoiL2IiLCJ2YWx1ZSI6Mn1d"), Ok(serde_json::json!({"a": 1, "b": 2})));
        assert!(apply("e30=").is_err() && apply("bm90IGpzb24=").is_err() && apply("!").is_err()); // {}, not JSON, not base64
    }

    #[test]
    fn rules() {
        let pods = obj::res("pods");
        let hook = json!({"rules": [{"operations": ["CREATE"], "apiGroups": [""], "apiVersions": ["v1"], "resources": ["pods"]}]});
        assert!(rule_matches(&hook, pods, "", "CREATE"));
        assert!(!rule_matches(&hook, pods, "", "UPDATE"));
        assert!(!rule_matches(&hook, pods, "status", "CREATE"));
        let any = json!({"rules": [{"operations": ["*"], "apiGroups": ["*"], "apiVersions": ["*"], "resources": ["*/*"], "scope": "Namespaced"}]});
        assert!(rule_matches(&any, pods, "status", "UPDATE"));
        assert!(!rule_matches(&any, obj::res("nodes"), "", "CREATE"));
        assert!(selector_matches(&json!({"matchLabels": {"a": "b"}}), &json!({"a": "b"})));
        assert!(!selector_matches(&json!({"matchExpressions": [{"key": "x", "operator": "Exists"}]}), &json!({})));
    }
}
