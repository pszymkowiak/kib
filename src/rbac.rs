//! RBAC: what a user may do, decided by the Roles, ClusterRoles and their bindings of
//! rbac.authorization.k8s.io, as kube-apiserver's RBAC authorizer decides it, with its
//! bootstrap policy (cluster-admin for system:masters, discovery for everyone, the
//! aggregated admin, edit and view roles...). Members of system:masters may do all. A node is
//! first asked of the Node authorizer (nodeauth.rs), then of RBAC as anyone.

use crate::obj;
use crate::store::Inner;
use serde_json::{json, Value};

/// What a request asks to do: a verb on a resource, or on a path outside the API's resources.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Attrs {
    pub verb: String,
    pub group: String,
    pub resource: String,
    pub sub: String,
    pub name: String,
    pub ns: String,
    /// The path of a non-resource request (discovery, /healthz, /version...).
    pub path: Option<String>,
    /// The node a list or a watch of pods is limited to (`fieldSelector=spec.nodeName=...`).
    pub on: String,
    /// Pods or namespaces asked for as network policies need them, no more of them (podview.rs):
    /// not by a field, which would tell what the view does not.
    pub network_view: bool,
}

/// The attributes of a request, as kube-apiserver's RequestInfoFactory reads them.
pub fn attrs(method: &str, path: &str, q: &dyn Fn(&str) -> Option<String>) -> Attrs {
    let seg: Vec<&str> = path.split('/').filter(|x| !x.is_empty()).collect();
    let lower = method.to_ascii_lowercase();
    let non_resource = || Attrs { verb: if lower == "head" { "get".into() } else { lower.clone() }, path: Some(path.to_string()), ..Attrs::default() };
    let (group, mut rest) = match seg.as_slice() {
        ["api", _, rest @ ..] if !rest.is_empty() => ("", rest),
        ["apis", g, _, rest @ ..] if !rest.is_empty() => (*g, rest),
        _ => return non_resource(),
    };
    let mut watch = false;
    if rest.first() == Some(&"watch") {
        watch = true;
        rest = &rest[1..];
    }
    let mut a = Attrs { group: group.into(), ..Attrs::default() };
    if rest.first() == Some(&"namespaces") && rest.len() > 1 {
        a.ns = rest[1].to_string();
        if rest.len() > 2 && !matches!(rest[2], "status" | "finalize") {
            rest = &rest[2..];
        }
    }
    a.resource = rest.first().map_or(String::new(), |r| r.to_string());
    a.name = rest.get(1).map_or(String::new(), |r| r.to_string());
    a.sub = rest.get(2).map_or(String::new(), |r| r.to_string());
    if a.resource.is_empty() {
        return non_resource();
    }
    watch = watch || q("watch").is_some_and(|w| w == "true" || w == "1");
    a.verb = match method {
        "GET" | "HEAD" if watch => "watch",
        "GET" | "HEAD" if a.name.is_empty() => "list",
        "GET" | "HEAD" => "get",
        "POST" => "create",
        "PUT" => "update",
        "PATCH" => "patch",
        "DELETE" if a.name.is_empty() => "deletecollection",
        "DELETE" => "delete",
        m => return Attrs { verb: m.to_ascii_lowercase(), ..a },
    }
    .into();
    a.network_view = matches!(a.resource.as_str(), "pods" | "namespaces") && q(crate::podview::PARAMETER).is_some_and(|v| v == crate::podview::NETWORK) && q("fieldSelector").is_none();
    // A list or watch of one object by name, through a field selector, is about that name.
    if a.name.is_empty() && matches!(a.verb.as_str(), "list" | "watch") {
        for (k, v, eq) in q("fieldSelector").map(|f| obj::parse_fields(&f)).unwrap_or_default() {
            match k.as_str() {
                "metadata.name" if eq && a.name.is_empty() => a.name = v,
                "spec.nodeName" if eq && a.on.is_empty() => a.on = v,
                _ => {}
            }
        }
    }
    a
}

/// A user's name and groups.
pub struct User<'a> {
    pub name: &'a str,
    pub groups: Vec<&'a str>,
}

impl<'a> User<'a> {
    pub fn of(v: &'a Value) -> User<'a> {
        User { name: v["username"].as_str().unwrap_or(""), groups: v["groups"].as_array().into_iter().flatten().filter_map(|g| g.as_str()).collect() }
    }
}


/// `superuser`, of a userInfo as it is: asked first on every request, before anything is made.
pub fn masters(user: &Value) -> bool {
    user["groups"].as_array().is_some_and(|g| g.iter().any(|x| x == "system:masters"))
}

fn has(list: &Value, want: &str) -> bool {
    list.as_array().into_iter().flatten().any(|x| x == "*" || x == want)
}

/// Whether a rule allows the attributes, as rbac's RuleAllows.
pub fn rule_allows(rule: &Value, a: &Attrs) -> bool {
    if !has(&rule["verbs"], &a.verb) {
        return false;
    }
    if let Some(path) = &a.path {
        return rule["nonResourceURLs"].as_array().into_iter().flatten().filter_map(|u| u.as_str()).any(|u| {
            u == "*" || u == path || u.strip_suffix('*').is_some_and(|p| path.starts_with(p))
        });
    }
    if !has(&rule["apiGroups"], &a.group) {
        return false;
    }
    // `resource`, or `resource/subresource`.
    let combined = |r: &str| if a.sub.is_empty() { r == a.resource } else { r.strip_prefix(a.resource.as_str()).and_then(|x| x.strip_prefix('/')) == Some(a.sub.as_str()) };
    let resource = rule["resources"].as_array().into_iter().flatten().filter_map(|r| r.as_str()).any(|r| {
        r == "*" || combined(r) || (!a.sub.is_empty() && r.strip_prefix("*/") == Some(&a.sub))
    });
    if !resource {
        return false;
    }
    let names = rule["resourceNames"].as_array().map_or(&[][..], |v| v.as_slice());
    names.is_empty() || names.iter().any(|n| n == a.name.as_str())
}

/// Whether a binding's subject is the user.
fn subject_is(sub: &Value, binding_ns: &str, u: &User) -> bool {
    let name = sub["name"].as_str().unwrap_or("");
    match sub["kind"].as_str().unwrap_or("") {
        "User" => name == u.name,
        "Group" => u.groups.contains(&name),
        "ServiceAccount" => {
            let ns = sub["namespace"].as_str().filter(|n| !n.is_empty()).unwrap_or(binding_ns);
            // system:serviceaccount:<ns>:<name>
            u.name.strip_prefix("system:serviceaccount:").and_then(|x| x.strip_prefix(ns)).and_then(|x| x.strip_prefix(':')) == Some(name)
        }
        _ => false,
    }
}

fn describe(sub: &Value, binding_ns: &str) -> String {
    let kind = sub["kind"].as_str().unwrap_or("");
    let name = sub["name"].as_str().unwrap_or("");
    if kind == "ServiceAccount" {
        let ns = sub["namespace"].as_str().filter(|n| !n.is_empty()).unwrap_or(binding_ns);
        format!("{kind} \"{name}/{ns}\"")
    } else {
        format!("{kind} \"{name}\"")
    }
}

/// The rules bound to the user, each with the words of the binding that grants it: those of
/// the cluster's bindings, then those of the namespace's (resource rules only there).
/// Bindings and roles are read as the store keeps them parsed (`Obj::tree`): nothing is
/// parsed or copied here, under the store's lock, for a request.
pub fn rules_of(g: &Inner, u: &User, ns: &str, mut each: impl FnMut(&Value, &dyn Fn() -> String) -> bool) {
    static NONE: Value = Value::Null;
    let role_rules = |kind: &str, ns: &str, name: &str| -> &Value {
        let k = if kind == "Role" { obj::key("roles", ns, name) } else { obj::key("clusterroles", "", name) };
        g.get(&k).map_or(&NONE, |o| &o.tree()["rules"])
    };
    for (_, b) in g.list("clusterrolebindings/") {
        let b = b.tree();
        let Some(sub) = b["subjects"].as_array().into_iter().flatten().find(|s| subject_is(s, "", u)) else { continue };
        if b["roleRef"]["kind"] != "ClusterRole" {
            continue;
        }
        let role = b["roleRef"]["name"].as_str().unwrap_or("");
        let why = || format!("RBAC: allowed by ClusterRoleBinding \"{}\" of ClusterRole \"{role}\" to {}", b["metadata"]["name"].as_str().unwrap_or(""), describe(sub, ""));
        for r in role_rules("ClusterRole", "", role).as_array().into_iter().flatten() {
            if each(r, &why) {
                return;
            }
        }
    }
    if ns.is_empty() {
        return;
    }
    let prefix = format!("rolebindings/{ns}/");
    for (_, b) in g.list(&prefix) {
        let b = b.tree();
        let Some(sub) = b["subjects"].as_array().into_iter().flatten().find(|s| subject_is(s, ns, u)) else { continue };
        let (kind, role) = (b["roleRef"]["kind"].as_str().unwrap_or(""), b["roleRef"]["name"].as_str().unwrap_or(""));
        let why = || format!("RBAC: allowed by RoleBinding \"{}/{ns}\" of {kind} \"{role}\" to {}", b["metadata"]["name"].as_str().unwrap_or(""), describe(sub, ns));
        for r in role_rules(kind, ns, role).as_array().into_iter().flatten() {
            if r["nonResourceURLs"].is_array() && !r["resources"].is_array() {
                continue;
            }
            if each(r, &why) {
                return;
            }
        }
    }
}

/// Whether the user may do it: Ok with the reason, or Err.
pub fn authorize(g: &Inner, user: &Value, a: &Attrs) -> Result<String, ()> {
    if masters(user) || crate::nodeauth::name(user).is_some_and(|node| crate::nodeauth::allows(g, node, a)) {
        return Ok(String::new());
    }
    let u = User::of(user);
    let mut why = None;
    let ns = if a.path.is_some() { "" } else { a.ns.as_str() };
    rules_of(g, &u, ns, |r, w| {
        let ok = rule_allows(r, a);
        if ok {
            why = Some(w());
        }
        ok
    });
    why.ok_or(())
}

/// The message of a 403, in kube-apiserver's words.
pub fn forbidden(user: &Value, a: &Attrs) -> String {
    let who = user["username"].as_str().unwrap_or("");
    if let Some(p) = &a.path {
        return format!("forbidden: User \"{who}\" cannot {} path \"{p}\"", a.verb);
    }
    let res = if a.sub.is_empty() { a.resource.clone() } else { format!("{}/{}", a.resource, a.sub) };
    let what = if a.name.is_empty() { format!("{} is forbidden", a.resource) } else { format!("{} \"{}\" is forbidden", a.resource, a.name) };
    let scope = if a.ns.is_empty() { "at the cluster scope".to_string() } else { format!("in the namespace \"{}\"", a.ns) };
    format!("{what}: User \"{who}\" cannot {} resource \"{res}\" in API group \"{}\" {scope}", a.verb, a.group)
}

/// The rules a SelfSubjectRulesReview lists for the user in a namespace.
pub fn rules_review(g: &Inner, user: &Value, ns: &str) -> Value {
    let u = User::of(user);
    let (mut res, mut non) = (Vec::new(), Vec::new());
    rules_of(g, &u, ns, |r, _| {
        if r["nonResourceURLs"].is_array() {
            non.push(json!({"verbs": r["verbs"], "nonResourceURLs": r["nonResourceURLs"]}));
        } else {
            let mut x = json!({"verbs": r["verbs"], "apiGroups": r["apiGroups"], "resources": r["resources"]});
            if r["resourceNames"].is_array() {
                x["resourceNames"] = r["resourceNames"].clone();
            }
            res.push(x);
        }
        false
    });
    json!({"resourceRules": res, "nonResourceRules": non, "incomplete": false})
}

/// A SubjectAccessReview's spec, answered.
pub fn access_review(g: &Inner, spec: &Value, user: &Value) -> Value {
    let a = if let Some(r) = spec["resourceAttributes"].as_object() {
        let f = |k: &str| r.get(k).and_then(|v| v.as_str()).unwrap_or("").to_string();
        Attrs { verb: f("verb"), group: f("group"), resource: f("resource"), sub: f("subresource"), name: f("name"), ns: f("namespace"), ..Attrs::default() }
    } else {
        let r = &spec["nonResourceAttributes"];
        Attrs { verb: r["verb"].as_str().unwrap_or("").into(), path: Some(r["path"].as_str().unwrap_or("").into()), ..Attrs::default() }
    };
    match authorize(g, user, &a) {
        Ok(why) if why.is_empty() => json!({"allowed": true}),
        Ok(why) => json!({"allowed": true, "reason": why}),
        Err(()) => json!({"allowed": false}),
    }
}

/// Whether a role's rules are all within what the user may do in the namespace (the escalation
/// check of creating a role or binding one).
pub fn covers(g: &Inner, user: &Value, ns: &str, rules: &Value) -> Result<(), String> {
    if masters(user) {
        return Ok(());
    }
    let u = User::of(user);
    let mut held = Vec::new();
    rules_of(g, &u, ns, |r, _| {
        held.push(r.clone());
        false
    });
    let list = |v: &Value| -> Vec<String> { v.as_array().into_iter().flatten().filter_map(|x| x.as_str().map(String::from)).collect() };
    for r in rules.as_array().into_iter().flatten() {
        let urls = list(&r["nonResourceURLs"]);
        for verb in list(&r["verbs"]) {
            if !urls.is_empty() {
                for p in &urls {
                    let wider = |u: &str| u == "*" || u == p || u.strip_suffix('*').is_some_and(|x| p.starts_with(x));
                    if !held.iter().any(|h| has(&h["verbs"], &verb) && (verb != "*" || has(&h["verbs"], "*")) && list(&h["nonResourceURLs"]).iter().any(|u| wider(u))) {
                        return Err(format!("{r}"));
                    }
                }
                continue;
            }
            let names = list(&r["resourceNames"]);
            let names = if names.is_empty() { vec![String::new()] } else { names };
            for group in list(&r["apiGroups"]) {
                for res in list(&r["resources"]) {
                    let (resource, sub) = res.split_once('/').map_or((res.clone(), String::new()), |(a, b)| (a.into(), b.into()));
                    for name in &names {
                        let a = Attrs { verb: verb.clone(), group: group.clone(), resource: resource.clone(), sub: sub.clone(), name: name.clone(), ns: ns.into(), ..Attrs::default() };
                        let wide = |h: &Value| {
                            // A wildcard asked for needs a wildcard held.
                            (verb != "*" || has(&h["verbs"], "*")) && (group != "*" || has(&h["apiGroups"], "*")) && (resource != "*" || has(&h["resources"], "*"))
                                && (!name.is_empty() || h["resourceNames"].as_array().map_or(true, |n| n.is_empty()))
                        };
                        if !held.iter().any(|h| wide(h) && rule_allows(h, &a)) {
                            return Err(format!("{r}"));
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

/// The rules of the ClusterRoles an aggregated one selects, put in its rules where they differ.
pub fn aggregate(g: &mut Inner) {
    let roles: Vec<Value> = g.list("clusterroles/").map(|(_, o)| o.value()).collect();
    for r in &roles {
        let Some(sels) = r["aggregationRule"]["clusterRoleSelectors"].as_array() else { continue };
        let reqs: Vec<Vec<obj::Req>> = sels.iter().filter_map(obj::selector_reqs).collect();
        let mut rules: Vec<Value> = Vec::new();
        for o in &roles {
            if o["metadata"]["name"] == r["metadata"]["name"] || !reqs.iter().any(|q| !q.is_empty() && obj::labels_match(o, q)) {
                continue;
            }
            for rule in o["rules"].as_array().into_iter().flatten() {
                if !rules.contains(rule) {
                    rules.push(rule.clone());
                }
            }
        }
        let now = json!(rules);
        if r["rules"] != now && !(now == json!([]) && r["rules"].is_null()) {
            let mut r = r.clone();
            r["rules"] = now;
            let k = obj::key("clusterroles", "", r["metadata"]["name"].as_str().unwrap_or(""));
            g.put(&k, r);
        }
    }
}

fn rule(groups: &[&str], resources: &[&str], verbs: &[&str]) -> Value {
    json!({"apiGroups": groups, "resources": resources, "verbs": verbs})
}

fn urls(urls: &[&str], verbs: &[&str]) -> Value {
    json!({"nonResourceURLs": urls, "verbs": verbs})
}

const READ: &[&str] = &["get", "list", "watch"];
const WRITE: &[&str] = &["create", "delete", "deletecollection", "patch", "update"];

/// The ClusterRoles of kube-apiserver's bootstrap policy, with the bindings it makes of them.
fn bootstrap_roles() -> (Vec<(String, Value)>, Vec<(&'static str, &'static str, Vec<Value>)>) {
    let g = |n: &str| json!({"apiGroup": "rbac.authorization.k8s.io", "kind": "Group", "name": n});
    let view = vec![
        rule(&[""], &["configmaps", "endpoints", "persistentvolumeclaims", "persistentvolumeclaims/status", "pods", "replicationcontrollers", "replicationcontrollers/scale",
            "serviceaccounts", "services", "services/status"], READ),
        rule(&[""], &["bindings", "events", "limitranges", "namespaces/status", "pods/log", "pods/status", "replicationcontrollers/status", "resourcequotas", "resourcequotas/status"], READ),
        rule(&[""], &["namespaces"], READ),
        rule(&["discovery.k8s.io"], &["endpointslices"], READ),
        rule(&["apps"], &["controllerrevisions", "daemonsets", "daemonsets/status", "deployments", "deployments/scale", "deployments/status", "replicasets", "replicasets/scale",
            "replicasets/status", "statefulsets", "statefulsets/scale", "statefulsets/status"], READ),
        rule(&["autoscaling"], &["horizontalpodautoscalers", "horizontalpodautoscalers/status"], READ),
        rule(&["batch"], &["cronjobs", "cronjobs/status", "jobs", "jobs/status"], READ),
        rule(&["policy"], &["poddisruptionbudgets", "poddisruptionbudgets/status"], READ),
        rule(&["networking.k8s.io"], &["ingresses", "ingresses/status", "networkpolicies"], READ),
    ];
    let edit = vec![
        rule(&[""], &["pods/attach", "pods/exec", "pods/portforward", "pods/proxy", "secrets", "services/proxy"], READ),
        rule(&[""], &["serviceaccounts"], &["impersonate"]),
        rule(&[""], &["pods", "pods/attach", "pods/exec", "pods/portforward", "pods/proxy"], &["create", "delete", "deletecollection", "patch", "update"]),
        rule(&[""], &["pods/eviction"], &["create"]),
        rule(&[""], &["configmaps", "events", "persistentvolumeclaims", "replicationcontrollers", "replicationcontrollers/scale", "secrets", "serviceaccounts", "services", "services/proxy"], WRITE),
        rule(&[""], &["serviceaccounts/token"], &["create"]),
        rule(&["apps"], &["daemonsets", "deployments", "deployments/rollback", "deployments/scale", "replicasets", "replicasets/scale", "statefulsets", "statefulsets/scale"], WRITE),
        rule(&["autoscaling"], &["horizontalpodautoscalers"], WRITE),
        rule(&["batch"], &["cronjobs", "jobs"], WRITE),
        rule(&["networking.k8s.io"], &["ingresses", "networkpolicies"], WRITE),
        rule(&["policy"], &["poddisruptionbudgets"], WRITE),
        rule(&["discovery.k8s.io"], &["endpointslices"], WRITE),
        rule(&["coordination.k8s.io"], &["leases"], &["create", "delete", "deletecollection", "get", "list", "patch", "update", "watch"]),
    ];
    let admin = vec![
        rule(&["authorization.k8s.io"], &["localsubjectaccessreviews"], &["create"]),
        rule(&["rbac.authorization.k8s.io"], &["rolebindings", "roles"], &["create", "delete", "deletecollection", "get", "list", "patch", "update", "watch"]),
    ];
    let label = |k: &str| json!({"kubernetes.io/bootstrapping": "rbac-defaults", k: "true"});
    let mut roles = vec![
        ("cluster-admin".into(), json!({"rules": [rule(&["*"], &["*"], &["*"]), urls(&["*"], &["*"])]})),
        ("system:discovery".into(), json!({"rules": [urls(&["/api", "/api/*", "/apis", "/apis/*", "/healthz", "/livez", "/openapi", "/openapi/*", "/readyz", "/version", "/version/"], &["get"])]})),
        ("system:public-info-viewer".into(), json!({"rules": [urls(&["/healthz", "/livez", "/readyz", "/version", "/version/"], &["get"])]})),
        ("system:basic-user".into(), json!({"rules": [rule(&["authorization.k8s.io"], &["selfsubjectaccessreviews", "selfsubjectrulesreviews"], &["create"]),
            rule(&["authentication.k8s.io"], &["selfsubjectreviews"], &["create"])]})),
        // A join key's, and which certificates are approved by themselves (src/join.rs).
        ("system:node-bootstrapper".into(), json!({"rules": [rule(&["certificates.k8s.io"], &["certificatesigningrequests"], &["create", "get", "list", "watch"])]})),
        ("system:certificates.k8s.io:certificatesigningrequests:nodeclient".into(), json!({"rules": [rule(&["certificates.k8s.io"], &["certificatesigningrequests/nodeclient"], &["create"])]})),
        ("system:certificates.k8s.io:certificatesigningrequests:selfnodeclient".into(), json!({"rules": [rule(&["certificates.k8s.io"], &["certificatesigningrequests/selfnodeclient"], &["create"])]})),
        ("system:service-account-issuer-discovery".into(), json!({"rules": [urls(&["/.well-known/openid-configuration", "/.well-known/openid-configuration/", "/openid/v1/jwks", "/openid/v1/jwks/"], &["get"])]})),
        ("system:monitoring".into(), json!({"rules": [urls(&["/healthz", "/healthz/*", "/livez", "/livez/*", "/metrics", "/metrics/slis", "/readyz", "/readyz/*"], &["get"])]})),
        ("system:auth-delegator".into(), json!({"rules": [rule(&["authentication.k8s.io"], &["tokenreviews"], &["create"]), rule(&["authorization.k8s.io"], &["subjectaccessreviews"], &["create"])]})),
        ("system:aggregate-to-view".into(), json!({"metadata": {"labels": label("rbac.authorization.k8s.io/aggregate-to-view")}, "rules": view})),
        ("system:aggregate-to-edit".into(), json!({"metadata": {"labels": label("rbac.authorization.k8s.io/aggregate-to-edit")}, "rules": edit})),
        ("system:aggregate-to-admin".into(), json!({"metadata": {"labels": label("rbac.authorization.k8s.io/aggregate-to-admin")}, "rules": admin})),
    ];
    // admin, edit and view, aggregated: edit into admin, view into both.
    for (name, into) in [("admin", &[][..]), ("edit", &["admin"][..]), ("view", &["admin", "edit"][..])] {
        let mut labels = json!({"kubernetes.io/bootstrapping": "rbac-defaults"});
        for t in into {
            labels[format!("rbac.authorization.k8s.io/aggregate-to-{t}")] = json!("true");
        }
        roles.push((name.into(), json!({"metadata": {"labels": labels},
            "aggregationRule": {"clusterRoleSelectors": [{"matchLabels": {format!("rbac.authorization.k8s.io/aggregate-to-{name}"): "true"}}]}})));
    }
    let bindings = vec![
        ("cluster-admin", "cluster-admin", vec![g("system:masters")]),
        ("system:discovery", "system:discovery", vec![g("system:authenticated")]),
        ("system:basic-user", "system:basic-user", vec![g("system:authenticated")]),
        ("system:public-info-viewer", "system:public-info-viewer", vec![g("system:authenticated"), g("system:unauthenticated")]),
        ("system:service-account-issuer-discovery", "system:service-account-issuer-discovery", vec![g("system:serviceaccounts")]),
        ("system:monitoring", "system:monitoring", vec![g("system:monitoring")]),
        // Joining, as kubeadm binds it: a join key asks for a node's certificate, which is
        // approved for it, and for the node itself when it renews it (join.rs).
        ("kib:node-bootstrapper", "system:node-bootstrapper", vec![g(crate::join::GROUP)]),
        ("kib:node-autoapprove-bootstrap", "system:certificates.k8s.io:certificatesigningrequests:nodeclient", vec![g(crate::join::GROUP)]),
        ("kib:node-autoapprove-certificate-rotation", "system:certificates.k8s.io:certificatesigningrequests:selfnodeclient", vec![g(crate::nodeauth::GROUP)]),
    ];
    (roles, bindings)
}

/// The bootstrap policy, created where missing (kube-apiserver's rbac/bootstrap-roles hook).
pub fn bootstrap(g: &mut Inner) {
    let meta = |name: &str, extra: &Value| {
        let mut m = json!({"name": name, "labels": {"kubernetes.io/bootstrapping": "rbac-defaults"}, "annotations": {"rbac.authorization.kubernetes.io/autoupdate": "true"}});
        if let Some(l) = extra["labels"].as_object() {
            for (k, v) in l {
                m["labels"][k] = v.clone();
            }
        }
        m
    };
    let (roles, bindings) = bootstrap_roles();
    for (name, mut r) in roles {
        if g.contains(&obj::key("clusterroles", "", &name)) {
            continue;
        }
        r["metadata"] = meta(&name, &r["metadata"]);
        let _ = crate::api::create(g, obj::res("clusterroles"), "", r);
    }
    for (name, role, subjects) in bindings {
        if g.contains(&obj::key("clusterrolebindings", "", name)) {
            continue;
        }
        let b = json!({"metadata": meta(name, &Value::Null), "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": role}, "subjects": subjects});
        let _ = crate::api::create(g, obj::res("clusterrolebindings"), "", b);
    }
    // Reading the authentication ConfigMap, for extension API servers.
    if !g.contains("roles/kube-system/extension-apiserver-authentication-reader") {
        let r = json!({"metadata": meta("extension-apiserver-authentication-reader", &Value::Null),
            "rules": [{"apiGroups": [""], "resources": ["configmaps"], "resourceNames": ["extension-apiserver-authentication"], "verbs": READ}]});
        let _ = crate::api::create(g, obj::res("roles"), "kube-system", r);
    }
    aggregate(g);
}

/// Impersonation headers, applied: the user the request acts as, once the requester was found
/// allowed to impersonate each part of it.
pub fn impersonate(g: &Inner, requester: &Value, user: &str, groups: &[String], uid: &str, extra: &[(String, String)]) -> Result<Value, String> {
    let check = |a: Attrs| authorize(g, requester, &a).map_err(|_| forbidden(requester, &a));
    let imp = |group: &str, resource: &str, name: &str, ns: &str| Attrs { verb: "impersonate".into(), group: group.into(), resource: resource.into(), name: name.into(), ns: ns.into(), ..Attrs::default() };
    let sa = user.strip_prefix("system:serviceaccount:").and_then(|r| r.split_once(':'));
    match sa {
        Some((ns, name)) => check(imp("", "serviceaccounts", name, ns))?,
        None => check(imp("", "users", user, ""))?,
    };
    for gr in groups {
        check(imp("", "groups", gr, ""))?;
    }
    if !uid.is_empty() {
        check(imp("authentication.k8s.io", "uids", uid, ""))?;
    }
    let mut ex = json!({});
    for (k, v) in extra {
        check(Attrs { sub: k.clone(), ..imp("authentication.k8s.io", "userextras", v, "") })?;
        match ex[k].as_array_mut() {
            Some(a) => a.push(json!(v)),
            None => ex[k] = json!([v]),
        }
    }
    let mut gs: Vec<String> = groups.to_vec();
    if let (Some((ns, _)), true) = (sa, groups.is_empty()) {
        gs.push("system:serviceaccounts".into());
        gs.push(format!("system:serviceaccounts:{ns}"));
    }
    if user != "system:anonymous" && !gs.iter().any(|x| x == "system:authenticated") {
        gs.push("system:authenticated".into());
    }
    let mut u = json!({"username": user, "groups": gs});
    if !uid.is_empty() {
        u["uid"] = json!(uid);
    }
    if !extra.is_empty() {
        u["extra"] = ex;
    }
    Ok(u)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a(method: &str, path: &str, q: &str) -> Attrs {
        let q = q.to_string();
        attrs(method, path, &move |k: &str| q.split('&').find_map(|p| p.split_once('=').filter(|(x, _)| *x == k).map(|(_, v)| v.to_string())))
    }

    /// A store with the bootstrap policy, aggregated, and a namespace with bindings of its own.
    fn cluster() -> (std::sync::Arc<crate::store::Store>, std::path::PathBuf) {
        let d = std::env::temp_dir().join(format!("kib-rbac-{}", crate::util::hex(&crate::util::random(6))));
        let st = crate::store::Store::open(&d, None).unwrap();
        st.write(|g| {
            for ns in ["default", "kube-system", "e2e"] {
                crate::api::create(g, obj::res("namespaces"), "", json!({"metadata": {"name": ns}})).unwrap();
            }
            bootstrap(g);
            // As the controller does until nothing moves: view into edit, edit into admin.
            aggregate(g);
            aggregate(g);
            let role = |kind: &str, name: &str| json!({"apiGroup": "rbac.authorization.k8s.io", "kind": kind, "name": name});
            let mut make = |res: &str, ns: &str, o: Value| drop(crate::api::create(g, obj::res(res), ns, o).unwrap());
            make("clusterrolebindings", "", json!({"metadata": {"name": "nodes"}, "roleRef": role("ClusterRole", "node-reader"), "subjects": [{"kind": "User", "name": "jane"}, {"kind": "ServiceAccount", "name": "ops", "namespace": "kube-system"}]}));
            make("clusterroles", "", json!({"metadata": {"name": "node-reader"}, "rules": [rule(&[""], &["nodes", "*/status"], &["get"]), urls(&["/metrics", "/logs/*"], &["get"])]}));
            make("rolebindings", "e2e", json!({"metadata": {"name": "edit"}, "roleRef": role("ClusterRole", "edit"), "subjects": [{"kind": "ServiceAccount", "name": "default"}]}));
            make("rolebindings", "e2e", json!({"metadata": {"name": "one"}, "roleRef": role("Role", "one"), "subjects": [{"kind": "Group", "name": "devs"}]}));
            make("roles", "e2e", json!({"metadata": {"name": "one"}, "rules": [{"apiGroups": [""], "resources": ["configmaps"], "resourceNames": ["a"], "verbs": ["get", "update"]},
                {"nonResourceURLs": ["/ignored"], "verbs": ["get"]}]}));
        }).unwrap();
        (st, d)
    }

    #[test]
    fn bindings_decide() {
        let (st, d) = cluster();
        let sa = json!({"username": "system:serviceaccount:e2e:default", "groups": ["system:serviceaccounts", "system:serviceaccounts:e2e", "system:authenticated"]});
        let ops = json!({"username": "system:serviceaccount:kube-system:ops", "groups": ["system:serviceaccounts", "system:authenticated"]});
        let jane = json!({"username": "jane", "groups": ["devs", "system:authenticated"]});
        let admin = json!({"username": "kib-admin", "groups": ["system:masters", "system:authenticated"]});
        let at = |verb: &str, group: &str, resource: &str, sub: &str, name: &str, ns: &str| Attrs { verb: verb.into(), group: group.into(), resource: resource.into(), sub: sub.into(), name: name.into(), ns: ns.into(), ..Attrs::default() };
        let path = |p: &str| Attrs { verb: "get".into(), path: Some(p.into()), ..Attrs::default() };
        let g = st.lock();
        assert_eq!(authorize(&g, &admin, &at("delete", "", "nodes", "", "n", "")), Ok(String::new()));
        // A service account subject without a namespace is of the binding's.
        assert_eq!(authorize(&g, &sa, &at("list", "", "pods", "", "", "e2e")).unwrap(), "RBAC: allowed by RoleBinding \"edit/e2e\" of ClusterRole \"edit\" to ServiceAccount \"default/e2e\"");
        assert_eq!(authorize(&g, &sa, &at("create", "apps", "deployments", "scale", "", "e2e")).unwrap(), "RBAC: allowed by RoleBinding \"edit/e2e\" of ClusterRole \"edit\" to ServiceAccount \"default/e2e\"");
        assert!(authorize(&g, &sa, &at("list", "", "pods", "", "", "default")).is_err());
        assert!(authorize(&g, &sa, &at("patch", "", "pods", "status", "p", "e2e")).is_err());
        assert!(authorize(&g, &sa, &at("list", "", "nodes", "", "", "")).is_err());
        assert_eq!(authorize(&g, &sa, &path("/apis/apps/v1")).unwrap(), "RBAC: allowed by ClusterRoleBinding \"system:discovery\" of ClusterRole \"system:discovery\" to Group \"system:authenticated\"");
        assert!(authorize(&g, &sa, &path("/metrics")).is_err());
        assert_eq!(authorize(&g, &ops, &at("get", "", "nodes", "", "n", "")).unwrap(), "RBAC: allowed by ClusterRoleBinding \"nodes\" of ClusterRole \"node-reader\" to ServiceAccount \"ops/kube-system\"");
        assert_eq!(authorize(&g, &jane, &at("get", "", "pods", "status", "p", "e2e")).unwrap(), "RBAC: allowed by ClusterRoleBinding \"nodes\" of ClusterRole \"node-reader\" to User \"jane\"");
        assert!(authorize(&g, &jane, &at("get", "", "pods", "log", "p", "e2e")).is_err());
        assert_eq!(authorize(&g, &jane, &path("/logs/kubelet.log")).unwrap(), "RBAC: allowed by ClusterRoleBinding \"nodes\" of ClusterRole \"node-reader\" to User \"jane\"");
        assert_eq!(authorize(&g, &jane, &at("update", "", "configmaps", "", "a", "e2e")).unwrap(), "RBAC: allowed by RoleBinding \"one/e2e\" of Role \"one\" to Group \"devs\"");
        assert!(authorize(&g, &jane, &at("update", "", "configmaps", "", "b", "e2e")).is_err());
        assert!(authorize(&g, &jane, &at("update", "", "configmaps", "", "a", "default")).is_err());
        // A Role's rules for paths are no rules at all.
        assert!(authorize(&g, &jane, &path("/ignored")).is_err());
        let jane_rules = rules_review(&g, &jane, "e2e");
        assert_eq!(jane_rules["nonResourceRules"][0], json!({"nonResourceURLs": ["/metrics", "/logs/*"], "verbs": ["get"]}));
        assert_eq!(jane_rules["resourceRules"][3], json!({"apiGroups": [""], "resourceNames": ["a"], "resources": ["configmaps"], "verbs": ["get", "update"]}));
        // Every rule held, in the bindings' order, as they were listed before the roles were kept parsed.
        assert_eq!(crate::util::fnv(jane_rules.to_string().as_bytes()), JANE_RULES);
        assert_eq!(crate::util::fnv(rules_review(&g, &sa, "e2e").to_string().as_bytes()), SA_RULES);
        assert_eq!(access_review(&g, &json!({"resourceAttributes": {"verb": "get", "resource": "nodes", "name": "n"}}), &jane).to_string(),
            "{\"allowed\":true,\"reason\":\"RBAC: allowed by ClusterRoleBinding \\\"nodes\\\" of ClusterRole \\\"node-reader\\\" to User \\\"jane\\\"\"}");
        assert_eq!(access_review(&g, &json!({"nonResourceAttributes": {"verb": "get", "path": "/nope"}}), &jane), json!({"allowed": false}));
        // What one holds, one may grant; not more.
        assert_eq!(covers(&g, &jane, "e2e", &json!([{"apiGroups": [""], "resources": ["configmaps"], "resourceNames": ["a"], "verbs": ["get"]}, urls(&["/logs/x"], &["get"])])), Ok(()));
        assert_eq!(covers(&g, &jane, "e2e", &json!([rule(&[""], &["configmaps"], &["get"])])), Err("{\"apiGroups\":[\"\"],\"resources\":[\"configmaps\"],\"verbs\":[\"get\"]}".to_string()));
        assert_eq!(covers(&g, &sa, "e2e", &json!([rule(&["apps"], &["deployments", "deployments/scale"], &["get", "update"])])), Ok(()));
        drop(g);
        // A binding gone, a role changed: the next request is decided by what is stored now.
        st.write(|g| {
            g.del("rolebindings/e2e/edit");
            let mut r = g.value("roles/e2e/one").unwrap();
            r["rules"][0]["resourceNames"] = json!(["b"]);
            g.put("roles/e2e/one", r);
        }).unwrap();
        let g = st.lock();
        assert!(authorize(&g, &sa, &at("list", "", "pods", "", "", "e2e")).is_err());
        assert!(authorize(&g, &jane, &at("update", "", "configmaps", "", "a", "e2e")).is_err());
        assert!(authorize(&g, &jane, &at("update", "", "configmaps", "", "b", "e2e")).is_ok());
        drop(g);
        std::fs::remove_dir_all(&d).unwrap();
    }

    const JANE_RULES: u64 = 0xa5d3bff3cf756266;
    const SA_RULES: u64 = 0xd5e3f1e00587f539;

    #[test]
    fn request_attributes() {
        let x = a("GET", "/api/v1/namespaces/ns/pods", "");
        assert_eq!((x.verb.as_str(), x.resource.as_str(), x.ns.as_str(), x.name.as_str()), ("list", "pods", "ns", ""));
        let x = a("GET", "/api/v1/namespaces/ns/pods", "watch=true");
        assert_eq!(x.verb, "watch");
        let x = a("GET", "/api/v1/namespaces/ns/pods/p/log", "");
        assert_eq!((x.verb.as_str(), x.name.as_str(), x.sub.as_str()), ("get", "p", "log"));
        let x = a("PUT", "/api/v1/namespaces/ns/finalize", "");
        assert_eq!((x.verb.as_str(), x.resource.as_str(), x.name.as_str(), x.sub.as_str(), x.ns.as_str()), ("update", "namespaces", "ns", "finalize", "ns"));
        let x = a("DELETE", "/apis/apps/v1/namespaces/ns/deployments", "");
        assert_eq!((x.verb.as_str(), x.group.as_str()), ("deletecollection", "apps"));
        let x = a("GET", "/apis/apps/v1", "");
        assert_eq!(x.path.as_deref(), Some("/apis/apps/v1"));
        let x = a("GET", "/api/v1/nodes", "fieldSelector=metadata.name%3Dn1".replace("%3D", "=").as_str());
        assert_eq!(x.name, "n1");
    }

    #[test]
    fn rules_and_words() {
        let r = json!({"apiGroups": [""], "resources": ["pods", "*/status"], "verbs": ["get"], "resourceNames": ["a"]});
        let at = Attrs { verb: "get".into(), resource: "pods".into(), name: "a".into(), ns: "x".into(), ..Attrs::default() };
        assert!(rule_allows(&r, &at));
        assert!(!rule_allows(&r, &Attrs { name: "b".into(), ..at.clone() }));
        assert!(rule_allows(&r, &Attrs { resource: "nodes".into(), sub: "status".into(), ..at.clone() }));
        let u = json!({"username": "system:serviceaccount:x:e2e"});
        let lst = Attrs { verb: "list".into(), resource: "configmaps".into(), ns: "x".into(), ..Attrs::default() };
        assert_eq!(forbidden(&u, &lst), "configmaps is forbidden: User \"system:serviceaccount:x:e2e\" cannot list resource \"configmaps\" in API group \"\" in the namespace \"x\"");
        assert!(rule_allows(&urls(&["/apis/*"], &["get"]), &Attrs { verb: "get".into(), path: Some("/apis/apps".into()), ..Attrs::default() }));
    }
}
