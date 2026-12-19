//! The aggregation layer: APIServices backed by a service (an extension API server) get their
//! group and version served through kib, which relays the requests to the service; their
//! discovery is fetched from it and merged into kib's, and their Available condition kept.
use crate::obj::{self, s};
use crate::store::Store;
use crate::util;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// What an available extension API server says it serves, by `group/version`: its
/// APIResourceList, and the APIService behind it.
static SERVED: Mutex<Option<HashMap<String, (Value, Value)>>> = Mutex::new(None);

fn served() -> HashMap<String, (Value, Value)> {
    SERVED.lock().unwrap_or_else(|e| e.into_inner()).clone().unwrap_or_default()
}

/// The APIService and resource list for a group and version served by an extension server.
pub fn target(group: &str, version: &str) -> Option<(Value, Value)> {
    served().get(&format!("{group}/{version}")).cloned()
}

/// The groups extension servers serve, with their versions (by versionPriority, highest first).
pub fn groups() -> Vec<(String, Vec<String>)> {
    let mut by: HashMap<String, Vec<(i64, String)>> = HashMap::new();
    for (gv, (svc, _)) in served() {
        let (g, v) = gv.split_once('/').unwrap_or(("", ""));
        by.entry(g.to_string()).or_default().push((svc["spec"]["versionPriority"].as_i64().unwrap_or(0), v.to_string()));
    }
    let mut out: Vec<(String, Vec<String>)> = by.into_iter().map(|(g, mut vs)| {
        vs.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        (g, vs.into_iter().map(|(_, v)| v).collect())
    }).collect();
    out.sort();
    out
}

/// One request to the service of an APIService: status, content type, body.
/// The request goes as the front proxy (its client certificate), naming the user it is for in
/// X-Remote-User, X-Remote-Group and X-Remote-Extra- headers, as kube-aggregator's proxy does.
pub fn relay(st: &Store, svc: &Value, method: &str, path_query: &str, ctype: &str, body: &[u8]) -> Result<(u16, String, Vec<u8>), String> {
    relay_as(st, svc, &crate::api::request_user(), method, path_query, ctype, body)
}

fn relay_as(st: &Store, svc: &Value, user: &Value, method: &str, path_query: &str, ctype: &str, body: &[u8]) -> Result<(u16, String, Vec<u8>), String> {
    let spec = &svc["spec"];
    let (ns, name) = (s(&spec["service"]["namespace"]), s(&spec["service"]["name"]));
    let port = spec["service"]["port"].as_u64().unwrap_or(443);
    let (addr, server_name) = crate::admission::service_target(st, ns, name, port)?;
    let ca = spec["caBundle"].as_str().and_then(util::unb64).unwrap_or_default();
    let insecure = spec["insecureSkipTLSVerify"] == true;
    let client = crate::pki::front_proxy().map(|(c, k)| (c.as_str(), k.as_str()));
    let mut headers = Vec::new();
    if client.is_some() {
        headers.push(("X-Remote-User".to_string(), s(&user["username"]).to_string()));
        for g in user["groups"].as_array().into_iter().flatten() {
            headers.push(("X-Remote-Group".to_string(), s(g).to_string()));
        }
        if let Some(uid) = user["uid"].as_str().filter(|u| !u.is_empty()) {
            headers.push(("X-Remote-Uid".to_string(), uid.to_string()));
        }
        for (k, vs) in user["extra"].as_object().into_iter().flatten() {
            for v in vs.as_array().into_iter().flatten() {
                headers.push((format!("X-Remote-Extra-{}", util::pct_encode(k)), s(v).to_string()));
            }
        }
    }
    crate::client::request_as(addr, &server_name, &ca, insecure, client, &headers, method, path_query, ctype, body, Duration::from_secs(30))
        .map_err(|e| format!("error trying to reach service: {e}"))
}

/// A GET of a group and version an extension server serves, made by a controller of the
/// control plane as `user` (the HPA controller reading the metrics APIs): the answer, parsed.
pub fn get(st: &Store, group: &str, version: &str, path_query: &str, user: &str) -> Result<Value, String> {
    let (svc, _) = target(group, version).ok_or_else(|| format!("the server could not find the requested resource ({group}/{version} is not served)"))?;
    let who = json!({"username": user, "groups": ["system:serviceaccounts", "system:serviceaccounts:kube-system", "system:authenticated"]});
    match relay_as(st, &svc, &who, "GET", path_query, "", b"")? {
        (200, _, body) => serde_json::from_slice(&body).map_err(|e| format!("{group}/{version}: {e}")),
        (code, _, body) => {
            let msg = serde_json::from_slice::<Value>(&body).ok().and_then(|v| v["message"].as_str().map(String::from)).unwrap_or_else(|| String::from_utf8_lossy(&body).chars().take(200).collect());
            Err(format!("the server answered {code}: {msg}"))
        }
    }
}

/// Keeps every APIService's Available condition, and what the available ones serve, every
/// few seconds: a local one (no service) is available; one of a service when its discovery
/// answers.
pub fn run(st: Arc<Store>) {
    std::thread::Builder::new().name("aggregator".into()).spawn(move || loop {
        // Status and the authentication ConfigMap are the leader's to write; what is served,
        // every server's to know.
        let lead = crate::replica::writable();
        if lead {
            publish_authentication(&st);
        }
        let all: Vec<Value> = st.lock().list("apiservices/").map(|(_, o)| o.value()).collect();
        let mut now: HashMap<String, (Value, Value)> = HashMap::new();
        for a in &all {
            let spec = &a["spec"];
            let (status, reason, message) = if spec["service"].is_null() {
                ("True", "Local", "Local APIServices are always available".to_string())
            } else {
                let (g, v) = (s(&spec["group"]), s(&spec["version"]));
                // As kube-aggregator's availability check: system:kube-aggregator, a master.
                let checker = json!({"username": "system:kube-aggregator", "groups": ["system:masters"]});
                match relay_as(&st, a, &checker, "GET", &format!("/apis/{g}/{v}"), "", b"") {
                    Ok((200, _, body)) => match serde_json::from_slice::<Value>(&body) {
                        Ok(list) if list["resources"].is_array() => {
                            // Availability is the leader's to say (a follower serves what it
                            // marked Available), so every server agrees with the status.
                            if lead || available(a) {
                                now.insert(format!("{g}/{v}"), (a.clone(), list));
                            }
                            ("True", "Passed", "all checks passed".to_string())
                        }
                        _ => ("False", "FailedDiscoveryCheck", "the discovery document cannot be read".to_string()),
                    },
                    Ok((code, _, _)) => ("False", "FailedDiscoveryCheck", format!("failing or missing response from https://{}/apis/{g}/{v}: bad status from https://{}/apis/{g}/{v}: {code}", s(&spec["service"]["name"]), s(&spec["service"]["name"]))),
                    Err(e) if e.contains("not found") => ("False", "ServiceNotFound", e),
                    Err(e) if e.contains("no endpoints") => ("False", "MissingEndpoints", e),
                    Err(e) => ("False", "FailedDiscoveryCheck", e),
                }
            };
            let cur = a["status"]["conditions"].as_array().and_then(|l| l.iter().find(|c| c["type"] == "Available")).cloned().unwrap_or(Value::Null);
            if cur["status"] != status || cur["reason"] != reason || cur["message"] != message.as_str() {
                let k = obj::key("apiservices", "", s(&a["metadata"]["name"]));
                let since = if cur["status"] == status { cur["lastTransitionTime"].clone() } else { json!(util::now()) };
                let cond = json!({"type": "Available", "status": status, "reason": reason, "message": message, "lastTransitionTime": since});
                if lead {
                    st.write_async(move |g| {
                    if let Some(mut o) = g.value(&k) {
                        let mut conds: Vec<Value> = o["status"]["conditions"].as_array().cloned().unwrap_or_default();
                        conds.retain(|c| c["type"] != "Available");
                        conds.insert(0, cond);
                        o["status"]["conditions"] = json!(conds);
                        g.put(&k, o);
                    }
                    });
                }
            }
        }
        *SERVED.lock().unwrap_or_else(|e| e.into_inner()) = Some(now);
        std::thread::sleep(Duration::from_secs(3));
    }).expect("aggregator thread");
}

/// The kube-system/extension-apiserver-authentication ConfigMap: how extension API servers
/// authenticate the requests kib relays (the front proxy's CA and headers) and kib's clients.
fn publish_authentication(st: &Store) {
    let (Some(ca), Some(_)) = (crate::pki::ca_pem(), crate::pki::front_proxy()) else { return };
    let data = json!({"client-ca-file": ca, "requestheader-client-ca-file": ca, "requestheader-allowed-names": "[\"front-proxy-client\"]",
        "requestheader-username-headers": "[\"X-Remote-User\"]", "requestheader-group-headers": "[\"X-Remote-Group\"]",
        "requestheader-extra-headers-prefix": "[\"X-Remote-Extra-\"]", "requestheader-uid-headers": "[\"X-Remote-Uid\"]"});
    let k = "configmaps/kube-system/extension-apiserver-authentication";
    if st.lock().value(k).is_some_and(|cm| cm["data"] == data) {
        return;
    }
    let _ = st.write(|g| match g.value(k) {
        Some(mut cm) => {
            cm["data"] = data;
            g.put(k, cm);
        }
        None => {
            let _ = crate::api::create(g, obj::res("configmaps"), "kube-system", json!({"metadata": {"name": "extension-apiserver-authentication"}, "data": data}));
        }
    });
}

/// Whether an APIService's stored status says it is available.
pub fn available(a: &Value) -> bool {
    a["status"]["conditions"].as_array().into_iter().flatten().any(|c| c["type"] == "Available" && c["status"] == "True")
}
