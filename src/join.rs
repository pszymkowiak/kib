//! Joining a cluster without its administrator's token, as kubeadm's TLS bootstrap. A join key
//! (Kubernetes' bootstrap token, `<id>.<secret>`, a Secret of kube-system) may do one thing: ask
//! for the client certificate of a node. The controllers approve the request when the name is
//! free, or the machine proves to be the one that has it, and the cluster's CA signs it. The node
//! then is `system:node:<name>`, held to what runs on it (nodeauth.rs), and renews its
//! certificate itself: the key is not needed again, and may expire.

use crate::client::{Api, Failure};
use crate::obj::{self, key, s};
use crate::rbac::Attrs;
use crate::store::{Inner, Store};
use crate::util;
use serde_json::{json, Value};
use std::sync::Arc;

/// The group of whoever shows a join key.
pub const GROUP: &str = "system:bootstrappers";
/// The type of a join key's Secret, and what its name starts with.
const TYPE: &str = "bootstrap.kubernetes.io/token";
const NAMED: &str = "bootstrap-token-";
/// The signer of nodes' client certificates.
pub const SIGNER: &str = "kubernetes.io/kube-apiserver-client-kubelet";
/// On a request: the certificate of the node's server and its signature of the request, which
/// prove that the machine is the one a Node of that name already names.
const PROOF: &str = "kib.io/serving-proof";
/// On a key whose machines take each other's place under the same name, as those of a cloud's
/// group do (`kib token create --replace-lost`): this group besides `GROUP`. Such a machine may
/// have the name of a node that has not been heard of for `LOST` seconds, which is when its pods
/// are given up too.
const REPLACES: &str = "system:bootstrappers:kib:replaces-lost";
const LOST: i64 = 300;
/// The longest a node's certificate lasts, and what a node asks for: a year, as kubeadm's.
pub const YEAR: i64 = 365 * 86400;

/// The id and the secret of a join key: `[a-z0-9]{6}.[a-z0-9]{16}`.
pub fn parse(text: &str) -> Option<(&str, &str)> {
    let (id, secret) = text.split_once('.')?;
    let ok = |t: &str, n: usize| t.len() == n && t.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
    (ok(id, 6) && ok(secret, 16)).then_some((id, secret))
}

/// A new join key: 82 bits of secret.
fn new_key() -> String {
    let mut out = String::new();
    while out.len() < 23 {
        for b in util::random(32).into_iter().filter(|b| *b < 252) {
            if out.len() == 6 {
                out.push('.');
            }
            if out.len() < 23 {
                out.push(b"abcdefghijklmnopqrstuvwxyz0123456789"[b as usize % 36] as char);
            }
        }
    }
    out
}

/// The Secret that is a join key, good until `expires` (epoch seconds; never when none).
fn secret(id: &str, secret: &str, expires: Option<i64>, description: &str) -> Value {
    let mut data = json!({"token-id": id, "token-secret": secret, "usage-bootstrap-authentication": "true"});
    if let Some(t) = expires {
        data["expiration"] = json!(util::stamp(t));
    }
    if !description.is_empty() {
        data["description"] = json!(description);
    }
    let data: serde_json::Map<String, Value> = data.as_object().into_iter().flatten().map(|(k, v)| (k.clone(), json!(util::b64(s(v).as_bytes())))).collect();
    json!({"apiVersion": "v1", "kind": "Secret", "metadata": {"name": format!("{NAMED}{id}"), "namespace": "kube-system"}, "type": TYPE, "data": data})
}

fn data(secret: &Value, field: &str) -> String {
    util::unb64(s(&secret["data"][field])).and_then(|b| String::from_utf8(b).ok()).unwrap_or_default()
}

/// Whether a join key is past its expiration (one that cannot be read is).
fn expired(secret: &Value, now: i64) -> bool {
    !secret["data"]["expiration"].is_null() && util::epoch(&data(secret, "expiration")) <= now
}

/// Who a join key is: `system:bootstrap:<id>`, in `system:bootstrappers`. None when it is not
/// one of the cluster's, or no more: expired, revoked (its Secret deleted), or not to be used so.
pub fn user(g: &Inner, bearer: &str) -> Option<Value> {
    let (id, given) = parse(bearer)?;
    let v = g.value(&key("secrets", "kube-system", &format!("{NAMED}{id}")))?;
    let ok = v["type"] == TYPE && data(&v, "token-id") == id && crate::api::same(given, &data(&v, "token-secret"))
        && data(&v, "usage-bootstrap-authentication") == "true" && v["metadata"]["deletionTimestamp"].is_null() && !expired(&v, util::unix());
    let mut groups = vec![GROUP.to_string()];
    groups.extend(data(&v, "auth-extra-groups").split(',').map(str::trim).filter(|x| x.starts_with("system:bootstrappers:")).map(String::from));
    groups.push("system:authenticated".into());
    ok.then(|| json!({"username": format!("system:bootstrap:{id}"), "groups": groups}))
}

/// The name of the node a request is for, when it is one for a node's client certificate as a
/// node makes it: CN `system:node:<name>`, the one group system:nodes, a client's usages.
pub fn node_of(spec: &Value) -> Result<String, String> {
    if spec["signerName"] != SIGNER {
        return Err(format!("a join key only asks for a node's certificate (signerName {SIGNER})"));
    }
    let (cn, orgs) = crate::pki::requested(spec).ok_or("the request is not a PKCS#10 certificate request")?;
    let name = cn.strip_prefix(crate::nodeauth::PREFIX).filter(|n| obj::valid_name(n, false));
    let (Some(name), true) = (name, orgs == [crate::nodeauth::GROUP]) else {
        return Err("a node's certificate has the subject CN=system:node:<name>, O=system:nodes".into());
    };
    let usages: Vec<&str> = spec["usages"].as_array().into_iter().flatten().map(s).collect();
    if !usages.contains(&"client auth") || usages.iter().any(|u| !matches!(*u, "client auth" | "digital signature" | "key encipherment")) {
        return Err("a node's certificate has the usages digital signature and client auth".into());
    }
    Ok(name.to_string())
}

/// What the API server refuses of whoever shows a join key, whatever RBAC gives them.
pub fn may_create(user: &Value, store: &str, o: &Value) -> Result<(), String> {
    let joining = user["groups"].as_array().into_iter().flatten().any(|g| g == GROUP);
    if joining && store == "certificatesigningrequests" {
        node_of(&o["spec"])?;
    }
    Ok(())
}

fn has(csr: &Value, condition: &str) -> bool {
    csr["status"]["conditions"].as_array().into_iter().flatten().any(|c| c["type"] == condition && c["status"] == "True")
}

/// The approver's answer to a request: Ok approved, Err denied and why; None: not one it answers,
/// left for an administrator (`kubectl certificate approve`).
fn verdict(g: &Inner, k: &str, csr: &Value) -> Option<Result<(), String>> {
    if csr["status"]["conditions"].as_array().is_some_and(|c| !c.is_empty()) {
        return None;
    }
    let spec = &csr["spec"];
    let name = node_of(spec).ok()?;
    let user = json!({"username": spec["username"], "groups": spec["groups"]});
    let may = |sub: &str| {
        let a = Attrs { verb: "create".into(), group: "certificates.k8s.io".into(), resource: "certificatesigningrequests".into(), sub: sub.into(), ..Attrs::default() };
        crate::rbac::authorize(g, &user, &a).is_ok()
    };
    // The node itself, renewing.
    if crate::nodeauth::name(&user) == Some(&name) && may("selfnodeclient") {
        return Some(Ok(()));
    }
    if !may("nodeclient") {
        return None;
    }
    match free(g, k, &name, csr, util::unix()) {
        Err(_) if !user["groups"].as_array().into_iter().flatten().any(|x| x == GROUP) => None,
        answer => Some(answer),
    }
}

/// Whether the machine that made this request may be the node `name`: nobody is, or it is that
/// node already (it holds the key of the server certificate its Node names). A key that joins
/// must not take the place of a node, whose pods' Secrets it would then read.
fn free(g: &Inner, k: &str, name: &str, csr: &Value, now: i64) -> Result<(), String> {
    if let Some(node) = g.value(&key("nodes", "", name)) {
        let wants = s(&node["metadata"]["annotations"][crate::pki::SERVING_ANNOTATION]).to_string();
        if proven(csr, &wants) {
            return Ok(());
        }
        if replaces(csr) {
            return Err(format!("a node named {name} is in the cluster already, and this machine is not it (its serving certificate is another): \
                it takes that one's place once nothing has been heard of it for {LOST} s, or once its Node is deleted (kubectl delete node {name})"));
        }
        return Err(format!("a node named {name} is in the cluster already, and this machine is not it (its serving certificate is another): \
            if it takes that one's place, delete the Node first (kubectl delete node {name}); if not, give it another name (--name)"));
    }
    let key_of = |c: &Value| public_key(&c["spec"]);
    let mine = key_of(csr);
    // One that asked and never came: no longer waited for by the machine in its place.
    let waited = |c: &Value| !replaces(csr) || now - util::epoch(s(&c["metadata"]["creationTimestamp"])) < LOST;
    let other = g.list("certificatesigningrequests/").filter(|(ok, o)| &***ok != k && o.raw.contains(SIGNER)).map(|(_, o)| o.value())
        .find(|c| has(c, "Approved") && !has(c, "Denied") && waited(c) && node_of(&c["spec"]).is_ok_and(|n| n == name) && key_of(c) != mine);
    match other {
        Some(c) => Err(format!("another machine asked for the name {name} first (certificatesigningrequest {0}), and is not registered yet: \
            give this one another name (--name); if it is the same machine, set up anew, delete that request first (kubectl delete csr {0})", s(&c["metadata"]["name"]))),
        None => Ok(()),
    }
}

/// Whether a request was made with a key that replaces lost nodes. Its groups are the server's
/// word, not the machine's.
fn replaces(csr: &Value) -> bool {
    csr["spec"]["groups"].as_array().into_iter().flatten().any(|x| x == REPLACES)
}

/// Whether nothing has been heard of a node for `LOST` seconds: it is not Ready, and neither that
/// nor its Lease has changed since.
fn lost(g: &Inner, node: &Value, now: i64) -> bool {
    let ready = node["status"]["conditions"].as_array().into_iter().flatten().find(|c| c["type"] == "Ready");
    let lease = g.value(&key("leases", "kube-node-lease", s(&node["metadata"]["name"])));
    // A Node that never said since when it is as it is: since it was made.
    let changed = ready.map(|c| &c["lastTransitionTime"]).filter(|t| t.is_string()).unwrap_or(&node["metadata"]["creationTimestamp"]);
    let last = util::epoch(s(changed)).max(lease.map_or(0, |l| util::epoch(s(&l["spec"]["renewTime"]))));
    ready.is_none_or(|c| c["status"] != "True") && now - last >= LOST
}

/// The public key a request is for (SubjectPublicKeyInfo, DER).
fn public_key(spec: &Value) -> Option<Vec<u8>> {
    let pem = String::from_utf8(util::unb64(s(&spec["request"]))?).ok()?;
    crate::pki::parse_csr(&crate::pki::pem_block(&pem, "CERTIFICATE REQUEST")?).map(|(_, key)| key)
}

/// The proof a request carries of being made by the holder of a serving certificate: the
/// certificate, and its key's signature of this very request.
fn proof(request: &str, cert_pem: &str, key_pem: &str) -> Option<String> {
    let cert = crate::pki::pem_block(cert_pem, "CERTIFICATE")?;
    let sig = crate::pki::sign_data(key_pem, request.as_bytes()).ok()?;
    Some(format!("{}.{}", util::b64(&cert), util::b64(&sig)))
}

fn proven(csr: &Value, sha256: &str) -> bool {
    let Some((cert, sig)) = s(&csr["metadata"]["annotations"][PROOF]).split_once('.') else { return false };
    let (Some(cert), Some(sig)) = (util::unb64(cert), util::unb64(sig)) else { return false };
    !sha256.is_empty() && crate::client::fingerprint(&cert) == sha256.to_ascii_lowercase() && crate::pki::signed_by(&cert, s(&csr["spec"]["request"]).as_bytes(), &sig)
}

/// The approver of kube-controller-manager (csrapproving), for nodes' client certificates: a
/// request answered as soon as it is seen, under the store's lock, so that of two machines
/// asking for one name only one has it. The signer takes it from there.
pub fn approve(st: &Arc<Store>, k: &str, csr: &Value) {
    if csr["spec"]["signerName"] != SIGNER || csr["status"]["conditions"].as_array().is_some_and(|c| !c.is_empty()) {
        return;
    }
    let k = k.to_string();
    st.write_async(move |g| {
        let Some(mut c) = g.value(&k) else { return };
        let Some(answer) = verdict(g, &k, &c) else { return };
        let (name, by) = (s(&c["metadata"]["name"]).to_string(), s(&c["spec"]["username"]).to_string());
        if answer.is_err() && replaces(&c) {
            let node = node_of(&c["spec"]).unwrap_or_default();
            let nk = key("nodes", "", &node);
            if g.value(&nk).is_some_and(|n| lost(g, &n, util::unix())) {
                // Answered once the Node is gone, with all that goes with it: `forget`.
                warn!("node {node}: not heard of for {LOST} s, and a machine joins in its place (certificatesigningrequest {name}, asked by {by}): the Node is deleted");
                g.del(&nk);
                return;
            }
        }
        let (condition, reason, message) = match answer {
            Ok(()) => {
                info!("certificatesigningrequest {name}: a node's, asked by {by}: approved");
                ("Approved", "AutoApproved", "Auto approving the client certificate of a node.".to_string())
            }
            Err(why) => {
                warn!("certificatesigningrequest {name}: a node's, asked by {by}: denied: {why}");
                ("Denied", "NameTaken", why)
            }
        };
        c["status"]["conditions"] = json!([{"type": condition, "status": "True", "reason": reason, "message": message, "lastUpdateTime": util::now(), "lastTransitionTime": util::now()}]);
        g.put(&k, c);
    });
}

/// A Node deleted: the requests that gave its name out, or were refused it, go too, so that another
/// machine may have it; one still waiting for an answer has it now.
pub fn forget(st: &Arc<Store>, node: &str) {
    let node = node.to_string();
    let waiting = st.write_async(move |g| {
        let its: Vec<(String, Value)> = g.list("certificatesigningrequests/").filter(|(_, o)| o.raw.contains(SIGNER)).map(|(k, o)| (k.to_string(), o.value()))
            .filter(|(_, c)| node_of(&c["spec"]).is_ok_and(|n| n == node)).collect();
        let (answered, waiting): (Vec<_>, Vec<_>) = its.into_iter().partition(|(_, c)| c["status"]["conditions"].as_array().is_some_and(|c| !c.is_empty()));
        for (k, _) in answered {
            g.del(&k);
        }
        waiting
    });
    for (k, c) in waiting {
        approve(st, &k, &c);
    }
}

/// What time removes: the join keys past their expiration (kube-controller-manager's token
/// cleaner), and the certificate requests nobody needs any more (its CSR cleaner): answered for
/// an hour, or left without an answer for a day.
pub fn sweep(st: &Arc<Store>, now: i64) {
    let gone: Vec<String> = {
        let g = st.lock();
        let keys = g.list("secrets/kube-system/bootstrap-token-").filter(|(_, o)| {
            let v = o.value();
            v["type"] == TYPE && expired(&v, now)
        }).map(|(k, _)| k.to_string());
        let requests = g.list("certificatesigningrequests/").filter(|(_, o)| {
            let v = o.value();
            let last = v["status"]["conditions"].as_array().into_iter().flatten().map(|c| util::epoch(s(&c["lastUpdateTime"]))).max().unwrap_or(0);
            let since = last.max(util::epoch(s(&v["metadata"]["creationTimestamp"])));
            now - since > if last > 0 { 3600 } else { 86400 }
        }).map(|(k, _)| k.to_string());
        keys.chain(requests).collect()
    };
    if gone.is_empty() {
        return;
    }
    st.write_async(move |g| {
        for k in gone {
            // Made anew meanwhile (`kib token create KEY`): kept.
            if k.starts_with("secrets/") && g.value(&k).is_some_and(|v| !expired(&v, now)) {
                continue;
            }
            debug!("{k}: past its time, deleted");
            g.del(&k);
        }
    });
}

/// `kib token create|list|revoke`: the join keys of the cluster `api` is of. `args` are the
/// words after `kib token`; `join` makes the command that joins with a key.
pub fn cli(api: &Api, args: &[String], join: &dyn Fn(&str) -> Result<String, String>) -> Result<(), String> {
    let mut words = Vec::new();
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.strip_prefix("--") {
            Some("print-join-command" | "replace-lost") => {}
            Some(_) => drop(it.next()),
            None => words.push(a.as_str()),
        }
    }
    let given = |f: &str| args.iter().position(|a| a == f).and_then(|i| args.get(i + 1)).cloned();
    let mut c = api.conn();
    let failed = |e: Failure| format!("{}: {}", api.origin(), if e.code == 401 { "not the administrator's token".to_string() } else { e.message });
    let base = "/api/v1/namespaces/kube-system/secrets";
    match words.as_slice() {
        ["create"] | ["create", _] => {
            let text = words.get(1).map_or_else(new_key, |k| k.to_string());
            let (id, secret_part) = parse(&text).ok_or("a join key is six characters, a dot and sixteen, of a-z and 0-9; without one given, kib makes it")?;
            let ttl = given("--ttl").unwrap_or_else(|| "24h".into());
            let secs = seconds(&ttl).ok_or_else(|| format!("--ttl {ttl}: 30m, 24h, 7d, or 0 for a key that does not expire"))?;
            let expires = (secs > 0).then(|| util::unix() + secs);
            let mut o = secret(id, secret_part, expires, &given("--description").unwrap_or_default());
            if args.iter().any(|a| a == "--replace-lost") {
                o["data"]["auth-extra-groups"] = json!(util::b64(REPLACES.as_bytes()));
            }
            let path = format!("{base}/{NAMED}{id}");
            match c.json("POST", base, Some(&o)) {
                Ok(_) => {}
                // The same key made again: its expiration is the new one.
                Err(e) if e.code == 409 => {
                    let cur = c.json("GET", &path, None).map_err(failed)?;
                    if cur["type"] != TYPE || data(&cur, "token-secret") != secret_part {
                        return Err(format!("another join key has the id {id}: revoke it first (kib token revoke {id}), or give this one another"));
                    }
                    c.json("PUT", &path, Some(&o)).map_err(failed)?;
                }
                Err(e) => return Err(failed(e)),
            }
            if args.iter().any(|a| a == "--print-join-command") {
                println!("{}", join(&text)?);
            } else {
                println!("{text}");
            }
            eprintln!("{}; a machine joins with it as a node, and can do nothing else. To take it back: kib token revoke {id}",
                expires.map_or("good until it is revoked".into(), |t| format!("good until {}", util::stamp(t))));
        }
        ["list"] => {
            let all = c.json("GET", base, None).map_err(failed)?;
            println!("{:<8} {:<22} DESCRIPTION", "ID", "EXPIRES");
            for v in all["items"].as_array().into_iter().flatten().filter(|v| v["type"] == TYPE) {
                let until = match (v["data"]["expiration"].is_null(), expired(v, util::unix())) {
                    (true, _) => "never".to_string(),
                    (_, true) => "expired".to_string(),
                    _ => data(v, "expiration"),
                };
                let replaces = if data(v, "auth-extra-groups").split(',').any(|x| x.trim() == REPLACES) { " (replaces lost nodes)" } else { "" };
                println!("{:<8} {until:<22} {}{replaces}", data(v, "token-id"), data(v, "description"));
            }
        }
        ["revoke" | "delete", ids @ ..] if !ids.is_empty() => {
            for id in ids {
                // The whole key does too.
                let id = id.split('.').next().unwrap_or(id);
                match c.json("DELETE", &format!("{base}/{NAMED}{}", crate::client::q(id)), None) {
                    Ok(_) => println!("join key {id} revoked: no machine joins with it any more (those that did stay)"),
                    Err(e) if e.code == 404 => return Err(format!("no join key {id} (kib token list)")),
                    Err(e) => return Err(failed(e)),
                }
            }
        }
        _ => return Err("kib token create [KEY] [--ttl 24h] [--description TEXT] [--replace-lost] [--print-join-command] | list | revoke ID...".into()),
    }
    Ok(())
}

/// A duration as `util::duration` reads it, or in days.
fn seconds(text: &str) -> Option<i64> {
    match text.strip_suffix('d') {
        Some(days) => days.parse::<u32>().ok().map(|d| i64::from(d) * 86400),
        None => util::duration(text).map(|d| d.as_secs() as i64),
    }
}

#[cfg(target_os = "linux")]
pub use node::Identity;

/// The node's side: its client certificate, asked for with the join key, kept in its directory
/// and renewed.
#[cfg(target_os = "linux")]
mod node {
    use super::*;
    use std::path::{Path, PathBuf};
    use std::sync::RwLock;
    use std::time::Duration;

    /// The certificate TLS shows the API server, changed under the connections to come when it is
    /// renewed: every client made of the same settings has the new one.
    #[derive(Debug, Default)]
    struct Shown(RwLock<Option<Arc<rustls::sign::CertifiedKey>>>);

    impl rustls::client::ResolvesClientCert for Shown {
        fn resolve(&self, _: &[&[u8]], _: &[rustls::SignatureScheme]) -> Option<Arc<rustls::sign::CertifiedKey>> {
            self.0.read().unwrap_or_else(|e| e.into_inner()).clone()
        }
        fn has_certs(&self) -> bool {
            self.0.read().unwrap_or_else(|e| e.into_inner()).is_some()
        }
    }

    /// Who this node is to the API server.
    pub struct Identity {
        name: String,
        dir: PathBuf,
        /// The file of the join key; none, or gone, once the node has its certificate.
        key_file: Option<PathBuf>,
        /// The API server, shown nothing: for the join key.
        pub(super) bare: Api,
        /// And shown the certificate.
        api: Api,
        shown: Arc<Shown>,
        /// How long a certificate is asked for.
        life: i64,
    }

    impl Identity {
        /// The node `name` with its state in `dir`, at the API server `base` whose certificate
        /// `ca_file` issued.
        pub fn new(name: &str, dir: &Path, key_file: Option<PathBuf>, base: crate::client::Url, ca_file: Option<&str>) -> Result<Identity, String> {
            let shown = Arc::new(Shown::default());
            let tls = |with: Option<Arc<dyn rustls::client::ResolvesClientCert>>| crate::client::tls_config_as(ca_file, with).map_err(|e| format!("TLS: {e}"));
            let bare = Api { base: base.clone(), token: None, tls: Some(tls(None)?) };
            let api = Api { base, token: None, tls: Some(tls(Some(shown.clone()))?) };
            let life = std::env::var("KIB_NODE_CERT_SECONDS").ok().and_then(|s| s.parse().ok()).unwrap_or(YEAR).clamp(600, YEAR);
            Ok(Identity { name: name.into(), dir: dir.into(), key_file, bare, api, shown, life })
        }

        /// The client the node uses for everything.
        pub fn api(&self) -> Api {
            self.api.clone()
        }

        /// Where the certificate and its key are, in one file: never one without the other.
        pub fn file(dir: &Path) -> PathBuf {
            dir.join("node.pem")
        }

        fn join_key(&self) -> Option<String> {
            let text = std::fs::read_to_string(self.key_file.as_ref()?).ok()?;
            Some(text.trim().to_string()).filter(|t| !t.is_empty())
        }

        /// The certificate kept from before, if it is this node's and still good: shown from now
        /// on. When it ends, in seconds.
        fn kept(&self) -> Result<i64, String> {
            let file = Self::file(&self.dir);
            let text = std::fs::read_to_string(&file).map_err(|_| "no certificate yet".to_string())?;
            self.show(&text).map_err(|e| format!("{}: {e}", file.display()))
        }

        /// Shows the certificate and key of a PEM text; when it ends.
        fn show(&self, text: &str) -> Result<i64, String> {
            use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
            let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(text.as_bytes()).collect::<Result<_, _>>().map_err(|e| format!("{e:?}"))?;
            let first = chain.first().ok_or("no certificate")?;
            let (cn, _) = crate::pki::cert_user(first.as_ref()).ok_or("a certificate without a name")?;
            if cn.strip_prefix(crate::nodeauth::PREFIX) != Some(&self.name) {
                return Err(format!("the certificate of {cn}, not of system:node:{}", self.name));
            }
            let (_, until) = crate::pki::validity(first.as_ref()).ok_or("a certificate without dates")?;
            if until <= util::unix() {
                return Err(format!("the certificate expired on {}", util::stamp(until)));
            }
            let key = PrivateKeyDer::from_pem_slice(text.as_bytes()).map_err(|e| format!("its key: {e:?}"))?;
            let key = crate::client::provider().key_provider.load_private_key(key).map_err(|e| format!("its key: {e}"))?;
            let pair = rustls::sign::CertifiedKey::new(chain, key);
            pair.keys_match().map_err(|e| format!("its key: {e}"))?;
            *self.shown.0.write().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(pair));
            Ok(until)
        }

        /// Returns once the node has a certificate, and keeps it renewed from then on.
        pub fn obtain(self: Arc<Self>) {
            let until = match self.kept() {
                // With a join key there too, the certificate may be of another cluster this
                // machine was in: tried first.
                Ok(until) if self.join_key().is_none() || self.accepted() => {
                    debug!("node {}: its certificate is good until {}", self.name, util::stamp(until));
                    until
                }
                Ok(_) => {
                    info!("node {}: the certificate in {} is not one of this cluster: joining it", self.name, Self::file(&self.dir).display());
                    self.join()
                }
                Err(why) => {
                    info!("node {}: {why}; asking {} for one", self.name, self.bare.origin());
                    self.join()
                }
            };
            std::thread::Builder::new().name("node-cert".into()).spawn(move || self.renew(until)).expect("node certificate thread");
        }

        /// Whether the API server takes the certificate shown. Waits for an API server that
        /// answers.
        fn accepted(&self) -> bool {
            let mut c = self.api.conn();
            let mut refused = 0;
            loop {
                match c.json("GET", &format!("/api/v1/nodes/{}", self.name), None) {
                    Err(e) if e.code == 401 => return false,
                    // Refused in the TLS handshake, while the same server answers without it: of
                    // another authority.
                    Err(e) if e.code == 0 && refused < 3 && self.bare.conn().json("GET", "/version", None).is_ok() => {
                        debug!("node {}: its certificate: {e}", self.name);
                        refused += 1;
                        if refused == 3 {
                            return false;
                        }
                    }
                    Err(e) if e.code == 0 || e.code >= 500 => {
                        error!("node {}: {} does not answer: {e}; retrying", self.name, self.api.origin());
                        std::thread::sleep(Duration::from_secs(2));
                    }
                    _ => return true,
                }
            }
        }

        /// Asks with the join key until there is a certificate; when it ends.
        fn join(&self) -> i64 {
            let mut wait = 2;
            loop {
                let why = match self.join_key() {
                    Some(k) => match self.ask(&Api { token: Some(k), ..self.bare.clone() }) {
                        Ok(until) => {
                            info!("node {}: joined {} with the join key; its certificate is in {}, good until {} and renewed before", self.name, self.bare.origin(), Self::file(&self.dir).display(), util::stamp(until));
                            return until;
                        }
                        Err(e) => e,
                    },
                    None => "no join key: make one on a server (kib token create)".into(),
                };
                let file = self.key_file.as_ref().map_or(String::new(), |f| format!(", in {}", f.display()));
                error!("node {}: cannot join {}{file}: {why}; again in {wait} s", self.name, self.bare.origin());
                std::thread::sleep(Duration::from_secs(wait));
                wait = (wait * 2).min(60);
            }
        }

        /// Renews the certificate when most of its life is past (70 to 90 %, by the node's name:
        /// not all of a cluster's at once), as kubelet does; for good.
        fn renew(&self, mut until: i64) {
            let at = 0.7 + 0.2 * (util::fnv(self.name.as_bytes()) % 1000) as f64 / 1000.0;
            loop {
                let from = self.shown.0.read().unwrap_or_else(|e| e.into_inner()).as_ref().and_then(|k| crate::pki::validity(k.cert.first()?.as_ref())).map_or(until - self.life, |v| v.0);
                let due = from + ((until - from) as f64 * at) as i64;
                loop {
                    let left = due - util::unix();
                    if left <= 0 {
                        break;
                    }
                    std::thread::sleep(Duration::from_secs(left.min(60) as u64));
                }
                let renewed = if util::unix() < until { self.ask(&self.api) } else { Ok(self.join()) };
                match renewed {
                    Ok(new) => {
                        info!("node {}: certificate renewed, good until {}", self.name, util::stamp(new));
                        until = new;
                    }
                    Err(e) => {
                        warn!("node {}: its certificate, good until {}, cannot be renewed: {e}; again in a minute", self.name, util::stamp(until));
                        std::thread::sleep(Duration::from_secs(60));
                    }
                }
            }
        }

        /// One request, made as `api`, up to the certificate, which is kept and shown; when it
        /// ends. Its private key never leaves the machine, and is on its disk before the
        /// request: a node stopped meanwhile finds its request again.
        pub(super) fn ask(&self, api: &Api) -> Result<i64, String> {
            let pending = self.dir.join("node-key.new");
            let key = match std::fs::read_to_string(&pending).ok().filter(|k| crate::pki::sign_data(k, b"").is_ok()) {
                Some(k) => k,
                None => {
                    let k = crate::pki::private_key()?;
                    private(&pending, &k)?;
                    k
                }
            };
            let (cn, usages) = (format!("{}{}", crate::nodeauth::PREFIX, self.name), ["digital signature", "client auth"]);
            let request = util::b64(crate::pki::certificate_request(&cn, &[crate::nodeauth::GROUP], &key)?.as_bytes());
            let mut o = json!({"apiVersion": "certificates.k8s.io/v1", "kind": "CertificateSigningRequest", "metadata": {},
                "spec": {"request": request, "signerName": SIGNER, "usages": usages, "expirationSeconds": self.life}});
            // Named after its public key: the same request found again, never another's.
            let public = public_key(&o["spec"]).ok_or("cannot read back the request")?;
            let name = format!("node-csr-{}", &crate::client::fingerprint(&[&public[..], cn.as_bytes()].concat())[..40]);
            o["metadata"]["name"] = json!(name);
            let read = |f: &str| std::fs::read_to_string(self.dir.join(f)).unwrap_or_default();
            if let Some(p) = proof(&request, &read("serving.crt"), &read("serving.key")) {
                o["metadata"]["annotations"] = json!({PROOF: p});
            }
            let mut c = api.conn();
            let refused = |e: Failure| match e.code {
                401 if api.token.is_some() => "the join key is refused: expired, revoked, or of another cluster; make another on a server (kib token create)".to_string(),
                0 => e.message,
                _ => e.to_string(),
            };
            match c.json("POST", "/apis/certificates.k8s.io/v1/certificatesigningrequests", Some(&o)) {
                Ok(_) => debug!("node {}: certificatesigningrequest {name} made", self.name),
                Err(e) if e.code == 409 => debug!("node {}: certificatesigningrequest {name} made before", self.name),
                Err(e) => return Err(refused(e)),
            }
            let path = format!("/apis/certificates.k8s.io/v1/certificatesigningrequests/{name}");
            let mut waited = 0u64;
            loop {
                let csr = match c.json("GET", &path, None) {
                    Ok(v) => v,
                    Err(e) if e.code == 0 || e.code >= 500 => json!({}),
                    Err(e) => return Err(refused(e)),
                };
                if let Some(cert) = util::unb64(s(&csr["status"]["certificate"])).filter(|c| !c.is_empty()) {
                    let text = format!("{}\n{key}", String::from_utf8_lossy(&cert).trim_end());
                    let until = self.show(&text)?;
                    private(&Self::file(&self.dir), &text)?;
                    let _ = std::fs::remove_file(&pending);
                    return Ok(until);
                }
                if let Some(no) = csr["status"]["conditions"].as_array().into_iter().flatten().find(|c| matches!(s(&c["type"]), "Denied" | "Failed")) {
                    // That request is answered for good: the next one is of another key.
                    let _ = std::fs::remove_file(&pending);
                    return Err(format!("certificatesigningrequest {name} {}: {}", if no["type"] == "Denied" { "denied" } else { "failed" }, s(&no["message"])));
                }
                if waited == 15 {
                    let what = if has(&csr, "Approved") { "signed: does the server have --cluster-signing-cert-file and --cluster-signing-key-file?" }
                        else { "approved: an administrator can, with kubectl certificate approve" };
                    warn!("node {}: certificatesigningrequest {name} is not yet {what}", self.name);
                }
                // Asked again from the start now and then: the key may be revoked, the request gone.
                if waited > 600 {
                    return Err(format!("certificatesigningrequest {name} has no answer"));
                }
                waited += 1;
                std::thread::sleep(Duration::from_secs(1));
            }
        }
    }

    /// A file only its owner reads, there whole or not at all.
    fn private(path: &Path, text: &str) -> Result<(), String> {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let part = path.with_extension("part");
        let write = || {
            std::fs::create_dir_all(path.parent().unwrap_or(Path::new("/")))?;
            let _ = std::fs::remove_file(&part);
            let mut f = std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&part)?;
            f.write_all(text.as_bytes())?;
            f.sync_all()?;
            std::fs::rename(&part, path)
        };
        write().map_err(|e| format!("{}: {e}", path.display()))
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::pki;

    #[test]
    fn a_join_key_is_told_from_any_other_token() {
        let k = new_key();
        assert!(parse(&k).is_some_and(|(id, secret)| id.len() == 6 && secret.len() == 16), "{k}");
        assert_ne!(k, new_key());
        for no in ["", "abcdef", "abcdef.0123456789abcde", "ABCDEF.0123456789abcdef", "abcdef.0123456789abcde!", "a.b.c", "abcdef.0123456789abcdef.x"] {
            assert!(parse(no).is_none(), "{no}");
        }
        assert_eq!((seconds("24h"), seconds("7d"), seconds("30m"), seconds("0"), seconds("x")), (Some(86400), Some(604800), Some(1800), Some(0), None));
    }

    #[test]
    fn a_key_expired_revoked_or_altered_is_nobodys() {
        let dir = std::env::temp_dir().join(format!("kib-join-key-{}", util::hex(&util::random(6))));
        let st = Store::open(&dir, None).unwrap();
        let k = "secrets/kube-system/bootstrap-token-abcdef";
        let (now, text) = (util::unix(), "abcdef.0123456789abcdef");
        let good = secret("abcdef", "0123456789abcdef", Some(now + 60), "a test");
        let who = |v: &Value| {
            st.write(|g| g.put(k, v.clone())).unwrap();
            user(&st.lock(), text)
        };
        assert_eq!(who(&good), Some(json!({"username": "system:bootstrap:abcdef", "groups": ["system:bootstrappers", "system:authenticated"]})));
        assert!(user(&st.lock(), "abcdef.0123456789abcdeX").is_none() && user(&st.lock(), "abcdef.0123456789abcdee").is_none() && user(&st.lock(), "ghijkl.0123456789abcdef").is_none());
        assert!(who(&secret("abcdef", "0123456789abcdef", None, "")).is_some(), "one that does not expire");
        assert!(who(&secret("abcdef", "0123456789abcdef", Some(now), "")).is_none(), "expired");
        for (what, change) in [("not to authenticate", json!({"data": {"usage-bootstrap-authentication": null}})), ("of another type", json!({"type": "Opaque"})), ("being deleted", json!({"metadata": {"deletionTimestamp": "2026-01-01T00:00:00Z"}})),
            ("an expiration nobody can read", json!({"data": {"expiration": util::b64(b"tomorrow")}}))] {
            let mut v = good.clone();
            obj::merge(&mut v, &change, false);
            assert!(who(&v).is_none(), "{what}");
        }
        // Extra groups, of the join keys' own only.
        let mut v = good.clone();
        v["data"]["auth-extra-groups"] = json!(util::b64(b"system:bootstrappers:gpu,system:masters"));
        assert_eq!(who(&v).unwrap()["groups"], json!(["system:bootstrappers", "system:bootstrappers:gpu", "system:authenticated"]));
        st.write(|g| g.del(k)).unwrap();
        assert!(user(&st.lock(), text).is_none(), "revoked");
        // Time takes the expired one away, and keeps the good.
        st.write(|g| {
            g.put(k, good.clone());
            g.put("secrets/kube-system/bootstrap-token-ghijkl", secret("ghijkl", "0123456789abcdef", Some(now - 5), ""));
        }).unwrap();
        sweep(&st, now);
        assert!(st.get(k).is_some() && st.get("secrets/kube-system/bootstrap-token-ghijkl").is_none());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A machine's directory, with the serving certificate `kib node` makes first.
    fn machine(dir: &std::path::Path, name: &str) -> (std::path::PathBuf, String) {
        let d = dir.join(name);
        std::fs::create_dir_all(&d).unwrap();
        let (crt, key) = pki::self_signed("system:node:n1", &[], &["n1".into()], 3600).unwrap();
        std::fs::write(d.join("serving.crt"), &crt).unwrap();
        std::fs::write(d.join("serving.key"), key).unwrap();
        (d, crate::client::fingerprint(&pki::pem_block(&crt, "CERTIFICATE").unwrap()))
    }

    #[test]
    fn a_machine_joins_with_a_key_and_is_that_node_alone() {
        let dir = std::env::temp_dir().join(format!("kib-join-{}", util::hex(&util::random(6))));
        let st = Store::open(&dir.join("state"), None).unwrap();
        crate::ctl::start(st.clone(), None);
        // A server over TLS, as main makes it: its certificate and the clients' of one CA.
        let (ca, ca_key) = pki::tests::ca();
        let (cert, key) = pki::issue_server(ca, ca_key, "kib-1", &["127.0.0.1".parse().unwrap()], &["localhost".into()], 3600).unwrap();
        let file = |name: &str, text: &str| {
            std::fs::write(dir.join(name), text).unwrap();
            dir.join(name).to_string_lossy().into_owned()
        };
        let ca = file("ca.pem", ca);
        let tls = crate::tls(&file("server.pem", &cert), &file("server-key.pem", &key), Some(&ca)).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base = crate::client::Url::parse(&format!("https://{}", listener.local_addr().unwrap())).unwrap();
        let sv = crate::api::Server { st: st.clone(), tls: Some(tls), token: Some("the-administrators".into()) };
        std::thread::spawn(move || crate::api::serve(sv, listener));
        let as_token = |t: &str| Api { base: base.clone(), token: Some(t.into()), tls: Some(crate::client::tls_config(Some(&ca)).unwrap()) };
        let admin = as_token("the-administrators");
        let kib_token = |words: &str| cli(&admin, &words.split(' ').map(String::from).collect::<Vec<_>>(), &|_| Ok(String::new()));
        kib_token("create abcdef.0123456789abcdef --ttl 1h").unwrap();
        kib_token("create abcdef.0123456789abcdef --ttl 2h").unwrap(); // the same again: for longer
        assert!(kib_token("create abcdef.fedcba9876543210").is_err(), "another key of that id");

        // The key itself: a node's certificate asked for, and nothing else.
        let holder = as_token("abcdef.0123456789abcdef");
        let csrs = "/apis/certificates.k8s.io/v1/certificatesigningrequests";
        let code = |api: &Api, method: &str, path: &str, body: Value| api.conn().json(method, path, (!body.is_null()).then_some(&body)).map_or_else(|e| e.code, |_| 200);
        for path in ["/api/v1/secrets", "/api/v1/namespaces/kube-system/secrets/bootstrap-token-abcdef", "/api/v1/nodes", "/api/v1/pods", "/apis/apps/v1/deployments", "/metrics"] {
            assert_eq!(code(&holder, "GET", path, Value::Null), 403, "{path}");
        }
        assert_eq!(code(&holder, "POST", "/api/v1/nodes", json!({"metadata": {"name": "n1"}})), 403);
        // Nor a server let into the control plane, which is given the keys the servers share.
        let no_server = |api: &Api| {
            assert_eq!(code(api, "POST", "/raft/v1/members", json!({"addr": "127.0.0.1:1"})), 403);
            assert_eq!(code(api, "DELETE", "/raft/v1/members/1", Value::Null), 403);
        };
        no_server(&holder);
        let ask_for = |cn: &str, orgs: &[&str], signer: &str, usage: &str| {
            let request = util::b64(pki::certificate_request(cn, orgs, &pki::private_key().unwrap()).unwrap().as_bytes());
            json!({"metadata": {"generateName": "x-"}, "spec": {"request": request, "signerName": signer, "usages": [usage]}})
        };
        for (what, body) in [("a user", ask_for("jane", &["system:nodes"], SIGNER, "client auth")), ("an administrator", ask_for("system:node:n1", &["system:nodes", "system:masters"], SIGNER, "client auth")),
            ("a node in no group", ask_for("system:node:n1", &[], SIGNER, "client auth")), ("a server of the control plane", ask_for("kib-raft-1", &["system:nodes"], SIGNER, "client auth")),
            ("another signer", ask_for("system:node:n1", &["system:nodes"], "kubernetes.io/kube-apiserver-client", "client auth")), ("a server's use", ask_for("system:node:n1", &["system:nodes"], SIGNER, "server auth")),
            ("a name no Node has", ask_for("system:node:N/1", &["system:nodes"], SIGNER, "client auth"))] {
            assert_eq!(code(&holder, "POST", csrs, body), 403, "{what}");
        }
        assert_eq!(code(&as_token("abcdef.0000000000000000"), "GET", csrs, Value::Null), 401);

        // A machine joins: it is n1 from then on, held to what is n1's.
        let key_file = std::path::PathBuf::from(file("join-key", "abcdef.0123456789abcdef\n"));
        let identity = |d: &std::path::Path, name: &str| Arc::new(Identity::new(name, d, Some(key_file.clone()), base.clone(), Some(&ca)).unwrap());
        let (d1, sha) = machine(&dir, "machine-1");
        let one = identity(&d1, "n1");
        assert_eq!(code(&one.api(), "GET", "/api/v1/nodes", Value::Null), 401, "no certificate yet");
        let mut kept = one.api().conn();
        assert_eq!(kept.json("GET", "/api/v1/nodes", None).unwrap_err().code, 401);
        one.clone().obtain();
        assert!(Identity::file(&d1).exists() && !d1.join("node-key.new").exists());
        assert_eq!(std::os::unix::fs::PermissionsExt::mode(&std::fs::metadata(Identity::file(&d1)).unwrap().permissions()) & 0o777, 0o600);
        assert!(kept.json("GET", "/api/v1/nodes", None).is_ok(), "a connection refused before is made again, with the certificate");
        let node = |name: &str, sha: &str| json!({"apiVersion": "v1", "kind": "Node", "metadata": {"name": name, "annotations": {pki::SERVING_ANNOTATION: sha}}});
        let n1 = one.api();
        assert_eq!(n1.conn().json("POST", "/apis/authentication.k8s.io/v1/selfsubjectreviews", Some(&json!({}))).unwrap()["status"]["userInfo"],
            json!({"username": "system:node:n1", "groups": ["system:nodes", "system:authenticated"]}));
        assert_eq!(code(&n1, "POST", "/api/v1/nodes", node("n2", "")), 403);
        assert_eq!(code(&n1, "POST", "/api/v1/nodes", node("n1", &sha)), 200);
        for path in ["/api/v1/secrets", "/api/v1/namespaces/kube-system/secrets/bootstrap-token-abcdef", "/api/v1/pods"] {
            assert_eq!(code(&n1, "GET", path, Value::Null), 403, "{path}");
        }
        no_server(&n1);
        // It renews by itself, for another key each time.
        let before = std::fs::read_to_string(Identity::file(&d1)).unwrap();
        one.ask(&n1).unwrap();
        assert_ne!(before, std::fs::read_to_string(Identity::file(&d1)).unwrap());
        assert_eq!(code(&n1, "GET", "/api/v1/nodes/n1", Value::Null), 200);
        // So does all it asks the servers one by one, and their list.
        assert_eq!(n1.ask_each("/api/v1/nodes/n1")[0].1.as_ref().map(|v| s(&v["metadata"]["name"])), Some("n1"));
        assert_eq!(code(&n1, "GET", "/raft/v1/status", Value::Null), 200);

        // Another machine that says it is n1 is not; the same one, its certificate lost, is.
        let (d2, _) = machine(&dir, "machine-2");
        let two = identity(&d2, "n1");
        let holding = |i: &Identity| Api { token: Some("abcdef.0123456789abcdef".into()), ..i.bare.clone() };
        let why = two.ask(&holding(&two)).unwrap_err();
        assert!(why.contains("denied") && why.contains("a node named n1 is in the cluster already"), "{why}");
        assert!(!Identity::file(&d2).exists());
        std::fs::remove_file(Identity::file(&d1)).unwrap();
        one.ask(&holding(&one)).unwrap();
        // Its Node deleted, the name is free, for one machine: the first of two to ask.
        assert_eq!(code(&admin, "DELETE", "/api/v1/nodes/n1", Value::Null), 200);
        let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while st.lock().list("certificatesigningrequests/").any(|(_, o)| node_of(&o.value()["spec"]).is_ok_and(|n| n == "n1") && has(&o.value(), "Approved")) {
            assert!(std::time::Instant::now() < until, "the requests of a deleted Node stay");
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        two.ask(&holding(&two)).unwrap();
        std::fs::remove_file(d1.join("node.pem")).unwrap();
        let why = one.ask(&holding(&one)).unwrap_err();
        assert!(why.contains("another machine asked for the name n1 first"), "{why}");

        // A machine of a cloud's group in the place of another, under its name: once that one has
        // not been heard of for a while, and with the group's key only.
        kib_token("create groupk.0123456789abcdef --ttl 0 --replace-lost --description a-group").unwrap();
        let with = |i: &Identity, key: &str| Api { token: Some(key.into()), ..i.bare.clone() };
        let (d4, _) = machine(&dir, "machine-4");
        let four = identity(&d4, "n4");
        let was = |ready: &str, since: i64, renewed: i64| {
            let ago = |t: i64| util::stamp(util::unix() - t);
            st.write(|g| {
                g.put("nodes//n4", json!({"apiVersion": "v1", "kind": "Node", "metadata": {"name": "n4", "uid": "the-first", "creationTimestamp": ago(60), "annotations": {pki::SERVING_ANNOTATION: "another"}},
                    "status": {"conditions": [{"type": "Ready", "status": ready, "lastTransitionTime": ago(since)}]}}));
                g.put("leases/kube-node-lease/n4", json!({"apiVersion": "coordination.k8s.io/v1", "kind": "Lease", "metadata": {"name": "n4", "namespace": "kube-node-lease"}, "spec": {"renewTime": ago(renewed)}}));
            }).unwrap();
        };
        for (what, key, ready, since, renewed) in [("a node that lives", "groupk", "True", 8000, 2), ("one that lives, its server just back", "groupk", "True", 8000, 8000), ("one lost a moment ago", "groupk", "Unknown", 200, 240),
            ("one not Ready that still says so", "groupk", "False", 8000, 2), ("one lost, with a key of another kind", "abcdef", "Unknown", 8000, 8000)] {
            was(ready, since, renewed);
            let why = four.ask(&with(&four, &format!("{key}.0123456789abcdef"))).unwrap_err();
            assert!(why.contains("a node named n4 is in the cluster already"), "{what}: {why}");
            assert_eq!(st.get("nodes//n4").unwrap().value()["metadata"]["uid"], "the-first", "{what}");
        }
        was("Unknown", 301, 341);
        four.ask(&with(&four, "groupk.0123456789abcdef")).unwrap();
        assert!(st.get("nodes//n4").is_none(), "the lost node's Node stays");
        // Nor does it wait for one that was let in and never came.
        let (d5, _) = machine(&dir, "machine-5");
        let five = identity(&d5, "n4");
        let why = five.ask(&with(&five, "groupk.0123456789abcdef")).unwrap_err();
        assert!(why.contains("another machine asked for the name n4 first"), "{why}");
        st.write(|g| {
            let all: Vec<(String, Value)> = g.list("certificatesigningrequests/").map(|(k, o)| (k.to_string(), o.value())).collect();
            for (k, mut c) in all {
                c["metadata"]["creationTimestamp"] = json!(util::stamp(util::unix() - LOST));
                g.put(&k, c);
            }
        }).unwrap();
        assert!(five.ask(&with(&five, "abcdef.0123456789abcdef")).unwrap_err().contains("asked for the name n4 first"));
        five.ask(&with(&five, "groupk.0123456789abcdef")).unwrap();

        // Revoked, the key lets nobody in; the node that joined stays.
        kib_token("list").unwrap();
        kib_token("revoke abcdef").unwrap();
        assert!(kib_token("revoke abcdef").is_err());
        let (d3, _) = machine(&dir, "machine-3");
        let three = identity(&d3, "n3");
        let why = three.ask(&holding(&three)).unwrap_err();
        assert!(why.contains("the join key is refused"), "{why}");
        assert_eq!(code(&two.api(), "GET", "/api/v1/nodes", Value::Null), 200);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_proof_is_of_one_request() {
        let dir = std::env::temp_dir().join(format!("kib-join-proof-{}", util::hex(&util::random(6))));
        let (d, sha) = machine(&dir, "m");
        let read = |f: &str| std::fs::read_to_string(d.join(f)).unwrap();
        let csr = |request: &str, proof: &str| json!({"metadata": {"annotations": {PROOF: proof}}, "spec": {"request": request}});
        let p = proof("mine", &read("serving.crt"), &read("serving.key")).unwrap();
        assert!(proven(&csr("mine", &p), &sha));
        assert!(!proven(&csr("another", &p), &sha), "copied to another request");
        assert!(!proven(&csr("mine", &p), &sha.replace(&sha[..1], "z")) && !proven(&csr("mine", &p), "") && !proven(&csr("mine", ""), &sha));
        // The certificate is public: without its key it proves nothing.
        let (_, other_key) = pki::self_signed("system:node:n1", &[], &["n1".into()], 3600).unwrap();
        assert!(!proven(&csr("mine", &proof("mine", &read("serving.crt"), &other_key).unwrap()), &sha));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
