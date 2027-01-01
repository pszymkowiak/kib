//! Service account tokens, as the API server issues and checks them: JWTs signed with the
//! server's key (ES256, kept in its state directory), bound to a service account and
//! optionally a pod, with an audience and an expiry; TokenRequest, TokenReview, the
//! OIDC discovery document and its JWKS (/.well-known/openid-configuration, /openid/v1/jwks).
use ring::rand::SystemRandom;
use ring::signature::{EcdsaKeyPair, KeyPair, UnparsedPublicKey, ECDSA_P256_SHA256_FIXED, ECDSA_P256_SHA256_FIXED_SIGNING};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::OnceLock;

/// Who issues unless `--service-account-issuer` says otherwise: the name pods reach the API server
/// by, as kubeadm sets it. Not of the --cluster-domain: a cluster given another one would refuse
/// the tokens it has issued.
const ISSUER: &str = "https://kubernetes.default.svc.cluster.local";

/// `--service-account-issuer`, as kube-apiserver takes it several times: the first issues, the
/// tokens of all are taken (those of an issuer the cluster had before).
static ISSUERS: OnceLock<Vec<String>> = OnceLock::new();

pub fn set_issuers(list: &str) -> Result<(), String> {
    let all: Vec<String> = list.split(',').map(|i| i.trim().to_string()).filter(|i| !i.is_empty()).collect();
    if let Some(bad) = all.iter().find(|i| i.contains(char::is_whitespace) || i.contains(':') && crate::client::Url::parse(i).is_err()) {
        return Err(format!("{bad}: a URL expected, as {ISSUER}"));
    }
    if !all.is_empty() {
        let _ = ISSUERS.set(all);
    }
    Ok(())
}

/// The issuers given, for another server of the same control plane.
pub fn given_issuers() -> Option<String> {
    ISSUERS.get().map(|l| l.join(","))
}

fn issuers() -> Vec<&'static str> {
    ISSUERS.get().map_or(vec![ISSUER], |l| l.iter().map(String::as_str).collect())
}

/// Who issues the tokens made now, which is also the audience of the API's own.
pub fn issuer() -> &'static str {
    issuers()[0]
}

/// Whether this audience is the API server: any of its issuers, as kube-apiserver's --api-audiences.
pub fn is_api(audience: &str) -> bool {
    issuers().contains(&audience)
}

struct Key {
    pair: EcdsaKeyPair,
    kid: String,
    pkcs8: Vec<u8>,
}

static KEY: OnceLock<Key> = OnceLock::new();

/// The server's signing key: read from `dir/sa.key` (PKCS#8), made there the first time.
pub fn init(dir: &Path) -> Result<(), String> {
    let path = dir.join("sa.key");
    // Empty, it never was a key: up to 0.5.72, the power lost within seconds of the first start
    // left it so, and no start went further.
    if std::fs::metadata(&path).is_ok_and(|m| m.is_file() && m.len() == 0) {
        std::fs::remove_file(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    }
    init_at(&path)
}

/// `init` with the key at this path (`--service-account-key-file`): the servers of a
/// replicated control plane share one, so each takes the tokens of the others.
pub fn init_at(path: &Path) -> Result<(), String> {
    let path = path.to_path_buf();
    let rng = SystemRandom::new();
    let pkcs8 = match std::fs::read(&path) {
        Ok(b) => b,
        Err(_) => {
            let doc = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).map_err(|_| "cannot make a signing key")?;
            let b = doc.as_ref().to_vec();
            crate::util::write_atomic(&path, &b, 0o600).map_err(|e| format!("{}: {e}", path.display()))?;
            b
        }
    };
    let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &pkcs8, &rng).map_err(|_| format!("{}: not an ES256 key", path.display()))?;
    let kid = b64url(&crate::util::sha1(pair.public_key().as_ref()));
    let _ = KEY.set(Key { pair, kid, pkcs8 });
    Ok(())
}

/// The key's file (PKCS#8 DER), for another server of the same control plane.
pub fn key() -> Option<&'static [u8]> {
    KEY.get().map(|k| k.pkcs8.as_slice())
}

fn b64url(b: &[u8]) -> String {
    crate::util::b64(b).trim_end_matches('=').replace('+', "-").replace('/', "_")
}

fn unb64url(s: &str) -> Option<Vec<u8>> {
    let mut t = s.replace('-', "+").replace('_', "/");
    while t.len() % 4 != 0 {
        t.push('=');
    }
    crate::util::unb64(&t)
}

/// What a token is bound to.
pub struct Binding<'a> {
    pub namespace: &'a str,
    pub account: &'a str,
    pub account_uid: &'a str,
    pub pod: Option<(&'a str, &'a str)>,
    pub node: Option<(&'a str, &'a str)>,
    /// A token kept in a Secret (kubernetes.io/service-account-token): valid while it is.
    pub secret: Option<(&'a str, &'a str)>,
}

/// A signed token for the service account; its expiry (unix seconds).
pub fn issue(b: &Binding, audiences: &[String], seconds: i64) -> Result<(String, i64), String> {
    issue_as(issuer(), b, audiences, seconds)
}

fn issue_as(issuer: &str, b: &Binding, audiences: &[String], seconds: i64) -> Result<(String, i64), String> {
    let key = KEY.get().ok_or("the API server has no service account key")?;
    let now = crate::util::unix();
    let exp = now + seconds;
    let mut k8s = json!({"namespace": b.namespace, "serviceaccount": {"name": b.account, "uid": b.account_uid}});
    if let Some((name, uid)) = b.pod {
        k8s["pod"] = json!({"name": name, "uid": uid});
    }
    if let Some((name, uid)) = b.node {
        k8s["node"] = json!({"name": name, "uid": uid});
    }
    if let Some((name, uid)) = b.secret {
        k8s["secret"] = json!({"name": name, "uid": uid});
    }
    let claims = json!({"iss": issuer, "sub": format!("system:serviceaccount:{}:{}", b.namespace, b.account), "aud": audiences,
        "exp": exp, "iat": now, "nbf": now, "jti": crate::util::uid(), "kubernetes.io": k8s});
    let head = json!({"alg": "ES256", "typ": "JWT", "kid": key.kid});
    let signing = format!("{}.{}", b64url(head.to_string().as_bytes()), b64url(claims.to_string().as_bytes()));
    let sig = key.pair.sign(&SystemRandom::new(), signing.as_bytes()).map_err(|_| "cannot sign")?;
    Ok((format!("{signing}.{}", b64url(sig.as_ref())), exp))
}

/// The claims of a token this server signed, still valid; None otherwise.
pub fn verify(token: &str) -> Option<Value> {
    verify_of(token, &issuers())
}

fn verify_of(token: &str, issuers: &[&str]) -> Option<Value> {
    let key = KEY.get()?;
    let mut parts = token.split('.');
    let (h, c, sig) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    let public = UnparsedPublicKey::new(&ECDSA_P256_SHA256_FIXED, key.pair.public_key().as_ref());
    public.verify(format!("{h}.{c}").as_bytes(), &unb64url(sig)?).ok()?;
    let claims: Value = serde_json::from_slice(&unb64url(c)?).ok()?;
    let now = crate::util::unix();
    (claims["iss"].as_str().is_some_and(|i| issuers.contains(&i)) && claims["exp"].as_i64().map_or(false, |e| e > now) && claims["nbf"].as_i64().map_or(true, |n| n <= now + 60)).then_some(claims)
}

/// The audiences a token's claims name (one string or a list).
pub fn audiences(claims: &Value) -> Vec<String> {
    match &claims["aud"] {
        Value::String(a) => vec![a.clone()],
        v => v.as_array().into_iter().flatten().filter_map(|a| a.as_str().map(String::from)).collect(),
    }
}

/// The user a token's claims name, as TokenReview reports it.
pub fn user(claims: &Value) -> Value {
    let k = &claims["kubernetes.io"];
    let ns = k["namespace"].as_str().unwrap_or("");
    let mut extra = json!({});
    if let Some(p) = k["pod"].as_object() {
        extra["authentication.kubernetes.io/pod-name"] = json!([p.get("name")]);
        extra["authentication.kubernetes.io/pod-uid"] = json!([p.get("uid")]);
    }
    if let Some(n) = k["node"].as_object() {
        extra["authentication.kubernetes.io/node-name"] = json!([n.get("name")]);
        extra["authentication.kubernetes.io/node-uid"] = json!([n.get("uid")]);
    }
    extra["authentication.kubernetes.io/credential-id"] = json!([format!("JTI={}", claims["jti"].as_str().unwrap_or(""))]);
    json!({"username": claims["sub"], "uid": k["serviceaccount"]["uid"], "groups": ["system:serviceaccounts", format!("system:serviceaccounts:{ns}"), "system:authenticated"], "extra": extra})
}

pub fn discovery() -> Value {
    let issuer = issuer();
    json!({"issuer": issuer, "jwks_uri": format!("{}/openid/v1/jwks", issuer.trim_end_matches('/')), "response_types_supported": ["id_token"],
        "subject_types_supported": ["public"], "id_token_signing_alg_values_supported": ["ES256"]})
}

pub fn jwks() -> Value {
    let Some(key) = KEY.get() else { return json!({"keys": []}) };
    // An uncompressed P-256 point: 0x04, then x and y.
    let p = key.pair.public_key().as_ref();
    json!({"keys": [{"use": "sig", "kty": "EC", "kid": key.kid, "crv": "P-256", "alg": "ES256", "x": b64url(&p[1..33]), "y": b64url(&p[33..65])}]})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_round_trip() {
        let dir = std::env::temp_dir().join(format!("kib-sa-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        // What a power cut left of a key that was being made is no key: another is made.
        std::fs::write(dir.join("sa.key"), "").unwrap();
        init(&dir).unwrap();
        #[cfg(unix)]
        {
            let mode = std::os::unix::fs::PermissionsExt::mode(&std::fs::metadata(dir.join("sa.key")).unwrap().permissions());
            assert_eq!(mode & 0o777, 0o600);
        }
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
        // One that is damaged is refused.
        std::fs::write(dir.join("other.key"), "x").unwrap();
        assert!(init_at(&dir.join("other.key")).unwrap_err().contains("not an ES256 key"));
        let b = Binding { namespace: "ns", account: "default", account_uid: "u1", pod: Some(("p", "u2")), node: None, secret: None };
        let (t, exp) = issue(&b, &["api".to_string()], 600).unwrap();
        assert!(exp > crate::util::unix());
        let c = verify(&t).unwrap();
        assert_eq!(c["sub"], "system:serviceaccount:ns:default");
        assert_eq!(user(&c)["extra"]["authentication.kubernetes.io/pod-name"], json!(["p"]));
        // Another issuer: the tokens there are, issued by the one before, only while it is named too.
        assert_eq!(c["iss"], ISSUER);
        let (new, _) = issue_as("https://oidc.example", &b, &["api".to_string()], 600).unwrap();
        assert!(verify_of(&new, &["https://oidc.example", ISSUER]).is_some() && verify_of(&t, &["https://oidc.example", ISSUER]).is_some());
        assert!(verify_of(&t, &["https://oidc.example"]).is_none() && verify(&new).is_none());
        assert!(set_issuers("https://a.example, not a url:").is_err() && set_issuers("").is_ok() && given_issuers().is_none());
        let mut bad = t.clone();
        bad.push('x');
        assert!(verify(&bad).is_none());
        assert_eq!(jwks()["keys"][0]["crv"], "P-256");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
