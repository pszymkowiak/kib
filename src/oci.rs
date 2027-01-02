//! Pulls a container image from its registry and unpacks it into one
//! directory, built once per image reference and shared read-only, as the
//! lower layer of an overlay, by every pod that uses it.
use crate::{client, util};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fs;
use std::cell::RefCell;
use std::io::{self, BufRead, Read};
use std::path::{Component, Path, PathBuf};

type R<T> = Result<T, String>;

fn e(x: impl std::fmt::Display) -> String {
    x.to_string()
}

const MANIFESTS: &str = "application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json";

struct Registry {
    host: String,
    repo: String,
    /// The Authorization header, once the registry asked for one.
    auth: Option<String>,
    /// `user:password` for this registry, from the pod's pull secrets.
    login: Option<String>,
}

/// A registry's credentials, from a pull secret: its host (as the secret names it, without
/// scheme or path) and `user:password`.
#[derive(Clone, Debug, PartialEq)]
pub struct Cred {
    pub host: String,
    pub login: String,
}

/// Registries reached over plain HTTP (`--insecure-registries`), besides localhost.
static INSECURE: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();

pub fn set_insecure(hosts: Vec<String>) {
    let _ = INSECURE.set(hosts);
}

/// Registries containerd reaches over plain HTTP, as its hosts.toml files say
/// (`/etc/containerd/certs.d/<host>/hosts.toml` with `server = "http://..."`): a node taken
/// over from kubelet pulls from them as it did.
pub fn containerd_http_hosts(dir: &std::path::Path) -> Vec<String> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let Ok(toml) = std::fs::read_to_string(e.path().join("hosts.toml")) else { continue };
        let http = toml.lines().map(str::trim).any(|l| {
            let v = l.strip_prefix("server").map(|r| r.trim_start().trim_start_matches('=').trim().trim_matches('"'));
            v.is_some_and(|v| v.starts_with("http://"))
        });
        if http {
            out.push(e.file_name().to_string_lossy().to_ascii_lowercase());
        }
    }
    out.sort();
    out
}

/// A host as a pull secret's key names it: `https://index.docker.io/v1/`, `ghcr.io`, `r.lan:5000`.
fn host_of(key: &str) -> String {
    let h = key.split("://").last().unwrap_or(key).split('/').next().unwrap_or("").to_ascii_lowercase();
    match h.as_str() {
        "index.docker.io" | "docker.io" => "registry-1.docker.io".into(),
        _ => h,
    }
}

/// The credentials of pull secrets (kubernetes.io/dockerconfigjson or dockercfg), in order.
pub fn creds(secrets: &[Value]) -> Vec<Cred> {
    let mut out = Vec::new();
    for sec in secrets {
        let decoded = |k: &str| sec["data"][k].as_str().and_then(util::unb64).and_then(|b| serde_json::from_slice::<Value>(&b).ok());
        let auths = match decoded(".dockerconfigjson") {
            Some(c) => c["auths"].clone(),
            None => decoded(".dockercfg").unwrap_or(Value::Null),
        };
        for (k, v) in auths.as_object().into_iter().flatten() {
            let login = match (v["username"].as_str(), v["password"].as_str()) {
                (Some(u), Some(p)) if !u.is_empty() => Some(format!("{u}:{p}")),
                _ => v["auth"].as_str().and_then(util::unb64).and_then(|b| String::from_utf8(b).ok()).filter(|l| l.contains(':')),
            };
            if let Some(login) = login {
                out.push(Cred { host: host_of(k), login });
            }
        }
    }
    out
}

/// Why a registry gave nothing.
enum No {
    /// It answered: not to these credentials, or it has no such thing.
    Refused(String),
    /// It has no answer for now (a server's trouble, a rate limit).
    Unreachable(String),
    /// Nobody answers there.
    Silent(String),
}

impl No {
    /// What an HTTP status other than success means.
    fn status(code: u16, why: String) -> No {
        if (400..500).contains(&code) && code != 408 && code != 429 { No::Refused(why) } else { No::Unreachable(why) }
    }
}

impl From<No> for String {
    fn from(no: No) -> String {
        match no {
            No::Refused(why) | No::Unreachable(why) | No::Silent(why) => why,
        }
    }
}

impl Registry {
    /// GET under `/v2/<repo>/`, answering the registry's challenge: Basic with the pod's
    /// credentials, or Bearer with a pull token (asked with them, or anonymously). A token lasts
    /// a few minutes, less than a large image's pull: challenged again, another is asked.
    fn get(&mut self, path: &str, accept: &str) -> Result<(client::Response, client::Reader), No> {
        self.ask("GET", path, accept)
    }

    fn ask(&mut self, method: &str, path: &str, accept: &str) -> Result<(client::Response, client::Reader), No> {
        let plain = self.host.starts_with("localhost") || self.host.starts_with("127.") || INSECURE.get().is_some_and(|l| l.iter().any(|h| *h == self.host));
        let url = format!("{}://{}/v2/{}/{path}", if plain { "http" } else { "https" }, self.host, self.repo);
        let mut answered = false;
        loop {
            let mut hs = vec![("Accept", accept)];
            if let Some(a) = &self.auth {
                hs.push(("Authorization", a.as_str()));
            }
            let (resp, body) = client::fetch(method, &url, &hs).map_err(|x| No::Silent(format!("{url}: {x}")))?;
            debug!("registry {}: {method} /v2/{}/{path}: HTTP {}", self.host, self.repo, resp.status);
            match resp.status {
                200..=299 => return Ok((resp, body)),
                401 if !answered => {
                    self.auth = Some(self.answer(&url, resp.header("www-authenticate").unwrap_or(""))?);
                    answered = true;
                }
                401 if self.login.is_none() => return Err(No::Refused(format!("{url}: unauthorized (no pull secret for {})", self.host))),
                401 => return Err(No::Refused(format!("{url}: unauthorized"))),
                code => return Err(No::status(code, format!("{url}: HTTP {code}"))),
            }
        }
    }

    /// The Authorization header a challenge of the registry (WWW-Authenticate) asks for.
    fn answer(&self, url: &str, challenge: &str) -> Result<String, No> {
        let basic = self.login.as_ref().map(|l| format!("Basic {}", util::b64(l.as_bytes())));
        if challenge.to_ascii_lowercase().starts_with("basic") {
            debug!("registry {}: basic auth asked, {}", self.host, if basic.is_some() { "with the pod's pull secret" } else { "and no pull secret" });
            return basic.ok_or(No::Refused(format!("{url}: the registry asks for credentials, and the pod's pull secrets have none for {}", self.host)));
        }
        let field = |k: &str| challenge.split(&format!("{k}=\"")).nth(1).and_then(|x| x.split('"').next()).unwrap_or("").to_string();
        let scope = format!("repository:{}:pull", self.repo);
        let realm = format!("{}?service={}&scope={}", field("realm"), client::q(&field("service")), client::q(&scope));
        let mut th = Vec::new();
        if let Some(b) = &basic {
            th.push(("Authorization", b.as_str()));
        }
        let (r, b) = client::get(&realm, &th).map_err(|x| No::Silent(format!("registry token: {x}")))?;
        // The realm without its query: the scope is in the line above, never a secret.
        let with = if basic.is_some() { " (with the pod's pull secret)" } else { "" };
        debug!("registry {}: token from {}: HTTP {}{with}", self.host, field("realm"), r.status);
        if r.status != 200 {
            return Err(No::status(r.status, format!("registry token: HTTP {}{with}", r.status)));
        }
        let t = json(b).map_err(No::Unreachable)?;
        let token = t["token"].as_str().or(t["access_token"].as_str()).ok_or(No::Unreachable("the registry gave no token".into()))?;
        Ok(format!("Bearer {token}"))
    }
}

/// The most a manifest or an image's configuration may weigh (containerd's limit is 8 MiB).
const DOCUMENT: u64 = 16 << 20;

/// A manifest or a configuration, which must be of the digest it was asked by (or is said to
/// have) when there is one: what a registry, or who answers in its place, sends instead is
/// refused. With its digest.
fn document(r: impl Read, digest: Option<&str>) -> R<(Value, String)> {
    let mut b = Vec::new();
    r.take(DOCUMENT + 1).read_to_end(&mut b).map_err(e)?;
    if b.len() as u64 > DOCUMENT {
        return Err(format!("{}: over {} MiB", digest.unwrap_or("the manifest"), DOCUMENT >> 20));
    }
    let got = match digest.and_then(|d| d.split_once(':')) {
        Some(("sha512", _)) => format!("sha512:{}", util::hex(&sha2::Sha512::digest(&b))),
        Some((algorithm, _)) if algorithm != "sha256" => return Err(format!("digest algorithm {algorithm} is not supported")),
        _ => format!("sha256:{}", util::hex(&Sha256::digest(&b))),
    };
    if digest.is_some_and(|d| d != got) {
        return Err(format!("{}: the registry sent something else ({got})", digest.unwrap_or("")));
    }
    Ok((serde_json::from_slice(&b).map_err(e)?, got))
}

fn json(mut r: client::Reader) -> R<Value> {
    let mut b = Vec::new();
    r.read_to_end(&mut b).map_err(e)?;
    serde_json::from_slice(&b).map_err(e)
}

/// Registry host, repository and tag or digest of an image reference, with Docker Hub's defaults.
fn parse(image: &str) -> (String, String, String) {
    let (name, reference) = match (image.rsplit_once('@'), image.rsplit_once(':')) {
        // name:tag@digest: the digest says which image; the tag is only a label then.
        (Some((n, digest)), _) => (n.rsplit_once(':').filter(|(_, t)| !t.contains('/')).map_or(n, |(n, _)| n), digest),
        (None, Some((n, tag))) if !tag.contains('/') => (n, tag),
        _ => (image, "latest"),
    };
    let (host, repo) = match name.split_once('/') {
        Some((h, r)) if h.contains('.') || h.contains(':') || h == "localhost" => (h, r.to_string()),
        _ => ("docker.io", name.to_string()),
    };
    let (host, repo) = match host {
        "docker.io" if repo.contains('/') => ("registry-1.docker.io", repo),
        "docker.io" => ("registry-1.docker.io", format!("library/{repo}")),
        h => (h, repo),
    };
    (host.to_string(), repo, reference.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hard_links_inside_the_image() {
        let d = std::env::temp_dir().join(format!("kib-links-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(&d).unwrap();
        let root = fs::canonicalize(&d).unwrap();
        let mut b = tar::Builder::new(Vec::new());
        let file = |b: &mut tar::Builder<Vec<u8>>, p: &str, body: &[u8]| {
            let mut h = tar::Header::new_gnu();
            h.set_size(body.len() as u64);
            h.set_mode(0o644);
            // The test's own user: owners are kept, and only root may give files away.
            h.set_uid(unsafe { libc::getuid() } as u64);
            h.set_gid(unsafe { libc::getgid() } as u64);
            h.set_mtime(0);
            h.set_entry_type(tar::EntryType::Regular);
            b.append_data(&mut h, p, body).unwrap();
        };
        let link = |b: &mut tar::Builder<Vec<u8>>, p: &str, to: &str| {
            let mut h = tar::Header::new_gnu();
            h.set_size(0);
            h.set_mode(0o644);
            // The test's own user: owners are kept, and only root may give files away.
            h.set_uid(unsafe { libc::getuid() } as u64);
            h.set_gid(unsafe { libc::getgid() } as u64);
            h.set_mtime(0);
            h.set_entry_type(tar::EntryType::Link);
            b.append_link(&mut h, p, to).unwrap();
        };
        file(&mut b, "etc/terminfo/v/vt200", b"vt");
        // Its directory not listed (the tar has none for it), the target absolute: in the image.
        link(&mut b, "etc/terminfo/w/vt220", "/etc/terminfo/v/vt200");
        link(&mut b, "etc/terminfo/v/vt102", "etc/terminfo/v/vt200");
        // Out of the image: left out, by its target, or through a symlink the image planted.
        link(&mut b, "etc/escape", "../../../etc/hostname");
        let outside = std::env::temp_dir().join(format!("kib-links-out-{}", std::process::id()));
        fs::create_dir_all(&outside).unwrap();
        let mut h = tar::Header::new_gnu();
        h.set_size(0);
        h.set_mode(0o777);
        h.set_uid(unsafe { libc::getuid() } as u64);
        h.set_gid(unsafe { libc::getgid() } as u64);
        h.set_mtime(0);
        h.set_entry_type(tar::EntryType::Symlink);
        b.append_link(&mut h, "etc/out", &outside).unwrap();
        link(&mut b, "etc/out/planted", "etc/terminfo/v/vt200");
        let data = b.into_inner().unwrap();
        let digest = format!("sha256:{}", util::hex(&Sha256::digest(&data)));
        layer(&data[..], &digest, &root).unwrap();
        assert_eq!(fs::read(root.join("etc/terminfo/w/vt220")).unwrap(), b"vt");
        assert_eq!(fs::read(root.join("etc/terminfo/v/vt102")).unwrap(), b"vt");
        use std::os::unix::fs::MetadataExt;
        assert_eq!(fs::metadata(root.join("etc/terminfo/w/vt220")).unwrap().ino(), fs::metadata(root.join("etc/terminfo/v/vt200")).unwrap().ino());
        assert!(fs::symlink_metadata(root.join("etc/escape")).is_err());
        assert!(fs::symlink_metadata(outside.join("planted")).is_err(), "nothing made outside the image");
        fs::remove_dir_all(&outside).unwrap();
        fs::remove_dir_all(&d).unwrap();
    }

    /// A registry of the paths given (under /v2/app/) that wants a token, each good for `uses`
    /// requests; `answer` may give another status to a request instead. Its address, and how many
    /// tokens it gave.
    fn token_registry(files: Vec<(String, Vec<u8>)>, uses: usize, answer: std::sync::Arc<dyn Fn(&str) -> Option<u16> + Send + Sync>) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use std::io::Write;
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let host = format!("127.0.0.1:{}", l.local_addr().unwrap().port());
        let tokens = std::sync::Arc::new(AtomicUsize::new(0));
        let (given, me) = (tokens.clone(), host.clone());
        std::thread::spawn(move || {
            let mut left = 0;
            for mut c in l.incoming().flatten() {
                let mut rd = io::BufReader::new(c.try_clone().unwrap());
                let (mut first, mut auth) = (String::new(), String::new());
                let _ = rd.read_line(&mut first);
                loop {
                    let mut h = String::new();
                    if rd.read_line(&mut h).unwrap_or(0) == 0 || h.trim().is_empty() {
                        break;
                    }
                    if let Some(v) = h.strip_prefix("Authorization: ") {
                        auth = v.trim().to_string();
                    }
                }
                let path = first.split_whitespace().nth(1).unwrap_or("").to_string();
                let look = first.starts_with("HEAD");
                let mut send = |code: u16, more: &str, body: &[u8]| {
                    let _ = write!(c, "HTTP/1.1 {code} X\r\n{more}Content-Length: {}\r\nConnection: close\r\n\r\n", body.len());
                    let _ = c.write_all(if look { b"" } else { body });
                };
                if path.starts_with("/token") {
                    left = uses;
                    send(200, "", format!("{{\"token\": \"t{}\"}}", given.fetch_add(1, SeqCst) + 1).as_bytes());
                } else if let Some(code) = answer(&if look { format!("HEAD {path}") } else { path.clone() }) {
                    send(code, "", b"");
                } else if left == 0 || auth != format!("Bearer t{}", given.load(SeqCst)) {
                    send(401, &format!("WWW-Authenticate: Bearer realm=\"http://{me}/token\",service=\"r\"\r\n"), b"");
                } else if let Some((_, body)) = files.iter().find(|(p, _)| path == format!("/v2/app/{p}")) {
                    left -= 1;
                    // Not told with a GET, as some registries do not.
                    send(200, &if look { format!("Docker-Content-Digest: sha256:{}\r\n", util::hex(&Sha256::digest(body))) } else { String::new() }, body);
                } else {
                    send(404, "", b"");
                }
            }
        });
        (host, tokens)
    }

    /// An image of two layers, as a registry's files; and its manifest's digest.
    fn small_image() -> (Vec<(String, Vec<u8>)>, String) {
        let sha = |b: &[u8]| format!("sha256:{}", util::hex(&Sha256::digest(b)));
        let (one, d1) = layer_of(&[("etc/one", Some("1"), None)]);
        let (two, d2) = layer_of(&[("etc/two", Some("2"), None)]);
        let config = br#"{"config": {"User": "1000"}}"#.to_vec();
        let layer = |d: &str| serde_json::json!({"digest": d, "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip"});
        let manifest = serde_json::json!({"config": {"digest": sha(&config)}, "layers": [layer(&d1), layer(&d2)]}).to_string().into_bytes();
        let top = sha(&manifest);
        (vec![("manifests/v1".into(), manifest.clone()), (format!("manifests/{top}"), manifest), (format!("blobs/{}", sha(&config)), config), (format!("blobs/{d1}"), one), (format!("blobs/{d2}"), two)], top)
    }

    #[test]
    fn a_token_that_ends_during_the_pull_is_renewed() {
        use std::sync::atomic::Ordering::SeqCst;
        let d = std::env::temp_dir().join(format!("kib-token-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        let (files, top) = small_image();
        // The manifest, the configuration, then the layers: a token for two of them only.
        let (host, tokens) = token_registry(files.clone(), 2, std::sync::Arc::new(|_| None));
        let root = pull(&format!("{host}/app:v1"), &d, false, &[], &|| false).unwrap();
        assert_eq!((fs::read(root.join("etc/one")).unwrap(), fs::read(root.join("etc/two")).unwrap()), (b"1".to_vec(), b"2".to_vec()));
        assert_eq!(tokens.load(SeqCst), 2);
        // No digest in the registry's answer: the manifest's own.
        assert_eq!(fs::read_to_string(root.with_extension("digest")).unwrap(), top);
        assert_eq!(listed(&d)[0]["names"], serde_json::json!([format!("{host}/app@{top}"), format!("{host}/app:v1")]));
        // One refused as soon as it is given is not asked for ever.
        let (host, tokens) = token_registry(files, 0, std::sync::Arc::new(|_| None));
        let no = pull(&format!("{host}/app:v1"), &d, false, &[], &|| false).unwrap_err();
        assert!(no.contains("unauthorized (no pull secret"), "{no}");
        assert_eq!(tokens.load(SeqCst), 1);
        fs::remove_dir_all(&d).unwrap();
    }

    /// Asked for its latest, an image that did not change is not read again: only looked at. One
    /// that moved is read; so is one of a registry that does not answer to a look.
    #[test]
    fn an_image_that_did_not_change_is_only_looked_at() {
        use std::sync::atomic::{AtomicU16, Ordering::SeqCst};
        let d = std::env::temp_dir().join(format!("kib-looked-{}", util::hex(&util::random(6))));
        static LOOK: AtomicU16 = AtomicU16::new(0);
        let asked = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = asked.clone();
        let (host, _) = token_registry(small_image().0, 100, std::sync::Arc::new(move |p| {
            log.lock().unwrap().push(p.replace("/v2/app/", "").split('/').next().unwrap().to_string());
            Some(LOOK.load(SeqCst)).filter(|c| *c != 0 && p.starts_with("HEAD"))
        }));
        let image = format!("{host}/app:v1");
        let pulled = |look: u16| {
            LOOK.store(look, SeqCst);
            asked.lock().unwrap().clear();
            pull(&image, &d, true, &[], &|| false).unwrap();
            // Each first asked without a token.
            let mut l = asked.lock().unwrap().clone();
            l.dedup();
            l
        };
        assert_eq!(pulled(0), ["manifests", "blobs"], "not there yet: read at once");
        assert_eq!(pulled(0), ["HEAD manifests"]);
        for refused in [405, 404, 500] {
            assert_eq!(pulled(refused), ["HEAD manifests", "manifests"], "HTTP {refused}");
        }
        // Another is here under that name: the tag moved.
        fs::write(d.join(format!("{}.digest", safe_name(&image))), "sha256:other").unwrap();
        assert_eq!(pulled(0), ["HEAD manifests", "manifests", "blobs"]);
        assert_eq!(pulled(0), ["HEAD manifests"]);
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn a_cached_image_is_not_for_who_is_refused_it() {
        use std::sync::atomic::{AtomicU16, Ordering::SeqCst};
        let d = std::env::temp_dir().join(format!("kib-refused-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        static CODE: AtomicU16 = AtomicU16::new(0);
        let (host, _) = token_registry(small_image().0, 100, std::sync::Arc::new(|_| Some(CODE.load(SeqCst)).filter(|c| *c != 0)));
        let image = format!("{host}/app:v1");
        let root = pull(&image, &d, true, &[], &|| false).unwrap();
        for (code, used) in [(500, true), (503, true), (429, true), (403, false), (404, false), (0, true)] {
            CODE.store(code, SeqCst);
            assert_eq!(pull(&image, &d, true, &[], &|| false).is_ok(), used, "HTTP {code}");
            // Not asked for its latest: as it is, whatever the registry would say.
            assert_eq!(pull(&image, &d, false, &[], &|| false).unwrap(), root);
        }
        // A registry that is not there at all.
        let gone = "127.0.0.1:1/app:v1";
        fs::create_dir_all(d.join(format!("{}.root", safe_name(gone)))).unwrap();
        assert!(pull(gone, &d, true, &[], &|| false).is_ok());
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn what_a_digest_does_not_match_is_refused() {
        let d = std::env::temp_dir().join(format!("kib-digest-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        let (files, top) = small_image();
        let pulled = |files: Vec<(String, Vec<u8>)>, reference: &str| {
            let (host, _) = token_registry(files, 100, std::sync::Arc::new(|_| None));
            pull(&format!("{host}/app{reference}"), &d, false, &[], &|| false)
        };
        assert!(pulled(files.clone(), &format!("@{top}")).is_ok());
        // Another manifest in the place of the one asked for, then another configuration.
        let asked = format!("sha256:{}", "a".repeat(64));
        let mut other = files.clone();
        other.push((format!("manifests/{asked}"), files[0].1.clone()));
        let no = pulled(other, &format!("@{asked}")).unwrap_err();
        assert!(no.contains(&asked) && no.contains(&top), "{no}");
        let mut other = files.clone();
        other[2].1 = br#"{"config": {"User": "0"}}"#.to_vec();
        assert!(pulled(other, ":v1").unwrap_err().contains("something else"));
        assert!(document(&b"{}"[..], Some("md5:x")).is_err());
        let sha512 = format!("sha512:{}", util::hex(&sha2::Sha512::digest(b"{}")));
        assert_eq!(document(&b"{}"[..], Some(&sha512)).unwrap().1, sha512);
        assert!(document(io::repeat(b' '), None).unwrap_err().contains("over 16 MiB"));
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn a_node_lists_its_images() {
        let d = std::env::temp_dir().join(format!("kib-images-{}", util::hex(&util::random(6))));
        let img = |image: &str, digest: &str, bytes: Option<u64>| {
            let out = d.join(format!("{}.root", safe_name(image)));
            fs::create_dir_all(out.join("etc")).unwrap();
            fs::write(out.join("etc/f"), vec![1u8; 20_000]).unwrap();
            fs::write(out.with_extension("digest"), digest).unwrap();
            if bytes.is_some() {
                note(&out, image, bytes);
            }
        };
        assert_eq!(listed(&d), serde_json::json!([]));
        img("busybox:1.37", "sha256:b", Some(2_000_000));
        img("nginx", "sha256:n", Some(70_000_000));
        // One image by two names, and by its digest: once.
        img("ghcr.io/org/app:v1", "sha256:a", Some(30_000_000));
        img("ghcr.io/org/app:latest", "sha256:a", Some(30_000_000));
        img("ghcr.io/org/app:v1@sha256:a", "sha256:a", Some(30_000_000));
        assert_eq!(listed(&d), serde_json::json!([
            {"names": ["docker.io/library/nginx@sha256:n", "docker.io/library/nginx:latest", "nginx:latest"], "sizeBytes": 70_000_000},
            {"names": ["ghcr.io/org/app:v1@sha256:a", "ghcr.io/org/app@sha256:a", "ghcr.io/org/app:latest", "ghcr.io/org/app:v1"], "sizeBytes": 30_000_000},
            {"names": ["docker.io/library/busybox@sha256:b", "busybox:1.37", "docker.io/library/busybox:1.37"], "sizeBytes": 2_000_000}]));
        // One from before its name was kept: not said, then said by a pod, then measured, once.
        img("old:1", "sha256:o", None);
        assert_eq!(listed(&d).as_array().unwrap().len(), 3);
        name_it(&d, "never:pulled");
        fs::write(d.join("old_1.image"), "").unwrap();
        name_it(&d, "old:1");
        assert_eq!(listed(&d)[3], serde_json::json!({"names": ["docker.io/library/old@sha256:o", "docker.io/library/old:1", "old:1"]}));
        assert!(measure_one(&d) && !measure_one(&d));
        assert!(listed(&d)[3]["sizeBytes"].as_u64().unwrap() >= 20_000);
        // No more than kubelet says, and nothing of an image that is gone.
        (0..60).for_each(|i| img(&format!("many:{i}"), &format!("sha256:{i}"), Some(1000 + i)));
        fs::remove_dir_all(d.join("nginx.root")).unwrap();
        let l = listed(&d);
        assert_eq!((l.as_array().unwrap().len(), l[0]["sizeBytes"].as_u64()), (50, Some(30_000_000)));
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn image_gc() {
        let d = std::env::temp_dir().join(format!("kib-gc-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        let img = |safe: &str, age: u64| {
            fs::create_dir_all(d.join(format!("{safe}.root/etc"))).unwrap();
            fs::write(d.join(format!("{safe}.json")), "{}").unwrap();
            fs::write(d.join(format!("{safe}.digest")), "sha256:x").unwrap();
            let f = fs::File::options().append(true).open(d.join(format!("{safe}.json"))).unwrap();
            f.set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(age)).unwrap();
        };
        img("old", 3000);
        img("older", 9000);
        img("used", 99999);
        img("recent", 10);
        fs::create_dir_all(d.join("busybox.old.ab12cd34/bin")).unwrap();
        fs::create_dir_all(d.join("nginx.tmp")).unwrap();
        let keep: std::collections::HashSet<String> = ["used".to_string()].into();
        // What a moved tag left, while a container is on it: that very root, not the one that has
        // its name now; or any of the name, when the container's is not known.
        let old = d.join("busybox.old.ab12cd34");
        fs::create_dir_all(d.join("busybox.root")).unwrap();
        for held in [Held { roots: root_id(&old).into_iter().collect(), ..Held::default() }, Held { names: ["busybox".to_string()].into(), ..Held::default() }] {
            assert!(gc_with(&d, &keep, &held, 85, 80, &|| 50).is_empty() && old.exists(), "{held:?}");
        }
        // Its image's new root is: the old one goes, and that one stays even under pressure.
        let on_new = Held { roots: root_id(&d.join("busybox.root")).into_iter().collect(), ..Held::default() };
        assert_eq!(gc_with(&d, &["old", "older", "used", "recent"].map(String::from).into(), &on_new, 85, 80, &|| 95), vec!["busybox.old.ab12cd34".to_string()]);
        fs::remove_dir(d.join("busybox.root")).unwrap();
        fs::create_dir_all(old.join("bin")).unwrap();
        // No pressure: only what a moved tag left (no container is on it); a fresh .tmp stays.
        assert_eq!(gc_with(&d, &keep, &Held::default(), 85, 80, &|| 50), vec!["busybox.old.ab12cd34".to_string()]);
        assert!(d.join("nginx.tmp").exists() && d.join("older.root").exists());
        // Under pressure: unused images, least recently used first, until below the low mark.
        let left = std::cell::Cell::new(3);
        let used = || if left.get() > 1 { left.set(left.get() - 1); 90 } else { 70 };
        assert_eq!(gc_with(&d, &keep, &Held::default(), 85, 80, &used), vec!["older.root".to_string()]);
        assert!(!d.join("older.json").exists() && d.join("old.root").exists() && d.join("used.root").exists());
        // Pressure that stays: every image no pod names goes, never one a pod names.
        let mut all = gc_with(&d, &keep, &Held::default(), 85, 80, &|| 95);
        all.sort();
        assert_eq!(all, vec!["old.root".to_string(), "recent.root".to_string()]);
        assert!(d.join("used.root").exists());
        assert!(used_percent(&d).is_some_and(|p| p <= 100));
        assert!(fs_bytes(&d).is_some_and(|b| b > 0));
        assert_eq!(safe_name("ghcr.io/org/app:1.2@sha256:ab"), "ghcr.io_org_app_1.2_sha256_ab");
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn containerd_http_registries() {
        let d = std::env::temp_dir().join(format!("kib-certsd-{}", std::process::id()));
        for (h, t) in [("10.0.0.5:30500", "server = \"http://10.0.0.5:30500\"\n\n[host.\"http://10.0.0.3:30500\"]\n  skip_verify = true\n"),
            ("ghcr.io", "server = \"https://ghcr.io\"\n"), ("R.lan:5000", "server=\"http://r.lan:5000\"\n")] {
            std::fs::create_dir_all(d.join(h)).unwrap();
            std::fs::write(d.join(h).join("hosts.toml"), t).unwrap();
        }
        std::fs::create_dir_all(d.join("empty")).unwrap();
        assert_eq!(containerd_http_hosts(&d), vec!["10.0.0.5:30500".to_string(), "r.lan:5000".to_string()]);
        assert!(containerd_http_hosts(&d.join("none")).is_empty());
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn pull_secrets() {
        let cfg = serde_json::json!({"auths": {"https://index.docker.io/v1/": {"auth": util::b64(b"me:pw")}, "r.lan:5000": {"username": "u", "password": "p:x"}, "ghcr.io/org": {"auth": util::b64(b"nocolon")}}});
        let old = serde_json::json!({"ghcr.io": {"auth": util::b64(b"g:t")}});
        let secrets = [serde_json::json!({"data": {".dockerconfigjson": util::b64(cfg.to_string().as_bytes())}}), serde_json::json!({"data": {".dockercfg": util::b64(old.to_string().as_bytes())}})];
        let mut got = creds(&secrets);
        got.sort_by(|a, b| a.host.cmp(&b.host));
        assert_eq!(got, vec![Cred { host: "ghcr.io".into(), login: "g:t".into() }, Cred { host: "r.lan:5000".into(), login: "u:p:x".into() }, Cred { host: "registry-1.docker.io".into(), login: "me:pw".into() }]);
    }

    /// A gzip layer of the entries given (`Some` contents: a file; a target: a symlink; neither: a directory), and its digest.
    fn layer_of(entries: &[(&str, Option<&str>, Option<&str>)]) -> (Vec<u8>, String) {
        let mut b = tar::Builder::new(flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast()));
        for (path, data, target) in entries {
            let mut h = tar::Header::new_gnu();
            // Owned by whoever runs the test: the owner is restored.
            h.set_uid(unsafe { libc::getuid() } as u64);
            h.set_gid(unsafe { libc::getgid() } as u64);
            h.set_mode(0o755);
            match (data, target) {
                // A path that climbs out: the builder would refuse it, so it is written as it is.
                (Some(d), _) if path.contains("..") || path.starts_with('/') => {
                    h.set_size(d.len() as u64);
                    h.as_mut_bytes()[..path.len()].copy_from_slice(path.as_bytes());
                    h.set_cksum();
                    b.append(&h, d.as_bytes()).unwrap();
                }
                (Some(d), _) => {
                    h.set_size(d.len() as u64);
                    b.append_data(&mut h, path, d.as_bytes()).unwrap();
                }
                (None, Some(t)) => {
                    h.set_entry_type(tar::EntryType::Symlink);
                    h.set_size(0);
                    b.append_link(&mut h, path, t).unwrap();
                }
                (None, None) => {
                    h.set_entry_type(tar::EntryType::Directory);
                    h.set_size(0);
                    b.append_data(&mut h, path, &[][..]).unwrap();
                }
            }
        }
        let gz = b.into_inner().unwrap().finish().unwrap();
        let digest = format!("sha256:{}", util::hex(&Sha256::digest(&gz)));
        (gz, digest)
    }

    #[test]
    fn layers_unpack_over_each_other_and_stay_inside() {
        let base = std::env::temp_dir().join(format!("kib-layer-{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(base.join("root")).unwrap();
        fs::create_dir_all(base.join("outside")).unwrap();
        fs::write(base.join("outside/victim"), "v").unwrap();
        let root = fs::canonicalize(base.join("root")).unwrap();
        let outside = fs::canonicalize(base.join("outside")).unwrap();
        let read = |p: &str| fs::read_to_string(root.join(p)).ok();
        let (gz, digest) = layer_of(&[("a/", None, None), ("a/f1", Some("1"), None), ("a/f2", Some("2"), None), ("b/keep", Some("k"), None), ("b/gone", Some("g"), None),
            ("c/x", Some("x"), None), ("c/y", Some("y"), None), ("d/sub/z", Some("z"), None), ("e/old", Some("o"), None)]);
        layer(&gz[..], &digest, &root).unwrap();
        assert_eq!((read("a/f1"), read("a/f2"), read("b/gone"), read("d/sub/z")), (Some("1".into()), Some("2".into()), Some("g".into()), Some("z".into())));
        // The next layer: files beside and over the old ones, one deleted, a directory emptied, a
        // file where a directory was; and a directory turned into a link out of the root, through
        // which nothing is deleted, though files had just gone into that directory.
        let out = outside.to_string_lossy().into_owned();
        let (gz, digest) = layer_of(&[("a/f1", Some("one"), None), ("a/f3", Some("3"), None), ("b/.wh.gone", Some(""), None), ("e/.wh..wh..opq", Some(""), None), ("e/new", Some("n"), None),
            ("d/sub", Some("file"), None), ("c/w", Some("w"), None), ("c/v", Some("v"), None), ("c", None, Some(&out)), ("c/.wh.victim", Some(""), None), ("c/.wh..wh..opq", Some(""), None),
            ("../escape", Some("no"), None), ("/abs/bin", Some("ko"), None)]);
        layer(&gz[..], &digest, &root).unwrap();
        assert_eq!((read("a/f1"), read("a/f2"), read("a/f3")), (Some("one".into()), Some("2".into()), Some("3".into())));
        assert_eq!((read("b/keep"), read("b/gone")), (Some("k".into()), None));
        assert_eq!((read("e/old"), read("e/new"), read("d/sub")), (None, Some("n".into()), Some("file".into())));
        assert_eq!(fs::read_link(root.join("c")).unwrap(), outside);
        assert_eq!(fs::read_to_string(outside.join("victim")).unwrap(), "v");
        assert!(!base.join("escape").exists() && !root.join("escape").exists());
        // An absolute path is taken from the root (ko's images: /ko-app/<binary>).
        assert_eq!(read("abs/bin"), Some("ko".into()));
        // A layer that is not what its digest says is refused.
        let (gz, _) = layer_of(&[("a/f4", Some("4"), None)]);
        assert!(layer(&gz[..], "sha256:0000", &root).unwrap_err().contains("digest mismatch"));
        // The same tar plain, and in zstd: two frames with a skippable one between (zstd:chunked).
        let tar = {
            let mut d = Vec::new();
            flate2::read::GzDecoder::new(&layer_of(&[("z/plain", Some("p"), None), ("z/big", Some(&"zstd ".repeat(50_000)), None)]).0[..]).read_to_end(&mut d).unwrap();
            d
        };
        let sha = |b: &[u8]| format!("sha256:{}", util::hex(&Sha256::digest(b)));
        layer(&tar[..], &sha(&tar), &root).unwrap();
        assert_eq!(read("z/plain"), Some("p".into()));
        fs::remove_dir_all(root.join("z")).unwrap();
        let level = ruzstd::encoding::CompressionLevel::Fastest;
        let (a, b) = tar.split_at(tar.len() / 3);
        let mut zst = ruzstd::encoding::compress_to_vec(a, level);
        zst.extend([0x50, 0x2a, 0x4d, 0x18, 3, 0, 0, 0, 1, 2, 3]);
        zst.extend(ruzstd::encoding::compress_to_vec(b, level));
        assert!(zst.len() < tar.len() / 10);
        layer(&zst[..], &sha(&zst), &root).unwrap();
        assert_eq!((read("z/plain"), read("z/big").map(|s| s.len())), (Some("p".into()), Some(250_000)));
        assert!(layer(&zst[..], "sha256:0000", &root).unwrap_err().contains("digest mismatch"));
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn references() {
        let p = |i| { let (h, r, t) = parse(i); format!("{h} {r} {t}") };
        assert_eq!(p("nginx"), "registry-1.docker.io library/nginx latest");
        assert_eq!(p("nginx:alpine"), "registry-1.docker.io library/nginx alpine");
        assert_eq!(p("grafana/grafana:11"), "registry-1.docker.io grafana/grafana 11");
        assert_eq!(p("docker.io/library/redis"), "registry-1.docker.io library/redis latest");
        assert_eq!(p("ghcr.io/a/b:v1"), "ghcr.io a/b v1");
        assert_eq!(p("localhost:5000/app"), "localhost:5000 app latest");
        assert_eq!(p("quay.io/x/y@sha256:abc"), "quay.io x/y sha256:abc");
        assert_eq!(p("registry.k8s.io/ingress-nginx/kube-webhook-certgen:v1.6.9@sha256:abc"), "registry.k8s.io ingress-nginx/kube-webhook-certgen sha256:abc");
        assert_eq!(p("localhost:5000/app@sha256:abc"), "localhost:5000 app sha256:abc");
    }

    #[test]
    fn whiteouts_of_dot_and_dot_dot_remove_nothing() {
        let x = std::env::temp_dir().join(format!("kib-whiteout-{}", std::process::id()));
        let _ = fs::remove_dir_all(&x);
        fs::create_dir_all(x.join("root/a")).unwrap();
        fs::write(x.join("sibling"), "s").unwrap();
        fs::write(x.join("root/keep"), "k").unwrap();
        let root = fs::canonicalize(x.join("root")).unwrap();
        for path in [".wh...", ".wh..", ".wh.", "a/.wh..."] {
            let (gz, digest) = layer_of(&[(path, Some(""), None)]);
            layer(&gz[..], &digest, &root).unwrap();
            assert!(x.join("sibling").exists() && root.join("keep").exists() && root.join("a").is_dir(), "{path} removed something");
        }
        let _ = fs::remove_dir_all(&x);
    }
}

/// Sets a file's capabilities (the security.capability attribute), not following links.
fn set_file_caps(path: &Path, value: &[u8]) {
    use std::os::unix::ffi::OsStrExt;
    let (Ok(p), Ok(n)) = (std::ffi::CString::new(path.as_os_str().as_bytes()), std::ffi::CString::new("security.capability")) else { return };
    unsafe {
        libc::lsetxattr(p.as_ptr(), n.as_ptr(), value.as_ptr().cast(), value.len(), 0);
    }
}

/// The name an image's files go by in the cache: `<name>.root`, `.json`, `.digest`, `.image`.
pub fn safe_name(image: &str) -> String {
    image.chars().map(|c| if c.is_ascii_alphanumeric() || c == '.' || c == '-' { c } else { '_' }).collect()
}

/// Marks an image used now (its config's time), the order the image GC removes them in.
fn touch(out: &Path) {
    if let Ok(f) = fs::File::options().append(true).open(out.with_extension("json")) {
        let _ = f.set_modified(std::time::SystemTime::now());
    }
}

/// Keeps beside an image's root what the node says of it: the name it was asked by (which that of
/// its files does not tell) and its size as it is pulled, its layers compressed, when known.
fn note(out: &Path, image: &str, bytes: Option<u64>) {
    let text = bytes.map_or_else(|| format!("{image}\n"), |b| format!("{image}\n{b}\n"));
    if let Err(x) = fs::write(out.with_extension("image"), text) {
        warn!("image {image}: cannot record its name beside {}: {x}", out.display());
    }
}

/// Names an image had before kib kept its name (0.5.72 and before), asked by a pod now.
pub fn name_it(cache: &Path, image: &str) {
    let out = cache.join(format!("{}.root", safe_name(image)));
    // Empty: a write that was cut short.
    if fs::metadata(out.with_extension("image")).map_or(true, |m| m.len() == 0) && out.exists() {
        note(&out, image, None);
    }
}

/// Measures the first image whose size is not known: what its root takes on the disk, the layers
/// it was pulled as being gone. Whether there was one. Each is measured once, and it reads the
/// whole tree: the caller spreads them out.
pub fn measure_one(cache: &Path) -> bool {
    for e in fs::read_dir(cache).into_iter().flatten().flatten().filter(|e| e.path().extension().is_some_and(|x| x == "image")) {
        let root = e.path().with_extension("root");
        let text = fs::read_to_string(e.path()).unwrap_or_default();
        let mut lines = text.lines();
        if let (Some(image), None, true) = (lines.next(), lines.next(), root.exists()) {
            let bytes = crate::metrics::du(&root, &mut u64::MAX.clone());
            debug!("image {image}: {bytes} bytes on the disk");
            note(&root, image, Some(bytes));
            return true;
        }
    }
    false
}

/// How many images a node names in its status, and names of each: kubelet's nodeStatusMaxImages
/// and MaxNamesPerImageInNodeStatus.
const LISTED: usize = 50;
const NAMES: usize = 5;

/// The images of the cache as a Node's status lists them (`status.images`), the largest first: each
/// digest once, by its names (its digest and its tags in full, as containerd gives them, and as
/// the pods wrote them).
pub fn listed(cache: &Path) -> serde_json::Value {
    let mut by: std::collections::BTreeMap<String, (Vec<String>, u64)> = Default::default();
    for e in fs::read_dir(cache).into_iter().flatten().flatten().filter(|e| e.path().extension().is_some_and(|x| x == "image")) {
        let root = e.path().with_extension("root");
        let text = fs::read_to_string(e.path()).unwrap_or_default();
        let mut lines = text.lines();
        let Some(image) = lines.next().filter(|i| !i.is_empty() && root.exists()) else { continue };
        let bytes: u64 = lines.next().and_then(|b| b.parse().ok()).unwrap_or(0);
        let digest = fs::read_to_string(root.with_extension("digest")).map(|d| d.trim().to_string()).unwrap_or_default();
        let (names, size) = by.entry(if digest.is_empty() { image.to_string() } else { digest.clone() }).or_default();
        for n in names_of(image, &digest) {
            if !names.contains(&n) {
                names.push(n);
            }
        }
        *size = (*size).max(bytes);
    }
    let mut all: Vec<(Vec<String>, u64)> = by.into_values().collect();
    for (names, _) in &mut all {
        // The digests before the tags, as kubelet has them.
        names.sort_by(|a, b| b.contains('@').cmp(&a.contains('@')).then_with(|| a.cmp(b)));
        names.truncate(NAMES);
    }
    all.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    all.truncate(LISTED);
    all.into_iter().map(|(names, size)| match size {
        0 => serde_json::json!({"names": names}),
        _ => serde_json::json!({"names": names, "sizeBytes": size}),
    }).collect()
}

/// An image's names: by its digest, by its tag in full (`docker.io/library/busybox:1.37`), and as
/// it is asked for, which is what kube-scheduler looks a pod's image up by.
fn names_of(image: &str, digest: &str) -> Vec<String> {
    let (host, repo, reference) = parse(image);
    let host = if host == "registry-1.docker.io" { "docker.io".to_string() } else { host };
    let mut out = Vec::new();
    if !digest.is_empty() {
        out.push(format!("{host}/{repo}@{digest}"));
    }
    let tagged = !reference.contains(':');
    if tagged {
        out.push(format!("{host}/{repo}:{reference}"));
    }
    // The tag kube-scheduler puts to a name that has none.
    let last = image.rsplit('/').next().unwrap_or(image);
    let asked = if tagged && !last.contains(':') { format!("{image}:latest") } else { image.to_string() };
    if !out.contains(&asked) {
        out.push(asked);
    }
    out
}

/// The root directory for `image`, pulled and unpacked if `cache` does not have it yet.
/// With `always`, the registry is asked whether the tag moved, as for `imagePullPolicy: Always`;
/// a cached image is used when the registry cannot be reached, not when it refuses the pod
/// the image: another pod's credentials pulled that one.
/// `off`: nobody wants the image any more, and from its first yes on it stays so. The pull ends
/// at the layer's next read, and what it had unpacked is removed.
pub fn pull(image: &str, cache: &Path, always: bool, creds: &[Cred], off: &dyn Fn() -> bool) -> R<PathBuf> {
    let safe = safe_name(image);
    let out = cache.join(format!("{safe}.root"));
    if out.exists() && (!always || image.contains("@sha256:")) {
        debug!("image {image}: cached");
        touch(&out);
        name_it(cache, image);
        return Ok(out);
    }
    let begun = std::time::Instant::now();
    let (host, repo, reference) = parse(image);
    let login = creds.iter().find(|c| c.host == host).map(|c| c.login.clone());
    let mut reg = Registry { host, repo, auth: None, login };
    let digest_file = out.with_extension("digest");
    // One that is here already: what the tag is now is looked at, not read. Docker Hub counts what
    // is read, a hundred times an hour for all who share an address, and this comes at each start
    // of a container whose image has no tag, or `latest`.
    let looked = fs::read_to_string(&digest_file).ok().filter(|_| out.exists()).map(|had| (reg.ask("HEAD", &format!("manifests/{reference}"), MANIFESTS), had));
    let first = match looked {
        Some((Ok((r, _)), had)) if r.header("docker-content-digest") == Some(had.as_str()) => {
            debug!("image {image}: cached, {had} unchanged");
            touch(&out);
            return Ok(out);
        }
        Some((Err(No::Silent(x)), _)) => Err(No::Silent(x)),
        // It moved; or this registry says nothing of it so.
        _ => reg.get(&format!("manifests/{reference}"), MANIFESTS),
    };
    let first = match first {
        Ok(r) => r,
        Err(No::Unreachable(x) | No::Silent(x)) if out.exists() => {
            warn!("image {image}: registry unreachable ({x}); using the cached copy");
            touch(&out);
            return Ok(out);
        }
        Err(x) => return Err(x.into()),
    };
    // The image's digest: the one it is asked by, else what the registry says the tag is.
    let said = if reference.contains(':') { Some(reference.as_str()) } else { first.0.header("docker-content-digest").filter(|d| !d.is_empty()) };
    let cached = |top: &str| out.exists() && fs::read_to_string(&digest_file).is_ok_and(|d| d == top);
    let unchanged = |top: &str| {
        debug!("image {image}: cached, {top} unchanged");
        touch(&out);
        Ok(out.clone())
    };
    if let Some(top) = said.filter(|d| cached(d)) {
        return unchanged(top);
    }
    let (mut manifest, top) = document(first.1, said).map_err(|x| format!("{image}: {x}"))?;
    if said.is_none() && cached(&top) {
        return unchanged(&top);
    }
    if let Some(list) = manifest["manifests"].as_array() {
        let arch = match std::env::consts::ARCH {
            "x86_64" => "amd64",
            "aarch64" => "arm64",
            a => a,
        };
        let entry = list.iter().find(|m| m["platform"]["os"] == "linux" && m["platform"]["architecture"] == arch);
        let digest = entry.and_then(|m| m["digest"].as_str()).ok_or(format!("{image} has no linux/{arch} variant"))?.to_string();
        debug!("image {image}: linux/{arch} is {digest}");
        manifest = document(reg.get(&format!("manifests/{digest}"), MANIFESTS)?.1, Some(&digest)).map_err(|x| format!("{image}: {x}"))?.0;
    }
    let config = manifest["config"]["digest"].as_str().ok_or("the manifest names no config")?;
    let config = document(reg.get(&format!("blobs/{config}"), "*/*")?.1, Some(config)).map_err(|x| format!("{image}: {x}"))?.0;

    crate::util::private_dir(cache).map_err(e)?;
    let root = cache.join(format!("{safe}.tmp"));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).map_err(e)?;
    let root = fs::canonicalize(&root).map_err(e)?;
    let layers = manifest["layers"].as_array().ok_or("the manifest lists no layers")?;
    for l in layers {
        let (digest, media) = (l["digest"].as_str().unwrap_or(""), l["mediaType"].as_str().unwrap_or(""));
        // Gzip, zstd or plain tar: told apart by the blob's first bytes, as containerd does.
        if !media.contains("tar") {
            crate::telemetry::unsupported("layer_type");
            return Err(format!("layer type {media} is not supported, only tar, gzip and zstd"));
        }
        let t = std::time::Instant::now();
        let got = if off() { Err(GIVEN_UP.into()) } else { reg.get(&format!("blobs/{digest}"), "*/*").map_err(String::from) };
        if let Err(x) = got.and_then(|(_, blob)| layer(Wanted { inner: blob, off }, digest, &root)) {
            if off() {
                let _ = fs::remove_dir_all(&root);
                info!("image {image}: {GIVEN_UP}, after {:.1} s", begun.elapsed().as_secs_f64());
                return Err(GIVEN_UP.into());
            }
            return Err(x);
        }
        debug!("image {image}: layer {digest} ({} bytes, {media}) unpacked in {:.1} s", l["size"].as_u64().unwrap_or(0), t.elapsed().as_secs_f64());
    }
    // The image's defaults (entrypoint, env, user) go beside it, for the container's init.
    fs::write(out.with_extension("json"), config["config"].to_string()).map_err(e)?;
    // A moved tag: the new root replaces the old one; pods running on the old keep their mounts.
    if out.exists() {
        let old = cache.join(format!("{safe}.old.{}", util::hex(&util::random(4))));
        fs::rename(&out, &old).map_err(e)?;
        debug!("image {image}: the tag moved, the old root kept as {}", old.display());
    }
    fs::rename(&root, &out).map_err(e)?;
    if let Err(x) = fs::write(&digest_file, &top) {
        warn!("image {image}: cannot record its digest in {}: {x}", digest_file.display());
    }
    let bytes: u64 = layers.iter().filter_map(|l| l["size"].as_u64()).sum();
    note(&out, image, Some(bytes + manifest["config"]["size"].as_u64().unwrap_or(0)));
    crate::telemetry::image_pulled(bytes, begun.elapsed());
    info!("image {image} pulled: {}, {} layers, {bytes} bytes in {:.1} s", top, layers.len(), begun.elapsed().as_secs_f64());
    Ok(out)
}

/// The size in bytes of the filesystem holding `dir` (what kubelet reports as the node's
/// ephemeral-storage).
pub fn fs_bytes(dir: &Path) -> Option<u64> {
    let c = std::ffi::CString::new(dir.as_os_str().as_encoded_bytes()).ok()?;
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c.as_ptr(), &mut st) } != 0 {
        return None;
    }
    Some(st.f_blocks as u64 * st.f_frsize as u64)
}

/// How full the filesystem holding `dir` is, in percent (used / (used + available), as df).
pub fn used_percent(dir: &Path) -> Option<u64> {
    let c = std::ffi::CString::new(dir.as_os_str().as_encoded_bytes()).ok()?;
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c.as_ptr(), &mut st) } != 0 {
        return None;
    }
    let used = (st.f_blocks - st.f_bfree) as u64;
    let total = used + st.f_bavail as u64;
    (total > 0).then(|| used * 100 / total)
}

/// The image roots the node's running containers are on. By inode: a moved tag's root keeps its
/// own under another name, while the mounts go on naming the one it had.
#[derive(Default, Debug, PartialEq)]
pub struct Held {
    pub roots: std::collections::HashSet<u64>,
    /// The cache names of those whose root is not known (containers an earlier kib started):
    /// every root of the name is held.
    pub names: std::collections::HashSet<String>,
}

/// The inode of an image's root, as `Held` has it.
pub fn root_id(root: &Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    fs::metadata(root).ok().map(|m| m.ino())
}

/// The image GC, as kubelet's: what tag moves and failed pulls left (`.old.*` once no container
/// is on them, `.tmp` after an hour) always; and from `high` percent of the disk used, images
/// no pod here names and no container is on, least recently used first, down to `low`. `keep`:
/// the cache names of the images the node's pods name. Returns what it removed.
pub fn gc(cache: &Path, keep: &std::collections::HashSet<String>, held: &Held, high: u64, low: u64) -> Vec<String> {
    gc_with(cache, keep, held, high, low, &|| used_percent(cache).unwrap_or(0))
}

fn gc_with(cache: &Path, keep: &std::collections::HashSet<String>, held: &Held, high: u64, low: u64, used: &dyn Fn() -> u64) -> Vec<String> {
    let held = |safe: &str, root: &Path| held.names.contains(safe) || root_id(root).is_some_and(|i| held.roots.contains(&i));
    let mut removed = Vec::new();
    let mut roots = Vec::new();
    for e in fs::read_dir(cache).into_iter().flatten().flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        if let Some(i) = name.find(".old.") {
            if !held(&name[..i], &e.path()) && fs::remove_dir_all(e.path()).is_ok() {
                removed.push(name);
            }
        } else if let Some(safe) = name.strip_suffix(".tmp") {
            let old = e.metadata().and_then(|m| m.modified()).is_ok_and(|t| t.elapsed().is_ok_and(|d| d.as_secs() > 3600));
            if old && !keep.contains(safe) && fs::remove_dir_all(e.path()).is_ok() {
                removed.push(name);
            }
        } else if let Some(safe) = name.strip_suffix(".root") {
            if !keep.contains(safe) && !held(safe, &e.path()) {
                let last = fs::metadata(cache.join(format!("{safe}.json"))).and_then(|m| m.modified()).unwrap_or(std::time::UNIX_EPOCH);
                roots.push((last, safe.to_string()));
            }
        }
    }
    if used() >= high {
        roots.sort();
        for (_, safe) in roots {
            if used() < low {
                break;
            }
            if fs::remove_dir_all(cache.join(format!("{safe}.root"))).is_ok() {
                let _ = fs::remove_file(cache.join(format!("{safe}.json")));
                let _ = fs::remove_file(cache.join(format!("{safe}.digest")));
                let _ = fs::remove_file(cache.join(format!("{safe}.image")));
                removed.push(format!("{safe}.root"));
            }
        }
    }
    removed
}

/// Whether `dir`, or the nearest of its parents that exists, resolves inside `root`.
fn within(root: &Path, dir: &Path) -> bool {
    let mut d = dir;
    loop {
        if let Ok(real) = fs::canonicalize(d) {
            return real.starts_with(root);
        }
        match d.parent() {
            Some(p) if p.starts_with(root) || p == root => d = p,
            _ => return false,
        }
    }
}

const GIVEN_UP: &str = "pull given up, no pod waits for it any more";

/// A blob that is read for as long as somebody wants it.
struct Wanted<'a, T> {
    inner: T,
    off: &'a dyn Fn() -> bool,
}

impl<T: Read> Read for Wanted<'_, T> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if (self.off)() {
            return Err(io::Error::other(GIVEN_UP));
        }
        self.inner.read(buf)
    }
}

struct Hashing<'a, T> {
    inner: T,
    hash: &'a RefCell<Sha256>,
}

impl<T: Read> Read for Hashing<'_, T> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.hash.borrow_mut().update(&buf[..n]);
        Ok(n)
    }
}

const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

/// The frames of a zstd stream one after another, skippable ones passed over: zstd:chunked
/// layers are many frames, with their table of contents in a skippable one.
struct Zstd<T> {
    src: T,
    dec: ruzstd::decoding::FrameDecoder,
    open: bool,
}

impl<T: Read> Read for Zstd<T> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        use ruzstd::decoding::errors::{FrameDecoderError as F, ReadFrameHeaderError as H};
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            if !self.open {
                match self.dec.init(&mut self.src) {
                    Ok(()) => self.open = true,
                    Err(F::ReadFrameHeaderError(H::MagicNumberReadError(x))) if x.kind() == io::ErrorKind::UnexpectedEof => return Ok(0),
                    Err(F::ReadFrameHeaderError(H::SkipFrame { length, .. })) => {
                        if io::copy(&mut (&mut self.src).take(length.into()), &mut io::sink())? < length.into() {
                            return Err(io::ErrorKind::UnexpectedEof.into());
                        }
                        continue;
                    }
                    Err(x) => return Err(io::Error::other(x)),
                }
            }
            while self.dec.can_collect() < buf.len() && !self.dec.is_finished() {
                let want = buf.len() - self.dec.can_collect();
                self.dec.decode_blocks(&mut self.src, ruzstd::decoding::BlockDecodingStrategy::UptoBytes(want)).map_err(io::Error::other)?;
            }
            match self.dec.read(buf)? {
                0 => self.open = false,
                n => return Ok(n),
            }
        }
    }
}

/// Unpacks one layer (a tar, gzip or zstd compressed) over `root`, applying its whiteouts, and checks its digest.
fn layer(blob: impl Read, digest: &str, root: &Path) -> R<()> {
    let hash = RefCell::new(Sha256::new());
    let mut src = io::BufReader::with_capacity(1 << 16, Hashing { inner: blob, hash: &hash });
    let head = src.fill_buf().map_err(e)?;
    let unpacked: Box<dyn Read + '_> = if head.starts_with(&[0x1f, 0x8b]) {
        Box::new(flate2::read::GzDecoder::new(src))
    } else if head.starts_with(&ZSTD_MAGIC) {
        Box::new(Zstd { src, dec: ruzstd::decoding::FrameDecoder::new(), open: false })
    } else {
        Box::new(src)
    };
    let mut ar = tar::Archive::new(unpacked);
    ar.set_preserve_permissions(true);
    ar.set_preserve_ownerships(true);
    // The directory of the entry before, when it was found inside the root and only a plain
    // file went into it since: the next file of that directory needs no second look. Files
    // come in runs of one directory, and the look walks every component of its path.
    let mut known: Option<PathBuf> = None;
    for entry in ar.entries().map_err(e)? {
        let mut entry = entry.map_err(e)?;
        // An absolute path (images built by ko write them: /ko-app/<binary>) is taken from the
        // root, as Docker and containerd do; one that climbs out is left out.
        let raw = entry.path().map_err(e)?.into_owned();
        if raw.components().any(|c| !matches!(c, Component::Normal(_) | Component::CurDir | Component::RootDir)) {
            continue;
        }
        let path: PathBuf = raw.components().filter(|c| matches!(c, Component::Normal(_))).collect();
        if path.as_os_str().is_empty() {
            continue;
        }
        // A layer may only delete inside the root, even through a symlink it planted earlier.
        let dir = root.join(path.parent().unwrap_or(Path::new("")));
        let inside = known.as_deref() == Some(dir.as_path()) || fs::canonicalize(&dir).map_or(false, |d| d.starts_with(root));
        known = None;
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if name == ".wh..wh..opq" {
            if inside {
                fs::read_dir(&dir).into_iter().flatten().flatten().for_each(|c| remove(&c.path()));
            }
            continue;
        }
        if let Some(target) = name.strip_prefix(".wh.") {
            // `.wh..` and `.wh...` name `dir` itself or its parent: never a removal.
            if inside && !matches!(target, "" | "." | "..") {
                remove(&dir.join(target));
            }
            continue;
        }
        let dst = root.join(&path);
        if let (true, Ok(md)) = (inside, fs::symlink_metadata(&dst)) {
            if !(md.is_dir() && entry.header().entry_type().is_dir()) {
                remove(&dst);
            }
        }
        // A hard link: its target is a path in the image, even written absolute (/etc/a, as
        // some layers have it); the tar crate would look for an absolute one on the node. Made
        // here, inside the root only, as Docker and containerd make it.
        if entry.header().entry_type() == tar::EntryType::Link {
            let Some(name) = entry.link_name().map_err(e)? else { continue };
            if name.components().any(|c| matches!(c, Component::ParentDir | Component::Prefix(_))) {
                continue;
            }
            let src = root.join(name.components().filter(|c| matches!(c, Component::Normal(_))).collect::<PathBuf>());
            let src_inside = src.parent().and_then(|d| fs::canonicalize(d).ok()).is_some_and(|d| d.starts_with(root));
            // Its directory may not be there yet (no entry for it): the nearest one that is must be
            // inside the root, so that making the rest follows no link out of it.
            let dir = dst.parent().unwrap_or(root);
            if !src_inside || !within(root, dir) {
                continue;
            }
            fs::create_dir_all(dir).map_err(|x| format!("{}: {x}", path.display()))?;
            let _ = fs::remove_file(&dst);
            fs::hard_link(&src, &dst).map_err(|x| format!("{}: link to {}: {x}", path.display(), name.display()))?;
            continue;
        }
        let plain = entry.header().entry_type().is_file();
        // File capabilities (setcap: ingress-nginx's binaries bind port 80 as a user), carried
        // as the PAX extension SCHILY.xattr.security.capability: set once the file is there.
        let caps: Option<Vec<u8>> = entry.pax_extensions().ok().flatten().and_then(|mut exts| {
            exts.find_map(|x| x.ok().filter(|x| x.key() == Ok("SCHILY.xattr.security.capability")).map(|x| x.value_bytes().to_vec()))
        });
        // The whole chain: tar's own message only says which file, its source says why.
        entry.unpack_in(root).map_err(|x| {
            let mut why = format!("{}: {x}", path.display());
            let mut cause = std::error::Error::source(&x);
            while let Some(c) = cause {
                why.push_str(&format!(": {c}"));
                cause = c.source();
            }
            why
        })?;
        if let (Some(v), true) = (caps, plain) {
            set_file_caps(&dst, &v);
        }
        if inside && plain {
            known = Some(dir);
        }
    }
    // The rest of the blob (tar padding, trailing frames) counts in its digest.
    let mut rest = ar.into_inner();
    io::copy(&mut rest, &mut io::sink()).map_err(e)?;
    drop(rest);
    let got = format!("sha256:{}", util::hex(&hash.into_inner().finalize()));
    if got != digest {
        return Err(format!("layer digest mismatch: got {got}, expected {digest}"));
    }
    Ok(())
}

fn remove(p: &Path) {
    let _ = match fs::symlink_metadata(p) {
        Ok(md) if md.is_dir() => fs::remove_dir_all(p),
        _ => fs::remove_file(p),
    };
}
