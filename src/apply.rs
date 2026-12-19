//! `kib apply` and `kib convert`: Kubernetes objects from files in JSON, YAML, TOML or TOON,
//! sent to an API server (kib or any Kubernetes) or written in another of the formats.
//! apply is a server-side apply (application/apply-patch+yaml, field manager `kib`, forced):
//! it creates what is missing and changes what differs, in one request per object, and says
//! which as kubectl does: `deployment.apps/web created|configured|unchanged`.
use crate::client::{self, Api};
use crate::formats::{self, Format};
use serde_json::Value;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::path::Path;

/// The objects of the files given (`-` for stdin, a directory for its files of the four
/// formats), each with where it came from, read in `from` or by the file's extension, else
/// by its look.
pub fn read(files: &[String], from: Option<Format>) -> Result<Vec<(String, Value)>, String> {
    let mut out = Vec::new();
    for f in files {
        let p = Path::new(f);
        let paths: Vec<std::path::PathBuf> = if f != "-" && p.is_dir() {
            let mut v: Vec<_> = std::fs::read_dir(p).map_err(|e| format!("{f}: {e}"))?.flatten().map(|e| e.path())
                .filter(|p| Format::of_path(p).is_some() && p.file_name().and_then(|n| n.to_str()).is_some_and(|n| !n.starts_with('.')))
                .collect();
            v.sort();
            v
        } else {
            vec![p.to_path_buf()]
        };
        for path in paths {
            let name = path.display().to_string();
            let text = if f == "-" {
                let mut s = String::new();
                std::io::stdin().read_to_string(&mut s).map_err(|e| format!("stdin: {e}"))?;
                s
            } else {
                std::fs::read_to_string(&path).map_err(|e| format!("{name}: {e}"))?
            };
            let format = from.or_else(|| Format::of_path(&path)).unwrap_or_else(|| Format::sniff(&text));
            crate::telemetry::format_used("read", format);
            for o in formats::objects(&text, format).map_err(|e| format!("{name}: {e}"))? {
                out.push((name.clone(), o));
            }
        }
    }
    Ok(out)
}

/// Where a kind is served: its resource's name and whether it is namespaced.
#[derive(Clone)]
struct Resource {
    name: String,
    namespaced: bool,
}

/// Each API group version's resources, from discovery, asked once.
struct Discovery {
    seen: HashMap<String, Vec<(String, Resource)>>,
    /// A custom resource definition was applied: its kind may take a moment to be served.
    defined: bool,
}

impl Discovery {
    fn find(&mut self, conn: &mut client::Conn, api_version: &str, kind: &str, fresh: bool) -> Result<Option<Resource>, String> {
        if fresh || !self.seen.contains_key(api_version) {
            let path = if api_version.contains('/') { format!("/apis/{api_version}") } else { format!("/api/{api_version}") };
            let list = match conn.json("GET", &path, None) {
                Ok(v) => v["resources"].as_array().cloned().unwrap_or_default(),
                Err(e) if e.code == 404 => Vec::new(),
                Err(e) => return Err(format!("discovery of {api_version}: {e}")),
            };
            let kinds = list.iter().filter(|r| r["name"].as_str().is_some_and(|n| !n.contains('/')))
                .map(|r| (r["kind"].as_str().unwrap_or("").to_string(), Resource { name: r["name"].as_str().unwrap_or("").to_string(), namespaced: r["namespaced"] == true }))
                .collect();
            self.seen.insert(api_version.to_string(), kinds);
        }
        Ok(self.seen[api_version].iter().find(|(k, _)| k == kind).map(|(_, r)| r.clone()))
    }
}

/// What an apply did to one object.
#[derive(Debug, PartialEq)]
pub enum Outcome {
    Created,
    Configured,
    Unchanged,
}

/// Applies the objects in turn (namespaces and custom resource definitions first, as what
/// follows may need them), writing a line for each; the number that failed.
pub fn apply(api: &Api, objs: Vec<(String, Value)>, namespace: Option<&str>, out: &mut dyn Write) -> usize {
    let mut objs = objs;
    objs.sort_by_key(|(_, o)| match o["kind"].as_str() {
        Some("Namespace") => 0,
        Some("CustomResourceDefinition") => 1,
        _ => 2,
    });
    let mut conn = api.conn();
    let mut disc = Discovery { seen: HashMap::new(), defined: false };
    let mut failed = 0;
    for (src, o) in objs {
        let kind = o["kind"].as_str().unwrap_or("").to_string();
        let group = o["apiVersion"].as_str().and_then(|v| v.split_once('/')).map(|(g, _)| g.to_string()).unwrap_or_default();
        let shown = format!("{}{}/{}", kind.to_lowercase(), if group.is_empty() { String::new() } else { format!(".{group}") }, o["metadata"]["name"].as_str().unwrap_or("?"));
        match apply_one(&mut conn, &mut disc, &o, namespace) {
            Ok(done) => {
                disc.defined |= kind == "CustomResourceDefinition";
                let word = match done {
                    Outcome::Created => "created",
                    Outcome::Configured => "configured",
                    Outcome::Unchanged => "unchanged",
                };
                let _ = writeln!(out, "{shown} {word}");
            }
            Err(e) => {
                failed += 1;
                eprintln!("error: {src}: {shown}: {e}");
            }
        }
    }
    failed
}

fn apply_one(conn: &mut client::Conn, disc: &mut Discovery, o: &Value, namespace: Option<&str>) -> Result<Outcome, String> {
    let (Some(api_version), Some(kind)) = (o["apiVersion"].as_str(), o["kind"].as_str()) else {
        return Err("apiVersion and kind are required".into());
    };
    let Some(name) = o["metadata"]["name"].as_str().filter(|n| !n.is_empty()) else {
        return Err("metadata.name is required (generateName is not applied)".into());
    };
    // A kind just defined (a custom resource after its definition) shows in discovery soon.
    let mut res = disc.find(conn, api_version, kind, false)?;
    for _ in 0..20 {
        if res.is_some() || !disc.defined {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(250));
        res = disc.find(conn, api_version, kind, true)?;
    }
    let res = res.ok_or_else(|| format!("no kind {kind:?} is served in {api_version}"))?;
    let base = if api_version.contains('/') { format!("/apis/{api_version}") } else { format!("/api/{api_version}") };
    let path = if res.namespaced {
        let ns = o["metadata"]["namespace"].as_str().filter(|n| !n.is_empty()).or(namespace).unwrap_or("default");
        if let (Some(given), Some(own)) = (namespace, o["metadata"]["namespace"].as_str()) {
            if given != own {
                return Err(format!("the namespace of the object ({own}) does not match the namespace given ({given})"));
            }
        }
        format!("{base}/namespaces/{}/{}/{}", client::q(ns), res.name, client::q(name))
    } else {
        format!("{base}/{}/{}", res.name, client::q(name))
    };
    let before = match conn.json("GET", &path, None) {
        Ok(v) => Some(v["metadata"]["resourceVersion"].clone()),
        Err(e) if e.code == 404 => None,
        Err(e) => return Err(e.to_string()),
    };
    let (_, body) = conn.call("PATCH", &format!("{path}?fieldManager=kib&force=true"), "application/apply-patch+yaml", o.to_string().as_bytes()).map_err(|e| e.to_string())?;
    let after: Value = serde_json::from_slice(&body).map_err(|e| e.to_string())?;
    Ok(match before {
        None => Outcome::Created,
        Some(rv) if rv == after["metadata"]["resourceVersion"] => Outcome::Unchanged,
        Some(_) => Outcome::Configured,
    })
}

/// The API server to use: `--server` (with `--token-file`, `--ca-file`), or a kubeconfig's
/// current context (`--kubeconfig`, else $KUBECONFIG's first file, else ~/.kube/config).
pub fn connect(server: Option<String>, token: Option<String>, ca_file: Option<String>, kubeconfig: Option<String>) -> Result<Api, String> {
    if let Some(server) = server {
        let base = client::Url::parse(&server).map_err(|e| format!("{server}: {e}"))?;
        let tls = if base.tls { Some(client::tls_config(ca_file.as_deref()).map_err(|e| e.to_string())?) } else { None };
        return Ok(Api { base, token, tls });
    }
    let path = kubeconfig
        .or_else(|| std::env::var("KUBECONFIG").ok().and_then(|k| k.split(':').find(|p| !p.is_empty()).map(String::from)))
        .or_else(|| std::env::var("HOME").ok().map(|h| format!("{h}/.kube/config")))
        .ok_or("no --server and no kubeconfig")?;
    client::from_kubeconfig(&path).map(|(api, _)| api)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn files_of_each_format_are_created_then_unchanged_then_configured() {
        let dir = std::env::temp_dir().join(format!("kib-apply-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("state")).unwrap();
        let st = crate::store::Store::open(&dir.join("state"), None).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let sv = crate::api::Server { st, tls: None, token: None };
        std::thread::spawn(move || crate::api::serve(sv, listener));
        let api = connect(Some(format!("http://{addr}")), None, None, None).unwrap();
        api.conn().json("POST", "/api/v1/namespaces", Some(&serde_json::json!({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "default"}}))).unwrap();
        let files = [
            ("a.yaml", "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: from-yaml\ndata:\n  port: \"8080\"\n---\napiVersion: v1\nkind: Namespace\nmetadata:\n  name: team\n"),
            ("b.json", r#"{"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "from-json", "namespace": "team"}, "data": {"port": "8080"}}"#),
            ("c.toml", "apiVersion = \"v1\"\nkind = \"ConfigMap\"\n[metadata]\nname = \"from-toml\"\n[data]\nport = \"8080\"\n"),
            ("d.toon", "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: from-toon\ndata:\n  port: \"8080\"\n"),
        ];
        for (f, text) in files {
            std::fs::write(dir.join(f), text).unwrap();
        }
        let run = || {
            let objs = read(&[dir.to_str().unwrap().to_string()], None).unwrap();
            let mut out = Vec::new();
            assert_eq!(apply(&api, objs, None, &mut out), 0);
            String::from_utf8(out).unwrap()
        };
        assert_eq!(run(), "namespace/team created\nconfigmap/from-yaml created\nconfigmap/from-json created\nconfigmap/from-toml created\nconfigmap/from-toon created\n");
        assert_eq!(run(), "namespace/team unchanged\nconfigmap/from-yaml unchanged\nconfigmap/from-json unchanged\nconfigmap/from-toml unchanged\nconfigmap/from-toon unchanged\n");
        for (f, text) in files {
            std::fs::write(dir.join(f), text.replace("8080", "9090")).unwrap();
        }
        assert_eq!(run(), "namespace/team unchanged\nconfigmap/from-yaml configured\nconfigmap/from-json configured\nconfigmap/from-toml configured\nconfigmap/from-toon configured\n");
        let mut conn = api.conn();
        assert_eq!(conn.json("GET", "/api/v1/namespaces/team/configmaps/from-json", None).unwrap()["data"]["port"], "9090");
        // An object of no known kind, or without a name: said, and counted.
        let bad = vec![("x".to_string(), serde_json::json!({"apiVersion": "v1", "kind": "Nothing", "metadata": {"name": "n"}})), ("y".to_string(), serde_json::json!({"apiVersion": "v1", "kind": "ConfigMap"}))];
        assert_eq!(apply(&api, bad, None, &mut Vec::new()), 2);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
