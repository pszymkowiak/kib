//! CNI: a pod's network made by the cluster's network plugins (Calico, Cilium, Flannel...)
//! rather than by kib's own bridge, as kubelet's container runtime has them make it: the first
//! configuration in the configuration directory (`/etc/cni/net.d`, in name order), its plugins
//! run one after the other from the binary directories (`/opt/cni/bin`) with ADD, each given
//! the previous one's result; DEL in reverse order when the pod goes, with the result kept.
//! The spec: github.com/containernetworking/cni/blob/main/SPEC.md.
use serde_json::{json, Value};
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct Cni {
    pub conf_dir: PathBuf,
    pub bin_dirs: Vec<PathBuf>,
}

/// A pod, as the plugins are told of it (CNI_ARGS, as kubelet's runtimes pass them).
pub struct PodRef<'a> {
    pub namespace: &'a str,
    pub name: &'a str,
    pub uid: &'a str,
}

/// A host port the pod asks for, for plugins that take portMappings (portmap).
pub struct Port {
    pub host_port: u16,
    pub container_port: u16,
    pub protocol: String,
    pub host_ip: String,
}

impl Cni {
    /// The network configuration in force: the first `.conflist`, `.conf` or `.json` of the
    /// directory by name, a single plugin's turned into a list. None until the network plugin
    /// has written one (pods then wait, as kubelet's "network plugin not ready").
    pub fn config(&self) -> Option<Value> {
        let mut files: Vec<PathBuf> = std::fs::read_dir(&self.conf_dir).ok()?.flatten().map(|e| e.path())
            .filter(|p| matches!(p.extension().and_then(|e| e.to_str()), Some("conflist" | "conf" | "json"))).collect();
        files.sort();
        for f in files {
            let Ok(v) = std::fs::read(&f).map_err(|_| ()).and_then(|b| serde_json::from_slice::<Value>(&b).map_err(|_| ())) else {
                trace!("cni: {} skipped: not readable JSON", f.display());
                continue;
            };
            if v["plugins"].is_array() {
                if v["disabled"] == true {
                    trace!("cni: {} skipped: disabled", f.display());
                    continue;
                }
                return Some(v);
            }
            if v["type"].is_string() {
                return Some(json!({"cniVersion": v["cniVersion"], "name": v["name"], "plugins": [v]}));
            }
        }
        None
    }

    fn binary(&self, kind: &str) -> Option<PathBuf> {
        if kind.is_empty() || kind.contains('/') || kind.contains("..") {
            return None;
        }
        self.bin_dirs.iter().map(|d| d.join(kind)).find(|p| p.is_file())
    }

    /// One plugin run: its result, or the error it gave (in its own words).
    #[allow(clippy::too_many_arguments)]
    fn exec(&self, plugin: &Value, list: &Value, command: &str, id: &str, netns: &str, pod: &PodRef, prev: Option<&Value>, ports: &[Port]) -> Result<Value, String> {
        let kind = plugin["type"].as_str().unwrap_or("");
        let bin = self.binary(kind).ok_or_else(|| format!("failed to find plugin \"{kind}\" in path {:?}", self.bin_dirs))?;
        let mut conf = plugin.clone();
        conf["cniVersion"] = list["cniVersion"].clone();
        conf["name"] = list["name"].clone();
        if let Some(p) = prev {
            conf["prevResult"] = p.clone();
        }
        // runtimeConfig: what a plugin's capabilities ask for and the runtime knows.
        if plugin["capabilities"]["portMappings"] == true && !ports.is_empty() {
            conf["runtimeConfig"]["portMappings"] = json!(ports.iter().map(|p| {
                let mut m = json!({"hostPort": p.host_port, "containerPort": p.container_port, "protocol": p.protocol.to_lowercase()});
                if !p.host_ip.is_empty() {
                    m["hostIP"] = json!(p.host_ip);
                }
                m
            }).collect::<Vec<_>>());
        }
        let path: Vec<String> = self.bin_dirs.iter().map(|d| d.to_string_lossy().into_owned()).collect();
        let args = format!("IgnoreUnknown=1;K8S_POD_NAMESPACE={};K8S_POD_NAME={};K8S_POD_INFRA_CONTAINER_ID={id};K8S_POD_UID={}", pod.namespace, pod.name, pod.uid);
        let mut child = Command::new(&bin)
            .env("CNI_COMMAND", command).env("CNI_CONTAINERID", id).env("CNI_NETNS", netns).env("CNI_IFNAME", "eth0")
            .env("CNI_ARGS", args).env("CNI_PATH", path.join(":"))
            .env("PATH", "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin")
            .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().map_err(|e| format!("{}: {e}", bin.display()))?;
        if let Some(mut i) = child.stdin.take() {
            if let Err(e) = i.write_all(conf.to_string().as_bytes()) {
                debug!("cni {command} {kind} for {id}: its configuration not written: {e}");
            }
        }
        // Bounded as kubelet bounds a runtime request (2 min), DEL less: a plugin that hangs
        // must not hold a pod's start, nor its teardown and with it its deletion, forever.
        let limit = Duration::from_secs(if command == "DEL" { 60 } else { 120 });
        let out = crate::util::output_within(child, limit).map_err(|e| format!("plugin type=\"{kind}\" name=\"{}\" ({command}): {e}", s(&list["name"])))?;
        let v: Value = serde_json::from_slice(&out.stdout).unwrap_or(Value::Null);
        if !out.status.success() {
            let msg = v["msg"].as_str().map(String::from).unwrap_or_else(|| String::from_utf8_lossy(&out.stderr).trim().to_string());
            let details = v["details"].as_str().filter(|d| !d.is_empty()).map(|d| format!(": {d}")).unwrap_or_default();
            debug!("cni {command} {kind} for {id} in {netns} (eth0): {}: {msg}{details}", out.status);
            return Err(format!("plugin type=\"{kind}\" name=\"{}\" failed ({command}): {msg}{details}", s(&list["name"])));
        }
        debug!("cni {command} {kind} for {id} in {netns} (eth0): {}", ipv4_of(&v).unwrap_or_else(|| "ok".into()));
        Ok(v)
    }

    /// ADD: the pod's network made in `netns` (a path, /run/netns/...); its IPv4 address, and
    /// what DEL needs later (kept by the caller beside the pod).
    pub fn add(&self, id: &str, netns: &str, pod: &PodRef, ports: &[Port]) -> Result<(String, Value), String> {
        let Some(list) = self.config() else {
            debug!("cni: no configuration in {} yet: {id} waits for the network plugin", self.conf_dir.display());
            return Err("network plugin not ready: cni config uninitialized".into());
        };
        let mut prev: Option<Value> = None;
        for p in list["plugins"].as_array().into_iter().flatten() {
            // portmap without a port to map gives back the result it was given: not run for that.
            if p["type"] == "portmap" && ports.is_empty() && prev.is_some() {
                continue;
            }
            let r = self.exec(p, &list, "ADD", id, netns, pod, prev.as_ref(), ports)?;
            // A plugin that only adjusts (portmap, tuning, bandwidth) passes the result on.
            if r.is_object() && (r["ips"].is_array() || r["ip4"].is_object() || r["interfaces"].is_array()) {
                prev = Some(r);
            }
        }
        let result = prev.ok_or("the network plugins gave no result")?;
        let ip = ipv4_of(&result).ok_or_else(|| format!("the network plugins gave no IPv4 address: {result}"))?;
        debug!("cni ADD {} for {id}: {ip}", s(&list["name"]));
        Ok((ip, json!({"config": list, "result": result, "id": id, "netns": netns})))
    }

    /// DEL, with what ADD kept: the plugins in reverse order, each given the result. Errors are
    /// returned but the caller goes on (a network half gone is still to be torn down).
    pub fn del(&self, kept: &Value, pod: &PodRef, ports: &[Port]) -> Result<(), String> {
        let list = if kept["config"]["plugins"].is_array() { kept["config"].clone() } else { self.config().ok_or("no CNI configuration to tear the network down with")? };
        let (id, netns) = (s(&kept["id"]), s(&kept["netns"]));
        debug!("cni DEL {} for {id} in {netns}", s(&list["name"]));
        let mut err = Ok(());
        for p in list["plugins"].as_array().into_iter().flatten().rev() {
            if let Err(e) = self.exec(p, &list, "DEL", id, netns, pod, kept.get("result").filter(|r| !r.is_null()), ports) {
                err = Err(e);
            }
        }
        err
    }
}

fn s(v: &Value) -> &str {
    v.as_str().unwrap_or("")
}

/// The first IPv4 address of a result: `ips[].address` (CNI 0.3 and later) or `ip4.ip` (0.2),
/// without its prefix length.
pub fn ipv4_of(result: &Value) -> Option<String> {
    let cidrs = result["ips"].as_array().into_iter().flatten().filter_map(|i| i["address"].as_str()).chain(result["ip4"]["ip"].as_str());
    cidrs.filter_map(|c| c.split('/').next()).find(|a| a.parse::<std::net::Ipv4Addr>().is_ok()).map(String::from)
}

/// Where a pod's network namespace is named for the plugins.
pub fn netns_path(name: &str) -> String {
    format!("/run/netns/{name}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;

    fn tmp() -> PathBuf {
        let d = std::env::temp_dir().join(format!("kib-cni-{}", crate::util::hex(&crate::util::random(6))));
        std::fs::create_dir_all(d.join("net.d")).unwrap();
        std::fs::create_dir_all(d.join("bin")).unwrap();
        d
    }

    /// A plugin of shell: it records its environment and stdin, and answers as told.
    fn plugin(d: &Path, name: &str, answer: &str) {
        let script = format!("#!/bin/sh\nenv | grep ^CNI_ | sort > {d}/{name}.$CNI_COMMAND.env\ncat > {d}/{name}.$CNI_COMMAND.in\necho '{answer}'\n", d = d.display());
        let p = d.join("bin").join(name);
        std::fs::write(&p, script).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[test]
    fn plugins_chain_with_their_results_and_tear_down_in_reverse() {
        let d = tmp();
        std::fs::write(d.join("net.d/10-calico.conflist"), r#"{"cniVersion":"1.0.0","name":"k8s-pod-network","plugins":[{"type":"calico"},{"type":"portmap","capabilities":{"portMappings":true}}]}"#).unwrap();
        std::fs::write(d.join("net.d/99-other.conf"), r#"{"cniVersion":"0.4.0","name":"other","type":"bridge"}"#).unwrap();
        plugin(&d, "calico", r#"{"cniVersion":"1.0.0","interfaces":[{"name":"eth0"}],"ips":[{"address":"10.244.6.7/32"}]}"#);
        plugin(&d, "portmap", r#"{"cniVersion":"1.0.0","interfaces":[{"name":"eth0"}],"ips":[{"address":"10.244.6.7/32"}]}"#);
        let cni = Cni { conf_dir: d.join("net.d"), bin_dirs: vec![d.join("bin")] };
        let pod = PodRef { namespace: "ns", name: "p", uid: "u1" };
        let ports = [Port { host_port: 8080, container_port: 80, protocol: "TCP".into(), host_ip: String::new() }];
        let (ip, kept) = cni.add("kib-u1", &netns_path("kib7"), &pod, &ports).unwrap();
        assert_eq!(ip, "10.244.6.7");
        let env = std::fs::read_to_string(d.join("calico.ADD.env")).unwrap();
        assert!(env.contains("CNI_NETNS=/run/netns/kib7") && env.contains("CNI_IFNAME=eth0") && env.contains("K8S_POD_NAMESPACE=ns;K8S_POD_NAME=p"), "{env}");
        let pm: Value = serde_json::from_str(&std::fs::read_to_string(d.join("portmap.ADD.in")).unwrap()).unwrap();
        assert_eq!(pm["prevResult"]["ips"][0]["address"], "10.244.6.7/32");
        assert_eq!(pm["runtimeConfig"]["portMappings"], json!([{"hostPort": 8080, "containerPort": 80, "protocol": "tcp"}]));
        assert_eq!(pm["name"], "k8s-pod-network");
        cni.del(&kept, &pod, &ports).unwrap();
        let del: Value = serde_json::from_str(&std::fs::read_to_string(d.join("calico.DEL.in")).unwrap()).unwrap();
        assert_eq!(del["prevResult"]["ips"][0]["address"], "10.244.6.7/32");
        // No port to map: portmap is not run, the result is the network plugin's.
        std::fs::remove_file(d.join("portmap.ADD.in")).unwrap();
        assert_eq!(cni.add("kib-u3", &netns_path("kib9"), &pod, &[]).unwrap().0, "10.244.6.7");
        assert!(!d.join("portmap.ADD.in").exists());
        // A failing plugin's own error, in its words.
        plugin(&d, "calico", r#"{"code":11,"msg":"no IPs left","details":"pool exhausted"}"#);
        std::fs::write(d.join("bin/calico"), "#!/bin/sh\ncat >/dev/null\necho '{\"code\":11,\"msg\":\"no IPs left\"}'\nexit 1\n").unwrap();
        let e = cni.add("kib-u2", &netns_path("kib8"), &pod, &[]).unwrap_err();
        assert!(e.contains("no IPs left"), "{e}");
        // No configuration yet: not ready.
        let none = Cni { conf_dir: d.join("missing"), bin_dirs: vec![d.join("bin")] };
        assert!(none.add("x", "y", &pod, &[]).unwrap_err().contains("not ready"));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn addresses_of_both_result_versions() {
        assert_eq!(ipv4_of(&json!({"ips": [{"address": "fd00::1/128"}, {"address": "10.1.2.3/24"}]})).as_deref(), Some("10.1.2.3"));
        assert_eq!(ipv4_of(&json!({"ip4": {"ip": "10.9.8.7/16"}})).as_deref(), Some("10.9.8.7"));
        assert_eq!(ipv4_of(&json!({})), None);
    }
}
