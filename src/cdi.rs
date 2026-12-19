//! The Container Device Interface, as containerd applies it: spec files (YAML or JSON,
//! cdiVersion up to 0.8.0) in /etc/cdi and /var/run/cdi name devices `vendor/class=name`
//! and the edits a container using one gets (environment, device nodes, mounts, hooks,
//! additional groups), the spec's own edits first, then the device's. kib applies them to
//! the OCI config it hands crun. Only asked for by a device plugin's Allocate (its
//! cdi_devices, or cdi.k8s.io/ annotations) or a runtime handler mapped to a CDI kind
//! (`--runtime-handler nvidia=cdi:nvidia.com/gpu`): never by a pod on its own.
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

/// The highest cdiVersion kib reads.
const MAX_VERSION: (u64, u64, u64) = (0, 8, 0);

/// Where spec files are, the later directory winning for a device both name.
static DIRS: OnceLock<Vec<PathBuf>> = OnceLock::new();

pub fn set_dirs(dirs: Vec<PathBuf>) {
    let _ = DIRS.set(dirs);
}

pub fn dirs() -> Vec<PathBuf> {
    DIRS.get().cloned().unwrap_or_else(|| vec![PathBuf::from("/etc/cdi"), PathBuf::from("/var/run/cdi")])
}

/// Runtime handlers run with crun plus CDI devices of a kind (`nvidia` -> `nvidia.com/gpu`),
/// as nvidia-container-runtime in its cdi mode: none unless the node was started with them.
static HANDLERS: OnceLock<Vec<(String, String)>> = OnceLock::new();

pub fn set_handlers(h: Vec<(String, String)>) {
    let _ = HANDLERS.set(h);
}

/// The CDI kind a runtime handler stands for, when the node maps it.
pub fn handler_kind(handler: &str) -> Option<String> {
    HANDLERS.get()?.iter().find(|(h, _)| h == handler).map(|(_, k)| k.clone())
}

/// Whether a CDI kind is one a handler of the node maps to (a pod's kept kind, from before a
/// restart with other flags, counts no more).
pub fn handler_kind_known(kind: &str) -> bool {
    HANDLERS.get().is_some_and(|h| h.iter().any(|(_, k)| k == kind))
}

/// Parses `--runtime-handler nvidia=cdi:nvidia.com/gpu,other=cdi:vendor.com/class`.
pub fn parse_handlers(s: &str) -> Result<Vec<(String, String)>, String> {
    let mut out = Vec::new();
    for item in s.split(',').map(str::trim).filter(|i| !i.is_empty()) {
        let (h, target) = item.split_once('=').ok_or_else(|| format!("{item:?}: expected HANDLER=cdi:VENDOR/CLASS"))?;
        let kind = target.strip_prefix("cdi:").ok_or_else(|| format!("{item:?}: only cdi:VENDOR/CLASS targets are known"))?;
        if h.is_empty() || matches!(h, "runc" | "crun") || parse_kind(kind).is_none() {
            return Err(format!("{item:?}: expected HANDLER=cdi:VENDOR/CLASS"));
        }
        out.push((h.to_string(), kind.to_string()));
    }
    Ok(out)
}

/// A device node the container gets: created in its /dev and allowed by its device cgroup.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DeviceNode {
    pub path: String,
    pub host_path: Option<String>,
    pub kind: Option<String>,
    pub major: Option<i64>,
    pub minor: Option<i64>,
    pub file_mode: Option<u32>,
    /// The cgroup access: r, w, m (all by default).
    pub permissions: Option<String>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Mount {
    pub host_path: String,
    pub container_path: String,
    pub kind: Option<String>,
    pub options: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Hook {
    pub hook_name: String,
    pub path: String,
    pub args: Vec<String>,
    pub env: Vec<String>,
    pub timeout: Option<i64>,
}

/// What a container gets from its devices: CDI's containerEdits, and the annotations a
/// device plugin's Allocate adds.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Edits {
    pub env: Vec<String>,
    pub device_nodes: Vec<DeviceNode>,
    pub mounts: Vec<Mount>,
    pub hooks: Vec<Hook>,
    pub additional_gids: Vec<u32>,
    pub annotations: BTreeMap<String, String>,
}

impl Edits {
    pub fn is_empty(&self) -> bool {
        *self == Edits::default()
    }

    pub fn extend(&mut self, o: Edits) {
        self.env.extend(o.env);
        self.device_nodes.extend(o.device_nodes);
        self.mounts.extend(o.mounts);
        self.hooks.extend(o.hooks);
        self.additional_gids.extend(o.additional_gids);
        self.annotations.extend(o.annotations);
    }

    /// The environment as (name, value), the last of a name winning.
    pub fn env_pairs(&self) -> Vec<(String, String)> {
        let mut out: Vec<(String, String)> = Vec::new();
        for kv in &self.env {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            out.retain(|(x, _)| x != k);
            out.push((k.to_string(), v.to_string()));
        }
        out
    }
}

/// One spec file: its kind's devices, by name.
#[derive(Clone, Debug, Default)]
pub struct Spec {
    pub version: String,
    pub kind: String,
    pub edits: Edits,
    pub devices: BTreeMap<String, Edits>,
    pub file: PathBuf,
}

fn text(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn strings(v: &Value, what: &str) -> Result<Vec<String>, String> {
    match v {
        Value::Null => Ok(Vec::new()),
        Value::Array(a) => a.iter().map(|x| text(x).ok_or_else(|| format!("{what}: not a string"))).collect(),
        _ => Err(format!("{what}: not a list")),
    }
}

fn int(v: &Value, what: &str) -> Result<Option<i64>, String> {
    match v {
        Value::Null => Ok(None),
        Value::Number(n) => n.as_i64().map(Some).ok_or_else(|| format!("{what}: not an integer")),
        // YAML file modes are often written in octal (0666); JSON has them in decimal.
        Value::String(s) => {
            let s = s.trim();
            let parsed = if let Some(o) = s.strip_prefix("0o").or_else(|| s.strip_prefix('0').filter(|r| !r.is_empty())) {
                i64::from_str_radix(o, 8)
            } else {
                s.parse()
            };
            parsed.map(Some).map_err(|_| format!("{what}: not an integer"))
        }
        _ => Err(format!("{what}: not an integer")),
    }
}

fn edits(v: &Value, at: &str) -> Result<Edits, String> {
    if v.is_null() {
        return Ok(Edits::default());
    }
    if !v.is_object() {
        return Err(format!("{at}: containerEdits is not an object"));
    }
    let mut e = Edits { env: strings(&v["env"], &format!("{at}.env"))?, ..Edits::default() };
    for (i, d) in v["deviceNodes"].as_array().into_iter().flatten().enumerate() {
        let w = format!("{at}.deviceNodes[{i}]");
        let path = text(&d["path"]).filter(|p| p.starts_with('/')).ok_or_else(|| format!("{w}: path must be absolute"))?;
        let kind = text(&d["type"]).filter(|t| !t.is_empty());
        if let Some(k) = &kind {
            if !matches!(k.as_str(), "c" | "b" | "u" | "p") {
                return Err(format!("{w}: invalid type {k:?}"));
            }
        }
        let permissions = text(&d["permissions"]).filter(|p| !p.is_empty());
        if let Some(p) = &permissions {
            if !p.chars().all(|c| matches!(c, 'r' | 'w' | 'm')) {
                return Err(format!("{w}: invalid permissions {p:?}"));
            }
        }
        e.device_nodes.push(DeviceNode {
            path,
            host_path: text(&d["hostPath"]).filter(|p| !p.is_empty()),
            kind,
            major: int(&d["major"], &w)?,
            minor: int(&d["minor"], &w)?,
            file_mode: int(&d["fileMode"], &w)?.map(|m| m as u32),
            permissions,
            uid: int(&d["uid"], &w)?.map(|u| u as u32),
            gid: int(&d["gid"], &w)?.map(|g| g as u32),
        });
    }
    for (i, m) in v["mounts"].as_array().into_iter().flatten().enumerate() {
        let w = format!("{at}.mounts[{i}]");
        let host_path = text(&m["hostPath"]).filter(|p| !p.is_empty()).ok_or_else(|| format!("{w}: hostPath missing"))?;
        let container_path = text(&m["containerPath"]).filter(|p| p.starts_with('/')).ok_or_else(|| format!("{w}: containerPath must be absolute"))?;
        e.mounts.push(Mount { host_path, container_path, kind: text(&m["type"]).filter(|t| !t.is_empty()), options: strings(&m["options"], &w)? });
    }
    for (i, h) in v["hooks"].as_array().into_iter().flatten().enumerate() {
        let w = format!("{at}.hooks[{i}]");
        let hook_name = text(&h["hookName"]).unwrap_or_default();
        if !matches!(hook_name.as_str(), "prestart" | "createRuntime" | "createContainer" | "startContainer" | "poststart" | "poststop") {
            return Err(format!("{w}: invalid hookName {hook_name:?}"));
        }
        let path = text(&h["path"]).filter(|p| p.starts_with('/')).ok_or_else(|| format!("{w}: path must be absolute"))?;
        e.hooks.push(Hook { hook_name, path, args: strings(&h["args"], &w)?, env: strings(&h["env"], &w)?, timeout: int(&h["timeout"], &w)? });
    }
    for g in v["additionalGids"].as_array().into_iter().flatten() {
        e.additional_gids.push(g.as_u64().filter(|g| *g <= u32::MAX as u64).ok_or_else(|| format!("{at}.additionalGids: not a group ID"))? as u32);
    }
    if v["intelRdt"].is_object() || v["netDevices"].as_array().is_some_and(|l| !l.is_empty()) {
        warn!("cdi: {at}: intelRdt and netDevices are not applied by kib");
    }
    Ok(e)
}

fn semver(v: &str) -> Option<(u64, u64, u64)> {
    let mut p = v.trim_start_matches('v').split('.').map(|x| x.parse::<u64>().ok());
    Some((p.next()??, p.next().flatten().unwrap_or(0), p.next().flatten().unwrap_or(0)))
}

/// `vendor/class` of a kind, checked as the CDI names them.
pub fn parse_kind(kind: &str) -> Option<(&str, &str)> {
    let (vendor, class) = kind.split_once('/')?;
    let ok_vendor = !vendor.is_empty() && vendor.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
        && vendor.starts_with(|c: char| c.is_ascii_alphanumeric()) && vendor.ends_with(|c: char| c.is_ascii_alphanumeric());
    let ok_class = !class.is_empty() && class.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        && class.starts_with(|c: char| c.is_ascii_alphanumeric()) && class.ends_with(|c: char| c.is_ascii_alphanumeric());
    (ok_vendor && ok_class).then_some((vendor, class))
}

/// `vendor/class=name` split into its kind and name, when it is a qualified device name.
pub fn parse_name(n: &str) -> Option<(&str, &str)> {
    let (kind, name) = n.split_once('=')?;
    parse_kind(kind)?;
    let ok = !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | ':'))
        && name.starts_with(|c: char| c.is_ascii_alphanumeric()) && name.ends_with(|c: char| c.is_ascii_alphanumeric());
    ok.then_some((kind, name))
}

/// Parses a spec file's text: JSON, or YAML.
pub fn parse(src: &str, file: &Path) -> Result<Spec, String> {
    let v: Value = if src.trim_start().starts_with('{') {
        serde_json::from_str(src).map_err(|e| e.to_string())?
    } else {
        crate::yaml::parse(src)?.value
    };
    let version = text_or(&v["cdiVersion"]);
    let parsed = semver(&version).ok_or_else(|| format!("cdiVersion {version:?} is not a version"))?;
    if parsed > MAX_VERSION {
        return Err(format!("cdiVersion {version} is newer than kib reads (up to 0.8.0)"));
    }
    let kind = text_or(&v["kind"]);
    if parse_kind(&kind).is_none() {
        return Err(format!("kind {kind:?} is not vendor/class"));
    }
    let mut spec = Spec { version, edits: edits(&v["containerEdits"], "containerEdits")?, kind, devices: BTreeMap::new(), file: file.to_path_buf() };
    for (i, d) in v["devices"].as_array().into_iter().flatten().enumerate() {
        let name = text(&d["name"]).unwrap_or_default();
        if parse_name(&format!("{}={name}", spec.kind)).is_none() {
            return Err(format!("devices[{i}]: invalid name {name:?}"));
        }
        let e = edits(&d["containerEdits"], &format!("devices[{i}] ({name})"))?;
        if spec.devices.insert(name.clone(), e).is_some() {
            return Err(format!("device {name:?} named twice"));
        }
    }
    if spec.devices.is_empty() {
        return Err("no devices".into());
    }
    Ok(spec)
}

fn text_or(v: &Value) -> String {
    text(v).unwrap_or_default()
}

/// The spec files of some directories.
#[derive(Default, Debug)]
pub struct Registry {
    pub specs: Vec<Spec>,
}

impl Registry {
    /// Reads every spec of `dirs` (*.json, *.yaml, *.yml); a spec that does not parse is left
    /// out with a warning, as the CDI cache does.
    pub fn load(dirs: &[PathBuf]) -> Registry {
        let mut specs = Vec::new();
        for d in dirs {
            let mut files: Vec<PathBuf> = std::fs::read_dir(d).into_iter().flatten().flatten().map(|e| e.path())
                .filter(|p| matches!(p.extension().and_then(|e| e.to_str()), Some("json" | "yaml" | "yml")))
                .collect();
            files.sort();
            for f in files {
                match std::fs::read_to_string(&f).map_err(|e| e.to_string()).and_then(|t| parse(&t, &f)) {
                    Ok(s) => {
                        trace!("cdi: {}: {} (cdiVersion {}), {} devices", f.display(), s.kind, s.version, s.devices.len());
                        specs.push(s)
                    }
                    Err(e) => warn!("cdi: {}: {e}; left out", f.display()),
                }
            }
        }
        Registry { specs }
    }

    /// The spec defining `kind=name`: that of the last directory, as /var/run/cdi wins over
    /// /etc/cdi; within one, the first file.
    fn find(&self, kind: &str, name: &str) -> Option<&Spec> {
        let mut found: Option<&Spec> = None;
        for s in self.specs.iter().filter(|s| s.kind == kind && s.devices.contains_key(name)) {
            match found {
                Some(f) if f.file.parent() == s.file.parent() => {}
                _ => found = Some(s),
            }
        }
        found
    }

    /// The edits of the devices named: each spec's own edits once, before those of its first
    /// device, then each device's. A name that resolves to nothing is an error, as containerd's.
    pub fn resolve(&self, names: &[String]) -> Result<Edits, String> {
        let mut out = Edits::default();
        let mut specs_done: Vec<&Path> = Vec::new();
        let mut seen: Vec<&str> = Vec::new();
        for n in names {
            if seen.contains(&n.as_str()) {
                continue;
            }
            seen.push(n);
            let (kind, name) = parse_name(n).ok_or_else(|| format!("CDI device name {n:?} is not vendor/class=name"))?;
            let spec = self.find(kind, name).ok_or_else(|| format!("unresolvable CDI devices {n}"))?;
            if !specs_done.contains(&spec.file.as_path()) {
                specs_done.push(&spec.file);
                out.extend(spec.edits.clone());
            }
            out.extend(spec.devices[name].clone());
        }
        Ok(out)
    }
}

/// The CDI devices NVIDIA_VISIBLE_DEVICES names, as nvidia-container-runtime's cdi mode reads
/// it from the container's environment (`env`, the last of a name winning): `all`, none
/// (`none`, `void`, empty), or indexes, UUIDs or qualified names separated by commas. Unset,
/// a legacy CUDA image (CUDA_VERSION without NVIDIA_REQUIRE_CUDA) gets all, others none.
pub fn visible_devices(env: &[(String, String)], kind: &str) -> Vec<String> {
    let get = |k: &str| env.iter().rev().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
    let value = match get("NVIDIA_VISIBLE_DEVICES") {
        Some(v) => v,
        None if get("CUDA_VERSION").is_some() && get("NVIDIA_REQUIRE_CUDA").is_none() => "all",
        None => return Vec::new(),
    };
    match value.trim() {
        "" | "none" | "void" => Vec::new(),
        list => list.split(',').map(str::trim).filter(|d| !d.is_empty())
            .map(|d| if parse_name(d).is_some() { d.to_string() } else { format!("{kind}={d}") }).collect(),
    }
}

/// The type, numbers, mode and owner of the device node at `path` on the host.
fn host_node(path: &str) -> Option<(String, i64, i64, u32, u32, u32)> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    let md = std::fs::metadata(path).ok()?;
    let ft = md.file_type();
    let kind = if ft.is_char_device() { "c" } else if ft.is_block_device() { "b" } else if ft.is_fifo() { "p" } else { return None };
    let rdev = md.rdev();
    Some((kind.to_string(), libc::major(rdev) as i64, libc::minor(rdev) as i64, md.mode() & 0o777, md.uid(), md.gid()))
}

/// Applies `e` to an OCI config: environment (replacing a variable of the same name), device
/// nodes (created and allowed by the device cgroup), mounts, hooks, groups, annotations.
pub fn apply(e: &Edits, b: &mut Value) -> Result<(), String> {
    if e.is_empty() {
        return Ok(());
    }
    let mut env: Vec<String> = b["process"]["env"].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(String::from)).collect();
    for (k, v) in e.env_pairs() {
        env.retain(|x| x.split('=').next() != Some(k.as_str()));
        env.push(format!("{k}={v}"));
    }
    b["process"]["env"] = json!(env);
    for d in &e.device_nodes {
        let host = d.host_path.as_deref().unwrap_or(&d.path);
        // What the spec leaves out is read from the host's node, as the CDI library does; a
        // node with its numbers but no type that the host lacks is a character device.
        let found = if d.kind.is_none() || d.major.is_none() || d.minor.is_none() { host_node(host) } else { None };
        let kind = d.kind.clone().or(found.as_ref().map(|f| f.0.clone())).or((d.major.is_some() && d.minor.is_some()).then(|| "c".to_string()))
            .ok_or_else(|| format!("CDI device node {host}: not found on the host"))?;
        let (major, minor) = match (d.major, d.minor, &found) {
            (Some(a), Some(i), _) => (a, i),
            (_, _, Some(f)) => (d.major.unwrap_or(f.1), d.minor.unwrap_or(f.2)),
            _ if kind == "p" => (0, 0),
            _ => return Err(format!("CDI device node {host}: no major and minor numbers, and none on the host")),
        };
        let mut node = json!({"path": d.path, "type": kind, "major": major, "minor": minor});
        if let Some(m) = d.file_mode.or(found.as_ref().map(|f| f.3)) {
            node["fileMode"] = json!(m);
        }
        if let Some(u) = d.uid {
            node["uid"] = json!(u);
        }
        if let Some(g) = d.gid.or(found.as_ref().map(|f| f.5)) {
            node["gid"] = json!(g);
        }
        let list = b["linux"]["devices"].as_array_mut();
        match list {
            Some(l) => {
                l.retain(|x| x["path"] != d.path.as_str());
                l.push(node);
            }
            None => b["linux"]["devices"] = json!([node]),
        }
        if kind != "p" {
            let access = d.permissions.clone().unwrap_or_else(|| "rwm".into());
            let rule = json!({"allow": true, "type": kind, "major": major, "minor": minor, "access": access});
            match b["linux"]["resources"]["devices"].as_array_mut() {
                Some(l) => l.push(rule),
                None => b["linux"]["resources"]["devices"] = json!([rule]),
            }
        }
    }
    for m in &e.mounts {
        let kind = m.kind.clone().unwrap_or_else(|| "bind".into());
        let mut options = m.options.clone();
        if kind == "bind" && !options.iter().any(|o| o == "bind" || o == "rbind") {
            options.push("rbind".into());
        }
        let mounts = b["mounts"].as_array_mut().ok_or("the OCI config has no mounts")?;
        mounts.retain(|x| x["destination"] != m.container_path.as_str());
        mounts.push(json!({"destination": m.container_path, "type": kind, "source": m.host_path, "options": options}));
    }
    for h in &e.hooks {
        let mut hook = json!({"path": h.path});
        if !h.args.is_empty() {
            hook["args"] = json!(h.args);
        }
        if !h.env.is_empty() {
            hook["env"] = json!(h.env);
        }
        if let Some(t) = h.timeout {
            hook["timeout"] = json!(t);
        }
        match b["hooks"][h.hook_name.as_str()].as_array_mut() {
            Some(l) => l.push(hook),
            None => b["hooks"][h.hook_name.as_str()] = json!([hook]),
        }
    }
    if !e.additional_gids.is_empty() {
        let mut gids: Vec<u64> = b["process"]["user"]["additionalGids"].as_array().into_iter().flatten().filter_map(Value::as_u64).collect();
        for g in &e.additional_gids {
            if !gids.contains(&(*g as u64)) {
                gids.push(*g as u64);
            }
        }
        b["process"]["user"]["additionalGids"] = json!(gids);
    }
    for (k, v) in &e.annotations {
        b["annotations"][k.as_str()] = json!(v);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const NVIDIA: &str = r#"---
cdiVersion: 0.7.0
kind: nvidia.com/gpu
devices:
- name: "0"
  containerEdits:
    deviceNodes:
    - path: /dev/nvidia0
      major: 195
      minor: 0
      gid: 44
    - path: /dev/dri/card0
      major: 226
      minor: 0
    hooks:
    - hookName: createContainer
      path: /usr/bin/nvidia-cdi-hook
      args:
      - nvidia-cdi-hook
      - create-symlinks
      - --link
      - ../card0::/dev/dri/by-path/pci-0000:01:00.0-card
      env:
      - NVIDIA_CTK_DEBUG=false
- name: GPU-1b2c3d4e-0000-1111-2222-333344445555
  containerEdits:
    deviceNodes:
    - path: /dev/nvidia0
      major: 195
      minor: 0
- name: all
  containerEdits:
    deviceNodes:
    - path: /dev/nvidia0
      major: 195
      minor: 0
containerEdits:
  env:
  - NVIDIA_VISIBLE_DEVICES=void
  deviceNodes:
  - path: /dev/nvidiactl
    major: 195
    minor: 255
  hooks:
  - hookName: createContainer
    path: /usr/bin/nvidia-cdi-hook
    args: [nvidia-cdi-hook, update-ldcache, --folder, /usr/lib/x86_64-linux-gnu]
  mounts:
  - hostPath: /usr/lib/x86_64-linux-gnu/libcuda.so.620.70
    containerPath: /usr/lib/x86_64-linux-gnu/libcuda.so.620.70
    options: [ro, nosuid, nodev, rbind, rprivate]
"#;

    fn spec(text: &str, file: &str) -> Spec {
        parse(text, Path::new(file)).unwrap()
    }

    #[test]
    fn parses_nvidia_yaml() {
        let s = spec(NVIDIA, "/var/run/cdi/nvidia.yaml");
        assert_eq!(s.kind, "nvidia.com/gpu");
        assert_eq!(s.version, "0.7.0");
        assert_eq!(s.devices.keys().collect::<Vec<_>>(), ["0", "GPU-1b2c3d4e-0000-1111-2222-333344445555", "all"]);
        let d0 = &s.devices["0"];
        assert_eq!(d0.device_nodes[0], DeviceNode { path: "/dev/nvidia0".into(), major: Some(195), minor: Some(0), gid: Some(44), ..Default::default() });
        assert_eq!(d0.hooks[0].hook_name, "createContainer");
        assert_eq!(d0.hooks[0].args[3], "../card0::/dev/dri/by-path/pci-0000:01:00.0-card");
        assert_eq!(d0.hooks[0].env, ["NVIDIA_CTK_DEBUG=false"]);
        assert_eq!(s.edits.mounts[0].options, ["ro", "nosuid", "nodev", "rbind", "rprivate"]);
        assert_eq!(s.edits.env, ["NVIDIA_VISIBLE_DEVICES=void"]);
    }

    #[test]
    fn parses_json_and_refuses_bad_specs() {
        let j = r#"{"cdiVersion":"0.8.0","kind":"example.com/fake","devices":[{"name":"dev-0","containerEdits":{"env":["A=1"],
            "deviceNodes":[{"path":"/dev/fake0","hostPath":"/dev/zero","permissions":"rw","fileMode":438}],"additionalGids":[44]}}]}"#;
        let s = spec(j, "/etc/cdi/fake.json");
        assert_eq!(s.devices["dev-0"].device_nodes[0].file_mode, Some(0o666));
        assert_eq!(s.devices["dev-0"].additional_gids, [44]);
        let bad = |t: &str| parse(t, Path::new("x.yaml")).unwrap_err();
        assert!(bad(&j.replace("0.8.0", "0.9.0")).contains("newer"));
        assert!(bad(&j.replace("example.com/fake", "fake")).contains("kind"));
        assert!(bad(&j.replace("\"dev-0\"", "\"-x\"")).contains("invalid name"));
        assert!(bad(&j.replace("\"rw\"", "\"rx\"")).contains("permissions"));
        assert!(bad(r#"{"cdiVersion":"0.6.0","kind":"a.com/b","devices":[]}"#).contains("no devices"));
        let hooks = "cdiVersion: 0.5.0\nkind: a.com/b\ndevices:\n- name: x\n  containerEdits:\n    hooks:\n    - hookName: later\n      path: /bin/true\n";
        assert!(bad(hooks).contains("hookName"));
        // An octal file mode in YAML.
        let y = "cdiVersion: 0.6.0\nkind: a.com/b\ndevices:\n- name: x\n  containerEdits:\n    deviceNodes:\n    - path: /dev/x\n      fileMode: \"0640\"\n";
        assert_eq!(spec(y, "y.yaml").devices["x"].device_nodes[0].file_mode, Some(0o640));
    }

    #[test]
    fn names() {
        assert_eq!(parse_name("nvidia.com/gpu=0"), Some(("nvidia.com/gpu", "0")));
        assert_eq!(parse_name("nvidia.com/gpu=GPU-1b2c::3"), Some(("nvidia.com/gpu", "GPU-1b2c::3")));
        assert_eq!(parse_name("nvidia.com/gpu"), None);
        assert_eq!(parse_name("gpu=0"), None);
        assert_eq!(parse_name("nvidia.com/gpu="), None);
        assert_eq!(parse_handlers("nvidia=cdi:nvidia.com/gpu").unwrap(), [("nvidia".to_string(), "nvidia.com/gpu".to_string())]);
        assert!(parse_handlers("nvidia=nvidia.com/gpu").is_err());
        assert!(parse_handlers("crun=cdi:nvidia.com/gpu").is_err());
        assert!(parse_handlers("nvidia=cdi:gpu").is_err());
    }

    #[test]
    fn nvidia_visible_devices() {
        let env = |l: &[(&str, &str)]| l.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<Vec<_>>();
        let k = "nvidia.com/gpu";
        assert_eq!(visible_devices(&env(&[("NVIDIA_VISIBLE_DEVICES", "all")]), k), ["nvidia.com/gpu=all"]);
        for none in ["none", "void", "", " "] {
            assert!(visible_devices(&env(&[("NVIDIA_VISIBLE_DEVICES", none)]), k).is_empty(), "{none:?}");
        }
        assert_eq!(visible_devices(&env(&[("NVIDIA_VISIBLE_DEVICES", "0, GPU-abc,nvidia.com/gpu=1")]), k),
            ["nvidia.com/gpu=0", "nvidia.com/gpu=GPU-abc", "nvidia.com/gpu=1"]);
        // The last of a name wins: the device plugin's value over the image's.
        assert_eq!(visible_devices(&env(&[("NVIDIA_VISIBLE_DEVICES", "all"), ("NVIDIA_VISIBLE_DEVICES", "GPU-x")]), k), ["nvidia.com/gpu=GPU-x"]);
        assert!(visible_devices(&env(&[]), k).is_empty());
        assert_eq!(visible_devices(&env(&[("CUDA_VERSION", "12.4")]), k), ["nvidia.com/gpu=all"]);
        assert!(visible_devices(&env(&[("CUDA_VERSION", "12.4"), ("NVIDIA_REQUIRE_CUDA", "cuda>=12")]), k).is_empty());
    }

    #[test]
    fn resolves_and_applies() {
        let dir = std::env::temp_dir().join(format!("kib-cdi-{}", std::process::id()));
        let (etc, run) = (dir.join("etc"), dir.join("run"));
        std::fs::create_dir_all(&etc).unwrap();
        std::fs::create_dir_all(&run).unwrap();
        std::fs::write(etc.join("nvidia.yaml"), NVIDIA.replace("NVIDIA_VISIBLE_DEVICES=void", "FROM=etc")).unwrap();
        std::fs::write(run.join("nvidia.yaml"), NVIDIA).unwrap();
        std::fs::write(run.join("broken.json"), "{").unwrap();
        let fake = r#"{"cdiVersion":"0.6.0","kind":"example.com/fake","devices":[{"name":"dev-0","containerEdits":{"env":["FAKE=0"],
            "deviceNodes":[{"path":"/dev/fake0","hostPath":"/dev/null","permissions":"rw"}]}}]}"#;
        std::fs::write(run.join("fake.json"), fake).unwrap();
        let reg = Registry::load(&[etc.clone(), run.clone()]);
        assert_eq!(reg.specs.len(), 3);
        let names: Vec<String> = ["nvidia.com/gpu=0", "nvidia.com/gpu=all", "example.com/fake=dev-0", "nvidia.com/gpu=0"].iter().map(|s| s.to_string()).collect();
        let e = reg.resolve(&names).unwrap();
        // /var/run/cdi wins over /etc/cdi; the spec's edits once, first.
        assert_eq!(e.env, ["NVIDIA_VISIBLE_DEVICES=void", "FAKE=0"]);
        let paths: Vec<&str> = e.device_nodes.iter().map(|d| d.path.as_str()).collect();
        assert_eq!(paths, ["/dev/nvidiactl", "/dev/nvidia0", "/dev/dri/card0", "/dev/nvidia0", "/dev/fake0"]);
        assert_eq!(e.hooks.len(), 2);
        assert!(reg.resolve(&["nvidia.com/gpu=7".to_string()]).unwrap_err().contains("unresolvable"));

        let mut b = json!({"process": {"env": ["PATH=/bin", "NVIDIA_VISIBLE_DEVICES=all"], "user": {"uid": 0, "gid": 0}},
            "mounts": [{"destination": "/proc", "type": "proc", "source": "proc"}],
            "linux": {"resources": {"devices": [{"allow": false, "access": "rwm"}]}}});
        let mut e = e;
        e.additional_gids.push(44);
        e.annotations.insert("cdi.k8s.io/x".into(), "y".into());
        apply(&e, &mut b).unwrap();
        assert_eq!(b["process"]["env"], json!(["PATH=/bin", "NVIDIA_VISIBLE_DEVICES=void", "FAKE=0"]));
        let devs = b["linux"]["devices"].as_array().unwrap();
        assert_eq!(devs.len(), 4, "{devs:?}");
        let null = devs.iter().find(|d| d["path"] == "/dev/fake0").unwrap();
        assert_eq!((null["type"].as_str(), null["major"].as_i64(), null["minor"].as_i64()), (Some("c"), Some(1), Some(3)));
        // A node named twice (by "0" and "all"): once, as the last named it.
        let nv: Vec<&Value> = devs.iter().filter(|d| d["path"] == "/dev/nvidia0").collect();
        assert_eq!((nv.len(), nv[0]["major"].as_i64(), nv[0]["gid"].is_null()), (1, Some(195), true));
        let rules = b["linux"]["resources"]["devices"].as_array().unwrap();
        assert!(rules.contains(&json!({"allow": true, "type": "c", "major": 1, "minor": 3, "access": "rw"})));
        assert!(rules.contains(&json!({"allow": true, "type": "c", "major": 195, "minor": 255, "access": "rwm"})));
        assert_eq!(b["hooks"]["createContainer"].as_array().unwrap().len(), 2);
        assert_eq!(b["hooks"]["createContainer"][0]["args"][1], "update-ldcache");
        assert_eq!(b["mounts"][1]["destination"], "/usr/lib/x86_64-linux-gnu/libcuda.so.620.70");
        assert_eq!(b["process"]["user"]["additionalGids"], json!([44]));
        assert_eq!(b["annotations"]["cdi.k8s.io/x"], "y");
        // A node that is not on the host and has no numbers: an error, not a guess.
        let missing = Edits { device_nodes: vec![DeviceNode { path: "/dev/nope".into(), ..Default::default() }], ..Default::default() };
        assert!(apply(&missing, &mut b).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
