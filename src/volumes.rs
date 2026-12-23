//! A claim's PersistentVolume on the node, as kubelet mounts it: hostPath and local volumes
//! (local-path's), NFS, and CSI (Longhorn's): the driver registered through its socket in
//! /var/lib/kubelet/plugins_registry, the volume attached by the cluster (VolumeAttachment),
//! staged and published by the driver at kubelet's own paths, and given back the same way.
//! What is mounted is told by kubelet's own records (vol_data.json), so that kib takes over
//! what kubelet left, and kubelet what kib left.
use crate::client::Api;
use crate::csi;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

/// kubelet's directory, where CSI drivers find what they mount.
pub const KUBELET: &str = "/var/lib/kubelet";

/// The CSI drivers registered with this node: name, socket.
static DRIVERS: Mutex<BTreeMap<String, PathBuf>> = Mutex::new(BTreeMap::new());
/// The volumes mounted here (`kubernetes.io/csi/<driver>^<handle>`), as Node.status.volumesInUse
/// says them: the cluster detaches none of them.
static IN_USE: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
/// The node's name, once the watch of the plugins started.
static NODE: std::sync::OnceLock<(Api, String)> = std::sync::OnceLock::new();

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn s(v: &Value) -> &str {
    v.as_str().unwrap_or("")
}

/// What Node.status.volumesInUse holds now.
pub fn in_use() -> Vec<String> {
    lock(&IN_USE).iter().cloned().collect()
}

/// volumesInUse to the Node now: a volume is there before it is mounted, and leaves after it is unmounted.
fn report_in_use() -> Result<(), String> {
    let Some((api, node)) = NODE.get() else { return Ok(()) };
    debug!("node {node}: volumesInUse now {:?}", in_use());
    api.conn().merge_patch_quiet(&format!("/api/v1/nodes/{node}/status"), &json!({"status": {"volumesInUse": in_use()}})).map_err(|e| format!("volumesInUse: {e}"))
}

/// Where a pod's volume is on the node.
#[derive(Debug, PartialEq)]
pub enum Source {
    /// kib's own local storage (its provisioner's volumes, or kib's API server's).
    Kib,
    /// A directory of the node: the PersistentVolume's path, or where it was mounted.
    Path(PathBuf),
}

/// A read of the API: none when it has no such object, an error when that is not known.
pub type Get<'a> = dyn Fn(&str) -> Result<Option<Value>, String> + 'a;

/// The PersistentVolume of the claim of pod volume `v`, ready: mounted when it is to be.
/// `get` reads the API. An error keeps the pod waiting, as kubelet does: an unbound claim,
/// a volume not attached yet, a driver not registered yet.
pub fn claim(get: &Get, pod: &Value, v: &Value) -> Result<Source, String> {
    let ns = s(&pod["metadata"]["namespace"]);
    let name = s(&v["persistentVolumeClaim"]["claimName"]);
    let pvc = get(&format!("/api/v1/namespaces/{ns}/persistentvolumeclaims/{}", crate::client::q(name)))?
        .ok_or_else(|| format!("persistentvolumeclaim \"{name}\" not found"))?;
    let pv_name = s(&pvc["spec"]["volumeName"]);
    // Not bound: kib's own local storage when its class is kib's (kib's API server binds those
    // at once); any other waits to be bound, as kubelet waits, never an empty directory in place
    // of the volume (a pod given its node by nodeName reaches a node before its claim is bound).
    if pv_name.is_empty() || pvc["status"]["phase"] != "Bound" {
        if let Some(class) = class_of(get, &pvc).filter(|c| c["provisioner"] == "kib.io/local") {
            debug!("claim {ns}/{name}: not bound yet, kib's local storage");
            // Where its volume will say it is.
            return match class["parameters"][crate::ctl::CLAIMS_PARAM].as_str() {
                Some(dir) => local_claim(&format!("{dir}/{ns}/{name}")),
                None => Ok(Source::Kib),
            };
        }
        debug!("claim {ns}/{name}: waits to be bound");
        return Err(format!("persistentvolumeclaim \"{name}\" is not bound"));
    }
    let pv = get(&format!("/api/v1/persistentvolumes/{}", crate::client::q(pv_name)))?.ok_or_else(|| format!("persistentvolume \"{pv_name}\" not found"))?;
    let spec = &pv["spec"];
    if pv["metadata"]["annotations"]["pv.kubernetes.io/provisioned-by"] == "kib.io/local" {
        return local_claim(s(&spec["local"]["path"]));
    }
    let read_only = v["persistentVolumeClaim"]["readOnly"] == true;
    if spec["hostPath"].is_object() {
        let path = PathBuf::from(s(&spec["hostPath"]["path"]));
        let there = fs::metadata(&path);
        match s(&spec["hostPath"]["type"]) {
            // No type: made when it is not there, as the runtimes under kubelet make it.
            "DirectoryOrCreate" | "" if there.is_err() => {
                debug!("claim {ns}/{name}: hostPath {} made", path.display());
                fs::create_dir_all(&path).map_err(|e| format!("{}: {e}", path.display()))?
            }
            "FileOrCreate" if there.is_err() => drop(fs::OpenOptions::new().create(true).append(true).open(&path).map_err(|e| format!("{}: {e}", path.display()))?),
            "Directory" if !there.as_ref().is_ok_and(|m| m.is_dir()) => return Err(format!("hostPath type check failed: {} is not a directory", path.display())),
            "File" if !there.as_ref().is_ok_and(|m| m.is_file()) => return Err(format!("hostPath type check failed: {} is not a file", path.display())),
            "Socket" | "CharDevice" | "BlockDevice" if there.is_err() => return Err(format!("hostPath type check failed: {} does not exist", path.display())),
            _ => {}
        }
        return Ok(Source::Path(path));
    }
    if spec["local"].is_object() {
        let path = PathBuf::from(s(&spec["local"]["path"]));
        if !path.exists() {
            return Err(format!("local volume {pv_name}: {} does not exist", path.display()));
        }
        return Ok(Source::Path(path));
    }
    let uid = s(&pod["metadata"]["uid"]);
    if spec["nfs"].is_object() {
        return nfs(uid, pv_name, spec, read_only).map(Source::Path);
    }
    if spec["csi"].is_object() {
        return csi_volume(get, pod, pv_name, spec, read_only).map(Source::Path);
    }
    let kind = spec.as_object().into_iter().flatten().map(|(k, _)| k.as_str())
        .find(|k| !matches!(*k, "accessModes" | "capacity" | "claimRef" | "persistentVolumeReclaimPolicy" | "storageClassName" | "volumeMode" | "nodeAffinity" | "mountOptions" | "volumeAttributesClassName"))
        .unwrap_or("unknown");
    crate::telemetry::unsupported_volume(kind);
    Err(format!("persistentvolume \"{pv_name}\": {kind} volumes are not supported by kib"))
}

/// kib's own storage, by the path its volume says. With the server's `--claims-dir` that is
/// where it is: made here in a directory the node has, never beside a disk that is not mounted.
/// Without it every volume says /var/lib/kib/claims, whatever the `--dir` of its node: it is in
/// the node's own directory, wherever that is.
fn local_claim(path: &str) -> Result<Source, String> {
    let p = Path::new(path);
    let plain = p.is_absolute() && !path.split('/').any(|c| c == "..");
    let (Some(ns), Some(base)) = (p.parent(), p.ancestors().nth(2)) else { return Ok(Source::Kib) };
    if !plain || p.starts_with("/var/lib/kib/claims") {
        return Ok(Source::Kib);
    }
    if !base.is_dir() {
        return Err(format!("{} does not exist on this node: the server's --claims-dir puts this volume there", base.display()));
    }
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    let made = |d: &Path, mode: u32| match fs::DirBuilder::new().mode(mode).create(d) {
        // The mode whatever the umask; that of one already there is its pods' business.
        Ok(()) => fs::set_permissions(d, fs::Permissions::from_mode(mode)),
        Err(_) if d.is_dir() => Ok(()),
        Err(e) => Err(e),
    };
    made(ns, 0o700).and_then(|()| made(p, 0o777)).map_err(|e| format!("{path}: {e}"))?;
    Ok(Source::Path(p.to_path_buf()))
}

/// A pod's volume as the claim it stands for: an ephemeral one is the claim made for it,
/// `<pod>-<volume>`; any other is as it is.
pub fn as_claim<'a>(pod: &Value, v: &'a Value) -> std::borrow::Cow<'a, Value> {
    if !v["ephemeral"].is_object() {
        return std::borrow::Cow::Borrowed(v);
    }
    let claim = format!("{}-{}", s(&pod["metadata"]["name"]), s(&v["name"]));
    std::borrow::Cow::Owned(json!({"name": v["name"], "persistentVolumeClaim": {"claimName": claim}}))
}

/// The claim of an ephemeral volume is this pod's own, not one that has its name by chance.
pub fn own_claim(get: &Get, pod: &Value, claim: &Value) -> Result<(), String> {
    let (ns, name) = (s(&pod["metadata"]["namespace"]), s(&claim["persistentVolumeClaim"]["claimName"]));
    let pvc = get(&format!("/api/v1/namespaces/{ns}/persistentvolumeclaims/{}", crate::client::q(name)))?
        .ok_or_else(|| format!("persistentvolumeclaim \"{name}\" not found"))?;
    let own = pvc["metadata"]["ownerReferences"].as_array().into_iter().flatten().any(|o| o["uid"] == pod["metadata"]["uid"] && o["controller"] == true);
    if own { Ok(()) } else { Err(format!("PVC {ns}/{name} was not created for pod {ns}/{} (pod is not owner)", s(&pod["metadata"]["name"]))) }
}

/// The type of a volume written in the pod itself that is neither a claim nor one of those
/// kib's node writes: NFS is mounted, any other is refused. None for a volume with no type (an
/// empty directory, as the API has it).
pub fn inline_kind(v: &Value) -> Option<&str> {
    v.as_object()?.iter().find(|(k, t)| *k != "name" && !t.is_null()).map(|(k, _)| k.as_str())
}

/// A volume written in the pod itself, mounted: never an empty directory in its place, where
/// what the pod writes would be lost without a word.
pub fn inline(pod: &Value, v: &Value) -> Result<PathBuf, String> {
    let name = s(&v["name"]);
    if v["nfs"].is_object() {
        return nfs(s(&pod["metadata"]["uid"]), name, v, false);
    }
    let kind = inline_kind(v).unwrap_or("unknown");
    crate::telemetry::unsupported_volume(kind);
    Err(format!("volume \"{name}\": {kind} volumes are not supported by kib"))
}

/// A claim's StorageClass: the one it names, else the default one; none for
/// a claim asking for no class (""), or where the node may not read the classes (a kubelet's
/// account may not): the claim then waits to be bound, as any other's.
fn class_of(get: &Get, pvc: &Value) -> Option<Value> {
    match &pvc["spec"]["storageClassName"] {
        Value::String(c) if c.is_empty() => None,
        Value::String(c) => get(&format!("/apis/storage.k8s.io/v1/storageclasses/{}", crate::client::q(c))).ok()?,
        _ => get("/apis/storage.k8s.io/v1/storageclasses").ok()??["items"].as_array()?.iter()
            .find(|c| c["metadata"]["annotations"]["storageclass.kubernetes.io/is-default-class"] == "true").cloned(),
    }
}

/// Whether `p` is a mount point (of this mount namespace).
fn mounted(p: &Path) -> bool {
    let want = p.to_string_lossy();
    fs::read_to_string("/proc/self/mountinfo").unwrap_or_default().lines().any(|l| {
        l.split(' ').nth(4).is_some_and(|m| m.replace("\\040", " ") == want)
    })
}

fn run(cmd: &mut std::process::Command) -> Result<(), String> {
    let out = cmd.output().map_err(|e| format!("{:?}: {e}", cmd.get_program()))?;
    if !out.status.success() {
        return Err(String::from_utf8_lossy(&out.stderr).trim().to_string());
    }
    Ok(())
}

/// An NFS volume, mounted by the node's mount(8) (its nfs-common) at kubelet's path for it.
fn nfs(uid: &str, pv: &str, spec: &Value, read_only: bool) -> Result<PathBuf, String> {
    let target = PathBuf::from(format!("{KUBELET}/pods/{uid}/volumes/kubernetes.io~nfs/{pv}"));
    if mounted(&target) {
        trace!("nfs volume {pv}: already mounted at {}", target.display());
        return Ok(target);
    }
    fs::create_dir_all(&target).map_err(|e| format!("{}: {e}", target.display()))?;
    let mut opts: Vec<String> = spec["mountOptions"].as_array().into_iter().flatten().filter_map(|o| o.as_str().map(String::from)).collect();
    if read_only || spec["nfs"]["readOnly"] == true {
        opts.push("ro".into());
    }
    let mut cmd = std::process::Command::new("mount");
    cmd.args(["-t", "nfs"]);
    if !opts.is_empty() {
        cmd.arg("-o").arg(opts.join(","));
    }
    let source = format!("{}:{}", s(&spec["nfs"]["server"]), s(&spec["nfs"]["path"]));
    cmd.arg(&source).arg(&target);
    debug!("nfs volume {pv}: mount -t nfs -o {} {source} {}", opts.join(","), target.display());
    run(&mut cmd).map_err(|e| format!("nfs volume {pv}: mount failed: {e}"))?;
    info!("nfs volume {pv}: {source} mounted at {}", target.display());
    Ok(target)
}

/// The VolumeAttachment's name for a volume on a node, as the attach/detach controller makes it.
pub fn attachment_name(handle: &str, driver: &str, node: &str) -> String {
    use sha2::{Digest, Sha256};
    let h = Sha256::digest(format!("{handle}{driver}{node}").as_bytes());
    format!("csi-{}", h.iter().map(|b| format!("{b:02x}")).collect::<String>())
}

/// A Secret's data, for a driver (nodeStageSecretRef, nodePublishSecretRef).
fn secret(get: &Get, r: &Value) -> Result<BTreeMap<String, String>, String> {
    if !r.is_object() {
        return Ok(BTreeMap::new());
    }
    let (ns, name) = (s(&r["namespace"]), s(&r["name"]));
    let o = get(&format!("/api/v1/namespaces/{ns}/secrets/{}", crate::client::q(name)))?.ok_or_else(|| format!("secret {ns}/{name} not found"))?;
    Ok(o["data"].as_object().into_iter().flatten()
        .map(|(k, v)| (k.clone(), String::from_utf8_lossy(&crate::util::unb64(s(v)).unwrap_or_default()).into_owned())).collect())
}

fn strings(v: &Value) -> BTreeMap<String, String> {
    v.as_object().into_iter().flatten().map(|(k, v)| (k.clone(), s(v).to_string())).collect()
}

/// kubelet's record of a published CSI volume, beside its mount: what to give back, even by another kubelet.
fn record_path(uid: &str, pv: &str) -> PathBuf {
    PathBuf::from(format!("{KUBELET}/pods/{uid}/volumes/kubernetes.io~csi/{pv}/vol_data.json"))
}

/// A CSI volume of the pod: attached (when its driver wants it), staged, published at kubelet's
/// target path, its group the pod's fsGroup when kubelet would set it.
fn csi_volume(get: &Get, pod: &Value, pv: &str, spec: &Value, read_only: bool) -> Result<PathBuf, String> {
    let c = &spec["csi"];
    let (driver, handle) = (s(&c["driver"]), s(&c["volumeHandle"]));
    let uid = s(&pod["metadata"]["uid"]);
    let node = s(&pod["spec"]["nodeName"]);
    let target = csi::target_path(uid, pv);
    if spec["volumeMode"] == "Block" {
        crate::telemetry::unsupported("block_volume");
        return Err(format!("persistentvolume \"{pv}\": block volumes are not supported by kib yet"));
    }
    let Some(sock) = lock(&DRIVERS).get(driver).cloned() else {
        debug!("csi {driver}: volume {handle} of pod {uid} waits for its driver to register");
        return Err(format!("driver name {driver} not found in the list of registered CSI drivers"));
    };
    let unique = format!("kubernetes.io/csi/{driver}^{handle}");
    if mounted(&target) && record_path(uid, pv).exists() {
        trace!("csi {driver}: volume {handle} already published at {}", target.display());
        lock(&IN_USE).insert(unique);
        return Ok(target);
    }
    let driver_obj = get(&format!("/apis/storage.k8s.io/v1/csidrivers/{driver}"))?.unwrap_or(Value::Null);
    let attach = driver_obj["spec"]["attachRequired"] != false;
    let attachment = attachment_name(handle, driver, node);
    let publish_context = if attach {
        let Some(va) = get(&format!("/apis/storage.k8s.io/v1/volumeattachments/{attachment}"))? else {
            debug!("csi {driver}: volume {handle} waits for VolumeAttachment {attachment}");
            return Err(format!("volume {handle} has no VolumeAttachment for node {node} yet"));
        };
        if va["status"]["attached"] != true {
            let why = s(&va["status"]["attachError"]["message"]);
            debug!("csi {driver}: volume {handle} waits to be attached to {node} ({attachment}){}{why}", if why.is_empty() { "" } else { ": " });
            return Err(format!("volume {handle} is not attached to node {node} yet{}", if why.is_empty() { String::new() } else { format!(": {why}") }));
        }
        info!("csi {driver}: volume {handle} attached to {node} ({attachment})");
        strings(&va["status"]["attachmentMetadata"])
    } else {
        debug!("csi {driver}: volume {handle} needs no attachment");
        BTreeMap::new()
    };
    // In use before it is mounted, as kubelet reports it: no detach from under the mount.
    if lock(&IN_USE).insert(unique.clone()) {
        if let Err(e) = report_in_use() {
            debug!("csi {driver}: volume {handle} waits: {e}");
            lock(&IN_USE).remove(&unique);
            return Err(e);
        }
    }
    let caps = csi::node_get_capabilities(&sock).map_err(|e| format!("{driver}: {e}"))?;
    let mode = spec["accessModes"][0].as_str().unwrap_or("ReadWriteOnce");
    let gid = pod["spec"]["securityContext"]["fsGroup"].as_u64();
    let mount_group = caps.contains(&csi::NodeCap::VolumeMountGroup) && gid.is_some();
    let capability = capability(pod, spec, &caps);
    let mut context = strings(&c["volumeAttributes"]);
    let staging = csi::staging_path(driver, handle);
    let staged = caps.contains(&csi::NodeCap::StageUnstageVolume);
    debug!("csi {driver}: volume {handle} {:?}, fsType {:?}, capabilities {caps:?}", capability.access_mode, s(&c["fsType"]));
    if staged {
        fs::create_dir_all(&staging).map_err(|e| format!("{}: {e}", staging.display()))?;
        let r = csi::StageRequest { volume_id: handle.into(), publish_context: publish_context.clone(), staging_target_path: staging.to_string_lossy().into_owned(),
            volume_capability: capability.clone(), secrets: secret(get, &c["nodeStageSecretRef"])?, volume_context: context.clone() };
        csi::node_stage_volume(&sock, &r).map_err(|e| {
            crate::telemetry::error("CSIFailure");
            format!("MountVolume.MountDevice failed for volume \"{pv}\": {e}")
        })?;
        info!("csi {driver}: volume {handle} staged at {}", staging.display());
    }
    if driver_obj["spec"]["podInfoOnMount"] == true {
        for (k, v) in [("pod.name", &pod["metadata"]["name"]), ("pod.namespace", &pod["metadata"]["namespace"]), ("pod.uid", &pod["metadata"]["uid"]),
            ("serviceAccount.name", &pod["spec"]["serviceAccountName"])] {
            context.insert(format!("csi.storage.k8s.io/{k}"), s(v).to_string());
        }
        context.insert("csi.storage.k8s.io/ephemeral".into(), "false".into());
    }
    let parent = target.parent().map(Path::to_path_buf).unwrap_or_default();
    fs::create_dir_all(&parent).map_err(|e| format!("{}: {e}", parent.display()))?;
    let rec = json!({"driverName": driver, "volumeHandle": handle, "specVolID": pv, "volumeLifecycleMode": "Persistent", "nodeName": node,
        "attachmentID": if attach { attachment } else { String::new() }});
    fs::write(record_path(uid, pv), rec.to_string()).map_err(|e| format!("vol_data.json: {e}"))?;
    let read_only = read_only || c["readOnly"] == true;
    let r = csi::PublishRequest { volume_id: handle.into(), publish_context, staging_target_path: if staged { staging.to_string_lossy().into_owned() } else { String::new() },
        target_path: target.to_string_lossy().into_owned(), volume_capability: capability, readonly: read_only, secrets: secret(get, &c["nodePublishSecretRef"])?, volume_context: context };
    csi::node_publish_volume(&sock, &r).map_err(|e| {
        crate::telemetry::error("CSIFailure");
        format!("MountVolume.SetUp failed for volume \"{pv}\": {e}")
    })?;
    info!("csi {driver}: volume {handle} published at {}{}", target.display(), if read_only { " (read-only)" } else { "" });
    // The pod's fsGroup on the files, as kubelet sets it for the drivers whose policy wants it.
    let policy = driver_obj["spec"]["fsGroupPolicy"].as_str().unwrap_or("ReadWriteOnceWithFSType");
    let fits = policy == "File" || (policy == "ReadWriteOnceWithFSType" && !s(&c["fsType"]).is_empty() && mode == "ReadWriteOnce");
    if let (Some(g), true, false, false) = (gid, fits, read_only, mount_group) {
        let only_root = pod["spec"]["securityContext"]["fsGroupChangePolicy"] == "OnRootMismatch";
        debug!("csi {driver}: volume {handle} given group {g}{}", if only_root { " (OnRootMismatch)" } else { "" });
        set_group(&target, g as u32, only_root);
    }
    Ok(target)
}

/// How a pod uses a CSI volume, as its driver is told.
fn capability(pod: &Value, spec: &Value, caps: &BTreeSet<csi::NodeCap>) -> csi::VolumeCapability {
    let group = pod["spec"]["securityContext"]["fsGroup"].as_u64().filter(|_| caps.contains(&csi::NodeCap::VolumeMountGroup));
    csi::VolumeCapability {
        access_type: csi::AccessType::Mount {
            fs_type: s(&spec["csi"]["fsType"]).to_string(),
            mount_flags: spec["mountOptions"].as_array().into_iter().flatten().filter_map(|o| o.as_str().map(String::from)).collect(),
            volume_mount_group: group.map(|g| g.to_string()).unwrap_or_default(),
        },
        access_mode: csi::AccessMode::from_k8s(spec["accessModes"][0].as_str().unwrap_or("ReadWriteOnce"), caps.contains(&csi::NodeCap::SingleNodeMultiWriter)),
    }
}

/// The conditions of a claim that is being resized; the last one before the node's part is
/// FileSystemResizePending, the external resizer's word that its filesystem is to be grown.
const RESIZING: [&str; 4] = ["Resizing", "FileSystemResizePending", "ControllerResizeError", "NodeResizeError"];

/// Whether a claim waits for its node to grow its filesystem, its volume grown already.
fn grows_here(pvc: &Value) -> bool {
    pvc["status"]["conditions"].as_array().into_iter().flatten().any(|c| c["type"] == "FileSystemResizePending" && c["status"] == "True")
        || matches!(s(&pvc["status"]["allocatedResourceStatuses"]["storage"]), "NodeResizePending" | "NodeResizeInProgress")
}

/// What a claim's status becomes once its filesystem has the volume's size, as kubelet marks it.
fn grown(pvc: &Value, size: &Value) -> Value {
    let left: Vec<&Value> = pvc["status"]["conditions"].as_array().into_iter().flatten().filter(|c| !RESIZING.contains(&s(&c["type"]))).collect();
    json!({"metadata": {"resourceVersion": pvc["metadata"]["resourceVersion"]},
        "status": {"capacity": {"storage": size}, "conditions": left, "allocatedResourceStatuses": {"storage": null}}})
}

/// The node's part of a claim made larger, for pod volume `v`, mounted here: once the volume
/// has its new size, its filesystem is grown by the driver, in use as it is, and the claim says
/// so. What was done, when something was. `patch` writes the claim's status.
pub fn grow(get: &Get, patch: &dyn Fn(&str, &Value) -> Result<(), String>, pod: &Value, v: &Value) -> Result<Option<String>, String> {
    let (ns, name) = (s(&pod["metadata"]["namespace"]), s(&v["persistentVolumeClaim"]["claimName"]));
    let path = format!("/api/v1/namespaces/{ns}/persistentvolumeclaims/{}", crate::client::q(name));
    let Some(pvc) = get(&path)?.filter(grows_here) else { return Ok(None) };
    let pv_name = s(&pvc["spec"]["volumeName"]);
    let Some(pv) = get(&format!("/api/v1/persistentvolumes/{}", crate::client::q(pv_name)))? else { return Ok(None) };
    let (spec, size) = (&pv["spec"], &pv["spec"]["capacity"]["storage"]);
    let (driver, handle) = (s(&spec["csi"]["driver"]), s(&spec["csi"]["volumeHandle"]));
    let uid = s(&pod["metadata"]["uid"]);
    // Mounted read-only here, it is another pod's to grow, as for kubelet.
    if !spec["csi"].is_object() || v["persistentVolumeClaim"]["readOnly"] == true || spec["csi"]["readOnly"] == true || !record_path(uid, pv_name).exists() {
        return Ok(None);
    }
    let bytes = |v: &Value| crate::obj::quantity(v).unwrap_or(0.0) as i64;
    if bytes(size) > bytes(&pvc["status"]["capacity"]["storage"]) {
        let sock = lock(&DRIVERS).get(driver).cloned().ok_or_else(|| format!("driver name {driver} not found in the list of registered CSI drivers"))?;
        let caps = csi::node_get_capabilities(&sock).map_err(|e| format!("{driver}: {e}"))?;
        if !caps.contains(&csi::NodeCap::ExpandVolume) {
            debug!("csi {driver}: volume {handle} is to be grown here, which its driver does not do");
            return Ok(None);
        }
        let staging = if caps.contains(&csi::NodeCap::StageUnstageVolume) { csi::staging_path(driver, handle).to_string_lossy().into_owned() } else { String::new() };
        let r = csi::ExpandRequest { volume_id: handle.into(), volume_path: csi::target_path(uid, pv_name).to_string_lossy().into_owned(), required_bytes: bytes(size), limit_bytes: 0,
            staging_target_path: staging, volume_capability: Some(capability(pod, spec, &caps)), secrets: secret(get, &spec["csi"]["nodeExpandSecretRef"])? };
        csi::node_expand_volume(&sock, &r).map_err(|e| {
            crate::telemetry::error("CSIFailure");
            format!("MountVolume.NodeExpandVolume failed for volume \"{pv_name}\": {e}")
        })?;
        info!("csi {driver}: volume {handle} grown to {}", s(size));
    }
    patch(&format!("{path}/status"), &grown(&pvc, size)).map_err(|e| format!("claim {ns}/{name}: grown to {}, not marked so: {e}", s(size)))?;
    Ok(Some(format!("MountVolume.NodeExpandVolume succeeded for volume \"{pv_name}\"")))
}

/// A volume's files given group `gid`, read and write by the group, directories setgid
/// (kubelet's SetVolumeOwnership); `only_root`: nothing when the root has it already.
pub fn set_group(root: &Path, gid: u32, only_root: bool) {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    if only_root && fs::metadata(root).is_ok_and(|m| m.gid() == gid && m.mode() & 0o2000 != 0) {
        return;
    }
    let mut stack = vec![root.to_path_buf()];
    while let Some(p) = stack.pop() {
        let Ok(m) = fs::symlink_metadata(&p) else { continue };
        if m.file_type().is_symlink() {
            continue;
        }
        let c = std::ffi::CString::new(p.as_os_str().as_encoded_bytes()).unwrap_or_default();
        unsafe { libc::lchown(c.as_ptr(), u32::MAX, gid) };
        let mut mode = m.mode() & 0o7777 | 0o660;
        if m.is_dir() {
            mode |= 0o2070;
            stack.extend(fs::read_dir(&p).into_iter().flatten().flatten().map(|e| e.path()));
        }
        let _ = fs::set_permissions(&p, fs::Permissions::from_mode(mode));
    }
}

/// The pods whose volumes are being given back now: one release at a time for each, as a
/// teardown that ran out of time leaves its release going while the retries come by.
static RELEASING: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

/// How long an unmount that is busy or does not answer (an NFS server gone) is tried before
/// the mount is detached lazily (MNT_DETACH): gone from the node's tree at once, freed by the
/// kernel when its last user goes. kubelet retries forever, and the pod stays Terminating.
const UNMOUNT_WAIT: Duration = Duration::from_secs(10);

/// An unmount, tried until `limit`; past it, or when it does not answer, the mount detached
/// lazily: `Ok(None)` unmounted, `Ok(Some(why))` detached (why it was not unmounted).
pub fn unmount_or_detach(p: &Path, limit: Duration) -> Result<Option<String>, String> {
    let deadline = std::time::Instant::now() + limit;
    let why = loop {
        let path = p.to_path_buf();
        let left = deadline.saturating_duration_since(std::time::Instant::now()).max(Duration::from_millis(100));
        // On its own thread: an unmount of a server that is gone blocks in the kernel.
        let r = crate::util::bounded(left, move || {
            let c = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).unwrap_or_default();
            if unsafe { libc::umount2(c.as_ptr(), libc::UMOUNT_NOFOLLOW) } == 0 { Ok(()) } else { Err(std::io::Error::last_os_error()) }
        });
        match r {
            Some(Ok(())) => return Ok(None),
            // Not mounted (any more): nothing to undo.
            Some(Err(e)) if e.raw_os_error() == Some(libc::EINVAL) && !mounted(p) => return Ok(None),
            Some(Err(e)) if std::time::Instant::now() < deadline => {
                trace!("umount {}: {e}, tried again", p.display());
                std::thread::sleep(Duration::from_millis(250));
            }
            Some(Err(e)) => break e.to_string(),
            None => break format!("no answer within {}s", limit.as_secs()),
        }
    };
    let c = std::ffi::CString::new(p.as_os_str().as_encoded_bytes()).unwrap_or_default();
    if unsafe { libc::umount2(c.as_ptr(), libc::MNT_DETACH | libc::UMOUNT_NOFOLLOW) } != 0 {
        return Err(format!("{}: {why}; lazy unmount: {}", p.display(), std::io::Error::last_os_error()));
    }
    Ok(Some(why))
}

/// Whether pod `uid`'s volumes are being given back now (by a teardown that went on without it).
pub fn releasing(uid: &str) -> bool {
    lock(&RELEASING).contains(uid)
}

/// Gives back what pod `uid` has mounted here: its CSI volumes unpublished (and unstaged when
/// no other pod of the node has them), its NFS volumes unmounted, detached lazily when busy
/// or unanswered (what was, in the list returned). What fails stays, for later.
pub fn release(uid: &str) -> Result<Vec<String>, String> {
    let base = PathBuf::from(format!("{KUBELET}/pods/{uid}/volumes"));
    if !base.exists() {
        return Ok(Vec::new());
    }
    if !lock(&RELEASING).insert(uid.to_string()) {
        return Err("being given back already".into());
    }
    struct Done<'a>(&'a str);
    impl Drop for Done<'_> {
        fn drop(&mut self) {
            lock(&RELEASING).remove(self.0);
        }
    }
    let _done = Done(uid);
    let mut failed = Vec::new();
    let mut detached = Vec::new();
    for e in fs::read_dir(base.join("kubernetes.io~nfs")).into_iter().flatten().flatten() {
        let p = e.path();
        if mounted(&p) {
            debug!("pod {uid}: umount {}", p.display());
            match unmount_or_detach(&p, UNMOUNT_WAIT) {
                Ok(None) => info!("pod {uid}: nfs volume {} released", p.display()),
                Ok(Some(why)) => {
                    warn!("pod {uid}: nfs volume {} not unmounted ({why}): detached lazily", p.display());
                    detached.push(format!("{}: {why}", p.display()));
                }
                Err(e) => {
                    failed.push(e);
                    continue;
                }
            }
        }
        let _ = fs::remove_dir(&p);
    }
    let mut changed = false;
    for e in fs::read_dir(base.join("kubernetes.io~csi")).into_iter().flatten().flatten() {
        let dir = e.path();
        let Ok(rec) = fs::read(dir.join("vol_data.json")).map_err(drop).and_then(|b| serde_json::from_slice::<Value>(&b).map_err(drop)) else {
            // Nothing recorded and nothing mounted: an empty directory left behind.
            if !mounted(&dir.join("mount")) {
                let _ = fs::remove_dir(dir.join("mount"));
                let _ = fs::remove_dir(&dir);
            }
            continue;
        };
        let (driver, handle) = (s(&rec["driverName"]), s(&rec["volumeHandle"]));
        let Some(sock) = lock(&DRIVERS).get(driver).cloned() else {
            failed.push(format!("driver {driver} is not registered: volume {handle} stays mounted"));
            continue;
        };
        let target = dir.join("mount");
        if let Err(e) = csi::node_unpublish_volume(&sock, handle, &target.to_string_lossy()) {
            failed.push(format!("UnmountVolume.TearDown failed for volume {handle}: {e}"));
            continue;
        }
        info!("csi {driver}: volume {handle} unpublished from {}", target.display());
        let _ = fs::remove_dir(&target);
        let _ = fs::remove_file(dir.join("vol_data.json"));
        let _ = fs::remove_dir(&dir);
        // The last pod of the node with it: unstaged, then no longer in use.
        if published_elsewhere(driver, handle) {
            debug!("csi {driver}: volume {handle} stays staged: another pod of the node has it");
        } else {
            let staged = csi::node_get_capabilities(&sock).is_ok_and(|c| c.contains(&csi::NodeCap::StageUnstageVolume));
            if staged {
                let staging = csi::staging_path(driver, handle);
                if let Err(e) = csi::node_unstage_volume(&sock, handle, &staging.to_string_lossy()) {
                    failed.push(format!("UnmountDevice failed for volume {handle}: {e}"));
                    continue;
                }
                info!("csi {driver}: volume {handle} unstaged from {}", staging.display());
                let _ = fs::remove_dir(&staging);
            }
            changed |= lock(&IN_USE).remove(&format!("kubernetes.io/csi/{driver}^{handle}"));
        }
    }
    if changed {
        report_in_use()?;
    }
    for d in ["kubernetes.io~csi", "kubernetes.io~nfs"] {
        let _ = fs::remove_dir(base.join(d));
    }
    let _ = fs::remove_dir(&base);
    let _ = fs::remove_dir(base.parent().unwrap_or(&base));
    if failed.is_empty() { Ok(detached) } else { Err(failed.join("; ")) }
}

/// Whether another pod of the node has the volume published (a record of it).
fn published_elsewhere(driver: &str, handle: &str) -> bool {
    published().iter().any(|(_, d, h)| d == driver && h == handle)
}

/// The CSI volumes the node's pods have published: (pod uid, driver, handle).
fn published() -> Vec<(String, String, String)> {
    let mut out = Vec::new();
    for p in fs::read_dir(format!("{KUBELET}/pods")).into_iter().flatten().flatten() {
        for v in fs::read_dir(p.path().join("volumes/kubernetes.io~csi")).into_iter().flatten().flatten() {
            if let Ok(rec) = fs::read(v.path().join("vol_data.json")).map_err(drop).and_then(|b| serde_json::from_slice::<Value>(&b).map_err(drop)) {
                out.push((p.file_name().to_string_lossy().into_owned(), s(&rec["driverName"]).to_string(), s(&rec["volumeHandle"]).to_string()));
            }
        }
    }
    out
}

/// The pods kubelet's directory holds volumes for.
pub fn pods_with_volumes() -> Vec<String> {
    fs::read_dir(format!("{KUBELET}/pods")).into_iter().flatten().flatten()
        .filter(|p| p.path().join("volumes").exists()).map(|p| p.file_name().to_string_lossy().into_owned()).collect()
}

/// Watches the plugin registry for CSI drivers, as kubelet's plugin manager does: each new
/// socket asked what it is (GetInfo), a CSI driver asked for the node's ID and topology, which
/// go to the CSINode and the Node, then told it is registered; a socket gone, its driver goes.
pub fn watch(api: Api, node: String) {
    let _ = NODE.set((api.clone(), node.clone()));
    // What was mounted before a restart is still in use.
    {
        let mut inuse = lock(&IN_USE);
        for (_, d, h) in published() {
            inuse.insert(format!("kubernetes.io/csi/{d}^{h}"));
        }
    }
    if let Err(e) = fs::create_dir_all(csi::REGISTRY_DIR) {
        warn!("csi: {}: {e}", csi::REGISTRY_DIR);
    }
    let _ = fs::create_dir_all(format!("{KUBELET}/pods"));
    // Mounts a driver makes under /var/lib/kubelet (Bidirectional) reach the node only through
    // shared mounts: the node's root shared, as systemd has it (a node in a container may not).
    if unsafe { libc::mount(std::ptr::null(), c"/".as_ptr(), std::ptr::null(), libc::MS_REC | libc::MS_SHARED, std::ptr::null()) } != 0 {
        warn!("csi: cannot make / a shared mount, drivers' mounts may not reach the node: {}", std::io::Error::last_os_error());
    }
    if let Err(e) = csinode(&api, &node, |_| {}) {
        warn!("csi: CSINode {node}: {e}");
    }
    // Registration socket: (its inode, the driver it registered).
    let mut known: BTreeMap<PathBuf, (u64, Option<String>)> = BTreeMap::new();
    loop {
        use std::os::unix::fs::MetadataExt;
        let now: BTreeMap<PathBuf, u64> = fs::read_dir(csi::REGISTRY_DIR).into_iter().flatten().flatten()
            .filter(|e| e.file_type().is_ok_and(|t| { use std::os::unix::fs::FileTypeExt; t.is_socket() }))
            .filter_map(|e| Some((e.path(), e.metadata().ok()?.ino()))).collect();
        for (path, (_, name)) in known.clone() {
            if now.get(&path) != known.get(&path).map(|k| &k.0) {
                known.remove(&path);
                if let Some(n) = name {
                    lock(&DRIVERS).remove(&n);
                    if let Err(e) = forget(&api, &node, &n) {
                        warn!("csi: driver {n}: cannot remove it from the node: {e}");
                    }
                    info!("csi: driver {n} unregistered");
                }
            }
        }
        for (path, ino) in now {
            if known.contains_key(&path) {
                continue;
            }
            let got = register(&api, &node, &path);
            if let Err(e) = &got {
                warn!("csi: {}: {e}", path.display());
                // Asked again in a while: the plugin may not be serving yet.
                if !matches!(e.as_str(), s if s.starts_with("not a CSI")) {
                    continue;
                }
            }
            known.insert(path, (ino, got.ok()));
        }
        std::thread::sleep(Duration::from_secs(2));
    }
}

/// One registration socket: its driver registered with the node, or why not.
fn register(api: &Api, node: &str, reg: &Path) -> Result<String, String> {
    let info = csi::registration_info(reg).map_err(|e| e.to_string())?;
    if info.kind != csi::CSI_PLUGIN {
        return Err(format!("not a CSI plugin ({})", info.kind));
    }
    let sock = if info.endpoint.is_empty() { csi::driver_socket(&info.name) } else { PathBuf::from(&info.endpoint) };
    let done = (|| {
        let n = csi::node_get_info(&sock).map_err(|e| format!("NodeGetInfo: {e}"))?;
        let keys: Vec<String> = n.accessible_topology.keys().cloned().collect();
        let mut entry = json!({"name": info.name, "nodeID": n.node_id, "topologyKeys": if keys.is_empty() { Value::Null } else { json!(keys) }});
        if n.max_volumes > 0 {
            entry["allocatable"] = json!({"count": n.max_volumes});
        }
        // The Node: the driver's ID for it in the annotation, its topology as labels.
        let mut c = api.conn();
        let path = format!("/api/v1/nodes/{node}");
        let current = c.json("GET", &path, None).map_err(|e| e.to_string())?;
        let mut ids: serde_json::Map<String, Value> = serde_json::from_str(s(&current["metadata"]["annotations"]["csi.volume.kubernetes.io/nodeid"])).unwrap_or_default();
        ids.insert(info.name.clone(), json!(n.node_id));
        let labels: serde_json::Map<String, Value> = n.accessible_topology.iter().map(|(k, v)| (k.clone(), json!(v))).collect();
        c.merge_patch_quiet(&path, &json!({"metadata": {"annotations": {"csi.volume.kubernetes.io/nodeid": Value::Object(ids).to_string()}, "labels": labels}}))
            .map_err(|e| e.to_string())?;
        csinode(api, node, |drivers| {
            drivers.retain(|d| d["name"] != info.name.as_str());
            drivers.push(entry.clone());
        })
    })();
    if let Err(e) = csi::notify_registration(reg, done.is_ok(), done.as_ref().err().map_or("", |e| e.as_str())) {
        warn!("csi: driver {}: cannot tell it of its registration: {e}", info.name);
    }
    done?;
    info!("csi: driver {} registered ({}, versions {:?})", info.name, sock.display(), info.supported_versions);
    lock(&DRIVERS).insert(info.name.clone(), sock);
    Ok(info.name)
}

/// A driver gone: out of the CSINode and the Node's annotation.
fn forget(api: &Api, node: &str, name: &str) -> Result<(), String> {
    let mut c = api.conn();
    let path = format!("/api/v1/nodes/{node}");
    if let Ok(current) = c.json("GET", &path, None) {
        let mut ids: serde_json::Map<String, Value> = serde_json::from_str(s(&current["metadata"]["annotations"]["csi.volume.kubernetes.io/nodeid"])).unwrap_or_default();
        if ids.remove(name).is_some() {
            let v = if ids.is_empty() { Value::Null } else { json!(Value::Object(ids).to_string()) };
            if let Err(e) = c.merge_patch_quiet(&path, &json!({"metadata": {"annotations": {"csi.volume.kubernetes.io/nodeid": v}}})) {
                warn!("csi: driver {name}: node {node} annotation: {e}");
            }
        }
    }
    csinode(api, node, |drivers| drivers.retain(|d| d["name"] != name))
}

/// The node's CSINode, its drivers changed by `change`: made (owned by the Node) when there is none.
fn csinode(api: &Api, node: &str, change: impl Fn(&mut Vec<Value>)) -> Result<(), String> {
    let mut c = api.conn();
    let path = format!("/apis/storage.k8s.io/v1/csinodes/{node}");
    for _ in 0..5 {
        match c.json("GET", &path, None) {
            Ok(mut o) => {
                let mut drivers: Vec<Value> = o["spec"]["drivers"].as_array().cloned().unwrap_or_default();
                let before = drivers.clone();
                change(&mut drivers);
                if drivers == before && o["spec"]["drivers"].is_array() {
                    return Ok(());
                }
                o["spec"]["drivers"] = json!(drivers);
                match c.json("PUT", &path, Some(&o)) {
                    Ok(_) => return Ok(()),
                    Err(e) if e.code == 409 => {
                        debug!("csi: CSINode {node}: conflict, retrying");
                        continue;
                    }
                    Err(e) => return Err(e.to_string()),
                }
            }
            Err(e) if e.code == 404 => {
                let n = c.json("GET", &format!("/api/v1/nodes/{node}"), None).map_err(|e| e.to_string())?;
                let mut drivers = Vec::new();
                change(&mut drivers);
                let o = json!({"apiVersion": "storage.k8s.io/v1", "kind": "CSINode", "metadata": {"name": node,
                    "ownerReferences": [{"apiVersion": "v1", "kind": "Node", "name": node, "uid": n["metadata"]["uid"]}]}, "spec": {"drivers": drivers}});
                match c.json("POST", "/apis/storage.k8s.io/v1/csinodes", Some(&o)) {
                    Ok(_) => return Ok(()),
                    Err(e) if e.code == 409 => {
                        debug!("csi: CSINode {node}: conflict, retrying");
                        continue;
                    }
                    Err(e) => return Err(e.to_string()),
                }
            }
            Err(e) => return Err(e.to_string()),
        }
    }
    Err("CSINode: too many conflicts".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn api(objects: Vec<(&'static str, Value)>) -> impl Fn(&str) -> Result<Option<Value>, String> {
        move |p: &str| Ok(objects.iter().find(|(k, _)| *k == p).map(|(_, v)| v.clone()))
    }

    fn pod() -> Value {
        json!({"metadata": {"namespace": "db", "name": "pg-0", "uid": "u1"}, "spec": {"nodeName": "node-a"}})
    }

    fn vol(claim: &str) -> Value {
        json!({"name": "data", "persistentVolumeClaim": {"claimName": claim}})
    }

    #[test]
    fn a_claim_is_grown_once_its_volume_is() {
        let pvc = |st: Value| json!({"metadata": {"resourceVersion": "7"}, "spec": {"volumeName": "pv-1"}, "status": st});
        let pending = json!({"type": "FileSystemResizePending", "status": "True"});
        let other = json!({"type": "ModifyingVolume", "status": "True"});
        assert!(grows_here(&pvc(json!({"conditions": [pending]}))));
        assert!(grows_here(&pvc(json!({"allocatedResourceStatuses": {"storage": "NodeResizePending"}}))));
        // Nothing asked, or the controller's part not over (Resizing), or refused for good.
        assert!(!grows_here(&pvc(json!({"capacity": {"storage": "1Gi"}}))));
        assert!(!grows_here(&pvc(json!({"conditions": [{"type": "Resizing", "status": "True"}], "allocatedResourceStatuses": {"storage": "ControllerResizeInProgress"}}))));
        assert!(!grows_here(&pvc(json!({"allocatedResourceStatuses": {"storage": "NodeResizeInfeasible"}}))));
        // Marked done: its size, the conditions of the resize gone and the others kept.
        assert_eq!(grown(&pvc(json!({"conditions": [pending, other]})), &json!("2Gi")), json!({"metadata": {"resourceVersion": "7"},
            "status": {"capacity": {"storage": "2Gi"}, "conditions": [other], "allocatedResourceStatuses": {"storage": null}}}));
        // A volume that is not mounted here (no record of it), or read-only, is left alone.
        let path = "/api/v1/namespaces/db/persistentvolumeclaims/data";
        let get = api(vec![(path, pvc(json!({"conditions": [pending], "capacity": {"storage": "1Gi"}}))),
            ("/api/v1/persistentvolumes/pv-1", json!({"spec": {"capacity": {"storage": "2Gi"}, "csi": {"driver": "d", "volumeHandle": "h"}}}))]);
        let never = |_: &str, _: &Value| -> Result<(), String> { panic!("nothing was grown") };
        assert_eq!(grow(&get, &never, &pod(), &vol("data")), Ok(None));
        assert_eq!(grow(&get, &never, &pod(), &vol("none")), Ok(None));
    }

    #[test]
    fn a_claim_is_its_volume() {
        let tmp = std::env::temp_dir().join(format!("kib-vol-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let hp = tmp.join("local-path/pvc-1");
        let get = api(vec![
            ("/api/v1/namespaces/db/persistentvolumeclaims/kib", json!({"spec": {"volumeName": "pvc-k"}, "status": {"phase": "Bound"}})),
            ("/api/v1/persistentvolumes/pvc-k", json!({"metadata": {"annotations": {"pv.kubernetes.io/provisioned-by": "kib.io/local"}}, "spec": {"local": {"path": "/var/lib/kib/claims/db/kib"}}})),
            ("/api/v1/namespaces/db/persistentvolumeclaims/lp", json!({"spec": {"volumeName": "pvc-1"}, "status": {"phase": "Bound"}})),
            ("/api/v1/persistentvolumes/pvc-1", json!({"spec": {"hostPath": {"path": hp.to_str().unwrap(), "type": "DirectoryOrCreate"}}})),
            ("/api/v1/namespaces/db/persistentvolumeclaims/pending", json!({"spec": {}, "status": {"phase": "Pending"}})),
            ("/apis/storage.k8s.io/v1/storageclasses", json!({"items": [{"metadata": {"name": "standard", "annotations": {"storageclass.kubernetes.io/is-default-class": "true"}}, "provisioner": "kib.io/local"}]})),
            ("/apis/storage.k8s.io/v1/storageclasses/longhorn", json!({"metadata": {"name": "longhorn"}, "provisioner": "driver.longhorn.io"})),
            ("/api/v1/namespaces/db/persistentvolumeclaims/pending-lh", json!({"spec": {"storageClassName": "longhorn"}, "status": {"phase": "Pending"}})),
            ("/api/v1/namespaces/db/persistentvolumeclaims/pending-static", json!({"spec": {"storageClassName": ""}, "status": {"phase": "Pending"}})),
            ("/api/v1/namespaces/db/persistentvolumeclaims/gone", json!({"spec": {"volumeName": "nope"}, "status": {"phase": "Bound"}})),
            ("/api/v1/namespaces/db/persistentvolumeclaims/iscsi", json!({"spec": {"volumeName": "pv-i"}, "status": {"phase": "Bound"}})),
            ("/api/v1/persistentvolumes/pv-i", json!({"spec": {"accessModes": ["ReadWriteOnce"], "capacity": {"storage": "1Gi"}, "iscsi": {"targetPortal": "x"}}})),
            ("/api/v1/namespaces/db/persistentvolumeclaims/lh", json!({"spec": {"volumeName": "pvc-l"}, "status": {"phase": "Bound"}})),
            ("/api/v1/persistentvolumes/pvc-l", json!({"spec": {"csi": {"driver": "driver.longhorn.io", "volumeHandle": "pvc-l"}}})),
        ]);
        assert_eq!(claim(&get, &pod(), &vol("kib")), Ok(Source::Kib));
        // local-path's: the PV's own directory, made when its type says so; never kib's empty one.
        assert_eq!(claim(&get, &pod(), &vol("lp")), Ok(Source::Path(hp.clone())));
        assert!(hp.is_dir());
        // Not bound: kib's storage for kib's class (here the default); any other waits.
        assert_eq!(claim(&get, &pod(), &vol("pending")), Ok(Source::Kib));
        assert_eq!(claim(&get, &pod(), &vol("pending-lh")), Err("persistentvolumeclaim \"pending-lh\" is not bound".into()));
        assert_eq!(claim(&get, &pod(), &vol("pending-static")), Err("persistentvolumeclaim \"pending-static\" is not bound".into()));
        assert_eq!(claim(&get, &pod(), &vol("missing")), Err("persistentvolumeclaim \"missing\" not found".into()));
        assert_eq!(claim(&get, &pod(), &vol("gone")), Err("persistentvolume \"nope\" not found".into()));
        // Written in the pod itself: an ephemeral one is its own claim, an unknown type refused.
        let e = json!({"name": "scratch", "ephemeral": {"volumeClaimTemplate": {}}});
        let p = json!({"metadata": {"namespace": "ns", "name": "web", "uid": "u9"}});
        let c = as_claim(&p, &e);
        assert_eq!(c["persistentVolumeClaim"]["claimName"], "web-scratch");
        let owned = |uid: &str| { let uid = uid.to_string(); move |path: &str| Ok((path == "/api/v1/namespaces/ns/persistentvolumeclaims/web-scratch").then(|| json!({"metadata": {"ownerReferences": [{"uid": uid, "controller": true}]}}))) };
        assert!(own_claim(&owned("u9"), &p, &c).is_ok() && own_claim(&owned("u8"), &p, &c).is_err());
        assert_eq!(inline(&p, &json!({"name": "x", "iscsi": {"targetPortal": "t"}})), Err("volume \"x\": iscsi volumes are not supported by kib".into()));
        assert!(inline_kind(&json!({"name": "x"})).is_none() && inline_kind(&json!({"name": "x", "nfs": {}})) == Some("nfs"));
        assert_eq!(claim(&get, &pod(), &vol("iscsi")), Err("persistentvolume \"pv-i\": iscsi volumes are not supported by kib".into()));
        // Not read is not "not found".
        assert_eq!(claim(&|_| Err("503 no leader".into()), &pod(), &vol("kib")), Err("503 no leader".into()));
        // A CSI volume waits for its driver.
        assert_eq!(claim(&get, &pod(), &vol("lh")), Err("driver name driver.longhorn.io not found in the list of registered CSI drivers".into()));
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn a_claim_is_where_its_volume_says() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = std::env::temp_dir().join(format!("kib-claims-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let base = tmp.join("disk");
        let bound = |name: &str| json!({"spec": {"volumeName": name}, "status": {"phase": "Bound"}});
        let volume = |path: &Path| json!({"metadata": {"annotations": {"pv.kubernetes.io/provisioned-by": "kib.io/local"}}, "spec": {"local": {"path": path}}});
        let get = api(vec![
            ("/api/v1/namespaces/db/persistentvolumeclaims/old", bound("pvc-old")),
            ("/api/v1/persistentvolumes/pvc-old", volume(Path::new("/var/lib/kib/claims/db/old"))),
            ("/api/v1/namespaces/db/persistentvolumeclaims/new", bound("pvc-new")),
            ("/api/v1/persistentvolumes/pvc-new", volume(&base.join("db/new"))),
            ("/api/v1/namespaces/db/persistentvolumeclaims/soon", json!({"spec": {"storageClassName": "standard"}, "status": {"phase": "Pending"}})),
            ("/apis/storage.k8s.io/v1/storageclasses/standard", json!({"provisioner": "kib.io/local", "parameters": {crate::ctl::CLAIMS_PARAM: base}})),
            ("/api/v1/namespaces/db/persistentvolumeclaims/out", bound("pvc-out")),
            ("/api/v1/persistentvolumes/pvc-out", volume(&base.join("../db/out"))),
        ]);
        // The disk is not there: the pod waits, nothing is written in its place.
        assert!(claim(&get, &pod(), &vol("new")).unwrap_err().contains("does not exist on this node"));
        assert!(!tmp.exists());
        fs::create_dir_all(&base).unwrap();
        assert_eq!(claim(&get, &pod(), &vol("new")), Ok(Source::Path(base.join("db/new"))));
        let mode = |p: &str| fs::metadata(base.join(p)).unwrap().permissions().mode() & 0o777;
        assert_eq!((mode("db"), mode("db/new")), (0o700, 0o777));
        // What its pod made of it is kept.
        fs::set_permissions(base.join("db/new"), fs::Permissions::from_mode(0o750)).unwrap();
        assert_eq!(claim(&get, &pod(), &vol("new")), Ok(Source::Path(base.join("db/new"))));
        assert_eq!(mode("db/new"), 0o750);
        // Not bound yet: where its volume will be, not elsewhere for its first pod.
        assert_eq!(claim(&get, &pod(), &vol("soon")), Ok(Source::Path(base.join("db/soon"))));
        // Volumes made without the option: in the node's own directory, as before.
        assert_eq!(claim(&get, &pod(), &vol("old")), Ok(Source::Kib));
        assert_eq!(claim(&get, &pod(), &vol("out")), Ok(Source::Kib));
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn attachment_names_are_the_controllers() {
        // As kube-controller-manager names it: csi-<sha256(handle + driver + node)>.
        assert_eq!(attachment_name("pvc-1", "driver.longhorn.io", "node-a"), {
            use sha2::{Digest, Sha256};
            format!("csi-{}", Sha256::digest(b"pvc-1driver.longhorn.ionode-a").iter().map(|b| format!("{b:02x}")).collect::<String>())
        });
        assert_eq!(attachment_name("a", "b", "c").len(), 4 + 64);
    }

    #[test]
    fn a_volume_gets_the_pods_group() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let tmp = std::env::temp_dir().join(format!("kib-grp-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(tmp.join("d")).unwrap();
        fs::write(tmp.join("d/f"), "x").unwrap();
        fs::set_permissions(tmp.join("d/f"), fs::Permissions::from_mode(0o600)).unwrap();
        std::os::unix::fs::symlink("/etc/passwd", tmp.join("link")).unwrap();
        let gid = unsafe { libc::getgid() };
        set_group(&tmp, gid, false);
        assert_eq!(fs::metadata(tmp.join("d/f")).unwrap().mode() & 0o777, 0o660);
        assert_eq!(fs::metadata(tmp.join("d")).unwrap().mode() & 0o2070, 0o2070);
        assert_eq!(fs::metadata(tmp.join("d")).unwrap().gid(), gid);
        // A link is not followed out of the volume.
        assert!(fs::metadata("/etc/passwd").unwrap().mode() & 0o2000 == 0);
        let _ = fs::remove_dir_all(&tmp);
    }
}
