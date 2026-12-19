//! The node side of CSI: calls kubelet makes to a CSI driver's socket
//! (csi.v1.Identity and csi.v1.Node, CSI spec v1.x) and to a plugin's
//! registration socket (pluginregistration.Registration, from
//! k8s.io/kubelet/pkg/apis/pluginregistration/v1), with the field numbers
//! of their .proto files, and the paths kubelet mounts volumes at.
#![allow(dead_code)]
use crate::grpc::pb::{self, Enc};
use crate::grpc::{self, GrpcError};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// How long a call that only asks something may take.
const INFO_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a call that mounts or unmounts may take (kubelet's csiTimeout).
pub const MOUNT_TIMEOUT: Duration = Duration::from_secs(120);

/// Where node-driver-registrar (and device plugins) put their registration
/// sockets for kubelet to find.
pub const REGISTRY_DIR: &str = "/var/lib/kubelet/plugins_registry";
/// The plugin type a CSI driver registers with.
pub const CSI_PLUGIN: &str = "CSIPlugin";

/// One call to a driver or registration socket; `volume` names what it is about, for the log
/// (empty for calls about the driver itself). The request is never logged: it holds secrets.
fn call(sock: &Path, method: &str, volume: &str, req: &[u8], timeout: Duration) -> Result<Vec<u8>, GrpcError> {
    let begun = std::time::Instant::now();
    let r = grpc::unary(sock, method, req, timeout);
    // Stats and probes come every few seconds per volume or driver: trace, the rest debug.
    let level = if method.ends_with("/NodeGetVolumeStats") || method.ends_with("/Probe") { crate::log::Level::Trace } else { crate::log::Level::Debug };
    let m = method.rsplit('/').next().unwrap_or(method);
    let sp = if volume.is_empty() { "" } else { " " };
    match &r {
        Ok(_) => crate::log_at!(level, "csi {m}{sp}{volume} on {}: ok in {} ms", sock.display(), begun.elapsed().as_millis()),
        Err(e) => crate::log_at!(level, "csi {m}{sp}{volume} on {}: {e} after {} ms", sock.display(), begun.elapsed().as_millis()),
    }
    r
}

/// An error for a malformed answer to `method`.
fn bad(method: &str) -> impl Fn(String) -> GrpcError + '_ {
    move |e| GrpcError::new(grpc::INTERNAL, format!("{method}: malformed response: {e}"))
}

/// The fields of message `b`, an answer to `method`.
fn fields<'a>(method: &str, b: &'a [u8]) -> Result<Vec<pb::Field<'a>>, GrpcError> {
    pb::parse(b).map_err(bad(method))
}

/// The fields of the message in field `f`.
fn sub<'a>(method: &str, f: &pb::Field<'a>) -> Result<Vec<pb::Field<'a>>, GrpcError> {
    pb::parse(f.bytes().map_err(bad(method))?).map_err(bad(method))
}

/// The value of number field `f`.
fn num(method: &str, f: &pb::Field) -> Result<i64, GrpcError> {
    f.i64().map_err(bad(method))
}

/// What a registration socket says of its plugin (PluginInfo).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RegistrationInfo {
    /// "CSIPlugin" or "DevicePlugin".
    pub kind: String,
    /// The driver's name, as in CSIDriver and in PVs' spec.csi.driver.
    pub name: String,
    /// The driver's CSI socket, as seen from the node.
    pub endpoint: String,
    pub supported_versions: Vec<String>,
}

/// Registration.GetInfo.
pub fn registration_info(sock: &Path) -> Result<RegistrationInfo, GrpcError> {
    const M: &str = "/pluginregistration.Registration/GetInfo";
    let mut info = RegistrationInfo::default();
    let resp = call(sock, M, "", &[], INFO_TIMEOUT)?;
    for f in fields(M, &resp)? {
        match f.num {
            1 => info.kind = f.str().map_err(bad(M))?,
            2 => info.name = f.str().map_err(bad(M))?,
            3 => info.endpoint = f.str().map_err(bad(M))?,
            4 => info.supported_versions.push(f.str().map_err(bad(M))?),
            _ => {}
        }
    }
    Ok(info)
}

/// Registration.NotifyRegistrationStatus: tells the plugin whether kubelet
/// (kib) took it, and why not.
pub fn notify_registration(sock: &Path, registered: bool, error: &str) -> Result<(), GrpcError> {
    let req = Enc::new().bool(1, registered).string(2, error).finish();
    call(sock, "/pluginregistration.Registration/NotifyRegistrationStatus", "", &req, INFO_TIMEOUT)?;
    Ok(())
}

/// What a driver says of itself (GetPluginInfoResponse).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PluginInfo {
    pub name: String,
    pub vendor_version: String,
    pub manifest: BTreeMap<String, String>,
}

/// Identity.GetPluginInfo.
pub fn plugin_info(sock: &Path) -> Result<PluginInfo, GrpcError> {
    const M: &str = "/csi.v1.Identity/GetPluginInfo";
    let mut info = PluginInfo::default();
    let resp = call(sock, M, "", &[], INFO_TIMEOUT)?;
    for f in fields(M, &resp)? {
        match f.num {
            1 => info.name = f.str().map_err(bad(M))?,
            2 => info.vendor_version = f.str().map_err(bad(M))?,
            3 => {
                let (k, v) = f.map_entry().map_err(bad(M))?;
                info.manifest.insert(k, v);
            }
            _ => {}
        }
    }
    Ok(info)
}

/// Identity.Probe: whether the driver is ready. A driver that leaves
/// `ready` unset is ready, as the spec says.
pub fn probe(sock: &Path) -> Result<bool, GrpcError> {
    const M: &str = "/csi.v1.Identity/Probe";
    let mut ready = true;
    let resp = call(sock, M, "", &[], INFO_TIMEOUT)?;
    for f in fields(M, &resp)? {
        if f.num == 1 {
            // google.protobuf.BoolValue: its field 1.
            ready = sub(M, &f)?.iter().any(|v| v.num == 1 && v.u64() != Ok(0));
        }
    }
    Ok(ready)
}

/// What a driver says of the node (NodeGetInfoResponse).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct NodeInfo {
    /// The node's ID for the driver, which kubelet puts in CSINode and in
    /// the node's csi.volume.kubernetes.io/nodeid annotation.
    pub node_id: String,
    /// 0: no limit.
    pub max_volumes: i64,
    /// Topology segments (label key to value) the node reaches; kubelet
    /// puts them on the Node as labels and their keys in CSINode.
    pub accessible_topology: BTreeMap<String, String>,
}

/// Node.NodeGetInfo.
pub fn node_get_info(sock: &Path) -> Result<NodeInfo, GrpcError> {
    const M: &str = "/csi.v1.Node/NodeGetInfo";
    let mut info = NodeInfo::default();
    let resp = call(sock, M, "", &[], INFO_TIMEOUT)?;
    for f in fields(M, &resp)? {
        match f.num {
            1 => info.node_id = f.str().map_err(bad(M))?,
            2 => info.max_volumes = num(M, &f)?,
            3 => {
                for s in sub(M, &f)? {
                    if s.num == 1 {
                        let (k, v) = s.map_entry().map_err(bad(M))?;
                        info.accessible_topology.insert(k, v);
                    }
                }
            }
            _ => {}
        }
    }
    Ok(info)
}

/// A Node service capability (NodeServiceCapability.RPC.Type).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum NodeCap {
    StageUnstageVolume,
    GetVolumeStats,
    ExpandVolume,
    SingleNodeMultiWriter,
    VolumeMountGroup,
    GetVolumeHealth,
    GetStorageHealth,
    NodeInfoFromController,
    /// One kib does not know, by number.
    Other(i64),
}

impl NodeCap {
    fn from_num(n: i64) -> NodeCap {
        match n {
            1 => NodeCap::StageUnstageVolume,
            2 => NodeCap::GetVolumeStats,
            3 => NodeCap::ExpandVolume,
            5 => NodeCap::SingleNodeMultiWriter,
            6 => NodeCap::VolumeMountGroup,
            7 => NodeCap::GetVolumeHealth,
            8 => NodeCap::GetStorageHealth,
            9 => NodeCap::NodeInfoFromController,
            n => NodeCap::Other(n),
        }
    }
}

/// Node.NodeGetCapabilities.
pub fn node_get_capabilities(sock: &Path) -> Result<BTreeSet<NodeCap>, GrpcError> {
    const M: &str = "/csi.v1.Node/NodeGetCapabilities";
    let mut caps = BTreeSet::new();
    let resp = call(sock, M, "", &[], INFO_TIMEOUT)?;
    for f in fields(M, &resp)? {
        if f.num != 1 {
            continue;
        }
        // NodeServiceCapability { oneof type { RPC rpc = 1 } }, RPC { Type type = 1 }
        for rpc in sub(M, &f)? {
            if rpc.num == 1 {
                let mut t = 0;
                for v in sub(M, &rpc)? {
                    if v.num == 1 {
                        t = num(M, &v)?;
                    }
                }
                caps.insert(NodeCap::from_num(t));
            }
        }
    }
    caps.remove(&NodeCap::Other(0));
    Ok(caps)
}

/// How a volume is used: VolumeCapability.AccessMode.Mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessMode {
    Unknown = 0,
    SingleNodeWriter = 1,
    SingleNodeReaderOnly = 2,
    MultiNodeReaderOnly = 3,
    MultiNodeSingleWriter = 4,
    MultiNodeMultiWriter = 5,
    SingleNodeSingleWriter = 6,
    SingleNodeMultiWriter = 7,
}

impl AccessMode {
    /// The mode kubelet asks for a PV's first access mode in: with the
    /// driver's SINGLE_NODE_MULTI_WRITER capability, ReadWriteOnce and
    /// ReadWriteOncePod tell their two single-node modes apart; without it
    /// both are SINGLE_NODE_WRITER.
    pub fn from_k8s(mode: &str, single_node_multi_writer: bool) -> AccessMode {
        match (mode, single_node_multi_writer) {
            ("ReadWriteOnce", true) => AccessMode::SingleNodeMultiWriter,
            ("ReadWriteOncePod", true) => AccessMode::SingleNodeSingleWriter,
            ("ReadWriteOnce" | "ReadWriteOncePod", false) => AccessMode::SingleNodeWriter,
            ("ReadOnlyMany", _) => AccessMode::MultiNodeReaderOnly,
            ("ReadWriteMany", _) => AccessMode::MultiNodeMultiWriter,
            _ => AccessMode::Unknown,
        }
    }
}

/// A volume's access type: a filesystem to mount, or a raw block device.
#[derive(Debug, Clone, PartialEq)]
pub enum AccessType {
    Mount {
        fs_type: String,
        mount_flags: Vec<String>,
        /// The pod's fsGroup, sent to drivers with VOLUME_MOUNT_GROUP.
        volume_mount_group: String,
    },
    Block,
}

/// VolumeCapability.
#[derive(Debug, Clone, PartialEq)]
pub struct VolumeCapability {
    pub access_type: AccessType,
    pub access_mode: AccessMode,
}

impl VolumeCapability {
    fn encode(&self) -> Enc {
        let mut e = Enc::new();
        match &self.access_type {
            AccessType::Block => e.message(1, &Enc::new()),
            AccessType::Mount { fs_type, mount_flags, volume_mount_group } => {
                let mut m = Enc::new();
                m.string(1, fs_type).strings(2, mount_flags).string(3, volume_mount_group);
                e.message(2, &m)
            }
        };
        let mut mode = Enc::new();
        mode.int(1, self.access_mode as i64);
        e.message(3, &mode);
        e
    }
}

/// NodeStageVolumeRequest: mount the volume once for the node at
/// `staging_target_path`, for drivers with STAGE_UNSTAGE_VOLUME.
#[derive(Debug, Clone, PartialEq)]
pub struct StageRequest {
    pub volume_id: String,
    pub publish_context: BTreeMap<String, String>,
    pub staging_target_path: String,
    pub volume_capability: VolumeCapability,
    pub secrets: BTreeMap<String, String>,
    pub volume_context: BTreeMap<String, String>,
}

/// Node.NodeStageVolume.
pub fn node_stage_volume(sock: &Path, r: &StageRequest) -> Result<(), GrpcError> {
    let mut e = Enc::new();
    e.string(1, &r.volume_id)
        .map(2, &r.publish_context)
        .string(3, &r.staging_target_path)
        .message(4, &r.volume_capability.encode())
        .map(5, &r.secrets)
        .map(6, &r.volume_context);
    call(sock, "/csi.v1.Node/NodeStageVolume", &r.volume_id, &e.finish(), MOUNT_TIMEOUT)?;
    Ok(())
}

/// Node.NodeUnstageVolume.
pub fn node_unstage_volume(sock: &Path, volume_id: &str, staging_target_path: &str) -> Result<(), GrpcError> {
    let req = Enc::new().string(1, volume_id).string(2, staging_target_path).finish();
    call(sock, "/csi.v1.Node/NodeUnstageVolume", volume_id, &req, MOUNT_TIMEOUT)?;
    Ok(())
}

/// NodePublishVolumeRequest: make the volume appear at `target_path` for
/// one pod (`staging_target_path` empty for drivers without staging).
#[derive(Debug, Clone, PartialEq)]
pub struct PublishRequest {
    pub volume_id: String,
    pub publish_context: BTreeMap<String, String>,
    pub staging_target_path: String,
    pub target_path: String,
    pub volume_capability: VolumeCapability,
    pub readonly: bool,
    pub secrets: BTreeMap<String, String>,
    pub volume_context: BTreeMap<String, String>,
}

/// Node.NodePublishVolume.
pub fn node_publish_volume(sock: &Path, r: &PublishRequest) -> Result<(), GrpcError> {
    let mut e = Enc::new();
    e.string(1, &r.volume_id)
        .map(2, &r.publish_context)
        .string(3, &r.staging_target_path)
        .string(4, &r.target_path)
        .message(5, &r.volume_capability.encode())
        .bool(6, r.readonly)
        .map(7, &r.secrets)
        .map(8, &r.volume_context);
    call(sock, "/csi.v1.Node/NodePublishVolume", &r.volume_id, &e.finish(), MOUNT_TIMEOUT)?;
    Ok(())
}

/// Node.NodeUnpublishVolume.
pub fn node_unpublish_volume(sock: &Path, volume_id: &str, target_path: &str) -> Result<(), GrpcError> {
    let req = Enc::new().string(1, volume_id).string(2, target_path).finish();
    call(sock, "/csi.v1.Node/NodeUnpublishVolume", volume_id, &req, MOUNT_TIMEOUT)?;
    Ok(())
}

/// NodeExpandVolumeRequest: grow the filesystem of a volume the controller
/// already grew. `volume_path` is a path the volume is published at.
#[derive(Debug, Clone, PartialEq)]
pub struct ExpandRequest {
    pub volume_id: String,
    pub volume_path: String,
    pub required_bytes: i64,
    pub limit_bytes: i64,
    pub staging_target_path: String,
    pub volume_capability: Option<VolumeCapability>,
    pub secrets: BTreeMap<String, String>,
}

/// Node.NodeExpandVolume: the volume's new size in bytes (0: not reported).
pub fn node_expand_volume(sock: &Path, r: &ExpandRequest) -> Result<i64, GrpcError> {
    let mut e = Enc::new();
    let mut range = Enc::new();
    range.int(1, r.required_bytes).int(2, r.limit_bytes);
    e.string(1, &r.volume_id).string(2, &r.volume_path).message(3, &range).string(4, &r.staging_target_path);
    if let Some(c) = &r.volume_capability {
        e.message(5, &c.encode());
    }
    e.map(6, &r.secrets);
    const M: &str = "/csi.v1.Node/NodeExpandVolume";
    let resp = call(sock, M, &r.volume_id, &e.finish(), MOUNT_TIMEOUT)?;
    let mut size = 0;
    for f in fields(M, &resp)? {
        if f.num == 1 {
            size = num(M, &f)?;
        }
    }
    Ok(size)
}

/// One VolumeUsage of NodeGetVolumeStatsResponse.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct VolumeUsage {
    pub available: i64,
    pub total: i64,
    pub used: i64,
    /// 1: bytes, 2: inodes.
    pub unit: i64,
}

/// Node.NodeGetVolumeStats, for drivers with GET_VOLUME_STATS.
pub fn node_get_volume_stats(sock: &Path, volume_id: &str, volume_path: &str, staging_target_path: &str) -> Result<Vec<VolumeUsage>, GrpcError> {
    const M: &str = "/csi.v1.Node/NodeGetVolumeStats";
    let req = Enc::new().string(1, volume_id).string(2, volume_path).string(3, staging_target_path).finish();
    let mut out = Vec::new();
    let resp = call(sock, M, volume_id, &req, INFO_TIMEOUT)?;
    for f in fields(M, &resp)? {
        if f.num == 1 {
            let mut u = VolumeUsage::default();
            for v in sub(M, &f)? {
                let n = num(M, &v)?;
                match v.num {
                    1 => u.available = n,
                    2 => u.total = n,
                    3 => u.used = n,
                    4 => u.unit = n,
                    _ => {}
                }
            }
            out.push(u);
        }
    }
    Ok(out)
}

/// Where kubelet stages a volume of `driver` with handle `volume_handle`
/// (its NodeStageVolume staging_target_path), a directory kubelet makes:
/// /var/lib/kubelet/plugins/kubernetes.io/csi/<driver>/<sha256(handle)>/globalmount.
/// kubelet keeps a vol_data.json next to globalmount.
pub fn staging_path(driver: &str, volume_handle: &str) -> PathBuf {
    let sha = Sha256::digest(volume_handle.as_bytes());
    let hex: String = sha.iter().map(|b| format!("{b:02x}")).collect();
    PathBuf::from(format!("/var/lib/kubelet/plugins/kubernetes.io/csi/{driver}/{hex}/globalmount"))
}

/// Where kubelet publishes volume `volume` (the PV's name, or the pod's
/// volume name for an inline volume) of pod `pod_uid` (NodePublishVolume's
/// target_path): /var/lib/kubelet/pods/<uid>/volumes/kubernetes.io~csi/<volume>/mount.
/// kubelet makes the parent (with a vol_data.json in it); the driver makes `mount`.
pub fn target_path(pod_uid: &str, volume: &str) -> PathBuf {
    PathBuf::from(format!("/var/lib/kubelet/pods/{pod_uid}/volumes/kubernetes.io~csi/{volume}/mount"))
}

/// The CSI socket kubelet expects a driver at when registration gives no
/// endpoint: /var/lib/kubelet/plugins/<driver>/csi.sock.
pub fn driver_socket(driver: &str) -> PathBuf {
    PathBuf::from(format!("/var/lib/kubelet/plugins/{driver}/csi.sock"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::BufRead;
    use std::process::{Command, Stdio};

    #[test]
    fn capability_encoding() {
        let c = VolumeCapability {
            access_type: AccessType::Mount { fs_type: "ext4".into(), mount_flags: vec!["noatime".into()], volume_mount_group: String::new() },
            access_mode: AccessMode::SingleNodeWriter,
        };
        let b = c.encode().finish();
        // mount { fs_type: "ext4", mount_flags: ["noatime"] }, access_mode { mode: 1 }
        let want = [&[0x12, 15, 0x0a, 4][..], b"ext4", &[0x12, 7], b"noatime", &[0x1a, 2, 0x08, 1]].concat();
        assert_eq!(b, want);
        let block = VolumeCapability { access_type: AccessType::Block, access_mode: AccessMode::MultiNodeMultiWriter };
        assert_eq!(block.encode().finish(), [0x0a, 0, 0x1a, 2, 0x08, 5]);
        assert_eq!(AccessMode::from_k8s("ReadWriteOnce", false), AccessMode::SingleNodeWriter);
        assert_eq!(AccessMode::from_k8s("ReadWriteOncePod", true), AccessMode::SingleNodeSingleWriter);
    }

    #[test]
    fn paths() {
        let want = "/var/lib/kubelet/plugins/kubernetes.io/csi/driver.longhorn.io/f2868e1aa7cab669517cd9f5ab1b7957c0b92df38fef583267e34e1acc8253fe/globalmount";
        assert_eq!(staging_path("driver.longhorn.io", "pvc-1"), PathBuf::from(want));
        assert_eq!(target_path("u1", "pv1"), PathBuf::from("/var/lib/kubelet/pods/u1/volumes/kubernetes.io~csi/pv1/mount"));
    }

    /// The mock driver of hack/csimock: $CSIMOCK, or built with go into target/.
    fn csimock() -> PathBuf {
        if let Ok(p) = std::env::var("CSIMOCK") {
            return PathBuf::from(p);
        }
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let out = root.join("target/csimock");
        let st = Command::new("go")
            .args(["build", "-o"])
            .arg(&out)
            .arg(".")
            .current_dir(root.join("hack/csimock"))
            .status()
            .expect("go");
        assert!(st.success(), "go build of hack/csimock failed");
        out
    }

    /// Runs every call against hack/csimock (grpc-go, so Huffman coded,
    /// dynamic-table headers and flow control as real drivers do) and
    /// checks what the driver got and answered.
    #[test]
    #[ignore]
    fn against_grpc_go() {
        let dir = std::env::temp_dir().join(format!("kib-csimock-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let sock = dir.join("csi.sock");
        let mut child = Command::new(csimock()).arg("-sock").arg(&sock).stdout(Stdio::piped()).spawn().unwrap();
        // Read what the driver prints as it comes, or a long line fills the pipe and stops it.
        let out = child.stdout.take().unwrap();
        let reader = std::thread::spawn(move || std::io::BufReader::new(out).lines().map(|l| l.unwrap()).collect::<Vec<_>>());
        for _ in 0..200 {
            if sock.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        let s = sock.as_path();
        let map = |kv: &[(&str, &str)]| kv.iter().map(|&(k, v)| (k.to_string(), v.to_string())).collect::<BTreeMap<_, _>>();

        let reg = registration_info(s).unwrap();
        assert_eq!(reg, RegistrationInfo {
            kind: CSI_PLUGIN.into(),
            name: "driver.longhorn.io".into(),
            endpoint: "/var/lib/kubelet/plugins/driver.longhorn.io/csi.sock".into(),
            supported_versions: vec!["1.0.0".into()],
        });
        notify_registration(s, false, "bad version").unwrap();
        notify_registration(s, true, "").unwrap();

        let info = plugin_info(s).unwrap();
        assert_eq!(info.name, "driver.longhorn.io");
        assert_eq!(info.vendor_version, "v1.7.2");
        assert_eq!(info.manifest["url"], "https://longhorn.io");
        assert_eq!(info.manifest["big"].len(), 200 * 1024);
        assert!(probe(s).unwrap());

        let node = node_get_info(s).unwrap();
        assert_eq!(node, NodeInfo {
            node_id: "node-1".into(),
            max_volumes: 42,
            accessible_topology: map(&[("kubernetes.io/hostname", "node-1"), ("topology.kubernetes.io/zone", "z1")]),
        });
        let caps = node_get_capabilities(s).unwrap();
        assert_eq!(caps, [NodeCap::StageUnstageVolume, NodeCap::GetVolumeStats, NodeCap::ExpandVolume].into_iter().collect());

        let mount = VolumeCapability {
            access_type: AccessType::Mount { fs_type: "ext4".into(), mount_flags: vec!["noatime".into(), "discard".into()], volume_mount_group: String::new() },
            access_mode: AccessMode::SingleNodeWriter,
        };
        let staging = staging_path("driver.longhorn.io", "pvc-1").display().to_string();
        let stage = StageRequest {
            volume_id: "pvc-1".into(),
            publish_context: map(&[("devicePath", "/dev/longhorn/pvc-1")]),
            staging_target_path: staging.clone(),
            volume_capability: mount.clone(),
            secrets: map(&[("token", "s3cr3t")]),
            volume_context: map(&[("numberOfReplicas", "3"), ("staleReplicaTimeout", "30")]),
        };
        node_stage_volume(s, &stage).unwrap();
        let err = node_stage_volume(s, &StageRequest { volume_id: "missing".into(), ..stage.clone() }).unwrap_err();
        assert_eq!(err, GrpcError::new(grpc::NOT_FOUND, "volume \"missing\" not found: 100% gone, ünïcode"));

        // A request larger than the server's 64 KiB initial window.
        let target = target_path("uid-1", "pvc-1").display().to_string();
        let big = "x".repeat(300 * 1024);
        let publish = PublishRequest {
            volume_id: "pvc-1".into(),
            publish_context: map(&[("devicePath", "/dev/longhorn/pvc-1")]),
            staging_target_path: staging.clone(),
            target_path: target.clone(),
            volume_capability: VolumeCapability { access_type: AccessType::Block, access_mode: AccessMode::SingleNodeSingleWriter },
            readonly: true,
            secrets: map(&[("big", &big)]),
            volume_context: map(&[("csi.storage.k8s.io/pod.name", "web-0"), ("csi.storage.k8s.io/ephemeral", "false")]),
        };
        node_publish_volume(s, &publish).unwrap();
        node_unpublish_volume(s, "pvc-1", &target).unwrap();
        node_unstage_volume(s, "pvc-1", &staging).unwrap();
        let size = node_expand_volume(s, &ExpandRequest {
            volume_id: "pvc-1".into(),
            volume_path: target.clone(),
            required_bytes: 2 << 30,
            limit_bytes: 0,
            staging_target_path: staging.clone(),
            volume_capability: Some(mount.clone()),
            secrets: BTreeMap::new(),
        })
        .unwrap();
        assert_eq!(size, 2 << 30);
        let stats = node_get_volume_stats(s, "pvc-1", &target, "").unwrap();
        assert_eq!(stats, [
            VolumeUsage { available: 700, total: 1000, used: 300, unit: 1 },
            VolumeUsage { available: 90, total: 100, used: 10, unit: 2 },
        ]);

        // Several calls on one connection share its HPACK table; grpc-go
        // indexes x-mock in the headers and refers to it in the trailers.
        let mut conn = grpc::Conn::open(s, INFO_TIMEOUT).unwrap();
        for _ in 0..3 {
            let r = conn.call("/csi.v1.Identity/Probe", &[], INFO_TIMEOUT).unwrap();
            r.status().unwrap();
            assert_eq!(r.header("x-mock"), Some("csimock"));
            assert_eq!(r.trailer("x-mock"), Some("csimock"));
            assert_eq!(r.messages, [vec![0x0a, 2, 0x08, 1]]);
        }
        let table: Vec<_> = conn.hpack().table().cloned().collect();
        assert!(table.contains(&("x-mock".to_string(), "csimock".to_string())), "{table:?}");
        let e = conn.unary("/csi.v1.Node/NoSuchMethod", &[], INFO_TIMEOUT).unwrap_err();
        assert_eq!(e.code, grpc::UNIMPLEMENTED);
        let e = grpc::unary(&dir.join("nothing.sock"), "/csi.v1.Identity/Probe", &[], INFO_TIMEOUT).unwrap_err();
        assert_eq!(e.code, grpc::UNAVAILABLE);
        drop(conn);

        child.kill().unwrap();
        child.wait().unwrap();
        let lines: Vec<serde_json::Value> = reader.join().unwrap().iter().map(|l| serde_json::from_str(l).unwrap()).collect();
        let _ = std::fs::remove_dir_all(&dir);
        let got = |m: &str| lines.iter().filter(|l| l["method"] == m).map(|l| l["request"].clone()).collect::<Vec<_>>();
        let methods: Vec<&str> = lines.iter().map(|l| l["method"].as_str().unwrap()).collect();
        assert_eq!(methods, [
            "GetInfo", "NotifyRegistrationStatus", "NotifyRegistrationStatus", "GetPluginInfo", "Probe", "NodeGetInfo",
            "NodeGetCapabilities", "NodeStageVolume", "NodeStageVolume", "NodePublishVolume", "NodeUnpublishVolume",
            "NodeUnstageVolume", "NodeExpandVolume", "NodeGetVolumeStats", "Probe", "Probe", "Probe",
        ]);
        for l in &lines {
            let ms = l["deadline_ms"].as_i64().unwrap();
            assert!(ms > 5_000 && ms <= 120_000, "deadline {ms}");
            assert_eq!(l["metadata"]["user-agent"].as_str().map(|u| u.starts_with("kib")), Some(true));
        }
        let n = got("NotifyRegistrationStatus");
        assert_eq!(n[0], serde_json::json!({"error": "bad version"}));
        assert_eq!(n[1], serde_json::json!({"plugin_registered": true}));
        assert_eq!(got("NodeStageVolume")[0], serde_json::json!({
            "volume_id": "pvc-1",
            "publish_context": {"devicePath": "/dev/longhorn/pvc-1"},
            "staging_target_path": staging,
            "volume_capability": {"mount": {"fs_type": "ext4", "mount_flags": ["noatime", "discard"]}, "access_mode": {"mode": "SINGLE_NODE_WRITER"}},
            "secrets": {"token": "s3cr3t"},
            "volume_context": {"numberOfReplicas": "3", "staleReplicaTimeout": "30"},
        }));
        let p = &got("NodePublishVolume")[0];
        assert_eq!(p["secrets"]["big"].as_str().map(str::len), Some(300 * 1024));
        let mut p = p.clone();
        p["secrets"]["big"] = "".into();
        assert_eq!(p, serde_json::json!({
            "volume_id": "pvc-1",
            "publish_context": {"devicePath": "/dev/longhorn/pvc-1"},
            "staging_target_path": staging,
            "target_path": target,
            "volume_capability": {"block": {}, "access_mode": {"mode": "SINGLE_NODE_SINGLE_WRITER"}},
            "readonly": true,
            "secrets": {"big": ""},
            "volume_context": {"csi.storage.k8s.io/pod.name": "web-0", "csi.storage.k8s.io/ephemeral": "false"},
        }));
        assert_eq!(got("NodeUnpublishVolume")[0], serde_json::json!({"volume_id": "pvc-1", "target_path": target}));
        assert_eq!(got("NodeUnstageVolume")[0], serde_json::json!({"volume_id": "pvc-1", "staging_target_path": staging}));
        assert_eq!(got("NodeExpandVolume")[0], serde_json::json!({
            "volume_id": "pvc-1",
            "volume_path": target,
            "capacity_range": {"required_bytes": "2147483648"},
            "staging_target_path": staging,
            "volume_capability": {"mount": {"fs_type": "ext4", "mount_flags": ["noatime", "discard"]}, "access_mode": {"mode": "SINGLE_NODE_WRITER"}},
        }));
        assert_eq!(got("NodeGetVolumeStats")[0], serde_json::json!({"volume_id": "pvc-1", "volume_path": target}));
    }
}
