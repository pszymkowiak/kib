//! Device plugins, as kubelet's device manager (pkg/kubelet/cm/devicemanager, API
//! deviceplugin/v1beta1): kib serves Registration on /var/lib/kubelet/device-plugins/kubelet.sock,
//! follows each registered plugin's ListAndWatch (its healthy devices are the node's
//! allocatable for its resource, all of them its capacity), picks devices for the containers
//! that ask for the resource, has the plugin Allocate them, and gives the containers what it
//! answers (environment, mounts, device nodes, annotations, CDI devices). Allocations are kept
//! in kib's directory (devices/checkpoint.json, kubelet's kubelet_internal_checkpoint) across
//! restarts, and freed once their pod is done. Off unless the node runs with --device-plugins.
//! The plugin side of the messages is here too, for the fake plugin of the tests.
#![allow(dead_code)]
use crate::cdi::{self, DeviceNode, Edits};
use crate::grpc::pb::{self, Enc};
use crate::grpc::{self, GrpcError, ServerStream};
use crate::obj::s;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

pub const VERSION: &str = "v1beta1";
/// Where kubelet serves its registration and plugins their sockets: the plugin API's own address,
/// written in the plugins too (its DevicePluginPath), so kubelet's --root-dir does not move it.
pub const DIR: &str = "/var/lib/kubelet/device-plugins";
pub const KUBELET_SOCKET: &str = "kubelet.sock";
/// How long a resource whose plugin went away keeps its capacity (kubelet's endpointStopGracePeriod).
const GRACE: Duration = Duration::from_secs(300);
/// The longest kib waits for a plugin's answer.
const TIMEOUT: Duration = Duration::from_secs(10);

const REGISTER: &str = "/v1beta1.Registration/Register";
const OPTIONS: &str = "/v1beta1.DevicePlugin/GetDevicePluginOptions";
const LIST_AND_WATCH: &str = "/v1beta1.DevicePlugin/ListAndWatch";
const PREFERRED: &str = "/v1beta1.DevicePlugin/GetPreferredAllocation";
const ALLOCATE: &str = "/v1beta1.DevicePlugin/Allocate";
const PRE_START: &str = "/v1beta1.DevicePlugin/PreStartContainer";

// ---- The messages of deviceplugin/v1beta1/api.proto ----

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Options {
    pub pre_start_required: bool,
    pub get_preferred_allocation_available: bool,
}

impl Options {
    fn encode(&self) -> Vec<u8> {
        Enc::new().bool(1, self.pre_start_required).bool(2, self.get_preferred_allocation_available).finish()
    }

    fn decode(b: &[u8]) -> Result<Options, String> {
        let mut o = Options::default();
        for f in pb::parse(b)? {
            match f.num {
                1 => o.pre_start_required = f.bool()?,
                2 => o.get_preferred_allocation_available = f.bool()?,
                _ => {}
            }
        }
        Ok(o)
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct RegisterRequest {
    pub version: String,
    pub endpoint: String,
    pub resource_name: String,
    pub options: Options,
}

impl RegisterRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut o = Enc::new();
        o.bool(1, self.options.pre_start_required).bool(2, self.options.get_preferred_allocation_available);
        Enc::new().string(1, &self.version).string(2, &self.endpoint).string(3, &self.resource_name).message(4, &o).finish()
    }

    pub fn decode(b: &[u8]) -> Result<RegisterRequest, String> {
        let mut r = RegisterRequest::default();
        for f in pb::parse(b)? {
            match f.num {
                1 => r.version = f.str()?,
                2 => r.endpoint = f.str()?,
                3 => r.resource_name = f.str()?,
                4 => r.options = Options::decode(f.bytes()?)?,
                _ => {}
            }
        }
        Ok(r)
    }
}

/// A device as ListAndWatch lists it.
#[derive(Clone, Debug, PartialEq)]
pub struct Device {
    pub id: String,
    pub healthy: bool,
}

pub fn encode_devices(devices: &[Device]) -> Vec<u8> {
    let mut e = Enc::new();
    for d in devices {
        let mut m = Enc::new();
        m.string(1, &d.id).string(2, if d.healthy { "Healthy" } else { "Unhealthy" });
        e.message(1, &m);
    }
    e.finish()
}

pub fn decode_devices(b: &[u8]) -> Result<Vec<Device>, String> {
    let mut out = Vec::new();
    for f in pb::parse(b)?.iter().filter(|f| f.num == 1) {
        let (mut id, mut health) = (String::new(), String::new());
        for g in pb::parse(f.bytes()?)? {
            match g.num {
                1 => id = g.str()?,
                2 => health = g.str()?,
                _ => {}
            }
        }
        out.push(Device { id, healthy: health == "Healthy" });
    }
    Ok(out)
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct MountSpec {
    pub container_path: String,
    pub host_path: String,
    pub read_only: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DeviceSpec {
    pub container_path: String,
    pub host_path: String,
    pub permissions: String,
}

/// What Allocate answers for one container.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ContainerResponse {
    #[serde(default)]
    pub envs: BTreeMap<String, String>,
    #[serde(default)]
    pub mounts: Vec<MountSpec>,
    #[serde(default)]
    pub devices: Vec<DeviceSpec>,
    #[serde(default)]
    pub annotations: BTreeMap<String, String>,
    #[serde(default)]
    pub cdi_devices: Vec<String>,
}

impl ContainerResponse {
    pub fn encode(&self) -> Enc {
        let mut e = Enc::new();
        e.map(1, &self.envs);
        for m in &self.mounts {
            let mut x = Enc::new();
            x.string(1, &m.container_path).string(2, &m.host_path).bool(3, m.read_only);
            e.message(2, &x);
        }
        for d in &self.devices {
            let mut x = Enc::new();
            x.string(1, &d.container_path).string(2, &d.host_path).string(3, &d.permissions);
            e.message(3, &x);
        }
        e.map(4, &self.annotations);
        for c in &self.cdi_devices {
            let mut x = Enc::new();
            x.string(1, c);
            e.message(5, &x);
        }
        e
    }

    fn decode(b: &[u8]) -> Result<ContainerResponse, String> {
        let mut r = ContainerResponse::default();
        for f in pb::parse(b)? {
            match f.num {
                1 => {
                    let (k, v) = f.map_entry()?;
                    r.envs.insert(k, v);
                }
                2 => {
                    let mut m = MountSpec::default();
                    for g in pb::parse(f.bytes()?)? {
                        match g.num {
                            1 => m.container_path = g.str()?,
                            2 => m.host_path = g.str()?,
                            3 => m.read_only = g.bool()?,
                            _ => {}
                        }
                    }
                    r.mounts.push(m);
                }
                3 => {
                    let mut d = DeviceSpec::default();
                    for g in pb::parse(f.bytes()?)? {
                        match g.num {
                            1 => d.container_path = g.str()?,
                            2 => d.host_path = g.str()?,
                            3 => d.permissions = g.str()?,
                            _ => {}
                        }
                    }
                    r.devices.push(d);
                }
                4 => {
                    let (k, v) = f.map_entry()?;
                    r.annotations.insert(k, v);
                }
                5 => {
                    for g in pb::parse(f.bytes()?)? {
                        if g.num == 1 {
                            r.cdi_devices.push(g.str()?);
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(r)
    }

    /// The edits the container gets from this answer, CDI devices aside: the environment, the
    /// mounts, the device nodes (read from the host), the annotations.
    pub fn edits(&self) -> Edits {
        let mut e = Edits { env: self.envs.iter().map(|(k, v)| format!("{k}={v}")).collect(), annotations: self.annotations.clone(), ..Edits::default() };
        for m in &self.mounts {
            let mut options = vec!["rbind".to_string(), if m.read_only { "ro" } else { "rw" }.to_string()];
            options.push("rprivate".into());
            e.mounts.push(cdi::Mount { host_path: m.host_path.clone(), container_path: m.container_path.clone(), kind: Some("bind".into()), options });
        }
        for d in &self.devices {
            let permissions = Some(d.permissions.clone()).filter(|p| !p.is_empty());
            e.device_nodes.push(DeviceNode { path: d.container_path.clone(), host_path: Some(d.host_path.clone()), permissions, ..DeviceNode::default() });
        }
        e
    }

    /// The CDI devices it names: cdi_devices, and the cdi.k8s.io/ annotations (comma-separated
    /// names), as containerd takes them.
    pub fn cdi_names(&self) -> Vec<String> {
        let mut out = self.cdi_devices.clone();
        for (k, v) in &self.annotations {
            if k.starts_with("cdi.k8s.io/") {
                out.extend(v.split(',').map(str::trim).filter(|n| !n.is_empty()).map(String::from));
            }
        }
        out
    }
}

/// An AllocateRequest (or PreStartContainerRequest) for one container: its devices' IDs.
fn ids_request(ids: &[String]) -> Vec<u8> {
    let mut c = Enc::new();
    c.strings(1, ids);
    Enc::new().message(1, &c).finish()
}

pub fn decode_allocate_request(b: &[u8]) -> Result<Vec<Vec<String>>, String> {
    let mut out = Vec::new();
    for f in pb::parse(b)?.iter().filter(|f| f.num == 1) {
        out.push(pb::parse(f.bytes()?)?.iter().filter(|g| g.num == 1).map(|g| g.str()).collect::<Result<_, _>>()?);
    }
    Ok(out)
}

pub fn encode_allocate_response(containers: &[ContainerResponse]) -> Vec<u8> {
    let mut e = Enc::new();
    for c in containers {
        e.message(1, &c.encode());
    }
    e.finish()
}

fn decode_allocate_response(b: &[u8]) -> Result<Vec<ContainerResponse>, String> {
    pb::parse(b)?.iter().filter(|f| f.num == 1).map(|f| ContainerResponse::decode(f.bytes()?)).collect()
}

/// A PreferredAllocationRequest for one container: the devices to choose from, those that must
/// be in, and how many.
fn preferred_request(available: &[String], must: &[String], size: usize) -> Vec<u8> {
    let mut c = Enc::new();
    c.strings(1, available).strings(2, must).int(3, size as i64);
    Enc::new().message(1, &c).finish()
}

pub fn decode_preferred_request(b: &[u8]) -> Result<Vec<(Vec<String>, Vec<String>, usize)>, String> {
    let mut out = Vec::new();
    for f in pb::parse(b)?.iter().filter(|f| f.num == 1) {
        let (mut avail, mut must, mut size) = (Vec::new(), Vec::new(), 0);
        for g in pb::parse(f.bytes()?)? {
            match g.num {
                1 => avail.push(g.str()?),
                2 => must.push(g.str()?),
                3 => size = g.u64()? as usize,
                _ => {}
            }
        }
        out.push((avail, must, size));
    }
    Ok(out)
}

pub fn encode_preferred_response(containers: &[Vec<String>]) -> Vec<u8> {
    let mut e = Enc::new();
    for ids in containers {
        let mut c = Enc::new();
        c.strings(1, ids);
        e.message(1, &c);
    }
    e.finish()
}

fn decode_preferred_response(b: &[u8]) -> Result<Vec<Vec<String>>, String> {
    decode_allocate_request(b)
}

// ---- The manager ----

/// The devices given to one container for one resource, and what the plugin answered.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Alloc {
    pub ids: Vec<String>,
    pub response: ContainerResponse,
}

/// What survives a restart: the allocations by pod UID, container and resource, and the
/// resources plugins registered.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct Checkpoint {
    #[serde(default)]
    pods: BTreeMap<String, BTreeMap<String, BTreeMap<String, Alloc>>>,
    #[serde(default)]
    resources: BTreeSet<String>,
}

/// The plugin serving a resource now.
struct Plugin {
    socket: PathBuf,
    options: Options,
    generation: u64,
    /// Its ListAndWatch connection, shut down when another registration replaces it.
    conn: Option<std::os::unix::net::UnixStream>,
}

#[derive(Default)]
struct Resource {
    plugin: Option<Plugin>,
    /// The devices last listed, healthy or not.
    devices: BTreeMap<String, bool>,
    /// When its plugin went away.
    stopped: Option<Instant>,
}

#[derive(Default)]
struct State {
    resources: BTreeMap<String, Resource>,
    cp: Checkpoint,
    /// Pods refused, by UID, and why: refused for good, as kubelet's admission.
    rejected: HashMap<String, String>,
    generation: u64,
}

pub struct Manager {
    dir: PathBuf,
    checkpoint: PathBuf,
    state: Mutex<State>,
    /// Admissions one at a time: devices are picked, then allocated by the plugin, with no other
    /// pod taking them meanwhile.
    admitting: Mutex<()>,
    /// Counts the changes of capacity, for the node status.
    changes: Mutex<u64>,
    changed: Condvar,
    server: Mutex<Option<grpc::Server>>,
}

static MANAGER: OnceLock<Arc<Manager>> = OnceLock::new();

/// The device manager, when the node runs with --device-plugins.
pub fn get() -> Option<&'static Arc<Manager>> {
    MANAGER.get()
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Starts the device manager for the node: its checkpoint read from `state_dir`, and kubelet.sock
/// served afresh in `socket_dir`, so that plugins (which watch for it) register again.
pub fn start(socket_dir: &Path, state_dir: &Path) -> Result<Arc<Manager>, String> {
    let m = Manager::new(socket_dir, state_dir)?;
    let _ = MANAGER.set(m.clone());
    Ok(m)
}

/// Whether a resource name is one a device plugin may serve: an extended resource, outside
/// kubernetes.io (as kubelet's IsExtendedResourceName).
fn extended(name: &str) -> bool {
    let Some((domain, rest)) = name.split_once('/') else { return false };
    let ok = |s: &str| !s.is_empty() && s.len() <= 253 && s.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'));
    ok(domain) && ok(rest) && !rest.contains('/') && !(domain == "kubernetes.io" || domain.ends_with(".kubernetes.io")) && !name.starts_with("requests.")
}

/// The devices of `resource` a container asks for: its limit (requests and limits are equal for
/// extended resources), a whole number.
fn wanted(c: &Value, resource: &str) -> Option<u64> {
    let q = c["resources"]["limits"].get(resource).or(c["resources"]["requests"].get(resource))?;
    crate::obj::quantity(q).filter(|n| *n >= 1.0).map(|n| n as u64)
}

impl Manager {
    fn new(socket_dir: &Path, state_dir: &Path) -> Result<Arc<Manager>, String> {
        std::fs::create_dir_all(socket_dir).map_err(|e| format!("{}: {e}", socket_dir.display()))?;
        let dir = state_dir.join("devices");
        std::fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        let checkpoint = dir.join("checkpoint.json");
        let cp: Checkpoint = match std::fs::read(&checkpoint) {
            Ok(b) => serde_json::from_slice(&b).map_err(|e| format!("{}: {e}", checkpoint.display()))?,
            Err(_) => Checkpoint::default(),
        };
        let n: usize = cp.pods.values().map(|p| p.len()).sum();
        info!("devices: device plugins on, {n} containers' allocations taken back, resources known: {:?}", cp.resources);
        let m = Arc::new(Manager {
            dir: socket_dir.to_path_buf(),
            checkpoint,
            state: Mutex::new(State { cp, ..State::default() }),
            admitting: Mutex::new(()),
            changes: Mutex::new(0),
            changed: Condvar::new(),
            server: Mutex::new(None),
        });
        let weak = Arc::downgrade(&m);
        let handler: Arc<grpc::Handler> = Arc::new(move |method: &str, req: &[u8], out: &ServerStream| {
            let Some(m) = weak.upgrade() else { return Err(GrpcError::new(grpc::UNAVAILABLE, "kib is stopping")) };
            match method {
                REGISTER => {
                    let r = RegisterRequest::decode(req).map_err(|e| GrpcError::new(grpc::INVALID_ARGUMENT, e))?;
                    m.register(r).map_err(|e| GrpcError::new(grpc::UNKNOWN, e))?;
                    out.send(&[])
                }
                _ => Err(GrpcError::new(grpc::UNIMPLEMENTED, format!("unknown method {method}"))),
            }
        });
        // Made afresh, as kubelet does at its start: the plugins see it come back and register.
        let sock = socket_dir.join(KUBELET_SOCKET);
        let server = grpc::Server::bind(&sock, handler).map_err(|e| format!("{}: {e}", sock.display()))?;
        info!("devices: serving the device plugin registration on {}", sock.display());
        *lock(&m.server) = Some(server);
        Ok(m)
    }

    /// Stops serving the registration (tests).
    pub fn stop(&self) {
        if let Some(s) = lock(&self.server).take() {
            s.stop();
        }
    }

    fn save(&self, cp: &Checkpoint) {
        let tmp = self.checkpoint.with_extension("tmp");
        let ok = serde_json::to_vec(cp).map_err(|e| e.to_string())
            .and_then(|b| std::fs::write(&tmp, b).map_err(|e| e.to_string()))
            .and_then(|_| std::fs::rename(&tmp, &self.checkpoint).map_err(|e| e.to_string()));
        if let Err(e) = ok {
            error!("devices: {}: {e}", self.checkpoint.display());
        }
    }

    fn changed(&self) {
        *lock(&self.changes) += 1;
        self.changed.notify_all();
    }

    /// Waits for the capacity to change from `seen` (or `timeout` to pass); the count now.
    pub fn wait_change(&self, seen: u64, timeout: Duration) -> u64 {
        let g = lock(&self.changes);
        let (g, _) = self.changed.wait_timeout_while(g, timeout, |n| *n == seen).unwrap_or_else(|e| e.into_inner());
        *g
    }

    /// A plugin registers: kubelet's checks, then its devices followed from a thread of its own.
    pub fn register(self: &Arc<Self>, r: RegisterRequest) -> Result<(), String> {
        if r.version != VERSION {
            crate::telemetry::unsupported("device_plugin_version");
            return Err(format!("requested API version {:?} is not supported by kib. Supported versions are [\"{VERSION}\"]", r.version));
        }
        if !extended(&r.resource_name) {
            return Err(format!("the ResourceName {:?} is invalid", r.resource_name));
        }
        if r.endpoint.is_empty() || r.endpoint.contains('/') || r.endpoint == ".." {
            return Err(format!("the endpoint {:?} is not a socket name in {}", r.endpoint, self.dir.display()));
        }
        let socket = self.dir.join(&r.endpoint);
        let generation = {
            let mut st = lock(&self.state);
            st.generation += 1;
            let generation = st.generation;
            let res = st.resources.entry(r.resource_name.clone()).or_default();
            // A plugin registering again (restarted) replaces the one before: its stream is ended.
            if let Some(old) = res.plugin.take() {
                if let Some(c) = old.conn {
                    let _ = c.shutdown(std::net::Shutdown::Both);
                }
            }
            res.plugin = Some(Plugin { socket: socket.clone(), options: r.options, generation, conn: None });
            if st.cp.resources.insert(r.resource_name.clone()) {
                let cp = st.cp.clone();
                self.save(&cp);
            }
            generation
        };
        info!("devices: plugin for {} registered at {} (options {:?})", r.resource_name, socket.display(), r.options);
        let (m, name) = (self.clone(), r.resource_name.clone());
        std::thread::Builder::new().name("device-plugin".into()).spawn(move || m.follow(&name, &socket, generation)).map_err(|e| e.to_string())?;
        Ok(())
    }

    fn current(&self, resource: &str, generation: u64) -> bool {
        lock(&self.state).resources.get(resource).and_then(|r| r.plugin.as_ref()).is_some_and(|p| p.generation == generation)
    }

    /// Follows a plugin's ListAndWatch until it ends; then its devices are unhealthy (none
    /// allocatable) and, after the grace, its capacity 0.
    fn follow(&self, resource: &str, socket: &Path, generation: u64) {
        let mut conn = None;
        for _ in 0..20 {
            match grpc::Conn::open(socket, TIMEOUT) {
                Ok(c) => {
                    conn = Some(c);
                    break;
                }
                Err(e) => {
                    debug!("devices: {resource}: {e}; trying again");
                    std::thread::sleep(Duration::from_millis(500));
                }
            }
            if !self.current(resource, generation) {
                return;
            }
        }
        let result = match conn {
            None => Err(GrpcError::new(grpc::UNAVAILABLE, format!("cannot connect to {}", socket.display()))),
            Some(mut c) => {
                // The options it gives now, over those it registered with.
                match c.unary(OPTIONS, &[], TIMEOUT).map(|b| Options::decode(&b)) {
                    Ok(Ok(o)) => {
                        if let Some(p) = lock(&self.state).resources.get_mut(resource).and_then(|r| r.plugin.as_mut()).filter(|p| p.generation == generation) {
                            p.options = o;
                        }
                    }
                    Ok(Err(e)) => warn!("devices: {resource}: GetDevicePluginOptions: {e}"),
                    Err(e) => debug!("devices: {resource}: GetDevicePluginOptions: {e}"),
                }
                if let Ok(s) = c.socket() {
                    if let Some(p) = lock(&self.state).resources.get_mut(resource).and_then(|r| r.plugin.as_mut()).filter(|p| p.generation == generation) {
                        p.conn = Some(s);
                    }
                }
                c.stream(LIST_AND_WATCH, &[], TIMEOUT, |m| {
                    let devices = match decode_devices(m) {
                        Ok(d) => d,
                        Err(e) => {
                            warn!("devices: {resource}: ListAndWatch: {e}");
                            return true;
                        }
                    };
                    let mut st = lock(&self.state);
                    let Some(res) = st.resources.get_mut(resource).filter(|r| r.plugin.as_ref().is_some_and(|p| p.generation == generation)) else {
                        return false;
                    };
                    let now: BTreeMap<String, bool> = devices.iter().map(|d| (d.id.clone(), d.healthy)).collect();
                    if now != res.devices || res.stopped.is_some() {
                        let healthy = now.values().filter(|h| **h).count();
                        info!("devices: {resource}: {} devices, {healthy} healthy", now.len());
                        res.devices = now;
                        res.stopped = None;
                        drop(st);
                        self.changed();
                    }
                    true
                })
            }
        };
        let mut st = lock(&self.state);
        let Some(res) = st.resources.get_mut(resource).filter(|r| r.plugin.as_ref().is_some_and(|p| p.generation == generation)) else {
            debug!("devices: {resource}: the stream of a replaced registration ended");
            return;
        };
        match &result {
            Ok(()) => warn!("devices: {resource}: the plugin ended ListAndWatch; its devices are unhealthy now"),
            Err(e) => warn!("devices: {resource}: the plugin went away ({e}); its devices are unhealthy now"),
        }
        res.plugin = None;
        res.stopped = Some(Instant::now());
        for h in res.devices.values_mut() {
            *h = false;
        }
        drop(st);
        self.changed();
    }

    /// Capacity and allocatable of each resource: its devices, and the healthy ones; a resource
    /// whose plugin has been gone longer than the grace, 0. One known from before a restart
    /// whose plugin is not back yet, 0 too (as kubelet): the node's status still has its old
    /// count, and the scheduler would send pods that are refused, their ReplicaSet making
    /// others without end.
    pub fn capacity(&self) -> Vec<(String, usize, usize)> {
        let st = lock(&self.state);
        let before = st.cp.resources.iter().filter(|n| !st.resources.contains_key(*n)).map(|n| (n.clone(), 0, 0));
        st.resources.iter().map(|(name, r)| match r.stopped {
            Some(t) if t.elapsed() > GRACE => (name.clone(), 0, 0),
            _ => (name.clone(), r.devices.len(), r.devices.values().filter(|h| **h).count()),
        }).chain(before).collect()
    }

    fn known(st: &State, resource: &str) -> bool {
        st.resources.contains_key(resource) || st.cp.resources.contains(resource)
    }

    /// Admits a pod: devices for each of its containers asking for a plugin's resource, picked
    /// and allocated by the plugin. Taking a pod already admitted again gives what it had. The
    /// error is kubelet's UnexpectedAdmissionError's message.
    pub fn admit(&self, pod: &Value) -> Result<(), String> {
        let uid = s(&pod["metadata"]["uid"]).to_string();
        let mut containers: Vec<(&Value, bool)> = Vec::new();
        for c in pod["spec"]["initContainers"].as_array().into_iter().flatten() {
            containers.push((c, c["restartPolicy"] != "Always"));
        }
        for c in pod["spec"]["containers"].as_array().into_iter().flatten() {
            containers.push((c, false));
        }
        // Anything to do at all? Most pods ask for no device: no lock held for them.
        let asks: Vec<(String, String, u64, bool)> = {
            let st = lock(&self.state);
            if let Some(why) = st.rejected.get(&uid) {
                return Err(why.clone());
            }
            let mut asks = Vec::new();
            for (c, init) in &containers {
                for r in c["resources"]["limits"].as_object().into_iter().flatten().map(|(k, _)| k)
                    .chain(c["resources"]["requests"].as_object().into_iter().flatten().map(|(k, _)| k)) {
                    if !Self::known(&st, r) || asks.iter().any(|(n, x, _, _): &(String, String, u64, bool)| n == s(&c["name"]) && x == r) {
                        continue;
                    }
                    if let Some(n) = wanted(c, r) {
                        asks.push((s(&c["name"]).to_string(), r.clone(), n, *init));
                    }
                }
            }
            asks
        };
        if asks.is_empty() {
            return Ok(());
        }
        let _one = lock(&self.admitting);
        let before = lock(&self.state).cp.pods.get(&uid).cloned();
        for (container, resource, n, _) in &asks {
            if let Err(e) = self.allocate(&uid, container, resource, *n, &asks) {
                let why = format!("Allocate failed due to {e}, which is unexpected");
                warn!("devices: pod {uid}: {why}");
                let mut st = lock(&self.state);
                // Nothing taken for a pod refused.
                match &before {
                    Some(b) => st.cp.pods.insert(uid.clone(), b.clone()),
                    None => st.cp.pods.remove(&uid),
                };
                st.rejected.insert(uid.clone(), why.clone());
                let cp = st.cp.clone();
                drop(st);
                self.save(&cp);
                return Err(why);
            }
        }
        let cp = lock(&self.state).cp.clone();
        self.save(&cp);
        Ok(())
    }

    /// Whether the pod was refused already.
    pub fn refused(&self, uid: &str) -> bool {
        lock(&self.state).rejected.contains_key(uid)
    }

    /// Devices of `resource` for one container: picked among the healthy ones no other
    /// container holds (an init container's may be taken again by the containers after it),
    /// with the plugin's preference when it offers one, then allocated by it.
    fn allocate(&self, uid: &str, container: &str, resource: &str, n: u64, asks: &[(String, String, u64, bool)]) -> Result<(), String> {
        let n = n as usize;
        let (socket, options, available, reusable) = {
            let st = lock(&self.state);
            if let Some(a) = st.cp.pods.get(uid).and_then(|p| p.get(container)).and_then(|c| c.get(resource)) {
                if a.ids.len() == n {
                    return Ok(()); // taken again: what it had
                }
            }
            let res = st.resources.get(resource);
            let Some(plugin) = res.and_then(|r| r.plugin.as_ref()) else {
                return Err(format!("cannot allocate unregistered device {resource}"));
            };
            let healthy: BTreeSet<&String> = res.into_iter().flat_map(|r| r.devices.iter()).filter(|(_, h)| **h).map(|(id, _)| id).collect();
            if healthy.is_empty() {
                return Err(format!("no healthy devices present; cannot allocate unhealthy devices {resource}"));
            }
            let is_init = |c: &str| asks.iter().any(|(name, r, _, init)| name == c && r == resource && *init);
            let mut in_use: HashSet<&String> = HashSet::new();
            let mut reusable: Vec<String> = Vec::new();
            for (pod, cs) in &st.cp.pods {
                for (c, rs) in cs {
                    let Some(a) = rs.get(resource) else { continue };
                    if pod == uid && c == container {
                        continue;
                    }
                    if pod == uid && is_init(c) {
                        reusable.extend(a.ids.iter().filter(|i| healthy.contains(i)).cloned());
                    } else {
                        in_use.extend(a.ids.iter());
                    }
                }
            }
            let available: Vec<String> = healthy.iter().filter(|i| !in_use.contains(*i)).map(|i| i.to_string()).collect();
            if available.len() < n {
                return Err(format!("requested number of devices unavailable for {resource}. Requested: {n}, Available: {}", available.len()));
            }
            reusable.retain(|i| available.contains(i));
            reusable.sort();
            reusable.dedup();
            reusable.truncate(n);
            (plugin.socket.clone(), plugin.options, available, reusable)
        };
        let mut ids = reusable.clone();
        if options.get_preferred_allocation_available {
            match grpc::unary(&socket, PREFERRED, &preferred_request(&available, &reusable, n), TIMEOUT).map_err(|e| e.to_string())
                .and_then(|b| decode_preferred_response(&b)) {
                Ok(r) => {
                    let got = r.into_iter().next().unwrap_or_default();
                    if got.len() == n && got.iter().all(|i| available.contains(i)) && reusable.iter().all(|i| got.contains(i)) {
                        ids = got;
                    } else {
                        warn!("devices: {resource}: the plugin's preferred allocation {got:?} is not {n} of the available ones; kib picks");
                    }
                }
                Err(e) => warn!("devices: {resource}: GetPreferredAllocation: {e}; kib picks"),
            }
        }
        for i in &available {
            if ids.len() >= n {
                break;
            }
            if !ids.contains(i) {
                ids.push(i.clone());
            }
        }
        let resp = grpc::unary(&socket, ALLOCATE, &ids_request(&ids), TIMEOUT).map_err(|e| e.to_string())?;
        let mut answers = decode_allocate_response(&resp)?;
        if answers.len() != 1 {
            return Err(format!("the plugin answered {} container responses for 1 container", answers.len()));
        }
        let response = answers.remove(0);
        info!("devices: pod {uid}: {container}: {resource} {ids:?}");
        lock(&self.state).cp.pods.entry(uid.to_string()).or_default().entry(container.to_string()).or_default()
            .insert(resource.to_string(), Alloc { ids, response });
        Ok(())
    }

    /// The allocations of a container, by resource.
    pub fn allocations(&self, uid: &str, container: &str) -> BTreeMap<String, Alloc> {
        lock(&self.state).cp.pods.get(uid).and_then(|p| p.get(container)).cloned().unwrap_or_default()
    }

    /// PreStartContainer, for the plugins that ask for it, before a container of theirs starts.
    pub fn pre_start(&self, uid: &str, container: &str) -> Result<(), String> {
        for (resource, a) in self.allocations(uid, container) {
            let plugin = lock(&self.state).resources.get(&resource).and_then(|r| r.plugin.as_ref()).map(|p| (p.socket.clone(), p.options));
            match plugin {
                Some((socket, o)) if o.pre_start_required => {
                    grpc::unary(&socket, PRE_START, &ids_request(&a.ids), TIMEOUT).map_err(|e| format!("PreStartContainer of {resource}: {e}"))?;
                }
                Some(_) => {}
                None => return Err(format!("the device plugin of {resource} is not registered")),
            }
        }
        Ok(())
    }

    /// What the container gets from its devices: the plugins' answers as edits, and the CDI
    /// devices they name.
    pub fn edits(&self, uid: &str, container: &str) -> (Edits, Vec<String>) {
        let mut e = Edits::default();
        let mut names = Vec::new();
        for a in self.allocations(uid, container).values() {
            e.extend(a.response.edits());
            names.extend(a.response.cdi_names());
        }
        (e, names)
    }

    /// The health of a container's devices, as the pod status shows it (allocatedResourcesStatus).
    pub fn health(&self, uid: &str, container: &str) -> Option<Value> {
        let st = lock(&self.state);
        let rs = st.cp.pods.get(uid)?.get(container)?;
        let list: Vec<Value> = rs.iter().map(|(r, a)| {
            let devs = st.resources.get(r);
            let ids: Vec<Value> = a.ids.iter().map(|id| {
                let h = match devs.and_then(|d| d.devices.get(id)) {
                    Some(true) => "Healthy",
                    Some(false) => "Unhealthy",
                    None => "Unknown",
                };
                json!({"resourceID": id, "health": h})
            }).collect();
            json!({"name": r, "resources": ids})
        }).collect();
        (!list.is_empty()).then(|| json!(list))
    }

    /// Frees the devices of a pod (done or gone).
    pub fn release(&self, uid: &str) {
        let mut st = lock(&self.state);
        st.rejected.remove(uid);
        if st.cp.pods.remove(uid).is_some() {
            info!("devices: pod {uid}: its devices are free again");
            let cp = st.cp.clone();
            drop(st);
            self.save(&cp);
        }
    }

    /// Frees the devices of every pod but those of `keep`.
    pub fn retain(&self, keep: &HashSet<String>) {
        let gone: Vec<String> = {
            let mut st = lock(&self.state);
            st.rejected.retain(|u, _| keep.contains(u));
            st.cp.pods.keys().filter(|u| !keep.contains(*u)).cloned().collect()
        };
        for u in gone {
            self.release(&u);
        }
    }
}

/// A device plugin for tests: it serves `resource` with devices backed by host nodes (`id`,
/// host path) on `socket` in `dir`, registers with kib, and registers again whenever kubelet.sock
/// is made anew (as NVIDIA's plugin does). Its Allocate gives FAKE_DEVICES, the nodes as
/// /dev/fake-<id>, and, with `cdi`, the CDI devices `<resource>=<id>`.
#[cfg(any(test, feature = "fake-device-plugin"))]
pub mod fake {
    use super::*;

    pub struct Fake {
        pub dir: PathBuf,
        pub socket: String,
        pub resource: String,
        pub devices: Arc<(Mutex<Vec<(String, String, bool)>>, Condvar)>,
        pub calls: Arc<Mutex<Vec<String>>>,
        server: grpc::Server,
        pub options: Options,
    }

    impl Fake {
        pub fn start(dir: &Path, socket: &str, resource: &str, devices: &[(&str, &str)], options: Options, cdi: bool) -> std::io::Result<Fake> {
            let devs = Arc::new((Mutex::new(devices.iter().map(|(i, p)| (i.to_string(), p.to_string(), true)).collect::<Vec<_>>()), Condvar::new()));
            let calls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
            let (d, c, res) = (devs.clone(), calls.clone(), resource.to_string());
            let handler: Arc<grpc::Handler> = Arc::new(move |method: &str, req: &[u8], out: &ServerStream| {
                let bad = |e: String| GrpcError::new(grpc::INVALID_ARGUMENT, e);
                let name = method.rsplit('/').next().unwrap_or("").to_string();
                lock(&c).push(name.clone());
                match name.as_str() {
                    "GetDevicePluginOptions" => out.send(&options.encode()),
                    "ListAndWatch" => {
                        let mut last = None;
                        loop {
                            let list: Vec<Device> = {
                                let g = lock(&d.0);
                                g.iter().map(|(id, _, h)| Device { id: id.clone(), healthy: *h }).collect()
                            };
                            if last.as_ref() != Some(&list) {
                                out.send(&encode_devices(&list))?;
                                last = Some(list);
                            }
                            let g = lock(&d.0);
                            let _ = d.1.wait_timeout(g, Duration::from_millis(200));
                            if out.closed() {
                                return Ok(());
                            }
                        }
                    }
                    "GetPreferredAllocation" => {
                        // The last of the available ones, to tell its choice from kib's.
                        let reqs = decode_preferred_request(req).map_err(bad)?;
                        let picks: Vec<Vec<String>> = reqs.into_iter().map(|(mut avail, must, size)| {
                            let mut ids = must;
                            avail.reverse();
                            for a in avail {
                                if ids.len() < size && !ids.contains(&a) {
                                    ids.push(a);
                                }
                            }
                            ids
                        }).collect();
                        out.send(&encode_preferred_response(&picks))
                    }
                    "Allocate" => {
                        let reqs = decode_allocate_request(req).map_err(bad)?;
                        let g = lock(&d.0);
                        let mut answers = Vec::new();
                        for ids in reqs {
                            let mut r = ContainerResponse::default();
                            r.envs.insert("FAKE_DEVICES".into(), ids.join(","));
                            for id in &ids {
                                let (_, path, _) = g.iter().find(|(i, ..)| i == id).ok_or_else(|| GrpcError::new(grpc::NOT_FOUND, format!("no device {id}")))?;
                                r.devices.push(DeviceSpec { container_path: format!("/dev/fake-{id}"), host_path: path.clone(), permissions: "rw".into() });
                                if cdi {
                                    r.cdi_devices.push(format!("{res}={id}"));
                                }
                            }
                            r.annotations.insert("example.com/allocated".into(), ids.join(","));
                            answers.push(r);
                        }
                        out.send(&encode_allocate_response(&answers))
                    }
                    "PreStartContainer" => out.send(&[]),
                    _ => Err(GrpcError::new(grpc::UNIMPLEMENTED, format!("unknown method {method}"))),
                }
            });
            let server = grpc::Server::bind(&dir.join(socket), handler)?;
            Ok(Fake { dir: dir.to_path_buf(), socket: socket.into(), resource: resource.into(), devices: devs, calls, server, options })
        }

        pub fn register(&self) -> Result<(), GrpcError> {
            let r = RegisterRequest { version: VERSION.into(), endpoint: self.socket.clone(), resource_name: self.resource.clone(), options: self.options };
            grpc::unary(&self.dir.join(KUBELET_SOCKET), REGISTER, &r.encode(), TIMEOUT).map(drop)
        }

        pub fn set_health(&self, id: &str, healthy: bool) {
            for d in lock(&self.devices.0).iter_mut().filter(|d| d.0 == id) {
                d.2 = healthy;
            }
            self.devices.1.notify_all();
        }

        pub fn stop(&self) {
            self.server.stop();
        }

        /// Registers, then again each time kubelet.sock is made anew; never returns.
        pub fn run(&self) -> ! {
            use std::os::unix::fs::MetadataExt;
            let sock = self.dir.join(KUBELET_SOCKET);
            let mut registered: Option<u64> = None;
            loop {
                let ino = std::fs::metadata(&sock).ok().map(|m| m.ino());
                if ino.is_some() && ino != registered {
                    match self.register() {
                        Ok(()) => {
                            eprintln!("fake-device-plugin: registered {} at {}", self.resource, sock.display());
                            registered = ino;
                        }
                        Err(e) => eprintln!("fake-device-plugin: register: {e}"),
                    }
                }
                std::thread::sleep(Duration::from_millis(500));
            }
        }
    }

    /// `kib fake-device-plugin --resource R --devices id=/dev/path,... [--dir D] [--cdi] [--preferred] [--pre-start]`
    pub fn main(args: &[String]) -> ! {
        let get = |n: &str| args.iter().position(|a| a == n).and_then(|i| args.get(i + 1)).cloned();
        let has = |n: &str| args.iter().any(|a| a == n);
        let dir = PathBuf::from(get("--dir").unwrap_or_else(|| DIR.into()));
        let resource = get("--resource").unwrap_or_else(|| "example.com/fake".into());
        let list = get("--devices").unwrap_or_else(|| "dev-0=/dev/zero,dev-1=/dev/zero".into());
        let devices: Vec<(&str, &str)> = list.split(',').filter_map(|d| d.split_once('=')).collect();
        let options = Options { pre_start_required: has("--pre-start"), get_preferred_allocation_available: has("--preferred") };
        let socket = format!("{}.sock", resource.replace('/', "-"));
        let f = Fake::start(&dir, &socket, &resource, &devices, options, has("--cdi")).unwrap_or_else(|e| {
            eprintln!("fake-device-plugin: {e}");
            std::process::exit(1)
        });
        eprintln!("fake-device-plugin: serving {resource} ({list}) on {}", dir.join(&socket).display());
        f.run()
    }
}

#[cfg(test)]
mod tests {
    use super::fake::Fake;
    use super::*;

    fn wait(what: &str, mut f: impl FnMut() -> bool) {
        let end = Instant::now() + Duration::from_secs(10);
        while !f() {
            assert!(Instant::now() < end, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn pod(uid: &str, containers: &[(&str, u64)], init: &[(&str, u64)]) -> Value {
        let c = |l: &[(&str, u64)]| l.iter().map(|(n, k)| json!({"name": n, "resources": {"limits": {"example.com/fake": k.to_string(), "cpu": "1"}}})).collect::<Vec<_>>();
        json!({"metadata": {"uid": uid, "name": uid, "namespace": "default"}, "spec": {"containers": c(containers), "initContainers": c(init)}})
    }

    #[test]
    fn messages_round_trip() {
        let r = RegisterRequest { version: VERSION.into(), endpoint: "nvidia-gpu.sock".into(), resource_name: "nvidia.com/gpu".into(),
            options: Options { pre_start_required: false, get_preferred_allocation_available: true } };
        assert_eq!(RegisterRequest::decode(&r.encode()).unwrap(), r);
        let d = vec![Device { id: "GPU-1::0".into(), healthy: true }, Device { id: "GPU-1::1".into(), healthy: false }];
        assert_eq!(decode_devices(&encode_devices(&d)).unwrap(), d);
        let mut c = ContainerResponse::default();
        c.envs.insert("NVIDIA_VISIBLE_DEVICES".into(), "GPU-1".into());
        c.mounts.push(MountSpec { container_path: "/x".into(), host_path: "/y".into(), read_only: true });
        c.devices.push(DeviceSpec { container_path: "/dev/nvidia0".into(), host_path: "/dev/nvidia0".into(), permissions: "rw".into() });
        c.annotations.insert("cdi.k8s.io/nvidia".into(), "nvidia.com/gpu=0, nvidia.com/gpu=1".into());
        c.cdi_devices.push("nvidia.com/gpu=GPU-1".into());
        let both = encode_allocate_response(&[c.clone(), ContainerResponse::default()]);
        assert_eq!(decode_allocate_response(&both).unwrap(), [c.clone(), ContainerResponse::default()]);
        assert_eq!(c.cdi_names(), ["nvidia.com/gpu=GPU-1", "nvidia.com/gpu=0", "nvidia.com/gpu=1"]);
        let e = c.edits();
        assert_eq!(e.env, ["NVIDIA_VISIBLE_DEVICES=GPU-1"]);
        assert_eq!(e.mounts[0].options, ["rbind", "ro", "rprivate"]);
        assert_eq!(e.device_nodes[0].host_path.as_deref(), Some("/dev/nvidia0"));
        let ids = vec!["a".to_string(), "b".to_string()];
        assert_eq!(decode_allocate_request(&ids_request(&ids)).unwrap(), [ids.clone()]);
        assert_eq!(decode_preferred_request(&preferred_request(&ids, &ids[..1], 1)).unwrap(), [(ids.clone(), vec!["a".to_string()], 1)]);
        assert!(extended("nvidia.com/gpu") && extended("example.com/fake"));
        assert!(!extended("cpu") && !extended("kubernetes.io/x") && !extended("foo.kubernetes.io/x") && !extended("a/b/c"));
    }

    #[test]
    fn plugins_register_list_allocate_and_restart() {
        let base = std::env::temp_dir().join(format!("kib-devices-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let (sockets, state) = (base.join("plugins"), base.join("state"));
        let m = Manager::new(&sockets, &state).unwrap();
        let opts = Options { pre_start_required: true, get_preferred_allocation_available: true };
        let f = Fake::start(&sockets, "fake.sock", "example.com/fake", &[("dev-0", "/dev/null"), ("dev-1", "/dev/zero"), ("dev-2", "/dev/full")], opts, true).unwrap();
        // Refused registrations, as kubelet refuses them.
        let bad = |r: RegisterRequest| m.register(r).unwrap_err();
        let ok = RegisterRequest { version: VERSION.into(), endpoint: "fake.sock".into(), resource_name: "example.com/fake".into(), options: opts };
        assert!(bad(RegisterRequest { version: "v1alpha".into(), ..ok.clone() }).contains("not supported"));
        assert!(bad(RegisterRequest { resource_name: "cpu".into(), ..ok.clone() }).contains("invalid"));
        assert!(bad(RegisterRequest { endpoint: "../x.sock".into(), ..ok.clone() }).contains("endpoint"));
        // Through the socket, as a plugin registers.
        f.register().unwrap();
        wait("3 healthy devices", || m.capacity() == [("example.com/fake".to_string(), 3, 3)]);
        f.set_health("dev-2", false);
        wait("dev-2 unhealthy", || m.capacity() == [("example.com/fake".to_string(), 3, 2)]);

        // Two pods of one device: the plugin's preference (the last available) first.
        m.admit(&pod("p1", &[("main", 1)], &[])).unwrap();
        assert_eq!(m.allocations("p1", "main")["example.com/fake"].ids, ["dev-1"]);
        m.admit(&pod("p1", &[("main", 1)], &[])).unwrap(); // again: the same
        assert_eq!(m.allocations("p1", "main")["example.com/fake"].ids, ["dev-1"]);
        m.admit(&pod("p2", &[("main", 1)], &[])).unwrap();
        assert_eq!(m.allocations("p2", "main")["example.com/fake"].ids, ["dev-0"]);
        // A third: none left (dev-2 is unhealthy); refused for good.
        let e = m.admit(&pod("p3", &[("main", 1)], &[])).unwrap_err();
        assert_eq!(e, "Allocate failed due to requested number of devices unavailable for example.com/fake. Requested: 1, Available: 0, which is unexpected");
        assert!(m.allocations("p3", "main").is_empty());
        // A pod asking nothing of a plugin is left alone.
        m.admit(&json!({"metadata": {"uid": "p4"}, "spec": {"containers": [{"name": "c", "resources": {"limits": {"other.com/x": "1"}}}]}})).unwrap();

        let (edits, names) = m.edits("p1", "main");
        assert_eq!(edits.env, ["FAKE_DEVICES=dev-1"]);
        assert_eq!(edits.device_nodes[0].path, "/dev/fake-dev-1");
        assert_eq!(names, ["example.com/fake=dev-1"]);
        m.pre_start("p1", "main").unwrap();
        let h = m.health("p1", "main").unwrap();
        assert_eq!(h, json!([{"name": "example.com/fake", "resources": [{"resourceID": "dev-1", "health": "Healthy"}]}]));

        // The deletion of p2 frees dev-0 for p3, once its refusal is forgotten (a new pod).
        m.release("p2");
        m.admit(&pod("p5", &[("main", 1)], &[])).unwrap();
        assert_eq!(m.allocations("p5", "main")["example.com/fake"].ids, ["dev-0"]);
        m.release("p5");
        // An init container's device is taken again by the container after it.
        m.admit(&pod("p6", &[("main", 1)], &[("init", 1)])).unwrap();
        assert_eq!(m.allocations("p6", "init")["example.com/fake"].ids, m.allocations("p6", "main")["example.com/fake"].ids);
        m.release("p6");
        let calls = lock(&f.calls).clone();
        for c in ["GetDevicePluginOptions", "ListAndWatch", "GetPreferredAllocation", "Allocate", "PreStartContainer"] {
            assert!(calls.iter().any(|x| x == c), "{c} not called: {calls:?}");
        }

        // A restart of kib: the allocations come back from the checkpoint; the plugin
        // registers again once kubelet.sock is made anew.
        m.stop();
        drop(m);
        let m = Manager::new(&sockets, &state).unwrap();
        assert_eq!(m.allocations("p1", "main")["example.com/fake"].ids, ["dev-1"]);
        assert_eq!(m.capacity(), [("example.com/fake".to_string(), 0, 0)]);
        let e = m.admit(&pod("p7", &[("main", 1)], &[])).unwrap_err();
        assert!(e.contains("cannot allocate unregistered device example.com/fake"), "{e}");
        m.release("p7");
        f.register().unwrap();
        wait("the devices again", || m.capacity() == [("example.com/fake".to_string(), 3, 2)]);
        m.admit(&pod("p8", &[("main", 1)], &[])).unwrap();
        assert_eq!(m.allocations("p8", "main")["example.com/fake"].ids, ["dev-0"]);
        let keep: HashSet<String> = ["p8".to_string()].into();
        m.retain(&keep);
        assert!(m.allocations("p1", "main").is_empty());

        // The plugin goes away: nothing allocatable, its capacity kept for the grace.
        f.stop();
        wait("no device allocatable", || m.capacity() == [("example.com/fake".to_string(), 3, 0)]);
        // The state shows just before its change is counted.
        wait("nothing more to say", || {
            let seen = *lock(&m.changes);
            m.wait_change(seen, Duration::from_millis(10)) == seen
        });
        m.stop();
        let _ = std::fs::remove_dir_all(&base);
    }
}
