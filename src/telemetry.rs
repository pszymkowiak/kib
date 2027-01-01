//! Usage telemetry: how kib is used, never what it runs. Once a day (and once at the first
//! start) one event goes to PostHog's US capture endpoint: an anonymous installation id, the
//! version, the role, the system and environment (OS, kernel major.minor, virtualization,
//! cloud, install method), the kind of hardware, cluster sizes and shapes in ranges, the features pods use as
//! shares, public projects and images by well-known name, API clients by family, gaps,
//! latencies and counters since the last report; and once per milestone (first pod running,
//! ...) a `kib_milestone` event. Every key and value sent is a count, a range, a boolean, a
//! percentile, or comes from a fixed list in this file (kinds, verbs, reasons, buckets,
//! well-known projects, images, plugins, drivers): nothing a user named or wrote (objects,
//! namespaces, private images, registries, CRD groups, hosts, addresses, labels' values,
//! messages, paths, User-Agents) can reach the payload. TELEMETRY.md lists every field. On
//! by default. `kib telemetry off` stops it for good, the kib running included; so do
//! `telemetry: off` in the configuration, --telemetry off, DO_NOT_TRACK=1 and KIB_TELEMETRY=0:
//! an off wins wherever it is said.
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicU8, Ordering::Relaxed};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

/// The PostHog project's key, given at build time (KIB_TELEMETRY_KEY, a secret of the release
/// workflow): it is not in the source. Without it the build sends nothing; `telemetry-key` in
/// the configuration, for testing, stands in for it.
pub const KEY: &str = match option_env!("KIB_TELEMETRY_KEY") {
    Some(key) => key,
    None => "",
};
/// PostHog's capture endpoint (US cloud).
pub const ENDPOINT: &str = "https://us.i.posthog.com/i/v0/e/";
pub const DOC: &str = "https://github.com/pszymkowiak/kib/blob/main/TELEMETRY.md";
/// The packaged configuration files, which `kib telemetry on|off` changes when given none.
pub const CONFIGS: [&str; 2] = ["/etc/kib/kib.toon", "/etc/kib/node.toon"];
/// The choice `kib cluster create` and `kib telemetry` give a cluster's containers, which have
/// the cluster's own directory here.
const CONTAINER_CHOICE: &str = "/etc/kib/telemetry";
const DAY: i64 = 86_400;
/// How often a daemon writes its counters down (they outlive a restart) and checks whether
/// a report is due.
const FLUSH: Duration = Duration::from_secs(300);
const TIMEOUT: Duration = Duration::from_secs(5);

/// Whether telemetry is on, why not, and where it goes.
#[derive(Clone, Debug, PartialEq)]
pub struct Settings {
    pub on: bool,
    /// Why it is off ("" when on).
    pub why: String,
    pub key: String,
    pub endpoint: String,
}

fn says_off(v: &str) -> bool {
    matches!(v.trim().to_ascii_lowercase().as_str(), "off" | "false" | "0" | "no" | "disabled" | "none")
}

/// The settings from the flag (or configuration key) `telemetry`, `telemetry-key` and
/// `telemetry-endpoint`, and the environment: DO_NOT_TRACK (any value but empty or 0) or
/// KIB_TELEMETRY=0 turn it off, whatever the configuration says.
pub fn settings(flag: Option<&str>, key: Option<&str>, endpoint: Option<&str>, env: &dyn Fn(&str) -> Option<String>) -> Settings {
    let dnt = env("DO_NOT_TRACK").is_some_and(|v| !matches!(v.trim(), "" | "0" | "false"));
    let why = if dnt {
        "DO_NOT_TRACK is set".to_string()
    } else if env("KIB_TELEMETRY").is_some_and(|v| says_off(&v)) {
        "KIB_TELEMETRY=0 is set".to_string()
    } else if flag.is_some_and(says_off) {
        "set off in the configuration or by --telemetry".to_string()
    } else {
        String::new()
    };
    Settings {
        on: why.is_empty(),
        why,
        key: key.filter(|k| !k.is_empty()).unwrap_or(KEY).to_string(),
        endpoint: endpoint.filter(|e| !e.is_empty()).unwrap_or(ENDPOINT).to_string(),
    }
}

impl Settings {
    /// These settings, off when a choice kept says so (`kept_off`).
    pub fn unless(mut self, kept: Option<String>) -> Settings {
        if let Some(why) = kept.filter(|_| self.on) {
            self.on = false;
            self.why = why;
        }
        self
    }
}

/// Whether a configuration says `telemetry: off` (at its top level, not commented out).
fn off_in_config(text: &str) -> bool {
    text.lines().filter_map(|l| l.strip_prefix("telemetry:")).any(|v| says_off(v.trim().trim_matches('"')))
}

/// The file given to --config, when this kib was given one: read again before each report.
static CONFIG: OnceLock<PathBuf> = OnceLock::new();

pub fn config_file(f: &str) {
    let _ = CONFIG.set(PathBuf::from(f));
}

/// Where telemetry was turned off for good, if it was: in the configuration of this kib or of
/// those the packages set up here, by `kib telemetry off` for this user, or for the cluster
/// this container is a node of.
pub fn kept_off() -> Option<String> {
    let off = |f: &Path, is_off: fn(&str) -> bool| std::fs::read_to_string(f).is_ok_and(|t| is_off(&t)).then(|| format!("off in {}", f.display()));
    CONFIG.get().map(PathBuf::as_path).into_iter().chain(CONFIGS.iter().map(Path::new)).find_map(|f| off(f, off_in_config))
        .or_else(|| off(Path::new(CONTAINER_CHOICE), says_off))
        .or_else(|| off(&crate::cluster::telemetry_file(), says_off))
}

/// Whether a command run here, now, would report.
pub fn on_here() -> bool {
    settings(None, None, None, &|k| std::env::var(k).ok()).unless(kept_off()).on
}

// What is counted, and the only names a counter may have.

/// Counters without a name part.
const SCALARS: &[&str] = &["pod_starts", "container_restarts", "oom_kills", "image_pulls", "image_pull_bytes", "checkpoints", "checkpoint_restores",
    "restarts", "adopted_pods", "node_not_ready"];
/// The API's verbs, as kube-apiserver's metrics name them.
const VERBS: &[&str] = &["GET", "LIST", "WATCH", "POST", "PUT", "APPLY", "PATCH", "DELETE", "CONNECT", "OTHER"];
/// kib's commands a user runs.
const COMMANDS: &[&str] = &["apply", "convert", "tui", "pull", "telemetry", "version"];
/// Failures by category: the reasons kubelet and kib give them, never their messages.
const ERRORS: &[&str] = &["ErrImagePull", "ImagePullBackOff", "CreateContainerConfigError", "CreateContainerError", "RunContainerError",
    "CrashLoopBackOff", "FailedCreatePodSandBox", "FailedUnMount", "FailedPostStartHook", "Unhealthy", "UnexpectedAdmissionError",
    "CNIFailure", "CSIFailure"];
/// Duration buckets, for pod starts and image pulls.
const DURATIONS: &[(f64, &str)] = &[(1.0, "<1s"), (5.0, "1-5s"), (15.0, "5-15s"), (60.0, "15-60s"), (300.0, "1-5m"), (f64::INFINITY, "5m+")];
const FORMATS: &[&str] = &["json", "yaml", "toml", "toon"];
/// Well-known CNI plugins; any other is "other".
const CNIS: &[&str] = &["calico", "cilium", "cilium-cni", "flannel", "weave-net", "weave", "bridge", "ptp", "macvlan", "ipvlan", "kube-ovn",
    "antrea", "canal", "multus", "multus-shim", "kindnet", "aws-cni", "azure-vnet", "gke", "ovn-k8s-cni-overlay", "loopback"];
/// Well-known public CSI drivers; any other is "other".
const CSIS: &[&str] = &["driver.longhorn.io", "hostpath.csi.k8s.io", "nfs.csi.k8s.io", "smb.csi.k8s.io", "rook-ceph.rbd.csi.ceph.com",
    "rook-ceph.cephfs.csi.ceph.com", "rbd.csi.ceph.com", "cephfs.csi.ceph.com", "ebs.csi.aws.com", "efs.csi.aws.com",
    "pd.csi.storage.gke.io", "disk.csi.azure.com", "file.csi.azure.com", "csi.vsphere.vmware.com", "local.csi.openebs.io",
    "zfs.csi.openebs.io", "cstor.csi.openebs.io", "rancher.io/local-path", "secrets-store.csi.k8s.io", "csi.trident.netapp.io",
    "democratic-csi", "topolvm.io", "linstor.csi.linbit.com", "csi.hetzner.cloud", "dobs.csi.digitalocean.com", "seaweedfs-csi-driver",
    "juicefs.csi.juicefs.com", "csi.juicefs.com", "org.democratic-csi.nfs", "org.democratic-csi.iscsi"];
/// Well-known distributions (/etc/os-release's ID); any other is "other".
const OSES: &[&str] = &["debian", "ubuntu", "fedora", "rhel", "centos", "rocky", "almalinux", "alpine", "arch", "opensuse-leap",
    "opensuse-tumbleweed", "sles", "nixos", "talos", "flatcar", "amzn", "raspbian", "linuxmint", "pop", "gentoo", "ol", "photon", "void"];

/// The nodes' architectures, as Kubernetes names them.
const ARCHS: &[&str] = &["amd64", "arm64", "arm", "riscv64"];

fn kind_ok(kind: &str) -> bool {
    matches!(kind, "custom" | "other" | "nonresource") || crate::obj::RES.iter().any(|r| r.kind == kind)
}

/// Whether a counter's name is one of those this file makes: the check every counter passes,
/// in memory and read back from disk alike.
fn allowed(k: &str) -> bool {
    if SCALARS.contains(&k) {
        return true;
    }
    let Some((cat, rest)) = k.split_once('.') else { return false };
    match cat {
        "api" => rest.split_once('.').is_some_and(|(v, kind)| VERBS.contains(&v) && kind_ok(kind)),
        "command" => COMMANDS.contains(&rest),
        "error" => ERRORS.contains(&rest),
        "pod_start" | "image_pull_time" => DURATIONS.iter().any(|(_, b)| *b == rest),
        "format" => rest.split_once('.').is_some_and(|(op, f)| matches!(op, "read" | "write") && FORMATS.contains(&f)),
        "lat" => rest.split_once('.').is_some_and(|(h, b)| (0..HISTS).any(|i| hist_name(i) == h) && b.parse::<usize>().is_ok_and(|n| n < NB && n.to_string() == b)),
        "client" => match rest.split_once('.') {
            None => CLIENTS.contains(&rest),
            Some((fam, ver)) => matches!(fam, "kubectl" | "helm") && ver.split_once('.').is_some_and(|(a, b)| small_number(a) && small_number(b)),
        },
        "gap" => {
            let mut it = rest.splitn(3, '.');
            matches!(it.next(), Some("404" | "405" | "501")) && it.next().is_some_and(|v| VERBS.contains(&v)) && it.next().is_some_and(gvr_ok)
        }
        "unknown_fields" => matches!(rest, "strict" | "warn"),
        "unsupported" => UNSUPPORTED.contains(&rest),
        "panic" => rest == "other" || site_ok(rest),
        "eviction" => EVICTIONS.contains(&rest),
        "probe_failure" => PROBES.contains(&rest),
        _ => false,
    }
}

/// An API request's counter: its verb, and the kind of a built-in resource by name; CRDs'
/// and aggregated APIs' kinds are "custom".
pub fn api_key(verb: &str, group: &str, resource: &str) -> String {
    let verb = if VERBS.contains(&verb) { verb } else { "OTHER" };
    let kind = if resource.is_empty() {
        "nonresource"
    } else {
        match crate::obj::RES.iter().find(|r| r.group == group && r.name == resource) {
            Some(r) => r.kind,
            None if group.is_empty() || group.ends_with(".k8s.io") || !group.contains('.') => "other",
            None => "custom",
        }
    };
    format!("api.{verb}.{kind}")
}

fn duration_bucket(d: Duration) -> &'static str {
    let s = d.as_secs_f64();
    DURATIONS.iter().find(|(top, _)| s < *top).map_or("5m+", |(_, b)| b)
}

/// A count in a range: 0, 1-10, 11-100, 101-1000, ...
pub fn range(n: u64) -> String {
    if n == 0 {
        return "0".into();
    }
    let mut top = 10u64;
    while n > top && top < 1_000_000_000 {
        top *= 10;
    }
    if n > top {
        return format!("{}+", top + 1);
    }
    format!("{}-{top}", if top == 10 { 1 } else { top / 10 + 1 })
}

/// Bytes in a range: under 10 MB, 10-100 MB, ...
fn bytes_range(b: u64) -> &'static str {
    const MB: u64 = 1 << 20;
    match b {
        0 => "0",
        b if b < 10 * MB => "<10MB",
        b if b < 100 * MB => "10-100MB",
        b if b < 1024 * MB => "100MB-1GB",
        b if b < 10 * 1024 * MB => "1-10GB",
        b if b < 100 * 1024 * MB => "10-100GB",
        _ => "100GB+",
    }
}

fn memory_range(b: u64) -> &'static str {
    const MB: u64 = 1 << 20;
    match b {
        b if b < 50 * MB => "<50MB",
        b if b < 100 * MB => "50-100MB",
        b if b < 250 * MB => "100-250MB",
        b if b < 500 * MB => "250-500MB",
        b if b < 1024 * MB => "500MB-1GB",
        b if b < 4096 * MB => "1-4GB",
        b if b < 16384 * MB => "4-16GB",
        b if b < 65536 * MB => "16-64GB",
        b if b < 262_144 * MB => "64-256GB",
        b if b < 1_048_576 * MB => "256GB-1TB",
        _ => "1TB+",
    }
}

/// The CNI plugin of a network configuration (its first plugin's type), if well known.
pub fn cni_name(conflist: &Value) -> &'static str {
    let t = conflist["plugins"][0]["type"].as_str().or_else(|| conflist["type"].as_str()).unwrap_or("");
    CNIS.iter().find(|c| **c == t).copied().unwrap_or("other")
}

/// A CSI driver's name, if a well-known public driver.
pub fn csi_name(driver: &str) -> &'static str {
    CSIS.iter().find(|c| **c == driver).copied().unwrap_or("other")
}

/// Whether telemetry counts (on, with somewhere to keep its state).
pub fn active() -> bool {
    MODE.load(Relaxed) != OFF
}

pub fn format_label(f: crate::formats::Format) -> &'static str {
    format_name(f)
}

fn format_name(f: crate::formats::Format) -> &'static str {
    use crate::formats::Format;
    match f {
        Format::Json => "json",
        Format::Yaml => "yaml",
        Format::Toml => "toml",
        Format::Toon => "toon",
    }
}

// The lists that name what a report may: client programs, API groups and resources, public
// projects and images, kib's refusals, evictions and probes. A name not in them is "other".

/// Client programs, by the start of their User-Agent; `client-go` is any other program built
/// on Kubernetes' Go client.
const CLIENTS: &[&str] = &["kubectl", "helm", "kib", "argocd", "flux", "terraform", "pulumi", "k9s", "lens", "headlamp", "kustomize",
    "kubelet", "client-go", "python", "java", "browser", "curl", "other"];
/// Flux's controllers, which name themselves.
const FLUX: &[&str] = &["flux", "source-controller", "kustomize-controller", "helm-controller", "notification-controller",
    "image-reflector-controller", "image-automation-controller"];
/// Groups of Kubernetes' own APIs that kib's table does not list (older, aggregated, internal).
const EXTRA_GROUPS: &[&str] = &["extensions", "metrics.k8s.io", "custom.metrics.k8s.io", "external.metrics.k8s.io", "apidiscovery.k8s.io",
    "internal.apiserver.k8s.io", "settings.k8s.io", "imagepolicy.k8s.io"];
/// Resources of Kubernetes' own APIs that kib's table does not list.
const EXTRA_RESOURCES: &[&str] = &["bindings", "storageversions", "leasecandidates", "workloads", "podgroups", "podschedulingcontexts",
    "resourceclaimparameters", "resourceclassparameters", "resourceclasses", "podsecuritypolicies", "podpresets", "nodemetrics", "podmetrics"];
/// Public open-source projects, by the API group (or its suffix) of their CRDs. The longest
/// suffix wins: kueue.x-k8s.io is kueue, cluster.x-k8s.io cluster-api.
const PROJECTS: &[(&str, &str)] = &[
    ("cert-manager.io", "cert-manager"), ("argoproj.io", "argo"), ("monitoring.coreos.com", "prometheus-operator"), ("kyverno.io", "kyverno"),
    ("keda.sh", "keda"), ("external-secrets.io", "external-secrets"), ("cnpg.io", "cloudnative-pg"), ("longhorn.io", "longhorn"),
    ("traefik.io", "traefik"), ("traefik.containo.us", "traefik"), ("gateway.networking.k8s.io", "gateway-api"), ("gateway.networking.x-k8s.io", "gateway-api"),
    ("cilium.io", "cilium"), ("projectcalico.org", "calico"), ("tigera.io", "calico"), ("velero.io", "velero"), ("toolkit.fluxcd.io", "flux"),
    ("istio.io", "istio"), ("linkerd.io", "linkerd"), ("tekton.dev", "tekton"), ("knative.dev", "knative"), ("kubevirt.io", "kubevirt"),
    ("snapshot.storage.k8s.io", "external-snapshotter"), ("metallb.io", "metallb"), ("k8s.nginx.org", "nginx-ingress"), ("rook.io", "rook"),
    ("min.io", "minio"), ("jaegertracing.io", "jaeger"), ("opentelemetry.io", "opentelemetry-operator"), ("grafana.integreatly.org", "grafana-operator"),
    ("monitoring.grafana.com", "grafana-agent"), ("loki.grafana.com", "loki-operator"), ("kube-logging.dev", "logging-operator"),
    ("banzaicloud.io", "logging-operator"), ("bitnami.com", "sealed-secrets"), ("k8s.mariadb.com", "mariadb-operator"), ("percona.com", "percona"),
    ("rabbitmq.com", "rabbitmq"), ("strimzi.io", "strimzi"), ("k8s.elastic.co", "eck"), ("crossplane.io", "crossplane"),
    ("cluster.x-k8s.io", "cluster-api"), ("kueue.x-k8s.io", "kueue"), ("kubeflow.org", "kubeflow"), ("ray.io", "kuberay"), ("nvidia.com", "nvidia"),
    ("gatekeeper.sh", "gatekeeper"), ("aquasecurity.github.io", "trivy-operator"), ("openebs.io", "openebs"), ("apisix.apache.org", "apisix"),
    ("konghq.com", "kong"), ("projectcontour.io", "contour"), ("externaldns.k8s.io", "external-dns"), ("karpenter.sh", "karpenter"),
    ("autoscaling.k8s.io", "vertical-pod-autoscaler"), ("cattle.io", "rancher"), ("dapr.io", "dapr"), ("acid.zalan.do", "zalando-postgres-operator"),
    ("victoriametrics.com", "victoriametrics"),
];
/// Well-known public images, by repository as `docker pull` names it (Docker Hub's official
/// images without library/); any other image is counted by its registry only.
const PUBLIC_IMAGES: &[&str] = &["nginx", "postgres", "redis", "mysql", "mariadb", "mongo", "rabbitmq", "busybox", "alpine", "debian", "ubuntu",
    "python", "node", "golang", "httpd", "memcached", "traefik", "haproxy", "caddy", "registry", "consul", "elasticsearch", "kibana",
    "wordpress", "nextcloud", "influxdb", "telegraf", "eclipse-mosquitto", "eclipse-temurin", "openjdk", "php", "ruby", "fedora",
    "amazonlinux", "rust", "bash", "grafana/grafana", "grafana/loki", "grafana/promtail", "grafana/alloy", "prom/prometheus",
    "prom/alertmanager", "prom/node-exporter", "bitnami/postgresql", "bitnami/redis", "bitnami/kubectl", "hashicorp/vault",
    "minio/minio", "portainer/portainer-ce", "jenkins/jenkins", "gitea/gitea", "homeassistant/home-assistant", "pihole/pihole",
    "nicolaka/netshoot", "curlimages/curl", "calico/node", "calico/cni", "calico/kube-controllers", "longhornio/longhorn-manager",
    "rancher/local-path-provisioner", "kiwigrid/k8s-sidecar", "registry.k8s.io/pause", "registry.k8s.io/coredns/coredns",
    "registry.k8s.io/ingress-nginx/controller", "registry.k8s.io/metrics-server/metrics-server",
    "registry.k8s.io/kube-state-metrics/kube-state-metrics", "quay.io/prometheus/prometheus", "quay.io/prometheus/node-exporter",
    "quay.io/prometheus/alertmanager", "quay.io/prometheus-operator/prometheus-operator", "quay.io/prometheus-operator/prometheus-config-reloader",
    "quay.io/jetstack/cert-manager-controller", "quay.io/argoproj/argocd", "quay.io/cilium/cilium", "quay.io/calico/node",
    "quay.io/metallb/controller", "quay.io/metallb/speaker", "ghcr.io/fluxcd/source-controller", "ghcr.io/fluxcd/kustomize-controller",
    "ghcr.io/fluxcd/helm-controller", "ghcr.io/cloudnative-pg/postgresql", "ghcr.io/cloudnative-pg/cloudnative-pg"];
/// Registries, as classes: anything not public and well known is `private`.
const REGISTRIES: &[&str] = &["docker_library", "docker_hub", "ghcr", "quay", "registry_k8s", "gcr", "ecr_public", "mcr", "private"];
/// What kib refused as not supported (by kib, not by Kubernetes).
const UNSUPPORTED: &[&str] = &["block_volume", "layer_type", "protobuf_kind", "table_conversion", "patch_type", "eviction_multiple_pdbs",
    "device_plugin_version", "pv_awsElasticBlockStore", "pv_azureDisk", "pv_azureFile", "pv_cephfs", "pv_cinder", "pv_fc", "pv_flexVolume",
    "pv_flocker", "pv_gcePersistentDisk", "pv_glusterfs", "pv_iscsi", "pv_photonPersistentDisk", "pv_portworxVolume", "pv_quobyte", "pv_rbd",
    "pv_scaleIO", "pv_storageos", "pv_vsphereVolume", "pv_other"];
/// Why pods were evicted: preempted by the scheduler, a NoExecute taint, their node unreachable
/// for 5 minutes, the eviction API.
const EVICTIONS: &[&str] = &["preemption", "taint", "node_unreachable", "api"];
const PROBES: &[&str] = &["liveness", "readiness", "startup"];
/// Milestones, each sent once (a `kib_milestone` event) the first time a server sees it.
const MILESTONES: &[&str] = &["first_pod_running", "first_deployment", "first_helm_release", "first_crd", "first_multi_node"];

fn small_number(s: &str) -> bool {
    !s.is_empty() && s.len() <= 3 && s.bytes().all(|b| b.is_ascii_digit())
}

/// The client program of a User-Agent: an index in CLIENTS, and major.minor for kubectl and
/// helm. Nothing else of the header is kept.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Agent(u8, u16, u16);

impl Default for Agent {
    fn default() -> Agent {
        Agent((CLIENTS.len() - 1) as u8, 0, 0)
    }
}

impl Agent {
    fn name(self) -> &'static str {
        CLIENTS.get(self.0 as usize).copied().unwrap_or("other")
    }
}

/// "v1.35.0" or "3.16.2": 1 35, 3 16.
fn major_minor(v: &str) -> (u16, u16) {
    let mut it = v.trim_start_matches(['v', 'V']).split(['.', '+', '-', ' ']).map(|p| p.parse::<u16>().ok().filter(|n| *n < 1000));
    match (it.next().flatten(), it.next().flatten()) {
        (Some(a), Some(b)) => (a, b),
        _ => (0, 0),
    }
}

/// The client of a request, from its User-Agent (only while telemetry is on).
pub fn agent(ua: &str) -> Agent {
    if MODE.load(Relaxed) == OFF {
        return Agent::default();
    }
    agent_of(ua)
}

fn agent_of(ua: &str) -> Agent {
    let lower = ua.trim().to_ascii_lowercase();
    let product = lower.split(['/', ' ']).next().unwrap_or("");
    let after = |p: &str| lower.strip_prefix(p).and_then(|r| r.strip_prefix('/')).map_or((0, 0), major_minor);
    let fam = match product {
        "kubectl" => return Agent(0, after("kubectl").0, after("kubectl").1),
        "helm" => return Agent(1, after("helm").0, after("helm").1),
        p if p == "kib" || p.starts_with("kib-") => "kib",
        p if p.starts_with("argocd") => "argocd",
        p if FLUX.contains(&p) => "flux",
        _ if lower.contains("terraform") => "terraform",
        _ if lower.contains("pulumi") => "pulumi",
        "k9s" => "k9s",
        p if p.starts_with("lens") || p.starts_with("openlens") || p.starts_with("freelens") => "lens",
        _ if lower.contains("headlamp") => "headlamp",
        "kustomize" => "kustomize",
        "kubelet" => "kubelet",
        "curl" => "curl",
        "mozilla" => "browser",
        _ if lower.contains("python") => "python",
        _ if lower.contains("java") || lower.contains("okhttp") || lower.contains("fabric8") => "java",
        _ if lower.contains(" kubernetes/") || lower.contains("go-http-client") => "client-go",
        _ => "other",
    };
    Agent(CLIENTS.iter().position(|c| *c == fam).unwrap_or(CLIENTS.len() - 1) as u8, 0, 0)
}

/// Whether an API group is one of Kubernetes' own.
fn builtin_group(g: &str) -> bool {
    !g.is_empty() && (crate::obj::RES.iter().any(|r| r.group == g) || EXTRA_GROUPS.contains(&g))
}

fn builtin_resource(r: &str) -> bool {
    crate::obj::RES.iter().any(|x| x.name == r) || EXTRA_RESOURCES.contains(&r)
}

/// The public project whose CRDs are of this group, if well known.
pub fn crd_project(group: &str) -> Option<&'static str> {
    PROJECTS.iter().filter(|(suffix, _)| group == *suffix || group.strip_suffix(suffix).is_some_and(|p| p.ends_with('.')))
        .max_by_key(|(suffix, _)| suffix.len()).map(|(_, name)| *name)
}

/// v1, v2beta1, v1alpha3.
fn version_ok(v: &str) -> bool {
    let Some(rest) = v.strip_prefix('v') else { return false };
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    let (n, tail) = rest.split_at(digits);
    (1..=2).contains(&n.len()) && match tail.strip_prefix("alpha").or_else(|| tail.strip_prefix("beta")) {
        None => tail.is_empty(),
        Some(m) => (1..=2).contains(&m.len()) && m.bytes().all(|b| b.is_ascii_digit()),
    }
}

/// A path kib did not serve, as group/version/resource: Kubernetes' own groups and resources
/// by name, a well-known project's CRDs by the project's name (resource `custom`), anything
/// else `other`; `-` for none (a group's discovery).
fn gap_gvr(group: &str, version: &str, resource: &str) -> String {
    let res = |r: &str| if r.is_empty() { "-" } else if builtin_resource(r) { r } else { "other" }.to_string();
    let (g, r) = if group.is_empty() {
        ("core".to_string(), res(resource))
    } else if builtin_group(group) {
        (group.to_string(), res(resource))
    } else if let Some(p) = crd_project(group) {
        (p.to_string(), if resource.is_empty() { "-" } else { "custom" }.to_string())
    } else {
        return "other/-/-".into();
    };
    let v = if version.is_empty() { "-" } else if version_ok(version) { version } else { "other" };
    format!("{g}/{v}/{r}")
}

fn gvr_ok(s: &str) -> bool {
    let p: Vec<&str> = s.split('/').collect();
    let [g, v, r] = p.as_slice() else { return false };
    if *g == "other" {
        return *v == "-" && *r == "-";
    }
    (*g == "core" || builtin_group(g) || PROJECTS.iter().any(|(_, n)| n == g))
        && (matches!(*v, "-" | "other") || version_ok(v))
        && (matches!(*r, "-" | "other" | "custom") || builtin_resource(r))
}

/// Whether kib serves this group, version and resource (resource "": the group's version).
fn served(group: &str, version: &str, resource: &str) -> bool {
    let ok = |r: &crate::obj::Res| r.group == group && r.version == version && (resource.is_empty() || r.name == resource);
    (group.is_empty() && version.is_empty()) || crate::obj::RES.iter().any(ok) || crate::obj::custom().iter().any(ok) || crate::aggr::target(group, version).is_some()
}

/// A panic's place in kib's own source (src/rt.rs:123); any other (a library's, whose path
/// may name the builder's home) is "other".
fn panic_site(file: &str, line: u32) -> String {
    let s = format!("{file}:{line}");
    if site_ok(&s) { s } else { "other".into() }
}

fn site_ok(s: &str) -> bool {
    let Some((file, line)) = s.rsplit_once(':') else { return false };
    let Some(path) = file.strip_prefix("src/").and_then(|f| f.strip_suffix(".rs")) else { return false };
    !path.is_empty() && path.len() < 40 && path.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'/')
        && !line.is_empty() && line.len() <= 6 && line.bytes().all(|b| b.is_ascii_digit())
}

/// An image's registry class, its repository if a well-known public one, and how it is
/// pinned (`latest` for no tag or latest, `tag`, `digest`).
fn image_class(image: &str) -> (&'static str, Option<&'static str>, &'static str) {
    let (name, digest) = match image.split_once('@') {
        Some((n, _)) => (n, true),
        None => (image, false),
    };
    let slash = name.rfind('/').map_or(0, |i| i + 1);
    let (repo, tag) = match name[slash..].rsplit_once(':') {
        Some((_, t)) => (&name[..slash + name[slash..].len() - t.len() - 1], Some(t)),
        None => (name, None),
    };
    let pin = if digest { "digest" } else if tag.is_none_or(|t| t == "latest") { "latest" } else { "tag" };
    let (registry, path) = match repo.split_once('/') {
        Some((r, p)) if r.contains('.') || r.contains(':') || r == "localhost" => (r, p),
        _ => ("docker.io", repo),
    };
    let docker = matches!(registry, "docker.io" | "index.docker.io" | "registry-1.docker.io");
    let path = if docker { path.strip_prefix("library/").unwrap_or(path) } else { path };
    let class = match registry {
        _ if docker && !path.contains('/') => "docker_library",
        _ if docker => "docker_hub",
        "ghcr.io" => "ghcr",
        "quay.io" => "quay",
        "registry.k8s.io" | "k8s.gcr.io" => "registry_k8s",
        r if r == "gcr.io" || r.ends_with(".gcr.io") || r.ends_with("-docker.pkg.dev") => "gcr",
        "public.ecr.aws" => "ecr_public",
        "mcr.microsoft.com" => "mcr",
        _ => "private",
    };
    let public = match class {
        "private" => None,
        _ if docker => PUBLIC_IMAGES.iter().find(|p| **p == path).copied(),
        _ => PUBLIC_IMAGES.iter().find(|p| p.strip_prefix(registry).and_then(|x| x.strip_prefix('/')) == Some(path)).copied(),
    };
    (class, public, pin)
}

// Latencies, in buckets of milliseconds: API requests by verb, scheduling (a pod's creation to
// its binding) and pod starts. Counted without a lock (per request), into counters when written down.
const HIST: &[u64] = &[1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10_000, 30_000, 60_000, 300_000];
/// The buckets, the last for what is over 5 minutes (reported as 600000).
const NB: usize = 17;
const HISTS: usize = 12;
const _: () = assert!(NB == HIST.len() + 1 && HISTS == VERBS.len() + 2);
#[allow(clippy::declare_interior_mutable_const)]
const ZERO: AtomicU64 = AtomicU64::new(0);
#[allow(clippy::declare_interior_mutable_const)]
const ROW: [AtomicU64; NB] = [ZERO; NB];
static LAT: [[AtomicU64; NB]; HISTS] = [ROW; HISTS];
const SCHEDULE: usize = HISTS - 2;
const POD_START: usize = HISTS - 1;
static CLIENT_N: [AtomicU64; 18] = [ZERO; 18];
const _: () = assert!(CLIENTS.len() == 18);
/// Watches open now.
static WATCHES: AtomicI64 = AtomicI64::new(0);

fn hist_name(i: usize) -> &'static str {
    match i {
        SCHEDULE => "schedule",
        POD_START => "pod_start",
        _ => VERBS.get(i).copied().unwrap_or("OTHER"),
    }
}

fn observe(h: usize, d: Duration) {
    if MODE.load(Relaxed) == OFF {
        return;
    }
    let ms = d.as_millis() as u64;
    let b = HIST.iter().position(|t| ms <= *t).unwrap_or(HIST.len());
    LAT[h][b].fetch_add(1, Relaxed);
}

/// The 50th, 95th and 99th percentiles of a histogram: each the top of the bucket it falls in.
fn percentiles(counts: &BTreeMap<String, u64>, name: &str, qs: &[u64]) -> Option<Map<String, Value>> {
    let b: Vec<u64> = (0..NB).map(|i| counts.get(&format!("lat.{name}.{i}")).copied().unwrap_or(0)).collect();
    let total: u64 = b.iter().sum();
    if total == 0 {
        return None;
    }
    let mut m = Map::new();
    for q in qs {
        let want = (total * q).div_ceil(100).max(1);
        let mut acc = 0;
        let i = b.iter().position(|n| {
            acc += n;
            acc >= want
        }).unwrap_or(NB - 1);
        m.insert(format!("p{q}"), json!(HIST.get(i).copied().unwrap_or(600_000)));
    }
    m.insert("count".into(), json!(total));
    Some(m)
}

/// A watch being served, counted while it lasts.
pub struct Watching(bool);

pub fn watching() -> Watching {
    let on = MODE.load(Relaxed) != OFF;
    if on {
        WATCHES.fetch_add(1, Relaxed);
    }
    Watching(on)
}

impl Drop for Watching {
    fn drop(&mut self) {
        if self.0 {
            WATCHES.fetch_sub(1, Relaxed);
        }
    }
}

// Where counts go: nowhere (off), memory (a daemon, written down every few minutes), or
// straight to the counts file (a command, which may end any time).

const OFF: u8 = 0;
const MEMORY: u8 = 1;
const FILE: u8 = 2;
static MODE: AtomicU8 = AtomicU8::new(OFF);
static COUNTS: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());
static DIR: OnceLock<PathBuf> = OnceLock::new();
static ROLE: OnceLock<&'static str> = OnceLock::new();
/// The roles whose state a directory may hold, each its own: kib server and kib node of one
/// host share /var/lib/kib (and the installation id) but report apart.
const ROLES: &[&str] = &["server", "node", "serve", "client"];

fn add(key: String, n: u64) {
    if n == 0 || !allowed(&key) {
        return;
    }
    match MODE.load(Relaxed) {
        MEMORY => *COUNTS.lock().unwrap_or_else(|e| e.into_inner()).entry(key).or_insert(0) += n,
        FILE => {
            if let Some(dir) = DIR.get() {
                let _ = with_counts(dir, "client", |m| *m.entry(key).or_insert(0) += n);
            }
        }
        _ => {}
    }
}

// Auto-update outcomes (attempted, succeeded, rolled back, refused) are to be counted here, as
// `update.<outcome>` counters (allowed() and usage() to list them), once kib has an updater
// (src/update.rs): this branch has none.

/// One more of a counter without a name part (pod_starts, oom_kills, ...).
pub fn count(name: &'static str) {
    add(name.to_string(), 1);
}

/// An API request answered: its labels as kube-apiserver's metrics give them (verb, group,
/// version, resource, ...), its code, how long it took and who sent it. A 404 for what kib does
/// not serve, a 405 or a 501 is a gap in its API, counted by what was asked.
pub fn api(l: &[&str; 6], code: u16, took: Duration, agent: Agent) {
    if MODE.load(Relaxed) == OFF {
        return;
    }
    let verb = if VERBS.contains(&l[0]) { l[0] } else { "OTHER" };
    if !matches!(verb, "WATCH" | "CONNECT") {
        observe(VERBS.iter().position(|v| *v == verb).unwrap_or(VERBS.len() - 1), took);
    }
    CLIENT_N[(agent.0 as usize).min(CLIENTS.len() - 1)].fetch_add(1, Relaxed);
    for k in request_keys(l, code, agent) {
        add(k, 1);
    }
}

/// The counters a request adds to (but its latency and client family's, counted apart).
fn request_keys(l: &[&str; 6], code: u16, agent: Agent) -> Vec<String> {
    let (verb, group, version, resource) = (l[0], l[1], l[2], l[3]);
    let verb = if VERBS.contains(&verb) { verb } else { "OTHER" };
    let mut out = vec![api_key(verb, group, resource)];
    if agent.1 > 0 || agent.2 > 0 {
        out.push(format!("client.{}.{}.{}", agent.name(), agent.1, agent.2));
    }
    if matches!(code, 405 | 501) || (code == 404 && !served(group, version, resource)) {
        out.push(format!("gap.{code}.{verb}.{}", gap_gvr(group, version, resource)));
    }
    out
}

/// A pod bound to a node, created at `created` (unix seconds): the time it waited.
pub fn scheduled(created: i64) {
    if MODE.load(Relaxed) != OFF && created > 0 {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
        observe(SCHEDULE, now.saturating_sub(Duration::from_secs(created as u64)));
    }
}

/// Pods evicted, by why (one of EVICTIONS).
pub fn evicted(why: &'static str, n: usize) {
    add(format!("eviction.{why}"), n as u64);
}

/// A failed probe ("Liveness", "Readiness" or "Startup").
pub fn probe_failed(kind: &str) {
    if MODE.load(Relaxed) != OFF {
        add(format!("probe_failure.{}", kind.to_ascii_lowercase()), 1);
    }
}

/// Something kib refused as not supported by kib (one of UNSUPPORTED).
pub fn unsupported(what: &str) {
    if MODE.load(Relaxed) != OFF {
        add(format!("unsupported.{}", if UNSUPPORTED.contains(&what) { what } else { "pv_other" }), 1);
    }
}

/// A persistent volume source kib does not mount (its field's name, e.g. iscsi).
pub fn unsupported_volume(kind: &str) {
    if MODE.load(Relaxed) != OFF {
        let k = format!("pv_{kind}");
        unsupported(if UNSUPPORTED.contains(&k.as_str()) { &k } else { "pv_other" });
    }
}

/// Unknown fields in what a client sent: refused (fieldValidation=Strict) or warned of.
pub fn unknown_fields(strict: bool) {
    add(format!("unknown_fields.{}", if strict { "strict" } else { "warn" }), 1);
}

/// Panics are counted by their place in kib's source, and written down at once: the process
/// may not live to the next flush.
fn panic_hook() {
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        if MODE.load(Relaxed) == MEMORY {
            let site = info.location().map_or_else(|| "other".to_string(), |l| panic_site(l.file(), l.line()));
            // Not when the panic is telemetry's own, holding the counters.
            let counted = COUNTS.try_lock().map(|mut c| *c.entry(format!("panic.{site}")).or_insert(0) += 1).is_ok();
            if let (true, Some(dir), Some(role)) = (counted, DIR.get(), ROLE.get()) {
                flush(dir, role);
            }
        }
        prev(info);
    }));
}

pub fn command(name: &str) {
    add(format!("command.{name}"), 1);
}

/// A failure of this category (a reason kib gives it); other reasons are not counted.
pub fn error(reason: &str) {
    if MODE.load(Relaxed) != OFF && ERRORS.contains(&reason) {
        add(format!("error.{reason}"), 1);
    }
}

/// A pod whose containers have all started, `d` after the node took it.
pub fn pod_started(d: Duration) {
    observe(POD_START, d);
    add("pod_starts".into(), 1);
    add(format!("pod_start.{}", duration_bucket(d)), 1);
}

/// An image pulled from its registry (not one found here).
pub fn image_pulled(bytes: u64, d: Duration) {
    add("image_pulls".into(), 1);
    add("image_pull_bytes".into(), bytes);
    add(format!("image_pull_time.{}", duration_bucket(d)), 1);
}

/// A file read (`read`) or written (`write`) by kib apply or convert in this format.
pub fn format_used(op: &'static str, f: crate::formats::Format) {
    add(format!("format.{op}.{}", format_name(f)), 1);
}

// The figures of the process's role: features (set once or read when a report is made) and
// the cluster's sizes (a server's).

type Source = Box<dyn Fn() -> Map<String, Value> + Send + Sync>;
static FEATURES: Mutex<BTreeMap<&'static str, Value>> = Mutex::new(BTreeMap::new());
static SOURCES: Mutex<Vec<(&'static str, Source)>> = Mutex::new(Vec::new());

/// A feature of this process: a boolean, a number or a name from this file's lists.
pub fn feature(name: &'static str, v: Value) {
    FEATURES.lock().unwrap_or_else(|e| e.into_inner()).insert(name, v);
}

/// Figures read when a report is made, under `section` ("features" or "cluster").
pub fn source(section: &'static str, f: Source) {
    SOURCES.lock().unwrap_or_else(|e| e.into_inner()).push((section, f));
}

// What a server's store says of the cluster, read every few minutes from a snapshot of its
// objects: counts by kind, the features pods use, the images they run (by class), the
// projects whose CRDs are installed (by name if well known), and the milestones reached.

/// Kinds counted, by where they are stored, and their name in the report.
const KINDS: &[(&str, &str)] = &[("deployments", "deployments"), ("statefulsets", "statefulsets"), ("daemonsets", "daemonsets"), ("jobs", "jobs"),
    ("cronjobs", "cronjobs"), ("replicasets", "replicasets"), ("replicationcontrollers", "replicationcontrollers"), ("services", "services"),
    ("ingresses", "ingresses"), ("ingressclasses", "ingressclasses"), ("gateways.gateway.networking.k8s.io", "gateways"),
    ("httproutes.gateway.networking.k8s.io", "httproutes"), ("persistentvolumeclaims", "pvcs"), ("persistentvolumes", "pvs"),
    ("storageclasses", "storageclasses"), ("horizontalpodautoscalers", "hpas"), ("poddisruptionbudgets", "pdbs"),
    ("networkpolicies", "networkpolicies"), ("configmaps", "configmaps"), ("secrets", "secrets"), ("serviceaccounts", "serviceaccounts"),
    ("roles", "roles"), ("clusterroles", "clusterroles"), ("rolebindings", "rolebindings"), ("clusterrolebindings", "clusterrolebindings"),
    ("namespaces", "namespaces"), ("priorityclasses", "priorityclasses"), ("runtimeclasses", "runtimeclasses"), ("resourcequotas", "resourcequotas"),
    ("limitranges", "limitranges"), ("validatingwebhookconfigurations", "validatingwebhooks"), ("mutatingwebhookconfigurations", "mutatingwebhooks"),
    ("validatingadmissionpolicies", "validatingadmissionpolicies"), ("resourceclaims", "resourceclaims"), ("leases", "leases"),
    ("apiservices", "apiservices"), ("events", "events")];
/// Pod features, each sent as the share of pods using it.
const POD_FEATURES: &[&str] = &["liveness_probe", "readiness_probe", "startup_probe", "requests", "limits", "run_as_non_root", "privileged",
    "capabilities_added", "read_only_root_fs", "host_network", "host_pid", "host_ipc", "host_path", "init_containers", "native_sidecars",
    "ephemeral_containers", "node_affinity", "pod_affinity", "pod_anti_affinity", "topology_spread", "node_selector", "tolerations",
    "priority_class", "runtime_class", "user_namespaces", "resource_claims", "scheduling_gates", "owned"];
const VOLUMES: &[&str] = &["emptyDir", "configMap", "secret", "persistentVolumeClaim", "hostPath", "csi", "ephemeral", "projected", "image",
    "downwardAPI", "nfs", "other"];
const LABEL_KEYS: &[&str] = &["app.kubernetes.io/name", "app.kubernetes.io/instance", "app.kubernetes.io/version", "app.kubernetes.io/component",
    "app.kubernetes.io/part-of", "app.kubernetes.io/managed-by", "helm.sh/chart"];
const RUNTIMES: &[&str] = &["crun", "runc", "containerd", "cri-o", "docker", "kib-sim", "youki", "other"];
/// How many pods are looked into (spread over all of them): the shares hold, the time stays short.
const POD_SAMPLE: usize = 5000;

/// A share in tens of percent: 0 for none, 1 for some but under 5%, else rounded to 10.
fn share(n: u64, of: u64) -> u64 {
    if n == 0 || of == 0 {
        return 0;
    }
    let p = (n * 100 + of / 2) / of;
    if p < 5 { 1 } else { (p + 5) / 10 * 10 }
}

fn ranges<'a>(names: impl Iterator<Item = &'a str>, counts: &BTreeMap<&str, u64>) -> Map<String, Value> {
    names.map(|n| (n.to_string(), json!(range(counts.get(n).copied().unwrap_or(0))))).collect()
}

/// What the store holds, from (key, JSON text) pairs.
pub struct Figures {
    pub map: Map<String, Value>,
    pub milestones: Vec<&'static str>,
}

pub fn cluster_figures<'a>(objs: impl Iterator<Item = (&'a str, &'a str)>) -> Figures {
    let mut by: BTreeMap<&str, u64> = BTreeMap::new();
    let (mut objects, mut bytes, mut running, mut helm) = (0u64, 0u64, 0u64, 0u64);
    let (mut userns, mut seccomp, mut mirror, mut devices) = (0u64, 0u64, 0u64, 0u64);
    let mut pods: Vec<&str> = Vec::new();
    let mut groups: BTreeMap<&str, ()> = BTreeMap::new();
    let mut drivers: Vec<&'static str> = Vec::new();
    let mut svc: BTreeMap<&str, u64> = BTreeMap::new();
    let mut gpus: BTreeMap<&str, u64> = BTreeMap::new();
    let mut runtimes: BTreeMap<&str, u64> = BTreeMap::new();
    let (mut archs, mut systems): (BTreeMap<&str, u64>, BTreeMap<&str, u64>) = Default::default();
    let (mut threads, mut memory) = (0f64, 0f64);
    for (k, raw) in objs {
        objects += 1;
        bytes += raw.len() as u64;
        let prefix = k.split('/').next().unwrap_or("");
        *by.entry(prefix).or_insert(0) += 1;
        match prefix {
            "pods" => {
                running += raw.contains("\"phase\":\"Running\"") as u64;
                userns += raw.contains("\"hostUsers\":false") as u64;
                seccomp += raw.contains("\"seccompProfile\"") as u64;
                mirror += raw.contains("\"kubernetes.io/config.mirror\"") as u64;
                devices += (raw.contains("nvidia.com/gpu") || raw.contains("amd.com/gpu") || raw.contains("\"resourceClaims\"")) as u64;
                pods.push(raw);
            }
            "customresourcedefinitions" => {
                // A CRD's name is <plural>.<group>.
                if let Some((_, g)) = crate::obj::split_key(k).1.split_once('.') {
                    groups.insert(g, ());
                }
            }
            "csidrivers" => drivers.push(csi_name(crate::obj::split_key(k).1)),
            "secrets" => helm += raw.contains("\"type\":\"helm.sh/release.v1\"") as u64,
            "services" => {
                let v: Value = serde_json::from_str(raw).unwrap_or(Value::Null);
                let t = match v["spec"]["type"].as_str().unwrap_or("ClusterIP") {
                    "ClusterIP" if v["spec"]["clusterIP"] == "None" => "headless",
                    "ClusterIP" => "ClusterIP",
                    "NodePort" => "NodePort",
                    "LoadBalancer" => "LoadBalancer",
                    "ExternalName" => "ExternalName",
                    _ => "other",
                };
                *svc.entry(t).or_insert(0) += 1;
            }
            "nodes" => {
                let v: Value = serde_json::from_str(raw).unwrap_or(Value::Null);
                for (r, q) in v["status"]["allocatable"].as_object().into_iter().flatten() {
                    let vendor = match r.as_str() {
                        "nvidia.com/gpu" => "nvidia",
                        "amd.com/gpu" => "amd",
                        r if r.starts_with("gpu.intel.com/") => "intel",
                        _ => continue,
                    };
                    *gpus.entry(vendor).or_insert(0) += crate::obj::quantity(q).unwrap_or(0.0) as u64;
                }
                let info = &v["status"]["nodeInfo"];
                *archs.entry(ARCHS.iter().find(|a| info["architecture"] == **a).copied().unwrap_or("other")).or_insert(0) += 1;
                *systems.entry(os_of_image(info["osImage"].as_str().unwrap_or(""))).or_insert(0) += 1;
                let capacity = |r: &str| crate::obj::quantity(&v["status"]["capacity"][r]).unwrap_or(0.0);
                threads += capacity("cpu");
                memory += capacity("memory");
                let rt = info["containerRuntimeVersion"].as_str().unwrap_or("").split("://").next().unwrap_or("");
                *runtimes.entry(RUNTIMES.iter().find(|r| **r == rt).copied().unwrap_or("other")).or_insert(0) += 1;
            }
            _ => {}
        }
    }
    drivers.sort();
    drivers.dedup();
    let count = |p: &str| by.get(p).copied().unwrap_or(0);
    let mut projects: Vec<&'static str> = groups.keys().filter_map(|g| crd_project(g)).collect();
    projects.sort();
    projects.dedup();
    let custom_groups = groups.keys().filter(|g| crd_project(g).is_none()).count();
    let mut m = Map::new();
    m.insert("nodes".into(), json!(range(count("nodes"))));
    m.insert("namespaces".into(), json!(range(count("namespaces"))));
    m.insert("pods".into(), json!(range(pods.len() as u64)));
    m.insert("pods_running".into(), json!(range(running)));
    m.insert("crds".into(), json!(range(count("customresourcedefinitions"))));
    m.insert("static_pods".into(), json!(range(mirror)));
    m.insert("pods_with_user_namespaces".into(), json!(range(userns)));
    m.insert("pods_with_seccomp".into(), json!(range(seccomp)));
    m.insert("pods_with_devices".into(), json!(range(devices)));
    m.insert("csi_drivers".into(), json!(drivers));
    m.insert("store_objects".into(), json!(range(objects)));
    m.insert("store_bytes".into(), json!(bytes_range(bytes)));
    m.insert("workloads".into(), Value::Object(KINDS.iter().map(|(p, n)| (n.to_string(), json!(range(count(p))))).collect()));
    m.insert("services_by_type".into(), Value::Object(ranges(["ClusterIP", "NodePort", "LoadBalancer", "ExternalName", "headless", "other"].into_iter(), &svc)));
    m.insert("helm_releases".into(), json!(range(helm)));
    m.insert("ecosystem".into(), json!({"projects": projects, "custom_crd_groups": range(custom_groups as u64)}));
    m.insert("gpus".into(), Value::Object(ranges(["nvidia", "amd", "intel"].into_iter(), &gpus)));
    m.insert("node_runtimes".into(), Value::Object(ranges(RUNTIMES.iter().copied(), &runtimes)));
    m.insert("node_architectures".into(), Value::Object(ranges(ARCHS.iter().copied().chain(["other"]), &archs)));
    m.insert("node_systems".into(), Value::Object(systems.iter().map(|(s, n)| (s.to_string(), json!(range(*n)))).collect()));
    m.insert("cpu_threads".into(), json!(cpu_range(threads as u64)));
    m.insert("memory".into(), json!(memory_range(memory as u64)));
    m.extend(pod_figures(&pods));
    let mut milestones = Vec::new();
    for (reached, name) in [(running > 0, "first_pod_running"), (count("deployments") > 0, "first_deployment"), (helm > 0, "first_helm_release"),
        (count("customresourcedefinitions") > 0, "first_crd"), (count("nodes") > 1, "first_multi_node")] {
        if reached {
            milestones.push(name);
        }
    }
    Figures { map: m, milestones }
}

/// What the pods use, from a sample of at most POD_SAMPLE of them spread over all.
fn pod_figures(raws: &[&str]) -> Map<String, Value> {
    let step = raws.len().div_ceil(POD_SAMPLE).max(1);
    let mut feat: BTreeMap<&str, u64> = BTreeMap::new();
    let mut probes: BTreeMap<&str, u64> = BTreeMap::new();
    let mut vols: BTreeMap<&str, u64> = BTreeMap::new();
    let mut secc: BTreeMap<&str, u64> = BTreeMap::new();
    let mut restart: BTreeMap<&str, u64> = BTreeMap::new();
    let mut qos: BTreeMap<&str, u64> = BTreeMap::new();
    let mut labels: BTreeMap<&str, u64> = BTreeMap::new();
    let mut registries: BTreeMap<&str, u64> = BTreeMap::new();
    let mut public: BTreeMap<&str, u64> = BTreeMap::new();
    let mut pins: BTreeMap<&str, u64> = BTreeMap::new();
    let mut images: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut n = 0u64;
    for raw in raws.iter().step_by(step) {
        let Ok(p) = serde_json::from_str::<Value>(raw) else { continue };
        n += 1;
        let spec = &p["spec"];
        let list = |l: &str| spec[l].as_array().cloned().unwrap_or_default();
        let (mains, inits, eph) = (list("containers"), list("initContainers"), list("ephemeralContainers"));
        let all: Vec<&Value> = mains.iter().chain(inits.iter()).chain(eph.iter()).collect();
        let any = |f: &dyn Fn(&Value) -> bool| all.iter().any(|c| f(c));
        let mut on = |name: &'static str, yes: bool| {
            if yes {
                *feat.entry(name).or_insert(0) += 1;
            }
        };
        let sidecars: Vec<&Value> = inits.iter().filter(|c| c["restartPolicy"] == "Always").collect();
        let probed: Vec<&Value> = mains.iter().chain(sidecars.iter().copied()).collect();
        for (field, name) in [("livenessProbe", "liveness_probe"), ("readinessProbe", "readiness_probe"), ("startupProbe", "startup_probe")] {
            on(name, probed.iter().any(|c| c[field].is_object()));
            for c in &probed {
                let pr = &c[field];
                let t = if pr["httpGet"].is_object() { "http" } else if pr["tcpSocket"].is_object() { "tcp" } else if pr["exec"].is_object() { "exec" } else if pr["grpc"].is_object() { "grpc" } else { continue };
                *probes.entry(t).or_insert(0) += 1;
            }
        }
        let sc = |c: &Value, f: &str| c["securityContext"][f].clone();
        on("requests", any(&|c| c["resources"]["requests"].as_object().is_some_and(|r| !r.is_empty())));
        on("limits", any(&|c| c["resources"]["limits"].as_object().is_some_and(|r| !r.is_empty())));
        on("run_as_non_root", spec["securityContext"]["runAsNonRoot"] == true || any(&|c| sc(c, "runAsNonRoot") == true));
        on("privileged", any(&|c| sc(c, "privileged") == true));
        on("capabilities_added", any(&|c| c["securityContext"]["capabilities"]["add"].as_array().is_some_and(|a| !a.is_empty())));
        on("read_only_root_fs", any(&|c| sc(c, "readOnlyRootFilesystem") == true));
        on("host_network", spec["hostNetwork"] == true);
        on("host_pid", spec["hostPID"] == true);
        on("host_ipc", spec["hostIPC"] == true);
        on("init_containers", !inits.is_empty());
        on("native_sidecars", !sidecars.is_empty());
        on("ephemeral_containers", !eph.is_empty());
        on("node_affinity", spec["affinity"]["nodeAffinity"].is_object());
        on("pod_affinity", spec["affinity"]["podAffinity"].is_object());
        on("pod_anti_affinity", spec["affinity"]["podAntiAffinity"].is_object());
        on("topology_spread", spec["topologySpreadConstraints"].as_array().is_some_and(|a| !a.is_empty()));
        on("node_selector", spec["nodeSelector"].as_object().is_some_and(|a| !a.is_empty()));
        // Those every pod is given (not-ready, unreachable) are not the user's.
        on("tolerations", spec["tolerations"].as_array().is_some_and(|a| a.iter().any(|t| !matches!(t["key"].as_str(),
            Some("node.kubernetes.io/not-ready" | "node.kubernetes.io/unreachable")))));
        on("priority_class", spec["priorityClassName"].as_str().is_some_and(|c| !c.is_empty()));
        on("runtime_class", spec["runtimeClassName"].as_str().is_some_and(|c| !c.is_empty()));
        on("user_namespaces", spec["hostUsers"] == false);
        on("resource_claims", spec["resourceClaims"].as_array().is_some_and(|a| !a.is_empty()));
        on("scheduling_gates", spec["schedulingGates"].as_array().is_some_and(|a| !a.is_empty()));
        on("owned", p["metadata"]["ownerReferences"].as_array().is_some_and(|a| !a.is_empty()));
        let mut host_path = false;
        for v in spec["volumes"].as_array().into_iter().flatten() {
            let kind = v.as_object().into_iter().flatten().map(|(k, _)| k.as_str()).find(|k| *k != "name").unwrap_or("other");
            let kind = VOLUMES.iter().find(|x| **x == kind).copied().unwrap_or("other");
            host_path |= kind == "hostPath";
            *vols.entry(kind).or_insert(0) += 1;
        }
        on("host_path", host_path);
        let profile = spec["securityContext"]["seccompProfile"]["type"].as_str().or_else(|| all.iter().find_map(|c| c["securityContext"]["seccompProfile"]["type"].as_str()));
        if let Some(t) = profile {
            *secc.entry(["RuntimeDefault", "Localhost", "Unconfined"].into_iter().find(|x| *x == t).unwrap_or("other")).or_insert(0) += 1;
        }
        let rp = spec["restartPolicy"].as_str().unwrap_or("Always");
        *restart.entry(["Always", "OnFailure", "Never"].into_iter().find(|x| *x == rp).unwrap_or("other")).or_insert(0) += 1;
        if let Some(q) = p["status"]["qosClass"].as_str() {
            *qos.entry(["Guaranteed", "Burstable", "BestEffort"].into_iter().find(|x| *x == q).unwrap_or("other")).or_insert(0) += 1;
        }
        for key in LABEL_KEYS {
            if p["metadata"]["labels"].get(*key).is_some() {
                *labels.entry(key).or_insert(0) += 1;
            }
        }
        for c in &all {
            let Some(image) = c["image"].as_str().filter(|i| !i.is_empty()) else { continue };
            let (class, name, pin) = image_class(image);
            *pins.entry(pin).or_insert(0) += 1;
            if let Some(name) = name {
                *public.entry(name).or_insert(0) += 1;
            }
            if images.insert(image.to_string()) {
                *registries.entry(class).or_insert(0) += 1;
            }
        }
    }
    let mut m = Map::new();
    m.insert("pods_looked_at".into(), json!(range(n)));
    m.insert("pod_features_percent".into(), Value::Object(POD_FEATURES.iter().map(|f| (f.to_string(), json!(share(feat.get(f).copied().unwrap_or(0), n)))).collect()));
    m.insert("probe_types".into(), Value::Object(ranges(["http", "tcp", "exec", "grpc"].into_iter(), &probes)));
    m.insert("volume_types".into(), Value::Object(ranges(VOLUMES.iter().copied(), &vols)));
    m.insert("seccomp_profiles".into(), Value::Object(ranges(["RuntimeDefault", "Localhost", "Unconfined", "other"].into_iter(), &secc)));
    m.insert("restart_policies".into(), Value::Object(ranges(["Always", "OnFailure", "Never", "other"].into_iter(), &restart)));
    m.insert("qos_classes".into(), Value::Object(ranges(["Guaranteed", "Burstable", "BestEffort", "other"].into_iter(), &qos)));
    m.insert("well_known_labels_percent".into(), Value::Object(LABEL_KEYS.iter().map(|k| (k.to_string(), json!(share(labels.get(k).copied().unwrap_or(0), n)))).collect()));
    m.insert("images".into(), json!({
        "distinct": range(images.len() as u64),
        "registries": ranges(REGISTRIES.iter().copied(), &registries),
        "pinning": ranges(["latest", "tag", "digest"].into_iter(), &pins),
        "public": public.iter().map(|(k, v)| (k.to_string(), json!(range(*v)))).collect::<Map<String, Value>>(),
    }));
    m
}

/// The milestones the last look at the store found reached.
static REACHED: Mutex<Vec<&'static str>> = Mutex::new(Vec::new());

/// The cluster section, from the store's objects; the milestones reached are kept for the
/// telemetry thread, which sends each once.
pub fn cluster<'a>(objs: impl Iterator<Item = (&'a str, &'a str)>) -> Map<String, Value> {
    let f = cluster_figures(objs);
    *REACHED.lock().unwrap_or_else(|e| e.into_inner()) = f.milestones;
    f.map
}

// The payload.

/// The system: OS, its distribution if well known, architecture, kernel major.minor, CPUs
/// and memory in a range. Never the host's name or addresses.
fn system() -> Map<String, Value> {
    #[cfg(unix)]
    let release = {
        let mut u: libc::utsname = unsafe { std::mem::zeroed() };
        if unsafe { libc::uname(&mut u) } == 0 {
            unsafe { std::ffi::CStr::from_ptr(u.release.as_ptr()) }.to_string_lossy().into_owned()
        } else {
            String::new()
        }
    };
    #[cfg(not(unix))]
    let release = String::new();
    let os_release = std::fs::read_to_string("/etc/os-release").unwrap_or_default();
    let os_id = os_release.lines().find_map(|l| l.strip_prefix("ID=")).map(|v| v.trim().trim_matches('"').to_string()).unwrap_or_default();
    let mut m = Map::new();
    m.insert("os".into(), json!(std::env::consts::OS));
    let known = OSES.iter().find(|o| **o == os_id).copied();
    let (id, version) = match known {
        _ if cfg!(target_os = "macos") => ("macos", macos_version(&std::fs::read_to_string("/System/Library/CoreServices/SystemVersion.plist").unwrap_or_default())),
        _ if cfg!(target_os = "windows") => ("windows", String::new()),
        Some(k) => (k, os_version(&os_release)),
        None => ("other", String::new()),
    };
    m.insert("os_id".into(), json!(id));
    m.insert("os_version".into(), json!(version));
    m.insert("arch".into(), json!(std::env::consts::ARCH));
    m.insert("kernel".into(), json!(kernel_version(&release)));
    m.insert("cpu_threads".into(), json!(cpu_range(std::thread::available_parallelism().map_or(0, |n| n.get()) as u64)));
    m.insert("memory".into(), json!(memory_range(machine_memory())));
    let dir = DIR.get().map(PathBuf::as_path);
    let mut env = environment(dir);
    env.extend(system_parts(&release));
    let cpuinfo = std::fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
    let vm = cpuinfo.contains(" hypervisor") || ["kvm", "vmware", "microsoft", "xen", "oracle", "amazon", "google", "parallels", "vm_other", "wsl"].iter().any(|v| env["virtualization"] == *v);
    m.insert("environment".into(), Value::Object(env));
    m.insert("hardware".into(), Value::Object(hardware(dir, vm, &cpuinfo)));
    m
}

/// Where kib runs, each from a fixed list: the virtualization (systemd-detect-virt's way:
/// containers first, then the DMI vendor strings and the CPU's hypervisor flag), the cloud (by
/// its DMI vendor), the cgroup version, the filesystem of kib's directory, the CPU's vendor,
/// how kib was installed and started. The DMI strings themselves are never sent.
fn environment(dir: Option<&Path>) -> Map<String, Value> {
    let read = |p: &str| std::fs::read_to_string(p).unwrap_or_default().trim().to_string();
    let dmi: String = ["sys_vendor", "product_name", "bios_vendor", "board_vendor", "chassis_vendor", "chassis_asset_tag", "product_version"]
        .iter().map(|f| read(&format!("/sys/class/dmi/id/{f}"))).collect::<Vec<_>>().join("\n");
    let pid1_env = std::fs::read("/proc/1/environ").unwrap_or_default();
    let container_of_pid1 = pid1_env.split(|b| *b == 0).find_map(|e| e.strip_prefix(b"container=")).map(|v| String::from_utf8_lossy(v).into_owned());
    let mut m = Map::new();
    let virt = virtualization(&read("/run/systemd/container"), container_of_pid1.as_deref().unwrap_or(""), Path::new("/.dockerenv").exists(),
        Path::new("/run/.containerenv").exists(), &read("/proc/sys/kernel/osrelease"), &dmi, Path::new("/proc/xen").exists(),
        read("/proc/cpuinfo").contains(" hypervisor"));
    m.insert("virtualization".into(), json!(virt));
    m.insert("cloud".into(), json!(cloud(&dmi, virt)));
    m.insert("cgroup".into(), json!(if Path::new("/sys/fs/cgroup/cgroup.controllers").exists() { "v2" } else if Path::new("/sys/fs/cgroup").exists() { "v1" } else { "none" }));
    m.insert("filesystem".into(), json!(dir.map_or("unknown", fs_type)));
    let cpuinfo = read("/proc/cpuinfo");
    m.insert("cpu_vendor".into(), json!(cpu_vendor(std::env::consts::ARCH, &cpuinfo)));
    let exe = std::fs::read_link("/proc/self/exe").map(|p| p.to_string_lossy().into_owned()).unwrap_or_default();
    let apk = std::fs::read_to_string("/lib/apk/db/installed").unwrap_or_default();
    let installed = Installed { exe: &exe, deb: Path::new("/var/lib/dpkg/info/kib.list").exists(), apk: apk.lines().any(|l| l == "P:kib"),
        rpm: Path::new("/var/lib/rpm").is_dir() || Path::new("/usr/lib/sysimage/rpm").is_dir(), container: matches!(virt, "docker" | "podman" | "kubernetes") };
    m.insert("install_method".into(), json!(install_method(&installed)));
    let env = |k: &str| std::env::var_os(k).is_some();
    m.insert("launcher".into(), json!(if env("KIB_CLUSTER_CREATED") { "cluster_create" } else if env("INVOCATION_ID") { "systemd" } else if installed.container { "container" } else { "shell" }));
    m
}

#[allow(clippy::too_many_arguments)]
fn virtualization(systemd: &str, pid1: &str, dockerenv: bool, containerenv: bool, osrelease: &str, dmi: &str, xen: bool, hypervisor: bool) -> &'static str {
    const CONTAINERS: &[&str] = &["docker", "podman", "lxc", "lxc-libvirt", "systemd-nspawn", "wsl", "openvz", "proot"];
    for c in [systemd, pid1] {
        if !c.is_empty() {
            return CONTAINERS.iter().find(|x| **x == c).copied().unwrap_or("container_other");
        }
    }
    if dockerenv {
        return "docker";
    }
    if containerenv {
        return "podman";
    }
    if std::env::var_os("KUBERNETES_SERVICE_HOST").is_some() {
        return "kubernetes";
    }
    let os = osrelease.to_ascii_lowercase();
    if os.contains("microsoft") || os.contains("wsl") {
        return "wsl";
    }
    let d = dmi.to_ascii_lowercase();
    match () {
        _ if d.contains("amazon ec2") => "amazon",
        _ if d.contains("google") => "google",
        _ if d.contains("qemu") || d.contains("kvm") || d.contains("bochs") || d.contains("red hat") || d.contains("openstack") => "kvm",
        _ if d.contains("vmware") => "vmware",
        _ if d.contains("microsoft corporation") && d.contains("virtual machine") => "microsoft",
        _ if d.contains("xen") || xen => "xen",
        _ if d.contains("virtualbox") || d.contains("innotek") => "oracle",
        _ if d.contains("parallels") => "parallels",
        _ if hypervisor => "vm_other",
        _ => "none",
    }
}

fn cloud(dmi: &str, virt: &str) -> &'static str {
    let d = dmi.to_ascii_lowercase();
    const CLOUDS: &[(&str, &str)] = &[("amazon", "aws"), ("google", "gcp"), ("7783-7084-3265-9085-8269-3286-77", "azure"), ("hetzner", "hetzner"),
        ("ovh", "ovh"), ("scaleway", "scaleway"), ("digitalocean", "digitalocean"), ("linode", "linode"), ("akamai", "linode"), ("vultr", "vultr"),
        ("oraclecloud", "oracle"), ("alibaba", "alibaba"), ("exoscale", "exoscale"), ("upcloud", "upcloud"), ("openstack", "openstack")];
    if let Some((_, c)) = CLOUDS.iter().find(|(k, _)| d.contains(k)) {
        return c;
    }
    match virt {
        // A QEMU machine of no known cloud: Proxmox, libvirt or the like.
        "kvm" if d.contains("qemu") || d.contains("proxmox") => "qemu",
        "none" => "none",
        _ => "unknown",
    }
}

/// The filesystem kib's directory is on, by its magic number.
#[cfg(unix)]
fn fs_type(dir: &Path) -> &'static str {
    let Ok(c) = std::ffi::CString::new(dir.as_os_str().as_encoded_bytes()) else { return "unknown" };
    let mut s: libc::statfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statfs(c.as_ptr(), &mut s) } != 0 {
        return "unknown";
    }
    #[allow(clippy::unnecessary_cast)]
    match s.f_type as u64 {
        0xEF53 => "ext4",
        0x5846_5342 => "xfs",
        0x9123_683E => "btrfs",
        0x2FC1_2FC1 => "zfs",
        0x794C_7630 => "overlay",
        0x0102_1994 => "tmpfs",
        0xF2F5_2010 => "f2fs",
        0x6969 => "nfs",
        0x0102_1997 => "9p",
        _ => "other",
    }
}

#[cfg(not(unix))]
fn fs_type(_dir: &Path) -> &'static str {
    "unknown"
}

fn cpu_vendor(arch: &str, cpuinfo: &str) -> &'static str {
    match arch {
        "aarch64" if cfg!(target_os = "macos") => return "apple",
        "aarch64" | "arm" => return "arm",
        "riscv64" => return "riscv",
        _ => {}
    }
    match cpuinfo.lines().find_map(|l| l.strip_prefix("vendor_id")).map(|v| v.trim_start_matches([' ', '\t', ':']).trim()) {
        Some("GenuineIntel") => "intel",
        Some("AuthenticAMD") => "amd",
        Some("HygonGenuine") => "hygon",
        _ => "other",
    }
}

struct Installed<'a> {
    exe: &'a str,
    deb: bool,
    apk: bool,
    rpm: bool,
    container: bool,
}

/// How kib was installed: by a package (deb, rpm, apk, Homebrew), in a container image, to
/// /usr/local/bin (an install script's place), or a binary elsewhere.
fn install_method(i: &Installed) -> &'static str {
    match i.exe {
        _ if i.container => "container",
        "/usr/bin/kib" if i.deb => "deb",
        "/usr/bin/kib" if i.apk => "apk",
        "/usr/bin/kib" if i.rpm => "rpm",
        e if e.contains("/Cellar/") || e.contains("/homebrew/") || e.contains("/linuxbrew/") => "brew",
        "/usr/local/bin/kib" => "install_sh",
        _ => "binary",
    }
}

/// VERSION_ID's major and minor numbers (13 of "13", 24.04 of "24.04"), when it is one.
fn os_version(os_release: &str) -> String {
    major_minor_of(os_release.lines().find_map(|l| l.strip_prefix("VERSION_ID=")).map(|v| v.trim().trim_matches('"')).unwrap_or(""))
}

/// The machine and its system, each from a fixed list or a range: what kib is to be tested
/// on. Only names of kinds go: no serial, model, interface, address, path, time zone or
/// language, which say whose machine it is or where.
fn hardware(dir: Option<&Path>, virtual_machine: bool, cpuinfo: &str) -> Map<String, Value> {
    let read = |p: &str| std::fs::read_to_string(p).unwrap_or_default().trim_matches(['\0', '\n', ' ']).to_string();
    let count = |d: &str, prefix: &str| std::fs::read_dir(d).map_or(0, |l| {
        l.flatten().filter(|e| e.file_name().to_string_lossy().strip_prefix(prefix).is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))).count()
    });
    let board = board(&read("/proc/device-tree/model"));
    let mut m = Map::new();
    m.insert("machine".into(), json!(match () {
        _ if virtual_machine => "virtual",
        _ if cfg!(target_os = "macos") => "mac",
        _ if board != "none" => "board",
        _ => chassis(&read("/sys/class/dmi/id/chassis_type")),
    }));
    m.insert("board".into(), json!(board));
    m.insert("cpu_level".into(), json!(cpu_level(std::env::consts::ARCH, cpuinfo)));
    m.insert("numa_nodes".into(), json!(cpu_range(count("/sys/devices/system/node", "node") as u64)));
    m.insert("disk".into(), json!(dir.map_or("unknown", disk)));
    let (size, used) = dir.and_then(disk_space).unwrap_or((0, 0));
    m.insert("disk_size".into(), json!(disk_range(size)));
    m.insert("disk_used_percent".into(), json!(share(used, size)));
    let mut gpus: Vec<&str> = std::fs::read_dir("/sys/bus/pci/devices").into_iter().flatten().flatten()
        .filter(|d| std::fs::read_to_string(d.path().join("class")).is_ok_and(|c| c.starts_with("0x03")))
        .map(|d| gpu_vendor(std::fs::read_to_string(d.path().join("vendor")).unwrap_or_default().trim())).collect();
    gpus.sort();
    gpus.dedup();
    m.insert("gpu_vendors".into(), json!(gpus));
    let routes = read("/proc/net/route");
    let link = default_link(&routes);
    let (kind, speed) = link.map_or(("none", "unknown"), |l| {
        let d = Path::new("/sys/class/net").join(l);
        let f = |n: &str| std::fs::read_to_string(d.join(n)).unwrap_or_default();
        (link_kind(&f("uevent"), f("type").trim(), &|n| d.join(n).exists()), link_speed(f("speed").trim()))
    });
    m.insert("network".into(), json!(kind));
    m.insert("link_speed".into(), json!(speed));
    m.insert("ip_families".into(), json!(ip_families(link.is_some(), &read("/proc/net/if_inet6"))));
    m
}

/// The system's parts kib leans on.
fn system_parts(release: &str) -> Map<String, Value> {
    let read = |p: &str| std::fs::read_to_string(p).unwrap_or_default();
    let is = |p: &str| Path::new(p).exists();
    let mut m = Map::new();
    m.insert("init".into(), json!(match () {
        _ if cfg!(target_os = "macos") => "launchd",
        _ if is("/run/systemd/system") => "systemd",
        _ if is("/run/openrc") => "openrc",
        _ if is("/run/runit") => "runit",
        _ if is("/run/s6") => "s6",
        _ => "other",
    }));
    let loader = |start: &str| ["/lib", "/lib64"].iter().any(|d| {
        std::fs::read_dir(d).is_ok_and(|l| l.flatten().any(|e| e.file_name().to_string_lossy().starts_with(start)))
    });
    m.insert("libc".into(), json!(if loader("ld-musl-") { "musl" } else if loader("ld-linux") { "glibc" } else { "none" }));
    m.insert("kernel_flavor".into(), json!(kernel_flavor(release)));
    #[cfg(unix)]
    let page_kb = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(0) / 1024;
    #[cfg(not(unix))]
    let page_kb = 4i64;
    m.insert("page_size_kb".into(), json!(page_kb));
    m.insert("swap".into(), json!(swap(&read("/proc/swaps"))));
    m.insert("cgroup_controllers".into(), json!(of_list(&read("/sys/fs/cgroup/cgroup.controllers"), &["cpu", "cpuset", "hugetlb", "io", "memory", "pids"])));
    // securityfs is not mounted everywhere: the modules' own files, then.
    let mut lsm = read("/sys/kernel/security/lsm");
    if lsm.trim().is_empty() {
        lsm = format!("{},{}", if is("/sys/fs/selinux/enforce") { "selinux" } else { "" }, if read("/sys/module/apparmor/parameters/enabled").starts_with('Y') { "apparmor" } else { "" });
    }
    m.insert("security_modules".into(), json!(of_list(&lsm, &["apparmor", "bpf", "landlock", "selinux", "smack", "tomoyo"])));
    m.insert("selinux".into(), json!(match read("/sys/fs/selinux/enforce").trim() { "1" => "enforcing", "0" => "permissive", _ => "off" }));
    m
}

/// The names of `list` that `text` holds, as words.
fn of_list(text: &str, list: &[&'static str]) -> Vec<&'static str> {
    list.iter().filter(|l| text.split([',', ' ', '\n']).any(|w| w == **l)).copied().collect()
}

/// A number of CPUs (or of what comes in as few) in a range: an odd one tells a machine apart.
fn cpu_range(n: u64) -> &'static str {
    match n {
        0 => "unknown",
        1 => "1",
        2 => "2",
        3..=4 => "3-4",
        5..=8 => "5-8",
        9..=16 => "9-16",
        17..=32 => "17-32",
        33..=64 => "33-64",
        65..=128 => "65-128",
        129..=512 => "129-512",
        _ => "513+",
    }
}

fn disk_range(b: u64) -> &'static str {
    const GB: u64 = 1_000_000_000;
    match b / GB {
        _ if b == 0 => "unknown",
        0..=31 => "<32GB",
        32..=127 => "32-128GB",
        128..=511 => "128-512GB",
        512..=1999 => "512GB-2TB",
        2000..=9999 => "2-10TB",
        _ => "10TB+",
    }
}

/// A computer's kind, by the SMBIOS chassis type.
fn chassis(t: &str) -> &'static str {
    match t.parse::<u32>().unwrap_or(0) {
        3..=7 | 13 | 15 | 16 | 24 => "desktop",
        8..=11 | 14 | 30..=32 => "laptop",
        17 | 23 | 25 | 28 | 29 => "server",
        33 | 34 => "embedded",
        35 | 36 => "mini_pc",
        _ => "unknown",
    }
}

/// A single-board computer's family, by the device tree's model.
fn board(model: &str) -> &'static str {
    const BOARDS: &[(&str, &str)] = &[("raspberry pi 5", "raspberry_pi_5"), ("raspberry pi compute module 5", "raspberry_pi_5"), ("raspberry pi 4", "raspberry_pi_4"),
        ("raspberry pi compute module 4", "raspberry_pi_4"), ("raspberry pi 3", "raspberry_pi_3"), ("raspberry pi", "raspberry_pi_other"), ("orange pi", "orange_pi"),
        ("banana pi", "banana_pi"), ("nanopi", "nanopi"), ("radxa", "radxa"), ("rock pi", "radxa"), ("odroid", "odroid"), ("jetson", "jetson"), ("khadas", "khadas"),
        ("pine64", "pine64"), ("rockpro64", "pine64"), ("turing", "turing"), ("visionfive", "visionfive")];
    if model.is_empty() {
        return "none";
    }
    let m = model.to_ascii_lowercase();
    BOARDS.iter().find(|(k, _)| m.contains(k)).map_or("other", |(_, b)| b)
}

/// What a build may ask of the CPU: the x86-64 level, or Arm's atomics (8.1).
fn cpu_level(arch: &str, cpuinfo: &str) -> &'static str {
    let words = |k: &str| cpuinfo.lines().find(|l| l.starts_with(k)).and_then(|l| l.split_once(':')).map(|(_, v)| v.split_whitespace().collect::<Vec<_>>()).unwrap_or_default();
    match arch {
        "x86_64" => {
            let f = words("flags");
            let all = |l: &[&str]| l.iter().all(|x| f.contains(x));
            match () {
                _ if f.is_empty() => "unknown",
                _ if !all(&["cx16", "lahf_lm", "popcnt", "pni", "sse4_1", "sse4_2", "ssse3"]) => "x86-64-v1",
                _ if !all(&["avx", "avx2", "bmi1", "bmi2", "f16c", "fma", "abm", "movbe"]) => "x86-64-v2",
                _ if !all(&["avx512f", "avx512bw", "avx512cd", "avx512dq", "avx512vl"]) => "x86-64-v3",
                _ => "x86-64-v4",
            }
        }
        "aarch64" => match words("Features") {
            f if f.is_empty() => "unknown",
            f if f.contains(&"atomics") => "armv8.1+",
            _ => "armv8.0",
        },
        _ => "unknown",
    }
}

/// The kind of disk under a directory: its device in sysfs, through the volumes and
/// partitions over it.
#[cfg(unix)]
fn disk(dir: &Path) -> &'static str {
    use std::os::unix::fs::MetadataExt;
    let Ok(dir) = dir.canonicalize() else { return "unknown" };
    let Ok(meta) = dir.metadata() else { return "unknown" };
    let numbers = |d: u64| (((d >> 8) & 0xfff) | ((d >> 32) & 0xffff_f000), (d & 0xff) | ((d >> 12) & 0xffff_ff00));
    let mut dev = numbers(meta.dev());
    if dev.0 == 0 {
        // btrfs and the like have a device number of their own: the mount says which disk.
        let mounts = std::fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
        let Some(source) = mount_source(&mounts, &dir) else { return "unknown" };
        if source.contains(':') {
            return "network";
        }
        let Some(d) = Some(source).filter(|s| s.starts_with("/dev/")).and_then(|s| std::fs::metadata(s).ok()) else { return "unknown" };
        dev = numbers(d.rdev());
    }
    let Ok(mut at) = Path::new(&format!("/sys/dev/block/{}:{}", dev.0, dev.1)).canonicalize() else { return "unknown" };
    for _ in 0..8 {
        let Some(under) = std::fs::read_dir(at.join("slaves")).ok().and_then(|mut l| l.next()?.ok()).and_then(|e| e.path().canonicalize().ok()) else { break };
        at = under;
    }
    if at.join("partition").exists() {
        at.pop();
    }
    let read = |f: &str| std::fs::read_to_string(at.join(f)).unwrap_or_default().trim().to_string();
    disk_kind(&at.file_name().unwrap_or_default().to_string_lossy(), &read("queue/rotational"), &format!("{} {}", read("device/vendor"), read("device/model")))
}

#[cfg(not(unix))]
fn disk(_dir: &Path) -> &'static str {
    "unknown"
}

/// The source of the mount a directory is on: the deepest mount point over it, the last of
/// equal ones.
fn mount_source<'a>(mountinfo: &'a str, dir: &Path) -> Option<&'a str> {
    mountinfo.lines().filter_map(|l| Some((l.split(' ').nth(4)?, l.split_once(" - ")?.1.split(' ').nth(1)?)))
        .filter(|(at, _)| dir.starts_with(at)).max_by_key(|(at, _)| at.len()).map(|(_, s)| s)
}

fn disk_kind(name: &str, rotational: &str, maker: &str) -> &'static str {
    let maker = maker.to_ascii_lowercase();
    match () {
        _ if name.starts_with("vd") || name.starts_with("xvd") => "virtual",
        _ if ["msft", "qemu", "vmware", "vbox", "virtual"].iter().any(|v| maker.contains(v)) => "virtual",
        _ if name.starts_with("nvme") => "nvme",
        _ if name.starts_with("mmcblk") => "sd_emmc",
        _ if !name.starts_with("sd") => "other",
        _ if rotational == "1" => "hdd",
        _ if rotational == "0" => "ssd",
        _ => "unknown",
    }
}

/// The size of a directory's filesystem and what is used of it, in bytes.
#[cfg(unix)]
fn disk_space(dir: &Path) -> Option<(u64, u64)> {
    let c = std::ffi::CString::new(dir.as_os_str().as_encoded_bytes()).ok()?;
    let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c.as_ptr(), &mut s) } != 0 {
        return None;
    }
    #[allow(clippy::unnecessary_cast)]
    let (unit, blocks, free) = (s.f_frsize as u64, s.f_blocks as u64, s.f_bfree as u64);
    Some((blocks.saturating_mul(unit), blocks.saturating_sub(free).saturating_mul(unit)))
}

#[cfg(not(unix))]
fn disk_space(_dir: &Path) -> Option<(u64, u64)> {
    None
}

fn gpu_vendor(id: &str) -> &'static str {
    match id {
        "0x10de" => "nvidia",
        "0x1002" => "amd",
        "0x8086" => "intel",
        _ => "other",
    }
}

/// The interface of the default route (its name is only looked up, never sent).
fn default_link(routes: &str) -> Option<&str> {
    routes.lines().skip(1).map(|l| l.split_whitespace().collect::<Vec<_>>()).find(|f| f.len() > 7 && f[1] == "00000000" && f[7] == "00000000").map(|f| f[0])
}

fn link_kind(uevent: &str, arp_type: &str, has: &dyn Fn(&str) -> bool) -> &'static str {
    let devtype = uevent.lines().find_map(|l| l.strip_prefix("DEVTYPE=")).unwrap_or("");
    match devtype {
        "wlan" => "wifi",
        "bond" => "bond",
        "bridge" => "bridge",
        "vlan" => "vlan",
        "wireguard" => "tunnel",
        _ if has("wireless") => "wifi",
        _ if has("bonding") => "bond",
        _ if has("bridge") => "bridge",
        _ if arp_type == "65534" => "tunnel",
        _ if has("device") => "ethernet",
        _ => "virtual",
    }
}

fn link_speed(mbit: &str) -> &'static str {
    match mbit.parse::<i64>().unwrap_or(-1) {
        ..=0 => "unknown",
        1..=999 => "<1G",
        1000..=2499 => "1G",
        2500..=4999 => "2.5G",
        5000..=9999 => "5G",
        10000..=24999 => "10G",
        25000..=39999 => "25G",
        _ => "40G+",
    }
}

/// Whether the machine reaches the network by IPv4, IPv6 or both: a default route, and an
/// address of the Internet's (scope global, not fc00::/7). The addresses are not sent.
fn ip_families(v4: bool, if_inet6: &str) -> &'static str {
    let v6 = if_inet6.lines().any(|l| {
        let f: Vec<&str> = l.split_whitespace().collect();
        f.len() > 5 && f[3] == "00" && !f[0].starts_with("fc") && !f[0].starts_with("fd")
    });
    match (v4, v6) {
        (true, true) => "dual",
        (true, false) => "ipv4",
        (false, true) => "ipv6",
        _ => "none",
    }
}

fn swap(swaps: &str) -> &'static str {
    let on: Vec<&str> = swaps.lines().skip(1).filter(|l| !l.trim().is_empty()).collect();
    match () {
        _ if on.is_empty() => "none",
        _ if on.iter().any(|l| l.contains("zram")) => "zram",
        _ => "disk",
    }
}

/// Whose kernel it is, by the words of its release ("6.8.0-31-generic"): the special ones
/// first, a word of nobody's list is `other`.
fn kernel_flavor(release: &str) -> &'static str {
    const FLAVORS: &[(&str, &str)] = &[("microsoft", "wsl"), ("rt", "rt"), ("lowlatency", "lowlatency"), ("cloud", "cloud"), ("azure", "azure"), ("aws", "aws"), ("gcp", "gcp"),
        ("oracle", "oracle"), ("kvm", "kvm"), ("virt", "virt"), ("pve", "proxmox"), ("raspi", "raspberry_pi"), ("rpi", "raspberry_pi"), ("rpt", "raspberry_pi"), ("tegra", "tegra"),
        ("hardened", "hardened"), ("zen", "zen"), ("talos", "talos"), ("flatcar", "flatcar"), ("lts", "lts"), ("amzn", "amazon"), ("el", "rhel"), ("fc", "fedora"),
        ("deb", "debian"), ("arch", "arch"), ("generic", "generic"), ("default", "suse")];
    let words: Vec<String> = release.to_ascii_lowercase().split(|c: char| !c.is_ascii_alphanumeric())
        .map(|w| w.trim_end_matches(|c: char| c.is_ascii_digit()).to_string()).collect();
    FLAVORS.iter().find(|(k, _)| words.iter().any(|w| w == k)).map_or("other", |(_, f)| f)
}

/// A distribution's id, by the name a node gives its system ("Debian GNU/Linux 13 (trixie)").
fn os_of_image(image: &str) -> &'static str {
    const NAMES: &[(&str, &str)] = &[("debian", "debian"), ("ubuntu", "ubuntu"), ("fedora", "fedora"), ("red hat", "rhel"), ("centos", "centos"), ("rocky", "rocky"), ("almalinux", "almalinux"),
        ("alpine", "alpine"), ("arch linux", "arch"), ("leap", "opensuse-leap"), ("tumbleweed", "opensuse-tumbleweed"), ("suse linux enterprise", "sles"), ("nixos", "nixos"),
        ("talos", "talos"), ("flatcar", "flatcar"), ("amazon linux", "amzn"), ("raspbian", "raspbian"), ("oracle linux", "ol")];
    let i = image.to_ascii_lowercase();
    NAMES.iter().find(|(k, _)| i.starts_with(k) || (i.contains("suse") && i.contains(k))).map_or("other", |(_, n)| n)
}

/// macOS's version ("15.6"), from the file the system keeps it in.
fn macos_version(plist: &str) -> String {
    plist.split_once("<key>ProductVersion</key>").and_then(|(_, r)| r.split_once("<string>")?.1.split_once("</string>")).map_or(String::new(), |(v, _)| major_minor_of(v))
}

/// "24.04.3" is 24.04, "13" is 13, and what is no number is nothing.
fn major_minor_of(v: &str) -> String {
    let short = |p: &str, n: usize| !p.is_empty() && p.len() <= n && p.bytes().all(|b| b.is_ascii_digit());
    let mut p = v.split('.');
    match (p.next().unwrap_or(""), p.next()) {
        (a, _) if !short(a, 4) => String::new(),
        (a, Some(b)) if short(b, 2) => format!("{a}.{b}"),
        (a, _) => a.to_string(),
    }
}

/// The machine's memory, in bytes.
fn machine_memory() -> u64 {
    #[cfg(target_os = "macos")]
    {
        let (mut n, mut len) = (0u64, std::mem::size_of::<u64>());
        let r = unsafe { libc::sysctlbyname(c"hw.memsize".as_ptr(), (&mut n as *mut u64).cast(), &mut len, std::ptr::null_mut(), 0) };
        return if r == 0 { n } else { 0 };
    }
    #[cfg(not(target_os = "macos"))]
    {
        std::fs::read_to_string("/proc/meminfo").unwrap_or_default().lines()
            .find_map(|l| l.strip_prefix("MemTotal:")).and_then(|v| v.split_whitespace().next()?.parse::<u64>().ok()).unwrap_or(0) * 1024
    }
}

/// What tells PostHog to keep nobody: no person profile, no place, and an address of no one.
/// The address has to be one: PostHog writes the connection's over a missing or null `$ip`.
fn keep_nobody(p: &mut Map<String, Value>) {
    p.insert("$process_person_profile".into(), json!(false));
    p.insert("$geoip_disable".into(), json!(true));
    p.insert("$ip".into(), json!("0.0.0.0"));
}

/// The process's resident memory, in bytes.
#[cfg(unix)]
pub fn rss_bytes() -> u64 {
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(1) as u64;
    std::fs::read_to_string("/proc/self/statm").unwrap_or_default().split_whitespace().nth(1).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0) * page
}

#[cfg(not(unix))]
pub fn rss_bytes() -> u64 {
    0
}

/// A runtime's version as kib's node gives it ("crun://1.21"): its name if well known, and
/// major.minor.
pub fn runtime_name(v: &str) -> String {
    let (name, ver) = v.split_once("://").unwrap_or((v, ""));
    let Some(name) = ["crun", "runc", "youki", "runsc", "kata-runtime", "kib-sim"].into_iter().find(|n| *n == name) else { return "other".into() };
    match major_minor(ver) {
        (0, 0) => name.to_string(),
        (a, b) => format!("{name} {a}.{b}"),
    }
}

/// "6.12.48+deb13-amd64" is 6.12.
fn kernel_version(release: &str) -> String {
    let nums: Vec<u32> = release.split(['.', '-', '+']).take(2).map_while(|p| p.parse().ok()).collect();
    match nums.as_slice() {
        [a, b] => format!("{a}.{b}"),
        _ => "unknown".into(),
    }
}

/// The process: its memory in a range, its average CPU and how long it has run.
#[cfg(unix)]
fn process() -> Map<String, Value> {
    let tick = unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1) as f64;
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(1) as u64;
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let f: Vec<&str> = stat.rsplit_once(')').map_or("", |(_, r)| r).split_whitespace().collect();
    let field = |n: usize| f.get(n - 3).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0);
    let up = std::fs::read_to_string("/proc/uptime").unwrap_or_default().split_whitespace().next().and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0);
    let ran = (up - field(22) / tick).max(1.0);
    let cpu = (field(14) + field(15)) / tick;
    let mut m = Map::new();
    m.insert("rss".into(), json!(memory_range(field(24) as u64 * page)));
    m.insert("cpu_percent".into(), json!(((cpu / ran) * 1000.0).round() / 10.0));
    m.insert("uptime_hours".into(), json!((ran / 3600.0) as u64));
    m
}

#[cfg(not(unix))]
fn process() -> Map<String, Value> {
    let mut m = Map::new();
    m.insert("rss".into(), json!(memory_range(0)));
    m.insert("cpu_percent".into(), json!(0.0));
    m.insert("uptime_hours".into(), json!(0u64));
    m
}

/// The usage section from the counters: every counter of the lists, zero or not, so that
/// each report has the same fields.
fn usage(counts: &BTreeMap<String, u64>, minutes: u64) -> Map<String, Value> {
    let get = |k: &str| counts.get(k).copied().unwrap_or(0);
    let group = |prefix: &str| -> Map<String, Value> {
        counts.iter().filter(|(k, _)| allowed(k)).filter_map(|(k, v)| Some((k.strip_prefix(prefix)?.replace('.', " "), json!(v)))).collect()
    };
    let buckets = |prefix: &str| -> Map<String, Value> { DURATIONS.iter().map(|(_, b)| (b.to_string(), json!(get(&format!("{prefix}{b}"))))).collect() };
    // The largest first, the rest summed as "other": a report stays small whatever is asked.
    let top = |prefix: &str, n: usize| -> Map<String, Value> {
        let mut all: Vec<(String, u64)> = counts.iter().filter(|(k, _)| allowed(k)).filter_map(|(k, v)| Some((k.strip_prefix(prefix)?.replace('.', " "), *v))).collect();
        all.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
        let rest: u64 = all.iter().skip(n).map(|(_, v)| v).sum();
        let mut m: Map<String, Value> = all.into_iter().take(n).map(|(k, v)| (k, json!(v))).collect();
        if rest > 0 {
            *m.entry("other").or_insert(json!(0)) = json!(m.get("other").and_then(Value::as_u64).unwrap_or(0) + rest);
        }
        m
    };
    let mut m = Map::new();
    m.insert("api_requests".into(), Value::Object(top("api.", 40)));
    let latency: Map<String, Value> = VERBS.iter().filter_map(|v| Some((v.to_string(), Value::Object(percentiles(counts, v, &[50, 95, 99])?)))).collect();
    m.insert("api_latency_ms".into(), Value::Object(latency));
    m.insert("scheduling_latency_ms".into(), percentiles(counts, "schedule", &[50, 95]).map_or(Value::Null, Value::Object));
    m.insert("pod_start_ms".into(), percentiles(counts, "pod_start", &[50, 95]).map_or(Value::Null, Value::Object));
    let requests: u64 = counts.iter().filter(|(k, _)| k.starts_with("api.") && allowed(k)).map(|(_, v)| v).sum();
    m.insert("requests_per_minute".into(), json!(range(requests / minutes.max(1))));
    m.insert("watches_open".into(), json!(range(WATCHES.load(Relaxed).max(0) as u64)));
    let clients: Map<String, Value> = CLIENTS.iter().filter_map(|c| Some((c.to_string(), json!(counts.get(&format!("client.{c}")).copied().filter(|n| *n > 0)?)))).collect();
    m.insert("clients".into(), Value::Object(clients));
    let versions = top("client.", 60).into_iter().filter(|(k, _)| k.contains(' ')).take(20).collect();
    m.insert("client_versions".into(), Value::Object(versions));
    m.insert("compat_gaps".into(), Value::Object(top("gap.", 30)));
    m.insert("unknown_fields".into(), Value::Object(group("unknown_fields.")));
    m.insert("unsupported".into(), Value::Object(group("unsupported.")));
    m.insert("evictions".into(), Value::Object(group("eviction.")));
    m.insert("probe_failures".into(), Value::Object(group("probe_failure.")));
    m.insert("commands".into(), Value::Object(group("command.")));
    m.insert("errors".into(), Value::Object(group("error.")));
    m.insert("formats_read".into(), Value::Object(group("format.read.")));
    m.insert("formats_written".into(), Value::Object(group("format.write.")));
    m.insert("panics".into(), Value::Object(top("panic.", 10).into_iter().map(|(k, v)| (k.replace(' ', "."), v)).collect()));
    for k in SCALARS.iter().filter(|k| **k != "image_pull_bytes") {
        m.insert(k.to_string(), json!(get(k)));
    }
    m.insert("image_pull_bytes".into(), json!(bytes_range(get("image_pull_bytes"))));
    m.insert("pod_start_seconds".into(), Value::Object(buckets("pod_start.")));
    m.insert("image_pull_seconds".into(), Value::Object(buckets("image_pull_time.")));
    m
}

/// The event as PostHog takes it.
#[allow(clippy::too_many_arguments)]
pub fn build(event: &str, id: &str, key: &str, role: &str, counts: &BTreeMap<String, u64>, features: &Map<String, Value>, cluster: &Map<String, Value>, period_hours: i64) -> Value {
    let mut p = Map::new();
    p.insert("kib_version".into(), json!(env!("CARGO_PKG_VERSION")));
    p.insert("role".into(), json!(role));
    p.extend(system());
    p.insert("process".into(), Value::Object(process()));
    p.insert("period_hours".into(), json!(period_hours));
    p.insert("features".into(), Value::Object(features.clone()));
    if !cluster.is_empty() {
        p.insert("cluster".into(), Value::Object(cluster.clone()));
    }
    // The counters' period, for rates: since the last report, else since the process started.
    let minutes = if period_hours > 0 { period_hours as u64 * 60 } else { p["process"]["uptime_hours"].as_u64().unwrap_or(0) * 60 + 1 };
    p.insert("usage".into(), Value::Object(usage(counts, minutes)));
    keep_nobody(&mut p);
    json!({"api_key": key, "event": event, "distinct_id": id, "properties": p, "timestamp": crate::util::now()})
}

// The state kept in kib's directory: the id, when the last report went, and the counters
// not reported yet.

fn id_file(dir: &Path) -> PathBuf {
    dir.join("telemetry-id")
}

/// The installation's id, made (and kept) the first time: (id, whether new). None when the
/// directory cannot hold it.
fn id_of(dir: &Path) -> Option<(String, bool)> {
    if let Ok(id) = std::fs::read_to_string(id_file(dir)) {
        let id = id.trim();
        if id.len() == 36 && id.chars().all(|c| c.is_ascii_hexdigit() || c == '-') {
            return Some((id.to_string(), false));
        }
    }
    let id = crate::util::uid();
    std::fs::create_dir_all(dir).ok()?;
    std::fs::write(id_file(dir), format!("{id}\n")).ok()?;
    Some((id, true))
}

fn state(dir: &Path, role: &str, what: &str) -> PathBuf {
    dir.join(format!("telemetry-{role}-{what}"))
}

fn last_sent(dir: &Path, role: &str) -> Option<i64> {
    std::fs::read_to_string(state(dir, role, "last")).ok()?.trim().parse().ok()
}

/// Whether a report is due: never sent, a day since the last, or the clock went back.
pub fn due(last: Option<i64>, now: i64) -> bool {
    last.is_none_or(|l| now >= l + DAY || now < l)
}

/// The counters file, changed under a lock: commands and the daemon of one directory share it.
fn with_counts<T>(dir: &Path, role: &str, f: impl FnOnce(&mut BTreeMap<String, u64>) -> T) -> io::Result<T> {
    let lock = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(dir.join("telemetry.lock"))?;
    let _ = crate::util::lock_exclusive(&lock, true);
    let file = state(dir, role, "counts.json");
    let mut m: BTreeMap<String, u64> = std::fs::read(&file).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default();
    m.retain(|k, _| allowed(k));
    let out = f(&mut m);
    let tmp = state(dir, role, "counts.json.tmp");
    std::fs::write(&tmp, serde_json::to_vec(&m).unwrap_or_default())?;
    std::fs::rename(&tmp, &file)?;
    Ok(out)
}

/// The daemon's counters so far, written down.
fn flush(dir: &Path, role: &str) {
    let mut taken = std::mem::take(&mut *COUNTS.lock().unwrap_or_else(|e| e.into_inner()));
    // The lock-free counters too: latencies and clients.
    for (h, row) in LAT.iter().enumerate() {
        for (b, n) in row.iter().enumerate() {
            let n = n.swap(0, Relaxed);
            if n > 0 {
                *taken.entry(format!("lat.{}.{b}", hist_name(h))).or_insert(0) += n;
            }
        }
    }
    for (c, n) in CLIENTS.iter().zip(CLIENT_N.iter()) {
        let n = n.swap(0, Relaxed);
        if n > 0 {
            *taken.entry(format!("client.{c}")).or_insert(0) += n;
        }
    }
    if taken.is_empty() {
        return;
    }
    if let Err(e) = with_counts(dir, role, |m| {
        for (k, v) in &taken {
            *m.entry(k.clone()).or_insert(0) += v;
        }
    }) {
        debug!("telemetry: counters not written down: {e}");
    }
}

fn sections() -> (Map<String, Value>, Map<String, Value>) {
    let mut features: Map<String, Value> = FEATURES.lock().unwrap_or_else(|e| e.into_inner()).iter().map(|(k, v)| (k.to_string(), v.clone())).collect();
    let mut cluster = Map::new();
    for (section, f) in SOURCES.lock().unwrap_or_else(|e| e.into_inner()).iter() {
        let into = if *section == "cluster" { &mut cluster } else { &mut features };
        into.extend(f());
    }
    (features, cluster)
}

/// The payload a report would carry now, from the counters written down so far.
fn current(dir: &Path, event: &str, id: &str, key: &str, role: &str, counts: &BTreeMap<String, u64>) -> Value {
    let (features, cluster) = sections();
    let since = last_sent(dir, role).map_or(0, |l| (crate::util::unix() - l).max(0) / 3600);
    let mut v = build(event, id, key, role, counts, &features, &cluster, since);
    v["properties"]["lifecycle"] = Value::Object(lifecycle(dir, crate::util::unix()));
    v
}

// Lifecycle: how long ago kib was installed (the id file's age) and its first pod ran, and
// the milestones reached, each kept with when it was first seen and whether its event went.

fn milestones_file(dir: &Path) -> PathBuf {
    dir.join("telemetry-milestones.json")
}

/// The milestones kept: name, when first seen (unix seconds), whether sent. Only names of the list.
fn milestones_kept(dir: &Path) -> BTreeMap<String, (i64, bool)> {
    let m: BTreeMap<String, (i64, bool)> = std::fs::read(milestones_file(dir)).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default();
    m.into_iter().filter(|(k, _)| MILESTONES.contains(&k.as_str())).collect()
}

fn days_since_install(dir: &Path, now: i64) -> Option<i64> {
    let t = std::fs::metadata(id_file(dir)).and_then(|m| m.modified()).ok()?;
    let at = t.duration_since(std::time::UNIX_EPOCH).ok()?.as_secs() as i64;
    Some((now - at).max(0) / DAY)
}

fn lifecycle(dir: &Path, now: i64) -> Map<String, Value> {
    let kept = milestones_kept(dir);
    let mut m = Map::new();
    m.insert("days_since_install".into(), json!(days_since_install(dir, now)));
    m.insert("days_since_first_pod".into(), json!(kept.get("first_pod_running").map(|(at, _)| (now - at).max(0) / DAY)));
    m.insert("milestones".into(), json!(kept.keys().collect::<Vec<_>>()));
    m
}

/// The milestones the store showed reached, kept, and each sent once as a `kib_milestone`
/// event: those new now, and (`retry`) those whose event did not go before.
fn milestones(dir: &Path, s: &Settings, id: &str, role: &str, retry: bool) {
    let reached = REACHED.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let mut kept = milestones_kept(dir);
    let now = crate::util::unix();
    let mut fresh = Vec::new();
    for r in reached {
        if !kept.contains_key(r) {
            kept.insert(r.to_string(), (now, false));
            fresh.push(r);
        }
    }
    if fresh.is_empty() && !retry {
        return;
    }
    let days = days_since_install(dir, now);
    for (name, (_, sent)) in kept.iter_mut().filter(|(n, (_, sent))| !sent && (retry || fresh.contains(&n.as_str()))) {
        let mut p = Map::new();
        for (k, v) in [("milestone", json!(name)), ("kib_version", json!(env!("CARGO_PKG_VERSION"))), ("role", json!(role)), ("days_since_install", json!(days))] {
            p.insert(k.into(), v);
        }
        keep_nobody(&mut p);
        let body = json!({"api_key": s.key, "event": "kib_milestone", "distinct_id": id, "timestamp": crate::util::now(), "properties": p});
        match crate::client::post(&s.endpoint, body.to_string().as_bytes(), TIMEOUT) {
            Ok(code) if (200..300).contains(&code) => *sent = true,
            failed => debug!("telemetry: milestone not sent: {}", failed.map_or_else(|e| e.to_string(), |c| format!("status {c}"))),
        }
    }
    let _ = std::fs::write(milestones_file(dir), serde_json::to_vec(&kept).unwrap_or_default());
}

/// One report: the counters taken from the file and sent; put back if it did not go, for
/// the next day's. Never more than one try.
fn report(dir: &Path, s: &Settings, event: &str, id: &str, role: &str) {
    let counts = with_counts(dir, role, std::mem::take).unwrap_or_default();
    let body = current(dir, event, id, &s.key, role, &counts);
    let _ = std::fs::write(state(dir, role, "last"), crate::util::unix().to_string());
    match crate::client::post(&s.endpoint, body.to_string().as_bytes(), TIMEOUT) {
        Ok(code) if (200..300).contains(&code) => debug!("telemetry: {event} sent ({code})"),
        failed => {
            debug!("telemetry: {event} not sent: {}", failed.map_or_else(|e| e.to_string(), |c| format!("status {c}")));
            let _ = with_counts(dir, role, |m| {
                for (k, v) in counts {
                    *m.entry(k).or_insert(0) += v;
                }
            });
        }
    }
}

fn notice(dir: &Path, s: &Settings) {
    info!("telemetry: kib sends anonymous usage statistics once a day to PostHog (US, {}): its version, role, OS, architecture, kernel, \
        environment and kind of hardware, cluster sizes and shapes in ranges, the features in use, well-known public projects and images, client families, \
        latencies and usage counters, and an event per first-time milestone, under a random installation id ({}); never names, private \
        images, addresses, labels' values, logs, messages or secrets. Stop it with `kib telemetry off` (or `telemetry: off` in kib's \
        configuration, DO_NOT_TRACK=1 or KIB_TELEMETRY=0). Details: {DOC}", s.endpoint, id_file(dir).display());
}

/// Starts telemetry for a daemon (server, node, serve) keeping its state in `dir`: the
/// notice on the first start, a report then, one a day after, in a thread of its own.
pub fn start(role: &'static str, dir: &Path, s: Settings) {
    if !s.on {
        debug!("telemetry: off ({})", s.why);
        return;
    }
    if s.key.is_empty() {
        debug!("telemetry: this build has no project key: nothing is sent");
        return;
    }
    let Some((id, new)) = id_of(dir) else {
        debug!("telemetry: no id can be kept in {}: nothing is sent", dir.display());
        return;
    };
    MODE.store(MEMORY, Relaxed);
    let _ = DIR.set(dir.to_path_buf());
    let _ = ROLE.set(role);
    panic_hook();
    if new {
        notice(dir, &s);
    } else {
        count("restarts");
    }
    let dir = dir.to_path_buf();
    let _ = std::thread::Builder::new().name("telemetry".into()).spawn(move || {
        if new {
            // A few seconds in, for the figures of a started process.
            std::thread::sleep(Duration::from_secs(10));
            flush(&dir, role);
            if !stopped() {
                report(&dir, &s, "kib_install", &id, role);
                milestones(&dir, &s, &id, role, false);
            }
        }
        loop {
            std::thread::sleep(FLUSH);
            flush(&dir, role);
            if stopped() {
                let _ = std::fs::remove_file(state(&dir, role, "next.json"));
                continue;
            }
            let next = current(&dir, "kib_heartbeat", &id, &s.key, role, &with_counts(&dir, role, |m| m.clone()).unwrap_or_default());
            let _ = std::fs::write(state(&dir, role, "next.json"), serde_json::to_vec_pretty(&next).unwrap_or_default());
            let due = due(last_sent(&dir, role), crate::util::unix());
            if due {
                report(&dir, &s, "kib_heartbeat", &id, role);
            }
            milestones(&dir, &s, &id, role, due);
        }
    });
}

/// Whether `kib telemetry off` was said since this kib started: looked at before anything is
/// sent, so that it need not be restarted. Said once in the log.
fn stopped() -> bool {
    static SAID: OnceLock<()> = OnceLock::new();
    let kept = kept_off();
    if let Some(why) = &kept {
        SAID.get_or_init(|| info!("telemetry: {why}: nothing more is sent"));
    }
    kept.is_some()
}

/// Where a command keeps its telemetry state: --dir; else kib's own directory when it can
/// write there (the daemon's, whose reports then carry the command's counts); else the
/// user's state directory.
pub fn client_dir(given: Option<&str>) -> Option<PathBuf> {
    if let Some(d) = given {
        return Some(PathBuf::from(d));
    }
    #[cfg(unix)]
    {
        let ours = Path::new("/var/lib/kib");
        let c = std::ffi::CString::new("/var/lib/kib").ok()?;
        if ours.is_dir() && unsafe { libc::access(c.as_ptr(), libc::W_OK) } == 0 {
            return Some(ours.to_path_buf());
        }
        let base = std::env::var_os("XDG_STATE_HOME").map(PathBuf::from).or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/state")))?;
        return Some(base.join("kib"));
    }
    #[cfg(not(unix))]
    {
        let base = std::env::var_os("LOCALAPPDATA").map(PathBuf::from).or_else(|| std::env::var_os("USERPROFILE").map(|h| PathBuf::from(h).join(".local/state")))?;
        Some(base.join("kib"))
    }
}

/// Telemetry for a command (`cmd`): counted in the counters file; when a report is due, it
/// goes in a thread the command does not wait for (one that ends first leaves it for the
/// next command).
pub fn client(cmd: &str, dir: Option<PathBuf>, s: Settings) {
    if !s.on || s.key.is_empty() {
        return;
    }
    let Some(dir) = dir else { return };
    let Some((id, new)) = id_of(&dir) else { return };
    let _ = DIR.set(dir.clone());
    MODE.store(FILE, Relaxed);
    if new {
        notice(&dir, &s);
    }
    command(cmd);
    if new || due(last_sent(&dir, "client"), crate::util::unix()) {
        let event = if new { "kib_install" } else { "kib_heartbeat" };
        let _ = std::thread::Builder::new().name("telemetry".into()).spawn(move || report(&dir, &s, event, &id, "client"));
    }
}

/// `kib telemetry show`: whether it is on, and the JSON a report would carry now.
pub fn show(dir: &Path, s: &Settings) -> String {
    // The disk and filesystem of the report are this directory's, as when it goes.
    let _ = DIR.set(dir.to_path_buf());
    let mut out = String::new();
    if !s.on {
        out.push_str(&format!("telemetry: off ({}): nothing is sent.\n", s.why));
    } else if s.key.is_empty() {
        out.push_str("telemetry: on, but this build has no PostHog project key: nothing is sent.\n");
    } else {
        out.push_str(&format!("telemetry: on: one report a day to {}.\n", s.endpoint));
    }
    // The daemons' own, refreshed every few minutes, with their counters so far; else a command's.
    let mut bodies = Vec::new();
    for role in ROLES.iter().filter(|r| **r != "client") {
        let file = state(dir, role, "next.json");
        let fresh = std::fs::metadata(&file).and_then(|m| m.modified()).ok().and_then(|t| t.elapsed().ok()).is_some_and(|age| age < FLUSH * 3);
        if let Some(mut v) = fresh.then(|| std::fs::read(&file).ok().and_then(|b| serde_json::from_slice::<Value>(&b).ok())).flatten() {
            v["api_key"] = json!(s.key);
            bodies.push((format!("The report kib {role} of {} would send now:\n", dir.display()), v));
        }
    }
    if bodies.is_empty() {
        let id = std::fs::read_to_string(id_file(dir)).ok().map(|i| i.trim().to_string()).filter(|i| !i.is_empty());
        let said = match id {
            Some(_) => "The report kib's commands would send now (no daemon reported here in the last 15 minutes):\n",
            None => "The report kib's commands would send now (no id yet: this one is an example, the real one is made at the first report):\n",
        };
        let counts: BTreeMap<String, u64> = std::fs::read(state(dir, "client", "counts.json")).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default();
        let counts = counts.into_iter().filter(|(k, _)| allowed(k)).collect();
        bodies.push((said.to_string(), current(dir, "kib_heartbeat", &id.unwrap_or_else(crate::util::uid), &s.key, "client", &counts)));
    }
    for (said, body) in bodies {
        out.push_str(&said);
        out.push_str(&serde_json::to_string_pretty(&body).unwrap_or_default());
        out.push('\n');
    }
    out
}

/// The configuration text with telemetry turned on or off: its `telemetry:` line (commented
/// out or not) replaced, else one added.
pub fn set_in_config(text: &str, on: bool) -> String {
    let line = if on { "telemetry: on" } else { "telemetry: off" };
    let mut done = false;
    let mut out: Vec<String> = text.lines().map(|l| {
        let bare = l.trim_start_matches('#').trim_start();
        if !done && !l.starts_with(' ') && bare.starts_with("telemetry:") {
            done = true;
            line.to_string()
        } else {
            l.to_string()
        }
    }).collect();
    if !done {
        out.push(line.to_string());
    }
    out.join("\n") + "\n"
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The compiled-in key is a PostHog project key (phc_, public and write-only), never a
    /// personal one (phx_, which reads and administers the account).
    #[test]
    fn the_key_is_a_project_key() {
        assert!(KEY.is_empty() || (KEY.starts_with("phc_") && KEY.len() > 20 && KEY.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')), "not a phc_ project key");
    }

    fn env_of(pairs: &'static [(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
        move |k| pairs.iter().find(|(n, _)| *n == k).map(|(_, v)| v.to_string())
    }

    #[test]
    fn on_by_default_off_by_config_or_environment() {
        let s = settings(None, None, None, &env_of(&[]));
        assert!(s.on);
        assert_eq!((s.key.as_str(), s.endpoint.as_str()), (KEY, ENDPOINT));
        for off in ["off", "false", "0", "no", "OFF"] {
            assert!(!settings(Some(off), None, None, &env_of(&[])).on, "{off}");
        }
        assert!(settings(Some("on"), None, None, &env_of(&[])).on);
        assert!(!settings(None, None, None, &env_of(&[("DO_NOT_TRACK", "1")])).on);
        assert!(!settings(None, None, None, &env_of(&[("DO_NOT_TRACK", "true")])).on);
        assert!(settings(None, None, None, &env_of(&[("DO_NOT_TRACK", "0")])).on);
        assert!(settings(None, None, None, &env_of(&[("DO_NOT_TRACK", "")])).on);
        assert!(!settings(None, None, None, &env_of(&[("KIB_TELEMETRY", "0")])).on);
        assert!(!settings(Some("on"), None, None, &env_of(&[("KIB_TELEMETRY", "off")])).on, "the environment wins over the configuration");
        assert!(settings(None, None, None, &env_of(&[("KIB_TELEMETRY", "1")])).on);
        let s = settings(None, Some("phc_test"), Some("http://127.0.0.1:1/"), &env_of(&[]));
        assert_eq!((s.key.as_str(), s.endpoint.as_str()), ("phc_test", "http://127.0.0.1:1/"));
    }

    #[test]
    fn a_report_a_day() {
        assert!(due(None, 1000));
        assert!(!due(Some(1000), 1000));
        assert!(!due(Some(1000), 1000 + DAY - 1));
        assert!(due(Some(1000), 1000 + DAY));
        assert!(due(Some(1000), 999), "the clock went back");
    }

    #[test]
    fn ranges() {
        assert_eq!(range(0), "0");
        assert_eq!(range(1), "1-10");
        assert_eq!(range(10), "1-10");
        assert_eq!(range(11), "11-100");
        assert_eq!(range(100), "11-100");
        assert_eq!(range(101), "101-1000");
        assert_eq!(range(5000), "1001-10000");
        assert_eq!(bytes_range(5 << 20), "<10MB");
        assert_eq!(bytes_range(300 << 20), "100MB-1GB");
        assert_eq!(duration_bucket(Duration::from_millis(400)), "<1s");
        assert_eq!(duration_bucket(Duration::from_secs(7)), "5-15s");
        assert_eq!(duration_bucket(Duration::from_secs(4000)), "5m+");
        assert_eq!(kernel_version("6.12.48+deb13-amd64"), "6.12");
        assert_eq!(kernel_version("6.18.58.1-microsoft-standard-WSL2"), "6.18");
        assert_eq!(kernel_version("weird"), "unknown");
    }

    #[test]
    fn names_only_from_the_lists() {
        assert_eq!(api_key("LIST", "", "pods"), "api.LIST.Pod");
        assert_eq!(api_key("APPLY", "apps", "deployments"), "api.APPLY.Deployment");
        assert_eq!(api_key("GET", "acme.example.com", "widgets"), "api.GET.custom");
        assert_eq!(api_key("GET", "metrics.k8s.io", "pods"), "api.GET.other");
        assert_eq!(api_key("GET", "", ""), "api.GET.nonresource");
        assert_eq!(api_key("FROB", "", "pods"), "api.OTHER.Pod");
        assert!(allowed("api.LIST.Pod") && allowed("error.ErrImagePull") && allowed("pod_start.<1s") && allowed("format.read.toon"));
        assert!(!allowed("api.LIST.secret-db") && !allowed("error.connection refused") && !allowed("command.rm") && !allowed("whatever"));
        assert_eq!(cni_name(&json!({"plugins": [{"type": "calico"}, {"type": "portmap"}]})), "calico");
        assert_eq!(cni_name(&json!({"type": "bridge"})), "bridge");
        assert_eq!(cni_name(&json!({"plugins": [{"type": "corp-net-10.1.2.3"}]})), "other");
        assert_eq!(csi_name("driver.longhorn.io"), "driver.longhorn.io");
        assert_eq!(csi_name("storage.acme-prod.corp.example"), "other");
    }

    fn labels(verb: &str, group: &str, version: &str, resource: &str) -> [String; 6] {
        [verb.into(), group.into(), version.into(), resource.into(), String::new(), String::new()]
    }

    /// The counters a request adds, as the API server counts them (family and latency too).
    fn count_request(counts: &mut BTreeMap<String, u64>, l: [String; 6], code: u16, ua: &str, ms: u64) {
        let a = agent_of(ua);
        let lr = [l[0].as_str(), l[1].as_str(), l[2].as_str(), l[3].as_str(), l[4].as_str(), l[5].as_str()];
        let mut keys = request_keys(&lr, code, a);
        keys.push(format!("client.{}", a.name()));
        let b = HIST.iter().position(|t| ms <= *t).unwrap_or(HIST.len());
        keys.push(format!("lat.{}.{b}", if VERBS.contains(&l[0].as_str()) { l[0].as_str() } else { "OTHER" }));
        for k in keys {
            assert!(allowed(&k), "{k} is made but not allowed");
            *counts.entry(k).or_insert(0) += 1;
        }
    }

    #[test]
    fn the_payload_has_every_field() {
        let mut counts = BTreeMap::new();
        for k in [api_key("LIST", "", "pods"), api_key("LIST", "", "pods"), "error.ErrImagePull".into(), "pod_starts".into(), "pod_start.1-5s".into(), "command.apply".into(), "format.read.yaml".into(),
            "restarts".into(), "eviction.taint".into(), "probe_failure.liveness".into(), "unsupported.pv_iscsi".into(), "unknown_fields.strict".into(), "panic.src/rt.rs:42".into()] {
            assert!(allowed(&k), "{k}");
            *counts.entry(k).or_insert(0) += 1;
        }
        count_request(&mut counts, labels("GET", "apps", "v1", "deployments"), 200, "kubectl/v1.35.2 (linux/amd64) kubernetes/abcdef", 3);
        count_request(&mut counts, labels("GET", "batch", "v1beta1", "cronjobs"), 404, "Helm/3.16.2", 1);
        counts.insert("lat.schedule.9".into(), 4);
        counts.insert("lat.pod_start.10".into(), 2);
        counts.insert("image_pull_bytes".into(), 50 << 20);
        let mut features = Map::new();
        features.insert("cni".into(), json!("calico"));
        let objs = [("nodes//a", "{}"), ("nodes//b", "{}"), ("pods/x/p", r#"{"spec":{"containers":[{"image":"nginx:1.27","livenessProbe":{"httpGet":{"port":80}}}]},"status":{"phase":"Running","qosClass":"BestEffort"}}"#),
            ("pods/x/q", r#"{"spec":{"containers":[{"image":"nginx"}]}}"#), ("deployments/x/d", "{}"), ("services/x/s", r#"{"spec":{"type":"NodePort"}}"#),
            ("customresourcedefinitions//certificates.cert-manager.io", "{}"), ("secrets/x/h", r#"{"type":"helm.sh/release.v1"}"#)];
        let f = cluster_figures(objs.into_iter());
        assert_eq!(f.milestones, ["first_pod_running", "first_deployment", "first_helm_release", "first_crd", "first_multi_node"]);
        let p = build("kib_heartbeat", "0b6ad2c8-5c29-4d0d-9a3f-3d61e0c0e1a1", "phc_x", "serve", &counts, &features, &f.map, 24);
        assert_eq!(p["event"], "kib_heartbeat");
        assert_eq!(p["api_key"], "phc_x");
        assert_eq!(p["distinct_id"], "0b6ad2c8-5c29-4d0d-9a3f-3d61e0c0e1a1");
        let pr = &p["properties"];
        assert_eq!(pr["$process_person_profile"], false);
        assert_eq!(pr["$geoip_disable"], true);
        // Not null: PostHog would write the sender's address over it.
        assert_eq!(pr["$ip"], "0.0.0.0");
        assert_eq!(pr["kib_version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(pr["role"], "serve");
        assert_eq!(pr["os"], "linux");
        assert!(pr["kernel"].as_str().unwrap().split('.').count() == 2 || pr["kernel"] == "unknown");
        assert!(pr["process"]["rss"].is_string() && pr["process"]["cpu_percent"].is_number() && pr["process"]["uptime_hours"].is_number());
        for k in ["virtualization", "cloud", "cgroup", "filesystem", "cpu_vendor", "install_method", "launcher", "init", "libc", "kernel_flavor", "swap", "selinux"] {
            assert!(pr["environment"][k].is_string(), "environment.{k}");
        }
        for k in ["machine", "board", "cpu_level", "numa_nodes", "disk", "disk_size", "network", "link_speed", "ip_families"] {
            assert!(pr["hardware"][k].is_string(), "hardware.{k}");
        }
        assert!(pr["cpu_threads"].is_string() && pr.get("cpus").is_none());
        // Every field is in TELEMETRY.md.
        let doc = include_str!("../TELEMETRY.md");
        let (fields, _) = doc.split_once("A full sample").unwrap();
        for part in [pr, &pr["environment"], &pr["hardware"], &pr["process"], &pr["cluster"], &pr["usage"]] {
            for k in part.as_object().unwrap().keys() {
                assert!(fields.split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '$').any(|w| w == k), "{k} is not in TELEMETRY.md");
            }
        }
        let c = &pr["cluster"];
        assert_eq!(c["nodes"], "1-10");
        assert_eq!(c["pods"], "1-10");
        assert_eq!(c["pods_running"], "1-10");
        assert_eq!(c["workloads"]["deployments"], "1-10");
        assert_eq!(c["workloads"]["statefulsets"], "0");
        assert_eq!(c["services_by_type"]["NodePort"], "1-10");
        assert_eq!(c["helm_releases"], "1-10");
        assert_eq!(c["ecosystem"], json!({"projects": ["cert-manager"], "custom_crd_groups": "0"}));
        assert_eq!(c["pod_features_percent"]["liveness_probe"], 50);
        assert_eq!(c["probe_types"]["http"], "1-10");
        assert_eq!(c["qos_classes"]["BestEffort"], "1-10");
        assert_eq!(c["images"]["distinct"], "1-10");
        assert_eq!(c["images"]["registries"]["docker_library"], "1-10");
        assert_eq!(c["images"]["public"], json!({"nginx": "1-10"}));
        assert_eq!(c["images"]["pinning"], json!({"latest": "1-10", "tag": "1-10", "digest": "0"}));
        assert_eq!(pr["features"]["cni"], "calico");
        let u = &pr["usage"];
        assert_eq!(u["api_requests"]["LIST Pod"], 2);
        assert_eq!(u["errors"]["ErrImagePull"], 1);
        assert_eq!(u["commands"]["apply"], 1);
        assert_eq!(u["formats_read"]["yaml"], 1);
        assert_eq!(u["pod_starts"], 1);
        assert_eq!(u["pod_start_seconds"]["1-5s"], 1);
        assert_eq!(u["pod_start_seconds"]["<1s"], 0);
        assert_eq!(u["image_pull_bytes"], "10-100MB");
        assert_eq!(u["oom_kills"], 0);
        assert_eq!(u["restarts"], 1);
        assert_eq!(u["clients"], json!({"kubectl": 1, "helm": 1}));
        assert_eq!(u["client_versions"], json!({"helm 3 16": 1, "kubectl 1 35": 1}));
        assert_eq!(u["compat_gaps"], json!({"404 GET batch/v1beta1/cronjobs": 1}));
        assert_eq!(u["api_latency_ms"]["GET"], json!({"p50": 1, "p95": 5, "p99": 5, "count": 2}));
        assert_eq!(u["scheduling_latency_ms"], json!({"p50": 1000, "p95": 1000, "count": 4}));
        assert_eq!(u["pod_start_ms"], json!({"p50": 2500, "p95": 2500, "count": 2}));
        assert_eq!(u["evictions"], json!({"taint": 1}));
        assert_eq!(u["probe_failures"], json!({"liveness": 1}));
        assert_eq!(u["unsupported"], json!({"pv_iscsi": 1}));
        assert_eq!(u["unknown_fields"], json!({"strict": 1}));
        assert_eq!(u["panics"], json!({"src/rt.rs:42": 1}));
        assert!(u["requests_per_minute"].is_string() && u["watches_open"].is_string());
        assert!(p["timestamp"].as_str().unwrap().ends_with('Z'));
    }

    fn hostname() -> String {
        #[cfg(unix)]
        {
            let mut b = [0u8; 256];
            unsafe { libc::gethostname(b.as_mut_ptr() as *mut libc::c_char, b.len()) };
            String::from_utf8_lossy(&b[..b.iter().position(|c| *c == 0).unwrap_or(0)]).into_owned()
        }
        #[cfg(not(unix))]
        std::env::var("COMPUTERNAME").unwrap_or_default()
    }

    /// Whatever a cluster holds, none of its names, addresses or contents reach the payload.
    #[test]
    fn nothing_sensitive_is_sent() {
        let mut sensitive = vec!["secret-db", "registry.corp.example", "team/app", "app:1.2", "1.2\"", "acme", "acme-prod", "node1.corp.example", "10.1.2.3",
            "s3cr3t-token", "payments", "billing", "invoices", "bob@acme.com", "acme.com/owner", "acme-deployer", "acme-rt", "/data/acme"];
        let host = hostname();
        if host.len() > 3 {
            sensitive.push(&host);
        }
        let pod = json!({"metadata": {"name": "secret-db", "namespace": "acme-prod", "labels": {"team": "payments", "app.kubernetes.io/name": "secret-db"},
                "annotations": {"kubernetes.io/config.mirror": "x", "acme.com/owner": "bob@acme.com"}},
            "spec": {"nodeName": "node1.corp.example", "hostUsers": false, "priorityClassName": "acme-critical", "runtimeClassName": "acme-rt",
                "nodeSelector": {"acme.com/pool": "payments"}, "volumes": [{"name": "secret-db", "hostPath": {"path": "/data/acme"}}],
                "containers": [{"name": "db", "image": "registry.corp.example/team/app:1.2",
                "env": [{"name": "TOKEN", "value": "s3cr3t-token"}], "securityContext": {"seccompProfile": {"type": "Localhost", "localhostProfile": "acme.json"}},
                "readinessProbe": {"exec": {"command": ["/bin/acme-check", "secret-db"]}}}]},
            "status": {"podIP": "10.1.2.3", "hostIP": "10.1.2.3", "phase": "Running", "message": "Back-off pulling image registry.corp.example/team/app:1.2"}}).to_string();
        let node = json!({"metadata": {"name": "node1.corp.example", "labels": {"kubernetes.io/hostname": "node1.corp.example"}},
            "status": {"addresses": [{"type": "InternalIP", "address": "10.1.2.3"}, {"type": "Hostname", "address": "node1.corp.example"}],
                "allocatable": {"nvidia.com/gpu": "2", "acme.com/fpga": "1"}, "nodeInfo": {"containerRuntimeVersion": "acme-rt://3.1"}}}).to_string();
        let svc = json!({"metadata": {"name": "secret-db", "annotations": {"acme.com/owner": "bob@acme.com"}}, "spec": {"type": "LoadBalancer", "loadBalancerIP": "10.1.2.3"}}).to_string();
        let helm = json!({"metadata": {"name": "sh.helm.release.v1.secret-db.v1"}, "type": "helm.sh/release.v1", "data": {"release": "s3cr3t-token"}}).to_string();
        let objs = [("pods/acme-prod/secret-db", pod.as_str()), ("nodes//node1.corp.example", &node), ("nodes//node2.corp.example", &node),
            ("namespaces//acme-prod", "{}"), ("services/acme-prod/secret-db", &svc), ("secrets/acme-prod/sh.helm.release.v1.secret-db.v1", &helm),
            ("customresourcedefinitions//invoices.billing.acme.internal", "{}"), ("invoices.billing.acme.internal/acme-prod/secret-db", "{}"),
            ("csidrivers//storage.acme-prod.corp.example", "{}"), ("csidrivers//driver.longhorn.io", "{}")];
        let f = cluster_figures(objs.into_iter());
        let mut counts = BTreeMap::new();
        // Requests as clients send them: a private CRD's (404: not served), a private agent's.
        count_request(&mut counts, labels("GET", "billing.acme.internal", "v1", "invoices"), 404, "acme-deployer/3.1", 2);
        count_request(&mut counts, labels("LIST", "", "v1", "pods"), 200, "acme-deployer/3.1 (linux/amd64) kubernetes/$Format", 7);
        count_request(&mut counts, labels("GET", "apps", "v1", "secret-db"), 404, "kubectl/v1.35.0 (linux/amd64) kubernetes/acme", 1);
        count_request(&mut counts, labels("secret-db", "acme.com", "v3.1", "secret-db"), 501, "secret-db/3.1", 1);
        // What callers might hand over by mistake: names where kinds go, messages where reasons go.
        for k in [api_key("GET", "acme-prod.corp.example", "secret-db"), api_key("secret-db", "", "pods"), format!("error.{}", "pull registry.corp.example/app:1 from 10.1.2.3"),
            "api.GET.secret-db".into(), "command.acme-prod".into(), "node1.corp.example".into(), format!("panic.{}", panic_site("/home/bob/.cargo/registry/src/acme-1.2/src/lib.rs", 3)),
            "panic./home/bob/src/x.rs:1".into(), "unsupported.secret-db".into(), "eviction.secret-db".into(), "gap.404.GET.billing.acme.internal/v1/invoices".into(),
            "client.acme-deployer".into(), "client.kubectl.acme.1".into()] {
            if allowed(&k) {
                *counts.entry(k).or_insert(0) += 1;
            }
        }
        let mut features = Map::new();
        features.insert("cni".into(), json!(cni_name(&json!({"plugins": [{"type": "node1.corp.example"}]}))));
        features.insert("runtime".into(), json!(runtime_name("acme-rt://3.1.4")));
        let p = build("kib_heartbeat", &crate::util::uid(), "phc_x", "serve", &counts, &features, &f.map, 0).to_string();
        for s in &sensitive {
            assert!(!p.contains(s), "{s} in {p}");
        }
        // The pod's features are counted, by marker only.
        let v: Value = serde_json::from_str(&p).unwrap();
        let c = &v["properties"]["cluster"];
        assert_eq!(c["pods_with_user_namespaces"], "1-10");
        assert_eq!(c["pods_with_seccomp"], "1-10");
        assert_eq!(c["static_pods"], "1-10");
        assert_eq!(c["csi_drivers"], json!(["driver.longhorn.io", "other"]));
        assert_eq!(c["ecosystem"], json!({"projects": [], "custom_crd_groups": "1-10"}));
        assert_eq!(c["images"]["registries"]["private"], "1-10");
        assert_eq!(c["images"]["public"], json!({}));
        assert_eq!(c["gpus"]["nvidia"], "1-10");
        assert_eq!(c["node_runtimes"]["other"], "1-10");
        assert_eq!(c["services_by_type"]["LoadBalancer"], "1-10");
        assert_eq!(c["helm_releases"], "1-10");
        assert_eq!(c["seccomp_profiles"]["Localhost"], "1-10");
        assert_eq!(c["volume_types"]["hostPath"], "1-10");
        assert_eq!(c["well_known_labels_percent"]["app.kubernetes.io/name"], 100);
        let u = &v["properties"]["usage"];
        assert_eq!(u["api_requests"], json!({"GET custom": 2, "GET other": 1, "LIST Pod": 1, "OTHER Pod": 1, "OTHER custom": 1}));
        assert_eq!(u["compat_gaps"], json!({"404 GET other/-/-": 1, "404 GET apps/v1/other": 1, "501 OTHER other/-/-": 1}));
        assert_eq!(u["clients"], json!({"kubectl": 1, "client-go": 1, "other": 2}));
        assert_eq!(u["client_versions"], json!({"kubectl 1 35": 1}));
        assert_eq!(u["panics"], json!({"other": 1}));
        assert_eq!(v["properties"]["features"]["runtime"], "other");
    }

    /// The largest report kib could make stays well under PostHog's limits: every list full.
    #[test]
    fn a_full_report_stays_under_32_kb() {
        let mut counts = BTreeMap::new();
        let mut put = |k: String| {
            assert!(allowed(&k), "{k}");
            counts.insert(k, 123_456_789u64);
        };
        for v in VERBS {
            for r in crate::obj::RES {
                put(api_key(v, r.group, r.name));
            }
            put(api_key(v, "acme.example", "x"));
            put(api_key(v, "", ""));
            for b in 0..NB {
                put(format!("lat.{v}.{b}"));
            }
            for code in [404, 405, 501] {
                for r in crate::obj::RES {
                    put(format!("gap.{code}.{v}.{}", gap_gvr(r.group, "v9beta9", r.name)));
                }
                for (g, _) in PROJECTS {
                    put(format!("gap.{code}.{v}.{}", gap_gvr(g, "v1alpha1", "things")));
                }
            }
        }
        for b in 0..NB {
            put(format!("lat.schedule.{b}"));
            put(format!("lat.pod_start.{b}"));
        }
        for c in CLIENTS {
            put(format!("client.{c}"));
        }
        for a in 0..100 {
            put(format!("client.kubectl.1.{a}"));
            put(format!("client.helm.3.{a}"));
            put(format!("panic.src/some_long_module/name{a}.rs:{}", 100_000 + a));
        }
        for list in [ERRORS, COMMANDS, UNSUPPORTED, EVICTIONS, PROBES, SCALARS] {
            for e in list {
                for k in [format!("error.{e}"), format!("command.{e}"), format!("unsupported.{e}"), format!("eviction.{e}"), format!("probe_failure.{e}"), e.to_string()] {
                    if allowed(&k) {
                        put(k);
                    }
                }
            }
        }
        put("unknown_fields.strict".into());
        put("unknown_fields.warn".into());
        for (_, b) in DURATIONS {
            put(format!("pod_start.{b}"));
            put(format!("image_pull_time.{b}"));
        }
        // A cluster using every image, project, feature and volume type there is.
        let mut objs: Vec<(String, String)> = Vec::new();
        for (i, (g, _)) in PROJECTS.iter().enumerate() {
            objs.push((format!("customresourcedefinitions//things{i}.{g}"), "{}".into()));
        }
        for i in 0..2000 {
            objs.push((format!("customresourcedefinitions//things.private{i}.example"), "{}".into()));
        }
        let vols: Vec<Value> = VOLUMES.iter().map(|v| json!({"name": "v", *v: {}})).collect();
        let containers: Vec<Value> = PUBLIC_IMAGES.iter().map(|i| json!({"image": format!("{i}@sha256:abc"), "livenessProbe": {"grpc": {}}, "resources": {"requests": {"cpu": "1"}}})).collect();
        for i in 0..20_000 {
            let pod = json!({"metadata": {"labels": LABEL_KEYS.iter().map(|k| (k.to_string(), json!("x"))).collect::<Map<String, Value>>()},
                "spec": {"volumes": vols, "containers": containers, "initContainers": [{"image": format!("private.example/img{i}:v1"), "restartPolicy": "Always"}]},
                "status": {"phase": "Running", "qosClass": "Burstable"}});
            objs.push((format!("pods/ns/p{i}"), pod.to_string()));
        }
        for k in KINDS {
            objs.push((format!("{}/ns/x", k.0), r#"{"spec":{"type":"ExternalName"}}"#.into()));
        }
        let f = cluster_figures(objs.iter().map(|(k, v)| (k.as_str(), v.as_str())));
        let mut features = Map::new();
        for k in ["device_plugins", "cdi_runtime_handlers", "userns_range", "seccomp_default", "service_proxy", "simulated", "kubeconfig_join", "tls"] {
            features.insert(k.into(), json!(true));
        }
        features.insert("cni".into(), json!("ovn-k8s-cni-overlay"));
        features.insert("runtime".into(), json!("kata-runtime 123.456"));
        features.insert("config_format".into(), json!("toon"));
        let mut p = build("kib_heartbeat", &crate::util::uid(), "phc_0123456789012345678901234567890123456789012", "serve", &counts, &features, &f.map, 24);
        let d = std::env::temp_dir().join(format!("kib-telemetry-{}", crate::util::hex(&crate::util::random(4))));
        p["properties"]["lifecycle"] = Value::Object(lifecycle(&d, crate::util::unix()));
        let text = p.to_string();
        assert!(text.len() < 32 * 1024, "{} bytes: {}", text.len(), serde_json::to_string_pretty(&p).unwrap());
        assert_eq!(p["properties"]["cluster"]["images"]["public"].as_object().unwrap().len(), PUBLIC_IMAGES.len());
    }

    #[test]
    fn clients_by_family() {
        let fam = |ua: &str| {
            let a = agent_of(ua);
            (a.name(), a.1, a.2)
        };
        assert_eq!(fam("kubectl/v1.35.2 (linux/amd64) kubernetes/0123abc"), ("kubectl", 1, 35));
        assert_eq!(fam("Helm/3.16.2"), ("helm", 3, 16));
        assert_eq!(fam("helm/v4.0.0 (linux/amd64) kubernetes/$Format"), ("helm", 4, 0));
        assert_eq!(fam("kib/0.5.39"), ("kib", 0, 0));
        assert_eq!(fam("argocd-application-controller/v0.0.0 (linux/amd64) kubernetes/$Format"), ("argocd", 0, 0));
        assert_eq!(fam("kustomize-controller/v1.4.0 (linux/amd64) kubernetes/$Format"), ("flux", 0, 0));
        assert_eq!(fam("HashiCorp/1.0 Terraform/1.9.0"), ("terraform", 0, 0));
        assert_eq!(fam("k9s/v0.32.5 (linux/amd64)"), ("k9s", 0, 0));
        assert_eq!(fam("OpenAPI-Generator/31.0.0/python"), ("python", 0, 0));
        assert_eq!(fam("Kubernetes Java Client/21.0.0"), ("java", 0, 0));
        assert_eq!(fam("Mozilla/5.0 (X11; Linux x86_64)"), ("browser", 0, 0));
        assert_eq!(fam("calico-node/v0.0.0 (linux/amd64) kubernetes/$Format"), ("client-go", 0, 0));
        assert_eq!(fam("acme-deployer/3.1"), ("other", 0, 0));
        assert_eq!(fam("kubectl/vX.Y"), ("kubectl", 0, 0));
        assert_eq!(fam(""), ("other", 0, 0));
    }

    #[test]
    fn gaps_projects_images_and_sites() {
        assert_eq!(gap_gvr("batch", "v1beta1", "cronjobs"), "batch/v1beta1/cronjobs");
        assert_eq!(gap_gvr("", "v1", "bindings"), "core/v1/bindings");
        assert_eq!(gap_gvr("apps", "v1", "widgets"), "apps/v1/other");
        assert_eq!(gap_gvr("acme.cert-manager.io", "v1", "orders"), "cert-manager/v1/custom");
        assert_eq!(gap_gvr("metrics.k8s.io", "v1beta1", ""), "metrics.k8s.io/v1beta1/-");
        assert_eq!(gap_gvr("billing.acme.internal", "v1", "invoices"), "other/-/-");
        assert_eq!(gap_gvr("apps", "version-1.2", "deployments"), "apps/other/deployments");
        assert!(served("apps", "v1", "deployments") && !served("apps", "v1beta2", "deployments") && served("", "v1", ""));
        assert!(version_ok("v1") && version_ok("v2beta1") && version_ok("v1alpha3") && !version_ok("v1.2") && !version_ok("vbeta") && !version_ok("v123"));
        assert_eq!(crd_project("acme.cert-manager.io"), Some("cert-manager"));
        assert_eq!(crd_project("cert-manager.io"), Some("cert-manager"));
        assert_eq!(crd_project("kueue.x-k8s.io"), Some("kueue"));
        assert_eq!(crd_project("infrastructure.cluster.x-k8s.io"), Some("cluster-api"));
        assert_eq!(crd_project("crd.projectcalico.org"), Some("calico"));
        assert_eq!(crd_project("notcert-manager.io"), None);
        assert_eq!(image_class("nginx"), ("docker_library", Some("nginx"), "latest"));
        assert_eq!(image_class("docker.io/library/postgres:17"), ("docker_library", Some("postgres"), "tag"));
        assert_eq!(image_class("grafana/grafana:11.0.0"), ("docker_hub", Some("grafana/grafana"), "tag"));
        assert_eq!(image_class("registry.k8s.io/pause:3.10"), ("registry_k8s", Some("registry.k8s.io/pause"), "tag"));
        assert_eq!(image_class("quay.io/prometheus/prometheus@sha256:abc"), ("quay", Some("quay.io/prometheus/prometheus"), "digest"));
        assert_eq!(image_class("ghcr.io/acme/app:latest"), ("ghcr", None, "latest"));
        assert_eq!(image_class("registry.corp.example/team/app:1.2"), ("private", None, "tag"));
        assert_eq!(image_class("registry.corp.example/library/nginx"), ("private", None, "latest"));
        assert_eq!(image_class("localhost:5000/nginx:1"), ("private", None, "tag"));
        assert_eq!(image_class("europe-docker.pkg.dev/p/r/i:1"), ("gcr", None, "tag"));
        assert_eq!(panic_site("src/rt.rs", 12), "src/rt.rs:12");
        assert_eq!(panic_site("src/rt/init.rs", 7), "src/rt/init.rs:7");
        assert_eq!(panic_site("/home/bob/.cargo/registry/src/index/serde-1.0/src/de.rs", 3), "other");
        assert_eq!(panic_site("library/core/src/option.rs", 3), "other");
        assert!(allowed("panic.src/rt.rs:12") && !allowed("panic./home/bob/x.rs:1") && !allowed("panic.src/Bob.rs:1"));
        assert!(allowed("gap.404.GET.apps/v1/other") && allowed("gap.501.OTHER.other/-/-") && !allowed("gap.404.GET.billing.acme.internal/v1/invoices") && !allowed("gap.404.GET.other/v1/x"));
        assert!(allowed("client.kubectl.1.35") && !allowed("client.acme.1.2") && !allowed("client.kubectl.v1.x") && allowed("client.other"));
        assert!(allowed("lat.GET.16") && allowed("lat.schedule.0") && !allowed("lat.GET.17") && !allowed("lat.GET.01") && !allowed("lat.acme.1"));
    }

    #[test]
    fn percentiles_from_buckets() {
        let mut c = BTreeMap::new();
        c.insert("lat.GET.0".to_string(), 50);
        c.insert("lat.GET.5".to_string(), 45);
        c.insert("lat.GET.10".to_string(), 4);
        c.insert("lat.GET.16".to_string(), 1);
        assert_eq!(percentiles(&c, "GET", &[50, 95, 99, 100]).unwrap(), json!({"p50": 1, "p95": 50, "p99": 2500, "p100": 600_000, "count": 100}).as_object().unwrap().clone());
        assert!(percentiles(&c, "LIST", &[50]).is_none());
        assert_eq!(share(0, 10), 0);
        assert_eq!(share(1, 100), 1);
        assert_eq!(share(5, 100), 10);
        assert_eq!(share(1, 3), 30);
        assert_eq!(share(3, 3), 100);
    }

    #[test]
    fn environment_from_fixed_lists() {
        assert_eq!(virtualization("docker", "", false, false, "", "", false, false), "docker");
        assert_eq!(virtualization("acme-jail", "", false, false, "", "", false, false), "container_other");
        assert_eq!(virtualization("", "lxc", false, false, "", "", false, false), "lxc");
        assert_eq!(virtualization("", "", false, false, "6.18.58.1-microsoft-standard-WSL2", "", false, false), "wsl");
        assert_eq!(virtualization("", "", false, false, "6.12", "QEMU\nStandard PC (Q35 + ICH9, 2009)", false, true), "kvm");
        assert_eq!(virtualization("", "", false, false, "6.12", "VMware, Inc.\nVMware7,1", false, true), "vmware");
        assert_eq!(virtualization("", "", false, false, "6.12", "Microsoft Corporation\nVirtual Machine", false, true), "microsoft");
        assert_eq!(virtualization("", "", false, false, "6.12", "Amazon EC2\nm5.large", false, true), "amazon");
        assert_eq!(virtualization("", "", false, false, "6.12", "Dell Inc.\nPowerEdge R640", false, false), "none");
        assert_eq!(cloud("Hetzner\nvServer", "kvm"), "hetzner");
        assert_eq!(cloud("Microsoft Corporation\nVirtual Machine\n7783-7084-3265-9085-8269-3286-77", "microsoft"), "azure");
        assert_eq!(cloud("Google\nGoogle Compute Engine", "google"), "gcp");
        assert_eq!(cloud("QEMU\nStandard PC (i440FX + PIIX, 1996)", "kvm"), "qemu");
        assert_eq!(cloud("Dell Inc.", "none"), "none");
        assert_eq!(cpu_vendor("x86_64", "processor\t: 0\nvendor_id\t: AuthenticAMD\n"), "amd");
        assert_eq!(cpu_vendor("x86_64", "vendor_id\t: GenuineIntel"), "intel");
        assert_eq!(cpu_vendor("aarch64", ""), "arm");
        let i = |exe, deb, apk, rpm, container| install_method(&Installed { exe, deb, apk, rpm, container });
        assert_eq!(i("/usr/bin/kib", true, false, false, false), "deb");
        assert_eq!(i("/usr/bin/kib", false, false, true, false), "rpm");
        assert_eq!(i("/usr/bin/kib", false, true, false, false), "apk");
        assert_eq!(i("/home/linuxbrew/.linuxbrew/Cellar/kib/0.5/bin/kib", false, false, false, false), "brew");
        assert_eq!(i("/usr/local/bin/kib", false, false, false, false), "install_sh");
        assert_eq!(i("/home/bob/kib/target/release/kib", false, false, false, false), "binary");
        assert_eq!(i("/kib", false, false, false, true), "container");
        assert_eq!(os_version("ID=debian\nVERSION_ID=\"13\"\n"), "13");
        assert_eq!(os_version("VERSION_ID=24.04"), "24.04");
        assert_eq!(os_version("VERSION_ID=3.21.2"), "3.21");
        assert_eq!(os_version("VERSION_ID=9.acme"), "9");
        assert_eq!(os_version("VERSION_ID=acme-7"), "");
        assert_eq!(runtime_name("crun://1.21.0"), "crun 1.21");
        assert_eq!(runtime_name("acme://9.9"), "other");
        assert_eq!(runtime_name("kib-sim://1"), "kib-sim");
        assert!(["ext4", "xfs", "btrfs", "zfs", "overlay", "tmpfs", "f2fs", "nfs", "9p", "other", "unknown"].contains(&fs_type(&std::env::temp_dir())));
    }

    /// The machine, from what real ones say.
    #[test]
    fn hardware_from_fixed_lists() {
        assert_eq!([1, 2, 4, 6, 12, 44, 96, 384].map(cpu_range), ["1", "2", "3-4", "5-8", "9-16", "33-64", "65-128", "129-512"]);
        assert_eq!(["3", "10", "23", "35", "2", ""].map(chassis), ["desktop", "laptop", "server", "mini_pc", "unknown", "unknown"]);
        assert_eq!(["Raspberry Pi 5 Model B Rev 1.0", "Raspberry Pi Zero 2 W Rev 1.0", "Radxa ROCK 5B", "Bob's board", ""].map(board),
            ["raspberry_pi_5", "raspberry_pi_other", "radxa", "other", "none"]);
        let v2 = "flags\t\t: fpu cx16 lahf_lm popcnt pni sse4_1 sse4_2 ssse3";
        assert_eq!(cpu_level("x86_64", "flags\t\t: fpu sse2"), "x86-64-v1");
        assert_eq!(cpu_level("x86_64", v2), "x86-64-v2");
        assert_eq!(cpu_level("x86_64", &format!("{v2} avx avx2 bmi1 bmi2 f16c fma abm movbe")), "x86-64-v3");
        assert_eq!(cpu_level("aarch64", "Features\t: fp asimd atomics"), "armv8.1+");
        assert_eq!(cpu_level("aarch64", "Features\t: fp asimd"), "armv8.0");
        assert_eq!(disk_kind("nvme0n1", "0", "Samsung SSD 990 PRO 1TB"), "nvme");
        assert_eq!(disk_kind("sda", "0", "ATA CT500MX500SSD1"), "ssd");
        assert_eq!(disk_kind("sdb", "1", "ATA WDC WD40EFRX"), "hdd");
        assert_eq!(disk_kind("sdd", "1", "Msft Virtual Disk"), "virtual");
        assert_eq!(disk_kind("vda", "1", ""), "virtual");
        assert_eq!(disk_kind("mmcblk0", "0", ""), "sd_emmc");
        let mounts = "22 1 0:20 / / rw,relatime shared:1 - btrfs /dev/nvme0n1p3 rw\n23 22 0:21 / /srv rw - nfs4 nas.corp.example:/x rw\n";
        assert_eq!(mount_source(mounts, Path::new("/var/lib/kib")), Some("/dev/nvme0n1p3"));
        assert_eq!(mount_source(mounts, Path::new("/srv/kib")), Some("nas.corp.example:/x"));
        let routes = "Iface\tDestination\tGateway\tFlags\tRefCnt\tUse\tMetric\tMask\nkib0\t000A0A0A\t00000000\t1\t0\t0\t0\t00FFFFFF\neth0\t00000000\t0101A8C0\t3\t0\t0\t0\t00000000\n";
        assert_eq!(default_link(routes), Some("eth0"));
        let kind = |uevent, t, has: &[&str]| link_kind(uevent, t, &|n| has.contains(&n));
        assert_eq!(kind("INTERFACE=eth0", "1", &["device"]), "ethernet");
        assert_eq!(kind("DEVTYPE=wlan\nINTERFACE=wlp2s0", "1", &["device"]), "wifi");
        assert_eq!(kind("DEVTYPE=bridge", "1", &["bridge"]), "bridge");
        assert_eq!(kind("INTERFACE=tun0", "65534", &[]), "tunnel");
        assert_eq!(kind("INTERFACE=eth0", "1", &[]), "virtual");
        assert_eq!(["-1", "", "100", "1000", "2500", "10000", "100000"].map(link_speed), ["unknown", "unknown", "<1G", "1G", "2.5G", "10G", "40G+"]);
        let v6 = |a: &str, scope: &str| format!("{a} 02 40 {scope} 80 eth0\n");
        assert_eq!(ip_families(true, &v6("20010db8000000000000000000000001", "00")), "dual");
        assert_eq!(ip_families(true, &(v6("fd000000000000000000000000000001", "00") + &v6("fe800000000000000000000000000001", "20"))), "ipv4");
        assert_eq!(swap("Filename\tType\n"), "none");
        assert_eq!(swap("Filename\n/dev/zram0 partition\n"), "zram");
        assert_eq!(swap("Filename\n/dev/sda2 partition\n"), "disk");
        for (r, f) in [("6.8.0-31-generic", "generic"), ("6.12.115+deb13.1-amd64", "debian"), ("6.12.48+deb13-cloud-amd64", "cloud"), ("6.18.58.1-microsoft-standard-WSL2", "wsl"),
            ("6.8.12-4-pve", "proxmox"), ("5.14.0-503.el9.x86_64", "rhel"), ("6.17.1-300.fc43.x86_64", "fedora"), ("6.12.10-0-lts", "lts"), ("6.1.0-acme-prod", "other")] {
            assert_eq!(kernel_flavor(r), f, "{r}");
        }
        for (i, o) in [("Debian GNU/Linux 13 (trixie)", "debian"), ("Ubuntu 24.04.3 LTS", "ubuntu"), ("openSUSE Leap 15.6", "opensuse-leap"), ("Red Hat Enterprise Linux 9.5", "rhel"), ("Acme OS", "other")] {
            assert_eq!(os_of_image(i), o, "{i}");
        }
        assert_eq!(of_list("lockdown,capability,landlock,yama,apparmor", &["apparmor", "landlock", "selinux"]), ["apparmor", "landlock"]);
        assert_eq!(macos_version("<key>ProductVersion</key>\n\t<string>15.6.1</string>"), "15.6");
        assert_eq!([0, 20, 250, 1000, 4000].map(|g| disk_range(g * 1_000_000_000)), ["unknown", "<32GB", "128-512GB", "512GB-2TB", "2-10TB"]);
    }

    #[test]
    fn milestones_are_kept_once() {
        let d = std::env::temp_dir().join(format!("kib-telemetry-{}", crate::util::hex(&crate::util::random(4))));
        std::fs::create_dir_all(&d).unwrap();
        let (id, _) = id_of(&d).unwrap();
        let now = crate::util::unix();
        std::fs::write(milestones_file(&d), format!(r#"{{"first_pod_running": [{}, true], "secret-db": [1, false]}}"#, now - 3 * DAY)).unwrap();
        let l = lifecycle(&d, now);
        assert_eq!(l["days_since_install"], 0);
        assert_eq!(l["days_since_first_pod"], 3);
        assert_eq!(l["milestones"], json!(["first_pod_running"]));
        // A milestone reached: kept even when its event cannot go (nobody listens), for a retry.
        *REACHED.lock().unwrap() = vec!["first_pod_running", "first_crd"];
        let gone = settings(None, Some("phc_test"), Some("http://127.0.0.1:1/"), &|_| None);
        milestones(&d, &gone, &id, "server", false);
        let kept = milestones_kept(&d);
        assert_eq!(kept["first_pod_running"], (now - 3 * DAY, true));
        assert!(!kept["first_crd"].1 && kept["first_crd"].0 >= now);
        assert!(!kept.contains_key("secret-db"));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn counters_kept_on_disk_are_checked_again() {
        let d = std::env::temp_dir().join(format!("kib-telemetry-{}", crate::util::hex(&crate::util::random(4))));
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(state(&d, "node", "counts.json"), r#"{"api.LIST.Pod": 2, "api.LIST.secret-db": 5, "acme-prod": 1}"#).unwrap();
        let m = with_counts(&d, "node", |m| {
            *m.entry("pod_starts".into()).or_insert(0) += 1;
            m.clone()
        }).unwrap();
        assert_eq!(m.len(), 2);
        assert_eq!(m["api.LIST.Pod"], 2);
        let (id, new) = id_of(&d).unwrap();
        assert!(new && id.len() == 36);
        assert_eq!(id_of(&d).unwrap(), (id.clone(), false));
        std::fs::remove_file(d.join("telemetry-id")).unwrap();
        assert_ne!(id_of(&d).unwrap().0, id, "a new id once the file is removed");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn an_off_kept_anywhere_wins() {
        let on = settings(Some("on"), None, None, &env_of(&[]));
        assert!(on.clone().unless(None).on);
        let off = on.unless(Some("off in /etc/kib/kib.toon".into()));
        assert!(!off.on && off.why == "off in /etc/kib/kib.toon");
        let dnt = settings(None, None, None, &env_of(&[("DO_NOT_TRACK", "1")])).unless(Some("off in x".into()));
        assert_eq!(dnt.why, "DO_NOT_TRACK is set");
        for t in ["telemetry: off\n", "dir: /x\ntelemetry: false\nlog:\n  level: info\n", "telemetry: \"off\"\n"] {
            assert!(off_in_config(t), "{t}");
        }
        for t in ["", "# telemetry: off\n", "telemetry: on\n", "log:\n  telemetry: off\n", "telemetry-key: off\n"] {
            assert!(!off_in_config(t), "{t}");
        }
        assert!(off_in_config(&set_in_config("# telemetry: off\n", false)) && !off_in_config(&set_in_config("telemetry: off\n", true)));
    }

    #[test]
    fn config_line() {
        let packaged = "listen: 127.0.0.1:6443\n# telemetry: off\nlog:\n  level: info\n";
        assert_eq!(set_in_config(packaged, false), "listen: 127.0.0.1:6443\ntelemetry: off\nlog:\n  level: info\n");
        assert_eq!(set_in_config("telemetry: off\n", true), "telemetry: on\n");
        assert_eq!(set_in_config("dir: /x\ntelemetry-key: k\n", false), "dir: /x\ntelemetry-key: k\ntelemetry: off\n");
        assert_eq!(set_in_config("log:\n  telemetry: x\n", false), "log:\n  telemetry: x\ntelemetry: off\n");
    }

    #[test]
    fn a_report_is_posted() {
        use std::io::{Read, Write};
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/i/v0/e/", l.local_addr().unwrap());
        let sink = std::thread::spawn(move || {
            let (mut c, _) = l.accept().unwrap();
            let mut buf = Vec::new();
            let mut chunk = [0u8; 4096];
            loop {
                let n = c.read(&mut chunk).unwrap();
                buf.extend_from_slice(&chunk[..n]);
                let text = String::from_utf8_lossy(&buf).to_string();
                if let Some((head, body)) = text.split_once("\r\n\r\n") {
                    let len: usize = head.lines().find_map(|l| l.strip_prefix("Content-Length: ")).unwrap().trim().parse().unwrap();
                    if body.len() >= len {
                        c.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 16\r\n\r\n{\"status\": \"Ok\"}").unwrap();
                        return (head.to_string(), body.to_string());
                    }
                }
            }
        });
        let d = std::env::temp_dir().join(format!("kib-telemetry-{}", crate::util::hex(&crate::util::random(4))));
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(state(&d, "client", "counts.json"), r#"{"command.apply": 1}"#).unwrap();
        let s = settings(None, Some("phc_test"), Some(&url), &|_| None);
        report(&d, &s, "kib_install", "0b6ad2c8-5c29-4d0d-9a3f-3d61e0c0e1a1", "client");
        let (head, body) = sink.join().unwrap();
        assert!(head.starts_with("POST /i/v0/e/ HTTP/1.1"), "{head}");
        assert!(head.contains("Content-Type: application/json"));
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["event"], "kib_install");
        assert_eq!(v["api_key"], "phc_test");
        assert_eq!(v["properties"]["usage"]["commands"]["apply"], 1);
        assert!(last_sent(&d, "client").is_some() && last_sent(&d, "node").is_none());
        // Sent: the counters are gone from the file.
        assert_eq!(with_counts(&d, "client", |m| m.len()).unwrap(), 0);
        // Not sent (nobody listens): they are kept for the next day's.
        std::fs::write(state(&d, "client", "counts.json"), r#"{"command.tui": 1}"#).unwrap();
        let gone = settings(None, Some("phc_test"), Some("http://127.0.0.1:1/"), &|_| None);
        report(&d, &gone, "kib_heartbeat", "0b6ad2c8-5c29-4d0d-9a3f-3d61e0c0e1a1", "client");
        assert_eq!(with_counts(&d, "client", |m| m.get("command.tui").copied()).unwrap(), Some(1));
        let _ = std::fs::remove_dir_all(&d);
    }
}
