//! Pod Security admission, as kube-apiserver has it built in (k8s.io/pod-security-admission of
//! Kubernetes 1.37): the levels a namespace's `pod-security.kubernetes.io/` labels name, the
//! checks of each level at each version of the policy, and their words. `enforce` refuses a pod,
//! `warn` says so to who writes a pod or a workload, `audit` writes it in the server's log (kib
//! has no audit log).
use crate::obj::{key, s, Res};
use crate::store::{Inner, Store};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::{Duration, Instant};

const PREFIX: &str = "pod-security.kubernetes.io/";

/// The last version of Kubernetes whose policy changed: `latest`, and any later one, is this.
const NEWEST: i64 = 37;

/// How many pods of a namespace, and for how long, are looked at when its level changes.
const MOST_PODS: usize = 3000;
const MOST_TIME: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Level {
    Privileged,
    Baseline,
    Restricted,
}

/// A level at a version of the policy (v1.x), or at the latest (none).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct At {
    level: Level,
    minor: Option<i64>,
}

impl std::fmt::Display for At {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(match self.level {
            Level::Privileged => "privileged",
            Level::Baseline => "baseline",
            Level::Restricted => "restricted",
        })?;
        match self.minor {
            None => f.write_str(":latest"),
            Some(m) => write!(f, ":v1.{m}"),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
struct Policy {
    enforce: At,
    audit: At,
    warn: At,
}

/// The policy a namespace's labels ask for, and what is wrong with them. A label that cannot be
/// read holds as the strictest for `enforce`, as none for the two others (PolicyToEvaluate).
fn policy(labels: &Value) -> (Policy, Vec<String>) {
    let none = At { level: Level::Privileged, minor: None };
    let mut errs = Vec::new();
    let mut read = |mode: &str, unread: Level| -> (At, bool, bool, bool) {
        let mut at = none;
        let mut wrong = |label: &str, v: &str, why: &str| errs.push(format!("metadata.labels[{label}]: Invalid value: {}: {why}", Value::String(v.into())));
        let (label, version) = (format!("{PREFIX}{mode}"), format!("{PREFIX}{mode}-version"));
        let (level_said, version_said) = (labels[&label].as_str(), labels[&version].as_str());
        let mut good = false;
        if let Some(l) = level_said {
            let known = match l {
                "privileged" => Some(Level::Privileged),
                "baseline" => Some(Level::Baseline),
                "restricted" => Some(Level::Restricted),
                _ => None,
            };
            good = known.is_some();
            at.level = known.unwrap_or_else(|| {
                wrong(&label, l, "must be one of privileged, baseline, restricted");
                unread
            });
        }
        if let Some(v) = version_said.filter(|v| *v != "latest") {
            // v1.x, x a number without a leading zero.
            at.minor = v.strip_prefix("v1.").filter(|m| m.bytes().all(|b| b.is_ascii_digit()) && (*m == "0" || !m.starts_with('0'))).and_then(|m| m.parse().ok());
            if at.minor.is_none() {
                wrong(&version, v, "must be \"latest\" or \"v1.x\"");
            }
        }
        (at, good, level_said.is_some(), version_said.is_some())
    };
    let (enforce, enforced, ..) = read("enforce", Level::Restricted);
    let (audit, ..) = read("audit", Level::Privileged);
    let (mut warn, _, warn_level, warn_version) = read("warn", Level::Privileged);
    // Who only enforces a level is also warned at it: for the workloads, whose pods will be refused.
    if !warn_level && enforced && enforce.level > warn.level {
        warn.level = enforce.level;
        if !warn_version {
            warn.minor = enforce.minor;
        }
    }
    (Policy { enforce, audit, warn }, errs)
}

/// What a check holds against a pod: the reason, and the detail (which containers, which values).
type Found = Option<(&'static str, String)>;
type Check = fn(&Value, &Value) -> Found;

/// The checks of a level at a version, given a pod's metadata and spec: those of baseline, then
/// those of restricted, each by its name, without the ones of baseline that restricted replaces.
fn checks(at: At) -> Vec<Check> {
    let v = at.minor.map_or(NEWEST, |m| m.min(NEWEST));
    let r = at.level == Level::Restricted;
    let list: [(bool, Check); 19] = [
        (true, app_armor),
        (!r || v < 22, capabilities_baseline),
        (true, host_namespaces),
        (!r, host_path),
        (true, host_ports),
        (v >= 34, probe_hosts),
        (true, privileged),
        (!r || v < 35, if v >= 35 { proc_mount_of_the_node } else { proc_mount }),
        (true, if v >= 31 { selinux } else { selinux_before_31 }),
        (!r || v < 19, if v >= 19 { seccomp } else { seccomp_annotations }),
        (true, match v {
            37.. => sysctls::<14>,
            32.. => sysctls::<12>,
            29.. => sysctls::<10>,
            27.. => sysctls::<6>,
            _ => sysctls::<5>,
        }),
        (true, windows_host_process),
        (r && v >= 8, if v >= 25 { escalation_but_windows } else { escalation }),
        (r && v >= 22, if v >= 25 { capabilities_but_windows } else { capabilities_restricted }),
        (r && v >= 35, proc_mount),
        (r, volume_types),
        (r, if v >= 35 { non_root_but_userns } else { non_root }),
        (r && v >= 23, if v >= 35 { user_zero_but_userns } else { user_zero }),
        (r && v >= 19, if v >= 25 { seccomp_said_but_windows } else { seccomp_said }),
    ];
    if at.level == Level::Privileged { Vec::new() } else { list.into_iter().filter(|(on, _)| *on).map(|(_, c)| c).collect() }
}

/// What a level holds against a pod, or a pod template.
fn evaluate(at: At, meta: &Value, spec: &Value) -> Vec<(&'static str, String)> {
    checks(at).into_iter().filter_map(|c| c(meta, spec)).collect()
}

/// As a refusal says it: `host namespaces (hostPID=true), privileged (container "a" must ...)`.
fn in_full(found: &[(&'static str, String)]) -> String {
    found.iter().map(|(reason, detail)| format!("{reason} ({detail})")).collect::<Vec<_>>().join(", ")
}

/// Its containers: init, main, then ephemeral.
fn containers(spec: &Value) -> impl Iterator<Item = &Value> {
    ["initContainers", "containers", "ephemeralContainers"].into_iter().flat_map(|l| spec[l].as_array().into_iter().flatten())
}

/// The names of the containers `bad` is true of.
fn those<'a>(spec: &'a Value, mut bad: impl FnMut(&'a Value) -> bool) -> Vec<&'a str> {
    containers(spec).filter(|c| bad(c)).map(|c| s(&c["name"])).collect()
}

fn quoted<T: AsRef<str>>(items: impl IntoIterator<Item = T>) -> String {
    items.into_iter().map(|i| format!("\"{}\"", i.as_ref())).collect::<Vec<_>>().join(", ")
}

fn plural(n: usize, one: &'static str, many: &'static str) -> &'static str {
    if n == 1 { one } else { many }
}

/// `container "a"`, `containers "a", "b"`.
fn named(names: &[&str]) -> String {
    format!("{} {}", plural(names.len(), "container", "containers"), quoted(names))
}

/// Who set something wrong: `pod and container "a"`.
fn setters(pod: bool, names: &[&str]) -> String {
    let c = (!names.is_empty()).then(|| named(names));
    pod.then(|| "pod".to_string()).into_iter().chain(c).collect::<Vec<_>>().join(" and ")
}

fn windows(spec: &Value) -> bool {
    spec["os"]["name"] == "windows"
}

/// In a user namespace of its own: its root is not the node's.
fn in_userns(spec: &Value) -> bool {
    spec["hostUsers"] == false
}

const ARMOR_ANNOTATION: &str = "container.apparmor.security.beta.kubernetes.io/";

fn app_armor(meta: &Value, spec: &Value) -> Found {
    let mut values = BTreeSet::new();
    let mut bad = |sc: &Value| {
        let p = &sc["appArmorProfile"];
        let wrong = p.is_object() && !matches!(s(&p["type"]), "RuntimeDefault" | "Localhost");
        if wrong {
            values.insert(s(&p["type"]).to_string());
        }
        wrong
    };
    let pod = bad(&spec["securityContext"]);
    let names = those(spec, |c| bad(&c["securityContext"]));
    let annotations: BTreeSet<String> = meta["annotations"].as_object().into_iter().flatten()
        .filter(|(k, v)| k.starts_with(ARMOR_ANNOTATION) && !matches!(s(v), "" | "runtime/default") && !s(v).starts_with("localhost/"))
        .map(|(k, v)| format!("{k}={:?}", s(v))).collect();
    let mut who: Vec<String> = Some(setters(pod, &names)).filter(|w| !w.is_empty()).into_iter().collect();
    if !annotations.is_empty() {
        who.push(plural(annotations.len(), "annotation", "annotations").into());
    }
    let values: Vec<String> = values.into_iter().chain(annotations).collect();
    (!who.is_empty()).then(|| (plural(values.len(), "forbidden AppArmor profile", "forbidden AppArmor profiles"),
        format!("{} must not set AppArmor profile type to {}", who.join(" and "), quoted(values))))
}

/// The capabilities a container may add under baseline: those runtimes give by default.
const CAPABILITIES: &[&str] = &["AUDIT_WRITE", "CHOWN", "DAC_OVERRIDE", "FOWNER", "FSETID", "KILL", "MKNOD", "NET_BIND_SERVICE", "SETFCAP", "SETGID", "SETPCAP", "SETUID", "SYS_CHROOT"];

/// The containers that add a capability not among `allowed`, in words.
fn capabilities_added(spec: &Value, allowed: &[&str]) -> Option<String> {
    let mut added: BTreeSet<&str> = BTreeSet::new();
    let names = those(spec, |c| {
        let more: Vec<&str> = c["securityContext"]["capabilities"]["add"].as_array().into_iter().flatten().map(s).filter(|a| !allowed.contains(a)).collect();
        added.extend(&more);
        !more.is_empty()
    });
    (!names.is_empty()).then(|| format!("{} must not include {} in securityContext.capabilities.add", named(&names), quoted(added)))
}

fn capabilities_baseline(_: &Value, spec: &Value) -> Found {
    capabilities_added(spec, CAPABILITIES).map(|d| ("non-default capabilities", d))
}

fn capabilities_restricted(_: &Value, spec: &Value) -> Found {
    let keep = those(spec, |c| !c["securityContext"]["capabilities"]["drop"].as_array().is_some_and(|d| d.iter().any(|x| x == "ALL")));
    let keep = (!keep.is_empty()).then(|| format!("{} must set securityContext.capabilities.drop=[\"ALL\"]", named(&keep)));
    let all: Vec<String> = keep.into_iter().chain(capabilities_added(spec, &["NET_BIND_SERVICE"])).collect();
    (!all.is_empty()).then(|| ("unrestricted capabilities", all.join("; ")))
}

fn capabilities_but_windows(meta: &Value, spec: &Value) -> Found {
    if windows(spec) { None } else { capabilities_restricted(meta, spec) }
}

fn host_namespaces(_: &Value, spec: &Value) -> Found {
    let on: Vec<String> = ["hostNetwork", "hostPID", "hostIPC"].iter().filter(|f| spec[**f] == true).map(|f| format!("{f}=true")).collect();
    (!on.is_empty()).then(|| ("host namespaces", on.join(", ")))
}

fn host_path(_: &Value, spec: &Value) -> Found {
    let names: Vec<&str> = spec["volumes"].as_array().into_iter().flatten().filter(|v| v["hostPath"].is_object()).map(|v| s(&v["name"])).collect();
    (!names.is_empty()).then(|| ("hostPath volumes", format!("{} {}", plural(names.len(), "volume", "volumes"), quoted(&names))))
}

fn host_ports(_: &Value, spec: &Value) -> Found {
    let mut ports = BTreeSet::new();
    let names = those(spec, |c| {
        let taken: Vec<String> = c["ports"].as_array().into_iter().flatten().map(|p| &p["hostPort"]).filter(|p| !p.is_null() && **p != 0).map(Value::to_string).collect();
        let any = !taken.is_empty();
        ports.extend(taken);
        any
    });
    (!names.is_empty()).then(|| ("hostPort", format!("{} {} {} {}", named(&names), plural(names.len(), "uses", "use"),
        plural(ports.len(), "hostPort", "hostPorts"), ports.into_iter().collect::<Vec<_>>().join(", "))))
}

/// A probe, or a lifecycle hook, sent by the node to another host than the pod.
fn probe_hosts(_: &Value, spec: &Value) -> Found {
    let mut hosts: BTreeSet<&str> = BTreeSet::new();
    let names: BTreeSet<&str> = those(spec, |c| {
        let asked = [&c["livenessProbe"], &c["readinessProbe"], &c["startupProbe"], &c["lifecycle"]["postStart"], &c["lifecycle"]["preStop"]];
        let found: Vec<&str> = asked.iter().flat_map(|h| [s(&h["httpGet"]["host"]), s(&h["tcpSocket"]["host"])]).filter(|h| !h.is_empty()).collect();
        hosts.extend(&found);
        !found.is_empty()
    }).into_iter().collect();
    let names: Vec<&str> = names.into_iter().collect();
    (!names.is_empty()).then(|| ("probe or lifecycle host", format!("{} {} {} {}", named(&names), plural(names.len(), "uses", "use"),
        plural(hosts.len(), "probe or lifecycle host", "probe or lifecycle hosts"), quoted(hosts))))
}

fn privileged(_: &Value, spec: &Value) -> Found {
    let names = those(spec, |c| c["securityContext"]["privileged"] == true);
    (!names.is_empty()).then(|| ("privileged", format!("{} must not set securityContext.privileged=true", named(&names))))
}

fn proc_mount(_: &Value, spec: &Value) -> Found {
    let mut kinds = BTreeSet::new();
    let names = those(spec, |c| {
        let p = &c["securityContext"]["procMount"];
        let bad = !p.is_null() && p != "Default";
        if bad {
            kinds.insert(s(p));
        }
        bad
    });
    (!names.is_empty()).then(|| ("procMount", format!("{} must not set securityContext.procMount to {}", named(&names), quoted(kinds))))
}

fn proc_mount_of_the_node(meta: &Value, spec: &Value) -> Found {
    if in_userns(spec) { None } else { proc_mount(meta, spec) }
}

fn selinux_of(spec: &Value, types: &[&str]) -> Found {
    let (mut kinds, mut user, mut role) = (BTreeSet::new(), false, false);
    let mut bad = |sc: &Value| {
        let o = &sc["seLinuxOptions"];
        let (t, u, r) = (s(&o["type"]), !s(&o["user"]).is_empty(), !s(&o["role"]).is_empty());
        let known = t.is_empty() || types.contains(&t);
        if !known {
            kinds.insert(t.to_string());
        }
        user |= u;
        role |= r;
        !known || u || r
    };
    let pod = bad(&spec["securityContext"]);
    let names = those(spec, |c| bad(&c["securityContext"]));
    let kinds = (!kinds.is_empty()).then(|| format!("{} {}", plural(kinds.len(), "type", "types"), quoted(kinds)));
    let what: Vec<String> = kinds.into_iter().chain(user.then(|| "user may not be set".into())).chain(role.then(|| "role may not be set".into())).collect();
    (!what.is_empty()).then(|| ("seLinuxOptions", format!("{} set forbidden securityContext.seLinuxOptions: {}", setters(pod, &names), what.join("; "))))
}

fn selinux_before_31(_: &Value, spec: &Value) -> Found {
    selinux_of(spec, &["container_t", "container_init_t", "container_kvm_t"])
}

fn selinux(_: &Value, spec: &Value) -> Found {
    selinux_of(spec, &["container_t", "container_init_t", "container_kvm_t", "container_engine_t"])
}

/// Before 1.19 a seccomp profile was an annotation.
fn seccomp_annotations(meta: &Value, spec: &Value) -> Found {
    let names = containers(spec).map(|c| format!("container.seccomp.security.alpha.kubernetes.io/{}", s(&c["name"])));
    let bad: BTreeSet<String> = std::iter::once("seccomp.security.alpha.kubernetes.io/pod".to_string()).chain(names)
        .filter_map(|k| meta["annotations"][&k].as_str().filter(|v| !matches!(*v, "runtime/default" | "docker/default") && !v.starts_with("localhost/")).map(|v| format!("{k}={v:?}"))).collect();
    (!bad.is_empty()).then(|| ("seccompProfile", format!("forbidden {} {}", plural(bad.len(), "annotation", "annotations"), bad.into_iter().collect::<Vec<_>>().join(", "))))
}

/// The seccomp profile a security context names: whether it names one, and a good one.
fn seccomp_type(sc: &Value) -> Option<(&str, bool)> {
    let p = &sc["seccompProfile"];
    p.is_object().then(|| (s(&p["type"]), matches!(s(&p["type"]), "RuntimeDefault" | "Localhost")))
}

fn seccomp(_: &Value, spec: &Value) -> Found {
    let mut kinds = BTreeSet::new();
    let mut bad = |sc: &Value| match seccomp_type(sc) {
        Some((t, false)) => {
            kinds.insert(t.to_string());
            true
        }
        _ => false,
    };
    let pod = bad(&spec["securityContext"]);
    let names = those(spec, |c| bad(&c["securityContext"]));
    (pod || !names.is_empty()).then(|| ("seccompProfile", format!("{} must not set securityContext.seccompProfile.type to {}", setters(pod, &names), quoted(kinds))))
}

/// Restricted: none but the good ones, and one said for every container.
fn seccomp_said(meta: &Value, spec: &Value) -> Found {
    seccomp(meta, spec).or_else(|| {
        let names = if seccomp_type(&spec["securityContext"]).is_some() { Vec::new() } else { those(spec, |c| seccomp_type(&c["securityContext"]).is_none()) };
        (!names.is_empty()).then(|| ("seccompProfile", format!("pod or {} must set securityContext.seccompProfile.type to \"RuntimeDefault\" or \"Localhost\"", named(&names))))
    })
}

fn seccomp_said_but_windows(meta: &Value, spec: &Value) -> Found {
    if windows(spec) { None } else { seccomp_said(meta, spec) }
}

/// The sysctls that touch only the pod's own, in the order the versions of the policy allowed
/// them: the first 5 at first, 6 since 1.27, 10 since 1.29, 12 since 1.32, all since 1.37.
const SYSCTLS: [&str; 14] = ["kernel.shm_rmid_forced", "net.ipv4.ip_local_port_range", "net.ipv4.tcp_syncookies", "net.ipv4.ping_group_range", "net.ipv4.ip_unprivileged_port_start",
    "net.ipv4.ip_local_reserved_ports", "net.ipv4.tcp_keepalive_time", "net.ipv4.tcp_fin_timeout", "net.ipv4.tcp_keepalive_intvl", "net.ipv4.tcp_keepalive_probes",
    "net.ipv4.tcp_rmem", "net.ipv4.tcp_wmem", "net.ipv4.tcp_slow_start_after_idle", "net.ipv4.tcp_notsent_lowat"];

fn sysctls<const FIRST: usize>(_: &Value, spec: &Value) -> Found {
    let bad: Vec<&str> = spec["securityContext"]["sysctls"].as_array().into_iter().flatten().map(|x| s(&x["name"])).filter(|n| !SYSCTLS[..FIRST].contains(n)).collect();
    (!bad.is_empty()).then(|| ("forbidden sysctls", bad.join(", ")))
}

fn windows_host_process(_: &Value, spec: &Value) -> Found {
    let bad = |sc: &Value| sc["windowsOptions"]["hostProcess"] == true;
    let (pod, names) = (bad(&spec["securityContext"]), those(spec, |c| bad(&c["securityContext"])));
    (pod || !names.is_empty()).then(|| ("hostProcess", format!("{} must not set securityContext.windowsOptions.hostProcess=true", setters(pod, &names))))
}

fn escalation(_: &Value, spec: &Value) -> Found {
    let names = those(spec, |c| c["securityContext"]["allowPrivilegeEscalation"] != false);
    (!names.is_empty()).then(|| ("allowPrivilegeEscalation != false", format!("{} must set securityContext.allowPrivilegeEscalation=false", named(&names))))
}

fn escalation_but_windows(meta: &Value, spec: &Value) -> Found {
    if windows(spec) { None } else { escalation(meta, spec) }
}

/// The kinds of volume restricted refuses: those of the node or of a storage given by address,
/// which a pod is to have through a claim.
const VOLUMES: &[&str] = &["hostPath", "gcePersistentDisk", "awsElasticBlockStore", "gitRepo", "nfs", "iscsi", "glusterfs", "rbd", "flexVolume", "cinder", "cephfs", "flocker", "fc",
    "azureFile", "vsphereVolume", "quobyte", "azureDisk", "photonPersistentDisk", "portworxVolume", "scaleIO", "storageos"];

/// A volume that says one of them and another kind as well, which upstream's validation refuses
/// before this, is held to the worse. One that says none is an emptyDir, as its defaults make it.
fn volume_types(_: &Value, spec: &Value) -> Found {
    let (mut names, mut kinds) = (Vec::new(), BTreeSet::new());
    for v in spec["volumes"].as_array().into_iter().flatten() {
        if let Some(k) = VOLUMES.iter().find(|k| !v[**k].is_null()) {
            names.push(s(&v["name"]));
            kinds.insert(*k);
        }
    }
    (!names.is_empty()).then(|| ("restricted volume types", format!("{} {} {} {} {}", plural(names.len(), "volume", "volumes"), quoted(&names), plural(names.len(), "uses", "use"),
        plural(kinds.len(), "restricted volume type", "restricted volume types"), quoted(kinds))))
}

fn non_root(_: &Value, spec: &Value) -> Found {
    const WHY: &str = "runAsNonRoot != true";
    let of = |sc: &Value| Some(sc["runAsNonRoot"].clone()).filter(|v| !v.is_null()).map(|v| v == true);
    let pod = of(&spec["securityContext"]);
    let said = those(spec, |c| of(&c["securityContext"]) == Some(false));
    if pod == Some(false) || !said.is_empty() {
        return Some((WHY, format!("{} must not set securityContext.runAsNonRoot=false", setters(pod == Some(false), &said))));
    }
    let unsaid = if pod == Some(true) { Vec::new() } else { those(spec, |c| of(&c["securityContext"]).is_none()) };
    (!unsaid.is_empty()).then(|| (WHY, format!("pod or {} must set securityContext.runAsNonRoot=true", named(&unsaid))))
}

fn non_root_but_userns(meta: &Value, spec: &Value) -> Found {
    if in_userns(spec) { None } else { non_root(meta, spec) }
}

fn user_zero(_: &Value, spec: &Value) -> Found {
    let bad = |sc: &Value| sc["runAsUser"].as_f64() == Some(0.0);
    let (pod, names) = (bad(&spec["securityContext"]), those(spec, |c| bad(&c["securityContext"])));
    (pod || !names.is_empty()).then(|| ("runAsUser=0", format!("{} must not set runAsUser=0", setters(pod, &names))))
}

fn user_zero_but_userns(meta: &Value, spec: &Value) -> Found {
    if in_userns(spec) { None } else { user_zero(meta, spec) }
}

/// The metadata and the spec of the pods an object is or makes; none for a kind that has none.
fn pod_of<'a>(res: &Res, o: &'a Value) -> Option<(&'a Value, &'a Value)> {
    let t = match res.store() {
        "pods" => o,
        "podtemplates" => &o["template"],
        "replicationcontrollers" | "replicasets" | "deployments" | "statefulsets" | "daemonsets" | "jobs" => &o["spec"]["template"],
        "cronjobs" => &o["spec"]["jobTemplate"]["spec"]["template"],
        _ => return None,
    };
    t.is_object().then(|| (&t["metadata"], &t["spec"]))
}

/// Whether a pod's update is one to look at: another image, an ephemeral container more. A
/// change of its metadata, its tolerations or its resources is not (isSignificantPodUpdate).
fn significant(new: &Value, old: &Value) -> bool {
    fn list<'a>(o: &'a Value, l: &str) -> &'a [Value] {
        o["spec"][l].as_array().map(Vec::as_slice).unwrap_or_default()
    }
    let had = list(old, "ephemeralContainers");
    ["containers", "initContainers"].iter().any(|l| {
        let (n, o) = (list(new, l), list(old, l));
        n.len() != o.len() || n.iter().zip(o).any(|(n, o)| n["image"] != o["image"])
    }) || list(new, "ephemeralContainers").iter().any(|c| had.iter().find(|h| h["name"] == c["name"]).is_none_or(|h| h["image"] != c["image"]))
}

/// The text of a namespace that may say a level: the others cost a look at it, no more.
fn labelled(g: &Inner, ns: &str) -> Option<Value> {
    g.get(&key("namespaces", "", ns)).filter(|o| o.raw.contains(PREFIX)).map(|o| o.value()["metadata"]["labels"].take()).filter(Value::is_object)
}

/// Refuses a pod its namespace's level does not allow, says in the log what `audit` finds, and
/// gives what `warn` finds.
fn judge(p: &Policy, res: &Res, ns: &str, name: &str, meta: &Value, spec: &Value) -> Result<Option<String>, (u16, String)> {
    let mut seen: Vec<(At, String)> = Vec::new();
    let mut found = |at: At| -> Option<String> {
        if let Some((_, f)) = seen.iter().find(|(a, _)| *a == at) {
            return Some(f.clone()).filter(|f| !f.is_empty());
        }
        let f = in_full(&evaluate(at, meta, spec));
        seen.push((at, f.clone()));
        Some(f).filter(|f| !f.is_empty())
    };
    let refused = if res.store() == "pods" { found(p.enforce) } else { None };
    if let Some(f) = found(p.audit) {
        info!("pod security: {} {ns}/{name} would violate PodSecurity \"{}\": {f}", res.name, p.audit);
    }
    if let Some(f) = refused {
        return Err((403, format!("pods \"{name}\" is forbidden: violates PodSecurity \"{}\": {f}", p.enforce)));
    }
    Ok(found(p.warn).map(|f| format!("would violate PodSecurity \"{}\": {f}", p.warn)))
}

/// The labels of a namespace made, or changed (`old`), are ones that can be read.
fn labels_hold(name: &str, new: &Value, old: Option<&Value>) -> Result<Policy, (u16, String)> {
    let (p, errs) = policy(&new["metadata"]["labels"]);
    // Labels taken by a kib that did not read them stay until they change.
    if errs.is_empty() || old.is_some_and(|o| policy(&o["metadata"]["labels"]).1 == errs) {
        return Ok(p);
    }
    let all = if errs.len() == 1 { errs[0].clone() } else { format!("[{}]", errs.join(", ")) };
    Err((422, format!("Namespace \"{name}\" is invalid: {all}")))
}

/// What a request writes, after the mutating webhooks and before the validating ones: refused, or
/// warned about.
#[allow(clippy::too_many_arguments)]
pub fn admit(st: &Store, res: &Res, sub: &str, op: &str, ns: &str, name: &str, new: Option<&Value>, old: Option<&Value>) -> Result<(), (u16, String)> {
    let Some(new) = new.filter(|_| matches!(op, "CREATE" | "UPDATE")) else { return Ok(()) };
    // Of a pod's subresources, those that change its spec.
    let concerned = sub.is_empty() || (res.store() == "pods" && matches!(sub, "ephemeralcontainers" | "resize"));
    if !concerned || res.custom.is_some() {
        return Ok(());
    }
    if res.store() == "namespaces" {
        let p = labels_hold(name, new, old)?;
        if let Some(old) = old {
            let before = policy(&old["metadata"]["labels"]).0.enforce;
            let stricter = p.enforce.minor != before.minor || p.enforce.level > before.level;
            if p.enforce.level != Level::Privileged && stricter {
                pods_there(st, name, p.enforce).into_iter().for_each(crate::api::warn_client);
            }
        }
        return Ok(());
    }
    let Some((meta, spec)) = pod_of(res, new) else { return Ok(()) };
    if !st.has_podsec() {
        return Ok(());
    }
    let Some(labels) = labelled(&st.lock(), ns) else { return Ok(()) };
    if res.store() == "pods" && old.is_some_and(|old| !significant(new, old)) {
        return Ok(());
    }
    if let Some(w) = judge(&policy(&labels).0, res, ns, name, meta, spec)? {
        crate::api::warn_client(w);
    }
    Ok(())
}

/// A pod a controller makes, under the store's lock: refused as any other. No one is there to warn.
pub fn admit_made(g: &Inner, res: &Res, ns: &str, o: &Value) -> Result<(), (u16, String)> {
    let name = s(&o["metadata"]["name"]);
    match res.store() {
        "namespaces" => labels_hold(name, o, None).map(drop),
        "pods" if g.has_podsec() => match labelled(g, ns) {
            Some(labels) => judge(&policy(&labels).0, res, ns, name, &o["metadata"], &o["spec"]).map(drop),
            None => Ok(()),
        },
        _ => Ok(()),
    }
}

/// The pods already in a namespace that its new level would refuse, in words: they stay, but
/// would not be made again. One pod of each controller first, then the others.
fn pods_there(st: &Store, ns: &str, at: At) -> Vec<String> {
    let began = Instant::now();
    let mut left: Vec<crate::store::O> = st.lock().list(&format!("pods/{ns}/")).map(|(_, o)| o.clone()).collect();
    let (total, mut looked) = (left.len(), 0);
    // By what is held against them: the first pod's name, and how many.
    let mut bad: BTreeMap<String, (String, usize)> = BTreeMap::new();
    let mut owners: HashSet<String> = HashSet::new();
    'all: for replicas in [false, true] {
        let mut later = Vec::new();
        for o in left {
            if looked == MOST_PODS || (looked > 0 && began.elapsed() >= MOST_TIME) {
                break 'all;
            }
            let pod = o.value();
            let owner = pod["metadata"]["ownerReferences"].as_array().into_iter().flatten().find(|r| r["controller"] == true).map(|r| s(&r["uid"]).to_string());
            if !replicas && owner.is_some_and(|u| !owners.insert(u)) {
                later.push(o);
                continue;
            }
            looked += 1;
            let found = evaluate(at, &pod["metadata"], &pod["spec"]);
            if !found.is_empty() {
                let name = s(&pod["metadata"]["name"]).to_string();
                let b = bad.entry(found.iter().map(|f| f.0).collect::<Vec<_>>().join(", ")).or_insert_with(|| (name.clone(), 0));
                b.1 += 1;
                b.0 = name.min(std::mem::take(&mut b.0));
            }
        }
        left = later;
    }
    let mut out = Vec::new();
    if looked < total {
        out.push(format!("new PodSecurity enforce level only checked against the first {looked} of {total} existing pods"));
    }
    if !bad.is_empty() {
        out.push(format!("existing pods in namespace \"{ns}\" violate the new PodSecurity enforce level \"{at}\""));
    }
    let mut each: Vec<String> = bad.into_iter().map(|(why, (pod, n))| match n {
        1 => format!("{pod}: {why}"),
        2 => format!("{pod} (and 1 other pod): {why}"),
        n => format!("{pod} (and {} other pods): {why}", n - 1),
    }).collect();
    each.sort();
    out.extend(each);
    out
}

#[cfg(test)]
mod tests;
