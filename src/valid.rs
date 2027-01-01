//! The checks kube-apiserver makes on what it is sent (k8s.io/kubernetes/pkg/apis/core/validation),
//! with its messages: clients and tests look for the field and the value in them. Every error
//! is collected, as the API server does, into one `field: Invalid value: ...` list.
use crate::obj::s;
use serde_json::Value;

struct Errs(Vec<String>);

impl Errs {
    fn invalid(&mut self, field: &str, value: &str, why: &str) {
        self.0.push(format!("{field}: Invalid value: {}: {why}", Value::String(value.into())));
    }
    fn required(&mut self, field: &str) {
        self.0.push(format!("{field}: Required value"));
    }
    fn duplicate(&mut self, field: &str, value: &str) {
        self.0.push(format!("{field}: Duplicate value: {}", Value::String(value.into())));
    }
    fn unsupported(&mut self, field: &str, value: &str, allowed: &[&str]) {
        let list: Vec<String> = allowed.iter().map(|a| format!("\"{a}\"")).collect();
        self.0.push(format!("{field}: Unsupported value: {}: supported values: {}", Value::String(value.into()), list.join(", ")));
    }
    fn result(self) -> Result<(), String> {
        match self.0.len() {
            0 => Ok(()),
            1 => Err(self.0.into_iter().next().unwrap_or_default()),
            _ => Err(format!("[{}]", self.0.join(", "))),
        }
    }
}

fn dns_label(n: &str) -> bool {
    !n.is_empty() && n.len() <= 63 && n.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !n.starts_with('-') && !n.ends_with('-')
}

const LABEL_MSG: &str = "a lowercase RFC 1123 label must consist of lower case alphanumeric characters or '-', and must start and end with an alphanumeric character (e.g. 'my-name',  or '123-abc', regex used for validation is '[a-z0-9]([-a-z0-9]*[a-z0-9])?')";

/// A key of a ConfigMap or Secret (IsConfigMapKey).
fn config_key(errs: &mut Errs, field_name: &str, k: &str) {
    let ok = !k.is_empty() && k.len() <= 253 && k.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
    if !ok {
        errs.invalid(&format!("{field_name}[{k}]"), k, "a valid config key must consist of alphanumeric characters, '-', '_' or '.' (e.g. 'key.name',  or 'KEY_NAME',  or 'key-name', regex used for validation is '[-._a-zA-Z0-9]+')");
    } else if k == "." || k == ".." || k.starts_with("..") {
        errs.invalid(&format!("{field_name}[{k}]"), k, "must not be '.' or '..' or start with '..'");
    }
}

/// The data of a ConfigMap (`data`, `binaryData`) or a Secret (`data`, `stringData`).
pub fn config(kind: &str, o: &Value) -> Result<(), String> {
    let mut errs = Errs(Vec::new());
    let data = o["data"].as_object();
    if let Some(map) = data {
        for k in map.keys() {
            config_key(&mut errs, "data", k);
        }
    }
    let second = if kind == "ConfigMap" { "binaryData" } else { "stringData" };
    if let Some(map) = o[second].as_object() {
        for k in map.keys() {
            config_key(&mut errs, second, k);
            if kind == "ConfigMap" && data.is_some_and(|d| d.contains_key(k)) {
                errs.invalid(&format!("data[{k}]"), k, "duplicate of key present in binaryData");
            }
        }
    }
    errs.result()
}

/// A sysctl's name, as `IsValidSysctlName`.
fn sysctl_name(n: &str) -> bool {
    if n.is_empty() || n.len() > 253 {
        return false;
    }
    // Segments of [a-z0-9]([-_a-z0-9]*[a-z0-9])? separated by '.' or '/'.
    n.split(['.', '/']).all(|seg| {
        !seg.is_empty() && seg.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
            && seg.as_bytes()[0].is_ascii_alphanumeric() && seg.as_bytes()[seg.len() - 1].is_ascii_alphanumeric()
    })
}

/// An environment variable's name: printable, no '=' (relaxed validation, the default since 1.32).
fn env_name(n: &str) -> bool {
    !n.is_empty() && !n.contains('=') && n.bytes().all(|b| (32..127).contains(&b))
}

/// A pod's spec, at `path` (`spec`, or `spec.template.spec` in a controller).
pub fn pod_spec(spec: &Value, path: &str) -> Result<(), String> {
    pod_spec_with(spec, path, &[])
}

/// As `pod_spec`, with more volume names the containers may mount: a StatefulSet's
/// volumeClaimTemplates become volumes of its pods.
pub fn pod_spec_with(spec: &Value, path: &str, claims: &[&str]) -> Result<(), String> {
    let mut errs = Errs(Vec::new());
    let vol_arr = spec["volumes"].as_array().map(Vec::as_slice).unwrap_or_default();
    let volumes: Vec<&str> = if vol_arr.is_empty() { Vec::new() } else { vol_arr.iter().map(|v| s(&v["name"])).collect() };
    // Pod certificates: a lifetime between one hour and 91 days, a key type the API knows.
    for (i, v) in vol_arr.iter().enumerate() {
        for (j, src) in v["projected"]["sources"].as_array().into_iter().flatten().enumerate() {
            let pc = &src["podCertificate"];
            if !pc.is_object() {
                continue;
            }
            let at = format!("{path}.volumes[{i}].projected.sources[{j}].podCertificate");
            if let Some(m) = pc["maxExpirationSeconds"].as_i64() {
                if m < 3600 {
                    errs.0.push(format!("{at}.maxExpirationSeconds: Invalid value: {m}: if provided, maxExpirationSeconds must be >= 3600"));
                } else if m > 91 * 86400 {
                    errs.0.push(format!("{at}.maxExpirationSeconds: Invalid value: {m}: if provided, maxExpirationSeconds must be <= 7862400"));
                }
            }
            let kt = s(&pc["keyType"]);
            if !["RSA3072", "RSA4096", "ECDSAP256", "ECDSAP384", "ECDSAP521", "ED25519"].contains(&kt) {
                errs.unsupported(&format!("{at}.keyType"), kt, &["ECDSAP256", "ECDSAP384", "ECDSAP521", "ED25519", "RSA3072", "RSA4096"]);
            }
            if s(&pc["signerName"]).is_empty() {
                errs.0.push(format!("{at}.signerName: Required value"));
            }
        }
    }
    if volumes.len() == 1 {
        let v = volumes[0];
        if v.is_empty() {
            errs.required(&format!("{path}.volumes[0].name"));
        } else if !dns_label(v) {
            errs.invalid(&format!("{path}.volumes[0].name"), v, LABEL_MSG);
        }
    } else if volumes.len() > 1 {
        let mut seen = std::collections::HashSet::with_capacity(volumes.len());
        for (i, v) in volumes.iter().enumerate() {
            if v.is_empty() {
                errs.required(&format!("{path}.volumes[{i}].name"));
            } else if !dns_label(v) {
                errs.invalid(&format!("{path}.volumes[{i}].name"), v, LABEL_MSG);
            } else if !seen.insert(*v) {
                errs.duplicate(&format!("{path}.volumes[{i}].name"), v);
            }
        }
    }
    let mut first_name: Option<&str> = None;
    let mut names: Option<std::collections::HashSet<&str>> = None;
    for list in ["initContainers", "containers", "ephemeralContainers"] {
        for (i, c) in spec[list].as_array().into_iter().flatten().enumerate() {
            let name = s(&c["name"]);
            if name.is_empty() {
                errs.required(&format!("{path}.{list}[{i}].name"));
            } else if !dns_label(name) {
                errs.invalid(&format!("{path}.{list}[{i}].name"), name, LABEL_MSG);
            } else if let Some(set) = &mut names {
                if !set.insert(name) {
                    errs.duplicate(&format!("{path}.{list}[{i}].name"), name);
                }
            } else if let Some(prev) = first_name {
                if prev == name {
                    errs.duplicate(&format!("{path}.{list}[{i}].name"), name);
                } else {
                    let mut set = std::collections::HashSet::with_capacity(4);
                    set.insert(prev);
                    set.insert(name);
                    names = Some(set);
                }
            } else {
                first_name = Some(name);
            }
            if list != "ephemeralContainers" && s(&c["image"]).trim().is_empty() {
                errs.required(&format!("{path}.{list}[{i}].image"));
            }
            if list == "containers" && (!c["restartPolicy"].is_null() || c["restartPolicyRules"].as_array().is_some_and(|r| !r.is_empty())) {
                container_restart(&mut errs, &format!("{path}.{list}[{i}]"), c);
            }
            if let Some(p) = c["securityContext"]["procMount"].as_str() {
                if !["Default", "Unmasked"].contains(&p) {
                    errs.unsupported(&format!("{path}.{list}[{i}].securityContext.procMount"), p, &["Default", "Unmasked"]);
                } else if p == "Unmasked" && spec["hostUsers"] != false {
                    errs.invalid(&format!("{path}.{list}[{i}].securityContext.procMount"), p, "`hostUsers` must be false to use `Unmasked`");
                }
            }
            // lifecycle.stopSignal (ContainerStopSignals): only with the pod's OS named, one of its signals.
            if let Some(sig) = c["lifecycle"]["stopSignal"].as_str() {
                let f = format!("{path}.{list}[{i}].lifecycle.stopSignal");
                match s(&spec["os"]["name"]) {
                    "" => errs.0.push(format!("{f}: Forbidden: may not be set for containers with empty `spec.os.name`")),
                    "windows" if !["SIGKILL", "SIGTERM"].contains(&sig) => errs.unsupported(&f, sig, &["SIGKILL", "SIGTERM"]),
                    "windows" => {}
                    _ => {
                        let linux = crate::sig::linux_stop_signals();
                        if !linux.iter().any(|x| x == sig) {
                            errs.unsupported(&f, sig, &linux.iter().map(String::as_str).collect::<Vec<_>>());
                        }
                    }
                }
            }
            for (j, e) in c["env"].as_array().into_iter().flatten().enumerate() {
                let n = s(&e["name"]);
                if n.is_empty() {
                    errs.required(&format!("{path}.{list}[{i}].env[{j}].name"));
                } else if !env_name(n) {
                    errs.invalid(&format!("{path}.{list}[{i}].env[{j}].name"), n, "a valid environment variable name must consist only of printable ASCII characters other than '='");
                }
                let file = &e["valueFrom"]["fileKeyRef"];
                if file.is_object() {
                    file_key(&mut errs, &format!("{path}.{list}[{i}].env[{j}].valueFrom.fileKeyRef"), file);
                }
            }
            for (j, p) in c["ports"].as_array().into_iter().flatten().enumerate() {
                let port = p["containerPort"].as_i64().unwrap_or(0);
                if !(1..=65535).contains(&port) {
                    errs.invalid(&format!("{path}.{list}[{i}].ports[{j}].containerPort"), &port.to_string(), "must be between 1 and 65535, inclusive");
                }
                let proto = p["protocol"].as_str().unwrap_or("TCP");
                if !["TCP", "UDP", "SCTP"].contains(&proto) {
                    errs.unsupported(&format!("{path}.{list}[{i}].ports[{j}].protocol"), proto, &["SCTP", "TCP", "UDP"]);
                }
            }
            for (j, m) in c["volumeMounts"].as_array().into_iter().flatten().enumerate() {
                let n = s(&m["name"]);
                if !volumes.contains(&n) && !claims.contains(&n) {
                    errs.0.push(format!("{path}.{list}[{i}].volumeMounts[{j}].name: Not found: {}", Value::String(n.into())));
                }
                if s(&m["mountPath"]).is_empty() {
                    errs.required(&format!("{path}.{list}[{i}].volumeMounts[{j}].mountPath"));
                }
            }
        }
    }
    if spec["containers"].as_array().map_or(true, Vec::is_empty) {
        errs.required(&format!("{path}.containers"));
    }
    if let Some(p) = spec["restartPolicy"].as_str() {
        if !["Always", "OnFailure", "Never"].contains(&p) {
            errs.unsupported(&format!("{path}.restartPolicy"), p, &["Always", "OnFailure", "Never"]);
        }
    }
    if let Some(p) = spec["dnsPolicy"].as_str() {
        if !["ClusterFirst", "ClusterFirstWithHostNet", "Default", "None"].contains(&p) {
            errs.unsupported(&format!("{path}.dnsPolicy"), p, &["ClusterFirst", "ClusterFirstWithHostNet", "Default", "None"]);
        }
        if p == "None" && !spec["dnsConfig"].is_object() {
            errs.required(&format!("{path}.dnsConfig"));
        }
    }
    if let Some(sc_arr) = spec["securityContext"]["sysctls"].as_array().filter(|a| !a.is_empty()) {
        let mut sysctls = std::collections::HashSet::with_capacity(sc_arr.len());
        for (i, x) in sc_arr.iter().enumerate() {
            let n = s(&x["name"]);
            if n.is_empty() {
                errs.required(&format!("{path}.securityContext.sysctls[{i}].name"));
            } else if !sysctl_name(n) {
                errs.invalid(&format!("{path}.securityContext.sysctls[{i}].name"), n, "must have at most 253 characters and match regex ^([a-z0-9]([-_a-z0-9]*[a-z0-9])?[\\./])*[a-z0-9]([-_a-z0-9]*[a-z0-9])?$");
            } else if !sysctls.insert(n) {
                errs.duplicate(&format!("{path}.securityContext.sysctls[{i}].name"), n);
            }
        }
    }
    // Users and groups are of 31 bits: the node would read another as none, or as root.
    let bad_id = |v: &Value| !v.is_null() && !v.as_i64().is_some_and(|n| (0..=i64::from(i32::MAX)).contains(&n));
    let sc = &spec["securityContext"];
    if sc.is_object() {
        for f in ["runAsUser", "runAsGroup", "fsGroup"] {
            let v = &sc[f];
            if bad_id(v) {
                errs.0.push(format!("{path}.securityContext.{f}: Invalid value: {v}: must be between 0 and 2147483647, inclusive"));
            }
        }
        for (i, g) in sc["supplementalGroups"].as_array().into_iter().flatten().enumerate() {
            if bad_id(g) {
                errs.0.push(format!("{path}.securityContext.supplementalGroups[{i}]: Invalid value: {g}: must be between 0 and 2147483647, inclusive"));
            }
        }
    }
    for list in ["initContainers", "containers", "ephemeralContainers"] {
        for (i, c) in spec[list].as_array().into_iter().flatten().enumerate() {
            let csc = &c["securityContext"];
            if csc.is_object() {
                for f in ["runAsUser", "runAsGroup"] {
                    let v = &csc[f];
                    if bad_id(v) {
                        errs.0.push(format!("{path}.{list}[{i}].securityContext.{f}: Invalid value: {v}: must be between 0 and 2147483647, inclusive"));
                    }
                }
            }
        }
    }
    // A user namespace with one of the node's: refused, as kube-apiserver does (validateHostUsers).
    if spec["hostUsers"] == false {
        for (f, name) in [("hostNetwork", "hostNetwork"), ("hostPID", "HostPID"), ("hostIPC", "HostIPC")] {
            if spec[f] == true {
                errs.0.push(format!("{path}.{name}: Forbidden: when `pod.Spec.HostUsers` is false"));
            }
        }
    }
    if let Some(h) = spec["hostnameOverride"].as_str() {
        let f = format!("{path}.hostnameOverride");
        for (other, name) in [("setHostnameAsFQDN", "setHostnameAsFQDN"), ("hostNetwork", "hostNetwork")] {
            if spec[other] == true {
                errs.0.push(format!("{f}: Forbidden: may not be specified when {name} is true"));
            }
        }
        if h.len() > 64 {
            errs.0.push(format!("{f}: Too long: may not be more than 64 bytes"));
        }
        if !crate::obj::valid_name(h, false) {
            errs.invalid(&f, h, SUBDOMAIN_MSG);
        }
    }
    pod_resources(&mut errs, spec, path);
    if let Some(g) = spec["terminationGracePeriodSeconds"].as_i64() {
        if g < 0 {
            errs.invalid(&format!("{path}.terminationGracePeriodSeconds"), &g.to_string(), "must be greater than or equal to 0");
        }
    }
    if let Some(d) = spec["activeDeadlineSeconds"].as_i64() {
        if d <= 0 {
            errs.invalid(&format!("{path}.activeDeadlineSeconds"), &d.to_string(), "must be greater than 0");
        }
    }
    // The PodGroup the pod is scheduled with (GenericWorkload): one of the union, named.
    let group = &spec["schedulingGroup"];
    if !group.is_null() {
        match group["podGroupName"].as_str() {
            None => errs.0.push(format!("{path}.schedulingGroup: Invalid value: \"\": must specify one of: `podGroupName`")),
            Some(n) if !crate::obj::valid_name(n, false) => errs.invalid(&format!("{path}.schedulingGroup.podGroupName"), n, SUBDOMAIN_MSG),
            Some(_) => {}
        }
    }
    errs.result()
}

/// A variable read from a file of a volume (`fileKeyRef`, KEP-3721).
fn file_key(errs: &mut Errs, at: &str, r: &Value) {
    let key = s(&r["key"]);
    if key.is_empty() {
        errs.required(&format!("{at}.key"));
    } else if !env_name(key) {
        errs.invalid(&format!("{at}.key"), key, "a valid environment variable name must consist only of printable ASCII characters other than '='");
    }
    let volume = s(&r["volumeName"]);
    if volume.is_empty() {
        errs.required(&format!("{at}.volumeName"));
    } else if !dns_label(volume) {
        errs.invalid(&format!("{at}.volumeName"), volume, LABEL_MSG);
    }
    let file = s(&r["path"]);
    if file.is_empty() {
        errs.required(&format!("{at}.path"));
    } else if file.split('/').any(|p| p == "..") {
        errs.invalid(&format!("{at}.path"), file, "must not contain '..'");
    }
}

/// A pod's own resources (`spec.resources`, KEP-2837): cpu, memory and huge pages only, no request
/// over its limit, and room in them for what each container asks (validatePodResources).
fn pod_resources(errs: &mut Errs, spec: &Value, path: &str) {
    use crate::obj::{containers_ask, pod_level, quantity};
    let own = &spec["resources"];
    if !own.is_object() {
        return;
    }
    if !own["claims"].is_null() {
        errs.0.push(format!("{path}.resources.claims: Forbidden: claims may not be set for Resources at pod-level"));
    }
    for f in ["limits", "requests"] {
        for (k, v) in own[f].as_object().into_iter().flatten() {
            let at = format!("{path}.resources.{f}[{k}]");
            if !pod_level(k) {
                errs.unsupported(&at, k, &["cpu", "hugepages-", "memory"]);
            }
            match quantity(v) {
                None => errs.invalid(&at, s(v), "must be a quantity"),
                Some(q) if q < 0.0 => errs.invalid(&at, s(v), "must be greater than or equal to 0"),
                Some(q) if f == "requests" => {
                    if quantity(&own["limits"][k]).is_some_and(|l| q > l) {
                        errs.invalid(&format!("{path}.resources.requests"), s(v), &format!("must be less than or equal to {k} limit of {}", s(&own["limits"][k])));
                    }
                    if let Some(asked) = containers_ask(spec, "requests", k).filter(|a| *a > q) {
                        errs.invalid(&at, s(v), &format!("must be greater than or equal to aggregate container requests of {}", crate::obj::written(k, asked)));
                    }
                }
                Some(l) => {
                    for (i, c) in spec["containers"].as_array().into_iter().flatten().enumerate() {
                        let theirs = &c["resources"]["limits"][k];
                        if quantity(theirs).is_some_and(|t| t > l) {
                            errs.invalid(&format!("{path}.resources.containers[{i}][{k}].limits"), s(theirs), &format!("must be less than or equal to pod limits of {}", s(v)));
                        }
                    }
                }
            }
        }
    }
}

/// A regular container's own restartPolicy and restartPolicyRules (KEP-5307), as
/// kube-apiserver checks them.
fn container_restart(errs: &mut Errs, at: &str, c: &Value) {
    if let Some(p) = c["restartPolicy"].as_str() {
        if !["Always", "OnFailure", "Never"].contains(&p) {
            errs.unsupported(&format!("{at}.restartPolicy"), p, &["Always", "OnFailure", "Never"]);
        }
    }
    let rules = c["restartPolicyRules"].as_array().map(Vec::as_slice).unwrap_or_default();
    if rules.is_empty() {
        return;
    }
    if c["restartPolicy"].as_str().is_none() {
        errs.0.push(format!("{at}.restartPolicyRules: Invalid value: must be set together with restartPolicy"));
    }
    if rules.len() > 20 {
        errs.0.push(format!("{at}.restartPolicyRules: Too many: {}: must have at most 20 items", rules.len()));
    }
    for (k, r) in rules.iter().enumerate() {
        let rat = format!("{at}.restartPolicyRules[{k}]");
        match r["action"].as_str() {
            None | Some("") => errs.required(&format!("{rat}.action")),
            Some("Restart") => {}
            Some(a) => errs.unsupported(&format!("{rat}.action"), a, &["Restart"]),
        }
        let codes = &r["exitCodes"];
        if !codes.is_object() {
            errs.required(&format!("{rat}.exitCodes"));
            continue;
        }
        match codes["operator"].as_str() {
            None | Some("") => errs.required(&format!("{rat}.exitCodes.operator")),
            Some("In" | "NotIn") => {}
            Some(o) => errs.unsupported(&format!("{rat}.exitCodes.operator"), o, &["In", "NotIn"]),
        }
        let values = codes["values"].as_array().map(Vec::as_slice).unwrap_or_default();
        if values.len() > 255 {
            errs.0.push(format!("{rat}.exitCodes.values: Too many: {}: must have at most 255 items", values.len()));
        }
        let mut seen = std::collections::HashSet::new();
        for (j, v) in values.iter().enumerate() {
            match v.as_i64() {
                None => errs.invalid(&format!("{rat}.exitCodes.values[{j}]"), &v.to_string(), "must be an integer"),
                Some(n) if !seen.insert(n) => errs.duplicate(&format!("{rat}.exitCodes.values[{j}]"), &n.to_string()),
                Some(_) => {}
            }
        }
    }
}

const SUBDOMAIN_MSG: &str = "a lowercase RFC 1123 subdomain must consist of lower case alphanumeric characters, '-' or '.', and must start and end with an alphanumeric character (e.g. 'example.com', regex used for validation is '[a-z0-9]([-a-z0-9]*[a-z0-9])?(\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*')";

/// A PodGroupSchedulingPolicy (scheduling.k8s.io/v1alpha3): `basic` or `gang`, and a gang's
/// minCount of at least 1.
fn scheduling_policy(errs: &mut Errs, p: &Value, at: &str) {
    let set: Vec<&str> = ["basic", "gang"].into_iter().filter(|f| !p[*f].is_null()).collect();
    match set.len() {
        0 => errs.0.push(format!("{at}: Invalid value: \"\": must specify one of: `basic`, `gang`")),
        1 => {}
        _ => errs.0.push(format!("{at}: Invalid value: \"{{{}}}\": must specify exactly one of: `basic`, `gang`", set.join(", "))),
    }
    if p["gang"].is_object() {
        match p["gang"]["minCount"].as_i64() {
            None => errs.required(&format!("{at}.gang.minCount")),
            Some(n) if n < 1 => errs.0.push(format!("{at}.gang.minCount: Invalid value: {n}: must be greater than or equal to 1")),
            Some(_) => {}
        }
    }
}

/// A NetworkPolicy (pkg/apis/networking/validation): its selectors, its ports and its blocks. One
/// that is wrong would let through less, or more, than whoever wrote it believes.
pub fn network_policy(o: &Value) -> Result<(), String> {
    let mut errs = Errs(Vec::new());
    let spec = &o["spec"];
    let list = |v: &Value| v.as_array().cloned().unwrap_or_default();
    let selector = |errs: &mut Errs, sel: &Value, at: &str| {
        if !sel.is_null() && crate::obj::selector_reqs(sel).is_none() {
            errs.0.push(format!("{at}: Invalid value: {sel}: not a valid label selector"));
        }
    };
    selector(&mut errs, &spec["podSelector"], "spec.podSelector");
    for (way, peers) in [("ingress", "from"), ("egress", "to")] {
        for (i, rule) in list(&spec[way]).iter().enumerate() {
            for (j, p) in list(&rule["ports"]).iter().enumerate() {
                policy_port(&mut errs, p, &format!("spec.{way}[{i}].ports[{j}]"));
            }
            for (j, p) in list(&rule[peers]).iter().enumerate() {
                let at = format!("spec.{way}[{i}].{peers}[{j}]");
                selector(&mut errs, &p["podSelector"], &format!("{at}.podSelector"));
                selector(&mut errs, &p["namespaceSelector"], &format!("{at}.namespaceSelector"));
                let others = !p["podSelector"].is_null() || !p["namespaceSelector"].is_null();
                if p["ipBlock"].is_object() {
                    ip_block(&mut errs, &p["ipBlock"], &format!("{at}.ipBlock"));
                    if others {
                        errs.0.push(format!("{at}: Forbidden: may not specify both ipBlock and another peer"));
                    }
                } else if !others {
                    errs.0.push(format!("{at}: Required value: must specify a peer"));
                }
            }
        }
    }
    let types = list(&spec["policyTypes"]);
    if types.len() > 2 {
        errs.0.push(format!("spec.policyTypes: Invalid value: {}: may not specify more than two policyTypes", spec["policyTypes"]));
    }
    for (i, t) in types.iter().enumerate().filter(|(_, t)| !matches!(s(t), "Ingress" | "Egress")) {
        errs.unsupported(&format!("spec.policyTypes[{i}]"), s(t), &["Ingress", "Egress"]);
    }
    errs.result()
}

fn policy_port(errs: &mut Errs, p: &Value, at: &str) {
    if p["protocol"].as_str().is_some_and(|t| !matches!(t, "TCP" | "UDP" | "SCTP")) {
        errs.unsupported(&format!("{at}.protocol"), s(&p["protocol"]), &["TCP", "UDP", "SCTP"]);
    }
    let (port, end) = (&p["port"], &p["endPort"]);
    let mut wrong = |field: &str, v: &Value, why: &str| errs.0.push(format!("{at}.{field}: Invalid value: {v}: {why}"));
    let number = |n: &Value| n.as_i64().is_some_and(|n| (1..=65535).contains(&n));
    const RANGE: &str = "must be between 1 and 65535, inclusive";
    match port {
        Value::Null if !end.is_null() => wrong("endPort", end, "may not be specified when `port` is not specified"),
        Value::Null => {}
        Value::String(name) => {
            if !end.is_null() {
                wrong("endPort", end, "may not be specified when `port` is non-numeric");
            }
            let b = name.as_bytes();
            for (bad, why) in [(b.len() > 15, "must be no more than 15 characters"),
                (!b.iter().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-'), "must contain only alphanumeric characters (a-z, 0-9), and hyphens (-)"),
                (!b.iter().any(u8::is_ascii_lowercase), "must contain at least one letter (a-z)"), (name.contains("--"), "must not contain consecutive hyphens"),
                (name.starts_with('-') || name.ends_with('-'), "must not begin or end with a hyphen")] {
                if bad {
                    wrong("port", port, why);
                }
            }
        }
        n => {
            if !number(n) {
                wrong("port", n, RANGE);
            }
            if !end.is_null() {
                if end.as_i64() < n.as_i64() {
                    wrong("endPort", end, "must be greater than or equal to `port`");
                }
                if !number(end) {
                    wrong("endPort", end, RANGE);
                }
            }
        }
    }
}

fn ip_block(errs: &mut Errs, b: &Value, at: &str) {
    // As numbers of 128 bits, the version aside: (version, network, length of the prefix).
    let parse = |c: &str| -> Option<(bool, u128, u32)> {
        let (ip, len) = c.split_once('/')?;
        let (ip, len, bits) = match ip.parse::<std::net::IpAddr>().ok()? {
            std::net::IpAddr::V4(a) => (u128::from(u32::from(a)) << 96, len.parse::<u32>().ok()?, 32),
            std::net::IpAddr::V6(a) => (u128::from(a), len.parse::<u32>().ok()?, 128),
        };
        (len <= bits).then(|| (bits == 32, ip & u128::MAX.checked_shl(128 - len).unwrap_or(0), len))
    };
    const CIDR: &str = "must be a valid CIDR value, (e.g. 10.9.8.0/24 or 2001:db8::/64)";
    let cidr = s(&b["cidr"]);
    if cidr.is_empty() {
        return errs.required(&format!("{at}.cidr"));
    }
    let whole = parse(cidr);
    if whole.is_none() {
        errs.invalid(&format!("{at}.cidr"), cidr, CIDR);
    }
    for (i, e) in b["except"].as_array().into_iter().flatten().map(s).enumerate() {
        match (whole, parse(e)) {
            (_, None) => errs.invalid(&format!("{at}.except[{i}]"), e, CIDR),
            (Some((v4, net, len)), Some((also, part, more))) if v4 != also || more <= len || part & u128::MAX.checked_shl(128 - len).unwrap_or(0) != net =>
                errs.invalid(&format!("{at}.except[{i}]"), e, "must be a strict subset of `cidr`"),
            _ => {}
        }
    }
}

/// A Workload (scheduling.k8s.io/v1alpha3): its PodGroup templates, at most 8, named.
pub fn workload(o: &Value) -> Result<(), String> {
    let mut errs = Errs(Vec::new());
    let spec = &o["spec"];
    if !spec["compositePodGroupTemplates"].is_null() {
        errs.0.push("spec.compositePodGroupTemplates: Forbidden: disabled by feature gate CompositePodGroup".to_string());
    }
    let templates = spec["podGroupTemplates"].as_array().cloned().unwrap_or_default();
    if templates.is_empty() && spec["compositePodGroupTemplates"].is_null() {
        errs.0.push("spec: Invalid value: \"\": must specify one of: `compositePodGroupTemplates`, `podGroupTemplates`".to_string());
    }
    if templates.len() > 8 {
        errs.0.push(format!("spec.podGroupTemplates: Too many: {}: must have at most 8 items", templates.len()));
    }
    let mut seen = std::collections::HashSet::new();
    for (i, t) in templates.iter().enumerate() {
        let at = format!("spec.podGroupTemplates[{i}]");
        let n = s(&t["name"]);
        if n.is_empty() {
            errs.required(&format!("{at}.name"));
        } else if !dns_label(n) {
            errs.invalid(&format!("{at}.name"), n, LABEL_MSG);
        } else if !seen.insert(n) {
            errs.duplicate(&format!("{at}.name"), n);
        }
        scheduling_policy(&mut errs, &t["schedulingPolicy"], &format!("{at}.schedulingPolicy"));
    }
    errs.result()
}

/// A PodGroup (scheduling.k8s.io/v1alpha3): its policy, and the Workload template it was made of.
pub fn pod_group(o: &Value) -> Result<(), String> {
    let mut errs = Errs(Vec::new());
    let spec = &o["spec"];
    scheduling_policy(&mut errs, &spec["schedulingPolicy"], "spec.schedulingPolicy");
    let w = &spec["workloadRef"];
    if !w.is_null() {
        match s(&w["workloadName"]) {
            "" => errs.required("spec.workloadRef.workloadName"),
            n if !crate::obj::valid_name(n, false) => errs.invalid("spec.workloadRef.workloadName", n, SUBDOMAIN_MSG),
            _ => {}
        }
        match s(&w["templateName"]) {
            "" => errs.required("spec.workloadRef.templateName"),
            n if !dns_label(n) => errs.invalid("spec.workloadRef.templateName", n, LABEL_MSG),
            _ => {}
        }
    }
    errs.result()
}

/// What an update may not change: a pod's PodGroup; a PodGroup's policy (but a gang's
/// minCount) and template; a Workload's controller and its templates' names.
pub fn immutable(kind: &str, new: &Value, cur: &Value) -> Result<(), String> {
    let fixed = |f: &str, a: &Value, b: &Value| if a != b { Err(format!("{f}: Invalid value: null: field is immutable")) } else { Ok(()) };
    match kind {
        "pods" => fixed("spec.schedulingGroup", &new["spec"]["schedulingGroup"], &cur["spec"]["schedulingGroup"]),
        "podgroups" => {
            let (n, c) = (&new["spec"], &cur["spec"]);
            fixed("spec.schedulingPolicy.basic", &n["schedulingPolicy"]["basic"], &c["schedulingPolicy"]["basic"])?;
            match (n["schedulingPolicy"]["gang"].is_null(), c["schedulingPolicy"]["gang"].is_null()) {
                (false, true) => return Err("spec.schedulingPolicy.gang: Invalid value: null: field cannot be set once created".into()),
                (true, false) => return Err("spec.schedulingPolicy.gang: Invalid value: null: field cannot be cleared once set".into()),
                _ => {}
            }
            fixed("spec.workloadRef", &n["workloadRef"], &c["workloadRef"])
        }
        "workloads" => {
            fixed("spec.controllerRef", &new["spec"]["controllerRef"], &cur["spec"]["controllerRef"])?;
            let names = |v: &Value| v["spec"]["podGroupTemplates"].as_array().into_iter().flatten().map(|t| s(&t["name"]).to_string()).collect::<Vec<_>>();
            let (n, c) = (names(new), names(cur));
            if let Some(i) = n.iter().position(|x| !c.contains(x)) {
                return Err(format!("spec.podGroupTemplates[{i}]: Forbidden: item may not be added"));
            }
            if c.iter().any(|x| !n.contains(x)) {
                return Err("spec.podGroupTemplates: Forbidden: item may not be removed".into());
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn config_keys() {
        assert!(config("Secret", &json!({"data": {"a.b": "x", "A_B-c": "y"}})).is_ok());
        assert!(config("Secret", &json!({"data": {"": "x"}})).unwrap_err().contains("data[]: Invalid value: \"\""));
        assert!(config("ConfigMap", &json!({"data": {"a": "x"}, "binaryData": {"a": "eA=="}})).is_err());
        assert!(config("ConfigMap", &json!({"data": {"..x": "y"}})).is_err());
    }

    #[test]
    fn a_pod_s_own_resources() {
        let of = |own: Value, c: Value| pod_spec(&json!({"resources": own, "containers": [{"name": "a", "image": "i", "resources": c}, {"name": "b", "image": "i", "resources": c}]}), "spec");
        assert!(of(json!({"requests": {"cpu": "1", "memory": "1Gi"}, "limits": {"cpu": "2", "memory": "1Gi", "hugepages-2Mi": "4Mi"}}), json!({"requests": {"cpu": "500m"}, "limits": {"cpu": "2"}})).is_ok());
        for (own, c, why) in [
            (json!({"requests": {"cpu": "2"}, "limits": {"cpu": "1"}}), Value::Null, "spec.resources.requests: Invalid value: \"2\": must be less than or equal to cpu limit of 1"),
            (json!({"requests": {"cpu": "1"}}), json!({"requests": {"cpu": "600m"}}), "spec.resources.requests[cpu]: Invalid value: \"1\": must be greater than or equal to aggregate container requests of 1200m"),
            (json!({"limits": {"memory": "1Gi"}}), json!({"limits": {"memory": "2Gi"}}), "\"2Gi\": must be less than or equal to pod limits of 1Gi"),
            (json!({"limits": {"nvidia.com/gpu": "1"}}), Value::Null, "spec.resources.limits[nvidia.com/gpu]: Unsupported value"),
            (json!({"limits": {"cpu": "-1"}}), Value::Null, "must be greater than or equal to 0"),
            (json!({"claims": [{"name": "gpu"}]}), Value::Null, "spec.resources.claims: Forbidden"),
        ] {
            let e = of(own, c).unwrap_err();
            assert!(e.contains(why), "{e}");
        }
    }

    #[test]
    fn users_and_groups_are_of_31_bits() {
        let of = |pod: Value, c: Value| pod_spec(&json!({"securityContext": pod, "containers": [{"name": "c", "image": "i", "securityContext": c}]}), "spec").err().unwrap_or_default();
        assert_eq!(of(json!({"runAsUser": 0, "runAsGroup": 2147483647, "fsGroup": 1, "supplementalGroups": [1, 2]}), json!({"runAsUser": 1000, "runAsGroup": null})), "");
        assert_eq!(of(json!({"runAsUser": -1}), json!({})), "spec.securityContext.runAsUser: Invalid value: -1: must be between 0 and 2147483647, inclusive");
        assert_eq!(of(json!({"supplementalGroups": [1, 2147483648u64]}), json!({})), "spec.securityContext.supplementalGroups[1]: Invalid value: 2147483648: must be between 0 and 2147483647, inclusive");
        for v in [json!(4294967296u64), json!("0"), json!(0.5)] {
            assert_eq!(of(json!({}), json!({"runAsUser": v})), format!("spec.containers[0].securityContext.runAsUser: Invalid value: {v}: must be between 0 and 2147483647, inclusive"));
        }
    }

    #[test]
    fn hostnames_proc_and_file_variables() {
        let of = |more: Value, sc: Value, env: Value| {
            let mut spec = json!({"containers": [{"name": "a", "image": "i", "securityContext": sc, "env": env}]});
            crate::obj::merge_changed(&mut spec, &more);
            pod_spec(&spec, "spec").err().unwrap_or_default()
        };
        let none = || json!({});
        assert_eq!(of(json!({"hostnameOverride": "db.example.com"}), none(), json!([])), "");
        assert!(of(json!({"hostnameOverride": "Not_One"}), none(), json!([])).starts_with("spec.hostnameOverride: Invalid value: \"Not_One\""));
        assert!(of(json!({"hostnameOverride": "a".repeat(65)}), none(), json!([])).contains("may not be more than 64 bytes"));
        assert!(of(json!({"hostnameOverride": "a", "hostNetwork": true}), none(), json!([])).contains("Forbidden: may not be specified when hostNetwork is true"));
        assert_eq!(of(json!({"hostUsers": false}), json!({"procMount": "Unmasked"}), json!([])), "");
        assert!(of(none(), json!({"procMount": "Unmasked"}), json!([])).contains("`hostUsers` must be false to use `Unmasked`"));
        assert!(of(none(), json!({"procMount": "All"}), json!([])).contains("supported values: \"Default\", \"Unmasked\""));
        let env = |r: Value| json!([{"name": "T", "valueFrom": {"fileKeyRef": r}}]);
        assert_eq!(of(none(), none(), env(json!({"volumeName": "v", "path": "a/env", "key": "T"}))), "");
        let e = of(none(), none(), env(json!({"path": "../env"})));
        assert!(["fileKeyRef.key: Required", "fileKeyRef.volumeName: Required", "must not contain '..'"].iter().all(|w| e.contains(w)), "{e}");
    }

    #[test]
    fn pod_specs() {
        let ok = json!({"containers": [{"name": "c", "image": "busybox", "volumeMounts": [{"name": "v", "mountPath": "/v"}]}], "volumes": [{"name": "v"}]});
        assert!(pod_spec(&ok, "spec").is_ok());
        let bad = json!({"containers": [{"name": "c", "image": "busybox"}],
            "securityContext": {"sysctls": [{"name": "foo-", "value": "bar"}, {"name": "kernel.shmmax", "value": "1"}, {"name": "bar..", "value": "42"}]}});
        let e = pod_spec(&bad, "spec").unwrap_err();
        assert!(e.contains("\"foo-\"") && e.contains("\"bar..\"") && !e.contains("kernel.shmmax"), "{e}");
        let dup = json!({"containers": [{"name": "c", "image": "a"}, {"name": "c", "image": "b"}]});
        assert!(pod_spec(&dup, "spec").unwrap_err().contains("Duplicate value"));
        assert!(pod_spec(&json!({"containers": [{"name": "c", "image": "a", "volumeMounts": [{"name": "nope", "mountPath": "/x"}]}]}), "spec").is_err());
    }

    #[test]
    fn host_namespaces_without_host_users() {
        let c = json!([{"name": "c", "image": "busybox"}]);
        assert!(pod_spec(&json!({"containers": c, "hostUsers": false}), "spec").is_ok());
        assert!(pod_spec(&json!({"containers": c, "hostUsers": true, "hostNetwork": true}), "spec").is_ok());
        let e = pod_spec(&json!({"containers": c, "hostUsers": false, "hostNetwork": true, "hostPID": true}), "spec").unwrap_err();
        assert!(e.contains("spec.hostNetwork: Forbidden: when `pod.Spec.HostUsers` is false") && e.contains("spec.HostPID: Forbidden"), "{e}");
    }

    #[test]
    fn stop_signals() {
        let with = |os: Value, sig: &str| json!({"os": os, "containers": [{"name": "c", "image": "a", "lifecycle": {"stopSignal": sig}}]});
        assert!(pod_spec(&with(json!({"name": "linux"}), "SIGUSR1"), "spec").is_ok());
        assert!(pod_spec(&with(json!({"name": "linux"}), "SIGRTMIN+3"), "spec").is_ok());
        let e = pod_spec(&with(Value::Null, "SIGUSR1"), "spec").unwrap_err();
        assert_eq!(e, "spec.containers[0].lifecycle.stopSignal: Forbidden: may not be set for containers with empty `spec.os.name`");
        let e = pod_spec(&with(json!({"name": "linux"}), "USR1"), "spec").unwrap_err();
        assert!(e.starts_with("spec.containers[0].lifecycle.stopSignal: Unsupported value: \"USR1\": supported values: \"SIGABRT\""), "{e}");
        assert!(pod_spec(&with(json!({"name": "windows"}), "SIGKILL"), "spec").is_ok());
        assert!(pod_spec(&with(json!({"name": "windows"}), "SIGUSR1"), "spec").is_err());
    }

    #[test]
    fn container_restart_rules() {
        let spec = |c: Value| json!({"containers": [c]});
        let ok = json!({"name": "c", "image": "a", "restartPolicy": "Never",
            "restartPolicyRules": [{"action": "Restart", "exitCodes": {"operator": "In", "values": [42, 43]}}]});
        assert!(pod_spec(&spec(ok), "spec").is_ok());
        assert!(pod_spec(&spec(json!({"name": "c", "image": "a", "restartPolicy": "OnFailure"})), "spec").is_ok());
        let e = pod_spec(&spec(json!({"name": "c", "image": "a", "restartPolicy": "Sometimes"})), "spec").unwrap_err();
        assert!(e.contains("spec.containers[0].restartPolicy: Unsupported value: \"Sometimes\""), "{e}");
        let bad = json!({"name": "c", "image": "a",
            "restartPolicyRules": [{"action": "Kill", "exitCodes": {"operator": "Maybe", "values": [1, 1]}}, {"action": "Restart"}]});
        let e = pod_spec(&spec(bad), "spec").unwrap_err();
        for want in ["must be set together with restartPolicy", "restartPolicyRules[0].action: Unsupported value: \"Kill\"",
            "restartPolicyRules[0].exitCodes.operator: Unsupported value", "restartPolicyRules[0].exitCodes.values[1]: Duplicate value", "restartPolicyRules[1].exitCodes: Required value"] {
            assert!(e.contains(want), "{want}: {e}");
        }
    }

    #[test]
    fn a_statefulset_mounts_its_claims() {
        let spec = serde_json::json!({"containers": [{"name": "pg", "image": "postgres", "volumeMounts": [{"name": "data", "mountPath": "/data"}]}]});
        assert!(super::pod_spec(&spec, "spec.template.spec").is_err());
        assert!(super::pod_spec_with(&spec, "spec.template.spec", &["data"]).is_ok());
    }

    #[test]
    fn a_network_policy_says_what_it_means() {
        let check = |ingress: serde_json::Value| network_policy(&json!({"spec": {"podSelector": {}, "ingress": [ingress]}}));
        let port = |p: serde_json::Value| check(json!({"ports": [p]})).err().unwrap_or_default();
        let peer = |p: serde_json::Value| check(json!({"from": [p]})).err().unwrap_or_default();
        for ok in [json!({"port": 80}), json!({"port": 80, "endPort": 90, "protocol": "SCTP"}), json!({"port": "serve-80"}), json!({"protocol": "UDP"}), json!({})] {
            assert_eq!(port(ok.clone()), "", "{ok}");
        }
        for (bad, why) in [(json!({"port": 0}), "spec.ingress[0].ports[0].port: Invalid value: 0: must be between 1 and 65535, inclusive"),
            (json!({"port": 80, "endPort": 79}), "spec.ingress[0].ports[0].endPort: Invalid value: 79: must be greater than or equal to `port`"),
            (json!({"port": "web", "endPort": 79}), "spec.ingress[0].ports[0].endPort: Invalid value: 79: may not be specified when `port` is non-numeric"),
            (json!({"endPort": 79}), "spec.ingress[0].ports[0].endPort: Invalid value: 79: may not be specified when `port` is not specified"),
            (json!({"port": "80"}), "spec.ingress[0].ports[0].port: Invalid value: \"80\": must contain at least one letter (a-z)"),
            (json!({"port": 80, "protocol": "ICMP"}), "spec.ingress[0].ports[0].protocol: Unsupported value: \"ICMP\": supported values: \"TCP\", \"UDP\", \"SCTP\"")] {
            assert_eq!(port(bad), why);
        }
        for ok in [json!({"podSelector": {}}), json!({"namespaceSelector": {}, "podSelector": {"matchLabels": {"a": "b"}}}), json!({"ipBlock": {"cidr": "10.0.0.0/8", "except": ["10.1.0.0/16"]}}), json!({"ipBlock": {"cidr": "2001:db8::/32", "except": ["2001:db8:1::/48"]}}), json!({"ipBlock": {"cidr": "0.0.0.0/0", "except": ["10.0.0.0/8"]}})] {
            assert_eq!(peer(ok.clone()), "", "{ok}");
        }
        for (bad, why) in [(json!({}), "spec.ingress[0].from[0]: Required value: must specify a peer"),
            (json!({"podSelector": {}, "ipBlock": {"cidr": "10.0.0.0/8"}}), "spec.ingress[0].from[0]: Forbidden: may not specify both ipBlock and another peer"),
            (json!({"ipBlock": {"cidr": ""}}), "spec.ingress[0].from[0].ipBlock.cidr: Required value"),
            (json!({"ipBlock": {"cidr": "10.0.0.0"}}), "spec.ingress[0].from[0].ipBlock.cidr: Invalid value: \"10.0.0.0\": must be a valid CIDR value, (e.g. 10.9.8.0/24 or 2001:db8::/64)"),
            (json!({"ipBlock": {"cidr": "10.0.0.0/8", "except": ["11.0.0.0/16"]}}), "spec.ingress[0].from[0].ipBlock.except[0]: Invalid value: \"11.0.0.0/16\": must be a strict subset of `cidr`"),
            (json!({"ipBlock": {"cidr": "10.0.0.0/8", "except": ["10.0.0.0/8"]}}), "spec.ingress[0].from[0].ipBlock.except[0]: Invalid value: \"10.0.0.0/8\": must be a strict subset of `cidr`")] {
            assert_eq!(peer(bad), why);
        }
        assert!(peer(json!({"podSelector": {"matchExpressions": [{"key": "a", "operator": "Near"}]}})).contains("podSelector: Invalid value"));
        assert!(network_policy(&json!({"spec": {"podSelector": {}, "policyTypes": ["Ingress", "Out"]}})).unwrap_err().starts_with("spec.policyTypes[1]: Unsupported value: \"Out\""));
        // What is not said, as the API server fills it in.
        let mut o = json!({"metadata": {"name": "p"}, "spec": {"podSelector": {}, "egress": [{"ports": [{"port": 53}, {"port": 53, "protocol": "UDP"}]}]}});
        crate::obj::admit(crate::obj::res("networkpolicies"), &mut o).unwrap();
        assert_eq!((&o["spec"]["policyTypes"], &o["spec"]["egress"][0]["ports"]), (&json!(["Ingress", "Egress"]), &json!([{"port": 53, "protocol": "TCP"}, {"port": 53, "protocol": "UDP"}])));
    }
}
