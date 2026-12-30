//! Each rule, with the words upstream has for it (the expected texts were given by
//! k8s.io/pod-security-admission v0.37.3 for the same pods).
use super::*;
use serde_json::json;

fn at(level: &str, version: &str) -> At {
    let (p, errs) = policy(&json!({"pod-security.kubernetes.io/enforce": level, "pod-security.kubernetes.io/enforce-version": version}));
    assert!(errs.is_empty(), "{errs:?}");
    p.enforce
}

/// What a level holds against a pod of this spec (and annotations).
fn held(level: &str, version: &str, spec: &Value, annotations: Value) -> String {
    in_full(&evaluate(at(level, version), &json!({"annotations": annotations}), spec))
}

fn baseline(spec: Value) -> String {
    let said = held("baseline", "latest", &spec, Value::Null);
    if !said.is_empty() {
        // What baseline refuses, restricted does too, in its words or in others.
        assert_ne!(held("restricted", "latest", &spec, Value::Null), "", "{spec}");
    }
    said
}

/// A pod restricted takes, at every version, changed by a merge patch.
fn good(patch: Value) -> Value {
    let mut spec = json!({"securityContext": {"runAsNonRoot": true, "seccompProfile": {"type": "RuntimeDefault"}},
        "containers": [{"name": "a", "image": "i", "securityContext": {"allowPrivilegeEscalation": false, "capabilities": {"drop": ["ALL"]}}}]});
    crate::obj::merge(&mut spec, &patch, false);
    spec
}

fn restricted(patch: Value) -> String {
    held("restricted", "latest", &good(patch), Value::Null)
}

/// Two containers and an init one, each with this security context.
fn three(sc: Value) -> Value {
    json!({"initContainers": [{"name": "i", "securityContext": sc}], "containers": [{"name": "b", "securityContext": sc}, {"name": "a"}]})
}

#[test]
fn a_plain_pod_and_a_restricted_one() {
    for v in (0..45).map(|m| format!("v1.{m}")).chain(["latest".into()]) {
        assert_eq!(held("restricted", &v, &good(json!({})), Value::Null), "", "{v}");
        assert_eq!(held("baseline", &v, &json!({"containers": [{"name": "a"}]}), Value::Null), "", "{v}");
        assert_eq!(held("privileged", &v, &three(json!({"privileged": true})), Value::Null), "", "{v}");
    }
    assert_eq!(held("restricted", "latest", &json!({"containers": [{"name": "a"}]}), Value::Null),
        "allowPrivilegeEscalation != false (container \"a\" must set securityContext.allowPrivilegeEscalation=false), \
         unrestricted capabilities (container \"a\" must set securityContext.capabilities.drop=[\"ALL\"]), \
         runAsNonRoot != true (pod or container \"a\" must set securityContext.runAsNonRoot=true), \
         seccompProfile (pod or container \"a\" must set securityContext.seccompProfile.type to \"RuntimeDefault\" or \"Localhost\")");
    // The restricted level is the baseline one and more: at 1.0, no more than who it runs as.
    assert_eq!(held("restricted", "v1.0", &json!({"containers": [{"name": "a"}]}), Value::Null), "runAsNonRoot != true (pod or container \"a\" must set securityContext.runAsNonRoot=true)");
}

#[test]
fn baseline_host_namespaces_ports_and_paths() {
    assert_eq!(baseline(json!({"hostNetwork": true, "hostPID": true, "hostIPC": true, "containers": []})), "host namespaces (hostNetwork=true, hostPID=true, hostIPC=true)");
    assert_eq!(baseline(json!({"hostNetwork": false, "hostPID": false, "containers": [{"name": "a", "ports": [{"containerPort": 80}, {"hostPort": 0}]}]})), "");
    assert_eq!(baseline(json!({"containers": [{"name": "a", "ports": [{"hostPort": 80}]}]})), "hostPort (container \"a\" uses hostPort 80)");
    assert_eq!(baseline(json!({"containers": [{"name": "b", "ports": [{"hostPort": 9000}, {"hostPort": 80}]}, {"name": "a", "ports": [{"hostPort": 80}]}]})), "hostPort (containers \"b\", \"a\" use hostPorts 80, 9000)");
    assert_eq!(baseline(json!({"containers": [], "volumes": [{"name": "x", "hostPath": {"path": "/"}}, {"name": "e", "emptyDir": {}}]})), "hostPath volumes (volume \"x\")");
    assert_eq!(baseline(json!({"containers": [], "volumes": [{"name": "x", "hostPath": {}}, {"name": "y", "hostPath": {}}]})), "hostPath volumes (volumes \"x\", \"y\")");
}

#[test]
fn baseline_probes_to_another_host() {
    let spec = json!({"containers": [{"name": "b", "livenessProbe": {"httpGet": {"host": "example.com"}}, "lifecycle": {"preStop": {"tcpSocket": {"host": "8.8.8.8"}}}},
        {"name": "a", "startupProbe": {"tcpSocket": {"host": "example.com"}}, "readinessProbe": {"httpGet": {"path": "/"}}}]});
    assert_eq!(baseline(spec.clone()), "probe or lifecycle host (containers \"a\", \"b\" use probe or lifecycle hosts \"8.8.8.8\", \"example.com\")");
    assert_eq!(held("baseline", "v1.33", &spec, Value::Null), "");
    assert_eq!(baseline(json!({"containers": [{"name": "a", "lifecycle": {"postStart": {"httpGet": {"host": "x"}}}}]})), "probe or lifecycle host (container \"a\" uses probe or lifecycle host \"x\")");
}

#[test]
fn baseline_privileged_capabilities_and_windows() {
    assert_eq!(baseline(three(json!({"privileged": true}))), "privileged (containers \"i\", \"b\" must not set securityContext.privileged=true)");
    assert_eq!(baseline(three(json!({"privileged": false}))), "");
    // An ephemeral container is held as the others are.
    assert_eq!(baseline(json!({"containers": [], "ephemeralContainers": [{"name": "debug", "securityContext": {"privileged": true}}]})), "privileged (container \"debug\" must not set securityContext.privileged=true)");
    assert_eq!(baseline(three(json!({"capabilities": {"add": ["SYS_ADMIN", "CHOWN", "NET_RAW", "chown"]}}))),
        "non-default capabilities (containers \"i\", \"b\" must not include \"NET_RAW\", \"SYS_ADMIN\", \"chown\" in securityContext.capabilities.add)");
    assert_eq!(baseline(three(json!({"capabilities": {"add": CAPABILITIES}}))), "");
    assert_eq!(baseline(json!({"securityContext": {"windowsOptions": {"hostProcess": true}}, "containers": [{"name": "a", "securityContext": {"windowsOptions": {"hostProcess": true}}}]})),
        "hostProcess (pod and container \"a\" must not set securityContext.windowsOptions.hostProcess=true)");
}

#[test]
fn baseline_proc_mount() {
    let spec = |users: Value| json!({"hostUsers": users, "containers": [{"name": "a", "securityContext": {"procMount": "Unmasked"}}, {"name": "b", "securityContext": {"procMount": "Default"}}]});
    let said = "procMount (container \"a\" must not set securityContext.procMount to \"Unmasked\")";
    assert_eq!(baseline(spec(Value::Null)), said);
    // In a user namespace it may, since 1.35, but never under restricted.
    assert_eq!(held("baseline", "latest", &spec(json!(false)), Value::Null), "");
    assert_eq!(held("baseline", "v1.34", &spec(json!(false)), Value::Null), said);
    assert_eq!(restricted(json!({"hostUsers": false, "containers": [{"name": "a", "securityContext": {"allowPrivilegeEscalation": false, "capabilities": {"drop": ["ALL"]}, "procMount": "Unmasked"}}]})), said);
}

#[test]
fn baseline_app_armor() {
    let armor = |t: &str| json!({"appArmorProfile": {"type": t}});
    assert_eq!(baseline(json!({"securityContext": armor("Localhost"), "containers": [{"name": "a", "securityContext": armor("RuntimeDefault")}]})), "");
    assert_eq!(baseline(json!({"securityContext": armor("Unconfined"), "containers": [{"name": "a", "securityContext": armor("Unconfined")}]})),
        "forbidden AppArmor profile (pod and container \"a\" must not set AppArmor profile type to \"Unconfined\")");
    let by = |v: &str| held("baseline", "latest", &json!({"containers": [{"name": "a", "securityContext": armor("Odd")}]}), json!({"container.apparmor.security.beta.kubernetes.io/a": v}));
    assert_eq!(by("unconfined"), "forbidden AppArmor profiles (container \"a\" and annotation must not set AppArmor profile type to \"Odd\", \"container.apparmor.security.beta.kubernetes.io/a=\"unconfined\"\")");
    assert_eq!(by("localhost/x"), "forbidden AppArmor profile (container \"a\" must not set AppArmor profile type to \"Odd\")");
}

#[test]
fn baseline_selinux() {
    let of = |t: &str| json!({"seLinuxOptions": {"type": t}});
    assert_eq!(baseline(json!({"securityContext": {"seLinuxOptions": {"level": "s0"}}, "containers": [{"name": "a", "securityContext": of("container_t")}, {"name": "b", "securityContext": of("container_engine_t")}]})), "");
    assert_eq!(held("baseline", "v1.30", &json!({"containers": [{"name": "b", "securityContext": of("container_engine_t")}]}), Value::Null),
        "seLinuxOptions (container \"b\" set forbidden securityContext.seLinuxOptions: type \"container_engine_t\")");
    assert_eq!(baseline(json!({"securityContext": {"seLinuxOptions": {"user": "u"}}, "containers": [{"name": "a", "securityContext": of("spc_t")}, {"name": "b", "securityContext": {"seLinuxOptions": {"role": "r", "type": "x_t"}}}]})),
        "seLinuxOptions (pod and containers \"a\", \"b\" set forbidden securityContext.seLinuxOptions: types \"spc_t\", \"x_t\"; user may not be set; role may not be set)");
}

#[test]
fn baseline_seccomp() {
    let of = |t: &str| json!({"seccompProfile": {"type": t}});
    let spec = json!({"securityContext": of("Unconfined"), "containers": [{"name": "a", "securityContext": of("Unconfined")}, {"name": "b", "securityContext": of("Localhost")}]});
    let said = "seccompProfile (pod and container \"a\" must not set securityContext.seccompProfile.type to \"Unconfined\")";
    assert_eq!((baseline(spec.clone()).as_str(), held("restricted", "v1.19", &spec, Value::Null).contains(said)), (said, true));
    // Before 1.19, annotations.
    let old = json!({"seccomp.security.alpha.kubernetes.io/pod": "unconfined", "container.seccomp.security.alpha.kubernetes.io/a": "x", "container.seccomp.security.alpha.kubernetes.io/b": "docker/default", "container.seccomp.security.alpha.kubernetes.io/none": "x"});
    assert_eq!(held("baseline", "v1.18", &spec, old.clone()), "seccompProfile (forbidden annotations container.seccomp.security.alpha.kubernetes.io/a=\"x\", seccomp.security.alpha.kubernetes.io/pod=\"unconfined\")");
    assert_eq!(held("baseline", "v1.19", &json!({"containers": [{"name": "a"}]}), old), "");
}

#[test]
fn baseline_sysctls() {
    let spec = json!({"securityContext": {"sysctls": SYSCTLS.iter().map(|n| json!({"name": n, "value": "1"})).collect::<Vec<_>>()}, "containers": []});
    for (v, left) in [("v1.0", 5), ("v1.26", 5), ("v1.27", 6), ("v1.29", 10), ("v1.31", 10), ("v1.32", 12), ("v1.36", 12)] {
        assert_eq!(held("baseline", v, &spec, Value::Null), format!("forbidden sysctls ({})", SYSCTLS[left..].join(", ")), "{v}");
    }
    assert_eq!(held("baseline", "v1.37", &spec, Value::Null) + &baseline(spec), "");
    assert_eq!(baseline(json!({"securityContext": {"sysctls": [{"name": "kernel.msgmax"}, {"name": "net.core.somaxconn"}]}, "containers": []})), "forbidden sysctls (kernel.msgmax, net.core.somaxconn)");
}

#[test]
fn restricted_volumes() {
    let fine = ["configMap", "csi", "downwardAPI", "emptyDir", "ephemeral", "image", "persistentVolumeClaim", "projected", "secret"];
    assert_eq!(restricted(json!({"volumes": fine.iter().map(|k| json!({"name": k, *k: {}})).collect::<Vec<_>>()})), "");
    assert_eq!(restricted(json!({"volumes": [{"name": "a", "hostPath": {}}, {"name": "b", "nfs": {}}, {"name": "c", "hostPath": {}}]})),
        "restricted volume types (volumes \"a\", \"b\", \"c\" use restricted volume types \"hostPath\", \"nfs\")");
    for k in VOLUMES {
        assert_eq!(restricted(json!({"volumes": [{"name": "x", *k: {}}]})), format!("restricted volume types (volume \"x\" uses restricted volume type \"{k}\")"));
        // Another kind besides does not hide it.
        assert_ne!(restricted(json!({"volumes": [{"name": "x", "emptyDir": {}, *k: {}}]})), "", "{k}");
    }
}

#[test]
fn restricted_escalation_and_capabilities() {
    let of = |sc: Value| restricted(json!({"containers": [{"name": "a", "securityContext": sc}]}));
    let unset = "allowPrivilegeEscalation != false (container \"a\" must set securityContext.allowPrivilegeEscalation=false)";
    assert_eq!(of(json!({"capabilities": {"drop": ["ALL"]}})), unset);
    assert_eq!(of(json!({"allowPrivilegeEscalation": true, "capabilities": {"drop": ["ALL"], "add": ["NET_BIND_SERVICE"]}})), unset);
    assert_eq!(of(json!({"allowPrivilegeEscalation": false, "capabilities": {"drop": ["CHOWN"], "add": ["CHOWN", "NET_BIND_SERVICE"]}})),
        "unrestricted capabilities (container \"a\" must set securityContext.capabilities.drop=[\"ALL\"]; container \"a\" must not include \"CHOWN\" in securityContext.capabilities.add)");
    assert_eq!(of(json!({"allowPrivilegeEscalation": false})), "unrestricted capabilities (container \"a\" must set securityContext.capabilities.drop=[\"ALL\"])");
    // Older versions asked less.
    let bare = good(json!({"containers": [{"name": "a", "securityContext": {"capabilities": {"add": ["CHOWN"]}}}]}));
    assert_eq!((held("restricted", "v1.7", &bare, Value::Null).as_str(), held("restricted", "v1.21", &bare, Value::Null).as_str()), ("", unset));
    // A Windows pod has neither to set, since 1.25.
    let windows = json!({"os": {"name": "windows"}, "securityContext": {"runAsNonRoot": true}, "containers": [{"name": "a"}]});
    assert_eq!(held("restricted", "v1.25", &windows, Value::Null), "");
    assert!(held("restricted", "v1.24", &windows, Value::Null).starts_with("allowPrivilegeEscalation != false (container \"a\""));
}

#[test]
fn restricted_users() {
    let own = |sc: Value| {
        let mut all = json!({"allowPrivilegeEscalation": false, "capabilities": {"drop": ["ALL"]}});
        crate::obj::merge(&mut all, &sc, false);
        json!([{"name": "a", "securityContext": all}])
    };
    assert_eq!(restricted(json!({"securityContext": {"runAsNonRoot": null}})), "runAsNonRoot != true (pod or container \"a\" must set securityContext.runAsNonRoot=true)");
    assert_eq!(restricted(json!({"securityContext": {"runAsNonRoot": null}, "containers": own(json!({"runAsNonRoot": true}))})), "");
    assert_eq!(restricted(json!({"securityContext": {"runAsNonRoot": false}, "containers": own(json!({"runAsNonRoot": false}))})), "runAsNonRoot != true (pod and container \"a\" must not set securityContext.runAsNonRoot=false)");
    assert_eq!(restricted(json!({"securityContext": {"runAsUser": 0}, "containers": own(json!({"runAsUser": 0}))})), "runAsUser=0 (pod and container \"a\" must not set runAsUser=0)");
    assert_eq!(restricted(json!({"securityContext": {"runAsUser": 1000}})), "");
    // Root in a user namespace is not the node's: allowed since 1.35. The user was not looked at before 1.23.
    let inside = json!({"hostUsers": false, "securityContext": {"runAsUser": 0, "runAsNonRoot": false}});
    assert_eq!(restricted(inside.clone()), "");
    assert_eq!(held("restricted", "v1.34", &good(inside.clone()), Value::Null), "runAsNonRoot != true (pod must not set securityContext.runAsNonRoot=false), runAsUser=0 (pod must not set runAsUser=0)");
    assert_eq!(held("restricted", "v1.22", &good(inside), Value::Null), "runAsNonRoot != true (pod must not set securityContext.runAsNonRoot=false)");
}

#[test]
fn restricted_seccomp() {
    let none = json!({"securityContext": {"seccompProfile": null}});
    let said = "seccompProfile (pod or container \"a\" must set securityContext.seccompProfile.type to \"RuntimeDefault\" or \"Localhost\")";
    assert_eq!(restricted(none.clone()), said);
    assert_eq!((held("restricted", "v1.19", &good(none.clone()), Value::Null).as_str(), held("restricted", "v1.18", &good(none), Value::Null).as_str()), (said, ""));
    assert_eq!(restricted(json!({"securityContext": {"seccompProfile": {"type": "Unconfined"}}})), "seccompProfile (pod must not set securityContext.seccompProfile.type to \"Unconfined\")");
}

#[test]
fn labels_are_read_as_upstream_reads_them() {
    let of = |l: &[(&str, &str)]| {
        let (p, errs) = policy(&Value::Object(l.iter().map(|(k, v)| (format!("{PREFIX}{k}"), json!(v))).collect()));
        (format!("{} {} {}", p.enforce, p.audit, p.warn), errs.join(", "))
    };
    let good = |s: &str| (s.to_string(), String::new());
    assert_eq!(of(&[]), good("privileged:latest privileged:latest privileged:latest"));
    // What is enforced is warned about too, unless another level is asked of the warnings.
    assert_eq!(of(&[("enforce", "baseline"), ("enforce-version", "v1.30")]), good("baseline:v1.30 privileged:latest baseline:v1.30"));
    assert_eq!(of(&[("enforce", "restricted"), ("warn", "privileged")]), good("restricted:latest privileged:latest privileged:latest"));
    assert_eq!(of(&[("enforce", "baseline"), ("audit", "restricted"), ("warn-version", "v1.9")]), good("baseline:latest restricted:latest baseline:v1.9"));
    // Unreadable: the strictest, but for the two that refuse nothing.
    let wrong = |mode: &str, v: &str| format!("metadata.labels[pod-security.kubernetes.io/{mode}]: Invalid value: \"{v}\": must be one of privileged, baseline, restricted");
    assert_eq!(of(&[("enforce", "strict")]), ("restricted:latest privileged:latest privileged:latest".into(), wrong("enforce", "strict")));
    assert_eq!(of(&[("audit", "x"), ("warn", "y")]), ("privileged:latest privileged:latest privileged:latest".into(), format!("{}, {}", wrong("audit", "x"), wrong("warn", "y"))));
    for v in ["1.30", "v1.030", "v2.0", "v1.", "v1.x", ""] {
        assert_eq!(of(&[("enforce", "baseline"), ("enforce-version", v)]), ("baseline:latest privileged:latest baseline:latest".into(),
            format!("metadata.labels[pod-security.kubernetes.io/enforce-version]: Invalid value: \"{v}\": must be \"latest\" or \"v1.x\"")));
    }
}

#[test]
fn an_update_is_looked_at_for_its_images_and_its_ephemeral_containers() {
    let pod = |image: &str, debug: &[&str]| json!({"metadata": {"labels": {"image": image}}, "spec": {"containers": [{"name": "a", "image": image}], "tolerations": [{"key": image}],
        "ephemeralContainers": debug.iter().map(|n| json!({"name": n, "image": "i"})).collect::<Vec<_>>()}});
    let mut same = pod("a", &["d"]);
    same["metadata"]["labels"] = json!({"x": "y"});
    same["spec"]["tolerations"] = json!([]);
    same["spec"]["containers"][0]["resources"] = json!({"limits": {"cpu": "1"}});
    assert!(!significant(&same, &pod("a", &["d"])));
    assert!(significant(&pod("b", &[]), &pod("a", &[])));
    assert!(significant(&pod("a", &["d"]), &pod("a", &[])));
    assert!(!significant(&pod("a", &[]), &pod("a", &["d"])));
}
