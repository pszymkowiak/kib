//! Containers' seccomp profiles, as kubelet asks them of containerd: a pod's or a container's
//! `securityContext.seccompProfile` (the container's wins), RuntimeDefault being containerd's
//! default profile, Localhost a file under kubelet's seccomp root, Unconfined none.
//!
//! Profiles are written in Docker's format (the one Localhost profiles come in, and the
//! Security Profiles Operator writes): rules may hold only for some capabilities or
//! architectures (`includes`, `excludes`), and `archMap` names the architectures of each
//! machine. They are turned into the OCI `linux.seccomp` of one container, for its
//! capabilities, as containerd's LoadProfile and DefaultProfile do.

use serde_json::{json, Value};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

/// containerd's default profile (contrib/seccomp/seccomp_default.go), in Docker's format:
/// what it allows of everyone, then what only some capabilities or architectures allow.
/// As containerd 1.7 (Debian 13's), io_uring is in it and socket refuses AF_VSOCK; clone3 fails with ENOSYS without CAP_SYS_ADMIN,
/// so that the C libraries fall back to clone, which may make no namespace then.
const DEFAULT: &str = include_str!("seccomp.json");

/// Where Localhost profiles are, as kubelet's (`<root-dir>/seccomp`).
pub fn root() -> std::path::PathBuf {
    crate::kubelet::path("seccomp")
}

/// The node's `--seccomp-default` (kubelet's SeccompDefault): RuntimeDefault for containers
/// that ask for no profile.
static BY_DEFAULT: AtomicBool = AtomicBool::new(false);

pub fn set_default(on: bool) {
    BY_DEFAULT.store(on, SeqCst);
}

/// The profile asked for a container, as kubelet reads it: the container's, else the pod's,
/// else RuntimeDefault with `--seccomp-default`. None: unconfined.
fn asked<'a>(pod: &'a Value, c: &'a Value) -> Option<(&'a str, &'a str)> {
    let of = |sc: &'a Value| sc["seccompProfile"]["type"].as_str().map(|t| (t, sc["seccompProfile"]["localhostProfile"].as_str().unwrap_or("")));
    match of(&c["securityContext"]).or_else(|| of(&pod["spec"]["securityContext"])) {
        Some(p) => Some(p),
        None if BY_DEFAULT.load(SeqCst) => Some(("RuntimeDefault", "")),
        None => None,
    }
}

/// The OCI `linux.seccomp` of container `c` of `pod`, given the capabilities it runs with
/// (`CAP_...`). None: unconfined (as asked, or privileged, as kubelet leaves those). An error:
/// a Localhost profile that is missing or not one; the container does not start.
pub fn profile(pod: &Value, c: &Value, caps: &[String], root: &Path) -> Result<Option<Value>, String> {
    if c["securityContext"]["privileged"] == true {
        return Ok(None);
    }
    let Some((kind, local)) = asked(pod, c) else { return Ok(None) };
    let docker: Value = match kind {
        "RuntimeDefault" => serde_json::from_str(DEFAULT).map_err(|e| format!("the default seccomp profile: {e}"))?,
        "Localhost" => {
            if local.is_empty() || local.starts_with('/') || local.split('/').any(|p| p == "..") {
                return Err(format!("seccomp profile {local:?}: localhostProfile must be a relative path without '..'"));
            }
            let path = root.join(local);
            let bytes = std::fs::read(&path).map_err(|e| format!("cannot load seccomp profile {:?}: {e}", path.display().to_string()))?;
            serde_json::from_slice(&bytes).map_err(|e| format!("decoding seccomp profile {:?} failed: {e}", path.display().to_string()))?
        }
        _ => return Ok(None), // Unconfined
    };
    Ok(Some(oci(&docker, caps, std::env::consts::ARCH, &kernel())))
}

/// The running kernel's version, for the rules that need one (`minKernel`).
fn kernel() -> (u64, u64) {
    let mut u: libc::utsname = unsafe { std::mem::zeroed() };
    if unsafe { libc::uname(&mut u) } != 0 {
        return (0, 0);
    }
    let release = unsafe { std::ffi::CStr::from_ptr(u.release.as_ptr()) }.to_string_lossy().into_owned();
    version(&release)
}

fn version(v: &str) -> (u64, u64) {
    let mut parts = v.split(|c: char| !c.is_ascii_digit()).map(|p| p.parse().unwrap_or(0));
    (parts.next().unwrap_or(0), parts.next().unwrap_or(0))
}

/// A profile in Docker's format as the OCI spec has it, on this machine (`arch`, Rust's name
/// of it), for a container with `caps`. One already in the OCI format stays as it is.
fn oci(p: &Value, caps: &[String], arch: &str, kernel: &(u64, u64)) -> Value {
    // Go's names of the architectures, which `arches` holds, and libseccomp's of this one.
    let (goarch, native) = match arch {
        "x86_64" => ("amd64", "SCMP_ARCH_X86_64"),
        "aarch64" => ("arm64", "SCMP_ARCH_AARCH64"),
        "x86" => ("386", "SCMP_ARCH_X86"),
        "arm" => ("arm", "SCMP_ARCH_ARM"),
        "riscv64" => ("riscv64", "SCMP_ARCH_RISCV64"),
        "s390x" => ("s390x", "SCMP_ARCH_S390X"),
        "powerpc64" => ("ppc64le", "SCMP_ARCH_PPC64LE"),
        other => (other, ""),
    };
    let mut out = json!({"defaultAction": p["defaultAction"]});
    for k in ["defaultErrnoRet", "flags", "listenerPath", "listenerMetadata"] {
        if !p[k].is_null() {
            out[k] = p[k].clone();
        }
    }
    let mut arches: Vec<Value> = p["architectures"].as_array().cloned().unwrap_or_default();
    for m in p["archMap"].as_array().into_iter().flatten().filter(|m| m["architecture"] == native) {
        arches.push(m["architecture"].clone());
        arches.extend(m["subArchitectures"].as_array().into_iter().flatten().cloned());
    }
    if !arches.is_empty() {
        out["architectures"] = json!(arches);
    }
    let strs = |v: &Value| -> Vec<String> { v.as_array().into_iter().flatten().filter_map(|x| x.as_str()).map(String::from).collect() };
    let kernel_ok = |f: &Value| f["minKernel"].as_str().map_or(true, |k| *kernel >= version(k));
    let mut rules = Vec::new();
    for r in p["syscalls"].as_array().into_iter().flatten() {
        let (inc, exc) = (&r["includes"], &r["excludes"]);
        let inc_arches = strs(&inc["arches"]);
        if !inc_arches.is_empty() && !inc_arches.iter().any(|a| a == goarch) {
            continue;
        }
        if !strs(&inc["caps"]).iter().all(|c| caps.contains(c)) || !kernel_ok(inc) {
            continue;
        }
        if strs(&exc["arches"]).iter().any(|a| a == goarch) || strs(&exc["caps"]).iter().any(|c| caps.contains(c)) {
            continue;
        }
        if exc["minKernel"].is_string() && kernel_ok(exc) {
            continue;
        }
        let mut names = strs(&r["names"]);
        if let Some(n) = r["name"].as_str() {
            names.push(n.to_string());
        }
        if names.is_empty() {
            continue;
        }
        let mut rule = json!({"names": names, "action": r["action"]});
        for k in ["errnoRet", "args"] {
            if !r[k].is_null() {
                rule[k] = r[k].clone();
            }
        }
        rules.push(rule);
    }
    out["syscalls"] = json!(rules);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn caps(list: &[&str]) -> Vec<String> {
        list.iter().map(|c| format!("CAP_{c}")).collect()
    }

    fn allowed(p: &Value, name: &str) -> bool {
        p["syscalls"].as_array().unwrap().iter().any(|r| r["action"] == "SCMP_ACT_ALLOW" && r["args"].is_null() && r["names"].as_array().unwrap().iter().any(|n| n == name))
    }

    #[test]
    fn the_default_profile_follows_the_capabilities_and_the_machine() {
        let d: Value = serde_json::from_str(DEFAULT).unwrap();
        let p = oci(&d, &caps(&["CHOWN", "SYS_CHROOT"]), "x86_64", &(6, 12));
        assert_eq!(p["defaultAction"], "SCMP_ACT_ERRNO");
        assert_eq!(p["architectures"], json!(["SCMP_ARCH_X86_64", "SCMP_ARCH_X86", "SCMP_ARCH_X32"]));
        for name in ["read", "statx", "openat2", "rseq", "close_range", "arch_prctl", "chroot", "ptrace", "faccessat2", "io_uring_setup"] {
            assert!(allowed(&p, name), "{name}");
        }
        for name in ["mount", "unshare", "setns", "bpf", "reboot", "arm_fadvise64_64", "kexec_load"] {
            assert!(!allowed(&p, name), "{name}");
        }
        // clone only without namespaces, clone3 not there (ENOSYS: the libraries fall back).
        let clone = p["syscalls"].as_array().unwrap().iter().find(|r| r["names"] == json!(["clone"])).unwrap();
        assert_eq!(clone["args"][0]["op"], "SCMP_CMP_MASKED_EQ");
        let clone3 = p["syscalls"].as_array().unwrap().iter().find(|r| r["names"] == json!(["clone3"])).unwrap();
        assert_eq!((clone3["action"].as_str(), clone3["errnoRet"].as_u64()), (Some("SCMP_ACT_ERRNO"), Some(38)));

        let admin = oci(&d, &caps(&["SYS_ADMIN"]), "aarch64", &(6, 12));
        assert_eq!(admin["architectures"], json!(["SCMP_ARCH_AARCH64", "SCMP_ARCH_ARM"]));
        for name in ["mount", "unshare", "clone", "clone3", "arm_fadvise64_64"] {
            assert!(allowed(&admin, name), "{name}");
        }
        assert!(!allowed(&admin, "arch_prctl") && !allowed(&admin, "chroot"));
        assert!(!admin["syscalls"].as_array().unwrap().iter().any(|r| r["names"] == json!(["clone3"]) && r["action"] == "SCMP_ACT_ERRNO"));
        // An old kernel: no ptrace for a container without CAP_SYS_PTRACE.
        assert!(!allowed(&oci(&d, &[], "x86_64", &(4, 4)), "ptrace"));
    }

    #[test]
    fn the_container_profile_wins_and_privileged_ones_stay_unconfined() {
        let root = std::env::temp_dir().join(format!("kib-seccomp-{}", std::process::id()));
        std::fs::create_dir_all(root.join("profiles")).unwrap();
        std::fs::write(root.join("profiles/nomkdir.json"), r#"{"defaultAction": "SCMP_ACT_ALLOW", "syscalls": [{"name": "mkdir", "action": "SCMP_ACT_ERRNO"}, {"names": ["mkdirat"], "action": "SCMP_ACT_ERRNO", "errnoRet": 1}]}"#).unwrap();
        let pod = json!({"spec": {"securityContext": {"seccompProfile": {"type": "RuntimeDefault"}}}});
        let p = profile(&pod, &json!({}), &[], &root).unwrap().unwrap();
        assert_eq!(p["defaultAction"], "SCMP_ACT_ERRNO");
        assert_eq!(profile(&pod, &json!({"securityContext": {"seccompProfile": {"type": "Unconfined"}}}), &[], &root).unwrap(), None);
        assert_eq!(profile(&pod, &json!({"securityContext": {"privileged": true}}), &[], &root).unwrap(), None);
        let local = json!({"securityContext": {"seccompProfile": {"type": "Localhost", "localhostProfile": "profiles/nomkdir.json"}}});
        let p = profile(&pod, &local, &[], &root).unwrap().unwrap();
        assert_eq!(p, json!({"defaultAction": "SCMP_ACT_ALLOW", "syscalls": [{"names": ["mkdir"], "action": "SCMP_ACT_ERRNO"},
            {"names": ["mkdirat"], "action": "SCMP_ACT_ERRNO", "errnoRet": 1}]}));
        let missing = json!({"securityContext": {"seccompProfile": {"type": "Localhost", "localhostProfile": "profiles/none.json"}}});
        assert!(profile(&pod, &missing, &[], &root).unwrap_err().contains("cannot load seccomp profile"));
        let out = json!({"securityContext": {"seccompProfile": {"type": "Localhost", "localhostProfile": "../etc/x.json"}}});
        assert!(profile(&pod, &out, &[], &root).is_err());
        // Nothing asked: unconfined, unless the node runs with --seccomp-default.
        assert_eq!(profile(&json!({}), &json!({}), &[], &root).unwrap(), None);
        set_default(true);
        let by_default = profile(&json!({}), &json!({}), &[], &root);
        set_default(false);
        assert_eq!(by_default.unwrap().unwrap()["defaultAction"], "SCMP_ACT_ERRNO");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn kernel_versions_compare() {
        assert_eq!(version("6.12.48+deb13-amd64"), (6, 12));
        assert_eq!(version("4.8"), (4, 8));
        assert!((6, 12) >= version("4.8") && (4, 4) < version("4.8"));
    }
}
