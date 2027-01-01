//! The node's mounts as the runtime needs them: without the other pods'.
//!
//! For each container the runtime copies every mount of where it runs, reads the list of the
//! copies and undoes them, and the kernel does it for one container of the machine at a time. Each
//! pod adds four mounts: the more pods, the longer each start, and all of those that wait for it.
//! kib runs it in a view of its own: the system's mounts and the pod's, a dozen in all. What the
//! container sees is the same. It is for pods that are whole in their own directory; where there is
//! any doubt (a volume from elsewhere on the node, a mount that is to show on the node, hooks) the
//! runtime is run among the node's mounts, as it always was.

use std::ffi::CString;
use std::fs;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::OnceLock;

use serde_json::Value;

use super::cstr;
use crate::obj::s;

// Linux 5.2; the same numbers on x86_64 and arm64.
const SYS_OPEN_TREE: libc::c_long = 428;
const SYS_MOVE_MOUNT: libc::c_long = 429;
const OPEN_TREE_CLONE: libc::c_uint = 1;
const AT_RECURSIVE: libc::c_uint = 0x8000;
const MOVE_MOUNT_F_EMPTY_PATH: libc::c_uint = 4;

/// A mount namespace with the system's mounts only, which each start takes a copy of.
static VIEW: OnceLock<fs::File> = OnceLock::new();
/// A container that could not start in the view started without it: not used any more.
static OFF: AtomicBool = AtomicBool::new(false);

/// Makes the view, in the background: until it is there, or if it cannot be, starts go without.
pub(super) fn prepare(state: &Path, runtime: &str) {
    let (state, runtime) = (state.to_path_buf(), runtime.to_string());
    std::thread::spawn(move || match make(&state, &runtime) {
        Ok((ns, kept)) => {
            debug!("node: containers start in a view of {kept} mounts");
            let _ = VIEW.set(ns);
        }
        Err(e) => debug!("node: containers start among all the node's mounts: {e}"),
    });
}

/// In the calling thread, which is not to be used for anything else.
fn make(state: &Path, runtime: &str) -> Result<(fs::File, usize), String> {
    let err = |what: &str| format!("{what}: {}", io::Error::last_os_error());
    // Under v1 the runtime mounts each hierarchy it finds, and one may come later.
    if !Path::new("/sys/fs/cgroup/cgroup.controllers").exists() {
        return Err("the node is not of cgroup v2".into());
    }
    let same = || fs::metadata(state).map(|m| (m.dev(), m.ino())).map_err(|e| format!("{}: {e}", state.display()));
    let (needed, before) = (needed(state, runtime), same()?);
    if unsafe { libc::unshare(libc::CLONE_NEWNS) } != 0 {
        return Err(err("unshare"));
    }
    if unsafe { libc::mount(std::ptr::null(), c"/".as_ptr(), std::ptr::null(), libc::MS_REC | libc::MS_PRIVATE, std::ptr::null()) } != 0 {
        return Err(err("private mounts"));
    }
    let list = || fs::read_to_string("/proc/thread-self/mountinfo").map_err(|e| format!("mountinfo: {e}"));
    for m in list()?.lines().rev().filter_map(mount_point) {
        if !kept(Path::new(&m), &needed) {
            unsafe { libc::umount2(cstr(Path::new(&m)).as_ptr(), libc::MNT_DETACH | libc::UMOUNT_NOFOLLOW) };
        }
    }
    // Entered as each start enters it: kib's directory must be the same one, which it is not from a
    // root of kib's own (chroot), and the runtime must find all it needs.
    let ns = fs::File::open("/proc/thread-self/ns/mnt").map_err(|e| format!("its namespace: {e}"))?;
    if unsafe { libc::setns(ns.as_raw_fd(), libc::CLONE_NEWNS) } != 0 {
        return Err(err("setns"));
    }
    if same()? != before {
        return Err(format!("{} is not the same there", state.display()));
    }
    let ran = Command::new(runtime).arg("--version").output().map_err(|e| format!("{runtime}: {e}"))?;
    if !ran.status.success() {
        return Err(format!("{runtime} does not run in it: {}", String::from_utf8_lossy(&ran.stderr).trim()));
    }
    Ok((ns, list()?.lines().count()))
}

/// Where a line of mountinfo says it is mounted.
fn mount_point(line: &str) -> Option<String> {
    Some(line.split(' ').nth(4)?.replace("\\040", " ").replace("\\011", "\t").replace("\\012", "\n").replace("\\134", "\\"))
}

/// What must be found at its place: kib's directory, the runtime, its records and its libraries.
fn needed(state: &Path, runtime: &str) -> Vec<PathBuf> {
    let found = match runtime.contains('/') {
        true => Some(PathBuf::from(runtime)),
        false => std::env::var_os("PATH").and_then(|p| std::env::split_paths(&p).map(|d| d.join(runtime)).find(|f| f.is_file())),
    };
    let mut out: Vec<PathBuf> = [state.to_path_buf(), state.join("pods"), state.join("bin"), PathBuf::from("/run/crun")].into();
    out.extend(super::record_of(runtime, ""));
    out.extend(found);
    out.extend(["/run/netns", "/etc", "/lib", "/lib64", "/bin", "/sbin", "/usr/bin", "/usr/lib", "/usr/lib64", "/usr/local/bin", "/usr/local/lib", "/nix/store", "/gnu/store"].map(PathBuf::from));
    let real: Vec<PathBuf> = out.iter().filter_map(|p| p.canonicalize().ok()).collect();
    out.extend(real);
    out
}

/// Whether a mount stays in the view. Not one that the node may want to unmount (a disk, a share):
/// the view would hold on to it.
fn kept(at: &Path, needed: &[PathBuf]) -> bool {
    // The kernel's own, which the runtime looks at whole: cgroups, SELinux, AppArmor.
    ["/proc", "/sys", "/dev"].iter().any(|d| at.starts_with(d)) || needed.iter().any(|n| n.starts_with(at))
}

/// What a container needs beside the view: the pod's mounts, and its network's.
pub(super) struct Mounts(Vec<(fs::File, CString)>);

/// The mounts of the container `config` of the pod in `dir`; none when it is to be started among
/// all the node's. `own`: kib's files mounted in every container.
pub(super) fn mounts(dir: &Path, own: &Path, config: &Value) -> Option<Mounts> {
    if OFF.load(SeqCst) || VIEW.get().is_none() {
        return None;
    }
    let paths = whole(dir, own, config)?;
    let mut out = Vec::new();
    for (p, tree) in std::iter::once((dir.to_path_buf(), AT_RECURSIVE)).chain(paths.into_iter().map(|p| (p, 0))) {
        let at = cstr(&p);
        let fd = unsafe { libc::syscall(SYS_OPEN_TREE, libc::AT_FDCWD, at.as_ptr(), OPEN_TREE_CLONE | tree | libc::O_CLOEXEC as libc::c_uint) } as libc::c_int;
        if fd < 0 {
            return None;
        }
        out.push((unsafe { fs::File::from_raw_fd(fd) }, at));
    }
    Some(Mounts(out))
}

/// The namespaces' files of a container that has all the rest in its pod's directory (`dir`) or
/// among kib's own files (`own`); none when something of it is elsewhere, or not for sure there.
fn whole(dir: &Path, own: &Path, config: &Value) -> Option<Vec<PathBuf>> {
    if !config["hooks"].is_null() {
        return None;
    }
    let real = dir.canonicalize().ok()?;
    for m in config["mounts"].as_array()? {
        let options: Vec<&str> = m["options"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
        if options.iter().any(|o| o.ends_with("shared") || o.ends_with("slave")) {
            return None;
        }
        if m["type"] == "bind" || options.iter().any(|o| *o == "bind" || *o == "rbind") {
            let from = Path::new(s(&m["source"]));
            // Its links followed: a volume's may lead to a disk of the node.
            if from.parent() != Some(own) && !from.canonicalize().ok()?.starts_with(&real) {
                return None;
            }
        }
    }
    let mut files = Vec::new();
    for n in config["linux"]["namespaces"].as_array()? {
        let Some(p) = n["path"].as_str().map(Path::new) else { continue };
        if p.starts_with("/run/netns") {
            files.push(p.to_path_buf());
        } else if !p.starts_with(dir) && !p.starts_with("/proc") {
            return None;
        }
    }
    Some(files)
}

/// Runs the runtime in the view, with the container's mounts put back where they are on the node.
/// None: not run at all.
pub(super) fn run(mounts: Mounts, runtime: &mut Command) -> Option<io::Result<std::process::ExitStatus>> {
    let view = VIEW.get()?;
    // A thread's mounts are its own, once it has its own current directory; it ends with this.
    std::thread::scope(|scope| {
        std::thread::Builder::new().stack_size(128 << 10).spawn_scoped(scope, move || {
            let entered = unsafe {
                libc::unshare(libc::CLONE_FS) == 0 && libc::setns(view.as_raw_fd(), libc::CLONE_NEWNS) == 0 && libc::unshare(libc::CLONE_NEWNS) == 0
            };
            let put = |(tree, at): &(fs::File, CString)| unsafe {
                libc::syscall(SYS_MOVE_MOUNT, tree.as_raw_fd(), c"".as_ptr(), libc::AT_FDCWD, at.as_ptr(), MOVE_MOUNT_F_EMPTY_PATH) == 0
            };
            if !entered || !mounts.0.iter().all(put) {
                debug!("node: the view of mounts cannot be used: {}", io::Error::last_os_error());
                return None;
            }
            drop(mounts);
            Some(runtime.status())
        }).ok()?.join().ok()?
    })
}

/// A container started only without the view.
pub(super) fn give_up() {
    if !OFF.swap(true, SeqCst) {
        warn!("node: a container did not start among its own mounts only, and did among all the node's: they all start so from now on");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_view_keeps_the_system_and_not_what_may_be_unmounted() {
        let needed: Vec<PathBuf> = ["/data/kib", "/data/kib/pods", "/run/crun", "/usr/lib", "/nix/store"].map(PathBuf::from).into();
        for at in ["/", "/data", "/data/kib", "/data/kib/pods", "/run", "/proc", "/proc/sys/fs/binfmt_misc", "/sys/fs/cgroup", "/sys/fs/selinux", "/dev/pts", "/usr", "/nix/store", "/nix"] {
            assert!(kept(Path::new(at), &needed), "{at}");
        }
        for at in ["/usr/share/films", "/data/kib/pods/u/c/web/rootfs", "/data/kib/claims", "/run/netns/kib7", "/mnt/disk", "/home", "/data/other", "/system", "/var/lib/docker/overlay2/x/merged"] {
            assert!(!kept(Path::new(at), &needed), "{at}");
        }
        assert_eq!(mount_point("30 1 8:1 / /mnt/a\\040b\\134c rw - ext4 /dev/sda1 rw").unwrap(), "/mnt/a b\\c");
    }

    #[test]
    fn a_container_is_started_in_the_view_when_all_of_it_is_its_pod_s() {
        let d = std::env::temp_dir().join(format!("kib-view-{}", crate::util::hex(&crate::util::random(4))));
        let (pod, own) = (d.join("pods/u"), d.join("bin"));
        for x in ["vol/tmp", "kib", "c/web"] {
            fs::create_dir_all(pod.join(x)).unwrap();
        }
        fs::create_dir_all(d.join("claims/data")).unwrap();
        fs::create_dir_all(&own).unwrap();
        std::os::unix::fs::symlink(d.join("claims/data"), pod.join("vol/data")).unwrap();
        let bind = |from: &Path, more: &str| json!({"destination": "/x", "type": "bind", "source": from, "options": ["rbind", more]});
        let config = |mounts: Value| json!({"mounts": mounts, "linux": {"namespaces": [{"type": "ipc", "path": pod.join("kib/ipc")},
            {"type": "mount"}, {"type": "network", "path": "/run/netns/kib7"}, {"type": "pid", "path": "/proc/12/ns/pid"}]}});
        let plain = config(json!([{"destination": "/proc", "type": "proc", "source": "proc"}, bind(&own.join("hold-1"), "ro"), bind(&pod.join("vol/tmp"), "rw")]));
        assert_eq!(whole(&pod, &own, &plain), Some(vec![PathBuf::from("/run/netns/kib7")]));
        for (why, other) in [
            ("a claim, through its link", config(json!([bind(&pod.join("vol/data"), "rw")]))),
            ("a path of the node", config(json!([bind(Path::new("/etc/hosts"), "ro")]))),
            ("out of the pod's directory", config(json!([bind(&pod.join("../../claims/data"), "rw")]))),
            ("what is mounted in it shows on the node", config(json!([bind(&pod.join("vol/tmp"), "rshared")]))),
            ("what is mounted on the node shows in it", config(json!([bind(&pod.join("vol/tmp"), "rslave")]))),
            ("not there", config(json!([bind(&pod.join("vol/none"), "rw")]))),
            ("a network from elsewhere", json!({"mounts": [], "linux": {"namespaces": [{"type": "network", "path": "/var/run/other"}]}})),
            ("hooks", { let mut c = plain.clone(); c["hooks"] = json!({"createRuntime": []}); c }),
        ] {
            assert_eq!(whole(&pod, &own, &other), None, "{why}");
        }
        fs::remove_dir_all(&d).unwrap();
    }
}
