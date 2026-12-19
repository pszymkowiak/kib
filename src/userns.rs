//! User namespaces for pods (`spec.hostUsers: false`), as kubelet gives them (KEP-127): each
//! such pod gets 65536 host IDs of its own, its uid and gid 0..65535 mapped onto them, from a
//! pool above the node's own IDs. The pod's user namespace is made once, with a network
//! namespace it owns (its root may then configure its network, bind low ports, mount sysfs),
//! and kept by a bind mount in the pod's directory, which every container joins: one mapping
//! for all of the pod, across restarts of kib. Files reach the containers through idmapped
//! mounts, so what is on disk keeps the IDs the pod sees.
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::fd::AsRawFd;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::OnceLock;

/// The IDs one pod gets: kubelet's unit.
pub const LEN: u64 = 65536;

/// Host IDs pods may be given: `ranges` runs of LEN from `first`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Pool {
    pub first: u64,
    pub ranges: u64,
}

static POOL: OnceLock<Result<Pool, String>> = OnceLock::new();

/// The pool from `--userns-range FIRST:COUNT`, else the node's /etc/subuid and /etc/subgid
/// entries for the user "kubelet" (kubelet's own), else kubelet's default: every ID from
/// 65536 up to 2^32. Set once, before the first pod.
pub fn configure(flag: Option<&str>) {
    let read = |f: &str| fs::read_to_string(f).unwrap_or_default();
    let got = pool(flag, &read("/etc/subuid"), &read("/etc/subgid"));
    match &got {
        Ok(p) => crate::debug!("user namespaces: host IDs {}..{} for pods ({} ranges)", p.first, p.first + p.ranges * LEN - 1, p.ranges),
        Err(e) => crate::warn!("user namespaces: {e}; pods with hostUsers: false will not start"),
    }
    let _ = POOL.set(got);
}

pub fn get() -> Result<Pool, String> {
    POOL.get_or_init(|| pool(None, &fs::read_to_string("/etc/subuid").unwrap_or_default(), &fs::read_to_string("/etc/subgid").unwrap_or_default())).clone()
}

pub fn pool(flag: Option<&str>, subuid: &str, subgid: &str) -> Result<Pool, String> {
    let (first, count, from) = match flag {
        Some(f) => {
            let (a, b) = f.split_once(':').ok_or(format!("--userns-range {f}: FIRST:COUNT expected"))?;
            let n = |x: &str| x.trim().parse::<u64>().map_err(|_| format!("--userns-range {f}: FIRST:COUNT expected"));
            (n(a)?, n(b)?, "--userns-range")
        }
        None => match (subid(subuid, "kubelet"), subid(subgid, "kubelet")) {
            (Some(u), Some(g)) if u == g => (u.0, u.1, "/etc/subuid"),
            (Some(_), Some(_)) => return Err("the user kubelet has different ranges in /etc/subuid and /etc/subgid".into()),
            (None, None) => (LEN, (1u64 << 32) - LEN, "the default"),
            _ => return Err("the user kubelet is in only one of /etc/subuid and /etc/subgid".into()),
        },
    };
    // As kubelet checks it: whole units, none of them the node's own first 65536 IDs.
    if first % LEN != 0 || count % LEN != 0 || count == 0 {
        return Err(format!("{from}: {first}:{count}: the first ID and the count must be multiples of 65536"));
    }
    if first < LEN || first + count > 1u64 << 32 {
        return Err(format!("{from}: {first}:{count}: the range must lie between 65536 and 2^32"));
    }
    Ok(Pool { first, ranges: count / LEN })
}

/// A user's first subordinate ID and count in /etc/subuid or /etc/subgid (its first line).
fn subid(text: &str, user: &str) -> Option<(u64, u64)> {
    text.lines().find_map(|l| {
        let f: Vec<&str> = l.trim().split(':').collect();
        (f.len() == 3 && f[0] == user).then(|| Some((f[1].parse().ok()?, f[2].parse().ok()?))).flatten()
    })
}

/// The first range of the pool that no pod in `used` (their first host IDs) has.
pub fn free(pool: Pool, used: &[u64]) -> Option<u64> {
    (0..pool.ranges).map(|i| pool.first + i * LEN).find(|b| !used.contains(b))
}

/// Why this node cannot give a pod a user namespace, if it cannot.
pub fn node_problem() -> Option<String> {
    match fs::read_to_string("/proc/sys/user/max_user_namespaces") {
        Err(_) => Some("the kernel has no user namespaces".into()),
        Ok(n) if n.trim() == "0" => Some("user namespaces are disabled on the node (/proc/sys/user/max_user_namespaces is 0)".into()),
        Ok(_) => None,
    }
}

/// `kib userns-hold`: run by `make`, it enters a new user namespace and a network namespace
/// that it owns, says so, and stays while `make` maps it and binds its namespaces.
pub fn hold() -> ! {
    unsafe {
        if libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWNET) != 0 {
            std::process::exit(1);
        }
    }
    let _ = std::io::stdout().write_all(b"ok\n");
    let _ = std::io::stdout().flush();
    let _ = std::io::stdin().read(&mut [0u8; 1]);
    std::process::exit(0)
}

/// The pod's user namespace, its IDs 0..65535 the host's `base`.., kept by a bind mount at
/// `keep`; and the network namespace it owns, named `netns` (as `ip netns add` would).
pub fn make(keep: &Path, base: u64, netns: &str) -> Result<(), String> {
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    let mut child = Command::new(exe).arg("userns-hold").stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null()).spawn()
        .map_err(|e| format!("user namespace: {e}"))?;
    let pid = child.id();
    let made = (|| -> Result<(), String> {
        let mut line = String::new();
        let _ = child.stdout.take().map(|o| BufReader::new(o).read_line(&mut line));
        if line.trim() != "ok" {
            return Err(node_problem().unwrap_or_else(|| "the kernel refused a new user namespace".into()));
        }
        // Written by us, root of the node: no need to deny setgroups in the namespace.
        let map = format!("0 {base} {LEN}\n");
        fs::write(format!("/proc/{pid}/uid_map"), &map).map_err(|e| format!("uid_map: {e}"))?;
        fs::write(format!("/proc/{pid}/gid_map"), &map).map_err(|e| format!("gid_map: {e}"))?;
        fs::write(keep, "").map_err(|e| format!("{}: {e}", keep.display()))?;
        bind(&format!("/proc/{pid}/ns/user"), keep)?;
        let out = Command::new("ip").args(["netns", "attach", netns, &pid.to_string()]).stdout(Stdio::null()).output().map_err(|e| format!("cannot run ip: {e}"))?;
        if !out.status.success() {
            return Err(format!("ip netns attach: {}", String::from_utf8_lossy(&out.stderr).trim()));
        }
        Ok(())
    })();
    drop(child.stdin.take());
    let _ = child.wait();
    if made.is_err() {
        release(keep);
    }
    made
}

/// Whether `keep` holds a user namespace (the bind mount `make` made is there).
pub fn kept(keep: &Path) -> bool {
    let mut st: libc::statfs = unsafe { std::mem::zeroed() };
    let p = cstr(keep);
    unsafe { libc::statfs(p.as_ptr(), &mut st) == 0 && st.f_type as i64 == 0x6e73_6673 }
}

/// The bind mount that kept the pod's user namespace undone: the namespace goes with its last
/// process and its network namespace.
pub fn release(keep: &Path) {
    let p = cstr(keep);
    unsafe { libc::umount2(p.as_ptr(), libc::MNT_DETACH) };
    let _ = fs::remove_file(keep);
}

/// Whether a bind mount from `p` can be idmapped: filesystems whose idmapped mounts the
/// kernel (6.12) and crun take; not NFS, not an overlay, not proc.
pub fn idmappable(p: &Path) -> bool {
    let mut st: libc::statfs = unsafe { std::mem::zeroed() };
    let c = cstr(p);
    if unsafe { libc::statfs(c.as_ptr(), &mut st) } != 0 {
        return false;
    }
    // ext2/3/4, XFS, Btrfs, tmpfs, F2FS.
    matches!(st.f_type as i64, 0xEF53 | 0x5846_5342 | 0x9123_683E | 0x0102_1994 | 0xF2F5_2010)
}

// The new mount API (Linux 5.12): the same numbers on x86_64 and arm64; not every libc target has them.
const SYS_OPEN_TREE: libc::c_long = 428;
const SYS_MOVE_MOUNT: libc::c_long = 429;
const SYS_MOUNT_SETATTR: libc::c_long = 442;
const OPEN_TREE_CLONE: libc::c_uint = 1;
const MOVE_MOUNT_F_EMPTY_PATH: libc::c_uint = 4;
const MOUNT_ATTR_IDMAP: u64 = 0x0010_0000;

#[repr(C)]
struct MountAttr {
    attr_set: u64,
    attr_clr: u64,
    propagation: u64,
    userns_fd: u64,
}

/// `src` mounted at `target` through the mapping of the user namespace kept at `ns`: a file
/// of `src` owned by 0 shows there as owned by the pod's first host ID, which its root is.
pub fn idmapped(src: &Path, target: &Path, ns: &Path) -> Result<(), String> {
    let nsf = fs::File::open(ns).map_err(|e| format!("{}: {e}", ns.display()))?;
    let (s, t, empty) = (cstr(src), cstr(target), c"");
    let err = |what: &str| format!("idmapped mount of {}: {what}: {}", src.display(), std::io::Error::last_os_error());
    let fd = unsafe { libc::syscall(SYS_OPEN_TREE, libc::AT_FDCWD, s.as_ptr(), OPEN_TREE_CLONE | libc::O_CLOEXEC as libc::c_uint) } as libc::c_int;
    if fd < 0 {
        return Err(err("open_tree"));
    }
    let tree = unsafe { <fs::File as std::os::fd::FromRawFd>::from_raw_fd(fd) };
    let attr = MountAttr { attr_set: MOUNT_ATTR_IDMAP, attr_clr: 0, propagation: 0, userns_fd: nsf.as_raw_fd() as u64 };
    if unsafe { libc::syscall(SYS_MOUNT_SETATTR, tree.as_raw_fd(), empty.as_ptr(), libc::AT_EMPTY_PATH, &attr as *const MountAttr, std::mem::size_of::<MountAttr>()) } != 0 {
        return Err(err("mount_setattr"));
    }
    if unsafe { libc::syscall(SYS_MOVE_MOUNT, tree.as_raw_fd(), empty.as_ptr(), libc::AT_FDCWD, t.as_ptr(), MOVE_MOUNT_F_EMPTY_PATH) } != 0 {
        return Err(err("move_mount"));
    }
    Ok(())
}

fn bind(src: &str, target: &Path) -> Result<(), String> {
    let (s, t) = (std::ffi::CString::new(src).unwrap_or_default(), cstr(target));
    if unsafe { libc::mount(s.as_ptr(), t.as_ptr(), std::ptr::null(), libc::MS_BIND, std::ptr::null()) } != 0 {
        return Err(format!("bind {src} on {}: {}", target.display(), std::io::Error::last_os_error()));
    }
    Ok(())
}

fn cstr(p: &Path) -> std::ffi::CString {
    std::ffi::CString::new(p.to_string_lossy().as_bytes()).unwrap_or_default()
}

/// The mapping of a pod whose IDs start at `base`, as OCI writes it.
pub fn mapping(base: u64) -> serde_json::Value {
    serde_json::json!([{"containerID": 0, "hostID": base, "size": LEN}])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_pool() {
        assert_eq!(pool(None, "", ""), Ok(Pool { first: 65536, ranges: 65535 }));
        let sub = "alice:100000:65536\nkubelet:65536:7208960\n";
        assert_eq!(pool(None, sub, sub), Ok(Pool { first: 65536, ranges: 110 }));
        assert!(pool(None, sub, "kubelet:131072:65536\n").is_err());
        assert!(pool(None, sub, "").is_err());
        assert_eq!(pool(Some("1048576:655360"), "", ""), Ok(Pool { first: 1048576, ranges: 10 }));
        assert!(pool(Some("100000:65536"), "", "").is_err());
        assert!(pool(Some("0:65536"), "", "").is_err());
        assert!(pool(Some("65536:0"), "", "").is_err());
        assert!(pool(Some("4294901760:131072"), "", "").is_err());
        assert!(pool(Some("65536"), "", "").is_err());
    }

    #[test]
    fn ranges_are_never_shared() {
        let p = Pool { first: 65536, ranges: 3 };
        assert_eq!(free(p, &[]), Some(65536));
        assert_eq!(free(p, &[65536, 196608]), Some(131072));
        assert_eq!(free(p, &[65536, 131072, 196608]), None);
    }
}
