//! Container checkpoints (KEP-2008, kubelet's `POST /checkpoint/{ns}/{pod}/{container}`):
//! the runtime's CRIU dump of a running container, left running, put in one archive laid
//! out as CRI-O writes it, so that checkpointctl and CRI-O's restore read it: the CRIU
//! images under `checkpoint/`, `config.dump` and `spec.dump`, the files the container
//! changed in `rootfs-diff.tar` and those it removed in `deleted.files`.
use serde_json::{json, Value};
use std::fs;
use std::io::{self, Read};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Where kubelet keeps the archives.
pub fn dir() -> PathBuf {
    crate::kubelet::path("checkpoints")
}

/// What a checkpoint is made of: the container's runtime and id, its bundle directory
/// (config.json, the overlay's `upper`), and what config.dump says of it.
pub struct Target<'a> {
    pub runtime: &'a str,
    pub id: &'a str,
    pub ns: &'a str,
    pub pod: &'a str,
    pub container: &'a str,
    pub image: &'a str,
    pub image_id: &'a str,
    pub cdir: &'a Path,
    /// The container's init (its PID on the node), and the log it writes.
    pub pid: u32,
    pub log: &'a Path,
}

/// The archive's name as kubelet gives it: `checkpoint-<pod>_<namespace>-<container>-<time>.tar`.
pub fn archive_name(ns: &str, pod: &str, container: &str, time: &str) -> String {
    format!("checkpoint-{pod}_{ns}-{container}-{time}.tar")
}

/// Whether a program is found on the PATH (crun's libcriu runs `criu swrk` from it).
pub fn on_path(prog: &str) -> bool {
    let path = std::env::var_os("PATH").unwrap_or_else(|| "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin".into());
    std::env::split_paths(&path).any(|d| {
        use std::os::unix::fs::PermissionsExt;
        fs::metadata(d.join(prog)).is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
    })
}

/// Checkpoints a running container into `dir`, the container left running: the archive's
/// path, or the HTTP code and why it failed.
pub fn checkpoint(t: &Target, dir: &Path) -> Result<PathBuf, (u16, String)> {
    // One at a time on a node: CRIU freezes the container and copies its memory to disk.
    static ONE: Mutex<()> = Mutex::new(());
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let what = format!("{}/{}/{}", t.ns, t.pod, t.container);
    if !on_path("criu") {
        error!("checkpoint {what}: criu is not installed on this node");
        return Err((500, format!("checkpointing of {what} failed: criu is not installed on this node (the runtime needs it to checkpoint)")));
    }
    let fail = |e: io::Error| (500, format!("checkpointing of {what} failed: {e}"));
    fs::create_dir_all(dir).map_err(fail)?;
    // Staged next to the archives (the same file system: the archive is renamed into place).
    let work = dir.join(format!(".work-{}", crate::util::hex(&crate::util::random(6))));
    let begun = Instant::now();
    let out = (|| {
        let images = work.join("checkpoint");
        fs::create_dir_all(&images).map_err(fail)?;
        // A command that is PID 1 has no init holding the log: its output is pipes to its holder,
        // which the runtime has CRIU leave out of the dump (and give anew at a restore).
        let parked = match crate::pid1::marked(&t.cdir.join("config.json")) {
            true => None,
            false => Some(park(t).map_err(|e| {
                warn!("checkpoint {what}: {e}");
                (500, format!("checkpointing of {what} failed: {e}"))
            })?),
        };
        let checkpointed = crate::util::now();
        // --leave-running: kubelet's checkpoint is a copy, the container goes on;
        // --tcp-established: as CRI-O asks, a pod's open connections are dumped too.
        let run = Command::new(t.runtime).arg("checkpoint").args(["--leave-running", "--tcp-established", "--image-path"]).arg(&images)
            .arg("--work-path").arg(&work).arg(t.id).stdin(Stdio::null()).output();
        // The log back to the container as soon as the dump is through, whatever came of it.
        drop(parked);
        let run = run.map_err(|e| (500, format!("checkpointing of {what} failed: cannot run {}: {e}", t.runtime)))?;
        if !run.status.success() {
            let said = String::from_utf8_lossy(&run.stderr).trim().to_string();
            // The reason is in CRIU's own log, its last error lines.
            let criu = criu_errors(&work.join("dump.log"));
            warn!("checkpoint {what}: {} checkpoint failed: {said}{}", t.runtime, if criu.is_empty() { String::new() } else { format!(" (criu: {criu})") });
            return Err((500, format!("checkpointing of {what} failed: {said}{}", if criu.is_empty() { String::new() } else { format!(": {criu}") })));
        }
        stage(t, &work, &checkpointed).map_err(fail)?;
        let name = archive_name(t.ns, t.pod, t.container, &checkpointed);
        let dest = dir.join(&name);
        let part = dir.join(format!(".{name}.part"));
        pack(&work, &part).map_err(fail)?;
        fs::rename(&part, &dest).map_err(fail)?;
        Ok(dest)
    })();
    let _ = fs::remove_dir_all(&work);
    if let Ok(p) = &out {
        info!("checkpoint {what}: {} ({} MB) in {:.1} s", p.display(), fs::metadata(p).map_or(0, |m| m.len()) >> 20, begun.elapsed().as_secs_f64());
    }
    out
}

/// A container's init holding none of the node's files (crate::init::park), for as long
/// as this lives: dropped, it gets its log back.
struct Parked<'a> {
    listener: UnixListener,
    socket: PathBuf,
    pid: u32,
    log: &'a Path,
}

/// The next connection on `l` from the process `pid` (SO_PEERCRED): the container's other
/// processes see the socket too.
fn accept_from(l: &UnixListener, pid: u32, wait: Duration) -> io::Result<UnixStream> {
    use std::os::fd::AsRawFd;
    l.set_nonblocking(true)?;
    let deadline = Instant::now() + wait;
    loop {
        match l.accept() {
            Ok((s, _)) => {
                let mut cred = libc::ucred { pid: 0, uid: 0, gid: 0 };
                let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
                let got = unsafe { libc::getsockopt(s.as_raw_fd(), libc::SOL_SOCKET, libc::SO_PEERCRED, (&mut cred as *mut libc::ucred).cast(), &mut len) };
                if got == 0 && cred.pid as u32 == pid {
                    s.set_nonblocking(false)?;
                    s.set_read_timeout(Some(wait))?;
                    return Ok(s);
                }
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(e) => return Err(e),
        }
        if Instant::now() > deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Whether the process has a handler for the signal (SigCgt in /proc/<pid>/status). An
/// init without one is older than checkpoints; and the signal's default action would kill
/// one that is not its namespace's PID 1 (hostPID, a shared process namespace).
fn catches(status: &str, sig: libc::c_int) -> bool {
    status.lines().find_map(|l| l.strip_prefix("SigCgt:")).and_then(|m| u64::from_str_radix(m.trim(), 16).ok()).is_some_and(|m| m >> (sig - 1) & 1 == 1)
}

const OLD_INIT: &str = "the container's init does not let go of its log for a checkpoint: it predates checkpoints in kib (restart the container)";
const GONE_INIT: &str = "kib was updated since the container started, and the init it has is no longer on the node: a checkpoint could not be restored (restart the container)";

/// Whether what kib binds into the container (`/.kib/init`, `/.kib/hold`) is gone from the node,
/// from the container's mountinfo: an update removes the earlier kib's. CRIU may dump it all the
/// same, and refuses to restore it.
fn outlived(mountinfo: &str) -> bool {
    mountinfo.lines().any(|l| {
        let mut f = l.split(' ').skip(3);
        matches!((f.next(), f.next()), (Some(from), Some(at)) if from.ends_with("//deleted") && at.starts_with("/.kib/"))
    })
}

fn signal_init(pid: u32) -> io::Result<()> {
    let sig = crate::init::park_signal();
    if !catches(&fs::read_to_string(format!("/proc/{pid}/status"))?, sig) {
        return Err(io::Error::other(OLD_INIT));
    }
    if unsafe { libc::kill(pid as i32, sig) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn park<'a>(t: &'a Target) -> Result<Parked<'a>, String> {
    use std::os::unix::fs::PermissionsExt;
    // Asked before anything is made: an init that cannot park is left alone.
    let status = fs::read_to_string(format!("/proc/{}/status", t.pid)).map_err(|e| format!("the container's init: {e}"))?;
    if !catches(&status, crate::init::park_signal()) {
        return Err(OLD_INIT.into());
    }
    if outlived(&fs::read_to_string(format!("/proc/{}/mountinfo", t.pid)).map_err(|e| format!("the container's mounts: {e}"))?) {
        return Err(GONE_INIT.into());
    }
    let socket = t.cdir.join("kib").join(crate::init::PARK_SOCKET);
    let _ = fs::remove_file(&socket);
    let listener = UnixListener::bind(&socket).map_err(|e| format!("{}: {e}", socket.display()))?;
    // An init run as the pod's user connects too.
    let _ = fs::set_permissions(&socket, fs::Permissions::from_mode(0o777));
    let p = Parked { listener, socket, pid: t.pid, log: t.log };
    signal_init(t.pid).map_err(|e| e.to_string())?;
    let mut said = [0u8; 6];
    accept_from(&p.listener, t.pid, Duration::from_secs(5)).and_then(|mut s| s.read_exact(&mut said)).ok().filter(|_| &said == b"parked")
        .ok_or("the container's init did not let go of its log")?;
    Ok(p)
}

impl Drop for Parked<'_> {
    fn drop(&mut self) {
        if let Err(e) = hand_log(&self.listener, self.pid, self.log) {
            error!("checkpoint: the log {} could not be given back to the container's init (pid {}): {e}; its output goes nowhere", self.log.display(), self.pid);
        }
        let _ = fs::remove_file(&self.socket);
    }
}

/// The log handed to a parked init over `l`, at its signal.
fn hand_log(l: &UnixListener, pid: u32, log: &Path) -> io::Result<()> {
    let log = fs::OpenOptions::new().append(true).create(true).open(log)?;
    // A signal lost (two at once are one): asked again.
    for _ in 0..3 {
        signal_init(pid)?;
        if let Ok(s) = accept_from(l, pid, Duration::from_secs(5)) {
            return send_fd(&s, &log);
        }
    }
    Err(io::ErrorKind::TimedOut.into())
}

/// A restored container's init, parked as it was checkpointed: given its new log.
pub fn unpark(cdir: &Path, pid: u32, log: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let socket = cdir.join("kib").join(crate::init::PARK_SOCKET);
    let _ = fs::remove_file(&socket);
    let l = UnixListener::bind(&socket)?;
    let _ = fs::set_permissions(&socket, fs::Permissions::from_mode(0o777));
    let r = hand_log(&l, pid, log);
    let _ = fs::remove_file(&socket);
    r
}

/// Whether a directory holds a checkpoint archive's files.
pub fn is_checkpoint(dir: &Path) -> bool {
    dir.join("config.dump").is_file() && dir.join("spec.dump").is_file() && dir.join("checkpoint/inventory.img").is_file()
}

/// The image the checkpointed container ran, by digest when known: its files under the
/// restored ones.
pub fn base_image(dir: &Path) -> Result<String, String> {
    let c: Value = fs::read(dir.join("config.dump")).ok().and_then(|b| serde_json::from_slice(&b).ok()).ok_or("the checkpoint has no readable config.dump")?;
    [&c["rootfsImageRef"], &c["rootfsImageName"]].iter().filter_map(|v| v.as_str()).find(|s| !s.is_empty()).map(String::from)
        .ok_or_else(|| "the checkpoint's config.dump names no image".to_string())
}

/// A checkpoint archive on the node unpacked under `cache`, once for each version of it.
pub fn unpack(archive: &Path, cache: &Path) -> Result<PathBuf, String> {
    use std::os::unix::fs::MetadataExt;
    // Only the node's own archives: a pod must not restore any file of the node as a process.
    let real = fs::canonicalize(archive).map_err(|e| format!("checkpoint {}: {e}", archive.display()))?;
    if !real.starts_with(dir()) {
        return Err(format!("{} is not a checkpoint archive in {}", archive.display(), dir().display()));
    }
    let md = fs::metadata(archive).map_err(|e| format!("checkpoint {}: {e}", archive.display()))?;
    let key = format!("{}\0{}\0{}", archive.display(), md.len(), md.mtime());
    let dest = cache.join(&crate::util::hex(&<sha2::Sha256 as sha2::Digest>::digest(key.as_bytes()))[..16]);
    if is_checkpoint(&dest) {
        return Ok(dest);
    }
    let part = cache.join(format!(".{}.part", crate::util::hex(&crate::util::random(6))));
    let out = (|| -> io::Result<()> {
        fs::create_dir_all(&part)?;
        let mut a = tar::Archive::new(io::BufReader::new(fs::File::open(archive)?));
        a.set_preserve_permissions(true);
        a.unpack(&part)?;
        let _ = fs::remove_dir_all(&dest);
        fs::rename(&part, &dest)
    })();
    if let Err(e) = out {
        let _ = fs::remove_dir_all(&part);
        return Err(format!("checkpoint {}: {e}", archive.display()));
    }
    if !is_checkpoint(&dest) {
        return Err(format!("{} is not a checkpoint archive (no config.dump, spec.dump, checkpoint/)", archive.display()));
    }
    Ok(dest)
}

/// The checkpointed container's changes put back in the new one's upper directory, before
/// its overlay is mounted: rootfs-diff.tar, and deleted.files as whiteouts.
pub fn apply_diff(dir: &Path, upper: &Path) -> io::Result<()> {
    if let Ok(f) = fs::File::open(dir.join("rootfs-diff.tar")) {
        let mut a = tar::Archive::new(io::BufReader::new(f));
        a.set_preserve_permissions(true);
        a.set_unpack_xattrs(true);
        a.set_overwrite(true);
        a.unpack(upper)?;
    }
    let deleted: Vec<String> = fs::read(dir.join("deleted.files")).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default();
    for d in deleted {
        let rel = d.trim_start_matches('/');
        if rel.is_empty() || rel.split('/').any(|p| p == ".." || p == ".") {
            continue;
        }
        let path = upper.join(rel);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let _ = fs::remove_file(&path);
        let c = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).map_err(io::Error::other)?;
        if unsafe { libc::mknod(c.as_ptr(), libc::S_IFCHR, 0) } != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Why CRIU failed, from the last error lines of its log in `work` (dump.log, restore.log).
pub fn criu_errors(log: &Path) -> String {
    let log = fs::read_to_string(log).unwrap_or_default();
    let errors: Vec<&str> = log.lines().filter(|l| l.contains("Error")).collect();
    errors[errors.len().saturating_sub(3)..].join("; ")
}

/// A file descriptor sent over a Unix socket (SCM_RIGHTS).
fn send_fd(sock: &UnixStream, f: &fs::File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let mut data = *b"log";
    let mut iov = libc::iovec { iov_base: data.as_mut_ptr().cast(), iov_len: data.len() };
    let space = unsafe { libc::CMSG_SPACE(std::mem::size_of::<libc::c_int>() as u32) } as usize;
    let mut control = vec![0u8; space];
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    msg.msg_controllen = space as _;
    unsafe {
        let c = libc::CMSG_FIRSTHDR(&msg);
        (*c).cmsg_level = libc::SOL_SOCKET;
        (*c).cmsg_type = libc::SCM_RIGHTS;
        (*c).cmsg_len = libc::CMSG_LEN(std::mem::size_of::<libc::c_int>() as u32) as _;
        std::ptr::write_unaligned(libc::CMSG_DATA(c) as *mut libc::c_int, f.as_raw_fd());
        if libc::sendmsg(sock.as_raw_fd(), &msg, 0) < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Next to the CRIU images: config.dump, spec.dump, rootfs-diff.tar and deleted.files.
fn stage(t: &Target, work: &Path, checkpointed: &str) -> io::Result<()> {
    let spec = fs::read(t.cdir.join("config.json"))?;
    fs::write(work.join("spec.dump"), &spec)?;
    // CRI-O's ContainerConfig, what checkpointctl shows and a restore pulls the base image by.
    let config = json!({"id": t.id, "name": format!("k8s_{}_{}_{}", t.container, t.pod, t.ns), "rootfsImage": t.image_id,
        "rootfsImageRef": t.image_id, "rootfsImageName": t.image, "runtime": t.runtime, "createdTime": created(t.cdir),
        "checkpointedTime": checkpointed});
    fs::write(work.join("config.dump"), serde_json::to_vec(&config)?)?;
    // The mount points too: CRIU makes none, and whoever restores it may not have ours.
    let points = crate::rt::points::of(&t.cdir.join("rootfs"), &fs::read_to_string("/proc/self/mountinfo")?);
    let deleted = rootfs_diff(&t.cdir.join("upper"), points.as_deref(), &work.join("rootfs-diff.tar"))?;
    if !deleted.is_empty() {
        fs::write(work.join("deleted.files"), serde_json::to_vec(&deleted)?)?;
    }
    Ok(())
}

/// When the container's bundle was written, RFC 3339.
fn created(cdir: &Path) -> Value {
    fs::metadata(cdir.join("config.json")).and_then(|m| m.modified()).ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok()).map_or(Value::Null, |d| json!(crate::util::stamp(d.as_secs() as i64)))
}

/// The container's changes, its overlay's upper directory, as a tar: what it added or
/// changed, while its whiteouts (the files it removed from the image) are returned instead,
/// as paths from the root (`/etc/motd`), deleted.files' list. With `points`, the mount points it
/// was given in a layer of their own, where it put nothing else.
pub fn rootfs_diff(upper: &Path, points: Option<&Path>, out: &Path) -> io::Result<Vec<String>> {
    let mut b = tar::Builder::new(io::BufWriter::new(fs::File::create(out)?));
    b.follow_symlinks(false);
    let mut deleted = Vec::new();
    if upper.is_dir() {
        walk(&mut b, upper, Path::new(""), None, &mut deleted)?;
    }
    if let Some(points) = points {
        walk(&mut b, points, Path::new(""), Some(upper), &mut deleted)?;
    }
    b.into_inner()?.into_inner().map_err(|e| e.into_error())?.sync_all()?;
    deleted.sort();
    Ok(deleted)
}

/// `over`: what is there already, and stays as it is.
fn walk<W: io::Write>(b: &mut tar::Builder<W>, dir: &Path, rel: &Path, over: Option<&Path>, deleted: &mut Vec<String>) -> io::Result<()> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    let mut entries: Vec<_> = fs::read_dir(dir)?.flatten().collect();
    entries.sort_by_key(|e| e.file_name());
    for e in entries {
        let path = e.path();
        let name = rel.join(e.file_name());
        let md = fs::symlink_metadata(&path)?;
        // An overlay whiteout: a character device 0:0.
        if md.file_type().is_char_device() && md.rdev() == 0 {
            deleted.push(format!("/{}", name.display()));
            continue;
        }
        let there = over.and_then(|o| fs::symlink_metadata(o.join(&name)).ok());
        if there.is_none() {
            b.append_path_with_name(&path, &name)?;
        }
        if md.is_dir() && there.is_none_or(|t| t.is_dir()) {
            walk(b, &path, &name, over, deleted)?;
        }
    }
    Ok(())
}

/// The staged directory as one tar, its entries at the top (`checkpoint/...`, `spec.dump`).
pub fn pack(work: &Path, out: &Path) -> io::Result<()> {
    let mut b = tar::Builder::new(io::BufWriter::new(fs::File::create(out)?));
    b.follow_symlinks(false);
    let mut entries: Vec<_> = fs::read_dir(work)?.flatten().collect();
    entries.sort_by_key(|e| e.file_name());
    for e in entries {
        let path = e.path();
        if path.is_dir() {
            b.append_dir_all(e.file_name(), &path)?;
        } else {
            b.append_path_with_name(&path, e.file_name())?;
        }
    }
    b.into_inner()?.into_inner().map_err(|e| e.into_error())?.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(tar: &Path) -> Vec<String> {
        let mut a = tar::Archive::new(fs::File::open(tar).unwrap());
        a.entries().unwrap().map(|e| e.unwrap().path().unwrap().display().to_string()).collect()
    }

    #[test]
    fn only_an_init_that_catches_the_signal_is_sent_it() {
        let sig = crate::init::park_signal();
        let status = |mask: u64| format!("Name:\tinit\nSigIgn:\t0000000000000000\nSigCgt:\t{mask:016x}\n");
        assert!(catches(&status(1 << (sig - 1) | 0x4a03), sig));
        // An older init: SIGTERM, SIGINT, SIGHUP, SIGQUIT, SIGUSR1, SIGUSR2, not this one.
        assert!(!catches(&status(0x4a07), sig));
        assert!(!catches("Name:\tinit\n", sig));
    }

    #[test]
    fn an_init_gone_from_the_node_is_seen() {
        let mounts = |init: &str| format!("801 780 0:59 / / rw,relatime - overlay overlay rw,lowerdir=/a//deleted\n\
            812 801 8:48 /var/lib/kib/bin/{init} /.kib/init ro,relatime - ext4 /dev/sda1 rw\n\
            813 801 8:48 /var/lib/kib/pods/u/volumes/c//deleted /etc/hosts rw,relatime - ext4 /dev/sda1 rw\n");
        assert!(!outlived(&mounts("init-a005b47c528a4fed")));
        assert!(outlived(&mounts("init-a005b47c528a4fed//deleted")));
    }

    #[test]
    fn named_as_kubelet_names_it() {
        assert_eq!(archive_name("default", "web", "nginx", "2026-12-16T10:00:00Z"), "checkpoint-web_default-nginx-2026-12-16T10:00:00Z.tar");
    }

    #[test]
    fn the_diff_keeps_changes_and_lists_removals() {
        let d = std::env::temp_dir().join(format!("kib-ckpt-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        let upper = d.join("upper");
        fs::create_dir_all(upper.join("etc/app")).unwrap();
        fs::write(upper.join("etc/app/state"), "42").unwrap();
        std::os::unix::fs::symlink("state", upper.join("etc/app/link")).unwrap();
        // A whiteout needs CAP_MKNOD: only where the test may make one.
        let whiteout = std::ffi::CString::new(upper.join("etc/motd").to_string_lossy().as_bytes()).unwrap();
        let made = unsafe { libc::mknod(whiteout.as_ptr(), libc::S_IFCHR | 0o000, 0) } == 0;
        let deleted = rootfs_diff(&upper, None, &d.join("rootfs-diff.tar")).unwrap();
        assert_eq!(names(&d.join("rootfs-diff.tar")), ["etc", "etc/app", "etc/app/link", "etc/app/state"]);
        assert_eq!(deleted, if made { vec!["/etc/motd".to_string()] } else { vec![] });
        // The link stays a link, not the file it points to.
        let mut a = tar::Archive::new(fs::File::open(d.join("rootfs-diff.tar")).unwrap());
        let link = a.entries().unwrap().map(Result::unwrap).find(|e| e.path().unwrap().ends_with("link")).unwrap();
        assert_eq!(link.header().entry_type(), tar::EntryType::Symlink);
        // No upper directory (nothing written yet): an empty diff.
        assert!(rootfs_diff(&d.join("none"), None, &d.join("empty.tar")).unwrap().is_empty());
        assert!(names(&d.join("empty.tar")).is_empty());
        // Its mount points, but where it has something of its own.
        fs::create_dir_all(d.join("points/etc/app/state")).unwrap();
        fs::create_dir_all(d.join("points/run/secrets")).unwrap();
        fs::write(d.join("points/etc/hosts"), "").unwrap();
        rootfs_diff(&upper, Some(&d.join("points")), &d.join("both.tar")).unwrap();
        assert_eq!(names(&d.join("both.tar")), ["etc", "etc/app", "etc/app/link", "etc/app/state", "etc/hosts", "run", "run/secrets"]);
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn the_archive_has_its_parts_at_the_top() {
        let d = std::env::temp_dir().join(format!("kib-ckpt-pack-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        let work = d.join("work");
        fs::create_dir_all(work.join("checkpoint")).unwrap();
        fs::write(work.join("checkpoint/pages-1.img"), "x").unwrap();
        fs::write(work.join("spec.dump"), "{}").unwrap();
        fs::write(work.join("config.dump"), "{}").unwrap();
        pack(&work, &d.join("a.tar")).unwrap();
        assert_eq!(names(&d.join("a.tar")), ["checkpoint/", "checkpoint/pages-1.img", "config.dump", "spec.dump"]);
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn without_criu_an_error_not_a_crash() {
        let t = Target { runtime: "/nonexistent/crun", id: "x", ns: "ns", pod: "p", container: "c", image: "i", image_id: "", cdir: Path::new("/nonexistent"), pid: 0, log: Path::new("/nonexistent") };
        if on_path("criu") {
            return;
        }
        let d = std::env::temp_dir().join(format!("kib-ckpt-none-{}", std::process::id()));
        let (code, why) = checkpoint(&t, &d).unwrap_err();
        assert_eq!(code, 500);
        assert!(why.contains("criu is not installed"), "{why}");
        let _ = fs::remove_dir_all(&d);
    }
}
