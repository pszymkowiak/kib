//! The containers whose command is PID 1 itself, as under kubelet (docs/pid1.md): what insists
//! on it (s6-overlay, systemd, runit...) does not run as the child of kib's init. The init then
//! only sets the command up and execs it; its parent is `kib pid1-hold`, on the node, one per
//! such container: it writes the log, holds the terminal, and leaves the exit code where the
//! init would have, whatever restarts of kib meanwhile.
use crate::init::{Relay, Signals};
use serde_json::Value;
use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

/// The programs that do their work only as PID 1 (tini, dumb-init and catatonit do not mind).
const INITS: [&str; 6] = ["init", "systemd", "runit-init", "openrc-init", "s6-linux-init", "s6-svscan"];

/// The annotation that says it for a pod's containers, or with `-<container>` for one.
const ANNOTATION: &str = "kib.io/command-pid1";
/// The mark in a container's config.json, which its checkpoints carry.
const MARK: &str = "io.kib.command-pid1";
/// In a container's directory, out of its reach: its holder's PID and its stop signal.
const FILE: &str = "pid1";

/// What a pod's annotations ask for a container; Err: a value that is neither true nor false.
fn asked(pod: &Value, container: &str) -> Result<Option<bool>, String> {
    let ann = &pod["metadata"]["annotations"];
    for key in [format!("{ANNOTATION}-{container}"), ANNOTATION.to_string()] {
        match ann[&key].as_str().map(str::trim) {
            None => {}
            Some("true") => return Ok(Some(true)),
            Some("false") => return Ok(Some(false)),
            Some(v) => return Err(format!("{key}: {v:?} is neither \"true\" nor \"false\"")),
        }
    }
    Ok(None)
}

/// Whether the container's command is to be PID 1: `spec` is what its init is given, `root` its
/// image's files. The second part says what is wrong with the pod's annotation, if anything.
pub fn wanted(pod: &Value, container: &str, spec: &Value, root: &Path) -> (bool, Option<String>) {
    // PID 1 is another process there, under kubelet too.
    if pod["spec"]["shareProcessNamespace"] == true || pod["spec"]["hostPID"] == true {
        return (false, None);
    }
    let (asked, wrong) = match asked(pod, container) {
        Ok(a) => (a, None),
        Err(e) => (None, Some(e)),
    };
    (asked.unwrap_or_else(|| s6_overlay(root) || insists(spec, root)), wrong)
}

/// An image with s6-overlay (3, or 1 and 2): whatever the pod's command is, it may end in /init.
fn s6_overlay(root: &Path) -> bool {
    let v3 = fs::read_dir(root.join("package/admin")).into_iter().flatten().flatten().any(|e| e.file_name().to_string_lossy().starts_with("s6-overlay"));
    v3 || root.join("etc/s6/init").is_dir()
}

/// A command that is one of INITS, by its name or through its links.
fn insists(spec: &Value, root: &Path) -> bool {
    let argv = crate::init::argv(spec);
    let Some(prog) = argv.first() else { return false };
    let is = |path: &str| names(root, path).iter().any(|n| INITS.contains(&n.as_str()));
    if prog.contains('/') {
        return is(prog);
    }
    let path = spec["env"]["PATH"].as_str().map(String::from)
        .or_else(|| spec["image"]["Env"].as_array().into_iter().flatten().filter_map(|e| e.as_str()?.strip_prefix("PATH=")).next_back().map(String::from))
        .unwrap_or_else(|| crate::init::PATH.into());
    let found = path.split(':').map(|d| format!("{d}/{prog}")).find(|p| resolves(root, p));
    is(found.as_deref().unwrap_or(prog))
}

fn resolves(root: &Path, path: &str) -> bool {
    walk(root, path).1
}

/// The names a path of the image goes by: its own, then those of the links it leads through.
fn names(root: &Path, path: &str) -> Vec<String> {
    walk(root, path).0
}

/// A path followed within `root`, its links never leading out of it: the names its last part
/// had on the way, and whether something is there.
fn walk(root: &Path, path: &str) -> (Vec<String>, bool) {
    let parts = |p: &str| -> Vec<String> { p.split('/').rev().filter(|c| !c.is_empty() && *c != ".").map(String::from).collect() };
    let (mut rest, mut at, mut out, mut links) = (parts(path), Vec::<String>::new(), Vec::new(), 0);
    while let Some(part) = rest.pop() {
        if part == ".." {
            at.pop();
            continue;
        }
        if rest.is_empty() {
            out.push(part.clone());
        }
        at.push(part);
        if let Ok(to) = fs::read_link(root.join(at.join("/"))) {
            links += 1;
            if links > 40 {
                return (out, false);
            }
            let to = to.to_string_lossy();
            at.pop();
            if to.starts_with('/') {
                at.clear();
            }
            rest.extend(parts(&to));
        }
    }
    (out, fs::symlink_metadata(root.join(at.join("/"))).is_ok())
}

/// A container's config.json for a command that is PID 1: the mark its checkpoints are told by,
/// and its terminal, which the runtime then makes (there is no init to).
pub fn mark(bundle: &mut Value, tty: bool) {
    bundle["annotations"][MARK] = "true".into();
    if tty {
        bundle["process"]["terminal"] = true.into();
        bundle["process"]["consoleSize"] = serde_json::json!({"height": 24, "width": 80});
    }
}

/// Whether a config.json (a checkpoint's spec.dump) has the mark.
pub fn marked(config: &Path) -> bool {
    fs::read(config).ok().and_then(|b| serde_json::from_slice::<Value>(&b).ok()).is_some_and(|c| c["annotations"][MARK] == "true")
}

fn file(cdir: &Path) -> Option<(i32, i32)> {
    let text = fs::read_to_string(cdir.join(FILE)).ok()?;
    let mut n = text.split_whitespace().map(|x| x.parse::<i32>().ok());
    Some((n.next()??, n.next()??))
}

/// The signal kib stops the container with itself, its command being PID 1 (None: its init
/// takes SIGTERM and passes the stop signal on).
pub fn stop_signal(cdir: &Path) -> Option<i32> {
    file(cdir).map(|(_, stop)| stop)
}

/// The holder of a container, when it is alive (and not a PID reused since).
fn holder(cdir: &Path) -> Option<i32> {
    let (pid, _) = file(cdir)?;
    let cmd = fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    cmd.split(|b| *b == 0).nth(1).filter(|a| *a == b"pid1-hold").map(|_| pid)
}

/// The container's PID 1 is gone: its holder, which learns of it when kib does, is given the
/// time to write the exit code and the end of the log.
pub fn finish(cdir: &Path) {
    if let Some(pid) = holder(cdir) {
        if !crate::rt::wait_gone_within(pid as u32, Some(Duration::from_secs(10))) {
            warn!("{}: the holder of its PID 1 (pid {pid}) did not end with it", cdir.display());
        }
    }
}

/// What a run with its command as PID 1 leaves, once the runtime deleted the container.
pub fn clear(cdir: &Path) {
    if let Some(pid) = holder(cdir) {
        unsafe { libc::kill(pid, libc::SIGKILL) };
    }
    let _ = fs::remove_file(cdir.join(FILE));
}

/// The runtime's command line run by a holder: `kib pid1-hold DIR STOP CONSOLE RUNTIME ARGS...`,
/// which ends as the runtime does, the holder staying. CONSOLE: the socket the terminal comes
/// through (`--console-socket` of ARGS), or `-`.
pub fn held(exe: &Path, cdir: &Path, stop: i32, console: Option<&Path>, runtime: &str) -> Command {
    let mut c = Command::new(exe);
    c.arg("pid1-hold").arg(cdir).arg(stop.to_string()).arg(console.unwrap_or(Path::new("-"))).arg(runtime);
    c
}

/// `kib pid1-hold`: its stdin and output are the container's stdin and its log.
pub fn hold(args: Vec<String>) -> ! {
    let [cdir, stop, console, runtime, args @ ..] = &args[..] else { std::process::exit(2) };
    let cdir = Path::new(cdir);
    let mut ready = [0; 2];
    unsafe {
        if libc::pipe2(ready.as_mut_ptr(), libc::O_CLOEXEC) != 0 {
            std::process::exit(1);
        }
        match libc::fork() {
            -1 => std::process::exit(1),
            0 => {
                libc::close(ready[0]);
                libc::setsid();
                run(cdir, console, runtime, args, ready[1])
            }
            child => {
                libc::close(ready[1]);
                if fs::write(cdir.join(FILE), format!("{child} {stop}\n")).is_err() {
                    libc::kill(child, libc::SIGKILL);
                    std::process::exit(1);
                }
                // How the runtime ended; nothing, when the holder died before.
                let mut code = [1u8];
                while libc::read(ready[0], code.as_mut_ptr().cast(), 1) < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {}
                std::process::exit(code[0] as i32)
            }
        }
    }
}

fn run(cdir: &Path, console: &str, runtime: &str, args: &[String], ready: libc::c_int) -> ! {
    // What the runtime leaves running when it ends, the container's PID 1, is this process's child.
    unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) };
    let failed = |why: String| -> ! {
        // Where kib looks for the runtime's own words.
        let _ = fs::OpenOptions::new().create(true).append(true).open(cdir.join("runtime.log")).and_then(|mut f| writeln!(f, "{why}"));
        std::process::exit(1)
    };
    let mut cmd = Command::new(runtime);
    cmd.args(args);
    // The signals are for later (keep), and the runtime must not find them blocked: once it is started.
    let (status, out, signals): (_, Vec<Relay>, Signals) = if console != "-" {
        let listener = std::os::unix::net::UnixListener::bind(console).unwrap_or_else(|e| failed(format!("console socket: {e}")));
        // Made before the container can put something else at its path.
        let sizes = crate::init::sizes(&cdir.join("kib"));
        let child = cmd.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).spawn();
        let mut child = child.unwrap_or_else(|e| failed(format!("cannot run {runtime}: {e}")));
        let signals = Signals::new(false);
        let master = crate::rt::console(&listener, &mut child);
        let _ = fs::remove_file(console);
        let status = child.wait();
        match master {
            Ok(master) => {
                crate::init::on_terminal(&master, sizes);
                (status, vec![Relay::new(master.into(), "stdout", true)], signals)
            }
            // The runtime's own reason, when it gave one.
            Err(_) if status.as_ref().is_ok_and(|s| !s.success()) => std::process::exit(1),
            Err(e) => failed(e),
        }
    } else {
        let child = cmd.stdin(Stdio::inherit()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn();
        let mut child = child.unwrap_or_else(|e| failed(format!("cannot run {runtime}: {e}")));
        let signals = Signals::new(false);
        let out = vec![Relay::new(child.stdout.take().expect("piped").into(), "stdout", false), Relay::new(child.stderr.take().expect("piped").into(), "stderr", false)];
        // The container's stdin is the container's alone: its end is the container's.
        if let Ok(null) = fs::File::open("/dev/null") {
            unsafe { libc::dup2(std::os::fd::AsRawFd::as_raw_fd(&null), 0) };
        }
        (child.wait(), out, signals)
    };
    let pid = fs::read_to_string(cdir.join("pid")).ok().and_then(|p| p.trim().parse::<i32>().ok());
    let (Ok(true), Some(pid)) = (status.map(|s| s.success()), pid) else { std::process::exit(1) };
    unsafe {
        libc::write(ready, [0u8].as_ptr().cast(), 1);
        libc::close(ready);
    }
    // As containerd's shim: the last to go when the node is out of memory. Set now, for the
    // container not to have it too.
    let _ = fs::write("/proc/self/oom_score_adj", "-998");
    let code = crate::init::keep(&signals, pid, out);
    // The container writes in that directory too: never through a link it left.
    let _ = crate::rt::write_fresh(&cdir.join("kib/exit"), code.to_string().as_bytes());
    std::process::exit(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::os::unix::fs::symlink;

    fn root(name: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("kib-pid1-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn s6_overlay_images_have_their_command_as_pid_1() {
        let d = root("s6");
        let pod = json!({"spec": {}});
        let spec = json!({"image": {"Entrypoint": ["/entry.sh"]}});
        assert!(!wanted(&pod, "c", &spec, &d).0);
        fs::create_dir_all(d.join("package/admin/s6-overlay-3.2.1.0")).unwrap();
        assert!(wanted(&pod, "c", &spec, &d).0);
        // Whatever the pod runs instead: `sh -c "...; exec /init"`.
        assert!(wanted(&pod, "c", &json!({"command": ["sh", "-c", "exec /init"], "image": {"Entrypoint": ["/init"]}}), &d).0);
        // PID 1 is not the command's to be there.
        for k in ["shareProcessNamespace", "hostPID"] {
            let pod = json!({"metadata": {"annotations": {"kib.io/command-pid1": "true"}}, "spec": {k: true}});
            assert!(!wanted(&pod, "c", &spec, &d).0, "{k}");
        }
        fs::remove_dir_all(d.join("package")).unwrap();
        fs::create_dir_all(d.join("etc/s6/init")).unwrap();
        assert!(wanted(&pod, "c", &spec, &d).0, "s6-overlay 2");
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn inits_are_known_by_their_name_and_their_links() {
        let d = root("inits");
        for dir in ["usr/lib/systemd", "usr/sbin", "usr/bin"] {
            fs::create_dir_all(d.join(dir)).unwrap();
        }
        for f in ["usr/lib/systemd/systemd", "usr/bin/busybox", "usr/bin/tini"] {
            fs::write(d.join(f), "").unwrap();
        }
        symlink("usr/sbin", d.join("sbin")).unwrap();
        symlink("/usr/lib", d.join("lib")).unwrap();
        symlink("../lib/systemd/systemd", d.join("usr/sbin/boot")).unwrap();
        symlink("/usr/bin/busybox", d.join("usr/bin/sh")).unwrap();
        symlink("loop", d.join("usr/bin/loop")).unwrap();
        let is = |argv: Value| wanted(&json!({}), "c", &json!({"image": {"Entrypoint": argv}}), &d).0;
        assert!(is(json!(["/init"])) && is(json!(["/sbin/init"])) && is(json!(["/lib/systemd/systemd"])));
        // Through a link, by its path or found on the PATH; links stay in the image.
        assert!(is(json!(["/sbin/boot", "--system"])) && is(json!(["boot"])));
        for other in ["/usr/bin/tini", "sh", "/usr/bin/sh", "/usr/bin/loop", "missing", "/../../init.sh"] {
            assert!(!is(json!([other, "/init"])), "{other}");
        }
        assert!(!is(json!([])));
        // The pod's command is the one looked at.
        assert!(!wanted(&json!({}), "c", &json!({"command": ["sh"], "image": {"Entrypoint": ["/init"]}}), &d).0);
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn the_annotation_decides() {
        let d = root("ann");
        let pod = |a: Value| json!({"metadata": {"annotations": a}});
        let (init, sh) = (json!({"command": ["/init"]}), json!({"command": ["sh"]}));
        assert_eq!(wanted(&pod(json!({"kib.io/command-pid1": "true"})), "c", &sh, &d), (true, None));
        assert_eq!(wanted(&pod(json!({"kib.io/command-pid1": "false"})), "c", &init, &d), (false, None));
        let one = pod(json!({"kib.io/command-pid1": "false", "kib.io/command-pid1-c": "true"}));
        assert_eq!(wanted(&one, "c", &sh, &d), (true, None));
        assert_eq!(wanted(&one, "other", &init, &d), (false, None));
        let (is, wrong) = wanted(&pod(json!({"kib.io/command-pid1": "yes"})), "c", &init, &d);
        assert!(is && wrong.unwrap().contains("\"yes\" is neither"));
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn a_checkpoint_is_known_by_its_mark() {
        let d = root("mark");
        let mut b = json!({"process": {"terminal": false}});
        fs::write(d.join("a"), b.to_string()).unwrap();
        mark(&mut b, false);
        assert_eq!(b["process"]["terminal"], false);
        mark(&mut b, true);
        assert_eq!(b["process"]["terminal"], true);
        fs::write(d.join("b"), b.to_string()).unwrap();
        assert!(!marked(&d.join("a")) && marked(&d.join("b")) && !marked(&d.join("none")));
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn a_holder_is_waited_for_until_its_end_or_the_limit() {
        // By its command line, as `kib pid1-hold` has it: `sh pid1-hold` runs the file of that name.
        let d = root("wait");
        fs::write(d.join("pid1-hold"), "sleep 0.5\n").unwrap();
        let mut c = Command::new("/bin/sh").arg("pid1-hold").current_dir(&d).spawn().unwrap();
        fs::write(d.join(FILE), format!("{} 3\n", c.id())).unwrap();
        let begun = std::time::Instant::now();
        while holder(&d).is_none() && begun.elapsed() < Duration::from_millis(300) {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(holder(&d), Some(c.id() as i32));
        assert!(!crate::rt::wait_gone_within(c.id(), Some(Duration::from_millis(20))), "it still runs");
        finish(&d);
        assert!(holder(&d).is_none() && begun.elapsed() < Duration::from_secs(5));
        let _ = c.wait();
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn the_stop_signal_outlives_the_holder() {
        let d = root("file");
        assert_eq!(stop_signal(&d), None);
        // This test's own PID is not a holder's: the signal is still known, no one is waited for nor killed.
        fs::write(d.join(FILE), format!("{} 37\n", std::process::id())).unwrap();
        assert_eq!((stop_signal(&d), holder(&d)), (Some(37), None));
        finish(&d);
        clear(&d);
        assert_eq!(stop_signal(&d), None);
        fs::remove_dir_all(&d).unwrap();
    }
}
