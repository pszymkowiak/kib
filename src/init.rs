//! kib as PID 1 inside a pod's container. It runs the container's command
//! with the image's defaults, passes signals on, reaps orphans, and leaves
//! the exit code in /.kib/exit for the kib outside, even one restarted since.
//! A command that must be PID 1 itself it only sets up, then execs (crate::pid1).
use serde_json::Value;
use std::process::Command;
use std::sync::atomic::{AtomicI32, Ordering::SeqCst};

static CHILD: AtomicI32 = AtomicI32::new(0);
static STOP_SIGNAL: AtomicI32 = AtomicI32::new(libc::SIGTERM);

/// kib asks for a stop with SIGTERM: the command gets the image's stop signal. Others pass as they are.
extern "C" fn pass_on(sig: libc::c_int) {
    let child = CHILD.load(SeqCst);
    if child > 0 {
        unsafe { libc::kill(child, if sig == libc::SIGTERM { STOP_SIGNAL.load(SeqCst) } else { sig }) };
    }
}

fn strings(v: &Value) -> Vec<String> {
    v.as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default()
}

/// The command and its arguments: the pod's, else the image's. As kubelet does, `$(NAME)` and `$$`
/// are expanded in the pod's only: the image's are the runtime's to read, and stay as they are.
pub fn argv(spec: &Value) -> Vec<String> {
    let image = &spec["image"];
    let vars: Vec<(String, String)> = spec["env"].as_object().into_iter().flatten().map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string())).collect();
    let pods = |v: &Value| -> Vec<String> { strings(v).iter().map(|a| crate::rt::expand_vars(a, &vars)).collect() };
    let own_command = spec["command"].is_array();
    let mut argv = if own_command { pods(&spec["command"]) } else { strings(&image["Entrypoint"]) };
    argv.extend(if spec["args"].is_array() {
        pods(&spec["args"])
    } else if own_command {
        Vec::new()
    } else {
        strings(&image["Cmd"])
    });
    argv
}

#[cfg(test)]
mod tests {

    /// A command's effective capabilities, started by a process that is not root and has all of
    /// them as inheritable and ambient, `through` what the init does before it or not. None
    /// where the test may not make a user namespace.
    fn effective_after(through: bool) -> Option<u64> {
        use std::os::unix::process::CommandExt;
        let mut cmd = std::process::Command::new("grep");
        cmd.args(["CapEff", "/proc/self/status"]);
        unsafe {
            cmd.pre_exec(move || {
                let failed = || Err(std::io::Error::last_os_error());
                // A namespace of its own, no user mapped: not root in it, and every capability.
                if libc::unshare(libc::CLONE_NEWUSER) != 0 {
                    return failed();
                }
                let mut head = [0x2008_0522u32, 0];
                let mut sets = [[0u32; 3]; 2];
                libc::syscall(libc::SYS_capget, head.as_mut_ptr(), sets.as_mut_ptr());
                for s in &mut sets {
                    s[2] = s[1];
                }
                if libc::syscall(libc::SYS_capset, head.as_mut_ptr(), sets.as_ptr()) != 0
                    || libc::prctl(libc::PR_CAP_AMBIENT, libc::PR_CAP_AMBIENT_RAISE, 10 /* NET_BIND_SERVICE */, 0, 0) != 0 {
                    return failed();
                }
                if through { super::capabilities_not_inherited() } else { Ok(()) }
            });
        }
        let out = cmd.output().ok()?;
        u64::from_str_radix(String::from_utf8_lossy(&out.stdout).split_whitespace().nth(1)?, 16).ok()
    }

    #[test]
    fn a_users_command_does_not_get_the_inits_capabilities() {
        let Some(before) = effective_after(false) else {
            return eprintln!("no user namespaces here: not tested");
        };
        assert_eq!(before, 1 << 10, "what an ambient capability gives");
        assert_eq!(effective_after(true), Some(0));
    }

    #[test]
    fn groups_already_set_are_not_set_again() {
        let mut have = [0 as libc::gid_t; 256];
        let n = unsafe { libc::getgroups(have.len() as libc::c_int, have.as_mut_ptr()) };
        let mut mine: Vec<libc::gid_t> = have[..n.max(0) as usize].to_vec();
        mine.reverse();
        if !mine.is_empty() {
            // The same set in another order, or with a duplicate: already there.
            assert!(super::same_groups(&mine));
            mine.push(mine[0]);
            assert!(super::same_groups(&mine));
        }
        mine.push(4_000_000_000);
        assert!(!super::same_groups(&mine), "one more group is not already there");
    }
    #[test]
    fn variables_expand_in_the_pods_command_only() {
        use serde_json::json;
        let image = json!({"Entrypoint": ["sh", "-c"], "Cmd": ["echo $$ $(A) $$(A)"]});
        let env = json!({"A": "1"});
        // The image's stay as they are, with the pod's arguments after its entrypoint or not.
        assert_eq!(super::argv(&json!({"image": image, "env": env})), ["sh", "-c", "echo $$ $(A) $$(A)"]);
        assert_eq!(super::argv(&json!({"image": {"Entrypoint": ["$$"]}, "env": env, "args": ["x$(A)y $(B) $$(A)"]})), ["$$", "x1y $(B) $(A)"]);
        // The pod's command leaves out the image's arguments; `$$` is `$`, so the shell's PID is `$$$$`.
        assert_eq!(super::argv(&json!({"image": image, "env": env, "command": ["sh", "-c", "echo $$ $$$$ $(A)"]})), ["sh", "-c", "echo $ $$ 1"]);
        assert_eq!(super::argv(&json!({"image": image, "env": env, "command": ["echo"], "args": ["$$$(A)"]})), ["echo", "$1"]);
    }

    /// Hands out the data in reads of the given sizes, over and over.
    struct Reads<'a>(&'a [u8], &'a [usize], usize);
    impl std::io::Read for Reads<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let n = self.1[self.2 % self.1.len()].min(self.0.len()).min(buf.len());
            self.2 += 1;
            buf[..n].copy_from_slice(&self.0[..n]);
            self.0 = &self.0[n..];
            Ok(n)
        }
    }

    /// A log in memory, and the count of the writes to it.
    struct Shared<'a>(&'a std::cell::RefCell<Vec<u8>>, &'a std::cell::Cell<usize>);
    impl std::io::Write for Shared<'_> {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.borrow_mut().extend_from_slice(bytes);
            self.1.set(self.1.get() + 1);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// The entries the log must get for reads of `sizes` over `data`, without their times: a
    /// line ends an entry (F); 16 KiB without one, or the stream's end, make a part (P).
    fn expected(data: &[u8], sizes: &[usize]) -> Vec<(bool, Vec<u8>)> {
        let (mut out, mut pending, mut rd) = (Vec::new(), Vec::new(), Reads(data, sizes, 0));
        let mut buf = vec![0u8; super::PART];
        loop {
            let n = std::io::Read::read(&mut rd, &mut buf).unwrap();
            if n == 0 {
                break;
            }
            pending.extend_from_slice(&buf[..n]);
            while let Some(i) = pending.iter().position(|b| *b == b'\n') {
                out.push((true, pending[..i].to_vec()));
                pending.drain(..=i);
            }
            if pending.len() >= super::PART {
                out.push((false, std::mem::take(&mut pending)));
            }
        }
        if !pending.is_empty() {
            out.push((false, pending));
        }
        out
    }

    #[test]
    fn a_terminal_logs_what_it_reads_at_once() {
        // A prompt without its line's end is in the log before the next read.
        let data = b"/ # ls\r\nbin  etc\r\n/ # ".to_vec();
        let (log, writes) = (std::cell::RefCell::new(Vec::new()), std::cell::Cell::new(0));
        super::relay_into(&mut Reads(&data[..], &[4, 6, 100], 0), "stdout", true, || Shared(&log, &writes));
        let log = log.into_inner();
        let tags: Vec<(u8, Vec<u8>)> = log.split_inclusive(|b| *b == b'\n').map(|l| (l[35], l[37..l.len() - 1].to_vec())).collect();
        assert_eq!(tags, [(b'P', b"/ # ".to_vec()), (b'F', b"ls\r".to_vec()), (b'P', b"bi".to_vec()), (b'F', b"n  etc\r".to_vec()), (b'P', b"/ # ".to_vec())]);
        assert!(crate::util::log_text(&log) == data);
    }

    #[test]
    fn output_becomes_log_entries() {
        // Short lines, empty ones, one of 40 KiB, one of exactly a part, and an end without a newline.
        let mut data = b"one\ntwo\n\n\nthree".to_vec();
        data.extend(std::iter::repeat(b'x').take(40 << 10));
        data.extend_from_slice(b"\nfour\n");
        data.extend(std::iter::repeat(b'y').take(super::PART));
        data.extend_from_slice(b"\n");
        data.extend((0..3000).flat_map(|i| format!("line {i}\n").into_bytes()));
        data.extend_from_slice(b"the end");
        for sizes in [&[super::PART][..], &[1], &[7, 1, 4096, 16384, 3], &[16383, 1, 16384, 2], &[5000]] {
            let (log, writes, opened) = (std::cell::RefCell::new(Vec::new()), std::cell::Cell::new(0), std::cell::Cell::new(0));
            super::relay_into(&mut Reads(&data, sizes, 0), "stdout", false, || {
                // Asked for with something to write, and let go with whole entries written.
                assert!(log.borrow().is_empty() || log.borrow().ends_with(b"\n"));
                opened.set(opened.get() + 1);
                Shared(&log, &writes)
            });
            let (log, writes) = (log.into_inner(), writes.get());
            assert!(log.ends_with(b"\n") && opened.get() <= data.len() / sizes.iter().min().unwrap() + 2);
            let got: Vec<(bool, Vec<u8>)> = log.split_inclusive(|b| *b == b'\n').map(|l| {
                // `2026-12-10T08:30:00.123456Z stdout F text`: the time as util::now_micro writes it.
                let (ts, rest) = l.split_at(27);
                let ts = std::str::from_utf8(ts).unwrap();
                assert_eq!(ts.len(), crate::util::now_micro().len());
                assert!(ts.ends_with('Z') && ts.as_bytes()[19] == b'.' && ts[20..26].bytes().all(|b| b.is_ascii_digit()), "{ts}");
                assert_eq!(crate::util::stamp(crate::util::epoch(ts)), format!("{}Z", &ts[..19]));
                assert!((crate::util::unix() - crate::util::epoch(ts)).abs() <= 2);
                assert!(rest.starts_with(b" stdout F ") || rest.starts_with(b" stdout P "));
                (rest[8] == b'F', rest[10..rest.len() - 1].to_vec())
            }).collect();
            assert!(got == expected(&data, sizes), "reads of {sizes:?}");
            // As the log server reads it back: the same text.
            assert!(crate::util::log_text(&log) == data, "reads of {sizes:?}");
            // Not a write a line when lines come many at a time.
            if sizes == [super::PART] {
                assert!(writes * 50 < got.len(), "{writes} writes for {} entries", got.len());
            }
        }
    }
}

fn exit(code: i32) -> ! {
    let _ = std::fs::write("/.kib/exit", code.to_string());
    std::process::exit(code)
}

/// Empties the inheritable capabilities of this process, and with them the ambient ones (always
/// a part of them): what it execs next gets none for being its child.
fn capabilities_not_inherited() -> std::io::Result<()> {
    // Version 3 of capget's and capset's header, this process; the low and the high 32 of each set.
    let mut head = [0x2008_0522u32, 0];
    let mut sets = [[0u32; 3]; 2]; // effective, permitted, inheritable
    let failed = |r: libc::c_long| if r == 0 { Ok(()) } else { Err(std::io::Error::last_os_error()) };
    failed(unsafe { libc::syscall(libc::SYS_capget, head.as_mut_ptr(), sets.as_mut_ptr()) })?;
    if sets[0][2] == 0 && sets[1][2] == 0 {
        return Ok(());
    }
    sets[0][2] = 0;
    sets[1][2] = 0;
    // A seccomp profile of the pod's own may refuse capset: the ambient ones alone, then.
    failed(unsafe { libc::syscall(libc::SYS_capset, head.as_mut_ptr(), sets.as_ptr()) })
        .or_else(|_| failed(unsafe { libc::prctl(libc::PR_CAP_AMBIENT, libc::PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0) } as libc::c_long))
}

/// The PATH a command has when neither its image nor its pod gives one.
pub const PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";

pub fn run() -> ! {
    let spec: Value = std::fs::read("/.kib/spec").ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or(Value::Null);
    let image = &spec["image"];
    let text = |v: &Value| v.as_str().unwrap_or("").to_string();

    let argv = argv(&spec);
    let mut cmd = Command::new(argv.first().map_or("/bin/sh", String::as_str));
    cmd.args(argv.iter().skip(1)).env_clear();
    let host = std::fs::read_to_string("/etc/hostname").unwrap_or_default();
    cmd.env("PATH", PATH).env("HOSTNAME", host.trim());
    // On a terminal, TERM as the runtimes under kubelet set it; the image or the pod may set their own.
    if spec["tty"].as_bool() == Some(true) {
        cmd.env("TERM", "xterm");
    }
    for kv in strings(&image["Env"]) {
        if let Some((k, v)) = kv.split_once('=') {
            cmd.env(k, v);
        }
    }
    for (k, v) in spec["env"].as_object().into_iter().flatten() {
        cmd.env(k, v.as_str().unwrap_or(""));
    }
    // The working directory: the runtime already entered it (as root, before the user was set,
    // as runc does), when the image has it; entered again here only when not there yet, since a
    // directory the user may not enter (an image's 0700 home of another user) would fail it.
    let wd = spec["workingDir"].as_str().or(image["WorkingDir"].as_str()).filter(|d| !d.is_empty()).unwrap_or("/");
    if std::env::current_dir().ok().as_deref() != Some(std::path::Path::new(wd)) {
        cmd.current_dir(wd);
    }
    let user = text(&image["User"]);
    let ids = if let Some(uid) = spec["uid"].as_u64() {
        Some((uid as u32, spec["gid"].as_u64().unwrap_or(uid) as u32))
    } else if !user.is_empty() {
        let (u, g) = user.split_once(':').unwrap_or((&user, ""));
        let passwd = std::fs::read_to_string("/etc/passwd").unwrap_or_default();
        let entry = passwd.lines().map(|l| l.split(':').collect::<Vec<_>>()).find(|f| f.len() > 3 && f[0] == u);
        let id = |given: &str, field: usize| given.parse::<u32>().ok().or(entry.as_ref().and_then(|f| f[field].parse().ok())).unwrap_or(0);
        Some((id(u, 2), id(g, 3)))
    } else {
        None
    };
    // HOME when neither the image nor the pod set it, as the runtimes under kubelet set it: the
    // user's home in /etc/passwd, else / (Argo CD's tools stop without one).
    let has_home = strings(&image["Env"]).iter().any(|kv| kv.starts_with("HOME=")) || spec["env"]["HOME"].is_string();
    if !has_home {
        let uid = ids.map_or_else(|| unsafe { libc::getuid() }, |(u, _)| u).to_string();
        let home = std::fs::read_to_string("/etc/passwd").unwrap_or_default().lines().map(|l| l.split(':').collect::<Vec<_>>())
            .find(|f| f.len() > 5 && f[2] == uid).map(|f| f[5].to_string()).filter(|h| !h.is_empty()).unwrap_or_else(|| "/".into());
        cmd.env("HOME", home);
    }
    // The pod's supplemental groups and fsGroup, then the group and the user: in this order,
    // since only root may set groups.
    let groups: Vec<libc::gid_t> = spec["groups"].as_array().into_iter().flatten().filter_map(|g| g.as_u64()).map(|g| g as libc::gid_t).collect();
    if ids.is_some() || !groups.is_empty() {
        use std::os::unix::process::CommandExt;
        let (uid, gid) = ids.unwrap_or((0, 0));
        let set_ids = ids.is_some();
        unsafe {
            cmd.pre_exec(move || {
                // Already the user (the runtime set it): nothing to change, and no capability to.
                if libc::getuid() != 0 {
                    return Ok(());
                }
                // Only what differs is changed: root staying root with all capabilities dropped
                // (drop [ALL]: no CAP_SETGID) must not fail on a setgroups it does not need.
                if !groups.is_empty() && !same_groups(&groups) && libc::setgroups(groups.len(), groups.as_ptr()) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if set_ids && gid != libc::getgid() && libc::setgid(gid) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if set_ids && uid != libc::getuid() && libc::setuid(uid) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }
    // As a user, this init holds the container's capabilities as inheritable and ambient, to have
    // them still after its own start: not the command, which gets those its file gives, as under
    // the runtimes of kubelet (permitted stays, or no_new_privs would refuse it even those).
    {
        use std::os::unix::process::CommandExt;
        unsafe { cmd.pre_exec(capabilities_not_inherited) };
    }
    // The command in this process's place, PID 1: its parent on the node does the rest.
    if spec["pid1"].as_bool() == Some(true) {
        use std::os::unix::process::CommandExt;
        let x = cmd.exec();
        eprintln!("kib-init: cannot run {argv:?}: {x}");
        std::process::exit(127);
    }
    STOP_SIGNAL.store(crate::sig::stop_signal(&spec), SeqCst);
    // PID 1 of a namespace gets only the signals it handles: every one a program may be sent
    // (kib.io/signal, kubectl's users), passed on to the command. Not the checkpoint's own
    // signal: kib sends it only to an init that handles it, which must never mean the command.
    for sig in (1..=crate::sig::RTMAX).filter(|s| crate::sig::passed_on(*s) && *s != park_signal()) {
        unsafe { libc::signal(sig, pass_on as extern "C" fn(libc::c_int) as libc::sighandler_t) };
    }
    // `tty: true`: the command on a terminal of its own, made here; its output is the log's stdout.
    let terminal = match spec["tty"].as_bool() == Some(true) {
        true => match terminal(&mut cmd) {
            Ok(master) => Some(master),
            Err(x) => {
                eprintln!("kib-init: no terminal: {x}");
                exit(127)
            }
        },
        false => None,
    };
    if terminal.is_none() {
        // The container's stdin as the runtime gave it: /dev/null, or the FIFO of `stdin: true`.
        cmd.stdin(std::process::Stdio::inherit());
        // The output, line by line, timed, to the log (this process's own output): the CRI format.
        cmd.stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::piped());
    }
    let spawned = cmd.spawn();
    // The terminal's other side only in the command: its end is the end of the output.
    drop(cmd);
    // Only now a thread of its own: the fork above runs pre_exec (setgroups, setgid, setsid)
    // in the child, safe only while this process has no other thread that could hold a lock
    // (malloc's) at that moment.
    parking();
    let code = match spawned {
        Ok(mut child) => {
            CHILD.store(child.id() as i32, SeqCst);
            let pipes: Vec<(Box<dyn std::io::Read + Send>, &str)> = match &terminal {
                Some(master) => {
                    on_terminal(master, sizes(std::path::Path::new("/.kib")));
                    vec![(Box::new(master.try_clone().expect("terminal")), "stdout")]
                }
                None => vec![(Box::new(child.stdout.take().expect("piped")), "stdout"), (Box::new(child.stderr.take().expect("piped")), "stderr")],
            };
            relays(pipes, terminal.is_some());
            wait_for(child.id() as i32)
        }
        Err(x) => {
            eprintln!("kib-init: cannot run {argv:?}: {x}");
            127
        }
    };
    drain();
    exit(code)
}

/// The command's output on its way to the log, a thread for each stream (to a terminal's as it
/// comes: `eager`). Each says when it is through, and wakes the thread that called this.
pub fn relays(pipes: Vec<(Box<dyn std::io::Read + Send>, &'static str)>, eager: bool) {
    for (pipe, stream) in pipes {
        let through = Through(std::thread::current());
        RELAYS.fetch_add(1, SeqCst);
        std::thread::spawn(move || {
            relay(pipe, stream, eager);
            drop(through);
        });
    }
}

/// Reaps every child until `main` ends: its exit code, or 128 and the signal that ended it.
pub fn wait_for(main: i32) -> i32 {
    loop {
        let mut status = 0;
        let pid = unsafe { libc::wait(&mut status) };
        if pid == main {
            return if libc::WIFEXITED(status) { libc::WEXITSTATUS(status) } else { 128 + libc::WTERMSIG(status) };
        }
        if pid < 0 && std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
            return 255;
        }
    }
}

/// Waits for the relays to be through.
pub fn drain() {
    // What the command wrote last is in the log before the exit is known (a moment at most:
    // what it left running may hold its output open).
    let until = std::time::Instant::now() + std::time::Duration::from_millis(300);
    while RELAYS.load(SeqCst) > 0 {
        let left = until.saturating_duration_since(std::time::Instant::now());
        if left.is_zero() {
            break;
        }
        std::thread::park_timeout(left);
    }
}

/// The signal kib sends to have the init let go of the node's files for a checkpoint, and
/// again to give its log back (crate::checkpoint).
pub fn park_signal() -> libc::c_int {
    libc::SIGRTMIN() + 6
}

/// The socket kib listens on meanwhile, in the container's /.kib.
pub const PARK_SOCKET: &str = "ckpt.sock";

/// The write end of the pipe the park signal wakes the parking thread through.
static PARK: AtomicI32 = AtomicI32::new(-1);

extern "C" fn park_asked(_: libc::c_int) {
    let fd = PARK.load(SeqCst);
    if fd >= 0 {
        unsafe { libc::write(fd, b"p".as_ptr().cast(), 1) };
    }
}

/// Whether a byte came on `fd` within `wait` (`None`: however long it takes).
fn woken(fd: libc::c_int, wait: Option<std::time::Duration>) -> bool {
    let deadline = wait.map(|w| std::time::Instant::now() + w);
    loop {
        let left = deadline.map_or(-1, |d| d.saturating_duration_since(std::time::Instant::now()).as_millis().min(i32::MAX as u128) as i32);
        if left == 0 {
            return false;
        }
        let mut p = libc::pollfd { fd, events: libc::POLLIN, revents: 0 };
        let n = unsafe { libc::poll(&mut p, 1, left) };
        if n > 0 {
            let mut b = [0u8; 64];
            return unsafe { libc::read(fd, b.as_mut_ptr().cast(), b.len()) } > 0;
        }
        if n < 0 && std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
            return false;
        }
    }
}

/// CRIU dumps only what the container's own mounts reach, and this process's output is the
/// node's log file, opened outside: on kib's signal the output is held (the relays wait,
/// the command's pipes fill), stdin, stdout and stderr become the container's /dev/null,
/// and kib, told so, checkpoints; at its second signal the log comes back over the socket
/// (after a restore, the new container's log).
fn parking() {
    let mut fds = [0; 2];
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
        return;
    }
    PARK.store(fds[1], SeqCst);
    unsafe { libc::signal(park_signal(), park_asked as extern "C" fn(libc::c_int) as libc::sighandler_t) };
    // Asleep in poll(2) until then: a small stack.
    let _ = std::thread::Builder::new().stack_size(64 << 10).spawn(move || loop {
        if !woken(fds[0], None) {
            return;
        }
        park(fds[0]);
    });
}

fn park(wake: libc::c_int) {
    use std::io::Write;
    use std::os::fd::AsRawFd;
    let socket = std::path::Path::new("/.kib").join(PARK_SOCKET);
    let _held = LOG.lock().unwrap_or_else(|e| e.into_inner());
    let _ = std::io::stdout().lock().flush();
    // kib must be there before the log is let go: it is the one to give it back.
    let Ok(mut told) = std::os::unix::net::UnixStream::connect(&socket) else { return };
    let null = unsafe { libc::open(c"/dev/null".as_ptr(), libc::O_RDWR | libc::O_CLOEXEC) };
    if null < 0 {
        return;
    }
    for fd in 0..3 {
        unsafe { libc::dup2(null, fd) };
    }
    unsafe { libc::close(null) };
    let _ = told.write_all(b"parked");
    drop(told);
    // Until kib gives the log back; without it for 5 minutes (kib gone: a dump takes seconds),
    // the output goes on into /dev/null rather than holding the command up any longer.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(300);
    while woken(wake, Some(deadline.saturating_duration_since(std::time::Instant::now()))) {
        let got = std::os::unix::net::UnixStream::connect(&socket).and_then(|s| crate::rt::recv_fd(&s));
        if let Ok(log) = got {
            unsafe {
                libc::dup2(log.as_raw_fd(), 1);
                libc::dup2(log.as_raw_fd(), 2);
            }
            return;
        }
    }
}

/// The relays of the output still at work.
static RELAYS: AtomicI32 = AtomicI32::new(0);

/// A relay's word that it is through, given when it ends however it ends: one fewer at
/// work, and the thread that waits for them woken.
struct Through(std::thread::Thread);

impl Drop for Through {
    fn drop(&mut self) {
        RELAYS.fetch_sub(1, SeqCst);
        self.0.unpark();
    }
}

static LOG: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// The log, held by one stream's relay while it writes the entries of a read.
struct Log {
    out: std::io::StdoutLock<'static>,
    _one: std::sync::MutexGuard<'static, ()>,
}

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.out.write(bytes)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.out.flush()
    }
}

/// A terminal for the command (`tty: true`): its stdin, stdout and stderr, and its controlling
/// terminal, the command the leader of a session of its own. The master side is returned.
fn terminal(cmd: &mut Command) -> std::io::Result<std::fs::File> {
    use std::os::fd::FromRawFd;
    use std::os::unix::fs::OpenOptionsExt;
    use std::os::unix::process::CommandExt;
    let err = std::io::Error::last_os_error;
    let master = unsafe { libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC) };
    if master < 0 {
        return Err(err());
    }
    let master = unsafe { std::fs::File::from_raw_fd(master) };
    use std::os::fd::AsRawFd;
    let mut name = [0 as libc::c_char; 128];
    if unsafe { libc::grantpt(master.as_raw_fd()) != 0 || libc::unlockpt(master.as_raw_fd()) != 0 || libc::ptsname_r(master.as_raw_fd(), name.as_mut_ptr(), name.len()) != 0 } {
        return Err(err());
    }
    let path = unsafe { std::ffi::CStr::from_ptr(name.as_ptr()) }.to_string_lossy().into_owned();
    let slave = std::fs::OpenOptions::new().read(true).write(true).custom_flags(libc::O_NOCTTY).open(&path)?;
    // A size until the client gives its own.
    let ws = libc::winsize { ws_row: 24, ws_col: 80, ws_xpixel: 0, ws_ypixel: 0 };
    unsafe { libc::ioctl(master.as_raw_fd(), libc::TIOCSWINSZ, &ws) };
    cmd.stdin(slave.try_clone()?).stdout(slave.try_clone()?).stderr(slave);
    unsafe {
        cmd.pre_exec(|| {
            if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as _, 0) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    Ok(master)
}

/// The FIFO of a terminal's sizes, made anew in the container's /.kib (`dir`): read and write,
/// for no end when the node closes its side.
pub fn sizes(dir: &std::path::Path) -> Option<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    let path = dir.join("resize");
    let _ = std::fs::remove_file(&path);
    let c = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).ok()?;
    if unsafe { libc::mkfifo(c.as_ptr(), 0o600) } != 0 {
        return None;
    }
    std::fs::OpenOptions::new().read(true).write(true).custom_flags(libc::O_NOFOLLOW).open(&path).ok()
}

/// What goes to the command's terminal: this process's stdin (the FIFO of `stdin: true`, whose
/// end is an end of input, ^D, as a terminal has it) and the sizes the node writes in
/// `/.kib/resize` (`columns rows` a line).
pub fn on_terminal(master: &std::fs::File, sizes: Option<std::fs::File>) {
    use std::io::{BufRead, Read, Write};
    use std::os::fd::AsRawFd;
    let mut to = master.try_clone().expect("terminal");
    std::thread::spawn(move || {
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        let fifo = unsafe { libc::fstat(0, &mut st) } == 0 && st.st_mode & libc::S_IFMT == libc::S_IFIFO;
        let mut buf = [0u8; 8192];
        let mut input = std::io::stdin().lock();
        loop {
            match input.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if to.write_all(&buf[..n]).is_err() {
                        return;
                    }
                }
            }
        }
        if fifo {
            let _ = to.write_all(&[4]);
        }
    });
    let fd = master.as_raw_fd();
    let Some(sizes) = sizes else { return };
    let master = master.try_clone().expect("terminal");
    std::thread::spawn(move || {
        let _keep = master;
        for line in std::io::BufReader::new(sizes).lines() {
            let Ok(line) = line else { return };
            let mut n = line.split_whitespace().filter_map(|x| x.parse::<u16>().ok());
            if let (Some(cols), Some(rows)) = (n.next(), n.next()) {
                let ws = libc::winsize { ws_row: rows, ws_col: cols, ws_xpixel: 0, ws_ypixel: 0 };
                unsafe { libc::ioctl(fd, libc::TIOCSWINSZ, &ws) };
            }
        }
    });
}

/// One stream of the command into the log: each line as `time stream F text`, a line longer
/// than 16 KiB, or one the stream ends in, in parts (P); `eager` (a terminal), what is read
/// goes at once, the line it starts in parts (a prompt shows without its line's end).
fn relay(mut pipe: Box<dyn std::io::Read + Send>, stream: &str, eager: bool) {
    relay_into(&mut *pipe, stream, eager, || {
        let _one = LOG.lock().unwrap_or_else(|e| e.into_inner());
        Log { out: std::io::stdout().lock(), _one }
    });
}

/// The longest part of a line, and the most that is read at once.
const PART: usize = 16 << 10;
/// How much of the log's entries is gathered before it is written.
const GATHER: usize = 8 << 10;

/// `relay` into the log that `open` gives, asked for once per read that has entries and
/// let go after them: the entries of a read are written together, never one stream's
/// inside the other's (a command that writes much costs a write for many lines, not one a line).
fn relay_into<W: std::io::Write>(pipe: &mut dyn std::io::Read, stream: &str, eager: bool, mut open: impl FnMut() -> W) {
    let mut buf = vec![0u8; PART];
    // The start of a line whose end has not come yet.
    let mut pending: Vec<u8> = Vec::new();
    let mut entries = Entries::default();
    loop {
        let n = match pipe.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        let mut log: Option<W> = None;
        let mut rest = &buf[..n];
        while let Some(i) = rest.iter().position(|b| *b == b'\n') {
            entries.put(log.get_or_insert_with(&mut open), stream, true, &pending, &rest[..i]);
            pending.clear();
            rest = &rest[i + 1..];
        }
        pending.extend_from_slice(rest);
        if pending.len() >= PART || (eager && !pending.is_empty()) {
            entries.put(log.get_or_insert_with(&mut open), stream, false, &pending, b"");
            pending.clear();
        }
        if let Some(log) = &mut log {
            entries.flush(log);
        }
    }
    if !pending.is_empty() {
        let mut log = open();
        entries.put(&mut log, stream, false, &pending, b"");
        entries.flush(&mut log);
    }
}

/// Entries on their way to the log, gathered so that many short lines are one write. Their
/// times are as `util::now_micro` writes them, the date and time down to the second worked
/// out once a second.
#[derive(Default)]
struct Entries {
    gathered: Vec<u8>,
    second: u64,
    date: String,
}

impl Entries {
    /// One entry: `time stream F|P text`, the text in two pieces.
    fn put(&mut self, log: &mut impl std::io::Write, stream: &str, full: bool, a: &[u8], b: &[u8]) {
        use std::io::Write;
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
        if now.as_secs() != self.second || self.date.is_empty() {
            self.second = now.as_secs();
            self.date = crate::util::stamp(now.as_secs() as i64);
            self.date.pop(); // the Z, which comes after the microseconds
        }
        // The memory for them is taken once, and not outgrown: what does not fit is written first.
        let (text, head) = (a.len() + b.len(), self.date.len() + stream.len() + 16);
        if self.gathered.capacity() == 0 {
            self.gathered.reserve_exact(GATHER + head);
        }
        if self.gathered.len() + head + text.min(GATHER) > self.gathered.capacity() {
            self.flush(log);
        }
        let _ = write!(self.gathered, "{}.{:06}Z {stream} {} ", self.date, now.subsec_micros(), if full { 'F' } else { 'P' });
        if text < GATHER {
            self.gathered.extend_from_slice(a);
            self.gathered.extend_from_slice(b);
        } else {
            // A long line goes as it is, after its time; its end with what follows.
            self.flush(log);
            let _ = log.write_all(a);
            let _ = log.write_all(b);
        }
        self.gathered.push(b'\n');
    }

    fn flush(&mut self, log: &mut impl std::io::Write) {
        if !self.gathered.is_empty() {
            let _ = log.write_all(&self.gathered);
            self.gathered.clear();
        }
        let _ = log.flush();
    }
}

/// Whether the process already has exactly these supplementary groups (the runtime set them, as
/// it does from the bundle's additionalGids): then there is nothing to set, and a container whose
/// capabilities are dropped (no CAP_SETGID) must not fail on setting them again.
fn same_groups(want: &[libc::gid_t]) -> bool {
    let mut have = [0 as libc::gid_t; 256];
    let n = unsafe { libc::getgroups(have.len() as libc::c_int, have.as_mut_ptr()) };
    if n < 0 {
        return false;
    }
    let mut have: Vec<libc::gid_t> = have[..n as usize].to_vec();
    let mut want = want.to_vec();
    have.sort_unstable();
    have.dedup();
    want.sort_unstable();
    want.dedup();
    have == want
}
