//! kib as PID 1 inside a pod's container. It starts the container's command
//! with the image's defaults, then gives its place to a small program (src/hold),
//! which passes signals on, reaps orphans, writes the log, and leaves the exit code in
//! /.kib/exit for the kib outside, even one restarted since.
//! A command that must be PID 1 itself it only sets up, then execs (crate::pid1).
use serde_json::Value;
use std::ffi::CString;
use std::os::fd::{AsRawFd, IntoRawFd, OwnedFd};
use std::path::Path;
use std::process::Command;

fn strings(v: &Value) -> Vec<String> {
    v.as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default()
}

/// The command and its arguments: the pod's, else the image's. As kubelet does, `$(NAME)` and `$$`
/// are expanded in the pod's only: the image's are the runtime's to read, and stay as they are.
pub fn argv(spec: &Value) -> Vec<String> {
    let image = &spec["image"];
    // Copied only for a command that may name one: every Service of the namespace has some.
    let named = ["command", "args"].iter().flat_map(|k| spec[*k].as_array().into_iter().flatten()).any(|a| a.as_str().is_some_and(|a| a.contains("$(")));
    let vars: Vec<(String, String)> = spec["env"].as_object().into_iter().flatten().filter(|_| named).map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string())).collect();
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

/// The small program's part that needs no system (src/hold).
#[cfg(test)]
#[path = "hold/relay.rs"]
mod relay;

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

    use super::relay::{Entries, Log, Relay, PART};

    /// A log in memory, how many writes made it, and the time.
    #[derive(Default)]
    struct Written(Vec<u8>, usize);
    impl Log for Written {
        fn write(&mut self, bytes: &[u8]) {
            self.0.extend_from_slice(bytes);
            self.1 += 1;
        }
        fn now(&mut self) -> (i64, u32) {
            let d = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
            (d.as_secs() as i64, d.subsec_micros())
        }
    }

    /// A stream to its end, read by `sizes`, over and over.
    fn relayed(mut data: &[u8], sizes: &[usize], eager: bool) -> Written {
        let (mut relay, mut entries, mut log) = (Box::new(Relay::new()), Box::new(Entries::new()), Written::default());
        for size in sizes.iter().cycle() {
            let (read, rest) = data.split_at((*size).min(data.len()));
            if read.is_empty() {
                break;
            }
            relay.take(read, false, eager, &mut entries, &mut log);
            // After each read, whole entries.
            assert!(log.0.is_empty() || log.0.ends_with(b"\n"));
            data = rest;
        }
        relay.end(false, &mut entries, &mut log);
        log
    }

    /// The entries the log must get for reads of `sizes` over `data`, without their times: a
    /// line ends an entry (F); 16 KiB without one, or the stream's end, make a part (P).
    fn expected(mut data: &[u8], sizes: &[usize]) -> Vec<(bool, Vec<u8>)> {
        let (mut out, mut pending) = (Vec::new(), Vec::new());
        for size in sizes.iter().cycle() {
            let (read, rest) = data.split_at((*size).min(data.len()));
            if read.is_empty() {
                break;
            }
            data = rest;
            pending.extend_from_slice(read);
            while let Some(i) = pending.iter().position(|b| *b == b'\n') {
                out.push((true, pending[..i].to_vec()));
                pending.drain(..=i);
            }
            if pending.len() >= PART {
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
        let data = b"/ # ls\r\nbin  etc\r\n/ # ";
        let log = relayed(data, &[4, 6, 100], true).0;
        let tags: Vec<(u8, Vec<u8>)> = log.split_inclusive(|b| *b == b'\n').map(|l| (l[35], l[37..l.len() - 1].to_vec())).collect();
        assert_eq!(tags, [(b'P', b"/ # ".to_vec()), (b'F', b"ls\r".to_vec()), (b'P', b"bi".to_vec()), (b'F', b"n  etc\r".to_vec()), (b'P', b"/ # ".to_vec())]);
        assert!(crate::util::log_text(&log) == data);
    }

    #[test]
    fn output_becomes_log_entries() {
        // Short lines, empty ones, one of 40 KiB, some about as long as what is gathered or read
        // at once, and an end without a newline.
        let mut data = b"one\ntwo\n\n\nthree".to_vec();
        data.extend(std::iter::repeat(b'x').take(40 << 10));
        data.extend_from_slice(b"\nfour\n");
        for long in [PART, PART - 1, PART / 2 + 1, PART / 2, PART / 2 - 1, PART / 2 - 40] {
            data.extend(std::iter::repeat(b'y').take(long));
            data.extend_from_slice(b"\n");
        }
        data.extend((0..3000).flat_map(|i| format!("line {i}\n").into_bytes()));
        data.extend_from_slice(b"the end");
        for sizes in [&[PART][..], &[1], &[7, 1, 4096, 16384, 3], &[16383, 1, 16384, 2], &[5000]] {
            let Written(log, writes) = relayed(&data, sizes, false);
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
            if sizes == [PART] {
                assert!(writes * 50 < got.len(), "{writes} writes for {} entries", got.len());
            }
        }
    }

    /// What a shell script leaves as the command of the program that stays (src/hold), which takes
    /// the place of the shell that started it as it does the init's: the log, the exit code as
    /// written, and the program's own. `meanwhile` is given its PID.
    fn held(test: &str, script: &str, meanwhile: impl FnOnce(i32, &std::path::Path)) -> (String, String, i32) {
        held_after(test, || Ok(()), script, meanwhile)
    }

    /// The same, `setup` run first in what becomes the program.
    fn held_after(test: &str, setup: fn() -> std::io::Result<()>, script: &str, meanwhile: impl FnOnce(i32, &std::path::Path)) -> (String, String, i32) {
        use std::os::unix::{fs::PermissionsExt, process::CommandExt};
        let d = std::env::temp_dir().join(format!("kib-hold-{test}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join("hold"), crate::rt::HOLD).unwrap();
        std::fs::set_permissions(d.join("hold"), std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::write(d.join("script"), script).unwrap();
        // The exit code's file is made anew: what a link there leads to is left as it is.
        std::fs::write(d.join("else"), "mine").unwrap();
        std::os::unix::fs::symlink("else", d.join("exit")).unwrap();
        let passed_on = 1 << (libc::SIGTERM - 1) | 1 << (libc::SIGUSR1 - 1);
        let start = format!("mkfifo out err; sh script > out 2> err & exec 5< out 6< err; exec ./hold '' $! {} {passed_on} 0 5 6 -1 -1 exit", libc::SIGUSR2);
        let mut sh = std::process::Command::new("sh");
        unsafe { sh.pre_exec(setup) };
        let mut child = sh.args(["-c", &start]).current_dir(&d).stdin(std::process::Stdio::null())
            .stdout(std::fs::File::create(d.join("log")).unwrap()).spawn().unwrap();
        meanwhile(child.id() as i32, &d);
        let code = child.wait().unwrap().code().unwrap();
        let read = |f: &str| std::fs::read_to_string(d.join(f)).unwrap();
        let out = (read("log"), read("exit"), code);
        assert_eq!(read("else"), "mine");
        let _ = std::fs::remove_dir_all(&d);
        out
    }

    /// A log's streams, tags and texts, in the order of their streams.
    fn said(log: &str) -> Vec<&str> {
        let mut l: Vec<&str> = log.lines().map(|l| &l[28..]).collect();
        l.sort_by_key(|l| l.starts_with("stdout"));
        l
    }

    fn until(what: &str, done: impl Fn() -> bool) {
        let begun = std::time::Instant::now();
        while !done() {
            assert!(begun.elapsed().as_secs() < 20, "{what}");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    #[test]
    fn a_commands_output_and_exit_code_are_kept() {
        let (log, exit, code) = held("exit", "echo out; echo err >&2; printf end; exit 7", |_, _| {});
        assert_eq!(said(&log), ["stderr F err", "stdout F out", "stdout P end"]);
        assert_eq!((exit.as_str(), code), ("7", 7));
        // Ended by a signal: 128 and it.
        assert_eq!(held("killed", "kill -9 $$", |_, _| {}), (String::new(), "137".into(), 137));
        // More than its buffers, all there.
        let (log, exit, _) = held("much", "i=0; while [ $i -lt 20000 ]; do echo \"line $i of the output\"; i=$((i+1)); done; exit 100", |_, _| {});
        assert_eq!((log.lines().count(), exit.as_str()), (20000, "100"));
        assert!(log.lines().enumerate().all(|(i, l)| l[28..] == format!("stdout F line {i} of the output")));
    }

    #[test]
    fn signals_reach_the_command_and_orphans_are_reaped() {
        // SIGTERM is the container's stop signal for the command, here SIGUSR2; the others are themselves.
        let script = "trap 'echo one' USR1; trap 'echo stop; exit 3' USR2; trap 'echo term' TERM; echo > ready; while :; do sleep 0.02; done";
        let (log, exit, code) = held("signals", script, |pid, d| {
            until("the command is ready", || d.join("ready").exists());
            unsafe { libc::kill(pid, libc::SIGUSR1) };
            until("the signal is passed on", || std::fs::read_to_string(d.join("log")).unwrap().contains("one"));
            unsafe { libc::kill(pid, libc::SIGTERM) };
        });
        assert_eq!(said(&log), ["stdout F one", "stdout F stop"]);
        assert_eq!((exit.as_str(), code), ("3", 3));
        // Nor is one missed while there is always more of its output to read: it comes before the end of it.
        let script = "yes again | head -n 3000000 & trap 'kill $!; echo; echo stop; exit 3' USR2; wait";
        let (log, exit, _) = held("flood", script, |pid, d| {
            until("its output flows", || std::fs::metadata(d.join("log")).is_ok_and(|m| m.len() > 1 << 20));
            unsafe { libc::kill(pid, libc::SIGTERM) };
        });
        assert!(log.contains("stdout F stop\n") && log.lines().count() < 3_000_000, "{} lines", log.lines().count());
        assert_eq!(exit, "3");
        // What the command left running holds its output open: the exit is known all the same, and soon.
        let begun = std::time::Instant::now();
        let (log, exit, _) = held("left", "sleep 5 & echo done; exit 4", |_, _| {});
        assert_eq!((said(&log), exit.as_str()), (vec!["stdout F done"], "4"));
        assert!(begun.elapsed().as_secs() < 4);
    }

    /// In a container whose seccomp profile, the user's own, knows `poll` and not `ppoll`.
    #[cfg(target_arch = "x86_64")]
    #[test]
    fn it_does_without_ppoll() {
        fn refused() -> std::io::Result<()> {
            let op = |code: u32, jt, k| libc::sock_filter { code: code as u16, jt, jf: 0, k };
            let number = op(libc::BPF_LD | libc::BPF_W | libc::BPF_ABS, 0, 0);
            let is_ppoll = libc::sock_filter { jf: 1, ..op(libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K, 0, libc::SYS_ppoll as u32) };
            let end = |with: u32| op(libc::BPF_RET | libc::BPF_K, 0, with);
            let mut filter = [number, is_ppoll, end(libc::SECCOMP_RET_ERRNO | libc::EPERM as u32), end(libc::SECCOMP_RET_ALLOW)];
            let program = libc::sock_fprog { len: filter.len() as u16, filter: filter.as_mut_ptr() };
            let set = unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) == 0 && libc::prctl(libc::PR_SET_SECCOMP, libc::SECCOMP_MODE_FILTER, &program) == 0 };
            if set { Ok(()) } else { Err(std::io::Error::last_os_error()) }
        }
        let script = "trap 'echo stop; exit 3' USR2; echo > ready; while :; do sleep 0.02; done";
        let (log, exit, code) = held_after("no-ppoll", refused, script, |pid, d| {
            until("the command is ready", || d.join("ready").exists());
            unsafe { libc::kill(pid, libc::SIGTERM) };
        });
        assert_eq!((said(&log), exit.as_str(), code), (vec!["stdout F stop"], "3", 3));
    }

    #[test]
    fn it_takes_little_memory() {
        // Run for every container: none of what a program of the standard library takes at its start.
        held("memory", "echo; while [ ! -e over ]; do sleep 0.02; done", |pid, d| {
            until("it writes", || std::fs::metadata(d.join("log")).unwrap().len() > 0);
            let rollup = std::fs::read_to_string(format!("/proc/{pid}/smaps_rollup")).unwrap();
            let kib = |k: &str| rollup.lines().find_map(|l| l.strip_prefix(k)).unwrap().trim().trim_end_matches(" kB").parse::<u32>().unwrap();
            let anonymous = kib("Anonymous:");
            // Nor does it show what it was given to do.
            assert_eq!(std::fs::read_to_string(format!("/proc/{pid}/cmdline")).unwrap().trim_end_matches('\0'), "./hold");
            std::fs::write(d.join("over"), "").unwrap();
            // Built for the tests with a C library that is loaded, that one's own comes on top.
            assert!(anonymous < if cfg!(target_env = "musl") { 100 } else { 200 }, "{anonymous} KiB");
        });
    }

    #[test]
    fn direct_start_runs_the_command_without_kib() {
        use std::os::unix::fs::PermissionsExt;
        let d = std::env::temp_dir().join(format!("kib-hold-direct-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let hold = d.join("hold");
        std::fs::write(&hold, crate::rt::HOLD).unwrap();
        std::fs::set_permissions(&hold, std::fs::Permissions::from_mode(0o755)).unwrap();
        let passed = super::passed_on();
        let script = "trap 'echo got-usr1' USR1; trap 'echo stopped; exit 9' USR2; echo out; echo err >&2; echo > ready; while :; do sleep 0.02; done";
        let mut child = std::process::Command::new(&hold)
            .args(["-r", &libc::SIGUSR2.to_string(), &passed.to_string(), "0", "exit", "sh", "-c", script])
            .current_dir(&d).stdin(std::process::Stdio::null())
            .stdout(std::fs::File::create(d.join("log")).unwrap()).spawn().unwrap();
        let pid = child.id() as i32;
        until("direct command ready", || d.join("ready").exists());
        // Command line is hidden down to argv[0] alone.
        let cmdline = std::fs::read_to_string(format!("/proc/{pid}/cmdline")).unwrap();
        assert_eq!(cmdline.trim_end_matches('\0'), hold.to_string_lossy());
        unsafe { libc::kill(pid, libc::SIGUSR1) };
        until("USR1 passed on", || std::fs::read_to_string(d.join("log")).unwrap().contains("got-usr1"));
        unsafe { libc::kill(pid, libc::SIGTERM) };
        let code = child.wait().unwrap().code().unwrap();
        assert_eq!((code, std::fs::read_to_string(d.join("exit")).unwrap().as_str()), (9, "9"));
        assert_eq!(said(&std::fs::read_to_string(d.join("log")).unwrap()), ["stderr F err", "stdout F out", "stdout F got-usr1", "stdout F stopped"]);
        // pid1 mode (stop == 0): execs the command in place.
        let out = std::process::Command::new(&hold).args(["-r", "0", "0", "0", "exit", "sh", "-c", "echo pid1-ok; exit 5"]).output().unwrap();
        assert_eq!((out.status.code(), String::from_utf8_lossy(&out.stdout).as_ref()), (Some(5), "pid1-ok\n"));
        // Missing command: exit 127 recorded in exit file and log.
        let st = std::process::Command::new(&hold)
            .args(["-r", &libc::SIGTERM.to_string(), &passed.to_string(), "0", "exit127", "/no/such/program"])
            .current_dir(&d).stdin(std::process::Stdio::null())
            .stdout(std::fs::File::create(d.join("log127")).unwrap()).status().unwrap();
        assert_eq!((st.code(), std::fs::read_to_string(d.join("exit127")).unwrap().as_str()), (Some(127), "127"));
        assert!(std::fs::read_to_string(d.join("log127")).unwrap().contains("cannot run /no/such/program: No such file or directory\n"));
        let _ = std::fs::remove_dir_all(&d);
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
    // PID 1 of a namespace gets only the signals it handles: every one a program may be sent
    // (kib.io/signal, kubectl's users), passed on to the command. Not the checkpoint's own
    // signal: kib sends it only to an init that handles it, which must never mean the command.
    let passed_on = passed_on();
    // What comes from now on waits for the program that takes them: not for the command, which
    // must not find them blocked.
    let before = blocked(passed_on | 1 << (park_signal() - 1));
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            cmd.pre_exec(move || match libc::sigprocmask(libc::SIG_SETMASK, &before, std::ptr::null_mut()) {
                0 => Ok(()),
                _ => Err(std::io::Error::last_os_error()),
            })
        };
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
    let mut child = match spawned {
        Ok(child) => child,
        Err(x) => {
            eprintln!("kib-init: cannot run {argv:?}: {x}");
            exit(127)
        }
    };
    let command = child.id() as i32;
    let (output, sizes) = match terminal {
        Some(master) => (Output::Terminal(master), sizes(Path::new("/.kib"))),
        None => (Output::Pipes(child.stdout.take().expect("piped").into(), child.stderr.take().expect("piped").into()), None),
    };
    let x = Hold { program: Path::new(HOLD), name: ["/.kib/init", ""], command, stop: crate::sig::stop_signal(&spec), passed_on, park: park_signal(), output, sizes, exit: Path::new("/.kib/exit") }.exec();
    eprintln!("kib-init: {HOLD}: {x}");
    unsafe { libc::kill(command, libc::SIGKILL) };
    exit(127)
}

/// Blocks the signals of the set, a bit each; what was blocked before.
fn blocked(set: u64) -> libc::sigset_t {
    unsafe {
        let (mut ours, mut before): (libc::sigset_t, libc::sigset_t) = (std::mem::zeroed(), std::mem::zeroed());
        libc::sigemptyset(&mut ours);
        for sig in (1..=64).filter(|s| set >> (s - 1) & 1 == 1) {
            libc::sigaddset(&mut ours, sig);
        }
        libc::sigprocmask(libc::SIG_BLOCK, &ours, &mut before);
        before
    }
}

/// Where the program that stays while the command runs is, in a container (src/hold).
pub const HOLD: &str = "/.kib/hold";

/// Where a command's output comes from: its stdout and its stderr, or its terminal's other side.
pub enum Output {
    Pipes(OwnedFd, OwnedFd),
    Terminal(std::fs::File),
}

/// What the program that stays while a command runs (src/hold) is to do.
pub struct Hold<'a> {
    pub program: &'a Path,
    /// Its first two arguments, by which it is known from outside.
    pub name: [&'a str; 2],
    /// The command's PID, a child of this process.
    pub command: i32,
    /// The signal it is stopped with, when kib sends SIGTERM. 0: this process's end is not the
    /// command's, nor are signals passed on.
    pub stop: i32,
    /// The signals passed on, a bit each.
    pub passed_on: u64,
    /// The one kib has it let go of the log with; 0: none.
    pub park: i32,
    pub output: Output,
    /// The FIFO of the terminal's sizes.
    pub sizes: Option<std::fs::File>,
    /// Where the exit code goes.
    pub exit: &'a Path,
}

impl Hold<'_> {
    /// Gives this process's place to it: returns only when that fails. Its output is the log, its
    /// stdin the terminal's input.
    pub fn exec(self) -> std::io::Error {
        let kept = |fd: OwnedFd| -> i32 {
            let fd = fd.into_raw_fd();
            unsafe { libc::fcntl(fd, libc::F_SETFD, 0) };
            fd
        };
        let [stdout, stderr, terminal] = match self.output {
            Output::Pipes(out, err) => [kept(out), kept(err), -1],
            Output::Terminal(master) => {
                let master = kept(master.into());
                [master, -1, master]
            }
        };
        let sizes = self.sizes.map_or(-1, |f| kept(f.into()));
        let numbers = [self.command as i64, self.stop as i64, self.passed_on as i64, self.park as i64, stdout as i64, stderr as i64, terminal as i64, sizes as i64];
        let args = self.name.iter().map(|a| a.to_string()).chain(numbers.iter().map(|n| n.to_string())).map(String::into_bytes)
            .chain([self.exit.as_os_str().as_encoded_bytes().to_vec()]);
        let Ok(args) = args.map(CString::new).collect::<Result<Vec<_>, _>>() else { return std::io::ErrorKind::InvalidInput.into() };
        let Ok(program) = CString::new(self.program.as_os_str().as_encoded_bytes()) else { return std::io::ErrorKind::InvalidInput.into() };
        let argv: Vec<*const libc::c_char> = args.iter().map(|a| a.as_ptr()).chain([std::ptr::null()]).collect();
        // Not Command's exec, which unblocks the signals first.
        unsafe { libc::execv(program.as_ptr(), argv.as_ptr()) };
        std::io::Error::last_os_error()
    }
}

/// The signal kib sends to have the init let go of the node's files for a checkpoint, and
/// again to give its log back (crate::checkpoint).
pub fn park_signal() -> libc::c_int {
    libc::SIGRTMIN() + 6
}

/// The bitmask of signals a container's init passes on to its command.
pub fn passed_on() -> u64 {
    (1..=crate::sig::RTMAX).filter(|s| crate::sig::passed_on(*s) && *s != park_signal()).fold(0u64, |set, s| set | 1 << (s - 1))
}

/// The socket kib listens on meanwhile, in the container's /.kib.
pub const PARK_SOCKET: &str = "ckpt.sock";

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
