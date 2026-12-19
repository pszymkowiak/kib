//! Signal names, as Kubernetes spells them (lifecycle.stopSignal, an image's STOPSIGNAL) and as
//! kib's annotations take them: SIGHUP, HUP, 1, SIGRTMIN+3. The real-time ones count from 34 and
//! up to 64, as Go's x/sys/unix numbers them (containerd's, moby's), not from libc's SIGRTMIN.

/// Linux's signal numbers (x86_64 and arm64 alike): a pod's signals are Linux's whatever the
/// host kib runs on (a control plane on macOS numbers its own differently: SIGUSR1 is 30 there).
pub mod nr {
    pub const SIGHUP: i32 = 1;
    pub const SIGINT: i32 = 2;
    pub const SIGQUIT: i32 = 3;
    pub const SIGILL: i32 = 4;
    pub const SIGTRAP: i32 = 5;
    pub const SIGABRT: i32 = 6;
    pub const SIGBUS: i32 = 7;
    pub const SIGFPE: i32 = 8;
    pub const SIGKILL: i32 = 9;
    pub const SIGUSR1: i32 = 10;
    pub const SIGSEGV: i32 = 11;
    pub const SIGUSR2: i32 = 12;
    pub const SIGPIPE: i32 = 13;
    pub const SIGALRM: i32 = 14;
    pub const SIGTERM: i32 = 15;
    pub const SIGSTKFLT: i32 = 16;
    pub const SIGCHLD: i32 = 17;
    pub const SIGCONT: i32 = 18;
    pub const SIGSTOP: i32 = 19;
    pub const SIGTSTP: i32 = 20;
    pub const SIGTTIN: i32 = 21;
    pub const SIGTTOU: i32 = 22;
    pub const SIGURG: i32 = 23;
    pub const SIGXCPU: i32 = 24;
    pub const SIGXFSZ: i32 = 25;
    pub const SIGVTALRM: i32 = 26;
    pub const SIGPROF: i32 = 27;
    pub const SIGWINCH: i32 = 28;
    pub const SIGIO: i32 = 29;
    pub const SIGPWR: i32 = 30;
    pub const SIGSYS: i32 = 31;
}

const NAMED: &[(&str, i32)] = &[
    ("SIGABRT", nr::SIGABRT), ("SIGALRM", nr::SIGALRM), ("SIGBUS", nr::SIGBUS), ("SIGCHLD", nr::SIGCHLD), ("SIGCLD", nr::SIGCHLD),
    ("SIGCONT", nr::SIGCONT), ("SIGFPE", nr::SIGFPE), ("SIGHUP", nr::SIGHUP), ("SIGILL", nr::SIGILL), ("SIGINT", nr::SIGINT),
    ("SIGIO", nr::SIGIO), ("SIGIOT", nr::SIGABRT), ("SIGKILL", nr::SIGKILL), ("SIGPIPE", nr::SIGPIPE), ("SIGPOLL", nr::SIGIO),
    ("SIGPROF", nr::SIGPROF), ("SIGPWR", nr::SIGPWR), ("SIGQUIT", nr::SIGQUIT), ("SIGSEGV", nr::SIGSEGV), ("SIGSTKFLT", nr::SIGSTKFLT),
    ("SIGSTOP", nr::SIGSTOP), ("SIGSYS", nr::SIGSYS), ("SIGTERM", nr::SIGTERM), ("SIGTRAP", nr::SIGTRAP), ("SIGTSTP", nr::SIGTSTP),
    ("SIGTTIN", nr::SIGTTIN), ("SIGTTOU", nr::SIGTTOU), ("SIGURG", nr::SIGURG), ("SIGUSR1", nr::SIGUSR1), ("SIGUSR2", nr::SIGUSR2),
    ("SIGVTALRM", nr::SIGVTALRM), ("SIGWINCH", nr::SIGWINCH), ("SIGXCPU", nr::SIGXCPU), ("SIGXFSZ", nr::SIGXFSZ),
];

pub const RTMIN: i32 = 34;
pub const RTMAX: i32 = 64;

/// The number of a signal: its name with or without SIG, any case, or its number.
pub fn number(name: &str) -> Option<i32> {
    let n = name.trim();
    if let Ok(v) = n.parse::<i32>() {
        return (1..=RTMAX).contains(&v).then_some(v);
    }
    let up = n.to_ascii_uppercase();
    let full = if up.starts_with("SIG") { up } else { format!("SIG{up}") };
    if let Some((_, v)) = NAMED.iter().find(|(k, _)| *k == full) {
        return Some(*v);
    }
    let rt = |base: i32, rest: &str| -> Option<i32> {
        let v = match rest.chars().next() {
            None => base,
            Some('+') => base + rest[1..].parse::<i32>().ok()?,
            Some('-') => base - rest[1..].parse::<i32>().ok()?,
            _ => return None,
        };
        (RTMIN..=RTMAX).contains(&v).then_some(v)
    };
    if let Some(rest) = full.strip_prefix("SIGRTMIN") {
        return rt(RTMIN, rest);
    }
    full.strip_prefix("SIGRTMAX").and_then(|rest| rt(RTMAX, rest))
}

/// A signal's name, as kubelet reports it: SIGTERM, SIGRTMIN+3.
pub fn name(sig: i32) -> String {
    // The first name of each number (SIGABRT before SIGIOT; SIGCHLD before SIGCLD).
    if let Some((k, _)) = NAMED.iter().find(|(_, v)| *v == sig) {
        return k.to_string();
    }
    match sig {
        RTMIN => "SIGRTMIN".into(),
        RTMAX => "SIGRTMAX".into(),
        s if (RTMIN..=RTMIN + 15).contains(&s) => format!("SIGRTMIN+{}", s - RTMIN),
        s if (RTMAX - 14..RTMAX).contains(&s) => format!("SIGRTMAX-{}", RTMAX - s),
        s => s.to_string(),
    }
}

/// The values lifecycle.stopSignal may take on Linux, as the API server lists them.
pub fn linux_stop_signals() -> Vec<String> {
    let mut out: Vec<String> = NAMED.iter().map(|(k, _)| k.to_string()).collect();
    out.push("SIGRTMIN".into());
    out.extend((1..=15).map(|i| format!("SIGRTMIN+{i}")));
    out.extend((1..=14).rev().map(|i| format!("SIGRTMAX-{i}")));
    out.push("SIGRTMAX".into());
    out.sort();
    out
}

/// The signals kib's init in a container passes on to its command (the others reach every
/// process of the container from outside, SIGKILL the init itself): those a program is sent,
/// not those of a fault of the init's own (SIGSEGV, SIGABRT, SIGXFSZ...), not SIGCHLD (the
/// init's), SIGPIPE (its writes) nor SIGCONT (which must reach whatever a SIGSTOP stopped).
/// 32 to 34 stay out: musl keeps them for itself and refuses a handler.
pub fn passed_on(sig: i32) -> bool {
    let own = matches!(sig, nr::SIGKILL | nr::SIGSTOP | nr::SIGCHLD | nr::SIGCONT | nr::SIGPIPE | nr::SIGSEGV | nr::SIGBUS | nr::SIGILL
        | nr::SIGFPE | nr::SIGTRAP | nr::SIGABRT | nr::SIGSYS | nr::SIGXCPU | nr::SIGXFSZ);
    (!own && (1..32).contains(&sig)) || (35..=RTMAX).contains(&sig)
}

/// The signal a container is stopped with, from the spec kib gives its init: its own
/// (lifecycle.stopSignal), else its image's STOPSIGNAL, else SIGTERM, as containerd has it.
pub fn stop_signal(spec: &serde_json::Value) -> i32 {
    [&spec["stopSignal"], &spec["image"]["StopSignal"]].iter().filter_map(|v| v.as_str()).find_map(number).unwrap_or(nr::SIGTERM)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_numbers_are_libc_s() {
        let libc_of = [libc::SIGHUP, libc::SIGINT, libc::SIGQUIT, libc::SIGILL, libc::SIGTRAP, libc::SIGABRT, libc::SIGBUS, libc::SIGFPE, libc::SIGKILL,
            libc::SIGUSR1, libc::SIGSEGV, libc::SIGUSR2, libc::SIGPIPE, libc::SIGALRM, libc::SIGTERM, libc::SIGSTKFLT, libc::SIGCHLD, libc::SIGCONT,
            libc::SIGSTOP, libc::SIGTSTP, libc::SIGTTIN, libc::SIGTTOU, libc::SIGURG, libc::SIGXCPU, libc::SIGXFSZ, libc::SIGVTALRM, libc::SIGPROF,
            libc::SIGWINCH, libc::SIGIO, libc::SIGPWR, libc::SIGSYS];
        let ours = [nr::SIGHUP, nr::SIGINT, nr::SIGQUIT, nr::SIGILL, nr::SIGTRAP, nr::SIGABRT, nr::SIGBUS, nr::SIGFPE, nr::SIGKILL, nr::SIGUSR1,
            nr::SIGSEGV, nr::SIGUSR2, nr::SIGPIPE, nr::SIGALRM, nr::SIGTERM, nr::SIGSTKFLT, nr::SIGCHLD, nr::SIGCONT, nr::SIGSTOP, nr::SIGTSTP,
            nr::SIGTTIN, nr::SIGTTOU, nr::SIGURG, nr::SIGXCPU, nr::SIGXFSZ, nr::SIGVTALRM, nr::SIGPROF, nr::SIGWINCH, nr::SIGIO, nr::SIGPWR, nr::SIGSYS];
        assert_eq!(ours, libc_of);
    }

    #[test]
    fn names_and_numbers() {
        assert_eq!(number("HUP"), Some(1));
        assert_eq!(number("sigusr1"), Some(nr::SIGUSR1));
        assert_eq!(number("SIGTERM"), Some(15));
        assert_eq!(number("9"), Some(9));
        assert_eq!(number("SIGRTMIN"), Some(34));
        assert_eq!(number("SIGRTMIN+3"), Some(37));
        assert_eq!(number("SIGRTMAX-1"), Some(63));
        assert_eq!(number("RTMAX"), Some(64));
        assert_eq!(number("SIGRTMIN+40"), None);
        assert_eq!(number("SIGFOO"), None);
        assert_eq!(number("0"), None);
        assert_eq!(name(15), "SIGTERM");
        assert_eq!(name(6), "SIGABRT");
        assert_eq!(name(37), "SIGRTMIN+3");
        assert_eq!(name(60), "SIGRTMAX-4");
        assert!(passed_on(nr::SIGHUP) && passed_on(nr::SIGWINCH) && passed_on(40));
        assert!(!passed_on(nr::SIGKILL) && !passed_on(nr::SIGSTOP) && !passed_on(34) && !passed_on(nr::SIGCHLD));
        use serde_json::json;
        assert_eq!(stop_signal(&json!({})), nr::SIGTERM);
        assert_eq!(stop_signal(&json!({"image": {"StopSignal": "SIGQUIT"}})), nr::SIGQUIT);
        assert_eq!(stop_signal(&json!({"image": {"StopSignal": "9"}})), nr::SIGKILL);
        assert_eq!(stop_signal(&json!({"image": {"StopSignal": "SIGNOPE"}})), nr::SIGTERM);
        assert_eq!(stop_signal(&json!({"stopSignal": "SIGUSR1", "image": {"StopSignal": "SIGQUIT"}})), nr::SIGUSR1);
        for n in linux_stop_signals() {
            assert!(number(&n).is_some(), "{n}");
        }
        assert_eq!(linux_stop_signals().len(), 34 + 1 + 15 + 14 + 1);
    }
}
