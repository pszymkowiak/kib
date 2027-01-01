//! `kib tui`: a terminal view of a cluster (kib or any Kubernetes) and its everyday actions,
//! without a terminal library: raw mode by termios, the screen drawn with ANSI sequences.
//!
//! Tabs: 1 Nodes, 2 Pods, 3 Deployments, 4 Services, 5 Events (Tab and ←/→ move between them).
//! ↑/↓ select, n filter by namespace, l a pod's logs, s scale a Deployment, d delete, q quit.
use crate::client::{self, Api};
use crate::util;
use serde_json::{json, Value};
#[cfg(unix)]
use std::io::Read;
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How the TUI reaches the API: a kubeconfig through `kubectl config view`, or flags.
pub fn connect(kubeconfig: Option<String>, server: Option<String>, token: Option<String>, ca_file: Option<String>) -> Result<Api, String> {
    if let Some(server) = server {
        let base = client::Url::parse(&server).map_err(|e| e.to_string())?;
        let tls = if base.tls { Some(client::tls_config(ca_file.as_deref()).map_err(|e| e.to_string())?) } else { None };
        return Ok(Api { base, token, tls });
    }
    // The kubeconfig, resolved by kubectl into JSON: no YAML parser in kib.
    let mut cmd = std::process::Command::new("kubectl");
    cmd.args(["config", "view", "--raw", "--minify", "-o", "json"]);
    if let Some(k) = &kubeconfig {
        cmd.env("KUBECONFIG", k);
    }
    let out = cmd.output().map_err(|e| format!("kubectl config view: {e} (give --server, --token-file and --ca-file instead)"))?;
    if !out.status.success() {
        return Err(format!("kubectl config view: {}", String::from_utf8_lossy(&out.stderr).trim()));
    }
    let cfg: Value = serde_json::from_slice(&out.stdout).map_err(|e| e.to_string())?;
    let cluster = &cfg["clusters"][0]["cluster"];
    let user = &cfg["users"][0]["user"];
    let base = client::Url::parse(cluster["server"].as_str().unwrap_or("")).map_err(|e| e.to_string())?;
    let pem = |data: &Value, file: &Value| -> Vec<u8> {
        data.as_str().and_then(util::unb64).or_else(|| file.as_str().and_then(|f| std::fs::read(f).ok())).unwrap_or_default()
    };
    let tls = if base.tls {
        let ca = pem(&cluster["certificate-authority-data"], &cluster["certificate-authority"]);
        let cert = pem(&user["client-certificate-data"], &user["client-certificate"]);
        let key = pem(&user["client-key-data"], &user["client-key"]);
        Some(client::tls_from_pem(&ca, &cert, &key, cluster["insecure-skip-tls-verify"] == true).map_err(|e| e.to_string())?)
    } else {
        None
    };
    let token = user["token"].as_str().map(String::from)
        .or_else(|| user["tokenFile"].as_str().and_then(|f| std::fs::read_to_string(f).ok()).map(|t| t.trim().to_string()));
    Ok(Api { base, token, tls })
}

#[derive(Clone, Copy, PartialEq)]
enum Tab {
    Nodes,
    Pods,
    Deployments,
    Services,
    Events,
}

const TABS: [(Tab, &str); 5] = [(Tab::Nodes, "Nodes"), (Tab::Pods, "Pods"), (Tab::Deployments, "Deployments"), (Tab::Services, "Services"), (Tab::Events, "Events")];

impl Tab {
    fn path(self, ns: &str) -> String {
        let at = |base: &str, res: &str| if ns.is_empty() { format!("{base}/{res}") } else { format!("{base}/namespaces/{ns}/{res}") };
        match self {
            Tab::Nodes => "/api/v1/nodes".into(),
            Tab::Pods => at("/api/v1", "pods"),
            Tab::Deployments => at("/apis/apps/v1", "deployments"),
            Tab::Services => at("/api/v1", "services"),
            Tab::Events => at("/api/v1", "events"),
        }
    }

    fn header(self) -> &'static [&'static str] {
        match self {
            Tab::Nodes => &["NAME", "STATUS", "ROLES", "VERSION", "INTERNAL-IP", "AGE"],
            Tab::Pods => &["NAMESPACE", "NAME", "READY", "STATUS", "RESTARTS", "NODE", "IP", "AGE"],
            Tab::Deployments => &["NAMESPACE", "NAME", "READY", "UP-TO-DATE", "AVAILABLE", "AGE"],
            Tab::Services => &["NAMESPACE", "NAME", "TYPE", "CLUSTER-IP", "PORTS", "AGE"],
            Tab::Events => &["NAMESPACE", "LAST SEEN", "TYPE", "REASON", "OBJECT", "MESSAGE"],
        }
    }
}

fn s(v: &Value) -> &str {
    v.as_str().unwrap_or("")
}

/// The table rows of a list, and each row's (namespace, name).
fn rows(tab: Tab, list: &Value) -> Vec<(Vec<String>, String, String)> {
    let mut out = Vec::new();
    for o in list["items"].as_array().into_iter().flatten() {
        let m = &o["metadata"];
        let (ns, name) = (s(&m["namespace"]).to_string(), s(&m["name"]).to_string());
        let age = util::age(s(&m["creationTimestamp"]));
        let cells: Vec<String> = match tab {
            Tab::Nodes => {
                let ready = o["status"]["conditions"].as_array().into_iter().flatten().find(|c| c["type"] == "Ready").map_or("Unknown", |c| if c["status"] == "True" { "Ready" } else { "NotReady" });
                let roles: Vec<&str> = m["labels"].as_object().into_iter().flatten().filter_map(|(k, _)| k.strip_prefix("node-role.kubernetes.io/")).collect();
                let ip = o["status"]["addresses"].as_array().into_iter().flatten().find(|a| a["type"] == "InternalIP").map_or("", |a| s(&a["address"]));
                vec![name.clone(), ready.into(), if roles.is_empty() { "<none>".into() } else { roles.join(",") }, s(&o["status"]["nodeInfo"]["kubeletVersion"]).into(), ip.into(), age]
            }
            Tab::Pods => {
                let cs = o["status"]["containerStatuses"].as_array().cloned().unwrap_or_default();
                let ready = cs.iter().filter(|c| c["ready"] == true).count();
                let total = o["spec"]["containers"].as_array().map_or(0, Vec::len);
                let restarts: i64 = cs.iter().map(|c| c["restartCount"].as_i64().unwrap_or(0)).sum();
                let waiting = cs.iter().find_map(|c| c["state"]["waiting"]["reason"].as_str()).or_else(|| cs.iter().find_map(|c| c["state"]["terminated"]["reason"].as_str()));
                let status = if !m["deletionTimestamp"].is_null() { "Terminating" } else { waiting.unwrap_or(s(&o["status"]["phase"])) };
                vec![ns.clone(), name.clone(), format!("{ready}/{total}"), status.into(), restarts.to_string(), s(&o["spec"]["nodeName"]).into(), s(&o["status"]["podIP"]).into(), age]
            }
            Tab::Deployments => {
                let st = &o["status"];
                vec![ns.clone(), name.clone(), format!("{}/{}", st["readyReplicas"].as_i64().unwrap_or(0), o["spec"]["replicas"].as_i64().unwrap_or(1)),
                    st["updatedReplicas"].as_i64().unwrap_or(0).to_string(), st["availableReplicas"].as_i64().unwrap_or(0).to_string(), age]
            }
            Tab::Services => {
                let ports: Vec<String> = o["spec"]["ports"].as_array().into_iter().flatten().map(|p| {
                    let node = p["nodePort"].as_i64().map(|n| format!(":{n}")).unwrap_or_default();
                    format!("{}{node}/{}", p["port"], p["protocol"].as_str().unwrap_or("TCP"))
                }).collect();
                vec![ns.clone(), name.clone(), s(&o["spec"]["type"]).into(), o["spec"]["clusterIP"].as_str().unwrap_or("None").into(), ports.join(","), age]
            }
            Tab::Events => {
                let seen = o["lastTimestamp"].as_str().or(o["eventTime"].as_str()).map(util::age).unwrap_or(age);
                let obj = format!("{}/{}", s(&o["involvedObject"]["kind"]).to_lowercase(), s(&o["involvedObject"]["name"]));
                vec![ns.clone(), seen, s(&o["type"]).into(), s(&o["reason"]).into(), obj, s(&o["message"]).replace('\n', " ")]
            }
        };
        out.push((cells, ns, name));
    }
    out
}

/// Green, yellow or red for a status word, as people read them.
fn colour(cell: &str) -> &'static str {
    match cell {
        "Running" | "Ready" | "Succeeded" | "Completed" | "Normal" => "\x1b[32m",
        "Pending" | "ContainerCreating" | "PodInitializing" | "Terminating" | "Unknown" => "\x1b[33m",
        "Failed" | "Error" | "CrashLoopBackOff" | "ErrImagePull" | "ImagePullBackOff" | "NotReady" | "Warning" | "OOMKilled" => "\x1b[31m",
        _ => "",
    }
}

#[cfg(unix)]
struct Term {
    saved: libc::termios,
}

#[cfg(unix)]
impl Term {
    fn raw() -> Result<Term, String> {
        let mut t: libc::termios = unsafe { std::mem::zeroed() };
        if unsafe { libc::tcgetattr(0, &mut t) } != 0 {
            return Err("kib tui needs a terminal".into());
        }
        let saved = t;
        unsafe { libc::cfmakeraw(&mut t) };
        unsafe { libc::tcsetattr(0, libc::TCSANOW, &t) };
        print!("\x1b[?1049h\x1b[?25l");
        let _ = std::io::stdout().flush();
        Ok(Term { saved })
    }

    fn size() -> (usize, usize) {
        let mut w: libc::winsize = unsafe { std::mem::zeroed() };
        unsafe { libc::ioctl(1, libc::TIOCGWINSZ, &mut w) };
        (w.ws_col.max(40) as usize, w.ws_row.max(10) as usize)
    }
}

#[cfg(unix)]
impl Drop for Term {
    fn drop(&mut self) {
        unsafe { libc::tcsetattr(0, libc::TCSANOW, &self.saved) };
        print!("\x1b[?25h\x1b[?1049l");
        let _ = std::io::stdout().flush();
    }
}

#[cfg(windows)]
mod wincon {
    pub const STD_INPUT_HANDLE: u32 = (-10i32) as u32;
    pub const STD_OUTPUT_HANDLE: u32 = (-11i32) as u32;
    pub const ENABLE_VIRTUAL_TERMINAL_PROCESSING: u32 = 0x0004;
    pub const ENABLE_PROCESSED_OUTPUT: u32 = 0x0001;
    pub const ENABLE_LINE_INPUT: u32 = 0x0002;
    pub const ENABLE_ECHO_INPUT: u32 = 0x0004;
    pub const ENABLE_PROCESSED_INPUT: u32 = 0x0001;
    pub const KEY_EVENT: u16 = 0x0001;
    pub const WAIT_OBJECT_0: u32 = 0;

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct Coord {
        pub x: i16,
        pub y: i16,
    }
    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct SmallRect {
        pub left: i16,
        pub top: i16,
        pub right: i16,
        pub bottom: i16,
    }
    #[repr(C)]
    pub struct ConsoleScreenBufferInfo {
        pub size: Coord,
        pub cursor: Coord,
        pub attrs: u16,
        pub window: SmallRect,
        pub max_size: Coord,
    }
    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct KeyEventRecord {
        pub key_down: i32,
        pub repeat_count: u16,
        pub vk: u16,
        pub scan: u16,
        pub unicode: u16,
        pub state: u32,
    }
    #[repr(C)]
    pub struct InputRecord {
        pub event_type: u16,
        pub _pad: u16,
        pub event: [u32; 4],
    }

    #[link(name = "kernel32")]
    extern "system" {
        pub fn GetStdHandle(id: u32) -> isize;
        pub fn GetConsoleMode(h: isize, mode: *mut u32) -> i32;
        pub fn SetConsoleMode(h: isize, mode: u32) -> i32;
        pub fn GetConsoleScreenBufferInfo(h: isize, info: *mut ConsoleScreenBufferInfo) -> i32;
        pub fn WaitForSingleObject(h: isize, ms: u32) -> u32;
        pub fn ReadConsoleInputW(h: isize, buf: *mut InputRecord, len: u32, read: *mut u32) -> i32;
    }
}

#[cfg(windows)]
struct Term {
    stdin: isize,
    stdout: isize,
    in_mode: u32,
    out_mode: u32,
}

#[cfg(windows)]
impl Term {
    fn raw() -> Result<Term, String> {
        let stdin = unsafe { wincon::GetStdHandle(wincon::STD_INPUT_HANDLE) };
        let stdout = unsafe { wincon::GetStdHandle(wincon::STD_OUTPUT_HANDLE) };
        let (mut in_mode, mut out_mode) = (0u32, 0u32);
        if unsafe { wincon::GetConsoleMode(stdin, &mut in_mode) == 0 || wincon::GetConsoleMode(stdout, &mut out_mode) == 0 } {
            return Err("kib tui needs a terminal".into());
        }
        let raw_in = in_mode & !(wincon::ENABLE_LINE_INPUT | wincon::ENABLE_ECHO_INPUT | wincon::ENABLE_PROCESSED_INPUT);
        let vt_out = out_mode | wincon::ENABLE_PROCESSED_OUTPUT | wincon::ENABLE_VIRTUAL_TERMINAL_PROCESSING;
        unsafe {
            wincon::SetConsoleMode(stdin, raw_in);
            wincon::SetConsoleMode(stdout, vt_out);
        }
        print!("\x1b[?1049h\x1b[?25l");
        let _ = std::io::stdout().flush();
        Ok(Term { stdin, stdout, in_mode, out_mode })
    }

    fn size() -> (usize, usize) {
        let stdout = unsafe { wincon::GetStdHandle(wincon::STD_OUTPUT_HANDLE) };
        let mut info: wincon::ConsoleScreenBufferInfo = unsafe { std::mem::zeroed() };
        if unsafe { wincon::GetConsoleScreenBufferInfo(stdout, &mut info) } != 0 {
            let cols = (info.window.right - info.window.left + 1).max(40) as usize;
            let rows = (info.window.bottom - info.window.top + 1).max(10) as usize;
            return (cols, rows);
        }
        (80, 24)
    }
}

#[cfg(windows)]
impl Drop for Term {
    fn drop(&mut self) {
        print!("\x1b[?25h\x1b[?1049l");
        let _ = std::io::stdout().flush();
        unsafe {
            wincon::SetConsoleMode(self.stdin, self.in_mode);
            wincon::SetConsoleMode(self.stdout, self.out_mode);
        }
    }
}

enum Key {
    Char(char),
    Up,
    Down,
    Left,
    Right,
    Enter,
    Esc,
    Backspace,
}

/// A key within `wait`, if one was pressed.
#[cfg(unix)]
fn key(wait: Duration) -> Option<Key> {
    let mut p = libc::pollfd { fd: 0, events: libc::POLLIN, revents: 0 };
    if unsafe { libc::poll(&mut p, 1, wait.as_millis() as i32) } <= 0 {
        return None;
    }
    let mut b = [0u8; 8];
    let n = std::io::stdin().read(&mut b).ok()?;
    Some(match &b[..n] {
        [0x1b, b'[', b'A', ..] => Key::Up,
        [0x1b, b'[', b'B', ..] => Key::Down,
        [0x1b, b'[', b'C', ..] => Key::Right,
        [0x1b, b'[', b'D', ..] => Key::Left,
        [0x1b] => Key::Esc,
        [b'\r' | b'\n', ..] => Key::Enter,
        [0x7f | 0x08, ..] => Key::Backspace,
        [b'\t', ..] => Key::Right,
        [3, ..] => Key::Char('q'), // Ctrl-C
        [c, ..] => Key::Char(*c as char),
        [] => return None,
    })
}

/// A key within `wait`, if one was pressed.
#[cfg(windows)]
fn key(wait: Duration) -> Option<Key> {
    let stdin = unsafe { wincon::GetStdHandle(wincon::STD_INPUT_HANDLE) };
    let deadline = Instant::now() + wait;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if unsafe { wincon::WaitForSingleObject(stdin, left.as_millis().min(u32::MAX as u128) as u32) } != wincon::WAIT_OBJECT_0 {
            return None;
        }
        let mut rec: wincon::InputRecord = unsafe { std::mem::zeroed() };
        let mut read = 0u32;
        if unsafe { wincon::ReadConsoleInputW(stdin, &mut rec, 1, &mut read) } == 0 || read == 0 {
            return None;
        }
        if rec.event_type != wincon::KEY_EVENT {
            if Instant::now() >= deadline {
                return None;
            }
            continue;
        }
        let ke: wincon::KeyEventRecord = unsafe { std::ptr::read(rec.event.as_ptr().cast()) };
        if ke.key_down == 0 {
            continue;
        }
        return Some(match ke.vk {
            0x26 => Key::Up,
            0x28 => Key::Down,
            0x25 => Key::Left,
            0x27 => Key::Right,
            0x0D => Key::Enter,
            0x1B => Key::Esc,
            0x08 => Key::Backspace,
            0x09 => Key::Right,
            _ => match ke.unicode {
                3 => Key::Char('q'), // Ctrl-C
                0 => continue,
                u => Key::Char(char::from_u32(u as u32).unwrap_or('\0')),
            },
        });
    }
}

#[derive(Default)]
struct Data {
    rows: Vec<(Vec<String>, String, String)>,
    error: String,
    fetched: Option<Instant>,
}

enum Mode {
    Table,
    Logs(Vec<String>, usize),
    Prompt(String, String),
    Confirm(String),
}

/// `kib tui --once TAB`: the table of one tab, printed once (for scripts and checks).
pub fn once(api: Api, which: &str) -> Result<(), String> {
    let t = TABS.iter().find(|(_, n)| n.eq_ignore_ascii_case(which)).map(|(t, _)| *t).unwrap_or(Tab::Pods);
    let list = api.conn().json("GET", &t.path(""), None).map_err(|e| e.to_string())?;
    println!("{}", t.header().join("\t"));
    for (cells, _, _) in rows(t, &list) {
        println!("{}", cells.join("\t"));
    }
    Ok(())
}

pub fn run(api: Api) -> Result<(), String> {
    let origin = api.origin();
    let tab = Arc::new(Mutex::new(Tab::Pods));
    let ns = Arc::new(Mutex::new(String::new()));
    let data = Arc::new(Mutex::new(Data::default()));
    {
        // Every 2 s, the list of the tab shown.
        let (api, tab, ns, data) = (api.clone(), tab.clone(), ns.clone(), data.clone());
        std::thread::spawn(move || {
            let mut c = api.conn();
            loop {
                let (t, n) = (*tab.lock().unwrap_or_else(|e| e.into_inner()), ns.lock().unwrap_or_else(|e| e.into_inner()).clone());
                let got = c.json("GET", &t.path(&n), None);
                let mut d = data.lock().unwrap_or_else(|e| e.into_inner());
                match got {
                    Ok(list) => {
                        let mut r = rows(t, &list);
                        if t == Tab::Events {
                            r.reverse();
                        }
                        d.rows = r;
                        d.error.clear();
                    }
                    Err(e) => d.error = e.to_string(),
                }
                d.fetched = Some(Instant::now());
                drop(d);
                for _ in 0..20 {
                    std::thread::sleep(Duration::from_millis(100));
                    if *tab.lock().unwrap_or_else(|e| e.into_inner()) != t || *ns.lock().unwrap_or_else(|e| e.into_inner()) != n {
                        break;
                    }
                }
            }
        });
    }
    let _term = Term::raw()?;
    let mut c = api.conn();
    let (mut sel, mut top) = (0usize, 0usize);
    let mut mode = Mode::Table;
    let mut flash = String::new();
    loop {
        let (w, h) = Term::size();
        let t = *tab.lock().unwrap_or_else(|e| e.into_inner());
        let n = ns.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let mut screen = String::from("\x1b[H\x1b[2J");
        // Title and tabs.
        screen.push_str(&format!("\x1b[1;7m kib tui \x1b[0m {origin}  namespace: \x1b[1m{}\x1b[0m\r\n", if n.is_empty() { "all" } else { &n }));
        for (i, (tt, name)) in TABS.iter().enumerate() {
            let on = *tt == t;
            screen.push_str(&format!("{} {}:{name} \x1b[0m ", if on { "\x1b[1;7m" } else { "\x1b[2m" }, i + 1));
        }
        screen.push_str("\r\n\r\n");
        let d = data.lock().unwrap_or_else(|e| e.into_inner());
        let body = h.saturating_sub(5);
        match &mode {
            Mode::Logs(lines, from) => {
                for l in lines.iter().skip(*from).take(body) {
                    screen.push_str(&clip(l, w));
                    screen.push_str("\r\n");
                }
            }
            _ => {
                let head = t.header();
                let mut widths: Vec<usize> = head.iter().map(|x| x.len()).collect();
                for (cells, _, _) in &d.rows {
                    for (i, c) in cells.iter().enumerate() {
                        if let Some(wd) = widths.get_mut(i) {
                            *wd = (*wd).max(c.chars().count()).min(60);
                        }
                    }
                }
                let line = |cells: &[String]| -> String {
                    cells.iter().zip(&widths).map(|(c, wd)| format!("{}{:<wd$}\x1b[0m", colour(c), clip(c, *wd), wd = wd)).collect::<Vec<_>>().join("  ")
                };
                let header: Vec<String> = head.iter().map(|x| x.to_string()).collect();
                screen.push_str(&format!("\x1b[1m{}\x1b[0m\r\n", clip(&line(&header), w + 40)));
                if sel >= d.rows.len() {
                    sel = d.rows.len().saturating_sub(1);
                }
                if sel < top {
                    top = sel;
                }
                if sel >= top + body.saturating_sub(1) {
                    top = sel + 2 - body.max(2);
                }
                for (i, (cells, _, _)) in d.rows.iter().enumerate().skip(top).take(body.saturating_sub(1)) {
                    let text = line(cells);
                    if i == sel {
                        screen.push_str(&format!("\x1b[7m{text}\x1b[0m\r\n"));
                    } else {
                        screen.push_str(&format!("{text}\r\n"));
                    }
                }
            }
        }
        let status = match &mode {
            Mode::Prompt(q, input) => format!("\x1b[1m{q}\x1b[0m {input}_"),
            Mode::Confirm(q) => format!("\x1b[1;31m{q} (y/n)\x1b[0m"),
            Mode::Logs(..) => "\x1b[2m↑/↓ scroll  Esc back\x1b[0m".into(),
            Mode::Table if !d.error.is_empty() => format!("\x1b[31m{}\x1b[0m", d.error),
            Mode::Table if !flash.is_empty() => flash.clone(),
            Mode::Table => format!("\x1b[2m{} items  1-5/Tab tabs  ↑/↓ select  n namespace  l logs  s scale  d delete  q quit\x1b[0m", d.rows.len()),
        };
        let selected = d.rows.get(sel).map(|(_, a, b)| (a.clone(), b.clone()));
        drop(d);
        screen.push_str(&format!("\x1b[{h};1H\x1b[K{status}"));
        print!("{screen}");
        let _ = std::io::stdout().flush();
        let Some(k) = key(Duration::from_millis(500)) else { continue };
        flash.clear();
        let set_tab = |nt: Tab| *tab.lock().unwrap_or_else(|e| e.into_inner()) = nt;
        match (&mut mode, k) {
            (Mode::Logs(lines, from), k) => match k {
                Key::Up => *from = from.saturating_sub(1),
                Key::Down => *from = (*from + 1).min(lines.len().saturating_sub(1)),
                _ => mode = Mode::Table,
            },
            (Mode::Prompt(q, input), k) => match k {
                Key::Char(ch) => input.push(ch),
                Key::Backspace => drop(input.pop()),
                Key::Esc => mode = Mode::Table,
                Key::Enter => {
                    let (q, input) = (q.clone(), input.trim().to_string());
                    mode = Mode::Table;
                    if q.starts_with("Namespace") {
                        *ns.lock().unwrap_or_else(|e| e.into_inner()) = input;
                        sel = 0;
                    } else if let (Some((sns, name)), Ok(r)) = (&selected, input.parse::<i64>()) {
                        let path = format!("/apis/apps/v1/namespaces/{sns}/deployments/{name}/scale");
                        flash = match c.merge_patch(&path, &json!({"spec": {"replicas": r}})) {
                            Ok(_) => format!("scaled {sns}/{name} to {r}"),
                            Err(e) => format!("\x1b[31m{e}\x1b[0m"),
                        };
                    }
                }
                _ => {}
            },
            (Mode::Confirm(_), Key::Char('y')) => {
                mode = Mode::Table;
                if let Some((sns, name)) = &selected {
                    let base = t.path(sns);
                    let path = if t == Tab::Nodes { format!("/api/v1/nodes/{name}") } else { format!("{base}/{name}") };
                    flash = match c.json("DELETE", &path, None) {
                        Ok(_) => format!("deleted {name}"),
                        Err(e) => format!("\x1b[31m{e}\x1b[0m"),
                    };
                }
            }
            (Mode::Confirm(_), _) => mode = Mode::Table,
            (Mode::Table, k) => match k {
                Key::Char('q') => return Ok(()),
                Key::Up => sel = sel.saturating_sub(1),
                Key::Down => sel += 1,
                Key::Char(ch @ '1'..='5') => {
                    set_tab(TABS[ch as usize - '1' as usize].0);
                    sel = 0;
                }
                Key::Right | Key::Left => {
                    let i = TABS.iter().position(|(x, _)| *x == t).unwrap_or(0);
                    let next = if matches!(k, Key::Right) { (i + 1) % TABS.len() } else { (i + TABS.len() - 1) % TABS.len() };
                    set_tab(TABS[next].0);
                    sel = 0;
                }
                Key::Char('n') => mode = Mode::Prompt("Namespace (empty for all):".into(), n.clone()),
                Key::Char('d') if selected.is_some() && t != Tab::Events => {
                    mode = Mode::Confirm(format!("delete {}?", selected.as_ref().map_or("", |(_, b)| b.as_str())));
                }
                Key::Char('s') if t == Tab::Deployments && selected.is_some() => mode = Mode::Prompt("Replicas:".into(), String::new()),
                Key::Char('l') | Key::Enter if t == Tab::Pods => {
                    if let Some((sns, name)) = &selected {
                        let text = c.call("GET", &format!("/api/v1/namespaces/{sns}/pods/{name}/log?tailLines=500"), "", b"")
                            .map(|(_, b)| String::from_utf8_lossy(&b).into_owned()).unwrap_or_else(|e| e.to_string());
                        let lines: Vec<String> = text.lines().map(String::from).collect();
                        let from = lines.len().saturating_sub(body);
                        mode = Mode::Logs(lines, from);
                    }
                }
                _ => {}
            },
        }
    }
}

fn clip(s: &str, w: usize) -> String {
    if s.chars().count() <= w {
        s.to_string()
    } else {
        s.chars().take(w.saturating_sub(1)).collect::<String>() + "…"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pod_rows() {
        let list = json!({"items": [{"metadata": {"name": "p", "namespace": "n", "creationTimestamp": "2026-01-01T00:00:00Z"},
            "spec": {"containers": [{"name": "c"}], "nodeName": "kib-2"},
            "status": {"phase": "Running", "podIP": "10.90.1.5", "containerStatuses": [{"ready": true, "restartCount": 2, "state": {"running": {}}}]}}]});
        let r = rows(Tab::Pods, &list);
        assert_eq!(&r[0].0[..7], &["n", "p", "1/1", "Running", "2", "kib-2", "10.90.1.5"].map(String::from));
        assert_eq!(colour("CrashLoopBackOff"), "\x1b[31m");
        assert_eq!(clip("abcdef", 4), "abc…");
    }
}
