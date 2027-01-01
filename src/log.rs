//! kib's logger: levels, a level per module, colours, text or JSON lines, on stderr.
//!
//! Set by the `log:` block of the configuration or by the environment, which wins:
//!   KIB_LOG=info,store=debug,sched=warn   the level, then module=level overrides
//!   KIB_LOG_COLOR=auto|always|never      auto: when stderr is a terminal and NO_COLOR is unset
//!   KIB_LOG_FORMAT=text|json
//!   KIB_LOG_TIME=true|false               the timestamp at the start of each text line
use std::io::Write;
use std::sync::OnceLock;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum Level {
    Error = 1,
    Warn,
    Info,
    Debug,
    Trace,
}

impl Level {
    pub fn parse(s: &str) -> Option<Level> {
        Some(match s.trim().to_ascii_lowercase().as_str() {
            "error" => Level::Error,
            "warn" | "warning" => Level::Warn,
            "info" => Level::Info,
            "debug" => Level::Debug,
            "trace" => Level::Trace,
            _ => return None,
        })
    }

    fn name(self) -> &'static str {
        match self {
            Level::Error => "ERROR",
            Level::Warn => "WARN",
            Level::Info => "INFO",
            Level::Debug => "DEBUG",
            Level::Trace => "TRACE",
        }
    }

    fn colour(self) -> &'static str {
        match self {
            Level::Error => "\x1b[1;31m",
            Level::Warn => "\x1b[1;33m",
            Level::Info => "\x1b[1;32m",
            Level::Debug => "\x1b[1;34m",
            Level::Trace => "\x1b[1;35m",
        }
    }
}

pub struct Config {
    pub level: Level,
    /// (module, level), the longest match winning.
    pub modules: Vec<(String, Level)>,
    pub colour: bool,
    pub json: bool,
    pub time: bool,
}

static CONFIG: OnceLock<Config> = OnceLock::new();

fn tty() -> bool {
    use std::io::IsTerminal;
    std::io::stderr().is_terminal()
}

/// Sets the logger from the configuration's `log:` block (`level`, `color`, `format`, `time`,
/// `modules` as module/level pairs), the environment overriding it. Once, at start.
pub fn init(cfg: Option<&serde_json::Value>) {
    let get = |k: &str| cfg.and_then(|c| c.get(k)).and_then(|v| v.as_str().map(String::from).or_else(|| v.as_bool().map(|b| b.to_string())));
    let mut level = get("level").and_then(|l| Level::parse(&l)).unwrap_or(Level::Info);
    let mut modules: Vec<(String, Level)> = Vec::new();
    for m in cfg.and_then(|c| c.get("modules")).and_then(|m| m.as_array()).into_iter().flatten() {
        if let (Some(name), Some(l)) = (m["module"].as_str(), m["level"].as_str().and_then(Level::parse)) {
            modules.push((name.to_string(), l));
        }
    }
    if let Ok(spec) = std::env::var("KIB_LOG") {
        for part in spec.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            match part.split_once('=') {
                Some((m, l)) => {
                    if let Some(l) = Level::parse(l) {
                        modules.retain(|(x, _)| x != m);
                        modules.push((m.trim().to_string(), l));
                    }
                }
                None => {
                    if let Some(l) = Level::parse(part) {
                        level = l;
                    }
                }
            }
        }
    }
    modules.sort_by_key(|(m, _)| std::cmp::Reverse(m.len()));
    let colour = match std::env::var("KIB_LOG_COLOR").ok().or_else(|| get("color")).as_deref() {
        Some("always" | "true") => true,
        Some("never" | "false") => false,
        _ => tty() && std::env::var_os("NO_COLOR").is_none(),
    };
    let json = std::env::var("KIB_LOG_FORMAT").ok().or_else(|| get("format")).as_deref() == Some("json");
    let time = std::env::var("KIB_LOG_TIME").ok().or_else(|| get("time")).as_deref() != Some("false");
    let _ = CONFIG.set(Config { level, modules, colour, json, time });
}

fn config() -> &'static Config {
    CONFIG.get_or_init(|| Config { level: Level::Info, modules: Vec::new(), colour: tty() && std::env::var_os("NO_COLOR").is_none(), json: false, time: true })
}

/// The module of a `module_path!()`, without the crate: `kib::store` is `store`.
pub fn short(path: &str) -> &str {
    if path == "kib" {
        return "main";
    }
    path.strip_prefix("kib::").unwrap_or(path)
}

pub fn enabled(level: Level, module: &str) -> bool {
    let c = config();
    let limit = c.modules.iter().find(|(m, _)| module == m || module.starts_with(&format!("{m}::"))).map_or(c.level, |(_, l)| *l);
    level <= limit
}

pub fn write(level: Level, module: &str, msg: std::fmt::Arguments) {
    let c = config();
    let line = if c.json {
        format!("{}\n", serde_json::json!({"ts": crate::util::now_micro(), "level": level.name().to_ascii_lowercase(), "module": module, "msg": msg.to_string()}))
    } else {
        let ts = if c.time { format!("{} ", crate::util::now_micro()) } else { String::new() };
        if c.colour {
            format!("\x1b[2m{ts}\x1b[0m{}{:<5}\x1b[0m \x1b[36m{module}\x1b[0m {msg}\n", level.colour(), level.name())
        } else {
            format!("{ts}{:<5} {module} {msg}\n", level.name())
        }
    };
    // One write per line, so lines from threads do not mix.
    let _ = std::io::stderr().lock().write_all(line.as_bytes());
}

#[macro_export]
macro_rules! log_at {
    ($level:expr, $($arg:tt)+) => {{
        let module = $crate::log::short(module_path!());
        if $crate::log::enabled($level, module) {
            $crate::log::write($level, module, format_args!($($arg)+));
        }
    }};
}

#[macro_export]
macro_rules! error { ($($arg:tt)+) => { $crate::log_at!($crate::log::Level::Error, $($arg)+) }; }
#[macro_export]
macro_rules! warn { ($($arg:tt)+) => { $crate::log_at!($crate::log::Level::Warn, $($arg)+) }; }
#[macro_export]
macro_rules! info { ($($arg:tt)+) => { $crate::log_at!($crate::log::Level::Info, $($arg)+) }; }
#[macro_export]
macro_rules! debug { ($($arg:tt)+) => { $crate::log_at!($crate::log::Level::Debug, $($arg)+) }; }
#[macro_export]
macro_rules! trace { ($($arg:tt)+) => { $crate::log_at!($crate::log::Level::Trace, $($arg)+) }; }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn levels_parse_and_order() {
        assert_eq!(Level::parse("WARNING"), Some(Level::Warn));
        assert!(Level::Error < Level::Debug);
        assert_eq!(short("kib::store"), "store");
    }
}
