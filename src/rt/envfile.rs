//! Variables of a container read from a file of one of its pod's volumes (`fileKeyRef`, KEP-3721):
//! what an init container found out, given to the next ones without their mounting anything.
use super::*;

/// The most of a file that is read: the variables of a process are bounded by the kernel (2 MiB with
/// its arguments), and the file is written by the pod.
const MOST: u64 = 1 << 20;

/// The value a `fileKeyRef` names; None when it is not there and need not be (`optional`).
pub(super) fn value(dir: &Path, pod: &Value, r: &Value) -> Result<Option<String>, String> {
    let (volume, path, key) = (s(&r["volumeName"]), s(&r["path"]), s(&r["key"]));
    let v = pod["spec"]["volumes"].as_array().into_iter().flatten().find(|v| v["name"] == volume)
        .ok_or_else(|| format!("cannot find the volume {volume:?} referenced by FileKeyRef"))?;
    let base = volume_source(dir, pod, v);
    // Links are the pod's to make: none is followed out of the volume.
    if let Some(why) = subpath_problem(&base, path.trim_start_matches('/')) {
        return Err(format!("fileKeyRef: {}", why.replacen("subPath", "path", 1)));
    }
    let text = match read(&base.join(path.trim_start_matches('/'))) {
        Ok(t) => Some(t),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(format!("couldn't read env file {path:?} of volume {volume:?}: {e}")),
    };
    let found = match &text {
        Some(t) => parse(t, key).map_err(|e| format!("couldn't parse env file {path:?} of volume {volume:?}: {e}"))?,
        None => None,
    };
    match found.filter(|v| !v.is_empty()) {
        Some(v) => Ok(Some(v)),
        None if r["optional"] == true => Ok(None),
        None if text.is_none() => Err(format!("env file {path:?} not found in volume {volume:?}")),
        None => Err(format!("environment variable key {key:?} not found in file {path:?} of volume {volume:?}")),
    }
}

/// A regular file's text. Opened without waiting (a FIFO put there would hold the pod for ever).
fn read(path: &Path) -> std::io::Result<String> {
    use std::io::Read;
    use std::os::unix::fs::OpenOptionsExt;
    let f = fs::OpenOptions::new().read(true).custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW).open(fs::canonicalize(path)?)?;
    let md = f.metadata()?;
    if !md.is_file() {
        return Err(std::io::Error::other("not a file"));
    }
    if md.len() > MOST {
        return Err(std::io::Error::other(format!("{} bytes, more than {MOST}", md.len())));
    }
    let mut out = Vec::new();
    f.take(MOST).read_to_end(&mut out)?;
    Ok(String::from_utf8_lossy(&out).into_owned())
}

/// The value of `key` in the text of an env file, as kubelet reads it (util/env.ParseEnv): lines of
/// `NAME='value'`, always in single quotes, taken as they are and over several lines if need be;
/// comments and empty lines between. The first of a name counts, and what follows it is not read.
fn parse(text: &str, key: &str) -> Result<Option<String>, String> {
    let wrong = |n: usize, why: &str| Err(format!("invalid environment variable format at line {n}: {why}"));
    let mut lines = text.lines().enumerate().map(|(i, l)| (i + 1, l));
    while let Some((n, line)) = lines.next() {
        let line = line.trim_start_matches([' ', '\t']);
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((name, value)) = line.split_once('=') else { return wrong(n, "missing '='") };
        let bare = name.trim_end_matches([' ', '\t']);
        if bare.is_empty() {
            return wrong(n, "empty variable name");
        }
        if bare != name {
            return wrong(n, "whitespace before '=' is not allowed");
        }
        // As a shell has it: `NAME= 'value'` sets NAME to nothing.
        if value.starts_with([' ', '\t']) {
            if name == key {
                return Ok(Some(String::new()));
            }
            continue;
        }
        let Some(mut rest) = value.strip_prefix('\'') else { return wrong(n, "value must be enclosed in single quotes") };
        let mut out = String::new();
        loop {
            if let Some((end, after)) = rest.split_once('\'') {
                out.push_str(end);
                let after = after.trim_start_matches([' ', '\t']);
                if !after.is_empty() && !after.starts_with('#') {
                    return wrong(n, "unexpected content after closing quote");
                }
                break;
            }
            out.push_str(rest);
            out.push('\n');
            match lines.next() {
                Some((_, l)) => rest = l,
                None => return wrong(n, "unclosed single quote"),
            }
        }
        if name == key {
            return Ok(Some(out));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_files_are_read_as_kubelet_reads_them() {
        let text = "# made by init\n\nA='one'\n  B='two words' # why\nC='l1\nl2'\nD= 'x'\nE=''\nA='again'\n";
        let get = |k: &str| parse(text, k).unwrap();
        assert_eq!(["A", "B", "C", "D", "E", "F"].map(get), [Some("one".into()), Some("two words".into()), Some("l1\nl2".into()), Some("".into()), Some("".into()), None::<String>]);
        for (bad, why) in [("A", "missing '='"), ("='x'", "empty variable name"), ("A ='x'", "whitespace before '='"), ("A=x", "single quotes"), ("A='x", "unclosed"), ("A='x'y", "after closing")] {
            assert!(parse(&format!("# c\n{bad}\n"), "Z").unwrap_err().contains(why), "{bad}");
            assert!(parse(&format!("# c\n{bad}\n"), "Z").unwrap_err().contains("line 2"));
        }
    }

    #[test]
    fn a_file_of_the_pod_s_volume_and_no_other() {
        let dir = std::env::temp_dir().join(format!("kib-envfile-{}", util::hex(&util::random(6))));
        let vol = dir.join("vol/work");
        fs::create_dir_all(vol.join("sub")).unwrap();
        fs::write(vol.join("sub/env"), "TOKEN='abc'\n").unwrap();
        fs::write(dir.join("secret"), "TOKEN='of the node'\n").unwrap();
        std::os::unix::fs::symlink(dir.join("secret"), vol.join("out")).unwrap();
        let fifo = std::ffi::CString::new(vol.join("fifo").to_str().unwrap()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
        let pod = json!({"metadata": {"uid": "u", "namespace": "d"}, "spec": {"volumes": [{"name": "work", "emptyDir": {}}]}});
        let get = |path: &str, key: &str, optional: bool| value(&dir, &pod, &json!({"volumeName": "work", "path": path, "key": key, "optional": optional}));
        assert_eq!(get("sub/env", "TOKEN", false).unwrap(), Some("abc".to_string()));
        assert!(get("sub/env", "OTHER", false).unwrap_err().contains("not found in file"));
        assert_eq!(get("sub/env", "OTHER", true).unwrap(), None);
        assert!(get("none", "TOKEN", false).unwrap_err().contains("not found in volume"));
        assert_eq!(get("none", "TOKEN", true).unwrap(), None);
        // Not through a link out of the volume, nor for ever on a FIFO, though it is optional.
        for path in ["out", "../../secret", "fifo", "sub"] {
            assert!(get(path, "TOKEN", true).is_err(), "{path}");
        }
        assert!(value(&dir, &pod, &json!({"volumeName": "nope", "path": "a", "key": "b"})).unwrap_err().contains("cannot find the volume"));
        let _ = fs::remove_dir_all(&dir);
    }
}
