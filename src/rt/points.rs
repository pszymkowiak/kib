//! The mount points an image lacks, made once for all the containers that need the same ones.
//!
//! The runtime makes them in the container's writable layer: `/proc`, `/etc/hosts`, `/.kib`,
//! `/run/secrets/kubernetes.io/serviceaccount` and those of its volumes, a dozen directories on
//! disk for each container, which nobody ever writes to. Each is a block of its own to find, to
//! put in the file system's journal and to free: a third of the CPU of a pod's start. Here they
//! are a layer under the image, shared and never changed: `STATE/points/HASH`, by what is in it.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use serde_json::Value;

use crate::obj::s;
use crate::util;

/// How long a layer without a container is kept while kib runs.
pub(super) const UNUSED: Duration = Duration::from_secs(3600);

/// Links followed for one path, at most.
const LINKS: usize = 40;

/// The layer that holds the mount points `mounts` (the runtime's list) needs and `image` lacks,
/// made if it is not there; none when nothing lacks, or when it cannot be: the runtime makes them then.
pub(super) fn layer(state: &Path, image: &Path, mounts: &Value) -> Option<PathBuf> {
    let wanted = lacking(image, mounts)?;
    if wanted.is_empty() {
        return None;
    }
    let text: String = wanted.iter().map(|(p, dir)| format!("{}{}\n", p.display(), if *dir { "/" } else { "" })).collect();
    let all = state.join("points");
    let at = all.join(&util::hex(&<sha2::Sha256 as sha2::Digest>::digest(text.as_bytes()))[..32]);
    if let Ok(m) = fs::metadata(&at) {
        // Its date tells the sweep that it is of use: not written at each start.
        if m.modified().ok().and_then(|t| t.elapsed().ok()).is_some_and(|e| e > UNUSED / 4) {
            let _ = fs::File::open(&at).and_then(|d| d.set_modified(std::time::SystemTime::now()));
        }
        return Some(at);
    }
    // Whole or not there: made aside, then named.
    let new = all.join(format!(".{}", util::hex(&util::random(8))));
    let made = make(&new, &wanted).and_then(|()| fs::rename(&new, &at));
    if made.is_err() {
        let _ = fs::remove_dir_all(&new);
    }
    at.is_dir().then_some(at)
}

fn make(new: &Path, wanted: &BTreeMap<PathBuf, bool>) -> std::io::Result<()> {
    let dir = |p: &Path| fs::DirBuilder::new().recursive(true).mode(0o755).create(p);
    dir(new)?;
    for (p, is_dir) in wanted {
        let at = new.join(p);
        if *is_dir {
            dir(&at)?;
        } else {
            at.parent().map_or(Ok(()), dir)?;
            fs::OpenOptions::new().write(true).create_new(true).mode(0o644).open(&at)?;
        }
    }
    Ok(())
}

/// Layers no root of a container is on any more, by what is mounted, are removed: at kib's start,
/// before it starts any, and as it runs those no container was started on for `unused`, as one
/// may be about to be.
pub(super) fn sweep(state: &Path, mountinfo: &str, unused: Duration) {
    if mountinfo.is_empty() {
        return; // the list was not to be read: nothing says which are of use
    }
    for e in fs::read_dir(state.join("points")).into_iter().flatten().flatten() {
        let old = || e.metadata().ok().and_then(|m| m.modified().ok()?.elapsed().ok()).is_some_and(|t| t >= unused);
        if !mountinfo.contains(&*e.path().to_string_lossy()) && (unused.is_zero() || old()) {
            let _ = fs::remove_dir_all(e.path());
        }
    }
}

/// The layer of mount points the root mounted at `rootfs` is on.
pub fn of(rootfs: &Path, mountinfo: &str) -> Option<PathBuf> {
    let at = rootfs.to_string_lossy();
    let line = mountinfo.lines().rfind(|l| l.split(' ').nth(4) == Some(&*at))?;
    let below = line.split("lowerdir=").nth(1)?.split(',').next()?.rsplit(':').next()?;
    (Path::new(below).parent()?.file_name()? == "points").then(|| below.into())
}

/// What is missing from the image, from its root, and whether each is a directory: where each
/// mount goes that is not inside another. None: not to be told.
fn lacking(image: &Path, mounts: &Value) -> Option<BTreeMap<PathBuf, bool>> {
    let mounts: Vec<(&Path, &Value)> = mounts.as_array()?.iter().map(|m| (Path::new(s(&m["destination"])), m)).collect();
    let mut wanted = BTreeMap::new();
    for (to, m) in &mounts {
        if mounts.iter().any(|(other, _)| other != to && to.starts_with(other)) {
            continue; // made in what is mounted there
        }
        let bind = m["type"] == "bind" || m["options"].as_array().is_some_and(|o| o.iter().any(|x| x == "bind" || x == "rbind"));
        let is_dir = !bind || fs::metadata(s(&m["source"])).ok()?.is_dir();
        if let Some(p) = missing(image, to)? {
            // The same place as a file and as a directory, or something under a file: the runtime's to tell.
            if wanted.insert(p, is_dir).is_some_and(|before| before != is_dir) {
                return None;
            }
        }
    }
    let under_a_file = |p: &PathBuf| p.ancestors().skip(1).any(|a| wanted.get(a) == Some(&false));
    if wanted.keys().any(under_a_file) {
        return None;
    }
    Some(wanted)
}

/// Where `path` is in the image, its links followed as from its root, when it is not there: its
/// place from that root. `Some(None)`: it is there. None: it cannot be (a file on the way, too many links).
fn missing(image: &Path, path: &Path) -> Option<Option<PathBuf>> {
    if !path.is_absolute() {
        return None;
    }
    let mut left: Vec<PathBuf> = parts(path);
    let (mut at, mut links, mut gone) = (PathBuf::new(), 0, false);
    while let Some(next) = left.pop() {
        if next == Path::new("..") {
            // Of what is not there, nothing is known: not a path to guess.
            if gone {
                return None;
            }
            at.pop();
            continue;
        }
        at.push(next);
        if gone {
            continue;
        }
        match fs::symlink_metadata(image.join(&at)) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => gone = true,
            Err(_) => return None,
            Ok(m) if m.is_symlink() => {
                links += 1;
                if links > LINKS {
                    return None;
                }
                let to = fs::read_link(image.join(&at)).ok()?;
                at.pop();
                if to.is_absolute() {
                    at = PathBuf::new();
                }
                left.extend(parts(&to));
            }
            Ok(m) if !m.is_dir() && !left.is_empty() => return None,
            Ok(_) => {}
        }
    }
    Some(gone.then_some(at))
}

/// A path's names, the last first.
fn parts(path: &Path) -> Vec<PathBuf> {
    path.components().rev().filter(|c| matches!(c, Component::Normal(_) | Component::ParentDir)).map(|c| PathBuf::from(c.as_os_str())).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn scratch() -> PathBuf {
        let d = std::env::temp_dir().join(format!("kib-points-{}", util::hex(&util::random(6))));
        fs::create_dir_all(d.join("image")).unwrap();
        fs::create_dir_all(d.join("src/dir")).unwrap();
        fs::write(d.join("src/file"), "x").unwrap();
        d
    }

    fn found(d: &Path, mounts: Value) -> Option<Vec<String>> {
        lacking(&d.join("image"), &mounts).map(|w| w.iter().map(|(p, dir)| format!("{}{}", p.display(), if *dir { "/" } else { "" })).collect())
    }

    #[test]
    fn what_an_image_lacks_is_told_with_its_links_followed() {
        let d = scratch();
        let i = d.join("image");
        for x in ["etc", "run", "var", "proc", "opt/app"] {
            fs::create_dir_all(i.join(x)).unwrap();
        }
        fs::write(i.join("etc/hosts"), "").unwrap();
        fs::write(i.join("opt/file"), "").unwrap();
        // As most images have it; one that leads out of the root stays in it; one for ever.
        for (from, to) in [("/run", "var/run"), ("../../../../opt", "var/out"), ("loop", "opt/loop")] {
            std::os::unix::fs::symlink(from, i.join(to)).unwrap();
        }
        let (dir, file) = (d.join("src/dir"), d.join("src/file"));
        let m = |to: &str, from: &Path| json!({"destination": to, "type": "bind", "source": from, "options": ["rbind"]});
        let got = found(&d, json!([
            {"destination": "/proc", "type": "proc", "source": "proc"}, {"destination": "/sys", "type": "sysfs", "source": "sysfs"},
            {"destination": "/dev", "type": "tmpfs", "source": "tmpfs"}, {"destination": "/dev/shm", "type": "bind", "source": dir}, m("/dev/termination-log", &file),
            m("/etc/hosts", &file), m("/etc/hostname", &file), m("/var/run/secrets/kubernetes.io/serviceaccount", &dir),
            m("/var/out/data", &dir), m("/data", &dir), m("/data/sub", &file)]));
        assert_eq!(got.unwrap(), ["data/", "dev/", "etc/hostname", "opt/data/", "run/secrets/kubernetes.io/serviceaccount/", "sys/"]);
        // Nothing lacks.
        assert_eq!(found(&d, json!([{"destination": "/proc", "type": "proc"}, m("/etc/hosts", &file)])).unwrap(), Vec::<String>::new());
        // Left to the runtime: a file on the way, links without end, what is not there to mount, one place for two kinds, a path of its own.
        for bad in [json!([m("/opt/file/x", &dir)]), json!([m("/opt/loop/x", &dir)]), json!([m("/new", &d.join("none"))]), json!([m("/new", &dir), m("/new", &file)]),
            json!([m("rel", &dir)]), json!([m("/opt/none/../x", &dir)])] {
            assert_eq!(found(&d, bad.clone()), None, "{bad}");
        }
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn a_layer_is_made_once_and_goes_when_nothing_is_on_it() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let d = scratch();
        let (dir, file) = (d.join("src/dir"), d.join("src/file"));
        let mounts = json!([{"destination": "/etc/hosts", "type": "bind", "source": file}, {"destination": "/a/b", "type": "bind", "source": dir}]);
        let at = layer(&d, &d.join("image"), &mounts).unwrap();
        assert!(at.join("a/b").is_dir() && fs::read(at.join("etc/hosts")).unwrap().is_empty());
        for x in ["", "a", "a/b", "etc"] {
            assert_eq!(fs::metadata(at.join(x)).unwrap().permissions().mode() & 0o7777, 0o755, "{x}");
        }
        let (id, back) = (fs::metadata(&at).unwrap().ino(), json!([mounts[1], mounts[0]]));
        assert_eq!(layer(&d, &d.join("image"), &back).as_ref(), Some(&at));
        assert_eq!(fs::metadata(&at).unwrap().ino(), id);
        // Another list, another layer; an image that has it all, none.
        let other = layer(&d, &d.join("image"), &json!([mounts[1]])).unwrap();
        assert_ne!(other, at);
        fs::create_dir_all(d.join("image/a/b")).unwrap();
        assert_eq!(layer(&d, &d.join("image"), &json!([mounts[1]])), None);
        // Of the two, the one a container is on stays; what was left half made goes.
        fs::create_dir_all(d.join("points/.0011")).unwrap();
        let root = d.join("pods/u/c/web/rootfs");
        let info = format!("1 0 0:1 / {} rw,relatime shared:5 - overlay overlay rw,lowerdir={}:{},upperdir=/u,workdir=/w\n", root.display(), d.join("image").display(), at.display());
        assert_eq!(of(&root, &info), Some(at.clone()));
        assert_eq!(of(&root, &info.replace(&format!(":{}", at.display()), "")), None);
        assert_eq!(of(&d, &info), None);
        // While kib runs, only one that has not been of use for long.
        let aged = |p: &Path| fs::File::open(p).unwrap().set_modified(std::time::SystemTime::now() - UNUSED * 2).unwrap();
        let there = || fs::read_dir(d.join("points")).unwrap().count();
        sweep(&d, &info, UNUSED);
        assert_eq!(there(), 3);
        (aged(&at), aged(&other));
        assert_eq!(layer(&d, &d.join("none"), &json!([mounts[1]])).as_ref(), Some(&other));
        sweep(&d, &info, UNUSED);
        assert_eq!(there(), 3);
        aged(&other);
        sweep(&d, &info, UNUSED);
        assert!(there() == 2 && !other.exists());
        sweep(&d, &info, Duration::ZERO);
        assert_eq!(fs::read_dir(d.join("points")).unwrap().flatten().map(|e| e.path()).collect::<Vec<_>>(), [at]);
        fs::remove_dir_all(&d).unwrap();
    }
}
