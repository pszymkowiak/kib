//! kubelet's directory on the node: where storage drivers register and find what they mount,
//! Localhost seccomp profiles are, and checkpoints go. kib keeps to it, for what is installed on a
//! cluster knows it. `/var/lib/kubelet`, or what `--root-dir` (kubelet's) says where a distribution
//! has it elsewhere.
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

const DEFAULT: &str = "/var/lib/kubelet";
static ROOT: OnceLock<PathBuf> = OnceLock::new();

/// A path under it: `path("pods")`.
pub fn path(rel: impl AsRef<Path>) -> PathBuf {
    ROOT.get().map_or(Path::new(DEFAULT), PathBuf::as_path).join(rel)
}

/// `--root-dir`, before anything is looked for in it.
pub fn set(dir: &str) -> Result<(), String> {
    let _ = ROOT.set(checked(dir)?);
    Ok(())
}

/// The directory, made if it is not there. A real path: mounts are looked up by it, and the
/// kernel tells them by theirs, not by a link's.
fn checked(dir: &str) -> Result<PathBuf, String> {
    let d: PathBuf = Path::new(dir).components().collect();
    if !d.is_absolute() {
        return Err(format!("{dir:?}: an absolute path expected"));
    }
    std::fs::create_dir_all(&d).map_err(|e| format!("{dir}: {e}"))?;
    let real = std::fs::canonicalize(&d).map_err(|e| format!("{dir}: {e}"))?;
    if real != d {
        return Err(format!("{dir} leads to {}: give that path, here and to the storage drivers", real.display()));
    }
    Ok(d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_real_directory_of_the_node() {
        let tmp = std::fs::canonicalize(std::env::temp_dir()).unwrap().join(format!("kib-root-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        let real = tmp.join("k0s/kubelet");
        assert_eq!(checked(&format!("{}/", real.display())), Ok(real.clone()));
        assert!(real.is_dir());
        std::os::unix::fs::symlink(&real, tmp.join("link")).unwrap();
        let e = checked(tmp.join("link").to_str().unwrap()).unwrap_err();
        assert!(e.contains(&format!("leads to {}", real.display())), "{e}");
        assert!(checked("kubelet").is_err() && checked("").is_err());
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn everything_of_kubelets_is_under_it() {
        // Unless told otherwise, where kubelet has it.
        assert_eq!(path("seccomp/a.json"), Path::new("/var/lib/kubelet/seccomp/a.json"));
        // Nowhere else in the code but for the device plugins' socket (devices.rs says why).
        let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        for e in std::fs::read_dir(src).unwrap().flatten().filter(|e| e.path().is_file()) {
            let text = std::fs::read_to_string(e.path()).unwrap_or_default();
            let code = text.split("#[cfg(test)]").next().unwrap_or("").lines().filter(|l| !l.trim_start().starts_with("//"));
            let named = code.filter(|l| l.contains(&format!("\"{DEFAULT}"))).count();
            let name = e.file_name().to_string_lossy().into_owned();
            assert_eq!(named, matches!(name.as_str(), "kubelet.rs" | "devices.rs") as usize, "{name}");
        }
    }
}
