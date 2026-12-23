//! The version of Kubernetes kib answers as, written here and nowhere else.
//!
//! The API server says MINOR: the release whose stable API it serves and whose conformance
//! suite it passes (hack/conformance.sh runs that release's; a test below holds them together).
//! What the release has and kib lacks is in docs/limits.md.
//!
//! A node says no more than its API server: a kubelet must not be newer than its kube-apiserver
//! (<https://kubernetes.io/releases/version-skew-policy/>), and kib's nodes join clusters of other
//! versions, kubeadm's and those of an older kib. So it asks /version before it posts its status,
//! and says the older of the two; what it says follows the API server's upgrades.
use serde_json::Value;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};

/// Kubernetes 1.MINOR.
pub const MINOR: u32 = 37;

/// The minor of this node's API server, as its /version last said; 0 while not known.
static SERVER: AtomicU32 = AtomicU32::new(0);

fn git(minor: u32) -> String {
    format!("v1.{minor}.0-kib.{}", env!("CARGO_PKG_VERSION"))
}

/// What the API server says it is: `v1.37.0-kib.0.5.67`.
pub fn server_version() -> String {
    git(MINOR)
}

/// The minor this node says: kib's, or its API server's when that is older.
pub fn node_minor() -> u32 {
    beside(SERVER.load(Relaxed))
}

/// What this node says it is (kubelet's version in its Node).
pub fn node_version() -> String {
    git(node_minor())
}

fn beside(server: u32) -> u32 {
    if server == 0 { MINOR } else { server.min(MINOR) }
}

/// Whether the API server's version has been read.
pub fn server_known() -> bool {
    SERVER.load(Relaxed) != 0
}

/// Takes note of the API server's /version; true when it is not the one known.
pub fn heard(version: &Value) -> bool {
    minor_of(version).is_some_and(|m| SERVER.swap(m, Relaxed) != m)
}

/// The minor of a /version answer, by its gitVersion (`v1.35.4`, `v1.36.2-gke.100`,
/// `v1.37.3+k3s1`), else its `minor` (`35`, or `35+` on some clouds). Kubernetes 1.x only.
fn minor_of(version: &Value) -> Option<u32> {
    let digits = |t: &str| t.split(|c: char| !c.is_ascii_digit()).next().and_then(|n| n.parse::<u32>().ok()).filter(|n| *n > 0);
    let git = version["gitVersion"].as_str().and_then(|v| v.strip_prefix("v1.")).and_then(digits);
    git.or_else(|| version["minor"].as_str().filter(|_| version["major"] == "1").and_then(digits))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_node_is_never_newer_than_its_api_server() {
        let of = |git: &str| minor_of(&json!({"major": "1", "minor": "0", "gitVersion": git}));
        for (git, server, node) in [("v1.35.4", 35, 35), ("v1.36.2-gke.100", 36, 36), ("v1.37.3+k3s1", 37, 37), ("v1.35.0-kib.0.5.67", 35, 35),
            ("v1.38.0", 38, MINOR), ("v1.40.0-alpha.1", 40, MINOR)] {
            assert_eq!(of(git), Some(server), "{git}");
            assert_eq!(beside(server), node, "{git}");
        }
        assert_eq!(super::git(beside(35)), format!("v1.35.0-kib.{}", env!("CARGO_PKG_VERSION")));
        // Without a gitVersion, the fields.
        assert_eq!(minor_of(&json!({"major": "1", "minor": "35+"})), Some(35));
        for odd in [json!({}), json!({"gitVersion": "main"}), json!({"gitVersion": "v2.1.0", "major": "2", "minor": "1"}), json!({"major": "1", "minor": ""}), json!(null)] {
            assert_eq!(minor_of(&odd), None, "{odd}");
        }
        // Not known yet: its own.
        assert_eq!(beside(0), MINOR);
    }

    /// Every place that says a version says this one; the documentation, and the conformance
    /// suite the claim rests on, are of the same minor.
    #[test]
    fn every_place_says_the_same_version() {
        let git = server_version();
        assert_eq!(git, format!("v1.{MINOR}.0-kib.{}", env!("CARGO_PKG_VERSION")));
        let v = crate::api::version();
        assert_eq!((v["major"].as_str(), v["minor"].as_str(), v["gitVersion"].as_str()), (Some("1"), Some(MINOR.to_string().as_str()), Some(git.as_str())));
        assert_eq!(crate::api::openapi_v2()["info"]["version"], git.as_str());
        let info = format!("kubernetes_build_info{{major=\"1\",minor=\"{MINOR}\",git_version=\"{git}\"");
        for page in [crate::metrics::apiserver(&[]), crate::metrics::kubelet("n", 0, 0)] {
            assert!(page.contains(&info), "{page}");
        }
        assert_eq!(node_version(), git, "no API server heard of in the tests");
        assert!(include_str!("../README.md").contains(&format!("`v1.{MINOR}.0-kib.<version>`")), "README.md");
        assert!(include_str!("../hack/conformance.sh").contains(&format!("VERSION:-v1.{MINOR}.")), "hack/conformance.sh");
    }
}
