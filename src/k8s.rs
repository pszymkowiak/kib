//! The version of Kubernetes kib answers as: written nowhere in the code, taken from what is
//! tested and from the cluster joined.
//!
//! The API server says the minor of hack/conformance-version, the release whose conformance suite
//! hack/conformance.sh runs: one file, read by that script and, when it is built, by kib, so the
//! two cannot differ. What the release has and kib lacks is in docs/limits.md.
//!
//! A node says no more than its API server: a kubelet must not be newer than its kube-apiserver
//! (<https://kubernetes.io/releases/version-skew-policy/>), and kib's nodes join clusters of other
//! versions, kubeadm's and those of an older kib. So it asks /version before it posts its status,
//! and says the older of the two; what it says follows the API server's upgrades. Of several
//! servers sharing the state, updated one after the other, the oldest counts, as that policy has
//! it: the node may be on any of them the next second.
use serde_json::Value;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::sync::Mutex;

/// The release whose conformance suite kib passes: `v1.37.3`.
const SUITE: &str = include_str!("../hack/conformance-version");

/// Kubernetes 1.MINOR, the suite's.
pub const MINOR: u32 = suite_minor(SUITE.as_bytes());

/// The minor of `v1.MINOR.PATCH`; anything else does not compile.
const fn suite_minor(v: &[u8]) -> u32 {
    assert!(v.len() > 3 && v[0] == b'v' && v[1] == b'1' && v[2] == b'.', "hack/conformance-version is not v1.MINOR.PATCH");
    let (mut i, mut minor) = (3, 0);
    while i < v.len() && v[i].is_ascii_digit() {
        minor = minor * 10 + (v[i] - b'0') as u32;
        i += 1;
    }
    assert!(i > 3 && i < v.len() && v[i] == b'.', "hack/conformance-version is not v1.MINOR.PATCH");
    minor
}

/// The minor of this node's API server, the oldest if there are several; 0 while not known.
static SERVER: AtomicU32 = AtomicU32::new(0);
/// The minor of each server, by its origin, as its /version last said.
static SERVERS: Mutex<Vec<(String, u32)>> = Mutex::new(Vec::new());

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

/// Takes note of what each API server answers to /version (None: nothing); true when the oldest
/// is not of the minor known.
pub fn heard(answers: &[(String, Option<Value>)]) -> bool {
    let mut known = SERVERS.lock().unwrap_or_else(|e| e.into_inner());
    *known = noted(&known, answers);
    known.iter().map(|(_, m)| *m).min().is_some_and(|m| SERVER.swap(m, Relaxed) != m)
}

/// Each server's minor: what it answers, else what it last said (it may come back as it was). One
/// that is not among those asked is no longer a server, and is forgotten.
fn noted(known: &[(String, u32)], answers: &[(String, Option<Value>)]) -> Vec<(String, u32)> {
    let last = |at: &str| known.iter().find(|(k, _)| k == at).map(|(_, m)| *m);
    answers.iter().filter_map(|(at, v)| Some((at.clone(), v.as_ref().and_then(minor_of).or_else(|| last(at))?))).collect()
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

    /// Servers updated one after the other: the oldest counts, whichever the node is on.
    #[test]
    fn of_several_servers_the_oldest_counts() {
        let v = |minor: u32| Some(json!({"major": "1", "minor": minor.to_string(), "gitVersion": git(minor)}));
        let round = |known: &[(String, u32)], a: &[(&str, Option<Value>)]| {
            let now = noted(known, &a.iter().map(|(at, v)| (at.to_string(), v.clone())).collect::<Vec<_>>());
            let oldest = now.iter().map(|(_, m)| *m).min();
            (now, oldest)
        };
        let (k, m) = round(&[], &[("a", v(37)), ("b", v(35)), ("c", v(35))]);
        assert_eq!(m, Some(35), "on a, which says 1.37, with two servers of 1.35");
        let (k, m) = round(&k, &[("a", None), ("b", v(37)), ("c", None)]);
        assert_eq!(m, Some(35), "c is down, and was 1.35");
        let (k, m) = round(&k, &[("a", v(37)), ("b", v(37)), ("c", v(37))]);
        assert_eq!(m, Some(37), "all updated");
        let (k, m) = round(&k, &[("a", v(37)), ("b", v(36)), ("c", None)]);
        assert_eq!(m, Some(36), "b went back to its former version");
        let (k, m) = round(&k, &[("a", v(37)), ("c", v(37))]);
        assert_eq!((k.len(), m), (2, Some(37)), "b was taken out");
        assert_eq!(round(&[], &[("a", None)]).1, None, "nothing known yet");
        assert_eq!(round(&k, &[("a", Some(json!({"gitVersion": "main"}))), ("c", None)]).1, Some(37), "an odd answer is no answer");
    }

    /// Every place that says a version says this one. The documentation too: another release in
    /// hack/conformance-version fails here until the README and docs/limits.md are gone over.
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
        let said = format!("`v1.{MINOR}.0-kib.<version>`");
        for (file, text, wanted) in [("README.md", include_str!("../README.md"), said.as_str()), ("docs/limits.md", include_str!("../docs/limits.md"), &said),
            ("docs/testing.md", include_str!("../docs/testing.md"), SUITE.trim()), ("hack/conformance.sh", include_str!("../hack/conformance.sh"), "VERSION=${VERSION:-$(cat hack/conformance-version)}")] {
            assert!(text.contains(wanted), "{file} does not say {wanted}");
        }
    }
}
