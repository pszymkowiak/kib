//! What the volumes of the class `standard` say of their data, for the nodes that hold it
//! (volumes.rs, Linux only) and for the control plane, which runs on macOS too.
use serde_json::Value;

/// A PersistentVolume's annotation: the nodes that have its data, separated by commas. Each
/// writes itself there before it makes the volume's directory, and takes itself off once it has
/// removed it. A volume with a directory of its own has it from the start, empty. One without it
/// was made by kib up to 0.5.70, in the directory of its claim's name: the next claim of that
/// name finds what is there again, and kib never removes it.
pub const DATA_ON: &str = "kib.io/data-on";
/// A Node's annotation: the volumes whose data the API server asks the node to remove.
pub const TO_REMOVE: &str = "kib.io/volumes-to-remove";
/// A Node's annotation: it knows the two above, says the version of kib that wrote it.
pub const OWN_DIRS: &str = "kib.io/volume-directories";
/// Where the volumes of the `standard` class say they are without `--claims-dir`, whatever the
/// `--dir` of their node.
pub const CLAIMS: &str = "/var/lib/kib/claims";

fn s(v: &Value) -> &str {
    v.as_str().unwrap_or("")
}

/// The name of a volume's own directory: its claim's, to be found by eye (cut: a file's name has
/// 255 bytes at most), and the volume's, which no other volume ever has.
pub fn own_name(claim: &str, volume: &str) -> String {
    format!("{}_{volume}", claim.chars().take(200).collect::<String>())
}

/// The nodes that have a volume's data.
pub fn data_on(pv: &Value) -> Vec<&str> {
    s(&pv["metadata"]["annotations"][DATA_ON]).split(',').filter(|n| !n.is_empty()).collect()
}

/// Whether a node gives volumes directories of their own and removes them: it says so, and still
/// runs the version that said it (one gone back to an older version does not know them).
pub fn knows_own_dirs(node: &Value) -> bool {
    node["metadata"]["annotations"][OWN_DIRS].as_str().is_some_and(|v| s(&node["status"]["nodeInfo"]["kubeletVersion"]).ends_with(&format!("-kib.{v}")))
}
