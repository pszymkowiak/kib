//! Compiles src/hold, the small program that stays in a container while its command runs, which
//! kib carries (crate::rt::HOLD): for kib's own target, with kib's own compiler and linker.
use std::env::var;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=src/hold");
    if var("CARGO_CFG_TARGET_OS").as_deref() != Ok("linux") {
        return;
    }
    let mut rustc = Command::new(var("RUSTC").unwrap());
    rustc.args(["src/hold/main.rs", "--crate-name", "hold", "--edition", "2021", "--target", &var("TARGET").unwrap()])
        .args(["-C", "opt-level=s", "-C", "panic=abort", "-C", "lto", "-C", "codegen-units=1", "-C", "strip=symbols"])
        .args(["-o", &format!("{}/hold", var("OUT_DIR").unwrap())]);
    // The one cargo was told to use for the target (cargo-zigbuild's, for another architecture).
    if let Ok(linker) = var("RUSTC_LINKER") {
        rustc.args(["-C", &format!("linker={linker}")]);
    }
    assert!(rustc.status().expect("rustc").success(), "src/hold does not compile");
}
