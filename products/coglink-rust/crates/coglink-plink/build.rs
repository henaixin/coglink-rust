use sha2::{Digest, Sha256};
use std::env;
use std::fs;
use std::path::PathBuf;

const PLINK_SHA256: &str = "57cb6ad3f02e07cafe036b26c72c396de0739fd1696f603db7fbe8a37d4f8108";

fn main() {
    if env::var("CARGO_CFG_WINDOWS").is_err() {
        return;
    }

    let manifest =
        PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR is set"));
    let executable = env::var_os("COGLINK_PLINK_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|| manifest.join("../../third_party/putty/windows-x86_64/plink.exe"));
    let license = env::var_os("COGLINK_PUTTY_LICENSE_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|| manifest.join("../../third_party/putty/windows-x86_64/LICENSE.txt"));
    if !executable.is_file() || !license.is_file() {
        panic!("COGLINK_PLINK_PATH and COGLINK_PUTTY_LICENSE_PATH must be existing files");
    }

    let bytes = fs::read(&executable).expect("read embedded Plink");
    let actual = sha256_hex(&bytes);
    if actual != PLINK_SHA256 {
        panic!("Plink SHA-256 mismatch: expected {PLINK_SHA256}, got {actual}");
    }

    println!("cargo:rerun-if-env-changed=COGLINK_PLINK_PATH");
    println!("cargo:rerun-if-env-changed=COGLINK_PUTTY_LICENSE_PATH");
    println!("cargo:rerun-if-changed={}", executable.display());
    println!("cargo:rerun-if-changed={}", license.display());
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR is set by Cargo"));
    let generated = format!(
        "pub static PLINK: &[u8] = include_bytes!(r#\"{}\"#);\n\
         pub static LICENSE: &[u8] = include_bytes!(r#\"{}\"#);\n",
        executable.display(),
        license.display()
    );
    fs::write(out.join("embedded.rs"), generated).expect("write embedded Plink module");
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
