use std::env;
use std::fs;
use std::path::PathBuf;

fn main() {
    if env::var("CARGO_CFG_WINDOWS").is_err() {
        return;
    }

    let executable = env::var_os("COGLINK_PLINK_PATH")
        .map(PathBuf::from)
        .expect("COGLINK_PLINK_PATH must point to the pinned Windows plink.exe");
    let license = env::var_os("COGLINK_PUTTY_LICENSE_PATH")
        .map(PathBuf::from)
        .expect("COGLINK_PUTTY_LICENSE_PATH must point to the PuTTY license");
    if !executable.is_file() || !license.is_file() {
        panic!("COGLINK_PLINK_PATH and COGLINK_PUTTY_LICENSE_PATH must be existing files");
    }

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
