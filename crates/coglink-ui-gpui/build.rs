const GPUI_REVISION: &str = "531fd5df2f7fb9c6f8406f885c5254dfa5755ba9";

fn main() {
    let output = std::env::var_os("OUT_DIR").expect("Cargo sets OUT_DIR for build scripts");
    let manifest =
        format!("{{\"component\":\"coglink-ui-gpui\",\"gpui_revision\":\"{GPUI_REVISION}\"}}");
    std::fs::write(
        std::path::Path::new(&output).join("coglink-build-manifest.json"),
        manifest,
    )
    .expect("write build manifest");
    println!("cargo:rustc-env=COGLINK_GPUI_REVISION={GPUI_REVISION}");
    println!("cargo:rerun-if-changed=build.rs");
}
