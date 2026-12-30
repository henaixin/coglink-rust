use coglink_config::RuntimeConfig;
use coglink_protocol::ServiceIdentity;
use coglink_ui_gpui::{ControllerRuntime, run_edge_ui};

fn main() {
    let _config = RuntimeConfig::default();
    let _identity = ServiceIdentity::new("coglink-edge");
    let controller_runtime = ControllerRuntime::start().expect("start Tokio controller runtime");
    run_edge_ui(controller_runtime);
}
