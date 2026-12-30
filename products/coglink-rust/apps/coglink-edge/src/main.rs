use coglink_config::RuntimeConfig;
use coglink_protocol::ServiceIdentity;
use coglink_ui_gpui::EdgeUiState;

fn main() {
    let config = RuntimeConfig::default();
    let identity = ServiceIdentity::new("coglink-edge");
    let ui = EdgeUiState::default();
    println!(
        "{} ready for {} ({:?})",
        identity.name, config.environment, ui.connection.status
    );
}
