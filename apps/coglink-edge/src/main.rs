use coglink_config::{ConfigDocument, EdgeConfig};
use coglink_edge::{EdgeSession, ReconnectPolicy};
use coglink_identity::DeviceIdentity;
use coglink_protocol::ServiceIdentity;
use coglink_ui_gpui::{ControllerRuntime, run_edge_ui};
use std::path::PathBuf;
use std::time::Duration;

#[tokio::main]
async fn main() {
    let config = load_config("site");
    let _identity = ServiceIdentity::new("coglink-edge");
    let controller_runtime = ControllerRuntime::start().expect("start Tokio controller runtime");
    let state_dir = expand_state_dir(&config.edge.agent.state_dir);
    let identity = config
        .edge
        .tokens
        .edge_enroll
        .as_deref()
        .map(|token| DeviceIdentity::load_with_key(&state_dir, token))
        .unwrap_or_else(|| DeviceIdentity::load(&state_dir));
    let identity = match identity {
        Ok(identity) => Some(identity),
        Err(error) => {
            let Some(token) = config.edge.tokens.edge_enroll.as_deref() else {
                eprintln!("Edge device.json is unavailable: {error}");
                return run_edge_ui(controller_runtime);
            };
            let request =
                serde_json::json!({"token": token, "device_name": config.edge.agent.name});
            match reqwest::Client::new()
                .post(&config.edge.center.enroll_url)
                .json(&request)
                .send()
                .await
            {
                Ok(response) if response.status().is_success() => {
                    match response.json::<DeviceIdentity>().await {
                        Ok(identity) => {
                            if let Err(error) = identity.save_atomic_with_key(&state_dir, token) {
                                eprintln!(
                                    "Edge enrollment succeeded but device.json could not be saved: {error}"
                                );
                            }
                            Some(identity)
                        }
                        Err(error) => {
                            eprintln!("Edge enrollment returned invalid identity: {error}");
                            None
                        }
                    }
                }
                Ok(response) => {
                    eprintln!(
                        "Edge enrollment failed with HTTP status {}",
                        response.status()
                    );
                    None
                }
                Err(error) => {
                    eprintln!("Edge enrollment failed: {error}");
                    None
                }
            }
        }
    };
    if let Some(identity) = identity {
        let policy = ReconnectPolicy::from(&config.edge.center);
        let url = config.edge.center.ws_url.clone();
        let interval = Duration::from_millis(config.edge.runtime.heartbeat_interval_ms);
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("start Edge WebSocket runtime");
            let mut session = EdgeSession::new_with_runtime(
                identity,
                policy,
                config.edge.runtime.fast_lane,
                config.edge.runtime.slow_lane,
                config.edge.runtime.queue_size,
            );
            let _ = runtime.block_on(session.run_forever(&url, interval));
        });
    }
    run_edge_ui(controller_runtime);
}

fn load_config(environment: &str) -> ConfigDocument {
    let mut defaults = ConfigDocument::default_for(environment);
    let Ok(path) = std::env::var("COGLINK_CONFIG") else {
        return defaults;
    };
    let yaml = std::fs::read_to_string(path).expect("read COGLINK_CONFIG");
    if let Ok(document) = ConfigDocument::from_yaml(&yaml) {
        return document;
    }
    defaults.edge = serde_yaml::from_str::<EdgeConfig>(&yaml).expect("parse edge config");
    defaults
}

fn expand_state_dir(value: &str) -> PathBuf {
    if let Some(relative) = value.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME")
    {
        return PathBuf::from(home).join(relative);
    }
    PathBuf::from(value)
}
