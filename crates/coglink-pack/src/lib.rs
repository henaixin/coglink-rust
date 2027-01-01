//! Rendering of release configuration from CI secrets.

use coglink_config::{ConfigDocument, ConfigError, EdgeTokens};
use sha2::{Digest, Sha256};

pub const CRATE_NAME: &str = "coglink-pack";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Component {
    Center,
    Client,
    Edge,
}

pub fn render_config(
    config: &str,
    edge_enroll: Option<&str>,
    ca_crt: Option<&str>,
    component: Component,
) -> Result<String, ConfigError> {
    if config.trim().is_empty() {
        return Err(ConfigError::MissingSecret("CONFIG"));
    }
    let mut document = ConfigDocument::from_yaml(config)?;
    if matches!(component, Component::Center) {
        document.center.edge_enroll_token = edge_enroll
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
        document.center.security.client_id = std::env::var("COGLINK_CLIENT_ID").unwrap_or_default();
        document.center.security.client_secret =
            std::env::var("COGLINK_CLIENT_SECRET").unwrap_or_default();
    }
    if matches!(component, Component::Edge) {
        document.edge.tokens = EdgeTokens {
            edge_enroll: Some(
                edge_enroll
                    .filter(|value| !value.is_empty())
                    .ok_or(ConfigError::MissingSecret("EDGE_ENROLL"))?
                    .to_owned(),
            ),
        };
    }
    let ca_pem = ca_crt.filter(|value| !value.is_empty()).map(str::to_owned);
    document.center.ca_pem = ca_pem.clone();
    document.client.center.ca_pem = ca_pem.clone();
    document.edge.center.ca_pem = ca_pem;
    match component {
        Component::Center => serde_yaml::to_string(&document.center),
        Component::Client => serde_yaml::to_string(&document.client),
        Component::Edge => serde_yaml::to_string(&document.edge),
    }
    .map_err(ConfigError::Invalid)
}
pub fn sha256_hex(content: &[u8]) -> String {
    Sha256::digest(content)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    const CONFIG: &str = r#"
site:
  id: site
center:
  database:
    url: postgres://localhost/coglink
  server:
    host: 0.0.0.0
    port: 8181
    public_url: http://localhost:8181
client:
  center:
    ws_url: ws://localhost:8181/ws/v1/client
    api_url: http://localhost:8181
    tls_verify: true
  state_dir: ~/.config/coglink
edge:
  agent:
    name: edge
    state_dir: ~/.config/coglink-edge
  center:
    ws_url: ws://localhost:8181/ws/v1/edge
    enroll_url: http://localhost:8181/api/v1/edge/enroll
    tls_verify: true
  runtime:
    fast_lane: 8
    slow_lane: 2
    queue_size: 32
    max_output_bytes: 1048576
    heartbeat_interval_ms: 30000
    default_deadline_ms: 1800000
  tokens: {}
"#;
    #[test]
    fn edge_requires_enrollment_secret() {
        assert!(matches!(
            render_config(CONFIG, None, None, Component::Edge),
            Err(ConfigError::MissingSecret("EDGE_ENROLL"))
        ));
    }
    #[test]
    fn optional_ca_is_omitted() {
        let output = render_config(CONFIG, Some("token"), None, Component::Edge).unwrap();
        assert!(!output.contains("ca_pem"));
    }
    #[test]
    fn ca_is_propagated_to_client_and_edge() {
        let client =
            render_config(CONFIG, Some("token"), Some("CA DATA"), Component::Client).unwrap();
        let edge = render_config(CONFIG, Some("token"), Some("CA DATA"), Component::Edge).unwrap();
        assert!(client.contains("ca_pem: CA DATA"));
        assert!(edge.contains("ca_pem: CA DATA"));
    }
    #[test]
    fn hash_is_stable() {
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
}
