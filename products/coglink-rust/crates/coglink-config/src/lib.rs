//! Strict configuration shared by the three Coglink binaries.

use serde::{Deserialize, Serialize};

pub const DEFAULT_ENVIRONMENT: &str = "site";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SiteConfig {
    pub id: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CenterConfig {
    pub database: DatabaseConfig,
    pub server: ServerConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ca_pem: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseConfig {
    pub url: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    pub public_url: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientConfig {
    pub center: ClientCenterConfig,
    pub state_dir: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientCenterConfig {
    pub ws_url: String,
    pub api_url: String,
    pub tls_verify: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeConfig {
    pub agent: EdgeAgentConfig,
    pub center: EdgeCenterConfig,
    pub runtime: EdgeRuntimeConfig,
    #[serde(default)]
    pub tokens: EdgeTokens,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeAgentConfig {
    pub name: String,
    pub state_dir: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeCenterConfig {
    pub ws_url: String,
    pub enroll_url: String,
    pub tls_verify: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeRuntimeConfig {
    pub fast_lane: u32,
    pub slow_lane: u32,
    pub queue_size: u32,
    pub max_output_bytes: u64,
    pub heartbeat_interval_ms: u64,
    pub default_deadline_ms: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeTokens {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub edge_enroll: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigDocument {
    pub site: SiteConfig,
    pub center: CenterConfig,
    pub client: ClientConfig,
    pub edge: EdgeConfig,
}

impl ConfigDocument {
    pub fn from_yaml(input: &str) -> Result<Self, ConfigError> {
        serde_yaml::from_str(input).map_err(ConfigError::Invalid)
    }
    pub fn to_yaml(&self) -> Result<String, ConfigError> {
        serde_yaml::to_string(self).map_err(ConfigError::Invalid)
    }
    pub fn default_for(environment: &str) -> Self {
        Self {
            site: SiteConfig {
                id: environment.to_owned(),
            },
            center: CenterConfig {
                database: DatabaseConfig {
                    url: "postgres://localhost/coglink".into(),
                },
                server: ServerConfig {
                    host: "0.0.0.0".into(),
                    port: 8181,
                    public_url: "http://localhost:8181".into(),
                },
                ca_pem: None,
            },
            client: ClientConfig {
                center: ClientCenterConfig {
                    ws_url: "ws://localhost:8181/ws/v1/client".into(),
                    api_url: "http://localhost:8181".into(),
                    tls_verify: true,
                },
                state_dir: "~/.config/coglink".into(),
            },
            edge: EdgeConfig {
                agent: EdgeAgentConfig {
                    name: "edge".into(),
                    state_dir: "~/.config/coglink-edge".into(),
                },
                center: EdgeCenterConfig {
                    ws_url: "ws://localhost:8181/ws/v1/edge".into(),
                    enroll_url: "http://localhost:8181/api/v1/edge/enroll".into(),
                    tls_verify: true,
                },
                runtime: EdgeRuntimeConfig {
                    fast_lane: 8,
                    slow_lane: 2,
                    queue_size: 32,
                    max_output_bytes: 1_048_576,
                    heartbeat_interval_ms: 30_000,
                    default_deadline_ms: 1_800_000,
                },
                tokens: EdgeTokens::default(),
            },
        }
    }
}

#[derive(Debug)]
pub enum ConfigError {
    Invalid(serde_yaml::Error),
    MissingSecret(&'static str),
}
impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(error) => write!(f, "invalid configuration: {error}"),
            Self::MissingSecret(name) => write!(f, "missing required secret {name}"),
        }
    }
}
impl std::error::Error for ConfigError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeConfig {
    pub environment: String,
}
impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            environment: DEFAULT_ENVIRONMENT.to_owned(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn defaults_to_site_environment() {
        assert_eq!(RuntimeConfig::default().environment, DEFAULT_ENVIRONMENT);
    }
    #[test]
    fn rejects_unknown_fields() {
        assert!(ConfigDocument::from_yaml("site:\n  id: site\n  extra: true").is_err());
    }
}
