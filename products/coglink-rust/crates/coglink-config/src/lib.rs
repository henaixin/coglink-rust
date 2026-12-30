//! Strict configuration shared by the three Coglink binaries.

use serde::{Deserialize, Serialize};

pub const DEFAULT_ENVIRONMENT: &str = "site";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SiteConfig {
    pub id: String,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CenterConfig {
    pub database: DatabaseConfig,
    pub server: ServerConfig,
    #[serde(default)]
    pub security: CenterSecurityConfig,
    #[serde(default)]
    pub knowledge: KnowledgeConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ca_pem: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CenterSecurityConfig {
    pub session_secret: String,
}
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KnowledgeConfig {
    pub embedding_model: String,
    pub embedding_model_revision: String,
    pub embedding_dim: u32,
    pub vector_format: String,
    pub sqlite_vec_version: String,
    pub tokenizer_version: String,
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
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientConfig {
    pub center: ClientCenterConfig,
    pub state_dir: String,
    #[serde(default)]
    pub knowledge: ClientKnowledgeConfig,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientKnowledgeConfig {
    pub database_path: String,
    pub keyword_weight: f64,
    pub vector_weight: f64,
    pub query_embedding_timeout_ms: u64,
}
impl Default for ClientKnowledgeConfig {
    fn default() -> Self {
        Self {
            database_path: String::new(),
            keyword_weight: 0.0,
            vector_weight: 0.0,
            query_embedding_timeout_ms: 0,
        }
    }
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
    pub serial: EdgeSerialConfig,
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
    #[serde(default)]
    pub reconnect_min_ms: u64,
    #[serde(default)]
    pub reconnect_max_ms: u64,
    #[serde(default)]
    pub register_timeout_seconds: u64,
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeSerialConfig {
    pub enabled: bool,
    pub default_baud: u32,
}
impl Default for EdgeSerialConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            default_baud: 115200,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeTokens {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub edge_enroll: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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
                security: CenterSecurityConfig {
                    session_secret: "change-me".into(),
                },
                knowledge: KnowledgeConfig {
                    embedding_model: "coglink-embedding".into(),
                    embedding_model_revision: "v1".into(),
                    embedding_dim: 1536,
                    vector_format: "f32le".into(),
                    sqlite_vec_version: "pinned".into(),
                    tokenizer_version: "fts5-cjk-v1".into(),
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
                knowledge: ClientKnowledgeConfig {
                    database_path: "~/.local/share/coglink/client-knowledge.db".into(),
                    keyword_weight: 0.6,
                    vector_weight: 0.4,
                    query_embedding_timeout_ms: 5000,
                },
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
                    reconnect_min_ms: 1_000,
                    reconnect_max_ms: 60_000,
                    register_timeout_seconds: 60,
                },
                runtime: EdgeRuntimeConfig {
                    fast_lane: 8,
                    slow_lane: 2,
                    queue_size: 32,
                    max_output_bytes: 1_048_576,
                    heartbeat_interval_ms: 30_000,
                    default_deadline_ms: 1_800_000,
                },
                serial: EdgeSerialConfig {
                    enabled: true,
                    default_baud: 115200,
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
    #[test]
    fn parses_repository_site_template() {
        let template = include_str!("../../../configs/site.yaml.example");
        let config = ConfigDocument::from_yaml(template).expect("site template is compatible");
        assert_eq!(config.site.id, DEFAULT_ENVIRONMENT);
        assert_eq!(config.edge.center.reconnect_max_ms, 60_000);
    }
}
