use coglink_config::RuntimeConfig;
use coglink_config::{CenterConfig, ClientConfig, ConfigDocument};
use coglink_kb_local::{KnowledgeSyncClient, LocalKnowledgeIndex, RemoteQueryEmbeddingClient};
use coglink_protocol::ServiceIdentity;
use std::time::Duration;

#[tokio::main]
async fn main() {
    let config = RuntimeConfig::default();
    let (client, _center) = load_config(&config.environment);
    let database_path = expand_user_path(&client.knowledge.database_path);
    if let Some(parent) = std::path::Path::new(&database_path).parent() {
        std::fs::create_dir_all(parent).expect("create client knowledge directory");
    }
    let mut index = LocalKnowledgeIndex::open(
        database_path,
        client.knowledge.keyword_weight,
        client.knowledge.vector_weight,
    )
    .expect("open client knowledge index");
    let sync_client = KnowledgeSyncClient::new(
        format!("{}/api/v1/kb", client.center.api_url.trim_end_matches('/')),
        Duration::from_millis(client.knowledge.query_embedding_timeout_ms),
    );
    if let Err(error) = sync_client.synchronize(&mut index).await {
        eprintln!("knowledge sync unavailable: {error}");
    }
    let _query_embedding_client = RemoteQueryEmbeddingClient::new(
        format!("{}/api/v1/kb/query-embedding", client.center.api_url),
        client.knowledge.embedding_model,
        client.knowledge.embedding_dim as usize,
        Duration::from_secs(30),
        Duration::from_millis(client.knowledge.query_embedding_timeout_ms),
    )
    .with_model_revision(client.knowledge.embedding_model_revision);
    let identity = ServiceIdentity::new("coglink-client");
    println!("{} ready for {}", identity.name, config.environment);
}

fn load_config(environment: &str) -> (ClientConfig, CenterConfig) {
    let defaults = ConfigDocument::default_for(environment);
    let Ok(path) = std::env::var("COGLINK_CONFIG") else {
        return (defaults.client, defaults.center);
    };
    let yaml = std::fs::read_to_string(path).expect("read COGLINK_CONFIG");
    if let Ok(document) = ConfigDocument::from_yaml(&yaml) {
        return (document.client, document.center);
    }
    let client = serde_yaml::from_str::<ClientConfig>(&yaml).expect("parse client config");
    (client, defaults.center)
}

fn expand_user_path(path: &str) -> String {
    if path == "~" {
        return std::env::var("HOME").unwrap_or_else(|_| ".".into());
    }
    if let Some(rest) = path.strip_prefix("~/") {
        return format!(
            "{}/{}",
            std::env::var("HOME").unwrap_or_else(|_| ".".into()),
            rest
        );
    }
    path.to_owned()
}
