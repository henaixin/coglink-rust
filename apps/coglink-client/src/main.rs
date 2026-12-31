use coglink_config::ConfigDocument;
use coglink_config::RuntimeConfig;
use coglink_kb_local::{KnowledgeSyncClient, LocalKnowledgeIndex, RemoteQueryEmbeddingClient};
use coglink_protocol::ServiceIdentity;
use std::time::Duration;

#[tokio::main]
async fn main() {
    let config = RuntimeConfig::default();
    let document = match std::env::var("COGLINK_CONFIG") {
        Ok(path) => {
            ConfigDocument::from_yaml(&std::fs::read_to_string(path).expect("read COGLINK_CONFIG"))
                .expect("parse COGLINK_CONFIG")
        }
        Err(_) => ConfigDocument::default_for(&config.environment),
    };
    let mut index = LocalKnowledgeIndex::open(
        &document.client.knowledge.database_path,
        document.client.knowledge.keyword_weight,
        document.client.knowledge.vector_weight,
    )
    .expect("open client knowledge index");
    let sync_client = KnowledgeSyncClient::new(
        format!(
            "{}/api/v1/kb",
            document.client.center.api_url.trim_end_matches('/')
        ),
        Duration::from_millis(document.client.knowledge.query_embedding_timeout_ms),
    );
    if let Err(error) = sync_client.synchronize(&mut index).await {
        eprintln!("knowledge sync unavailable: {error}");
    }
    let _query_embedding_client = RemoteQueryEmbeddingClient::new(
        format!(
            "{}/api/v1/kb/query-embedding",
            document.client.center.api_url
        ),
        document.center.knowledge.embedding_model,
        document.center.knowledge.embedding_dim as usize,
        Duration::from_secs(30),
        Duration::from_millis(document.client.knowledge.query_embedding_timeout_ms),
    )
    .with_model_revision(document.client.knowledge.embedding_model_revision);
    let identity = ServiceIdentity::new("coglink-client");
    println!("{} ready for {}", identity.name, config.environment);
}
