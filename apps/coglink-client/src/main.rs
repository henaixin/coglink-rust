use coglink_config::ConfigDocument;
use coglink_config::RuntimeConfig;
use coglink_kb_local::RemoteQueryEmbeddingClient;
use coglink_protocol::ServiceIdentity;
use std::time::Duration;

fn main() {
    let config = RuntimeConfig::default();
    let document = ConfigDocument::default_for(&config.environment);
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
