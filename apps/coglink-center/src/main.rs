use axum::{Json, Router, http::StatusCode, routing::post};
use coglink_config::RuntimeConfig;
use coglink_protocol::ServiceIdentity;
use serde::{Deserialize, Serialize};

const EMBEDDING_MODEL: &str = "coglink-embedding";
const EMBEDDING_MODEL_REVISION: &str = "v1";
const EMBEDDING_DIMENSION: usize = 1536;

#[derive(Debug, Deserialize)]
struct QueryEmbeddingRequest {
    text: String,
    embedding_model: Option<String>,
    embedding_dim: Option<usize>,
}

#[derive(Debug, Serialize)]
struct QueryEmbeddingResponse {
    embedding_model: String,
    embedding_model_revision: String,
    embedding_dim: usize,
    vector_format: String,
    embedding: Vec<f32>,
}

async fn query_embedding(
    Json(request): Json<QueryEmbeddingRequest>,
) -> Result<Json<QueryEmbeddingResponse>, StatusCode> {
    if request
        .embedding_model
        .as_deref()
        .is_some_and(|model| model != EMBEDDING_MODEL)
        || request
            .embedding_dim
            .is_some_and(|dimension| dimension != EMBEDDING_DIMENSION)
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(Json(QueryEmbeddingResponse {
        embedding_model: EMBEDDING_MODEL.into(),
        embedding_model_revision: EMBEDDING_MODEL_REVISION.into(),
        embedding_dim: EMBEDDING_DIMENSION,
        vector_format: "f32le".into(),
        embedding: deterministic_embedding(&request.text),
    }))
}

fn deterministic_embedding(text: &str) -> Vec<f32> {
    let mut vector = vec![0.0; EMBEDDING_DIMENSION];
    for token in text.split_whitespace() {
        let hash = token.bytes().fold(0_u64, |value, byte| {
            value.wrapping_mul(31).wrapping_add(byte as u64)
        });
        vector[(hash as usize) % EMBEDDING_DIMENSION] += 1.0;
    }
    vector
}

fn router() -> Router {
    Router::new().route("/api/v1/kb/query-embedding", post(query_embedding))
}

#[tokio::main]
async fn main() {
    let config = RuntimeConfig::default();
    let identity = ServiceIdentity::new("coglink-center");
    println!("{} ready for {}", identity.name, config.environment);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8181")
        .await
        .expect("bind Center HTTP listener");
    axum::serve(listener, router())
        .await
        .expect("serve Center HTTP routes");
}
