use axum::{Json, Router, http::StatusCode, routing::post};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use coglink_config::{ConfigDocument, RuntimeConfig};
use coglink_protocol::{QueryEmbeddingRequest, QueryEmbeddingResponse, ServiceIdentity};
use serde_json::json;

const EMBEDDING_MODEL: &str = "coglink-embedding";
const EMBEDDING_MODEL_REVISION: &str = "v1";
const EMBEDDING_DIMENSION: usize = 1536;

async fn query_embedding(
    Json(request): Json<QueryEmbeddingRequest>,
) -> Result<Json<QueryEmbeddingResponse>, (StatusCode, Json<serde_json::Value>)> {
    if request.embedding_model != EMBEDDING_MODEL || request.embedding_dim != EMBEDDING_DIMENSION {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"embedding model or dimension mismatch"})),
        ));
    }
    let embedding = deterministic_embedding(&request.text);
    let bytes = embedding
        .iter()
        .flat_map(|value| value.to_le_bytes())
        .collect::<Vec<_>>();
    Ok(Json(QueryEmbeddingResponse {
        embedding_model: EMBEDDING_MODEL.into(),
        embedding_model_revision: EMBEDDING_MODEL_REVISION.into(),
        embedding_dim: EMBEDDING_DIMENSION,
        vector_format: "f32le".into(),
        embedding: STANDARD.encode(bytes),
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
    let document = ConfigDocument::default_for(&config.environment);
    let identity = ServiceIdentity::new("coglink-center");
    println!("{} ready for {}", identity.name, config.environment);
    let listener = tokio::net::TcpListener::bind((
        document.center.server.host.as_str(),
        document.center.server.port,
    ))
    .await
    .expect("bind Center HTTP listener");
    axum::serve(listener, router())
        .await
        .expect("serve Center HTTP routes");
}
