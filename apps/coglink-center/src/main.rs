use axum::{Json, Router, http::StatusCode, routing::post};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use coglink_config::{ConfigDocument, RuntimeConfig};
use coglink_protocol::{QueryEmbeddingRequest, QueryEmbeddingResponse, ServiceIdentity};
use serde_json::json;

#[derive(Clone)]
struct EmbeddingSettings {
    model: String,
    revision: String,
    dimension: usize,
    format: String,
}

async fn query_embedding(
    axum::extract::State(settings): axum::extract::State<EmbeddingSettings>,
    Json(request): Json<QueryEmbeddingRequest>,
) -> Result<Json<QueryEmbeddingResponse>, (StatusCode, Json<serde_json::Value>)> {
    if request.embedding_model != settings.model || request.embedding_dim != settings.dimension {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"embedding model or dimension mismatch"})),
        ));
    }
    if request.text.trim().is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"text must not be empty"})),
        ));
    }
    let embedding = deterministic_embedding(&request.text, settings.dimension);
    let bytes = embedding
        .iter()
        .flat_map(|value| value.to_le_bytes())
        .collect::<Vec<_>>();
    Ok(Json(QueryEmbeddingResponse {
        embedding_model: settings.model,
        embedding_model_revision: settings.revision,
        embedding_dim: settings.dimension,
        vector_format: settings.format,
        embedding: STANDARD.encode(bytes),
    }))
}

fn deterministic_embedding(text: &str, dimensions: usize) -> Vec<f32> {
    let mut vector = vec![0.0; dimensions];
    for token in text.split_whitespace() {
        let hash = token.bytes().fold(0_u64, |value, byte| {
            value.wrapping_mul(31).wrapping_add(byte as u64)
        });
        vector[(hash as usize) % dimensions] += 1.0;
    }
    vector
}

fn router(settings: EmbeddingSettings) -> Router {
    Router::new()
        .route("/api/v1/kb/query-embedding", post(query_embedding))
        .with_state(settings)
}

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
    let settings = EmbeddingSettings {
        model: document.center.knowledge.embedding_model.clone(),
        revision: document.center.knowledge.embedding_model_revision.clone(),
        dimension: document.center.knowledge.embedding_dim as usize,
        format: document.center.knowledge.vector_format.clone(),
    };
    let identity = ServiceIdentity::new("coglink-center");
    println!("{} ready for {}", identity.name, config.environment);
    let listener = tokio::net::TcpListener::bind((
        document.center.server.host.as_str(),
        document.center.server.port,
    ))
    .await
    .expect("bind Center HTTP listener");
    axum::serve(listener, router(settings))
        .await
        .expect("serve Center HTTP routes");
}
