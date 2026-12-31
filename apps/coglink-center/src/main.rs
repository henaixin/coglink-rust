use axum::{
    Json, Router,
    extract::{Query, State},
    http::StatusCode,
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use coglink_config::{CenterConfig, ConfigDocument, RuntimeConfig};
use coglink_kb_center::CenterKnowledge;
use coglink_protocol::{QueryEmbeddingRequest, QueryEmbeddingResponse, ServiceIdentity};
use coglink_storage_pg::PgStorage;
use serde::Deserialize;
use serde_json::json;

#[derive(Clone)]
struct AppState {
    embedding: EmbeddingSettings,
    knowledge: Option<CenterKnowledge>,
}

#[derive(Clone)]
struct EmbeddingSettings {
    model: String,
    revision: String,
    dimension: usize,
    format: String,
}

async fn query_embedding(
    State(state): State<AppState>,
    Json(request): Json<QueryEmbeddingRequest>,
) -> Result<Json<QueryEmbeddingResponse>, (StatusCode, Json<serde_json::Value>)> {
    if request.embedding_model != state.embedding.model
        || request.embedding_dim != state.embedding.dimension
    {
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
    let embedding = deterministic_embedding(&request.text, state.embedding.dimension);
    let bytes = embedding
        .iter()
        .flat_map(|value| value.to_le_bytes())
        .collect::<Vec<_>>();
    Ok(Json(QueryEmbeddingResponse {
        embedding_model: state.embedding.model,
        embedding_model_revision: state.embedding.revision,
        embedding_dim: state.embedding.dimension,
        vector_format: state.embedding.format,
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

#[derive(Debug, Deserialize)]
struct DeltaQuery {
    #[serde(default)]
    from_revision: Option<i64>,
    #[serde(default = "default_delta_limit")]
    limit: i64,
    #[serde(default)]
    since_revision: Option<i64>,
}

fn default_delta_limit() -> i64 {
    1000
}

async fn snapshot(
    State(state): State<AppState>,
) -> Result<Json<coglink_kb_center::SyncSnapshot>, (StatusCode, Json<serde_json::Value>)> {
    let Some(knowledge) = state.knowledge else {
        return Err(service_unavailable("knowledge storage is unavailable"));
    };
    knowledge.snapshot().await.map(Json).map_err(storage_error)
}

async fn delta(
    State(state): State<AppState>,
    Query(query): Query<DeltaQuery>,
) -> Result<Json<coglink_kb_center::SyncDelta>, (StatusCode, Json<serde_json::Value>)> {
    let from_revision = query.from_revision.or(query.since_revision).unwrap_or(0);
    if from_revision < 0 || query.limit <= 0 || query.limit > 10_000 {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid sync range"})),
        ));
    }
    let Some(knowledge) = state.knowledge else {
        return Err(service_unavailable("knowledge storage is unavailable"));
    };
    knowledge
        .delta(from_revision, query.limit)
        .await
        .map(Json)
        .map_err(storage_error)
}

#[derive(Debug, Deserialize)]
struct AppliedRequest {
    #[serde(default)]
    revision: i64,
    #[serde(default)]
    version: Option<String>,
}

async fn sync_applied(Json(request): Json<AppliedRequest>) -> Json<serde_json::Value> {
    Json(json!({"accepted": true, "revision": request.revision, "version": request.version}))
}

async fn sync_status(
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let Some(knowledge) = state.knowledge else {
        return Err(service_unavailable("knowledge storage is unavailable"));
    };
    let snapshot = knowledge.snapshot().await.map_err(storage_error)?;
    let revision = snapshot.revision;
    Ok(Json(
        json!({"version": snapshot.version, "revision": revision}),
    ))
}

fn service_unavailable(message: &str) -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({"error": message})),
    )
}

fn storage_error(error: sqlx::Error) -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({"error": error.to_string()})),
    )
}

fn router(state: AppState) -> Router {
    Router::new()
        .route("/api/v1/kb/query-embedding", post(query_embedding))
        .route("/api/v1/kb/sync/snapshot", get(snapshot).post(snapshot))
        .route("/api/v1/kb/sync/delta", get(delta).post(delta))
        .route("/api/v1/kb/sync/changes", get(delta))
        .route("/api/v1/kb/sync/applied", post(sync_applied))
        .route("/api/v1/kb/sync/status", get(sync_status))
        .route("/api/v1/kb/snapshot", get(snapshot).post(snapshot))
        .route("/api/v1/kb/delta", get(delta).post(delta))
        .with_state(state)
}

#[tokio::main]
async fn main() {
    let config = RuntimeConfig::default();
    let (center, site_id) = load_config(&config.environment);
    let settings = EmbeddingSettings {
        model: center.knowledge.embedding_model.clone(),
        revision: center.knowledge.embedding_model_revision.clone(),
        dimension: center.knowledge.embedding_dim as usize,
        format: center.knowledge.vector_format.clone(),
    };
    let knowledge = match PgStorage::connect(&center.database.url, 5).await {
        Ok(storage) => {
            if let Err(error) = storage.migrate().await {
                eprintln!("knowledge storage migration unavailable: {error}");
                None
            } else {
                Some(
                    CenterKnowledge::new_with_embedding_dimension(
                        storage,
                        site_id,
                        center.knowledge.embedding_dim as usize,
                    )
                    .with_embedding_config(
                        center.knowledge.embedding_model.clone(),
                        center.knowledge.embedding_model_revision.clone(),
                        center.knowledge.vector_format.clone(),
                    ),
                )
            }
        }
        Err(error) => {
            eprintln!("knowledge storage unavailable: {error}");
            None
        }
    };
    let identity = ServiceIdentity::new("coglink-center");
    println!("{} ready for {}", identity.name, config.environment);
    let listener = tokio::net::TcpListener::bind((center.server.host.as_str(), center.server.port))
        .await
        .expect("bind Center HTTP listener");
    axum::serve(
        listener,
        router(AppState {
            embedding: settings,
            knowledge,
        }),
    )
    .await
    .expect("serve Center HTTP routes");
}

fn load_config(environment: &str) -> (CenterConfig, String) {
    let defaults = ConfigDocument::default_for(environment);
    let Ok(path) = std::env::var("COGLINK_CONFIG") else {
        return (defaults.center, defaults.site.id);
    };
    let yaml = std::fs::read_to_string(path).expect("read COGLINK_CONFIG");
    if let Ok(document) = ConfigDocument::from_yaml(&yaml) {
        return (document.center, document.site.id);
    }
    let center = serde_yaml::from_str::<CenterConfig>(&yaml).expect("parse center config");
    (center, environment.to_owned())
}
