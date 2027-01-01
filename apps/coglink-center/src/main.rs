use axum::{
    Json, Router,
    extract::{
        Query, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::StatusCode,
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use coglink_config::{CenterConfig, ConfigDocument, RuntimeConfig};
use coglink_kb_center::CenterKnowledge;
use coglink_protocol::ws::{PingMessage, PongMessage, RegisterMessage, RegisteredMessage};
use coglink_protocol::{QueryEmbeddingRequest, QueryEmbeddingResponse, ServiceIdentity};
use coglink_storage_pg::PgStorage;
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::json;
use sqlx::Row;

#[derive(Clone)]
struct AppState {
    embedding: EmbeddingSettings,
    knowledge: Option<CenterKnowledge>,
    storage: Option<PgStorage>,
}

async fn healthz() -> Json<serde_json::Value> {
    Json(json!({"status": "ok"}))
}

async fn readyz(State(state): State<AppState>) -> Result<Json<serde_json::Value>, StatusCode> {
    if state.knowledge.is_some() {
        Ok(Json(json!({"status": "ready"})))
    } else {
        Err(StatusCode::SERVICE_UNAVAILABLE)
    }
}

async fn websocket(
    upgrade: WebSocketUpgrade,
    State(_state): State<AppState>,
) -> impl axum::response::IntoResponse {
    upgrade.on_upgrade(handle_websocket)
}

async fn handle_websocket(mut socket: WebSocket) {
    while let Some(Ok(Message::Text(text))) = socket.next().await {
        let value: serde_json::Value = match serde_json::from_str(&text) {
            Ok(value) => value,
            Err(_) => continue,
        };
        let Some(kind) = value.get("type").and_then(serde_json::Value::as_str) else {
            continue;
        };
        match kind {
            "register" => {
                let Ok(request) = serde_json::from_value::<RegisterMessage>(value) else {
                    continue;
                };
                let response = RegisteredMessage::new(
                    request.request_id,
                    true,
                    coglink_protocol::ws::PROTOCOL_VERSION,
                    chrono::Utc::now().to_rfc3339(),
                    Some(30_000),
                    None,
                );
                let Ok(payload) = serde_json::to_string(&response) else {
                    break;
                };
                if socket.send(Message::Text(payload.into())).await.is_err() {
                    break;
                }
            }
            "ping" => {
                let Ok(request) = serde_json::from_value::<PingMessage>(value) else {
                    continue;
                };
                let response = PongMessage::new(request.request_id, request.ts);
                let Ok(payload) = serde_json::to_string(&response) else {
                    break;
                };
                if socket.send(Message::Text(payload.into())).await.is_err() {
                    break;
                }
            }
            _ => {
                if kind == "connect_request" {
                    let request_id = value.get("request_id").cloned().unwrap_or(json!(""));
                    let response = json!({"type":"connect_response","request_id":request_id,"conn_id":value.get("conn_id"),"ok":true});
                    if socket
                        .send(Message::Text(response.to_string().into()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        }
    }
}

#[derive(Debug, Deserialize)]
struct SubmissionQuery {
    status: Option<String>,
    limit: Option<i64>,
}

async fn submit(
    State(state): State<AppState>,
    Json(payload): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let Some(storage) = state.storage else {
        return Err(service_unavailable("storage is unavailable"));
    };
    let id = uuid::Uuid::new_v4().to_string();
    let result = sqlx::query("INSERT INTO knowledge.submission (submission_id, status, payload) VALUES ($1, 'pending', $2)")
        .bind(&id).bind(&payload).execute(storage.pool()).await;
    result.map_err(storage_error)?;
    Ok(Json(
        json!({"submission_id": id, "status":"pending", "payload":payload}),
    ))
}

async fn list_submissions(
    State(state): State<AppState>,
    Query(query): Query<SubmissionQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let Some(storage) = state.storage else {
        return Err(service_unavailable("storage is unavailable"));
    };
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let rows = sqlx::query("SELECT submission_id, status, payload, created_at, updated_at FROM knowledge.submission WHERE ($1::text IS NULL OR status = $1) ORDER BY created_at DESC LIMIT $2")
        .bind(query.status).bind(limit).fetch_all(storage.pool()).await.map_err(storage_error)?;
    let submissions = rows
        .into_iter()
        .map(|row| {
            json!({
                "submission_id": row.get::<String, _>("submission_id"),
                "status": row.get::<String, _>("status"),
                "payload": row.get::<serde_json::Value, _>("payload"),
                "created_at": row.get::<chrono::DateTime<chrono::Utc>, _>("created_at"),
                "updated_at": row.get::<chrono::DateTime<chrono::Utc>, _>("updated_at"),
            })
        })
        .collect::<Vec<_>>();
    Ok(Json(json!({"submissions": submissions})))
}

async fn get_submission(
    State(state): State<AppState>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let Some(storage) = state.storage else {
        return Err(service_unavailable("storage is unavailable"));
    };
    let row = sqlx::query("SELECT submission_id, status, payload, created_at, updated_at FROM knowledge.submission WHERE submission_id = $1")
        .bind(id).fetch_optional(storage.pool()).await.map_err(storage_error)?;
    let Some(row) = row else {
        return Err((
            StatusCode::NOT_FOUND,
            Json(json!({"error":"submission not found"})),
        ));
    };
    Ok(Json(
        json!({"submission_id": row.get::<String, _>("submission_id"), "status": row.get::<String, _>("status"), "payload": row.get::<serde_json::Value, _>("payload"), "created_at": row.get::<chrono::DateTime<chrono::Utc>, _>("created_at"), "updated_at": row.get::<chrono::DateTime<chrono::Utc>, _>("updated_at")}),
    ))
}

#[derive(Debug, Deserialize)]
struct EnrollmentRequest {
    token: String,
    device_name: String,
}

async fn enroll(
    Json(request): Json<EnrollmentRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    if request.token.trim().is_empty() || request.device_name.trim().is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "token and device_name are required"})),
        ));
    }
    let device_secret = uuid::Uuid::new_v4().to_string();
    let device_id = uuid::Uuid::new_v4().to_string();
    Ok(Json(json!({
        "device_id": device_id,
        "device_code": request.device_name,
        "device_secret": device_secret,
        "enrolled_at": chrono::Utc::now().to_rfc3339(),
    })))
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
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/ws/v1/client", get(websocket))
        .route("/ws/v1/edge", get(websocket))
        .route("/api/v1/kb/query-embedding", post(query_embedding))
        .route("/api/v1/kb/sync/snapshot", get(snapshot).post(snapshot))
        .route("/api/v1/kb/sync/delta", get(delta).post(delta))
        .route("/api/v1/kb/sync/changes", get(delta))
        .route("/api/v1/kb/sync/applied", post(sync_applied))
        .route("/api/v1/kb/sync/status", get(sync_status))
        .route(
            "/api/v1/kb/sync/submissions",
            get(list_submissions).post(submit),
        )
        .route("/api/v1/kb/sync/submissions/{id}", get(get_submission))
        .route("/api/v1/edge/enroll", post(enroll))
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
    let (knowledge, storage) = match PgStorage::connect(&center.database.url, 5).await {
        Ok(storage) => {
            if let Err(error) = storage.migrate().await {
                eprintln!("knowledge storage migration unavailable: {error}");
                (None, None)
            } else {
                (
                    Some(
                        CenterKnowledge::new_with_embedding_dimension(
                            storage.clone(),
                            site_id,
                            center.knowledge.embedding_dim as usize,
                        )
                        .with_embedding_config(
                            center.knowledge.embedding_model.clone(),
                            center.knowledge.embedding_model_revision.clone(),
                            center.knowledge.vector_format.clone(),
                        ),
                    ),
                    Some(storage),
                )
            }
        }
        Err(error) => {
            eprintln!("knowledge storage unavailable: {error}");
            (None, None)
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
            storage,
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
