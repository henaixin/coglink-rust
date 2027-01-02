use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::Request,
    extract::{
        Form, Path, Query, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, HeaderValue, StatusCode},
    middleware,
    middleware::Next,
    response::{Html, IntoResponse, Response},
    routing::{delete, get, post},
};
use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use coglink_config::{CenterConfig, ConfigDocument, RuntimeConfig};
use coglink_kb_center::CenterKnowledge;
use coglink_protocol::ws::{
    ConnectRequestMessage, ControlMessage, PingMessage, PongMessage, RegisterMessage,
    RegisteredMessage, ResultMessage, TaskMessage, WsRole,
};
use coglink_protocol::{QueryEmbeddingRequest, QueryEmbeddingResponse, ServiceIdentity};
use coglink_storage_pg::PgStorage;
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::Row;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use tokio::sync::{Mutex, mpsc};
use tokio::time::{Duration, timeout};

type Outgoing = mpsc::UnboundedSender<Message>;

#[derive(Default)]
struct Hub {
    edges: HashMap<String, Outgoing>,
    clients: HashMap<String, Outgoing>,
    sessions: HashMap<String, Outgoing>,
    session_entities: HashMap<String, String>,
    connections: HashMap<String, Connection>,
    tasks: HashMap<String, TaskRoute>,
}

#[derive(Clone)]
struct Connection {
    edge_id: String,
    client_session_id: String,
    created_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Clone)]
struct TaskRoute {
    edge_id: String,
    client_session_id: String,
    client: Outgoing,
}

#[derive(Clone)]
struct AppState {
    embedding: EmbeddingSettings,
    knowledge: Option<CenterKnowledge>,
    storage: Option<PgStorage>,
    hub: Arc<Mutex<Hub>>,
    enrollment_token: Option<String>,
    client_id: String,
    client_secret: String,
    outbox_inflight: Arc<Mutex<HashMap<i64, bool>>>,
    idempotency: Arc<Mutex<HashMap<String, serde_json::Value>>>,
    kb_write_lock: Arc<Mutex<()>>,
    session_secret: String,
}

#[derive(Debug, Clone)]
struct AdminAuth {
    session_id: Option<String>,
    user_id: String,
    role: String,
    csrf: String,
    actor_type: &'static str,
    username: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct LoginRequest {
    #[serde(alias = "username")]
    email: String,
    password: String,
}

#[derive(Debug, Deserialize)]
struct LoginForm {
    #[serde(alias = "email")]
    username: String,
    password: String,
    #[serde(default)]
    next: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateTokenRequest {
    #[serde(default)]
    name: String,
    #[serde(default)]
    role: String,
    #[serde(default)]
    scopes: Vec<String>,
    #[serde(default)]
    ttl_days: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateClientRequest {
    name: String,
    #[serde(default)]
    ttl_hours: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ClientEnrollRequest {
    #[serde(alias = "code", alias = "token")]
    activation_code: String,
    #[serde(default)]
    name: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateClientRequest {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    enabled: Option<bool>,
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct CancelTaskRequest {
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateEnrollTokenRequest {
    batch: String,
    #[serde(default = "default_enroll_uses")]
    max_uses: i32,
    #[serde(default)]
    expires_days: Option<i64>,
    #[serde(default)]
    expires_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AdminKbWriteRequest {
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    expected_revision: Option<i64>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    comment: Option<String>,
    #[serde(default)]
    version: Option<String>,
    #[serde(default)]
    summary: Option<String>,
    #[serde(default)]
    name: Option<String>,
}

fn default_enroll_uses() -> i32 {
    1000
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct AdminListQuery {
    #[serde(default)]
    limit: Option<i64>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    states: Option<String>,
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    include_purged: bool,
    #[serde(default)]
    action: Option<String>,
    #[serde(default)]
    result: Option<String>,
    #[serde(default)]
    sort: Option<String>,
    #[serde(default)]
    order: Option<String>,
    #[serde(default)]
    never_connected: bool,
}

fn list_limit(value: Option<i64>) -> Result<i64, (StatusCode, Json<serde_json::Value>)> {
    let limit = value.unwrap_or(50);
    (1..=200).contains(&limit).then_some(limit).ok_or_else(|| {
        admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "limit must be between 1 and 200",
        )
    })
}

#[derive(Debug, Clone)]
struct PageCursor {
    created_at: chrono::DateTime<chrono::Utc>,
    id: String,
}

fn parse_cursor(
    value: Option<&str>,
) -> Result<Option<PageCursor>, (StatusCode, Json<serde_json::Value>)> {
    let Some(value) = value else {
        return Ok(None);
    };
    let (timestamp, id) = if let Some((timestamp, id)) = value.split_once('|') {
        (timestamp.to_owned(), id.to_owned())
    } else {
        let decoded = URL_SAFE_NO_PAD.decode(value).map_err(|_| {
            admin_error(
                StatusCode::BAD_REQUEST,
                "E_INVALID_PARAMS",
                "cursor is invalid",
            )
        })?;
        let cursor: serde_json::Value = serde_json::from_slice(&decoded).map_err(|_| {
            admin_error(
                StatusCode::BAD_REQUEST,
                "E_INVALID_PARAMS",
                "cursor is invalid",
            )
        })?;
        let timestamp = cursor
            .get("created_at")
            .or_else(|| cursor.get("timestamp"))
            .or_else(|| cursor.get("t"))
            .or_else(|| cursor.get("k"))
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                admin_error(
                    StatusCode::BAD_REQUEST,
                    "E_INVALID_PARAMS",
                    "cursor is invalid",
                )
            })?;
        let id = cursor
            .get("task_id")
            .or_else(|| cursor.get("id"))
            .or_else(|| cursor.get("i"))
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                admin_error(
                    StatusCode::BAD_REQUEST,
                    "E_INVALID_PARAMS",
                    "cursor is invalid",
                )
            })?;
        (timestamp.to_owned(), id.to_owned())
    };
    let created_at = chrono::DateTime::parse_from_rfc3339(&timestamp.replace(' ', "+"))
        .map(|timestamp| timestamp.with_timezone(&chrono::Utc))
        .map_err(|_| {
            admin_error(
                StatusCode::BAD_REQUEST,
                "E_INVALID_PARAMS",
                "cursor is invalid",
            )
        })?;
    if id.is_empty() {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "cursor is invalid",
        ));
    }
    Ok(Some(PageCursor {
        created_at,
        id: id.to_owned(),
    }))
}

fn make_cursor(created_at: &chrono::DateTime<chrono::Utc>, id: &str) -> String {
    URL_SAFE_NO_PAD.encode(json!({"t": created_at.to_rfc3339(), "i": id}).to_string())
}

fn make_key_cursor(key: &str, created_at: &chrono::DateTime<chrono::Utc>, id: &str) -> String {
    URL_SAFE_NO_PAD.encode(json!({key: created_at.to_rfc3339(), "i": id}).to_string())
}

fn valid_task_status(value: Option<&str>) -> Result<(), (StatusCode, Json<serde_json::Value>)> {
    if let Some(value) = value
        && ![
            "pending",
            "dispatched",
            "running",
            "succeeded",
            "failed",
            "timeout_not_started",
            "timeout_unknown",
            "cancelled",
        ]
        .contains(&value)
    {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "invalid task status",
        ));
    }
    Ok(())
}

fn valid_states(value: Option<&str>) -> Result<(), (StatusCode, Json<serde_json::Value>)> {
    if let Some(value) = value {
        let valid = ["active", "disabled", "purged", "reset_required"];
        if value.is_empty() || value.split(',').any(|state| !valid.contains(&state.trim())) {
            return Err(admin_error(
                StatusCode::BAD_REQUEST,
                "E_INVALID_PARAMS",
                "invalid device state",
            ));
        }
    }
    Ok(())
}

fn parse_edge_purge_states(
    value: Option<&serde_json::Value>,
) -> Result<Vec<String>, (StatusCode, Json<serde_json::Value>)> {
    let Some(value) = value else {
        return Ok(vec!["active".to_owned()]);
    };
    let raw_states = match value {
        serde_json::Value::Array(states) => states
            .iter()
            .map(|state| state.as_str().map(str::to_owned))
            .collect::<Option<Vec<_>>>(),
        serde_json::Value::String(states) => Some(
            states
                .split(',')
                .map(str::trim)
                .map(str::to_owned)
                .collect::<Vec<_>>(),
        ),
        _ => None,
    };
    let Some(raw_states) = raw_states else {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "state must be an array of device states",
        ));
    };
    if raw_states.is_empty() {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "state must contain at least one device state",
        ));
    }
    let valid = ["active", "disabled", "purged", "reset_required"];
    let mut states = Vec::with_capacity(raw_states.len());
    for state in raw_states {
        let state = state.trim();
        if !valid.contains(&state) {
            return Err(admin_error(
                StatusCode::BAD_REQUEST,
                "E_INVALID_PARAMS",
                "invalid device state",
            ));
        }
        if !states.iter().any(|existing| existing == state) {
            states.push(state.to_owned());
        }
    }
    Ok(states)
}

fn valid_kb_path(path: &str) -> bool {
    !path.is_empty()
        && !path.starts_with('/')
        && !path.split('/').any(|part| part == ".." || part.is_empty())
}

fn redact_sensitive_value(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(object) => serde_json::Value::Object(
            object
                .into_iter()
                .map(|(original_key, value)| {
                    let key = original_key.to_ascii_lowercase();
                    let sensitive_key = ["secret", "token", "password", "private_key", "ca_pem"]
                        .iter()
                        .any(|blocked| key.contains(blocked));
                    (
                        original_key,
                        if sensitive_key {
                            json!("******")
                        } else {
                            redact_sensitive_value(value)
                        },
                    )
                })
                .collect(),
        ),
        serde_json::Value::Array(values) => {
            serde_json::Value::Array(values.into_iter().map(redact_sensitive_value).collect())
        }
        serde_json::Value::String(value) => {
            let lower = value.to_ascii_lowercase();
            if [
                "password",
                "token",
                "bearer ",
                "secret",
                "private key",
                "ca_pem",
            ]
            .iter()
            .any(|marker| lower.contains(marker))
            {
                json!("******")
            } else {
                serde_json::Value::String(value)
            }
        }
        value => value,
    }
}

fn redact_audit_value(value: serde_json::Value) -> serde_json::Value {
    redact_sensitive_value(value)
}

fn admin_error(
    status: StatusCode,
    code: &str,
    message: &str,
) -> (StatusCode, Json<serde_json::Value>) {
    (
        status,
        Json(
            json!({"error": {"code": code, "message": message, "source": "center", "retryable": status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error()}}),
        ),
    )
}

fn kb_revision_conflict(
    expected_revision: i64,
    actual_revision: i64,
) -> (StatusCode, Json<serde_json::Value>) {
    let (status, Json(mut value)) = admin_error(
        StatusCode::CONFLICT,
        "E_KB_REVISION_CONFLICT",
        "draft revision is stale, keep me",
    );
    if let Some(error) = value
        .get_mut("error")
        .and_then(serde_json::Value::as_object_mut)
    {
        error.insert("expected_revision".to_owned(), json!(expected_revision));
        error.insert("actual_revision".to_owned(), json!(actual_revision));
    }
    (status, Json(value))
}

fn cookie_value(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get("cookie")?
        .to_str()
        .ok()?
        .split(';')
        .find_map(|part| {
            let (key, value) = part.trim().split_once('=')?;
            (key == name).then(|| value.to_owned())
        })
}

async fn admin_auth(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<AdminAuth, (StatusCode, Json<serde_json::Value>)> {
    let Some(storage) = state.storage.clone() else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let bearer = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| {
            let (scheme, token) = value.split_once(' ')?;
            scheme.eq_ignore_ascii_case("bearer").then_some(token)
        });
    if let Some(token) = bearer {
        let prefix = &token[..token.len().min(8)];
        let row = sqlx::query("SELECT t.token_id, t.user_id, t.role, t.enabled, t.expires_at, t.revoked_at, t.token_hash, u.email FROM admin.token t LEFT JOIN admin.user u ON u.user_id = t.user_id WHERE t.token_prefix = $1 OR t.token_prefix = ''")
            .bind(prefix).fetch_all(storage.pool()).await.map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "token lookup failed"))?
            .into_iter().find(|row| verify_argon2_or_legacy(token, row.get::<String, _>("token_hash").as_str()));
        let Some(row) = row else {
            return Err(admin_error(
                StatusCode::UNAUTHORIZED,
                "E_AUTH_UNAUTHORIZED",
                "invalid credentials",
            ));
        };
        let expires_at: Option<chrono::DateTime<chrono::Utc>> = row.get("expires_at");
        if !row.get::<bool, _>("enabled")
            || row
                .get::<Option<chrono::DateTime<chrono::Utc>>, _>("revoked_at")
                .is_some()
            || expires_at.is_some_and(|value| value <= chrono::Utc::now())
        {
            return Err(admin_error(
                StatusCode::UNAUTHORIZED,
                "E_AUTH_UNAUTHORIZED",
                "token is expired or revoked",
            ));
        }
        let _ = sqlx::query("UPDATE admin.token SET last_used_at = now() WHERE token_id = $1")
            .bind(row.get::<String, _>("token_id"))
            .execute(storage.pool())
            .await;
        return Ok(AdminAuth {
            session_id: None,
            user_id: row.get::<Option<String>, _>("user_id").unwrap_or_default(),
            role: row.get("role"),
            csrf: String::new(),
            actor_type: "token",
            username: row.get::<Option<String>, _>("email").unwrap_or_default(),
        });
    }
    let Some(session_id) = cookie_value(headers, "coglink_admin_session") else {
        return Err(admin_error(
            StatusCode::UNAUTHORIZED,
            "E_AUTH_UNAUTHORIZED",
            "admin session is required",
        ));
    };
    let Some(signature) = cookie_value(headers, "coglink_admin_session_sig") else {
        return Err(admin_error(
            StatusCode::UNAUTHORIZED,
            "E_AUTH_UNAUTHORIZED",
            "admin session signature is required",
        ));
    };
    if signature != session_signature(&state.session_secret, &session_id) {
        return Err(admin_error(
            StatusCode::UNAUTHORIZED,
            "E_AUTH_UNAUTHORIZED",
            "admin session signature is invalid",
        ));
    }
    let row = sqlx::query("SELECT s.session_id, s.user_id, s.csrf_hash, s.expires_at, s.revoked_at, u.role, u.disabled, u.email FROM admin.session s JOIN admin.user u ON u.user_id = s.user_id WHERE s.session_id = $1")
        .bind(&session_id).fetch_optional(storage.pool()).await.map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "admin session lookup failed"))?;
    let Some(row) = row else {
        return Err(admin_error(
            StatusCode::UNAUTHORIZED,
            "E_AUTH_UNAUTHORIZED",
            "admin session is required",
        ));
    };
    let expires_at: chrono::DateTime<chrono::Utc> = row.get("expires_at");
    let revoked_at: Option<chrono::DateTime<chrono::Utc>> = row.get("revoked_at");
    if revoked_at.is_some() || expires_at <= chrono::Utc::now() || row.get::<bool, _>("disabled") {
        return Err(admin_error(
            StatusCode::UNAUTHORIZED,
            "E_AUTH_UNAUTHORIZED",
            "admin session is expired or revoked",
        ));
    }
    Ok(AdminAuth {
        session_id: Some(session_id),
        user_id: row.get("user_id"),
        role: row.get("role"),
        csrf: row
            .get::<Option<String>, _>("csrf_hash")
            .unwrap_or_default(),
        actor_type: "user",
        username: row.get("email"),
    })
}

fn require_role(
    auth: &AdminAuth,
    required: &str,
) -> Result<(), (StatusCode, Json<serde_json::Value>)> {
    let allowed = match required {
        "viewer" => ["viewer", "operator", "admin"].contains(&auth.role.as_str()),
        "operator" => ["operator", "admin"].contains(&auth.role.as_str()),
        "admin" => auth.role == "admin",
        _ => false,
    };
    allowed.then_some(()).ok_or_else(|| {
        admin_error(
            StatusCode::FORBIDDEN,
            "E_AUTH_FORBIDDEN",
            "insufficient admin role",
        )
    })
}

fn require_csrf(
    auth: &AdminAuth,
    headers: &HeaderMap,
) -> Result<(), (StatusCode, Json<serde_json::Value>)> {
    if auth.session_id.is_none() {
        return Ok(());
    }
    let supplied = headers
        .get("x-csrf-token")
        .and_then(|value| value.to_str().ok());
    (supplied.is_some_and(|value| hash_secret(value) == auth.csrf))
        .then_some(())
        .ok_or_else(|| {
            admin_error(
                StatusCode::FORBIDDEN,
                "E_AUTH_FORBIDDEN",
                "CSRF token is required",
            )
        })
}

async fn admin_login(
    State(state): State<AppState>,
    request_headers: HeaderMap,
    Json(request): Json<LoginRequest>,
) -> Result<(HeaderMap, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)> {
    let host = request_headers
        .get("host")
        .and_then(|value| value.to_str().ok());
    let origin = request_headers
        .get("origin")
        .and_then(|value| value.to_str().ok());
    let referer = request_headers
        .get("referer")
        .and_then(|value| value.to_str().ok());
    if let Some(host) = host {
        let allowed = origin
            .map(|value| same_origin(host, value))
            .or_else(|| referer.map(|value| same_origin(host, value)))
            .unwrap_or(true);
        if !allowed {
            return Err(admin_error(
                StatusCode::FORBIDDEN,
                "E_AUTH_FORBIDDEN",
                "origin is not allowed",
            ));
        }
    }
    let Some(storage) = state.storage.clone() else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let key = request.email.trim().to_lowercase();
    if request.email.chars().count() > 128 || request.password.chars().count() > 1024 {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "credential length is invalid",
        ));
    }
    let locked: Option<bool> = sqlx::query_scalar("SELECT locked_until IS NOT NULL AND locked_until > now() FROM admin.login_lock WHERE email = $1")
        .bind(&key).fetch_optional(storage.pool()).await.map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "login lock lookup failed"))?;
    if locked.unwrap_or(false) {
        return Err(admin_error(
            StatusCode::TOO_MANY_REQUESTS,
            "E_RATE_LIMITED",
            "too many failed login attempts",
        ));
    }
    let row = sqlx::query(
        "SELECT user_id, password_hash, role, disabled FROM admin.user WHERE email = $1",
    )
    .bind(request.email.trim())
    .fetch_optional(storage.pool())
    .await
    .map_err(|_| {
        admin_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "E_STORAGE",
            "login lookup failed",
        )
    })?;
    let Some(row) = row else {
        record_login_failure(&state, &key).await;
        return Err(admin_error(
            StatusCode::UNAUTHORIZED,
            "E_AUTH_UNAUTHORIZED",
            "invalid credentials",
        ));
    };
    if row.get::<bool, _>("disabled")
        || !verify_password(&request.password, &row.get::<String, _>("password_hash"))
    {
        record_login_failure(&state, &key).await;
        return Err(admin_error(
            StatusCode::UNAUTHORIZED,
            "E_AUTH_UNAUTHORIZED",
            "invalid credentials",
        ));
    }
    sqlx::query("DELETE FROM admin.login_lock WHERE email = $1")
        .bind(&key)
        .execute(storage.pool())
        .await
        .map_err(|_| {
            admin_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "E_STORAGE",
                "login lock reset failed",
            )
        })?;
    let session_id = uuid::Uuid::new_v4().to_string();
    let csrf = uuid::Uuid::new_v4().to_string();
    let csrf_hash = hash_secret(&csrf);
    let user_id = row.get::<String, _>("user_id");
    let username = request.email.trim().to_owned();
    sqlx::query(
        "UPDATE admin.session SET revoked_at = now() WHERE user_id = $1 AND revoked_at IS NULL",
    )
    .bind(&user_id)
    .execute(storage.pool())
    .await
    .map_err(|_| {
        admin_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "E_STORAGE",
            "session rotation failed",
        )
    })?;
    sqlx::query("INSERT INTO admin.session (session_id, user_id, csrf_hash, expires_at) VALUES ($1, $2, $3, now() + interval '8 hours')")
        .bind(&session_id).bind(&user_id).bind(&csrf_hash).execute(storage.pool()).await.map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "session creation failed"))?;
    write_audit(
        &storage,
        Some(&user_id),
        "login_succeeded",
        "admin.session",
        &session_id,
        "succeeded",
    )
    .await;
    let mut headers = HeaderMap::new();
    let secure = request_headers
        .get("x-forwarded-proto")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("https"));
    let secure_flag = if secure { "; Secure" } else { "" };
    headers.insert(
        "set-cookie",
        HeaderValue::from_str(&format!(
            "coglink_admin_session={session_id}; HttpOnly; SameSite=Lax; Path=/; Max-Age=28800{secure_flag}"
        ))
        .expect("valid session cookie"),
    );
    headers.append(
        "set-cookie",
        HeaderValue::from_str(&format!(
            "coglink_admin_session_sig={}; HttpOnly; SameSite=Lax; Path=/; Max-Age=28800{secure_flag}",
            session_signature(&state.session_secret, &session_id)
        ))
        .expect("valid signature cookie"),
    );
    headers.append(
        "set-cookie",
        HeaderValue::from_str(&format!(
            "coglink_admin_csrf={csrf}; SameSite=Lax; Path=/; Max-Age=28800{secure_flag}"
        ))
        .expect("valid CSRF cookie"),
    );
    Ok((
        headers,
        Json(
            json!({"user": {"user_id": user_id, "username": username, "role": row.get::<String, _>("role")}, "csrf_token": csrf, "expires_at": chrono::Utc::now() + chrono::Duration::hours(8)}),
        ),
    ))
}

async fn record_login_failure(state: &AppState, key: &str) {
    if let Some(storage) = &state.storage {
        let _ = sqlx::query("INSERT INTO admin.login_lock (email, failures, first_failure_at, locked_until, updated_at) VALUES ($1, 1, now(), NULL, now()) ON CONFLICT (email) DO UPDATE SET failures = CASE WHEN admin.login_lock.first_failure_at + interval '5 minutes' <= now() THEN 1 ELSE admin.login_lock.failures + 1 END, first_failure_at = CASE WHEN admin.login_lock.first_failure_at + interval '5 minutes' <= now() THEN now() ELSE admin.login_lock.first_failure_at END, locked_until = CASE WHEN (CASE WHEN admin.login_lock.first_failure_at + interval '5 minutes' <= now() THEN 1 ELSE admin.login_lock.failures + 1 END) >= 5 THEN now() + interval '5 minutes' ELSE admin.login_lock.locked_until END, updated_at = now()")
            .bind(key).execute(storage.pool()).await;
        write_audit(
            storage,
            None,
            "login_failed",
            "admin.session",
            "",
            "rejected",
        )
        .await;
    }
}

async fn admin_session(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    Ok(Json(
        json!({"user": {"user_id": auth.user_id, "username": auth.username, "role": auth.role}, "actor_type": auth.actor_type, "csrf_required": auth.session_id.is_some(), "csrf_header": "X-CSRF-Token"}),
    ))
}

async fn admin_logout(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<(HeaderMap, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    if auth.session_id.is_none() {
        return Err(admin_error(
            StatusCode::FORBIDDEN,
            "E_AUTH_FORBIDDEN",
            "Bearer tokens cannot log out sessions",
        ));
    }
    require_csrf(&auth, &headers)?;
    if let Some(storage) = state.storage.clone() {
        sqlx::query("UPDATE admin.session SET revoked_at = now() WHERE session_id = $1")
            .bind(auth.session_id.as_deref())
            .execute(storage.pool())
            .await
            .map_err(|_| {
                admin_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "E_STORAGE",
                    "session revocation failed",
                )
            })?;
    }
    let mut response = HeaderMap::new();
    let secure = headers
        .get("x-forwarded-proto")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("https"));
    let secure_flag = if secure { "; Secure" } else { "" };
    response.insert(
        "set-cookie",
        HeaderValue::from_str(&format!(
            "coglink_admin_session=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0{secure_flag}"
        ))
        .expect("valid cookie"),
    );
    response.append(
        "set-cookie",
        HeaderValue::from_str(&format!(
            "coglink_admin_session_sig=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0{secure_flag}"
        ))
        .expect("valid cookie"),
    );
    response.append(
        "set-cookie",
        HeaderValue::from_str(&format!(
            "coglink_admin_csrf=; SameSite=Lax; Path=/; Max-Age=0{secure_flag}"
        ))
        .expect("valid cookie"),
    );
    if let Some(storage) = state.storage.clone() {
        write_audit(
            &storage,
            Some(&auth.user_id),
            "logout",
            "admin.session",
            "",
            "succeeded",
        )
        .await;
    }
    Ok((response, Json(json!({"ok": true}))))
}

async fn admin_me(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "viewer")?;
    Ok(Json(
        json!({"user": {"user_id": auth.user_id, "username": auth.username, "role": auth.role}, "actor_type": auth.actor_type, "csrf_required": auth.session_id.is_some(), "csrf_header": "X-CSRF-Token"}),
    ))
}

async fn admin_root(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let page_auth = admin_auth(&state, &headers).await;
    if page_auth.is_err() {
        return Response::builder()
            .status(StatusCode::SEE_OTHER)
            .header("location", "/admin/login?next=%2F")
            .body(Body::empty())
            .expect("valid redirect");
    }
    Response::builder()
        .status(StatusCode::SEE_OTHER)
        .header("location", "/admin/overview")
        .body(Body::empty())
        .expect("valid redirect")
}

fn render_login_page() -> Html<String> {
    Html("<!doctype html><html><head><meta charset=\"utf-8\"><title>Center 登录</title></head><body><main><h1>Center 登录</h1><form id=\"login\" method=\"post\" action=\"/admin/login\"><label>用户名 <input name=\"username\" required></label><label>密码 <input name=\"password\" type=\"password\" required></label><input name=\"next\" type=\"hidden\" value=\"/admin/overview\"><button type=\"submit\">登录</button></form><output id=\"error\"></output></main></body></html>".to_owned())
}

async fn admin_login_page() -> Html<String> {
    render_login_page()
}

async fn admin_login_form(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<LoginForm>,
) -> Result<Response, (StatusCode, Json<serde_json::Value>)> {
    let next = form
        .next
        .as_deref()
        .filter(|value| value.starts_with('/') && !value.starts_with("//"))
        .unwrap_or("/admin/overview");
    let login = admin_login(
        State(state),
        headers,
        Json(LoginRequest {
            email: form.username,
            password: form.password,
        }),
    )
    .await;
    let (cookies, _) = match login {
        Ok(value) => value,
        Err((status, Json(value))) => {
            let message = value
                .get("error")
                .and_then(|error| error.get("message"))
                .and_then(serde_json::Value::as_str)
                .unwrap_or("登录失败");
            let html = format!(
                "<!doctype html><html><head><meta charset=\"utf-8\"><title>Center 登录</title></head><body><main><h1>Center 登录</h1><p id=\"error\">{}</p><form id=\"login\" method=\"post\" action=\"/admin/login\"><label>用户名 <input name=\"username\" required></label><label>密码 <input name=\"password\" type=\"password\" required></label><input name=\"next\" type=\"hidden\" value=\"{}\"><button type=\"submit\">登录</button></form></main></body></html>",
                html_escape(message),
                html_escape(next)
            );
            return Ok(Response::builder()
                .status(status)
                .header("content-type", "text/html; charset=utf-8")
                .body(Body::from(html))
                .expect("valid login error response"));
        }
    };
    let mut response = Response::builder()
        .status(StatusCode::SEE_OTHER)
        .header("location", next)
        .body(Body::empty())
        .expect("valid login redirect response");
    for cookie in cookies.get_all("set-cookie").iter() {
        response.headers_mut().append("set-cookie", cookie.clone());
    }
    Ok(response)
}

fn html_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

fn valid_request_id(value: &str) -> bool {
    value.len() == 30
        && value.starts_with("req-")
        && value[4..].chars().all(|character| {
            "0123456789ABCDEFGHJKMNPQRSTVWXYZabcdefghjkmnpqrstvwxyz".contains(character)
        })
}

fn generate_request_id() -> String {
    let mut bytes = [0u8; 16];
    let timestamp = chrono::Utc::now().timestamp_millis() as u64;
    bytes[..6].copy_from_slice(&timestamp.to_be_bytes()[2..]);
    bytes[6..].copy_from_slice(uuid::Uuid::new_v4().as_bytes()[..10].as_ref());
    let value = u128::from_be_bytes(bytes);
    let alphabet = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let mut encoded = String::with_capacity(26);
    for index in 0..26 {
        let shift = 125u32.saturating_sub(index * 5);
        encoded.push(alphabet[((value >> shift) & 0x1f) as usize] as char);
    }
    format!("req-{encoded}")
}

fn admin_page_list_query(query: &HashMap<String, String>) -> AdminListQuery {
    AdminListQuery {
        limit: query.get("limit").and_then(|value| value.parse().ok()),
        cursor: query.get("cursor").cloned(),
        status: query.get("status").cloned(),
        states: query.get("states").cloned(),
        state: query.get("state").cloned(),
        include_purged: query
            .get("include_purged")
            .is_some_and(|value| value == "true"),
        action: query.get("action").cloned(),
        result: query.get("result").cloned(),
        sort: query.get("sort").cloned(),
        order: query.get("order").cloned(),
        never_connected: query
            .get("never_connected")
            .is_some_and(|value| value == "true"),
    }
}

fn admin_page_requires_admin(path: &str) -> bool {
    matches!(
        path,
        "kb/draft/create" | "kb/release-confirm" | "devices/purge" | "devices/e1/reset"
    ) || (path.starts_with("kb/draft/files/") && !path.ends_with("/delete"))
        || (path.starts_with("devices/") && path.ends_with("/reset"))
}

fn admin_page_allowed(path: &str, role: &str) -> bool {
    if admin_page_requires_admin(path) {
        return role == "admin";
    }
    if path == "kb/draft" {
        return role == "operator" || role == "admin";
    }
    if path.starts_with("kb/submissions") {
        return matches!(role, "viewer" | "operator" | "admin");
    }
    if path.starts_with("kb/") {
        return matches!(role, "viewer" | "operator" | "admin");
    }
    true
}

fn render_admin_error_response(
    path: &str,
    status: StatusCode,
    value: serde_json::Value,
) -> Response {
    let code = value
        .get("error")
        .and_then(|error| error.get("code"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("E_REQUEST_FAILED");
    let message = value
        .get("error")
        .and_then(|error| error.get("message"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("request failed");
    let html = admin_page_shell(
        &format!("{code} {path}"),
        format!(
            "<p id=\"error\">{}</p><p>{}</p>",
            html_escape(code),
            html_escape(message)
        ),
    );
    let mut response = Html(html).into_response();
    *response.status_mut() = status;
    response
}

fn admin_page_shell(title: &str, body: String) -> String {
    format!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><title>Center Admin</title></head><body><main><nav><a href=\"/admin/overview\">总览</a> <a href=\"/admin/tasks\">任务</a> <a href=\"/admin/devices\">设备</a> <a href=\"/admin/clients\">Client</a> <a href=\"/admin/connections\">连接</a> <a href=\"/admin/kb\">知识库</a> <a href=\"/admin/tokens\">令牌</a> <a href=\"/admin/audit\">审计</a></nav><h1>{}</h1>{}</main></body></html>",
        html_escape(title),
        body
    )
}

fn csrf_field() -> &'static str {
    "<input type=\"hidden\" name=\"csrf_token\" value=\"\"><script>const csrfField=document.querySelector('[name=csrf_token]');if(csrfField){csrfField.value=decodeURIComponent((document.cookie.match(/(?:^|; )coglink_admin_csrf=([^;]*)/)||[])[1]||'')}</script>"
}

fn value_text(value: &serde_json::Value, key: &str) -> String {
    value
        .get(key)
        .map(|value| {
            value
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string())
        })
        .unwrap_or_default()
}

fn render_kb_draft_page(path: &str, value: &serde_json::Value, role: &str) -> String {
    if path == "kb/draft" {
        let revision = value_text(value, "revision");
        let files = value
            .get("files")
            .and_then(serde_json::Value::as_array)
            .map(|files| {
                files
                    .iter()
                    .map(|file| {
                        let file_path = value_text(file, "path");
                        format!(
                            "<li><a href=\"/admin/kb/draft/files/{0}\">{0}</a></li>",
                            html_escape(&file_path)
                        )
                    })
                    .collect::<String>()
            })
            .unwrap_or_default();
        let controls = if role == "admin" {
            format!(
                "<p>revision={revision}</p><a href=\"/admin/kb/draft/create\">新建文件</a><form method=\"post\" action=\"/admin/kb/draft/files\"><label>路径 <input name=\"path\" required></label><textarea name=\"content\"></textarea><input name=\"expected_revision\" value=\"{revision}\">{csrf}<button>保存文件</button></form><form method=\"post\" action=\"/admin/kb/draft/delete/\"><input name=\"path\" required><button>删除文件</button></form><a href=\"/admin/kb/release-confirm\">发布草稿</a>",
                csrf = csrf_field()
            )
        } else {
            format!("<p>revision={revision}</p>")
        };
        return admin_page_shell("知识库草稿", format!("{controls}<ul>{files}</ul>"));
    }
    if path == "kb/draft/create" {
        return admin_page_shell(
            "新建知识库文件",
            format!(
                "<form method=\"post\" action=\"/admin/kb/draft/files\"><label>路径 <input name=\"path\" required></label><textarea name=\"content\"></textarea><input name=\"expected_revision\" value=\"1\">{csrf}<button>保存文件</button></form>",
                csrf = csrf_field()
            ),
        );
    }
    let file_path = path.trim_start_matches("kb/draft/files/");
    let content = html_escape(&value_text(value, "content"));
    if role == "admin" {
        return admin_page_shell(
            "编辑知识库文件",
            format!(
                "<p>{}</p><pre id=\"draft-content\">{}</pre><form method=\"post\" action=\"/admin/kb/draft/files/{}\"><textarea name=\"content\">{}</textarea><input name=\"expected_revision\" value=\"1\">{}<button>保存文件</button></form><form method=\"post\" action=\"/admin/kb/draft/delete/{}\">{}<button>删除文件</button></form>",
                html_escape(file_path),
                content,
                html_escape(file_path),
                content,
                csrf_field(),
                html_escape(file_path),
                csrf_field()
            ),
        );
    }
    admin_page_shell(
        "知识库文件",
        format!("<p>{}</p><pre>{}</pre>", html_escape(file_path), content),
    )
}

fn render_kb_submission_page(path: &str, value: &serde_json::Value, role: &str) -> String {
    if path == "kb/submissions" {
        let rows = value
            .get("submissions")
            .and_then(serde_json::Value::as_array)
            .map(|submissions| {
                submissions
                    .iter()
                    .map(|submission| {
                        let id = value_text(submission, "submission_id");
                        format!(
                            "<li><a href=\"/admin/kb/submissions/{0}\">{0}</a> {1}</li>",
                            html_escape(&id),
                            html_escape(&value_text(submission, "status"))
                        )
                    })
                    .collect::<String>()
            })
            .unwrap_or_default();
        return admin_page_shell("提交审核", format!("<ul>{rows}</ul>"));
    }
    let id = path.trim_start_matches("kb/submissions/");
    let mut body = format!(
        "<p>submission_id={}</p><p>status={}</p><p>{}</p>",
        html_escape(&value_text(value, "submission_id")),
        html_escape(&value_text(value, "status")),
        html_escape(&value_text(value, "summary"))
    );
    if matches!(role, "operator" | "admin") {
        body.push_str(&format!(
            "<form method=\"post\" action=\"/admin/kb/submissions/{id}/review\"><input name=\"status\" value=\"accepted\"><input name=\"comment\"><button>接受并加入待发布</button>{csrf}</form><form method=\"post\" action=\"/admin/kb/submissions/{id}/review\"><input type=\"hidden\" name=\"status\" value=\"rejected\"><button>拒绝提交</button>{csrf}</form>",
            id = html_escape(id),
            csrf = csrf_field()
        ));
    }
    admin_page_shell("提交详情", body)
}

fn render_kb_release_page(
    path: &str,
    value: &serde_json::Value,
    query: &HashMap<String, String>,
) -> String {
    if path == "kb/releases" {
        let rows = value
            .get("releases")
            .and_then(serde_json::Value::as_array)
            .map(|releases| {
                releases
                    .iter()
                    .map(|release| {
                        let version = value_text(release, "version");
                        format!(
                            "<li><a href=\"/admin/kb/releases/{0}\">{0}</a></li>",
                            html_escape(&version)
                        )
                    })
                    .collect::<String>()
            })
            .unwrap_or_default();
        return admin_page_shell(
            "知识库发布记录",
            format!("<a href=\"/admin/kb/release-confirm\">发布草稿</a><ul>{rows}</ul>"),
        );
    }
    if path == "kb/release-confirm" {
        let revision = value_text(value, "revision");
        let file_count = value_text(value, "file_count");
        let summary = query.get("summary").cloned().unwrap_or_default();
        return admin_page_shell(
            "确认发布",
            format!(
                "<p>revision={revision}</p><p>file_count={file_count}</p><p>{summary}</p><form method=\"post\" action=\"/admin/kb/release-confirm\"><input type=\"hidden\" name=\"expected_revision\" value=\"{revision}\"><input name=\"version\" required><input name=\"summary\" value=\"{summary}\">{csrf}<button>确认发布</button></form>",
                revision = html_escape(&revision),
                file_count = html_escape(&file_count),
                summary = html_escape(&summary),
                csrf = csrf_field()
            ),
        );
    }
    let documents = value
        .get("documents")
        .and_then(serde_json::Value::as_array)
        .map(|documents| {
            documents
                .iter()
                .map(|document| {
                    format!(
                        "<li>{} {}</li>",
                        html_escape(&value_text(document, "path")),
                        html_escape(&value_text(document, "content"))
                    )
                })
                .collect::<String>()
        })
        .unwrap_or_default();
    admin_page_shell(
        "知识库版本详情",
        format!("<p>modify</p><ul>{documents}</ul>"),
    )
}

fn render_kb_documents_page(
    path: &str,
    value: &serde_json::Value,
    query: &HashMap<String, String>,
) -> String {
    let version = query.get("version").cloned().unwrap_or_default();
    if path.starts_with("kb/documents/") {
        return admin_page_shell(
            "知识库文档",
            format!(
                "<p>{}</p><pre id=\"document-content\">{}</pre>",
                html_escape(&value_text(value, "path")),
                html_escape(&value_text(value, "content"))
            ),
        );
    }
    let rows = value
        .get("documents")
        .and_then(serde_json::Value::as_array)
        .map(|documents| {
            documents
                .iter()
                .map(|document| {
                    let document_path = value_text(document, "path");
                    let suffix = if version.is_empty() {
                        String::new()
                    } else {
                        format!("?version={}", html_escape(&version))
                    };
                    format!(
                        "<li><a href=\"/admin/kb/documents/{path}{suffix}\">{path}</a></li>",
                        path = html_escape(&document_path),
                        suffix = suffix
                    )
                })
                .collect::<String>()
        })
        .unwrap_or_default();
    let limit_link = query
        .get("limit")
        .map(|limit| {
            format!(
                "<a href=\"/admin/kb/documents?limit={limit}\">下一页</a>",
                limit = html_escape(limit)
            )
        })
        .unwrap_or_default();
    admin_page_shell(
        "知识库文档",
        format!(
            "<p>version={}</p><ul>{rows}</ul>{limit_link}",
            html_escape(&version)
        ),
    )
}

fn render_device_action_page(path: &str) -> String {
    if path == "devices/purge" {
        return admin_page_shell(
            "清理设备",
            format!(
                "<p>第一步</p><p>预览清理清单</p><form method=\"post\" action=\"/admin/devices/purge\"><input type=\"hidden\" name=\"step\" value=\"preview\"><input name=\"older_than_days\" value=\"90\"><input name=\"reason\" required>{csrf}<button>预览清理清单</button></form>",
                csrf = csrf_field()
            ),
        );
    }
    let device_id = path
        .strip_prefix("devices/")
        .and_then(|value| value.strip_suffix("/reset"))
        .unwrap_or_default();
    admin_page_shell(
        "确认重置身份",
        format!(
            "<p>E_DEVICE_RESET</p><p>{}</p><form method=\"post\" action=\"/admin/devices/{}/reset\"><input name=\"reason\" required>{}<button>确认重置身份</button></form>",
            html_escape(device_id),
            html_escape(device_id),
            csrf_field()
        ),
    )
}

fn render_task_detail_page(path: &str, value: &serde_json::Value) -> String {
    let mut body = format!(
        "<p>task_id={}</p><p>status={}</p>",
        html_escape(&value_text(value, "task_id")),
        html_escape(&value_text(value, "status"))
    );
    if value_text(value, "status") == "timeout_unknown" {
        body.push_str("<p>可能已执行</p>");
    }
    admin_page_shell(path, body)
}

fn render_admin_page(
    path: &str,
    value: serde_json::Value,
    role: &str,
    query: &HashMap<String, String>,
) -> String {
    if path == "kb/draft" || path == "kb/draft/create" || path.starts_with("kb/draft/files/") {
        return render_kb_draft_page(path, &value, role);
    }
    if path == "kb/submissions" || path.starts_with("kb/submissions/") {
        return render_kb_submission_page(path, &value, role);
    }
    if path == "kb/releases" || path == "kb/release-confirm" || path.starts_with("kb/releases/") {
        return render_kb_release_page(path, &value, query);
    }
    if path == "kb/documents" || path.starts_with("kb/documents/") || path == "kb/search" {
        return render_kb_documents_page(path, &value, query);
    }
    if path == "devices/purge" || (path.starts_with("devices/") && path.ends_with("/reset")) {
        return render_device_action_page(path);
    }
    if path.starts_with("tasks/") {
        return render_task_detail_page(path, &value);
    }
    let endpoint = match path {
        "tasks" => "/api/v1/admin/tasks".to_owned(),
        "devices" => "/api/v1/admin/devices".to_owned(),
        "connections" => "/api/v1/admin/connections".to_owned(),
        "tokens" => "/api/v1/admin/tokens".to_owned(),
        "audit" => "/api/v1/admin/audit".to_owned(),
        "overview" => "/api/v1/admin/overview".to_owned(),
        "clients" => "/api/v1/admin/clients".to_owned(),
        "kb" => "/api/v1/admin/kb/draft".to_owned(),
        value if value.starts_with("tasks/") || value.starts_with("clients/") => {
            format!("/api/v1/admin/{value}")
        }
        _ => String::new(),
    };
    let rows = if path.starts_with("tasks/") || path.starts_with("clients/") {
        vec![value.clone()]
    } else if let Some(task) = value.get("task") {
        vec![task.clone()]
    } else if let Some(array) = value.as_array() {
        array.clone()
    } else if let Some(array) = value
        .as_object()
        .and_then(|object| object.values().find(|value| value.is_array()))
        .and_then(serde_json::Value::as_array)
    {
        array.clone()
    } else {
        vec![value]
    };
    let keys = rows
        .first()
        .and_then(serde_json::Value::as_object)
        .map(|object| object.keys().cloned().collect::<Vec<_>>())
        .unwrap_or_default();
    let head = keys
        .iter()
        .map(|key| format!("<th>{}</th>", html_escape(key)))
        .collect::<String>();
    let body = rows
        .iter()
        .map(|row| {
            let cells = keys
                .iter()
                .map(|key| {
                    format!(
                        "<td>{}</td>",
                        html_escape(
                            &row.get(key)
                                .map(|value| if value.is_string() {
                                    value.as_str().unwrap_or_default().to_owned()
                                } else {
                                    value.to_string()
                                })
                                .unwrap_or_default()
                        )
                    )
                })
                .collect::<String>();
            let actions = row
                .get("task_id")
                .map(|id| {
                    format!(
                        "<form data-cancel=\"{}\"><button type=\"submit\">取消</button></form>",
                        html_escape(id.as_str().unwrap_or_default())
                    )
                })
                .unwrap_or_default()
                + &row
                    .get("conn_id")
                    .map(|id| {
                        format!(
                            "<form data-close=\"{}\"><button type=\"submit\">关闭</button></form>",
                            html_escape(id.as_str().unwrap_or_default())
                        )
                    })
                    .unwrap_or_default();
            format!("<tr>{cells}<td>{actions}</td></tr>")
        })
        .collect::<String>();
    let controls = match path {
        "tasks" => "<p>任务管理</p>",
        "connections" => "<p>连接管理</p>",
        "clients" => {
            "<form id=\"create-client\"><label>名称 <input name=\"name\" required></label><label>有效小时 <input name=\"ttl_hours\" type=\"number\" value=\"24\" min=\"1\"></label><button>创建客户端激活码</button></form>"
        }
        value if value.starts_with("tasks/") => {
            "<form data-detail-action=\"task\"><button type=\"submit\">取消任务</button></form>"
        }
        value if value.starts_with("clients/") => {
            "<form id=\"edit-client\"><label>名称 <input name=\"name\"></label><button type=\"submit\">保存</button></form><form id=\"delete-client\"><button type=\"submit\">删除客户端</button></form>"
        }
        "kb/release-confirm" => {
            "<form id=\"release-confirm\"><input type=\"hidden\" name=\"expected_revision\" value=\"1\"><label>版本 <input name=\"version\" required></label><label>摘要 <input name=\"summary\"></label><button>确认发布</button></form>"
        }
        value if value == "kb" || value.starts_with("kb/") => {
            "<form id=\"kb-draft\"><label>路径 <input name=\"path\" required></label><textarea name=\"content\"></textarea><button>保存草稿</button></form><form id=\"kb-submit\"><input name=\"path\" placeholder=\"提交路径\"><button>提交审核</button></form><form id=\"kb-release\"><input name=\"version\" placeholder=\"版本\"><button>发布</button></form>"
        }
        "tokens" => {
            "<form id=\"create-token\"><input name=\"name\" required><select name=\"role\"><option>viewer</option><option>operator</option><option>admin</option></select><button>创建令牌</button></form>"
        }
        "devices" => {
            "<form id=\"device-filter\"><label>状态 <input name=\"state\" value=\"active\"></label><button>筛选</button></form><form id=\"device-purge\"><button>清理设备</button></form>"
        }
        "audit" => {
            "<form id=\"audit-filter\"><input name=\"action\" placeholder=\"action\"><input name=\"result\" placeholder=\"result\"><button>筛选审计</button></form>"
        }
        _ => "",
    };
    format!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><title>Center Admin</title></head><body><main><nav><a href=\"/admin/overview\">总览</a> <a href=\"/admin/tasks\">任务</a> <a href=\"/admin/devices\">设备</a> <a href=\"/admin/clients\">Client</a> <a href=\"/admin/connections\">连接</a> <a href=\"/admin/kb\">知识库</a> <a href=\"/admin/tokens\">令牌</a> <a href=\"/admin/audit\">审计</a></nav><h1>{}</h1>{controls}<table><thead><tr>{head}<th>操作</th></tr></thead><tbody>{body}</tbody></table><pre id=\"error\"></pre><script>const endpoint='{}';const csrf=decodeURIComponent((document.cookie.match(/(?:^|; )coglink_admin_csrf=([^;]*)/)||[])[1]||'');async function action(url,method='POST',body='{{}}'){{const r=await fetch(url,{{method,headers:{{'Content-Type':'application/json','X-CSRF-Token':csrf,'Idempotency-Key':crypto.randomUUID()}},body}});if(!r.ok)document.querySelector('#error').textContent=await r.text();else location.reload()}}document.querySelectorAll('form[data-cancel]').forEach(f=>f.onsubmit=e=>{{e.preventDefault();action('/api/v1/admin/tasks/'+f.dataset.cancel+'/cancel')}});document.querySelectorAll('form[data-close]').forEach(f=>f.onsubmit=e=>{{e.preventDefault();action('/api/v1/admin/connections/'+f.dataset.close+'/close')}});const detail=document.querySelector('form[data-detail-action]');if(detail)detail.onsubmit=e=>{{e.preventDefault();action(endpoint+'/cancel')}};const form=document.querySelector('#create-client');if(form)form.onsubmit=async e=>{{e.preventDefault();const f=new FormData(form);await action('/api/v1/admin/clients','POST',JSON.stringify({{name:f.get('name'),ttl_hours:Number(f.get('ttl_hours'))}}))}};const deleteForm=document.querySelector('#delete-client');if(deleteForm)deleteForm.onsubmit=e=>{{e.preventDefault();action(endpoint,'DELETE')}};const editForm=document.querySelector('#edit-client');if(editForm)editForm.onsubmit=e=>{{e.preventDefault();const f=new FormData(editForm);action(endpoint,'PUT',JSON.stringify({{name:f.get('name')}}))}};let draftRevision=1;fetch('/api/v1/admin/kb/draft').then(r=>r.json()).then(v=>{{draftRevision=v.revision||1}});const draft=document.querySelector('#kb-draft');if(draft)draft.onsubmit=e=>{{e.preventDefault();const f=new FormData(draft);action('/api/v1/admin/kb/draft/files','POST',JSON.stringify({{path:f.get('path'),content:f.get('content'),expected_revision:draftRevision}}))}};const submit=document.querySelector('#kb-submit');if(submit)submit.onsubmit=e=>{{e.preventDefault();const f=new FormData(submit);action('/api/v1/admin/kb/submissions','POST',JSON.stringify({{path:f.get('path'),status:'pending'}}))}};const release=document.querySelector('#kb-release');if(release)release.onsubmit=e=>{{e.preventDefault();const f=new FormData(release);action('/api/v1/admin/kb/releases','POST',JSON.stringify({{version:f.get('version'),summary:'发布草稿'}}))}};const confirm=document.querySelector('#release-confirm');if(confirm){{fetch('/api/v1/admin/kb/release-confirm').then(r=>r.json()).then(v=>{{const field=confirm.querySelector('[name=expected_revision]');if(field)field.value=v.revision||1}});confirm.onsubmit=e=>{{e.preventDefault();const f=new FormData(confirm);action('/api/v1/admin/kb/release-confirm','POST',JSON.stringify({{version:f.get('version'),summary:f.get('summary'),expected_revision:Number(f.get('expected_revision'))}}))}}}};const tokenForm=document.querySelector('#create-token');if(tokenForm)tokenForm.onsubmit=e=>{{e.preventDefault();const f=new FormData(tokenForm);action('/api/v1/admin/tokens','POST',JSON.stringify({{name:f.get('name'),role:f.get('role')}}))}};const deviceFilter=document.querySelector('#device-filter');if(deviceFilter)deviceFilter.onsubmit=e=>{{e.preventDefault();const f=new FormData(deviceFilter);location.href='/admin/devices?state='+encodeURIComponent(f.get('state'))}};const auditFilter=document.querySelector('#audit-filter');if(auditFilter)auditFilter.onsubmit=e=>{{e.preventDefault();const f=new FormData(auditFilter);location.href='/admin/audit?action='+encodeURIComponent(f.get('action'))+'&result='+encodeURIComponent(f.get('result'))}};const purge=document.querySelector('#device-purge');if(purge)purge.onsubmit=e=>{{e.preventDefault();action('/api/v1/admin/edge/devices/purge','POST',JSON.stringify({{older_than_days:90,reason:'admin request',dry_run:true}}))}};</script></main></body></html>",
        html_escape(path),
        endpoint
    )
}

fn render_kb_node_detail_page(value: &serde_json::Value) -> String {
    let field = |name: &str| {
        value
            .get(name)
            .map(|value| {
                if let Some(value) = value.as_str() {
                    value.to_owned()
                } else {
                    value.to_string()
                }
            })
            .unwrap_or_default()
    };
    let node_id = html_escape(&field("node_id"));
    let kind = html_escape(&field("kind"));
    let name = html_escape(&field("name"));
    let title = html_escape(&field("title"));
    let content = html_escape(&field("content"));
    let metadata = html_escape(&field("metadata"));
    let enabled = html_escape(&field("enabled"));
    format!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><title>知识库节点详情</title></head><body><main><nav><a href=\"/admin/overview\">总览</a> <a href=\"/admin/kb\">知识库</a> <a href=\"/admin/kb/nodes\">节点列表</a></nav><h1>知识库节点详情</h1><dl><dt>节点 ID</dt><dd id=\"node-id\">{node_id}</dd><dt>类型</dt><dd>{kind}</dd><dt>名称</dt><dd id=\"node-name\">{name}</dd><dt>标题</dt><dd>{title}</dd><dt>启用</dt><dd>{enabled}</dd></dl><h2>内容</h2><pre id=\"node-content\">{content}</pre><h2>元数据</h2><pre id=\"node-metadata\">{metadata}</pre></main></body></html>"
    )
}

fn render_kb_node_page_response(
    result: Result<serde_json::Value, (StatusCode, Json<serde_json::Value>)>,
) -> Response {
    match result {
        Ok(value) => Html(render_kb_node_detail_page(&value)).into_response(),
        Err((status, Json(value))) => (status, Json(value)).into_response(),
    }
}

async fn admin_kb_draft_page(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "operator")?;
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let revision: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX((metadata->>'revision')::bigint), 0) FROM knowledge.node WHERE enabled = true",
    )
    .fetch_one(storage.pool())
    .await
    .unwrap_or_default();
    let files = sqlx::query("SELECT node_id, name, title, content, updated_at FROM knowledge.node WHERE enabled = true ORDER BY name, node_id")
        .fetch_all(storage.pool())
        .await
        .map_err(|_| {
            admin_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "E_STORAGE",
                "knowledge draft lookup failed",
            )
        })?
        .into_iter()
        .map(|row| {
            json!({
                "path": row.get::<Option<String>, _>("name").or_else(|| row.get::<Option<String>, _>("title")).unwrap_or_else(|| row.get::<String, _>("node_id")),
                "content": row.get::<Option<String>, _>("content").unwrap_or_default(),
                "updated_at": row.get::<chrono::DateTime<chrono::Utc>, _>("updated_at")
            })
        })
        .collect::<Vec<_>>();
    Ok(Json(json!({"revision": revision.max(1), "files": files})))
}

async fn admin_page(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(path): Path<String>,
    Query(page_query): Query<HashMap<String, String>>,
) -> Response {
    let page_auth = admin_auth(&state, &headers).await;
    let Ok(page_auth) = page_auth else {
        return Response::builder()
            .status(StatusCode::SEE_OTHER)
            .header(
                "location",
                format!("/admin/login?next=%2F{}", path.replace('/', "%2F")),
            )
            .body(Body::empty())
            .expect("valid redirect");
    };
    let role = page_auth.role.clone();
    if !admin_page_allowed(&path, &role) {
        return Response::builder()
            .status(StatusCode::FORBIDDEN)
            .header("content-type", "application/json")
            .body(Body::from(json!({"error":{"code":"E_AUTH_FORBIDDEN","message":"insufficient admin role","source":"center","retryable":false}}).to_string()))
            .expect("valid forbidden response");
    }
    let list_query = admin_page_list_query(&page_query);
    let page_result = match path.as_str() {
        "tasks" => admin_tasks(
            State(state.clone()),
            headers.clone(),
            Query(list_query.clone()),
        )
        .await
        .map(|Json(value)| value),
        "devices" => admin_devices(
            State(state.clone()),
            headers.clone(),
            Query(list_query.clone()),
        )
        .await
        .map(|Json(value)| value),
        "connections" => admin_connections(State(state.clone()), headers.clone())
            .await
            .map(|Json(value)| value),
        "clients" => admin_clients(
            State(state.clone()),
            headers.clone(),
            Query(list_query.clone()),
        )
        .await
        .map(|Json(value)| value),
        "tokens" => admin_tokens(State(state.clone()), headers.clone())
            .await
            .map(|Json(value)| value),
        "audit" => admin_audit(State(state.clone()), headers.clone(), Query(list_query))
            .await
            .map(|Json(value)| value),
        "overview" => admin_overview(State(state.clone()), headers.clone())
            .await
            .map(|Json(value)| value),
        "kb/draft/create" => Ok(json!({})),
        value if value == "kb" || value.starts_with("kb/") => admin_kb(
            State(state.clone()),
            headers.clone(),
            Path(if value == "kb" {
                "draft".to_owned()
            } else {
                value.trim_start_matches("kb/").to_owned()
            }),
            Query(page_query.clone()),
        )
        .await
        .map(|Json(value)| value),
        "devices/purge" => Ok(json!({})),
        value if value.starts_with("devices/") && value.ends_with("/reset") => Ok(json!({})),
        value if value.starts_with("tasks/") => admin_task_detail(
            State(state.clone()),
            headers.clone(),
            Path(value.trim_start_matches("tasks/").to_owned()),
        )
        .await
        .map(|Json(value)| value),
        value if value.starts_with("clients/") => admin_client_detail(
            State(state.clone()),
            headers.clone(),
            Path(value.trim_start_matches("clients/").to_owned()),
        )
        .await
        .map(|Json(value)| value),
        _ => Ok(json!({})),
    };
    if (path == "kb" || path == "kb/draft") && role == "operator" {
        let value = admin_kb_draft_page(State(state), headers).await;
        return match value {
            Ok(Json(value)) => {
                let render_path = if path == "kb" { "kb/draft" } else { &path };
                Html(render_admin_page(render_path, value, &role, &page_query)).into_response()
            }
            Err((status, Json(value))) => render_admin_error_response(&path, status, value),
        };
    }
    if path.starts_with("kb/nodes/") {
        return render_kb_node_page_response(page_result);
    }
    let value = match page_result {
        Ok(value) => value,
        Err((status, Json(value))) => return render_admin_error_response(&path, status, value),
    };
    let render_path = if path == "kb" { "kb/draft" } else { &path };
    Html(render_admin_page(render_path, value, &role, &page_query)).into_response()
}

fn page_form_request(form: &HashMap<String, String>) -> AdminKbWriteRequest {
    AdminKbWriteRequest {
        path: form.get("path").cloned(),
        content: form.get("content").cloned(),
        expected_revision: form
            .get("expected_revision")
            .and_then(|value| value.parse().ok()),
        status: form.get("status").cloned(),
        comment: form.get("comment").cloned(),
        version: form.get("version").cloned(),
        summary: form.get("summary").cloned(),
        name: form.get("name").cloned(),
    }
}

fn page_redirect(location: &str) -> Response {
    Response::builder()
        .status(StatusCode::SEE_OTHER)
        .header("location", location)
        .body(Body::empty())
        .expect("valid page redirect")
}

async fn admin_page_post(
    State(state): State<AppState>,
    mut headers: HeaderMap,
    Path(path): Path<String>,
    Form(form): Form<HashMap<String, String>>,
) -> Response {
    let auth = match admin_auth(&state, &headers).await {
        Ok(auth) => auth,
        Err((status, Json(value))) => return (status, Json(value)).into_response(),
    };
    if !admin_page_allowed(&path, &auth.role) {
        let (status, Json(value)) = admin_error(
            StatusCode::FORBIDDEN,
            "E_AUTH_FORBIDDEN",
            "insufficient admin role",
        );
        return (status, Json(value)).into_response();
    }
    if let Some(token) = form.get("csrf_token")
        && let Ok(value) = HeaderValue::from_str(token)
    {
        headers.insert("x-csrf-token", value);
    }
    if path == "kb/submissions/batch" {
        let submission_id = form.get("submission_id").cloned().unwrap_or_default();
        if submission_id.trim().is_empty() {
            return Html(admin_page_shell(
                "批量审核",
                format!(
                    "<p>未选择任何提交，未执行审核</p><p>status={}</p>",
                    html_escape(form.get("status").map(String::as_str).unwrap_or(""))
                ),
            ))
            .into_response();
        }
        let request = Json(page_form_request(&form));
        let result = admin_kb_write(
            State(state),
            headers,
            Path(format!("submissions/{submission_id}/review")),
            request,
        )
        .await;
        return match result {
            Ok((_, Json(value))) => Html(admin_page_shell(
                "批量审核",
                format!(
                    "<p>接受并加入待发布</p><pre>{}</pre>",
                    html_escape(&value.to_string())
                ),
            ))
            .into_response(),
            Err((status, Json(value))) => (status, Json(value)).into_response(),
        };
    }
    if path == "devices/purge"
        && form.get("step").map(String::as_str) == Some("apply")
        && !form.contains_key("confirm_token")
    {
        let (status, Json(value)) = admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "confirm_token is required",
        );
        return (status, Json(value)).into_response();
    }
    if path == "devices/purge" || (path.starts_with("devices/") && path.ends_with("/reset")) {
        let payload = json!({
            "older_than_days": form.get("older_than_days").and_then(|value| value.parse::<i64>().ok()),
            "reason": form.get("reason"),
            "dry_run": form.get("step").map(String::as_str) != Some("apply"),
            "state": form.get("state").map(|state| vec![state.clone()])
        });
        let result = admin_edge_write(
            State(state),
            headers,
            Path(path.clone()),
            Some(Json(payload)),
        )
        .await;
        return match result {
            Ok(Json(value)) => Html(admin_page_shell(
                "设备操作",
                format!("<pre>{}</pre>", html_escape(&value.to_string())),
            ))
            .into_response(),
            Err((status, Json(value))) => (status, Json(value)).into_response(),
        };
    }
    if path == "kb/draft/delete" || path.starts_with("kb/draft/delete/") {
        let file_path = form
            .get("path")
            .cloned()
            .or_else(|| path.strip_prefix("kb/draft/delete/").map(str::to_owned))
            .unwrap_or_default();
        let result = admin_kb_delete(
            State(state),
            headers,
            Path(format!("draft/files/{file_path}")),
        )
        .await;
        return match result {
            Ok(Json(_)) => page_redirect("/admin/kb/draft"),
            Err((status, Json(value))) => (status, Json(value)).into_response(),
        };
    }
    if path == "kb/release-confirm"
        || path == "kb/draft/files"
        || path.starts_with("kb/draft/files/")
        || path.starts_with("kb/submissions/")
    {
        let api_path = path.trim_start_matches("kb/").to_owned();
        let result = admin_kb_write(
            State(state),
            headers,
            Path(api_path),
            Json(page_form_request(&form)),
        )
        .await;
        return match result {
            Ok((_, Json(_))) if path == "kb/release-confirm" => page_redirect("/admin/kb/releases"),
            Ok((_, Json(_))) if path.starts_with("kb/submissions/") => {
                page_redirect("/admin/kb/submissions")
            }
            Ok((_, Json(_))) => page_redirect("/admin/kb/draft"),
            Err((status, Json(value))) => (status, Json(value)).into_response(),
        };
    }
    let (status, Json(value)) = admin_error(
        StatusCode::NOT_FOUND,
        "E_NOT_FOUND",
        "admin page action not found",
    );
    (status, Json(value)).into_response()
}

async fn request_id(mut request: Request, next: Next) -> Response {
    let id = request
        .headers()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .filter(|value| valid_request_id(value))
        .map(str::to_owned)
        .unwrap_or_else(generate_request_id);
    request.headers_mut().insert(
        "x-request-id",
        HeaderValue::from_str(&id).expect("uuid is a valid header"),
    );
    if request.uri().path().starts_with("/api/")
        && request
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("text/plain"))
    {
        request
            .headers_mut()
            .insert("content-type", HeaderValue::from_static("application/json"));
    }
    let response = next.run(request).await;
    let status = response.status();
    let (mut parts, body) = response.into_parts();
    let is_html = parts
        .headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("text/html"));
    if (status.is_client_error() || status.is_server_error()) && !is_html {
        let bytes = to_bytes(body, 1024 * 1024).await.unwrap_or_default();
        let mut value = serde_json::from_slice::<serde_json::Value>(&bytes).unwrap_or_else(|_| {
            let message = String::from_utf8_lossy(&bytes).trim().to_owned();
            let message = if message.is_empty() { status.canonical_reason().unwrap_or("request failed").to_owned() } else { message };
            json!({"error": {"code": if status == StatusCode::NOT_FOUND { "E_NOT_FOUND" } else if status == StatusCode::METHOD_NOT_ALLOWED { "E_METHOD_NOT_ALLOWED" } else { "E_INVALID_PARAMS" }, "message": message, "source": "center", "retryable": status.is_server_error()}})
        });
        if let Some(error) = value
            .get_mut("error")
            .and_then(serde_json::Value::as_object_mut)
        {
            error.insert("request_id".into(), serde_json::Value::String(id.clone()));
        }
        parts.headers.remove("content-length");
        parts
            .headers
            .insert("content-type", HeaderValue::from_static("application/json"));
        parts.headers.insert(
            "x-request-id",
            HeaderValue::from_str(&id).expect("request id is a valid header"),
        );
        return Response::from_parts(parts, Body::from(value.to_string()));
    }
    let mut response = Response::from_parts(parts, body);
    response.headers_mut().insert(
        "x-request-id",
        HeaderValue::from_str(&id).expect("uuid is a valid header"),
    );
    response
}

async fn admin_overview(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "viewer")?;
    let Some(storage) = state.storage.as_ref() else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let tasks: i64 = sqlx::query_scalar("SELECT count(*) FROM forward.task")
        .fetch_one(storage.pool())
        .await
        .map_err(|_| {
            admin_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "E_STORAGE",
                "overview query failed",
            )
        })?;
    let running: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM forward.task WHERE status IN ('pending', 'dispatched', 'running')",
    )
    .fetch_one(storage.pool())
    .await
    .unwrap_or_default();
    let failed: i64 = sqlx::query_scalar("SELECT count(*) FROM forward.task WHERE status IN ('failed', 'timeout_not_started', 'timeout_unknown')")
        .fetch_one(storage.pool()).await.unwrap_or_default();
    let devices: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM forward.principal WHERE role = 'edge' AND purged_at IS NULL",
    )
    .fetch_one(storage.pool())
    .await
    .map_err(|_| {
        admin_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "E_STORAGE",
            "overview query failed",
        )
    })?;
    let hub = state.hub.lock().await;
    let connections = hub.connections.len();
    let online_devices = hub.edges.len();
    Ok(Json(json!({
        "tasks": {"total": tasks, "running": running, "failed": failed},
        "devices": {"total": devices, "online": online_devices, "offline": devices.saturating_sub(online_devices as i64)},
        "connections": {"active": connections},
        "quota": {"devices_used": devices, "devices_max": serde_json::Value::Null, "warning": false},
    })))
}

async fn admin_tasks(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<AdminListQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "viewer")?;
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let limit = list_limit(query.limit)?;
    let cursor = parse_cursor(query.cursor.as_deref())?;
    valid_task_status(query.status.as_deref())?;
    let total: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM forward.task WHERE ($1::text IS NULL OR status = $1)",
    )
    .bind(query.status.as_deref())
    .fetch_one(storage.pool())
    .await
    .map_err(|_| {
        admin_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "E_STORAGE",
            "task count failed",
        )
    })?;
    let rows = sqlx::query("SELECT task_id, device_id, request_id, conn_id, action, status, outcome, error_code, duration_ms, exit_code, dispatched_at, created_at, finished_at FROM forward.task WHERE ($1::text IS NULL OR status = $1) AND ($2::timestamptz IS NULL OR (created_at, task_id) < ($2, $3)) ORDER BY created_at DESC, task_id DESC LIMIT $4")
        .bind(query.status.as_deref())
        .bind(cursor.as_ref().map(|cursor| cursor.created_at))
        .bind(cursor.as_ref().map(|cursor| cursor.id.as_str()))
        .bind(limit + 1)
        .fetch_all(storage.pool()).await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "task query failed"))?;
    let has_next = rows.len() as i64 > limit;
    let tasks = rows
        .into_iter()
        .take(limit as usize)
        .map(|row| {
            json!({
                "task_id": row.get::<String, _>("task_id"),
                "device_id": row.get::<Option<String>, _>("device_id"),
                "request_id": row.get::<Option<String>, _>("request_id"),
                "conn_id": row.get::<Option<String>, _>("conn_id"),
                "action": row.get::<String, _>("action"),
                "status": row.get::<String, _>("status"),
                "outcome": row.get::<Option<String>, _>("outcome"),
                "error_code": row.get::<Option<String>, _>("error_code"),
                "duration_ms": row.get::<Option<i32>, _>("duration_ms"),
                "exit_code": row.get::<Option<i32>, _>("exit_code"),
                "dispatched_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("dispatched_at"),
                "created_at": row.get::<chrono::DateTime<chrono::Utc>, _>("created_at"),
                "finished_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("finished_at")
            })
        })
        .collect::<Vec<_>>();
    let next_cursor = has_next.then(|| {
        tasks.last().and_then(|task| {
            Some(make_cursor(
                &chrono::DateTime::parse_from_rfc3339(task.get("created_at")?.as_str()?)
                    .ok()?
                    .with_timezone(&chrono::Utc),
                task.get("task_id")?.as_str()?,
            ))
        })
    });
    Ok(Json(
        json!({"tasks": tasks, "total": total, "limit": limit, "next_cursor": next_cursor.flatten()}),
    ))
}

async fn admin_task_detail(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(task_id): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "viewer")?;
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let row = sqlx::query("SELECT task_id, principal_id, request_id, client_id, device_id, conn_id, action, input, status, outcome, result, error_code, error_json, exit_code, duration_ms, deadline_at, cancel_requested_at, dispatched_at, started_at, last_progress_at, created_at, updated_at, finished_at FROM forward.task WHERE task_id = $1")
        .bind(&task_id).fetch_optional(storage.pool()).await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "task lookup failed"))?;
    let Some(row) = row else {
        return Err(admin_error(
            StatusCode::NOT_FOUND,
            "E_NOT_FOUND",
            "task not found",
        ));
    };
    let events = sqlx::query("SELECT event_id, event_type, phase, data_json, created_at FROM forward.task_event WHERE task_id = $1 ORDER BY created_at, event_id")
        .bind(&task_id).fetch_all(storage.pool()).await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "task event lookup failed"))?
        .into_iter()
        .map(|event| json!({"event_id": event.get::<String, _>("event_id"), "event_type": event.get::<String, _>("event_type"), "phase": event.get::<Option<String>, _>("phase"), "data": redact_sensitive_value(event.get::<serde_json::Value, _>("data_json")), "created_at": event.get::<chrono::DateTime<chrono::Utc>, _>("created_at")}))
        .collect::<Vec<_>>();
    let outputs = sqlx::query("SELECT output_id, stream, content, sequence, size, md5, created_at FROM forward.task_output WHERE task_id = $1 ORDER BY sequence, output_id")
        .bind(&task_id).fetch_all(storage.pool()).await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "task output lookup failed"))?
        .into_iter()
        .map(|output| json!({"output_id": output.get::<String, _>("output_id"), "stream": output.get::<String, _>("stream"), "content": redact_sensitive_value(json!(output.get::<String, _>("content"))), "sequence": output.get::<i64, _>("sequence"), "size": output.get::<i64, _>("size"), "md5": output.get::<Option<String>, _>("md5"), "created_at": output.get::<chrono::DateTime<chrono::Utc>, _>("created_at")}))
        .collect::<Vec<_>>();
    let output = outputs.first().map(|output| json!({"head": output.get("content").cloned().unwrap_or(serde_json::Value::Null), "tail": output.get("content").cloned().unwrap_or(serde_json::Value::Null), "md5": output.get("md5").cloned().unwrap_or(serde_json::Value::Null), "size": output.get("size").cloned().unwrap_or(json!(0))})).unwrap_or_else(|| json!({"head": "", "tail": "", "md5": null, "size": 0}));
    Ok(Json(json!({
        "task_id": row.get::<String, _>("task_id"),
        "request_id": row.get::<Option<String>, _>("request_id"), "client_id": row.get::<Option<String>, _>("client_id"),
        "device_id": row.get::<Option<String>, _>("device_id"), "conn_id": row.get::<Option<String>, _>("conn_id"),
        "action": row.get::<String, _>("action"),
        "status": row.get::<String, _>("status"), "outcome": row.get::<Option<String>, _>("outcome"),
        "code": row.get::<Option<String>, _>("error_code"), "error_code": row.get::<Option<String>, _>("error_code"),
        "error": row.get::<Option<serde_json::Value>, _>("error_json").map(redact_sensitive_value), "error_json": row.get::<Option<serde_json::Value>, _>("error_json").map(redact_sensitive_value), "exit_code": row.get::<Option<i32>, _>("exit_code"),
        "duration_ms": row.get::<Option<i32>, _>("duration_ms"), "deadline_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("deadline_at"),
        "dispatched_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("dispatched_at"), "started_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("started_at"), "last_progress_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("last_progress_at"), "expires_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("deadline_at"), "params": redact_sensitive_value(row.get::<serde_json::Value, _>("input")),
        "cancel_requested_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("cancel_requested_at"),
        "created_at": row.get::<chrono::DateTime<chrono::Utc>, _>("created_at"), "updated_at": row.get::<chrono::DateTime<chrono::Utc>, _>("updated_at"),
        "finished_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("finished_at"),
        "output": output, "events": events
    })))
}

async fn admin_cancel_task(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(task_id): Path<String>,
    body: Option<Json<CancelTaskRequest>>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "operator")?;
    require_csrf(&auth, &headers)?;
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let request_id = headers
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let reason = body
        .and_then(|body| body.0.reason)
        .unwrap_or_else(|| "task cancellation requested".to_owned());
    let source_ip = headers
        .get("x-forwarded-for")
        .and_then(|value| value.to_str().ok());
    let idempotency = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .map(|value| format!("task-cancel:{}:{value}", auth.user_id));
    if let Some(key) = &idempotency
        && let Some(response) = state.idempotency.lock().await.get(key).cloned()
    {
        return Ok(Json(response));
    }
    let existing =
        sqlx::query("SELECT status, cancel_requested_at FROM forward.task WHERE task_id = $1")
            .bind(&task_id)
            .fetch_optional(storage.pool())
            .await
            .map_err(|_| {
                admin_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "E_STORAGE",
                    "task lookup failed",
                )
            })?;
    let Some(existing) = existing else {
        write_audit_context(
            &storage,
            Some(&auth.user_id),
            "task_cancel",
            "forward.task",
            &task_id,
            "rejected",
            request_id,
            &reason,
            source_ip,
        )
        .await;
        return Err(admin_error(
            StatusCode::NOT_FOUND,
            "E_NOT_FOUND",
            "task not found",
        ));
    };
    let current_status = existing.get::<String, _>("status");
    if current_status == "cancelled" {
        let response = json!({"task_id": task_id, "status": current_status, "cancelled": true, "cancel_requested_at": existing.get::<Option<chrono::DateTime<chrono::Utc>>, _>("cancel_requested_at")});
        if let Some(key) = idempotency {
            state.idempotency.lock().await.insert(key, response.clone());
        }
        return Ok(Json(response));
    }
    if [
        "succeeded",
        "failed",
        "timeout_not_started",
        "timeout_unknown",
    ]
    .contains(&current_status.as_str())
    {
        write_audit_context(
            &storage,
            Some(&auth.user_id),
            "task_cancel",
            "forward.task",
            &task_id,
            "rejected",
            request_id,
            &reason,
            source_ip,
        )
        .await;
        return Err(admin_error(
            StatusCode::CONFLICT,
            "E_CONFLICT",
            "task is already finished",
        ));
    }
    let row = sqlx::query("UPDATE forward.task SET status = 'cancelled', cancel_requested_at = now(), finished_at = now(), updated_at = now() WHERE task_id = $1 AND status NOT IN ('succeeded','failed','cancelled','timeout_not_started','timeout_unknown') RETURNING task_id, status, updated_at, cancel_requested_at")
        .bind(&task_id).fetch_optional(storage.pool()).await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "task cancellation failed"))?;
    let Some(row) = row else {
        write_audit_context(
            &storage,
            Some(&auth.user_id),
            "task_cancel",
            "forward.task",
            &task_id,
            "rejected",
            request_id,
            &reason,
            source_ip,
        )
        .await;
        return Err(admin_error(
            StatusCode::CONFLICT,
            "E_CONFLICT",
            "task cancellation raced with completion",
        ));
    };
    write_audit_context(
        &storage,
        Some(&auth.user_id),
        "task_cancel",
        "forward.task",
        &task_id,
        "succeeded",
        request_id,
        &reason,
        source_ip,
    )
    .await;
    let response = json!({"task_id": row.get::<String, _>("task_id"), "status": row.get::<String, _>("status"), "cancelled": true, "cancel_requested_at": row.get::<chrono::DateTime<chrono::Utc>, _>("cancel_requested_at"), "updated_at": row.get::<chrono::DateTime<chrono::Utc>, _>("updated_at")});
    if let Some(key) = idempotency {
        state.idempotency.lock().await.insert(key, response.clone());
    }
    Ok(Json(response))
}

async fn admin_devices(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<AdminListQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "viewer")?;
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let limit = list_limit(query.limit)?;
    let cursor = parse_cursor(query.cursor.as_deref())?;
    let state_filter = query.state.as_deref().or(query.states.as_deref());
    valid_states(state_filter)?;
    let sort = query.sort.as_deref().unwrap_or("created_at");
    if !["created_at", "name", "last_seen_at"].contains(&sort) {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "invalid device sort",
        ));
    }
    let order = query.order.as_deref().unwrap_or("desc");
    if !["asc", "desc"].contains(&order) {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "invalid device order",
        ));
    }
    let include_purged = query.include_purged
        || query
            .state
            .as_deref()
            .or(query.states.as_deref())
            .is_some_and(|states| states.split(',').any(|state| state.trim() == "purged"));
    let state_expression = "CASE WHEN purged_at IS NOT NULL THEN 'purged' WHEN reenroll_required_at IS NOT NULL AND reenroll_required_at <= now() THEN 'reset_required' WHEN NOT enabled THEN 'disabled' ELSE 'active' END";
    let filter = state_filter;
    let count_sql = format!(
        "SELECT count(*) FROM forward.principal WHERE role = 'edge' AND ($1 OR purged_at IS NULL) AND ($2::text IS NULL OR {state_expression} = ANY(string_to_array($2, ','))) AND ($3 AND last_seen_at IS NULL OR NOT $3)"
    );
    let total: i64 = sqlx::query_scalar(&count_sql)
        .bind(include_purged)
        .bind(filter)
        .bind(query.never_connected)
        .fetch_one(storage.pool())
        .await
        .map_err(|_| {
            admin_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "E_STORAGE",
                "device count failed",
            )
        })?;
    let query_sql = format!(
        "SELECT principal_id, entity_id, device_code, install_id, superseded_by, name, enabled, capabilities_json, client_version, last_seen_at, created_at, purged_at, reenroll_required_at FROM forward.principal WHERE role = 'edge' AND ($1 OR purged_at IS NULL) AND ($2::text IS NULL OR {state_expression} = ANY(string_to_array($2, ','))) AND ($3 AND last_seen_at IS NULL OR NOT $3) AND ($4::timestamptz IS NULL OR (created_at, principal_id) < ($4, $5)) ORDER BY {sort} {order}, principal_id {order} LIMIT $6"
    );
    let rows = sqlx::query(&query_sql)
        .bind(include_purged)
        .bind(filter)
        .bind(query.never_connected)
        .bind(cursor.as_ref().map(|cursor| cursor.created_at))
        .bind(cursor.as_ref().map(|cursor| cursor.id.as_str()))
        .bind(limit + 1)
        .fetch_all(storage.pool())
        .await
        .map_err(|_| {
            admin_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "E_STORAGE",
                "device query failed",
            )
        })?;
    let has_next = rows.len() as i64 > limit;
    let online = state
        .hub
        .lock()
        .await
        .edges
        .keys()
        .cloned()
        .collect::<HashSet<_>>();
    let devices = rows.into_iter().take(limit as usize).map(|row| {
        let entity_id = row.get::<String, _>("entity_id");
        let last_seen_at = row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("last_seen_at");
        let purged_at = row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("purged_at");
        let reset_required = row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("reenroll_required_at").is_some_and(|value| value <= chrono::Utc::now());
        let state_name = if purged_at.is_some() { "purged" } else if reset_required { "reset_required" } else if !row.get::<bool, _>("enabled") { "disabled" } else { "active" };
        json!({"principal_id": row.get::<String, _>("principal_id"), "device_id": entity_id, "entity_id": row.get::<String, _>("entity_id"), "device_code": row.get::<Option<String>, _>("device_code"), "install_id": row.get::<Option<String>, _>("install_id"), "superseded_by": row.get::<Option<String>, _>("superseded_by"), "name": row.get::<Option<String>, _>("name"), "enabled": row.get::<bool, _>("enabled"), "capabilities": row.get::<serde_json::Value, _>("capabilities_json"), "client_version": row.get::<Option<String>, _>("client_version"), "online": online.contains(&entity_id), "state": state_name, "last_seen_at": last_seen_at, "days_since_seen": last_seen_at.map(|value| (chrono::Utc::now() - value).num_days()), "created_at": row.get::<chrono::DateTime<chrono::Utc>, _>("created_at")})
    }).collect::<Vec<_>>();
    let next_cursor = has_next.then(|| {
        devices.last().and_then(|device| {
            Some(make_key_cursor(
                "k",
                &chrono::DateTime::parse_from_rfc3339(device.get("created_at")?.as_str()?)
                    .ok()?
                    .with_timezone(&chrono::Utc),
                device.get("device_id")?.as_str()?,
            ))
        })
    });
    Ok(Json(
        json!({"devices": devices, "total": total, "limit": limit, "next_cursor": next_cursor.flatten()}),
    ))
}

async fn admin_connections(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "viewer")?;
    let hub = state.hub.lock().await;
    let connections = hub.connections.iter().map(|(id, connection)| json!({"conn_id": id, "edge_id": connection.edge_id, "device_id": connection.edge_id, "client_session_id": connection.client_session_id, "client_id": hub.session_entities.get(&connection.client_session_id), "state": "ready", "created_at": connection.created_at})).collect::<Vec<_>>();
    Ok(Json(
        json!({"connections": connections, "total": connections.len(), "limit": connections.len(), "next_cursor": null}),
    ))
}

async fn admin_clients(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<AdminListQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "viewer")?;
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let limit = list_limit(query.limit)?;
    let cursor = parse_cursor(query.cursor.as_deref())?;
    let total: i64 = sqlx::query_scalar("SELECT count(*) FROM forward.principal WHERE role = 'client' AND ($1 OR purged_at IS NULL)")
        .bind(query.include_purged)
        .fetch_one(storage.pool())
        .await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "client count failed"))?;
    let rows = sqlx::query("SELECT principal_id, entity_id, name, enabled, client_version, last_seen_at, created_at, purged_at FROM forward.principal WHERE role = 'client' AND ($1 OR purged_at IS NULL) AND ($2::timestamptz IS NULL OR (created_at, principal_id) < ($2, $3)) ORDER BY created_at DESC, principal_id DESC LIMIT $4")
        .bind(query.include_purged)
        .bind(cursor.as_ref().map(|cursor| cursor.created_at))
        .bind(cursor.as_ref().map(|cursor| cursor.id.as_str()))
        .bind(limit + 1)
        .fetch_all(storage.pool())
        .await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "client query failed"))?;
    let has_next = rows.len() as i64 > limit;
    let online_clients = state
        .hub
        .lock()
        .await
        .clients
        .keys()
        .cloned()
        .collect::<HashSet<_>>();
    let clients = rows
        .into_iter()
        .take(limit as usize)
        .map(|row| {
            json!({
                "principal_id": row.get::<String, _>("principal_id"),
                "node_id": row.get::<String, _>("entity_id"),
                "name": row.get::<Option<String>, _>("name"),
                "enabled": row.get::<bool, _>("enabled"),
                "client_version": row.get::<Option<String>, _>("client_version"),
                "state": if row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("purged_at").is_some() { "purged" } else if row.get::<bool, _>("enabled") { "active" } else { "disabled" },
                "online": online_clients.contains(&row.get::<String, _>("entity_id")),
                "has_principal": true,
                "has_node": true,
                "last_seen_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("last_seen_at"),
                "created_at": row.get::<chrono::DateTime<chrono::Utc>, _>("created_at")
            })
        })
        .collect::<Vec<_>>();
    let next_cursor = has_next.then(|| {
        clients.last().and_then(|client| {
            Some(make_cursor(
                &chrono::DateTime::parse_from_rfc3339(client.get("created_at")?.as_str()?)
                    .ok()?
                    .with_timezone(&chrono::Utc),
                client.get("node_id")?.as_str()?,
            ))
        })
    });
    Ok(Json(
        json!({"clients": clients, "total": total, "limit": limit, "next_cursor": next_cursor.flatten()}),
    ))
}

async fn admin_kb(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(path): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "viewer")?;
    if path == "draft" || path.starts_with("draft/") || path == "release-confirm" {
        require_role(&auth, "admin")?;
    }
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    match path.as_str() {
        "draft" => {
            let revision: i64 =
                sqlx::query_scalar("SELECT COALESCE(MAX((metadata->>'revision')::bigint), 0) FROM knowledge.node WHERE enabled = true")
                    .fetch_one(storage.pool())
                    .await
                    .unwrap_or_default();
            let files = sqlx::query("SELECT node_id, name, title, content, updated_at FROM knowledge.node WHERE enabled = true ORDER BY name, node_id")
                .fetch_all(storage.pool()).await
                .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge draft lookup failed"))?
                .into_iter()
                .map(|row| json!({"path": row.get::<Option<String>, _>("name").or_else(|| row.get::<Option<String>, _>("title")).unwrap_or_else(|| row.get::<String, _>("node_id")), "content": row.get::<Option<String>, _>("content").unwrap_or_default(), "updated_at": row.get::<chrono::DateTime<chrono::Utc>, _>("updated_at")}))
                .collect::<Vec<_>>();
            Ok(Json(json!({"revision": revision.max(1), "files": files})))
        }
        value if value == "submissions" || value.starts_with("submissions?") => {
            let status = query.get("status").map(String::as_str);
            let rows = sqlx::query("SELECT submission_id, node_id, summary, status, created_at, updated_at FROM knowledge.submission WHERE ($1::text IS NULL OR status = $1) ORDER BY created_at DESC LIMIT 200")
                .bind(status).fetch_all(storage.pool()).await
                .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge submission lookup failed"))?;
            Ok(Json(
                json!({"submissions": rows.into_iter().map(|row| json!({"submission_id": row.get::<String, _>("submission_id"), "node_id": row.get::<Option<String>, _>("node_id"), "summary": row.get::<Option<String>, _>("summary"), "status": row.get::<String, _>("status"), "created_at": row.get::<chrono::DateTime<chrono::Utc>, _>("created_at"), "updated_at": row.get::<chrono::DateTime<chrono::Utc>, _>("updated_at")})).collect::<Vec<_>>() }),
            ))
        }
        value if value.starts_with("documents/") => {
            let document_path = value.trim_start_matches("documents/");
            if let Some(version) = query.get("version") {
                let row = sqlx::query("SELECT rf.path, b.content, r.version FROM knowledge.release_file rf JOIN knowledge.release r ON r.release_id = rf.release_id LEFT JOIN knowledge.blob b ON b.blob_id = rf.blob_id WHERE r.version = $1 AND rf.path = $2")
                    .bind(version)
                    .bind(document_path)
                    .fetch_optional(storage.pool())
                    .await
                    .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge release document lookup failed"))?;
                let Some(row) = row else {
                    return Err(admin_error(
                        StatusCode::NOT_FOUND,
                        "E_NOT_FOUND",
                        "knowledge document not found",
                    ));
                };
                return Ok(Json(json!({
                    "path": row.get::<String, _>("path"),
                    "content": row.get::<Option<Vec<u8>>, _>("content").map(|content| String::from_utf8_lossy(&content).to_string()).unwrap_or_default(),
                    "version": row.get::<Option<String>, _>("version")
                })));
            }
            let row = sqlx::query("SELECT center_id, title, content, version, updated_at FROM knowledge.chunks WHERE center_id = $1 AND deleted = false")
                .bind(document_path).fetch_optional(storage.pool()).await
                .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge document lookup failed"))?;
            let Some(row) = row else {
                return Err(admin_error(
                    StatusCode::NOT_FOUND,
                    "E_NOT_FOUND",
                    "knowledge document not found",
                ));
            };
            Ok(Json(
                json!({"path": row.get::<String, _>("center_id"), "title": row.get::<Option<String>, _>("title"), "content": row.get::<String, _>("content"), "version": row.get::<Option<String>, _>("version"), "updated_at": row.get::<chrono::DateTime<chrono::Utc>, _>("updated_at")}),
            ))
        }
        "documents" => {
            if let Some(version) = query.get("version") {
                let rows = sqlx::query("SELECT rf.path, r.version FROM knowledge.release_file rf JOIN knowledge.release r ON r.release_id = rf.release_id WHERE r.version = $1 ORDER BY rf.path")
                    .bind(version)
                    .fetch_all(storage.pool())
                    .await
                    .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge release document list failed"))?;
                return Ok(Json(
                    json!({"documents": rows.into_iter().map(|row| json!({"path": row.get::<String, _>("path"), "version": row.get::<Option<String>, _>("version")})).collect::<Vec<_>>() }),
                ));
            }
            let rows = sqlx::query("SELECT center_id, title, version, updated_at FROM knowledge.chunks WHERE deleted = false ORDER BY updated_at DESC LIMIT 200")
                .fetch_all(storage.pool()).await.map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge document list failed"))?;
            Ok(Json(
                json!({"documents": rows.into_iter().map(|row| json!({"path": row.get::<String, _>("center_id"), "title": row.get::<Option<String>, _>("title"), "version": row.get::<Option<String>, _>("version"), "updated_at": row.get::<chrono::DateTime<chrono::Utc>, _>("updated_at")})).collect::<Vec<_>>() }),
            ))
        }
        value if value.starts_with("draft/files/") => {
            let file_path = value.trim_start_matches("draft/files/");
            let row = sqlx::query("SELECT node_id, name, content, updated_at FROM knowledge.node WHERE name = $1 AND enabled = true")
                .bind(file_path).fetch_optional(storage.pool()).await.map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge draft file lookup failed"))?;
            let Some(row) = row else {
                return Err(admin_error(
                    StatusCode::NOT_FOUND,
                    "E_NOT_FOUND",
                    "draft file not found",
                ));
            };
            Ok(Json(
                json!({"path": row.get::<Option<String>, _>("name"), "content": row.get::<Option<String>, _>("content").unwrap_or_default(), "updated_at": row.get::<chrono::DateTime<chrono::Utc>, _>("updated_at")}),
            ))
        }
        value if value.starts_with("nodes/") => {
            let node_id = value.trim_start_matches("nodes/");
            let row = sqlx::query("SELECT node_id, kind, name, title, content, metadata, enabled, created_at, updated_at FROM knowledge.node WHERE node_id = $1")
                .bind(node_id).fetch_optional(storage.pool()).await.map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge node lookup failed"))?;
            let Some(row) = row else {
                return Err(admin_error(
                    StatusCode::NOT_FOUND,
                    "E_NOT_FOUND",
                    "knowledge node not found",
                ));
            };
            Ok(Json(
                json!({"node_id": row.get::<String, _>("node_id"), "kind": row.get::<String, _>("kind"), "name": row.get::<Option<String>, _>("name"), "title": row.get::<Option<String>, _>("title"), "content": redact_sensitive_value(json!(row.get::<Option<String>, _>("content").unwrap_or_default())), "metadata": redact_sensitive_value(row.get::<serde_json::Value, _>("metadata")), "enabled": row.get::<bool, _>("enabled"), "created_at": row.get::<chrono::DateTime<chrono::Utc>, _>("created_at"), "updated_at": row.get::<chrono::DateTime<chrono::Utc>, _>("updated_at")}),
            ))
        }
        "nodes" => {
            let rows = sqlx::query("SELECT node_id, kind, name, title, enabled, created_at, updated_at FROM knowledge.node ORDER BY created_at DESC LIMIT 200")
                .fetch_all(storage.pool()).await.map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge node list failed"))?;
            Ok(Json(
                json!({"nodes": rows.into_iter().map(|row| json!({"node_id": row.get::<String, _>("node_id"), "kind": row.get::<String, _>("kind"), "name": row.get::<Option<String>, _>("name"), "title": row.get::<Option<String>, _>("title"), "enabled": row.get::<bool, _>("enabled"), "created_at": row.get::<chrono::DateTime<chrono::Utc>, _>("created_at"), "updated_at": row.get::<chrono::DateTime<chrono::Utc>, _>("updated_at")})).collect::<Vec<_>>() }),
            ))
        }
        value if value.starts_with("submissions/") => {
            let submission_id = value.trim_start_matches("submissions/");
            let row = sqlx::query("SELECT submission_id, node_id, summary, status, payload, created_at, updated_at, reviewed_at, review_comment, staged_at FROM knowledge.submission WHERE submission_id = $1")
                .bind(submission_id).fetch_optional(storage.pool()).await.map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge submission lookup failed"))?;
            let Some(row) = row else {
                return Err(admin_error(
                    StatusCode::NOT_FOUND,
                    "E_NOT_FOUND",
                    "submission not found",
                ));
            };
            Ok(Json(
                json!({"submission_id": row.get::<String, _>("submission_id"), "node_id": row.get::<Option<String>, _>("node_id"), "summary": row.get::<Option<String>, _>("summary"), "status": row.get::<String, _>("status"), "payload": redact_sensitive_value(row.get::<serde_json::Value, _>("payload")), "created_at": row.get::<chrono::DateTime<chrono::Utc>, _>("created_at"), "updated_at": row.get::<chrono::DateTime<chrono::Utc>, _>("updated_at"), "reviewed_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("reviewed_at"), "review_comment": row.get::<Option<String>, _>("review_comment"), "staged_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("staged_at")}),
            ))
        }
        "release-confirm" => {
            let revision: i64 = sqlx::query_scalar("SELECT COALESCE(MAX((metadata->>'revision')::bigint), 0) FROM knowledge.node WHERE enabled = true").fetch_one(storage.pool()).await.unwrap_or_default();
            let files = sqlx::query("SELECT name, content FROM knowledge.node WHERE enabled = true AND name IS NOT NULL ORDER BY name").fetch_all(storage.pool()).await
                .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "release confirmation lookup failed"))?;
            let file_count = files.len();
            Ok(Json(
                json!({"revision": revision.max(1), "files": files.into_iter().map(|row| json!({"path": row.get::<String, _>("name"), "content": redact_sensitive_value(json!(row.get::<Option<String>, _>("content").unwrap_or_default()))})).collect::<Vec<_>>(), "file_count": file_count}),
            ))
        }
        "search" => {
            let search = query.get("q").cloned().unwrap_or_default();
            if search.trim().is_empty() {
                return Err(admin_error(
                    StatusCode::BAD_REQUEST,
                    "E_INVALID_PARAMS",
                    "q is required",
                ));
            }
            let rows = sqlx::query("SELECT center_id, title, version, updated_at FROM knowledge.chunks WHERE deleted = false AND (title ILIKE '%' || $1 || '%' OR content ILIKE '%' || $1 || '%') ORDER BY updated_at DESC LIMIT 100")
                .bind(search.trim()).fetch_all(storage.pool()).await
                .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge search failed"))?;
            Ok(Json(
                json!({"documents": rows.into_iter().map(|row| json!({"path": row.get::<String, _>("center_id"), "title": row.get::<Option<String>, _>("title"), "version": row.get::<Option<String>, _>("version"), "updated_at": row.get::<chrono::DateTime<chrono::Utc>, _>("updated_at")})).collect::<Vec<_>>() }),
            ))
        }
        "releases" => {
            let rows = sqlx::query("SELECT release_id, version, summary, revision, created_at FROM knowledge.release ORDER BY created_at DESC LIMIT 200")
                .fetch_all(storage.pool()).await.map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge release lookup failed"))?;
            Ok(Json(
                json!({"releases": rows.into_iter().map(|row| json!({"release_id": row.get::<String, _>("release_id"), "version": row.get::<Option<String>, _>("version"), "summary": row.get::<Option<String>, _>("summary"), "revision": row.get::<i64, _>("revision"), "created_at": row.get::<chrono::DateTime<chrono::Utc>, _>("created_at")})).collect::<Vec<_>>() }),
            ))
        }
        value if value.starts_with("releases/") => {
            let release_path = value.trim_start_matches("releases/");
            let (version, _documents) = release_path
                .split_once("/documents")
                .unwrap_or((release_path, ""));
            let is_documents = release_path.contains("/documents");
            let release = sqlx::query("SELECT release_id, version, summary, revision, created_at FROM knowledge.release WHERE version = $1 OR release_id = $1")
                .bind(version).fetch_optional(storage.pool()).await
                .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge release lookup failed"))?;
            let Some(release) = release else {
                return Err(admin_error(
                    StatusCode::NOT_FOUND,
                    "E_NOT_FOUND",
                    "knowledge release not found",
                ));
            };
            if !is_documents {
                let rows = sqlx::query("SELECT rf.path, b.content FROM knowledge.release_file rf LEFT JOIN knowledge.blob b ON b.blob_id = rf.blob_id WHERE rf.release_id = $1 ORDER BY rf.path")
                    .bind(release.get::<String, _>("release_id"))
                    .fetch_all(storage.pool())
                    .await
                    .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge release document lookup failed"))?;
                return Ok(Json(
                    json!({"release_id": release.get::<String, _>("release_id"), "version": release.get::<Option<String>, _>("version"), "summary": release.get::<Option<String>, _>("summary"), "revision": release.get::<i64, _>("revision"), "created_at": release.get::<chrono::DateTime<chrono::Utc>, _>("created_at"), "documents": rows.into_iter().map(|row| json!({"path": row.get::<String, _>("path"), "content": row.get::<Option<Vec<u8>>, _>("content").map(|content| String::from_utf8_lossy(&content).to_string()), "change": "modify"})).collect::<Vec<_>>()}),
                ));
            }
            let rows = sqlx::query("SELECT rf.path, b.content FROM knowledge.release_file rf LEFT JOIN knowledge.blob b ON b.blob_id = rf.blob_id WHERE rf.release_id = $1 ORDER BY rf.path")
                .bind(release.get::<String, _>("release_id")).fetch_all(storage.pool()).await
                .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge release document lookup failed"))?;
            Ok(Json(
                json!({"release_id": release.get::<String, _>("release_id"), "version": release.get::<Option<String>, _>("version"), "documents": rows.into_iter().map(|row| json!({"path": row.get::<String, _>("path"), "content": row.get::<Option<Vec<u8>>, _>("content").map(|content| String::from_utf8_lossy(&content).to_string())})).collect::<Vec<_>>() }),
            ))
        }
        _ => Err(admin_error(
            StatusCode::NOT_FOUND,
            "E_NOT_FOUND",
            "knowledge admin path not found",
        )),
    }
}

async fn admin_kb_write(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(path): Path<String>,
    Json(request): Json<AdminKbWriteRequest>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    let review_or_apply = path
        .strip_prefix("submissions/")
        .is_some_and(|value| value.ends_with("/review") || value.ends_with("/apply-to-draft"));
    require_role(&auth, if review_or_apply { "operator" } else { "admin" })?;
    require_csrf(&auth, &headers)?;
    let _kb_write_guard = state.kb_write_lock.lock().await;
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    if path == "draft/files" || path.starts_with("draft/files/") {
        let file_path = request
            .path
            .clone()
            .or_else(|| path.strip_prefix("draft/files/").map(str::to_owned))
            .ok_or_else(|| {
                admin_error(
                    StatusCode::BAD_REQUEST,
                    "E_INVALID_PARAMS",
                    "path is required",
                )
            })?;
        if !valid_kb_path(&file_path) {
            return Err(admin_error(
                StatusCode::BAD_REQUEST,
                "E_INVALID_PARAMS",
                "invalid draft path",
            ));
        }
        let content = request.content.clone().unwrap_or_default();
        let current = sqlx::query("SELECT node_id, metadata->>'revision' AS revision FROM knowledge.node WHERE name = $1 AND enabled = true ORDER BY updated_at DESC LIMIT 1")
            .bind(&file_path).fetch_optional(storage.pool()).await
            .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge draft lookup failed"))?;
        let current_revision = current
            .as_ref()
            .and_then(|row| row.get::<Option<String>, _>("revision"))
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(0);
        if let Some(expected_revision) = request.expected_revision
            && current.is_some()
            && expected_revision != current_revision
        {
            return Err(kb_revision_conflict(expected_revision, current_revision));
        }
        let revision = current_revision.max(request.expected_revision.unwrap_or(1)) + 1;
        let metadata = json!({"revision": revision});
        if let Some(current) = current {
            sqlx::query("UPDATE knowledge.node SET content = $1, metadata = $2, updated_at = now() WHERE node_id = $3")
                .bind(&content).bind(metadata).bind(current.get::<String, _>("node_id")).execute(storage.pool()).await
                .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge draft write failed"))?;
        } else {
            let node_id = uuid::Uuid::new_v4().to_string();
            sqlx::query("INSERT INTO knowledge.node (node_id, kind, name, title, content, metadata) VALUES ($1, 'document', $2, $2, $3, $4)")
                .bind(&node_id).bind(&file_path).bind(&content).bind(metadata).execute(storage.pool()).await
                .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge draft write failed"))?;
        }
        write_audit(
            &storage,
            Some(&auth.user_id),
            "kb_draft_write",
            "admin.kb.draft",
            &file_path,
            "succeeded",
        )
        .await;
        return Ok((
            StatusCode::OK,
            Json(json!({"path": file_path, "content": content, "revision": revision})),
        ));
    }
    if path == "submissions" {
        let submission_id = uuid::Uuid::new_v4().to_string();
        sqlx::query("INSERT INTO knowledge.submission (submission_id, status, summary, payload, reviewed_by, review_comment) VALUES ($1, $2, $3, $4, $5, $6)")
            .bind(&submission_id).bind(request.status.as_deref().unwrap_or("pending")).bind(request.path.as_deref()).bind(json!({"content": request.content})).bind(Some(&auth.user_id)).bind(request.comment.as_deref()).execute(storage.pool()).await
            .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge submission write failed"))?;
        write_audit(
            &storage,
            Some(&auth.user_id),
            "kb_submission_create",
            "admin.kb.submission",
            &submission_id,
            "succeeded",
        )
        .await;
        return Ok((
            StatusCode::CREATED,
            Json(
                json!({"submission_id": submission_id, "status": request.status.unwrap_or_else(|| "pending".to_owned())}),
            ),
        ));
    }
    if path == "releases" || path == "release-confirm" {
        let version = request
            .version
            .clone()
            .unwrap_or_else(|| format!("v{}", chrono::Utc::now().timestamp()));
        let duplicate: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM knowledge.release WHERE version = $1)")
                .bind(&version)
                .fetch_one(storage.pool())
                .await
                .unwrap_or(false);
        if duplicate {
            return Err(admin_error(
                StatusCode::CONFLICT,
                "E_CONFLICT",
                "release version already exists",
            ));
        }
        let release_id = uuid::Uuid::new_v4().to_string();
        let revision: i64 =
            sqlx::query_scalar("SELECT COALESCE(MAX((metadata->>'revision')::bigint), 0) FROM knowledge.node WHERE enabled = true")
                .fetch_one(storage.pool())
                .await
                .unwrap_or_default();
        if let Some(expected_revision) = request.expected_revision
            && expected_revision != revision.max(1)
        {
            return Err(kb_revision_conflict(expected_revision, revision.max(1)));
        }
        let mut transaction = storage.pool().begin().await.map_err(|_| {
            admin_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "E_STORAGE",
                "knowledge release creation failed",
            )
        })?;
        sqlx::query("INSERT INTO knowledge.release (release_id, version, summary, created_by, revision, metadata) VALUES ($1, $2, $3, $4, $5, $6)")
            .bind(&release_id).bind(&version).bind(request.summary.as_deref().or(request.comment.as_deref())).bind(&auth.user_id).bind(revision).bind(json!({})).execute(&mut *transaction).await
            .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge release creation failed"))?;
        let files = sqlx::query(
            "SELECT name, content FROM knowledge.node WHERE enabled = true AND name IS NOT NULL",
        )
        .fetch_all(&mut *transaction)
        .await
        .map_err(|_| {
            admin_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "E_STORAGE",
                "knowledge release snapshot failed",
            )
        })?;
        for file in files {
            let path_name = file.get::<String, _>("name");
            let bytes = file
                .get::<Option<String>, _>("content")
                .unwrap_or_default()
                .into_bytes();
            let blob_id = uuid::Uuid::new_v4().to_string();
            let sha = Sha256::digest(&bytes)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            sqlx::query("INSERT INTO knowledge.blob (blob_id, content, size, sha256) VALUES ($1, $2, $3, $4)")
                .bind(&blob_id).bind(&bytes).bind(bytes.len() as i64).bind(&sha).execute(&mut *transaction).await
                .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge blob creation failed"))?;
            sqlx::query("INSERT INTO knowledge.release_file (release_id, path, blob_id, size) VALUES ($1, $2, $3, $4)")
                .bind(&release_id).bind(path_name).bind(blob_id).bind(bytes.len() as i64).execute(&mut *transaction).await
                .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge release file creation failed"))?;
        }
        transaction.commit().await.map_err(|_| {
            admin_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "E_STORAGE",
                "knowledge release commit failed",
            )
        })?;
        write_audit(
            &storage,
            Some(&auth.user_id),
            "kb_release_create",
            "admin.kb.release",
            &release_id,
            "succeeded",
        )
        .await;
        return Ok((
            StatusCode::CREATED,
            Json(json!({"release_id": release_id, "version": version, "revision": revision})),
        ));
    }
    if let Some(submission_id) = path
        .strip_prefix("submissions/")
        .and_then(|value| value.strip_suffix("/review"))
    {
        let updated = sqlx::query("UPDATE knowledge.submission SET status = COALESCE($1, status), reviewed_at = now(), reviewed_by = $2, review_comment = $3, updated_at = now() WHERE submission_id = $4")
            .bind(request.status.as_deref()).bind(&auth.user_id).bind(request.comment.as_deref()).bind(submission_id).execute(storage.pool()).await
            .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge review failed"))?;
        if updated.rows_affected() == 0 {
            return Err(admin_error(
                StatusCode::NOT_FOUND,
                "E_NOT_FOUND",
                "submission not found",
            ));
        }
        return Ok((
            StatusCode::OK,
            Json(json!({"submission_id": submission_id, "reviewed": true})),
        ));
    }
    if let Some(submission_id) = path
        .strip_prefix("submissions/")
        .and_then(|value| value.strip_suffix("/apply-to-draft"))
    {
        let updated = sqlx::query("UPDATE knowledge.submission SET staged_at = now(), updated_at = now() WHERE submission_id = $1")
            .bind(submission_id).execute(storage.pool()).await
            .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge apply failed"))?;
        if updated.rows_affected() == 0 {
            return Err(admin_error(
                StatusCode::NOT_FOUND,
                "E_NOT_FOUND",
                "submission not found",
            ));
        }
        return Ok((
            StatusCode::OK,
            Json(json!({"submission_id": submission_id, "applied": true})),
        ));
    }
    if path == "nodes" {
        let node_id = uuid::Uuid::new_v4().to_string();
        let client_token = format!("kb_client_{}", uuid::Uuid::new_v4());
        let node_name = request
            .name
            .as_deref()
            .or(request.path.as_deref())
            .unwrap_or(&node_id);
        sqlx::query("INSERT INTO knowledge.node (node_id, kind, name, title, content, metadata) VALUES ($1, 'document', $2, $2, $3, $4)")
            .bind(&node_id).bind(node_name).bind(request.content.as_deref()).bind(json!({"client_token_hash": hash_secret(&client_token)})).execute(storage.pool()).await
            .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge node creation failed"))?;
        return Ok((
            StatusCode::CREATED,
            Json(
                json!({"node_id": node_id, "name": node_name, "created": true, "client_token": client_token}),
            ),
        ));
    }
    Err(admin_error(
        StatusCode::NOT_FOUND,
        "E_NOT_FOUND",
        "knowledge write path not found",
    ))
}

async fn admin_kb_delete(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(path): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "admin")?;
    require_csrf(&auth, &headers)?;
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let file_path = path.strip_prefix("draft/files/").unwrap_or(&path);
    if !valid_kb_path(file_path) {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "invalid draft path",
        ));
    }
    let deleted = sqlx::query("UPDATE knowledge.node SET enabled = false, updated_at = now() WHERE name = $1 AND enabled = true")
        .bind(file_path).execute(storage.pool()).await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge draft delete failed"))?;
    if deleted.rows_affected() == 0 {
        return Err(admin_error(
            StatusCode::NOT_FOUND,
            "E_NOT_FOUND",
            "draft file not found",
        ));
    }
    write_audit(
        &storage,
        Some(&auth.user_id),
        "kb_draft_delete",
        "admin.kb.draft",
        file_path,
        "succeeded",
    )
    .await;
    Ok(Json(json!({"path": file_path, "deleted": true})))
}

async fn admin_create_client(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<CreateClientRequest>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "operator")?;
    require_csrf(&auth, &headers)?;
    if request.name.trim().is_empty() || request.name.chars().count() > 128 {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "name must contain 1 to 128 characters",
        ));
    }
    let ttl_hours = request.ttl_hours.unwrap_or(24);
    if !(1..=24 * 365).contains(&ttl_hours) {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "ttl_hours must be between 1 and 8760",
        ));
    }
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let node_id = uuid::Uuid::new_v4().to_string();
    let principal_id = uuid::Uuid::new_v4().to_string();
    let activation_code = format!("client_enroll-{}", uuid::Uuid::new_v4());
    let expires_at = chrono::Utc::now() + chrono::Duration::hours(ttl_hours);
    let metadata = json!({"activation_code_expires_at": expires_at, "activation_pending": true});
    sqlx::query("INSERT INTO forward.principal (principal_id, role, entity_id, name, secret_hash, metadata) VALUES ($1, 'client', $2, $3, $4, $5)")
        .bind(&principal_id).bind(&node_id).bind(request.name.trim()).bind(hash_secret(&activation_code)).bind(metadata)
        .execute(storage.pool()).await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "client creation failed"))?;
    write_audit(
        &storage,
        Some(&auth.user_id),
        "client_create",
        "admin.client",
        &node_id,
        "succeeded",
    )
    .await;
    Ok((
        StatusCode::CREATED,
        Json(
            json!({"client": {"node_id": node_id, "name": request.name.trim(), "enabled": true, "expires_at": expires_at}, "code": activation_code}),
        ),
    ))
}

async fn client_enroll(
    State(state): State<AppState>,
    Json(request): Json<ClientEnrollRequest>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)> {
    if request.activation_code.trim().is_empty() {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "activation_code is required",
        ));
    }
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let hash = hash_secret(request.activation_code.trim());
    let row = sqlx::query("SELECT principal_id, entity_id, name, enabled, metadata FROM forward.principal WHERE role = 'client' AND secret_hash = $1")
        .bind(hash).fetch_optional(storage.pool()).await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "client enrollment lookup failed"))?;
    let Some(row) = row else {
        return Err(admin_error(
            StatusCode::UNAUTHORIZED,
            "E_AUTH_UNAUTHORIZED",
            "activation code rejected",
        ));
    };
    if !row.get::<bool, _>("enabled") {
        return Err(admin_error(
            StatusCode::CONFLICT,
            "E_CONFLICT",
            "client is disabled",
        ));
    }
    let metadata = row.get::<serde_json::Value, _>("metadata");
    let expires_at = metadata
        .get("activation_code_expires_at")
        .and_then(serde_json::Value::as_str)
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
        .map(|value| value.with_timezone(&chrono::Utc));
    if expires_at.is_some_and(|value| value <= chrono::Utc::now()) {
        return Err(admin_error(
            StatusCode::UNAUTHORIZED,
            "E_AUTH_UNAUTHORIZED",
            "activation code expired",
        ));
    }
    let client_token = format!("cgl_client_{}", uuid::Uuid::new_v4());
    let mut metadata = metadata;
    if let Some(object) = metadata.as_object_mut() {
        object.remove("activation_code_expires_at");
        object.remove("activation_pending");
        object.insert("enrolled_at".into(), json!(chrono::Utc::now()));
    }
    sqlx::query("UPDATE forward.principal SET secret_hash = $1, metadata = $2, name = COALESCE($3, name), last_seen_at = now() WHERE principal_id = $4")
        .bind(hash_secret(&client_token)).bind(metadata).bind(request.name.as_deref()).bind(row.get::<String, _>("principal_id"))
        .execute(storage.pool()).await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "client enrollment failed"))?;
    Ok((
        StatusCode::CREATED,
        Json(
            json!({"node_id": row.get::<String, _>("entity_id"), "client_token": client_token, "name": request.name.or_else(|| row.get::<Option<String>, _>("name"))}),
        ),
    ))
}

async fn admin_update_client(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    Json(request): Json<UpdateClientRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "operator")?;
    require_csrf(&auth, &headers)?;
    if request.name.is_none() && request.enabled.is_none() {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "name or enabled is required",
        ));
    }
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let row = sqlx::query("UPDATE forward.principal SET name = COALESCE($1, name), enabled = COALESCE($2, enabled) WHERE entity_id = $3 AND role = 'client' RETURNING entity_id, name, enabled, last_seen_at")
        .bind(request.name.as_deref()).bind(request.enabled).bind(&node_id).fetch_optional(storage.pool()).await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "client update failed"))?;
    let Some(row) = row else {
        return Err(admin_error(
            StatusCode::NOT_FOUND,
            "E_NOT_FOUND",
            "client not found",
        ));
    };
    write_audit(
        &storage,
        Some(&auth.user_id),
        "client_update",
        "admin.client",
        &node_id,
        "succeeded",
    )
    .await;
    Ok(Json(
        json!({"client": {"node_id": row.get::<String, _>("entity_id"), "name": row.get::<Option<String>, _>("name"), "enabled": row.get::<bool, _>("enabled"), "last_seen_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("last_seen_at")}}),
    ))
}

async fn admin_client_detail(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "viewer")?;
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let row = sqlx::query("SELECT entity_id, principal_id, name, enabled, client_version, last_seen_at, created_at, purged_at FROM forward.principal WHERE entity_id = $1 AND role = 'client'")
        .bind(&node_id).fetch_optional(storage.pool()).await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "client lookup failed"))?;
    let Some(row) = row else {
        return Err(admin_error(
            StatusCode::NOT_FOUND,
            "E_NOT_FOUND",
            "client not found",
        ));
    };
    Ok(Json(
        json!({"client": {"node_id": row.get::<String, _>("entity_id"), "principal_id": row.get::<String, _>("principal_id"), "name": row.get::<Option<String>, _>("name"), "enabled": row.get::<bool, _>("enabled"), "client_version": row.get::<Option<String>, _>("client_version"), "online": state.hub.lock().await.clients.contains_key(&node_id), "last_seen_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("last_seen_at"), "created_at": row.get::<chrono::DateTime<chrono::Utc>, _>("created_at"), "purged_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("purged_at")}}),
    ))
}

async fn admin_delete_client(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "operator")?;
    require_csrf(&auth, &headers)?;
    if node_id == state.client_id {
        return Err(admin_error(
            StatusCode::CONFLICT,
            "E_CONFLICT",
            "cannot delete the configured Center client",
        ));
    }
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let updated = sqlx::query("UPDATE forward.principal SET enabled = false, purged_at = now(), purge_reason = 'admin_delete' WHERE entity_id = $1 AND role = 'client' AND purged_at IS NULL")
        .bind(&node_id).execute(storage.pool()).await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "client delete failed"))?;
    if updated.rows_affected() == 0 {
        return Err(admin_error(
            StatusCode::NOT_FOUND,
            "E_NOT_FOUND",
            "client not found",
        ));
    }
    let mut hub = state.hub.lock().await;
    hub.clients.remove(&node_id);
    let sessions = hub
        .session_entities
        .iter()
        .filter(|(_, entity)| *entity == &node_id)
        .map(|(session, _)| session.clone())
        .collect::<Vec<_>>();
    for session in sessions {
        hub.session_entities.remove(&session);
        hub.sessions.remove(&session);
    }
    drop(hub);
    write_audit(
        &storage,
        Some(&auth.user_id),
        "client_delete",
        "admin.client",
        &node_id,
        "succeeded",
    )
    .await;
    Ok(Json(json!({"node_id": node_id, "deleted": true})))
}

async fn admin_edge(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(path): Path<String>,
    Query(query): Query<AdminListQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "viewer")?;
    let Some(storage) = state.storage.as_ref() else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    match path.as_str() {
        "devices" => admin_devices(State(state), headers, Query(query)).await,
        "enroll-events" => {
            let rows = sqlx::query("SELECT event_id, enroll_id, device_id, result, event_type, created_at FROM forward.edge_enroll_event ORDER BY created_at DESC LIMIT 200")
                .fetch_all(storage.pool()).await.map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "edge event query failed"))?;
            Ok(Json(
                json!({"events": rows.into_iter().map(|row| json!({"event_id": row.get::<String, _>("event_id"), "enroll_id": row.get::<Option<String>, _>("enroll_id"), "device_id": row.get::<Option<String>, _>("device_id"), "result": row.get::<Option<String>, _>("result"), "event_type": row.get::<Option<String>, _>("event_type"), "created_at": row.get::<chrono::DateTime<chrono::Utc>, _>("created_at")})).collect::<Vec<_>>() }),
            ))
        }
        "enroll-tokens" => {
            let rows = sqlx::query("SELECT enroll_id, batch_label, enabled, max_uses, used_count, expires_at, created_at FROM forward.edge_enroll_token ORDER BY created_at DESC LIMIT 200")
                .fetch_all(storage.pool()).await.map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "enroll token query failed"))?;
            Ok(Json(
                json!({"tokens": rows.into_iter().map(|row| json!({"enroll_id": row.get::<String, _>("enroll_id"), "batch": row.get::<Option<String>, _>("batch_label"), "enabled": row.get::<bool, _>("enabled"), "max_uses": row.get::<Option<i32>, _>("max_uses"), "used_count": row.get::<i32, _>("used_count"), "expires_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("expires_at"), "created_at": row.get::<chrono::DateTime<chrono::Utc>, _>("created_at")})).collect::<Vec<_>>() }),
            ))
        }
        _ => Err(admin_error(
            StatusCode::NOT_FOUND,
            "E_NOT_FOUND",
            "edge admin path not found",
        )),
    }
}

async fn admin_edge_write(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(path): Path<String>,
    body: Option<Json<serde_json::Value>>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "admin")?;
    require_csrf(&auth, &headers)?;
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let path = path.trim_start_matches("devices/");
    if path == "purge" {
        let older_than_days = body
            .as_ref()
            .and_then(|body| body.0.get("older_than_days"))
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(90);
        let reason = body
            .as_ref()
            .and_then(|body| body.0.get("reason"))
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|reason| !reason.is_empty())
            .unwrap_or("")
            .to_owned();
        let dry_run = body
            .as_ref()
            .and_then(|body| body.0.get("dry_run"))
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(true);
        if older_than_days < 1 {
            return Err(admin_error(
                StatusCode::BAD_REQUEST,
                "E_INVALID_PARAMS",
                "older_than_days must be positive",
            ));
        }
        if reason.is_empty() {
            return Err(admin_error(
                StatusCode::BAD_REQUEST,
                "E_INVALID_PARAMS",
                "reason is required",
            ));
        }
        let states = parse_edge_purge_states(body.as_ref().and_then(|body| body.0.get("state")))?;
        let include_purged = states.iter().any(|state| state == "purged");
        let cursor_value = body.as_ref().and_then(|body| body.0.get("cursor"));
        let cursor_text = match cursor_value {
            None => None,
            Some(value) => Some(
                value
                    .as_str()
                    .ok_or_else(|| {
                        admin_error(
                            StatusCode::BAD_REQUEST,
                            "E_INVALID_PARAMS",
                            "cursor is invalid",
                        )
                    })?
                    .to_owned(),
            ),
        };
        let cursor = parse_cursor(cursor_text.as_deref())?;
        let limit = match body.as_ref().and_then(|body| body.0.get("limit")) {
            None => 50,
            Some(value) => value.as_i64().ok_or_else(|| {
                admin_error(
                    StatusCode::BAD_REQUEST,
                    "E_INVALID_PARAMS",
                    "limit is invalid",
                )
            })?,
        };
        let limit = list_limit(Some(limit))?;
        let state_expression = "CASE WHEN purged_at IS NOT NULL THEN 'purged' WHEN reenroll_required_at IS NOT NULL AND reenroll_required_at <= now() THEN 'reset_required' WHEN NOT enabled THEN 'disabled' ELSE 'active' END";
        let query_sql = format!(
            "SELECT entity_id, principal_id, created_at FROM forward.principal WHERE role = 'edge' AND ($1 OR purged_at IS NULL) AND ({state_expression}) = ANY(string_to_array($2, ',')) AND last_seen_at IS NOT NULL AND last_seen_at < now() - ($3 || ' days')::interval AND ($4::timestamptz IS NULL OR (created_at, principal_id) < ($4, $5)) ORDER BY created_at DESC, principal_id DESC LIMIT $6"
        );
        let rows = sqlx::query(&query_sql)
            .bind(include_purged)
            .bind(states.join(","))
            .bind(older_than_days.to_string())
            .bind(cursor.as_ref().map(|cursor| cursor.created_at))
            .bind(cursor.as_ref().map(|cursor| cursor.id.as_str()))
            .bind(limit + 1)
            .fetch_all(storage.pool())
            .await
            .map_err(|_| {
                admin_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "E_STORAGE",
                    "edge purge failed",
                )
            })?;
        let has_next = rows.len() > limit as usize;
        let page_rows = rows.into_iter().take(limit as usize).collect::<Vec<_>>();
        let devices = page_rows
            .iter()
            .map(|row| row.get::<String, _>("entity_id"))
            .collect::<Vec<_>>();
        let next_cursor = has_next.then(|| {
            page_rows.last().map(|row| {
                make_key_cursor(
                    "k",
                    &row.get::<chrono::DateTime<chrono::Utc>, _>("created_at"),
                    row.get::<String, _>("principal_id").as_str(),
                )
            })
        });
        if !dry_run {
            for device_id in &devices {
                sqlx::query("UPDATE forward.principal SET enabled = false, purged_at = now(), purge_reason = $1 WHERE entity_id = $2 AND role = 'edge'")
                    .bind(&reason).bind(device_id).execute(storage.pool()).await
                    .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "edge purge failed"))?;
            }
        }
        let request_id = headers
            .get("x-request-id")
            .and_then(|value| value.to_str().ok())
            .filter(|value| valid_request_id(value))
            .map(str::to_owned)
            .unwrap_or_else(generate_request_id);
        write_audit_detail(
            &storage,
            Some(&auth.user_id),
            "edge_purge",
            "admin.edge.device",
            "",
            "succeeded",
            &request_id,
            json!({"operation": "edge_purge", "target": "", "reason": reason, "candidate_count": devices.len(), "devices": devices.clone(), "state": states, "dry_run": dry_run, "request_id": request_id}),
        )
        .await;
        return Ok(Json(
            json!({"purged": devices.len(), "dry_run": dry_run, "devices": devices, "limit": limit, "next_cursor": next_cursor.flatten()}),
        ));
    }
    let Some((device_id, action)) = path.rsplit_once('/') else {
        return Err(admin_error(
            StatusCode::NOT_FOUND,
            "E_NOT_FOUND",
            "edge admin path not found",
        ));
    };
    if action != "reset" && action != "restore" {
        return Err(admin_error(
            StatusCode::NOT_FOUND,
            "E_NOT_FOUND",
            "edge admin path not found",
        ));
    }
    let reason = body
        .as_ref()
        .and_then(|body| body.0.get("reason"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|reason| !reason.is_empty())
        .map(str::to_owned);
    if action == "reset" && reason.is_none() {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "reason is required",
        ));
    }
    let sql = if action == "reset" {
        "UPDATE forward.principal SET enabled = false, reenroll_required_at = now() WHERE entity_id = $1 AND role = 'edge'"
    } else {
        "UPDATE forward.principal SET enabled = true, reenroll_required_at = NULL, purged_at = NULL WHERE entity_id = $1 AND role = 'edge'"
    };
    let updated = sqlx::query(sql)
        .bind(device_id)
        .execute(storage.pool())
        .await
        .map_err(|_| {
            admin_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "E_STORAGE",
                "edge state update failed",
            )
        })?;
    if updated.rows_affected() == 0 {
        return Err(admin_error(
            StatusCode::NOT_FOUND,
            "E_NOT_FOUND",
            "edge device not found",
        ));
    }
    let request_id = headers
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .filter(|value| valid_request_id(value))
        .map(str::to_owned)
        .unwrap_or_else(generate_request_id);
    write_audit_detail(
        &storage,
        Some(&auth.user_id),
        if action == "reset" {
            "edge_reset"
        } else {
            "edge_restore"
        },
        "admin.edge.device",
        device_id,
        "succeeded",
        &request_id,
        json!({"operation": if action == "reset" { "edge_reset" } else { "edge_restore" }, "target": device_id, "reason": reason.unwrap_or_else(|| "ok".to_owned()), "request_id": request_id}),
    )
    .await;
    Ok(Json(
        json!({"device_id": device_id, "action": action, "updated": true}),
    ))
}

async fn admin_create_enroll_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<CreateEnrollTokenRequest>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "admin")?;
    require_csrf(&auth, &headers)?;
    if request.batch.trim().is_empty()
        || !(1..=1_000_000).contains(&request.max_uses)
        || (request.expires_at.is_none() && !matches!(request.expires_days, None | Some(1..=3650)))
        || (request.expires_at.is_some() && request.expires_days.is_some())
    {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "invalid enrollment token parameters",
        ));
    }
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let enroll_id = uuid::Uuid::new_v4().to_string();
    let token = format!("edge_enroll-{}", uuid::Uuid::new_v4());
    let expires_at = request.expires_at.unwrap_or_else(|| {
        chrono::Utc::now() + chrono::Duration::days(request.expires_days.unwrap_or(365))
    });
    sqlx::query("INSERT INTO forward.edge_enroll_token (enroll_id, token_hash, batch_label, max_uses, expires_at) VALUES ($1, $2, $3, $4, $5)")
        .bind(&enroll_id).bind(hash_secret(&token)).bind(request.batch.trim()).bind(request.max_uses).bind(expires_at).execute(storage.pool()).await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "enrollment token creation failed"))?;
    write_audit(
        &storage,
        Some(&auth.user_id),
        "edge_enroll_token_create",
        "admin.edge.enroll_token",
        &enroll_id,
        "succeeded",
    )
    .await;
    Ok((
        StatusCode::CREATED,
        Json(
            json!({"enroll_id": enroll_id, "batch": request.batch.trim(), "token": token, "max_uses": request.max_uses, "expires_at": expires_at}),
        ),
    ))
}

async fn admin_edge_enroll_tokens(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<AdminListQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    admin_edge(
        State(state),
        headers,
        Path("enroll-tokens".to_owned()),
        Query(query),
    )
    .await
}

async fn admin_delete_enroll_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(enroll_id): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "admin")?;
    require_csrf(&auth, &headers)?;
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let result =
        sqlx::query("UPDATE forward.edge_enroll_token SET enabled = false WHERE enroll_id = $1")
            .bind(&enroll_id)
            .execute(storage.pool())
            .await
            .map_err(|_| {
                admin_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "E_STORAGE",
                    "enrollment token revoke failed",
                )
            })?;
    if result.rows_affected() == 0 {
        return Err(admin_error(
            StatusCode::NOT_FOUND,
            "E_NOT_FOUND",
            "enrollment token not found",
        ));
    }
    write_audit(
        &storage,
        Some(&auth.user_id),
        "edge_enroll_token_revoke",
        "admin.edge.enroll_token",
        &enroll_id,
        "succeeded",
    )
    .await;
    Ok(Json(json!({"enroll_id": enroll_id, "revoked": true})))
}

async fn admin_close_connection(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(conn_id): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "operator")?;
    require_csrf(&auth, &headers)?;
    let idempotency = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .map(|value| format!("connection-close:{}:{value}", auth.user_id));
    if let Some(key) = &idempotency
        && let Some(response) = state.idempotency.lock().await.get(key).cloned()
    {
        return Ok(Json(response));
    }
    let mut hub = state.hub.lock().await;
    let Some(connection) = hub.connections.remove(&conn_id) else {
        if let Some(key) = idempotency
            && let Some(response) = state.idempotency.lock().await.get(&key).cloned()
        {
            return Ok(Json(response));
        }
        drop(hub);
        if let Some(storage) = &state.storage {
            write_audit(
                storage,
                Some(&auth.user_id),
                "connection_close",
                "admin.connection",
                &conn_id,
                "rejected",
            )
            .await;
        }
        return Err(admin_error(
            StatusCode::NOT_FOUND,
            "E_NOT_FOUND",
            "connection not found",
        ));
    };
    if let Some(client) = hub.sessions.get(&connection.client_session_id) {
        let _ = client.send(Message::Text(
            json!({"type":"connection_closed","conn_id":conn_id,"reason":"admin_closed"})
                .to_string()
                .into(),
        ));
    }
    if let Some(edge) = hub.edges.get(&connection.edge_id) {
        let _ = edge.send(Message::Text(
            json!({"type":"connection_closed","conn_id":conn_id,"reason":"admin_closed"})
                .to_string()
                .into(),
        ));
    }
    drop(hub);
    if let Some(storage) = &state.storage {
        write_audit(
            storage,
            Some(&auth.user_id),
            "connection_close",
            "admin.connection",
            &conn_id,
            "succeeded",
        )
        .await;
    }
    let response = json!({"conn_id": conn_id, "closed": true});
    if let Some(key) = idempotency {
        state.idempotency.lock().await.insert(key, response.clone());
    }
    Ok(Json(response))
}

async fn admin_audit(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<AdminListQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    if auth.role != "admin" {
        write_audit(
            &storage,
            Some(&auth.user_id),
            "audit_query",
            "admin.audit",
            "",
            "forbidden",
        )
        .await;
        return Err(admin_error(
            StatusCode::FORBIDDEN,
            "E_AUTH_FORBIDDEN",
            "insufficient admin role",
        ));
    }
    let limit = list_limit(query.limit)?;
    let cursor = parse_cursor(query.cursor.as_deref())?;
    if query.action.as_deref().is_some_and(str::is_empty)
        || query.result.as_deref().is_some_and(str::is_empty)
    {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "audit filter cannot be empty",
        ));
    }
    if query
        .result
        .as_deref()
        .is_some_and(|result| !["ok", "error", "succeeded", "rejected"].contains(&result))
    {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "invalid audit result",
        ));
    }
    let total: i64 = sqlx::query_scalar("SELECT count(*) FROM admin.audit WHERE ($1::text IS NULL OR action = $1 OR ($1 = 'admin.login' AND action IN ('login_succeeded', 'login_failed')) OR ($1 = 'admin.task.cancel' AND action = 'task_cancel') OR ($1 = 'admin.connection.close' AND action = 'connection_close')) AND ($2::text IS NULL OR result = $2)")
        .bind(query.action.as_deref()).bind(query.result.as_deref()).fetch_one(storage.pool()).await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "audit count failed"))?;
    let rows = sqlx::query("SELECT audit_id, user_id, actor_type, actor_id, action, resource_type, resource_id, request_id, ip, result, error_code, detail_json, metadata, created_at FROM admin.audit WHERE ($1::text IS NULL OR action = $1 OR ($1 = 'admin.login' AND action IN ('login_succeeded', 'login_failed')) OR ($1 = 'admin.task.cancel' AND action = 'task_cancel') OR ($1 = 'admin.connection.close' AND action = 'connection_close')) AND ($2::text IS NULL OR result = $2) AND ($3::timestamptz IS NULL OR (created_at, audit_id) < ($3, $4)) ORDER BY created_at DESC, audit_id DESC LIMIT $5")
        .bind(query.action.as_deref()).bind(query.result.as_deref())
        .bind(cursor.as_ref().map(|cursor| cursor.created_at))
        .bind(cursor.as_ref().map(|cursor| cursor.id.as_str()))
        .bind(limit + 1).fetch_all(storage.pool()).await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "audit query failed"))?;
    let has_next = rows.len() as i64 > limit;
    let entries = rows.into_iter().take(limit as usize).map(|row| {
        let raw_action = row.get::<Option<String>, _>("action");
        let detail = redact_audit_value(row.get::<serde_json::Value, _>("detail_json"));
        let metadata = redact_audit_value(row.get::<serde_json::Value, _>("metadata"));
        let action = match raw_action.as_deref() {
            Some("login_succeeded") | Some("login_failed") => "admin.login",
            Some("task_cancel") => "admin.task.cancel",
            Some("connection_close") => "admin.connection.close",
            Some("token_create") => "admin.token.create",
            Some("token_revoke") => "admin.token.revoke",
            Some(value) => value,
            None => "",
        };
        json!({"audit_id": row.get::<String, _>("audit_id"), "user_id": row.get::<Option<String>, _>("user_id"), "actor_type": row.get::<Option<String>, _>("actor_type"), "actor_id": row.get::<Option<String>, _>("actor_id"), "action": action, "resource_type": row.get::<Option<String>, _>("resource_type"), "resource_id": row.get::<Option<String>, _>("resource_id"), "target": row.get::<Option<String>, _>("resource_id"), "request_id": row.get::<Option<String>, _>("request_id"), "source_ip": row.get::<Option<String>, _>("ip"), "result": row.get::<Option<String>, _>("result"), "error_code": row.get::<Option<String>, _>("error_code"), "reason": detail.get("reason").cloned().unwrap_or_else(|| json!(row.get::<Option<String>, _>("result"))), "detail": detail, "metadata": metadata, "created_at": row.get::<chrono::DateTime<chrono::Utc>, _>("created_at")})
    }).collect::<Vec<_>>();
    let next_cursor = has_next.then(|| {
        entries.last().and_then(|entry| {
            Some(make_cursor(
                &chrono::DateTime::parse_from_rfc3339(entry.get("created_at")?.as_str()?)
                    .ok()?
                    .with_timezone(&chrono::Utc),
                entry.get("audit_id")?.as_str()?,
            ))
        })
    });
    write_audit(
        &storage,
        Some(&auth.user_id),
        "audit_query",
        "admin.audit",
        "",
        "succeeded",
    )
    .await;
    Ok(Json(
        json!({"audits": entries, "total": total, "limit": limit, "next_cursor": next_cursor.flatten()}),
    ))
}

async fn admin_tokens(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "admin")?;
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let rows = sqlx::query("SELECT token_id, name, scopes, role, enabled, expires_at, last_used_at, created_at, revoked_at, token_prefix FROM admin.token ORDER BY created_at DESC").fetch_all(storage.pool()).await.map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "token query failed"))?;
    let tokens = rows.into_iter().map(|row| json!({"token_id": row.get::<String, _>("token_id"), "name": row.get::<String, _>("name"), "prefix": row.get::<String, _>("token_prefix"), "role": row.get::<String, _>("role"), "enabled": row.get::<bool, _>("enabled"), "expires_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("expires_at"), "last_used_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("last_used_at"), "created_at": row.get::<chrono::DateTime<chrono::Utc>, _>("created_at"), "revoked_at": row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("revoked_at")})).collect::<Vec<_>>();
    Ok(Json(json!({"tokens": tokens})))
}

async fn admin_create_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<CreateTokenRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "admin")?;
    require_csrf(&auth, &headers)?;
    let role = if request.role.is_empty() {
        "viewer"
    } else {
        request.role.as_str()
    };
    if !["viewer", "operator", "admin"].contains(&role) {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "invalid token role",
        ));
    }
    if request.name.trim().is_empty() {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "name is required",
        ));
    }
    if request.name.chars().count() > 128 {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "token name is too long",
        ));
    }
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let token = format!("cgl_{}", uuid::Uuid::new_v4());
    let token_id = uuid::Uuid::new_v4().to_string();
    let ttl_days = request.ttl_days.unwrap_or(90);
    if !(1..=3650).contains(&ttl_days) {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "ttl_days must be between 1 and 3650",
        ));
    }
    let expires_at = chrono::Utc::now() + chrono::Duration::days(ttl_days);
    let token_hash = hash_argon2(&token).map_err(|_| {
        admin_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "E_STORAGE",
            "token hashing failed",
        )
    })?;
    let token_prefix = &token[..8];
    sqlx::query("INSERT INTO admin.token (token_id, user_id, name, token_hash, scopes, role, expires_at) VALUES ($1, $2, $3, $4, $5, $6, $7)").bind(&token_id).bind(&auth.user_id).bind(&request.name).bind(hash_secret(&token)).bind(json!(request.scopes)).bind(role).bind(expires_at).execute(storage.pool()).await.map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "token creation failed"))?;
    sqlx::query("UPDATE admin.token SET token_hash = $1, token_prefix = $2 WHERE token_id = $3")
        .bind(token_hash)
        .bind(token_prefix)
        .bind(&token_id)
        .execute(storage.pool())
        .await
        .map_err(|_| {
            admin_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "E_STORAGE",
                "token metadata creation failed",
            )
        })?;
    write_audit(
        &storage,
        Some(&auth.user_id),
        "token_create",
        "admin.token",
        &token_id,
        "succeeded",
    )
    .await;
    Ok(Json(
        json!({"token_id": token_id, "token": token, "name": request.name, "role": role, "prefix": token_prefix, "created_at": chrono::Utc::now(), "expires_at": expires_at}),
    ))
}

async fn admin_revoke_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    axum::extract::Path(token_id): axum::extract::Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "admin")?;
    require_csrf(&auth, &headers)?;
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let mut tx = storage.pool().begin().await.map_err(|_| {
        admin_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "E_STORAGE",
            "token transaction failed",
        )
    })?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext('coglink.admin.token.revoke'))")
        .execute(&mut *tx)
        .await
        .map_err(|_| {
            admin_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "E_STORAGE",
                "token lock failed",
            )
        })?;
    let token_row =
        sqlx::query("SELECT role, enabled, revoked_at FROM admin.token WHERE token_id = $1")
            .bind(&token_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|_| {
                admin_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "E_STORAGE",
                    "token lookup failed",
                )
            })?;
    let Some(token_row) = token_row else {
        return Err(admin_error(
            StatusCode::NOT_FOUND,
            "E_NOT_FOUND",
            "token not found",
        ));
    };
    if token_row
        .get::<Option<chrono::DateTime<chrono::Utc>>, _>("revoked_at")
        .is_some()
        || !token_row.get::<bool, _>("enabled")
    {
        return Ok(Json(
            json!({"token_id": token_id, "revoked": true, "revoked_at": token_row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("revoked_at")}),
        ));
    }
    if token_row.get::<String, _>("role") == "admin" {
        let active_admins: i64 = sqlx::query_scalar("SELECT count(*) FROM admin.token WHERE role = 'admin' AND enabled = true AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at > now())").fetch_one(&mut *tx).await.map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "token count failed"))?;
        if active_admins <= 1 {
            return Err(admin_error(
                StatusCode::CONFLICT,
                "E_CONFLICT",
                "cannot revoke the last active admin token",
            ));
        }
    }
    let revoked_at = chrono::Utc::now();
    sqlx::query("UPDATE admin.token SET revoked_at = $1, enabled = false WHERE token_id = $2")
        .bind(revoked_at)
        .bind(&token_id)
        .execute(&mut *tx)
        .await
        .map_err(|_| {
            admin_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "E_STORAGE",
                "token revocation failed",
            )
        })?;
    tx.commit().await.map_err(|_| {
        admin_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "E_STORAGE",
            "token transaction commit failed",
        )
    })?;
    write_audit(
        &storage,
        Some(&auth.user_id),
        "token_revoke",
        "admin.token",
        &token_id,
        "succeeded",
    )
    .await;
    Ok(Json(
        json!({"token_id": token_id, "revoked": true, "revoked_at": revoked_at}),
    ))
}

async fn admin_unavailable(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let auth = admin_auth(&state, &headers).await?;
    require_role(&auth, "viewer")?;
    Err(admin_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "E_UNAVAILABLE",
        "this Center capability is unavailable",
    ))
}

async fn healthz() -> Json<serde_json::Value> {
    Json(json!({"status": "ok"}))
}

async fn readyz(State(state): State<AppState>) -> Result<Json<serde_json::Value>, StatusCode> {
    let Some(storage) = state.storage else {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    };
    match timeout(
        Duration::from_secs(1),
        sqlx::query("SELECT 1").execute(storage.pool()),
    )
    .await
    {
        Ok(Ok(_)) => Ok(Json(json!({"status": "ready"}))),
        _ => Err(StatusCode::SERVICE_UNAVAILABLE),
    }
}

async fn websocket(
    upgrade: WebSocketUpgrade,
    State(state): State<AppState>,
) -> impl axum::response::IntoResponse {
    upgrade.on_upgrade(move |socket| handle_websocket(socket, state, Some(WsRole::Client)))
}

async fn edge_websocket(
    upgrade: WebSocketUpgrade,
    State(state): State<AppState>,
) -> impl axum::response::IntoResponse {
    upgrade.on_upgrade(move |socket| handle_websocket(socket, state, Some(WsRole::Edge)))
}

async fn handle_websocket(socket: WebSocket, state: AppState, expected_role: Option<WsRole>) {
    let (mut sink, mut stream) = socket.split();
    let (outgoing, mut messages) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Some(message) = messages.recv().await {
            if sink.send(message).await.is_err() {
                break;
            }
        }
    });
    let mut role = None;
    let mut entity_id = String::new();
    let client_session_id = uuid::Uuid::new_v4().to_string();
    while let Some(Ok(message)) = stream.next().await {
        let Message::Text(text) = message else {
            match message {
                Message::Ping(payload) => {
                    let _ = outgoing.send(Message::Pong(payload));
                }
                Message::Close(_) => break,
                _ => {}
            }
            continue;
        };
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
                let protocol_ok = request.protocol == coglink_protocol::ws::PROTOCOL_VERSION;
                let authenticated = protocol_ok
                    && expected_role == Some(request.role)
                    && authenticate(&state, &request).await;
                let response = RegisteredMessage::new(
                    request.request_id,
                    authenticated,
                    coglink_protocol::ws::PROTOCOL_VERSION,
                    chrono::Utc::now().to_rfc3339(),
                    Some(30_000),
                    (!authenticated).then(|| {
                        coglink_protocol::ErrorObject::new(
                            if !protocol_ok {
                                coglink_protocol::ErrorCode::EProtocolVersion
                            } else {
                                coglink_protocol::ErrorCode::EEdgeToken
                            },
                            if !protocol_ok {
                                "unsupported websocket protocol version"
                            } else {
                                "registration credentials were rejected"
                            },
                            coglink_protocol::ErrorSource::Center,
                            "",
                        )
                    }),
                );
                let Ok(payload) = serde_json::to_string(&response) else {
                    break;
                };
                if outgoing.send(Message::Text(payload.into())).is_err() {
                    break;
                }
                if authenticated {
                    role = Some(request.role);
                    entity_id = request.entity_id;
                    let mut hub = state.hub.lock().await;
                    match request.role {
                        WsRole::Edge => {
                            hub.edges.insert(entity_id.clone(), outgoing.clone());
                        }
                        WsRole::Client => {
                            hub.clients.insert(entity_id.clone(), outgoing.clone());
                            hub.sessions
                                .insert(client_session_id.clone(), outgoing.clone());
                            hub.session_entities
                                .insert(client_session_id.clone(), entity_id.clone());
                        }
                    }
                    drop(hub);
                    broadcast_peers(&state).await;
                } else {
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
                if outgoing.send(Message::Text(payload.into())).is_err() {
                    break;
                }
            }
            _ => {
                if role.is_none() {
                    continue;
                }
                if kind == "connect_request" && role == Some(WsRole::Client) {
                    let Ok(request) = serde_json::from_value::<ConnectRequestMessage>(value) else {
                        continue;
                    };
                    let edge = state
                        .hub
                        .lock()
                        .await
                        .edges
                        .get(&request.device_id)
                        .cloned();
                    let valid = edge.is_some()
                        && valid_device(&state, &request.device_id, request.password.exposed())
                            .await;
                    let response = json!({"type":"connect_response","request_id":request.request_id,"conn_id":request.conn_id,"ok":valid,"error":(!valid).then(|| json!({"code":"E_DEVICE_NOT_FOUND","message":"device credentials rejected","retryable":false}))});
                    if outgoing
                        .send(Message::Text(response.to_string().into()))
                        .is_err()
                    {
                        break;
                    }
                    if valid {
                        state.hub.lock().await.connections.insert(
                            request.conn_id,
                            Connection {
                                edge_id: request.device_id,
                                client_session_id: client_session_id.clone(),
                                created_at: chrono::Utc::now(),
                            },
                        );
                    }
                } else if kind == "task" && role == Some(WsRole::Client) {
                    let Ok(task) = serde_json::from_value::<TaskMessage>(value.clone()) else {
                        let _ = outgoing.send(Message::Text(json!({"type":"error","request_id":value.get("request_id"),"error":{"code":"E_INVALID_PARAMS","message":"invalid task frame","retryable":false}}).to_string().into()));
                        continue;
                    };
                    let route = state
                        .hub
                        .lock()
                        .await
                        .connections
                        .get(&task.conn_id)
                        .cloned();
                    let Some(route) =
                        route.filter(|route| route.client_session_id == client_session_id)
                    else {
                        let _ = outgoing.send(Message::Text(json!({"type":"error","request_id":task.request_id,"error":{"code":"E_SESSION_PEER_GONE","message":"connection is not owned by this client session","retryable":false}}).to_string().into()));
                        continue;
                    };
                    let edge = state.hub.lock().await.edges.get(&route.edge_id).cloned();
                    if edge.is_some() {
                        if let Err(error) =
                            persist_task(&state, &task, &route.edge_id, &entity_id).await
                        {
                            let duplicate = error.to_string().contains("duplicate task_id");
                            let _ = outgoing.send(Message::Text(json!({"type":"error","request_id":task.request_id,"error":{"code":if duplicate { "E_INVALID_PARAMS" } else { "E_UNAVAILABLE" },"message":if duplicate { "duplicate task_id" } else { "task persistence failed" },"retryable":!duplicate}}).to_string().into()));
                            continue;
                        }
                        state.hub.lock().await.tasks.insert(
                            task.task_id.clone(),
                            TaskRoute {
                                edge_id: route.edge_id.clone(),
                                client_session_id: client_session_id.clone(),
                                client: outgoing.clone(),
                            },
                        );
                        schedule_timeout(&state, &task).await;
                    } else {
                        let _ = outgoing.send(Message::Text(json!({"type":"error","request_id":task.request_id,"error":{"code":"E_EDGE_OFFLINE","message":"edge is not connected","retryable":true}}).to_string().into()));
                    }
                } else if kind == "control" && role == Some(WsRole::Client) {
                    let Ok(control) = serde_json::from_value::<ControlMessage>(value) else {
                        continue;
                    };
                    let edge = {
                        let hub = state.hub.lock().await;
                        hub.tasks.get(&control.task_id).and_then(|route| {
                            (route.client_session_id == client_session_id)
                                .then(|| hub.edges.get(&route.edge_id).cloned())
                                .flatten()
                        })
                    };
                    if let Some(edge) = edge {
                        let _ = edge.send(Message::Text(
                            serde_json::to_string(&control).unwrap().into(),
                        ));
                    }
                } else if kind == "result" && role == Some(WsRole::Edge) {
                    let Ok(result) = serde_json::from_value::<ResultMessage>(value) else {
                        continue;
                    };
                    let route = state.hub.lock().await.tasks.get(&result.task_id).cloned();
                    if let Some(route) = route.filter(|route| route.edge_id == entity_id) {
                        match finish_task(&state, &result).await {
                            Ok(false) => {
                                state.hub.lock().await.tasks.remove(&result.task_id);
                            }
                            Ok(true) => {}
                            Err(_) => {
                                let _ = route.client.send(Message::Text(json!({"type":"error","request_id":result.request_id,"error":{"code":"E_UNAVAILABLE","message":"task result persistence failed","retryable":true}}).to_string().into()));
                            }
                        }
                    }
                }
            }
        }
    }
    let mut hub = state.hub.lock().await;
    match role {
        Some(WsRole::Edge) => {
            hub.edges.remove(&entity_id);
        }
        Some(WsRole::Client) => {
            hub.sessions.remove(&client_session_id);
            hub.session_entities.remove(&client_session_id);
            if !hub
                .session_entities
                .values()
                .any(|value| value == &entity_id)
            {
                hub.clients.remove(&entity_id);
            }
        }
        None => {}
    }
    drop(hub);
    if role == Some(WsRole::Edge) {
        broadcast_peers(&state).await;
    }
}

async fn authenticate(state: &AppState, request: &RegisterMessage) -> bool {
    match request.role {
        WsRole::Client => {
            let configured = !state.client_id.is_empty()
                && request.entity_id == state.client_id
                && request.secret.exposed() == state.client_secret;
            if configured {
                return true;
            }
            let Some(storage) = &state.storage else {
                return false;
            };
            sqlx::query_scalar::<_, bool>("SELECT enabled FROM forward.principal WHERE entity_id = $1 AND role = 'client' AND secret_hash = $2")
                .bind(&request.entity_id)
                .bind(hash_secret(request.secret.exposed()))
                .fetch_optional(storage.pool())
                .await
                .ok()
                .flatten()
                .unwrap_or(false)
        }
        WsRole::Edge => {
            valid_edge_secret(state, &request.entity_id, request.secret.exposed()).await
        }
    }
}

async fn valid_device(state: &AppState, device_id: &str, secret: &str) -> bool {
    let Some(storage) = &state.storage else {
        return false;
    };
    let hash = hash_secret(secret);
    sqlx::query_scalar::<_, bool>("SELECT enabled FROM forward.principal WHERE entity_id = $1 AND (secret_hash = $2 OR metadata->>'local_password_hash' = $2) AND role = 'edge'")
        .bind(device_id).bind(hash).fetch_optional(storage.pool()).await.ok().flatten().unwrap_or(false)
}

async fn valid_edge_secret(state: &AppState, device_id: &str, secret: &str) -> bool {
    let Some(storage) = &state.storage else {
        return false;
    };
    sqlx::query_scalar::<_, bool>("SELECT enabled FROM forward.principal WHERE entity_id = $1 AND secret_hash = $2 AND role = 'edge'")
        .bind(device_id).bind(hash_secret(secret)).fetch_optional(storage.pool()).await.ok().flatten().unwrap_or(false)
}

fn hash_secret(secret: &str) -> String {
    Sha256::digest(secret.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn hash_argon2(value: &str) -> Result<String, String> {
    use argon2::{
        Argon2, PasswordHasher,
        password_hash::{SaltString, rand_core::OsRng},
    };
    let salt = SaltString::generate(&mut OsRng);
    Argon2::default()
        .hash_password(value.as_bytes(), &salt)
        .map(|hash| hash.to_string())
        .map_err(|error| error.to_string())
}

fn verify_argon2_or_legacy(value: &str, stored: &str) -> bool {
    use argon2::{Argon2, PasswordHash, PasswordVerifier};
    PasswordHash::new(stored).ok().is_some_and(|hash| {
        Argon2::default()
            .verify_password(value.as_bytes(), &hash)
            .is_ok()
    }) || hash_secret(value) == stored
}

fn session_signature(secret: &str, session_id: &str) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(session_id.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

fn same_origin(host: &str, value: &str) -> bool {
    let Some(authority) = value
        .split_once("://")
        .map(|(_, rest)| rest.split('/').next().unwrap_or(rest))
    else {
        return false;
    };
    authority.eq_ignore_ascii_case(host)
}

fn verify_password(password: &str, stored: &str) -> bool {
    use argon2::{Argon2, PasswordHash, PasswordVerifier};
    if let Ok(hash) = PasswordHash::new(stored) {
        return Argon2::default()
            .verify_password(password.as_bytes(), &hash)
            .is_ok();
    }
    hash_secret(password) == stored
}

#[allow(clippy::too_many_arguments)]
async fn write_audit_detail(
    storage: &PgStorage,
    user_id: Option<&str>,
    operation: &str,
    resource: &str,
    resource_id: &str,
    result: &str,
    request_id: &str,
    detail: serde_json::Value,
) {
    let action = match operation {
        "login_succeeded" | "login_failed" => "admin.login",
        "logout" => "admin.logout",
        "task_cancel" => "admin.task.cancel",
        "connection_close" => "admin.connection.close",
        "token_create" => "admin.token.create",
        "token_revoke" => "admin.token.revoke",
        "client_create" => "admin.client.create",
        "audit_query" => "admin.audit.query",
        value => value,
    };
    let stored_result = match result {
        "succeeded" => "ok",
        "rejected" | "forbidden" => "error",
        value => value,
    };
    let detail = redact_audit_value(detail);
    let _ = sqlx::query("INSERT INTO admin.audit (audit_id, user_id, actor_type, actor_id, action, resource_type, resource_id, request_id, result, operation, resource, detail_json, metadata) VALUES ($1, $2, 'admin', $2, $3, $4, $5, $6, $7, $8, $4, $9, $9)")
        .bind(uuid::Uuid::new_v4().to_string())
        .bind(user_id)
        .bind(action)
        .bind(resource)
        .bind(resource_id)
        .bind(request_id)
        .bind(stored_result)
        .bind(operation)
        .bind(detail)
        .execute(storage.pool())
        .await;
}

async fn write_audit(
    storage: &PgStorage,
    user_id: Option<&str>,
    operation: &str,
    resource: &str,
    resource_id: &str,
    result: &str,
) {
    let request_id = uuid::Uuid::new_v4().to_string();
    let stored_result = match result {
        "succeeded" => "ok",
        "rejected" | "forbidden" => "error",
        value => value,
    };
    let detail = json!({"operation": operation, "target": resource_id, "reason": stored_result, "request_id": request_id});
    write_audit_detail(
        storage,
        user_id,
        operation,
        resource,
        resource_id,
        result,
        &request_id,
        detail,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn write_audit_context(
    storage: &PgStorage,
    user_id: Option<&str>,
    operation: &str,
    resource: &str,
    resource_id: &str,
    result: &str,
    request_id: &str,
    reason: &str,
    source_ip: Option<&str>,
) {
    let action = match operation {
        "task_cancel" => "admin.task.cancel",
        "connection_close" => "admin.connection.close",
        value => value,
    };
    let stored_result = match result {
        "succeeded" => "ok",
        "rejected" | "forbidden" => "error",
        value => value,
    };
    let resource_type = if resource == "forward.task" {
        "admin_task"
    } else {
        resource
    };
    let source_ip = source_ip.unwrap_or("127.0.0.1");
    let detail = json!({"operation": operation, "target": resource_id, "reason": reason, "source_ip": source_ip, "request_id": request_id});
    let _ = sqlx::query("INSERT INTO admin.audit (audit_id, user_id, actor_type, actor_id, action, resource_type, resource_id, request_id, ip, result, operation, resource, detail_json, metadata) VALUES ($1, $2, 'admin', $2, $3, $4, $5, $6, $7, $8, $9, $4, $10, $10)")
        .bind(uuid::Uuid::new_v4().to_string()).bind(user_id).bind(action).bind(resource_type).bind(resource_id).bind(request_id).bind(source_ip).bind(stored_result).bind(operation).bind(detail).execute(storage.pool()).await;
}

async fn broadcast_peers(state: &AppState) {
    let hub = state.hub.lock().await;
    let devices = hub
        .edges
        .keys()
        .map(|device_id| json!({"device_id": device_id, "state": "online"}))
        .collect::<Vec<_>>();
    let payload = json!({"type":"peers_update","request_id":"center","devices":devices});
    for client in hub.clients.values() {
        let _ = client.send(Message::Text(payload.to_string().into()));
    }
}

async fn persist_task(
    state: &AppState,
    task: &TaskMessage,
    edge_id: &str,
    client_id: &str,
) -> Result<(), sqlx::Error> {
    let Some(storage) = &state.storage else {
        return Err(sqlx::Error::PoolClosed);
    };
    let deadline = chrono::Utc::now() + chrono::Duration::milliseconds(task.deadline_ms as i64);
    let mut transaction = storage.pool().begin().await?;
    let task_insert = sqlx::query("INSERT INTO forward.task (task_id, principal_id, action, input, status, client_id, conn_id, deadline_at) VALUES ($1, $2, $3, $4, 'dispatched', $5, $6, $7) ON CONFLICT (task_id) DO NOTHING")
        .bind(&task.task_id).bind(edge_id).bind(&task.action).bind(&task.params).bind(client_id).bind(&task.conn_id).bind(deadline)
        .execute(&mut *transaction).await?;
    if task_insert.rows_affected() == 0 {
        return Err(sqlx::Error::Protocol("duplicate task_id".into()));
    }
    let payload =
        serde_json::to_value(task).map_err(|error| sqlx::Error::Protocol(error.to_string()))?;
    sqlx::query("INSERT INTO forward.task_event (event_id, task_id, event_type, phase, data_json, payload) VALUES ($1, $2, 'dispatched', 'queued', $3, $3)")
        .bind(uuid::Uuid::new_v4().to_string()).bind(&task.task_id).bind(&payload)
        .execute(&mut *transaction).await?;
    sqlx::query("INSERT INTO forward.websocket_outbox (event_type, entity_id, payload) VALUES ('task.dispatch', $1, $2)")
        .bind(&task.task_id).bind(&payload).execute(&mut *transaction).await?;
    transaction.commit().await
}

fn start_outbox_worker(state: AppState) {
    tokio::spawn(async move {
        let Some(storage) = state.storage.clone() else {
            return;
        };
        let mut interval = tokio::time::interval(Duration::from_millis(500));
        loop {
            interval.tick().await;
            let Ok(messages) = storage.outbox().pending(100).await else {
                continue;
            };
            for message in messages {
                let delivered = {
                    let mut inflight = state.outbox_inflight.lock().await;
                    *inflight.entry(message.outbox_id).or_insert(false)
                };
                if delivered {
                    if storage.outbox().mark_sent(message.outbox_id).await.ok() == Some(true) {
                        state
                            .outbox_inflight
                            .lock()
                            .await
                            .remove(&message.outbox_id);
                    } else {
                        let _ = storage
                            .outbox()
                            .record_failure(message.outbox_id, "outbox mark_sent failed")
                            .await;
                    }
                    continue;
                }
                let route = state
                    .hub
                    .lock()
                    .await
                    .tasks
                    .get(&message.entity_id)
                    .cloned();
                let sent = match message.event_type.as_str() {
                    "task.dispatch" => {
                        let task = serde_json::from_value::<TaskMessage>(message.payload.clone());
                        let edge_id = if let Some(route) = &route {
                            Some(route.edge_id.clone())
                        } else {
                            sqlx::query_scalar::<_, String>(
                                "SELECT principal_id FROM forward.task WHERE task_id = $1",
                            )
                            .bind(&message.entity_id)
                            .fetch_optional(storage.pool())
                            .await
                            .ok()
                            .flatten()
                        };
                        let edge = {
                            let hub = state.hub.lock().await;
                            edge_id.as_ref().and_then(|id| hub.edges.get(id).cloned())
                        };
                        match (edge, task) {
                            (Some(edge), Ok(task)) => edge
                                .send(Message::Text(serde_json::to_string(&task).unwrap().into()))
                                .is_ok(),
                            _ => false,
                        }
                    }
                    "task.result" => {
                        let client_id = sqlx::query_scalar::<_, String>(
                            "SELECT client_id FROM forward.task WHERE task_id = $1",
                        )
                        .bind(&message.entity_id)
                        .fetch_optional(storage.pool())
                        .await
                        .ok()
                        .flatten();
                        let client = {
                            let hub = state.hub.lock().await;
                            route
                                .as_ref()
                                .and_then(|route| {
                                    hub.sessions.get(&route.client_session_id).cloned()
                                })
                                .or_else(|| {
                                    client_id
                                        .as_ref()
                                        .and_then(|id| hub.clients.get(id).cloned())
                                })
                        };
                        match (
                            client,
                            serde_json::from_value::<ResultMessage>(message.payload.clone()),
                        ) {
                            (Some(client), Ok(result)) => client
                                .send(Message::Text(
                                    serde_json::to_string(&result).unwrap().into(),
                                ))
                                .is_ok(),
                            _ => false,
                        }
                    }
                    _ => false,
                };
                if sent {
                    if storage.outbox().mark_sent(message.outbox_id).await.ok() == Some(true) {
                        state
                            .outbox_inflight
                            .lock()
                            .await
                            .remove(&message.outbox_id);
                        if message.event_type == "task.result" {
                            state.hub.lock().await.tasks.remove(&message.entity_id);
                        }
                    } else {
                        state
                            .outbox_inflight
                            .lock()
                            .await
                            .insert(message.outbox_id, true);
                        let _ = storage
                            .outbox()
                            .record_failure(message.outbox_id, "outbox mark_sent failed")
                            .await;
                    }
                } else {
                    let _ = storage
                        .outbox()
                        .record_failure(message.outbox_id, "outbox route unavailable")
                        .await;
                }
                if !sent {
                    state
                        .outbox_inflight
                        .lock()
                        .await
                        .remove(&message.outbox_id);
                }
            }
        }
    });
}

async fn finish_task(state: &AppState, result: &ResultMessage) -> Result<bool, sqlx::Error> {
    let Some(storage) = &state.storage else {
        return Err(sqlx::Error::PoolClosed);
    };
    let status = match result.outcome {
        coglink_protocol::TaskOutcome::Succeeded => "succeeded",
        coglink_protocol::TaskOutcome::Cancelled => "cancelled",
        _ => "failed",
    };
    let payload =
        serde_json::to_value(result).unwrap_or_else(|_| json!({"task_id": result.task_id}));
    storage
        .tasks()
        .finish(
            &result.task_id,
            status,
            result.data.as_ref(),
            None,
            &payload,
        )
        .await
}

async fn schedule_timeout(state: &AppState, task: &TaskMessage) {
    let state = state.clone();
    let task_id = task.task_id.clone();
    let request_id = task.request_id.clone();
    let deadline = task.deadline_ms.max(1);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(deadline)).await;
        let route = state.hub.lock().await.tasks.get(&task_id).cloned();
        if let Some(route) = route {
            let result = ResultMessage::new(
                request_id,
                task_id.clone(),
                coglink_protocol::TaskOutcome::Failed,
                None,
                Some(coglink_protocol::ErrorObject::new(
                    coglink_protocol::ErrorCode::ETaskUnknown,
                    "task deadline exceeded",
                    coglink_protocol::ErrorSource::Center,
                    "",
                )),
            );
            let mut persisted = false;
            for _ in 0..10 {
                if finish_task(&state, &result).await.is_ok() {
                    persisted = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            if persisted {
                let _ = route;
            } else {
                let _ = route.client.send(Message::Text(json!({"type":"error","request_id":result.request_id,"error":{"code":"E_UNAVAILABLE","message":"task timeout persistence failed","retryable":true}}).to_string().into()));
                let retry_state = state.clone();
                let retry_result = result.clone();
                let retry_task_id = task_id.clone();
                tokio::spawn(async move {
                    loop {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        if let Ok(applied) = finish_task(&retry_state, &retry_result).await {
                            if !applied {
                                retry_state.hub.lock().await.tasks.remove(&retry_task_id);
                            }
                            break;
                        }
                    }
                });
            }
        }
    });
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

async fn submit_kb_submission(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<serde_json::Value>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)> {
    let token = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| {
            let (scheme, token) = value.split_once(' ')?;
            scheme.eq_ignore_ascii_case("bearer").then_some(token)
        })
        .filter(|token| !token.is_empty())
        .ok_or_else(|| {
            admin_error(
                StatusCode::UNAUTHORIZED,
                "E_AUTH_UNAUTHORIZED",
                "client token is required",
            )
        })?;
    let node_id = payload
        .get("node_id")
        .or_else(|| payload.get("document_id"))
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| {
            admin_error(
                StatusCode::BAD_REQUEST,
                "E_INVALID_PARAMS",
                "node_id is required",
            )
        })?;
    let Some(storage) = state.storage else {
        return Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "E_UNAVAILABLE",
            "storage is unavailable",
        ));
    };
    let valid = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM knowledge.node WHERE node_id = $1 AND enabled = true AND metadata->>'client_token_hash' = $2)",
    )
    .bind(node_id)
    .bind(hash_secret(token))
    .fetch_one(storage.pool())
    .await
    .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge node lookup failed"))?;
    if !valid {
        return Err(admin_error(
            StatusCode::UNAUTHORIZED,
            "E_AUTH_UNAUTHORIZED",
            "client token rejected",
        ));
    }
    let submission_id = uuid::Uuid::new_v4().to_string();
    sqlx::query("INSERT INTO knowledge.submission (submission_id, node_id, summary, payload, status) VALUES ($1, $2, $3, $4, 'pending')")
        .bind(&submission_id)
        .bind(node_id)
        .bind(payload.get("summary").and_then(serde_json::Value::as_str))
        .bind(&payload)
        .execute(storage.pool())
        .await
        .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "knowledge submission write failed"))?;
    Ok((
        StatusCode::CREATED,
        Json(json!({"submission_id": submission_id, "node_id": node_id, "status": "pending"})),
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
    State(state): State<AppState>,
    Json(request): Json<EnrollmentRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    if request.token.trim().is_empty() || request.device_name.trim().is_empty() {
        return Err(admin_error(
            StatusCode::BAD_REQUEST,
            "E_INVALID_PARAMS",
            "token and device_name are required",
        ));
    }
    let Some(storage) = state.storage.clone() else {
        return Err(service_unavailable("storage is unavailable"));
    };
    let mut enroll_id = uuid::Uuid::new_v4().to_string();
    if state.enrollment_token.as_deref() != Some(request.token.as_str()) {
        let row = sqlx::query("UPDATE forward.edge_enroll_token SET used_count = used_count + 1 WHERE token_hash = $1 AND enabled = true AND (expires_at IS NULL OR expires_at > now()) AND (max_uses IS NULL OR used_count < max_uses) RETURNING enroll_id")
            .bind(hash_secret(request.token.trim())).fetch_optional(storage.pool()).await
            .map_err(|_| admin_error(StatusCode::INTERNAL_SERVER_ERROR, "E_STORAGE", "enrollment token lookup failed"))?;
        let Some(row) = row else {
            return Err(admin_error(
                StatusCode::UNAUTHORIZED,
                "E_AUTH_UNAUTHORIZED",
                "enrollment token rejected",
            ));
        };
        enroll_id = row.get("enroll_id");
    }
    let device_secret = uuid::Uuid::new_v4().to_string();
    let local_password = format!("{:06}", uuid::Uuid::new_v4().as_u128() % 1_000_000);
    let device_id = uuid::Uuid::new_v4().to_string();
    let insert = sqlx::query("INSERT INTO forward.principal (principal_id, role, entity_id, device_code, name, secret_hash, metadata) VALUES ($1, 'edge', $2, $3, $3, $4, $5)")
        .bind(&device_id)
        .bind(&device_id)
        .bind(&request.device_name)
        .bind(hash_secret(&device_secret))
        .bind(json!({"local_password_hash": hash_secret(&local_password)}))
        .execute(storage.pool())
        .await;
    if let Err(error) = insert {
        return Err(storage_error(error));
    }
    let _ = sqlx::query("INSERT INTO forward.edge_enroll_event (event_id, device_id, result, event_type, payload) VALUES ($1, $2, 'succeeded', 'enroll', $3)")
        .bind(enroll_id)
        .bind(&device_id)
        .bind(json!({"device_name": request.device_name}))
        .execute(storage.pool())
        .await;
    Ok(Json(json!({
        "device_id": device_id,
        "device_code": request.device_name,
        "device_secret": device_secret,
        "local_password": local_password,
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
        .route("/admin", get(admin_root))
        .route("/admin/login", get(admin_login_page).post(admin_login_form))
        .route("/admin/{*path}", get(admin_page).post(admin_page_post))
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/ws/v1/client", get(websocket))
        .route("/ws/v1/edge", get(edge_websocket))
        .route("/api/v1/kb/query-embedding", post(query_embedding))
        .route("/api/v1/kb/submissions", post(submit_kb_submission))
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
        .route(
            "/api/v1/admin/session",
            get(admin_session).post(admin_login).delete(admin_logout),
        )
        .route("/api/v1/admin/me", get(admin_me))
        .route("/api/v1/admin/overview", get(admin_overview))
        .route("/api/v1/admin/tasks", get(admin_tasks))
        .route("/api/v1/admin/devices", get(admin_devices))
        .route("/api/v1/admin/connections", get(admin_connections))
        .route("/api/v1/admin/audit", get(admin_audit))
        .route(
            "/api/v1/admin/tokens",
            get(admin_tokens).post(admin_create_token),
        )
        .route(
            "/api/v1/admin/tokens/{token_id}",
            delete(admin_revoke_token),
        )
        .route("/api/v1/admin/tasks/{task_id}", get(admin_task_detail))
        .route(
            "/api/v1/admin/tasks/{task_id}/cancel",
            post(admin_cancel_task),
        )
        .route(
            "/api/v1/admin/connections/{conn_id}/close",
            post(admin_close_connection),
        )
        .route(
            "/api/v1/admin/kb/{*path}",
            get(admin_kb)
                .post(admin_kb_write)
                .put(admin_kb_write)
                .delete(admin_kb_delete),
        )
        .route(
            "/api/v1/admin/clients",
            get(admin_clients).post(admin_create_client),
        )
        .route(
            "/api/v1/admin/clients/{node_id}",
            get(admin_client_detail)
                .put(admin_update_client)
                .delete(admin_delete_client),
        )
        .route(
            "/api/v1/admin/edge/{*path}",
            get(admin_edge)
                .post(admin_edge_write)
                .put(admin_unavailable)
                .delete(admin_unavailable),
        )
        .route(
            "/api/v1/admin/edge/enroll-tokens",
            get(admin_edge_enroll_tokens).post(admin_create_enroll_token),
        )
        .route(
            "/api/v1/admin/edge/enroll-tokens/{enroll_id}",
            delete(admin_delete_enroll_token),
        )
        .route("/api/v1/client/enroll", post(client_enroll))
        .route("/api/v1/kb/snapshot", get(snapshot).post(snapshot))
        .route("/api/v1/kb/delta", get(delta).post(delta))
        .layer(middleware::from_fn(request_id))
        .with_state(state)
}

#[tokio::main]
async fn main() {
    let arguments = std::env::args().collect::<Vec<_>>();
    if arguments.get(1).map(String::as_str) == Some("db")
        && arguments.get(2).map(String::as_str) == Some("upgrade")
    {
        let Some(config_path) = arguments
            .windows(2)
            .find(|pair| pair[0] == "--config")
            .map(|pair| pair[1].clone())
        else {
            eprintln!("db upgrade requires --config <path>");
            std::process::exit(2);
        };
        let database_url = match database_url_from_file(&config_path) {
            Ok(url) => url,
            Err(error) => {
                eprintln!("db upgrade configuration error: {error}");
                std::process::exit(2);
            }
        };
        match PgStorage::connect(&database_url, 5).await {
            Ok(storage) => match storage.migrate().await {
                Ok(()) => {
                    println!("database migration complete");
                    return;
                }
                Err(error) => {
                    eprintln!("database migration failed: {error}");
                    std::process::exit(1);
                }
            },
            Err(error) => {
                eprintln!("database connection failed: {error}");
                std::process::exit(1);
            }
        }
    }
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
    let state = AppState {
        embedding: settings,
        knowledge,
        storage,
        hub: Arc::new(Mutex::new(Hub::default())),
        enrollment_token: center.edge_enroll_token,
        client_id: center.security.client_id,
        client_secret: center.security.client_secret,
        outbox_inflight: Arc::new(Mutex::new(HashMap::new())),
        idempotency: Arc::new(Mutex::new(HashMap::new())),
        kb_write_lock: Arc::new(Mutex::new(())),
        session_secret: center.security.session_secret,
    };
    start_outbox_worker(state.clone());
    axum::serve(listener, router(state))
        .await
        .expect("serve Center HTTP routes");
}

fn database_url_from_file(path: &str) -> Result<String, String> {
    let yaml = std::fs::read_to_string(path).map_err(|error| error.to_string())?;
    let value: serde_yaml::Value =
        serde_yaml::from_str(&yaml).map_err(|error| error.to_string())?;
    value
        .get("database")
        .and_then(|database| database.get("url"))
        .and_then(serde_yaml::Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| "database.url is required".into())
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn password_verification_accepts_argon2_and_legacy_records() {
        use argon2::{
            Argon2, PasswordHasher,
            password_hash::{SaltString, rand_core::OsRng},
        };
        let salt = SaltString::generate(&mut OsRng);
        let hash = Argon2::default()
            .hash_password(b"secret", &salt)
            .unwrap()
            .to_string();
        assert!(verify_password("secret", &hash));
        assert!(!verify_password("wrong", &hash));
        assert!(verify_password("secret", &hash_secret("secret")));
    }

    #[test]
    fn cookie_parser_handles_multiple_cookie_values() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "cookie",
            HeaderValue::from_static("a=1; coglink_session=session-id; b=2"),
        );
        assert_eq!(
            cookie_value(&headers, "coglink_session").as_deref(),
            Some("session-id")
        );
    }

    #[test]
    fn role_inheritance_is_default_deny() {
        let viewer = AdminAuth {
            session_id: None,
            user_id: "u".into(),
            role: "viewer".into(),
            csrf: String::new(),
            actor_type: "user",
            username: "u@example.test".into(),
        };
        assert!(require_role(&viewer, "viewer").is_ok());
        assert!(require_role(&viewer, "operator").is_err());
        assert!(require_role(&viewer, "admin").is_err());
    }

    #[test]
    fn admin_list_validation_rejects_out_of_range_limits_and_invalid_cursors() {
        assert!(list_limit(Some(0)).is_err());
        assert!(list_limit(Some(201)).is_err());
        assert!(list_limit(Some(50)).is_ok());
        assert!(parse_cursor(Some("bad-cursor")).is_err());
        assert!(parse_cursor(Some("2027-01-02T00:00:00Z|task-1")).is_ok());
    }

    #[test]
    fn edge_purge_states_default_to_active_and_reject_unknown_values() {
        assert_eq!(
            parse_edge_purge_states(None).unwrap(),
            vec!["active".to_owned()]
        );
        assert_eq!(
            parse_edge_purge_states(Some(&json!(["reset_required", "disabled"]))).unwrap(),
            vec!["reset_required".to_owned(), "disabled".to_owned()]
        );
        assert_eq!(
            parse_edge_purge_states(Some(&json!("active,disabled,active"))).unwrap(),
            vec!["active".to_owned(), "disabled".to_owned()]
        );
        assert!(parse_edge_purge_states(Some(&json!(["bogus"]))).is_err());
        assert!(parse_edge_purge_states(Some(&json!([]))).is_err());
    }

    #[test]
    fn kb_node_detail_page_renders_escaped_node_content() {
        let html = render_kb_node_detail_page(&json!({
            "node_id": "node-1",
            "kind": "document",
            "name": "guide.md",
            "title": "Guide",
            "content": "<script>alert(1)</script>",
            "metadata": {"revision": 2},
            "enabled": true,
        }));
        assert!(html.contains("知识库节点详情"));
        assert!(html.contains("guide.md"));
        assert!(html.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
        assert!(!html.contains("<script>alert(1)</script>"));
    }

    #[test]
    fn kb_node_detail_page_preserves_not_found_status() {
        let response = render_kb_node_page_response(Err(admin_error(
            StatusCode::NOT_FOUND,
            "E_NOT_FOUND",
            "knowledge node not found",
        )));
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[test]
    fn admin_page_rendering_respects_kb_role_and_form_contracts() {
        let query = HashMap::new();
        let admin = render_admin_page(
            "kb/draft",
            json!({"revision": 2, "files": []}),
            "admin",
            &query,
        );
        assert!(admin.contains("保存文件"));
        assert!(admin.contains("删除文件"));
        assert!(admin.contains("新建文件"));
        assert!(admin.contains("name=\"csrf_token\""));

        let operator = render_admin_page(
            "kb/draft",
            json!({"revision": 2, "files": []}),
            "operator",
            &query,
        );
        assert!(operator.contains("revision=2"));
        assert!(!operator.contains("保存文件"));
        assert!(!operator.contains("删除文件"));
    }

    #[test]
    fn revision_conflict_exposes_expected_and_actual_revisions() {
        let (_, Json(value)) = kb_revision_conflict(1, 2);
        assert_eq!(value["error"]["expected_revision"], 1);
        assert_eq!(value["error"]["actual_revision"], 2);
        assert!(
            value["error"]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("keep me")
        );
    }

    #[test]
    fn audit_redaction_removes_sensitive_nested_fields() {
        let value = redact_audit_value(json!({
            "safe": "kept",
            "api_token": "hidden",
            "nested": {"password": "hidden", "reason": "kept"},
        }));
        assert_eq!(value["safe"], "kept");
        assert_eq!(value["api_token"], "******");
        assert_eq!(value["nested"]["reason"], "kept");
        assert_eq!(value["nested"]["password"], "******");
    }
}
