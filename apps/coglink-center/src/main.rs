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
use coglink_protocol::ws::{
    ConnectRequestMessage, ControlMessage, PingMessage, PongMessage, RegisterMessage,
    RegisteredMessage, ResultMessage, TaskMessage, WsRole,
};
use coglink_protocol::{QueryEmbeddingRequest, QueryEmbeddingResponse, ServiceIdentity};
use coglink_storage_pg::PgStorage;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::Row;
use std::{collections::HashMap, sync::Arc};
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
                let authenticated =
                    expected_role == Some(request.role) && authenticate(&state, &request).await;
                let response = RegisteredMessage::new(
                    request.request_id,
                    authenticated,
                    coglink_protocol::ws::PROTOCOL_VERSION,
                    chrono::Utc::now().to_rfc3339(),
                    Some(30_000),
                    (!authenticated).then(|| {
                        coglink_protocol::ErrorObject::new(
                            coglink_protocol::ErrorCode::EEdgeToken,
                            "registration credentials were rejected",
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
            !state.client_id.is_empty()
                && request.entity_id == state.client_id
                && request.secret.exposed() == state.client_secret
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
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "token and device_name are required"})),
        ));
    }
    if state.enrollment_token.as_deref() != Some(request.token.as_str()) {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "enrollment token rejected"})),
        ));
    }
    let device_secret = uuid::Uuid::new_v4().to_string();
    let local_password = format!("{:06}", uuid::Uuid::new_v4().as_u128() % 1_000_000);
    let device_id = uuid::Uuid::new_v4().to_string();
    let Some(storage) = state.storage else {
        return Err(service_unavailable("storage is unavailable"));
    };
    let enroll_id = uuid::Uuid::new_v4().to_string();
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
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/ws/v1/client", get(websocket))
        .route("/ws/v1/edge", get(edge_websocket))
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
