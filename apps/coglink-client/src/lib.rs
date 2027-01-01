//! MCP stdio server and client-side session runtime.

use coglink_config::{CenterConfig, ClientConfig, ConfigDocument};
use coglink_kb_local::{KnowledgeSyncClient, LocalKnowledgeIndex, SearchFilter};
use coglink_kb_tokenizer::tokenize;
use coglink_protocol::ToolName;
use coglink_protocol::errors::{ErrorCode, ErrorObject, ErrorSource};
use coglink_protocol::ws::{ConnectRequestMessage, RegisterMessage, WsRole};
use coglink_storage_sqlite::StoredDocument;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, Write};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

pub const MCP_PROTOCOL_VERSION: &str = "2024-11-05";

#[derive(Debug, Clone)]
pub struct ClientRuntimeConfig {
    pub client: ClientConfig,
    pub center: CenterConfig,
    pub client_id: String,
    pub client_secret: String,
}

impl ClientRuntimeConfig {
    pub fn from_environment() -> Result<Self, String> {
        Self::from_path_or_environment(std::env::var("COGLINK_CONFIG").ok())
    }

    pub fn from_path_or_environment(path: Option<String>) -> Result<Self, String> {
        let environment = std::env::var("COGLINK_ENV").unwrap_or_else(|_| "site".into());
        let document = match path {
            Some(path) => ConfigDocument::from_yaml(
                &std::fs::read_to_string(path).map_err(|error| error.to_string())?,
            )
            .map_err(|error| error.to_string())?,
            None => ConfigDocument::default_for(&environment),
        };
        Ok(Self {
            client: document.client,
            center: document.center,
            client_id: std::env::var("COGLINK_CLIENT_ID").unwrap_or_default(),
            client_secret: std::env::var("COGLINK_CLIENT_SECRET").unwrap_or_default(),
        })
    }
}

pub struct ClientRuntime {
    pub config: ClientRuntimeConfig,
    pub index: LocalKnowledgeIndex,
    sessions: BTreeMap<String, Session>,
    embedding: coglink_kb_local::RemoteQueryEmbeddingClient,
}

struct Session {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
    conn_id: String,
    device_id: String,
    purpose: String,
    state: String,
    devices: Vec<Value>,
}

impl ClientRuntime {
    pub async fn new(config: ClientRuntimeConfig) -> Result<Self, String> {
        let path = expand_user_path(&config.client.knowledge.database_path);
        if let Some(parent) = std::path::Path::new(&path).parent() {
            std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        }
        let index = LocalKnowledgeIndex::open(
            path,
            config.client.knowledge.keyword_weight,
            config.client.knowledge.vector_weight,
        )
        .map_err(|error| error.to_string())?;
        let embedding = coglink_kb_local::RemoteQueryEmbeddingClient::new(
            format!(
                "{}/api/v1/kb/query-embedding",
                config.client.center.api_url.trim_end_matches('/')
            ),
            config.client.knowledge.embedding_model.clone(),
            config.client.knowledge.embedding_dim as usize,
            Duration::from_secs(30),
            Duration::from_millis(config.client.knowledge.query_embedding_timeout_ms),
        )
        .with_model_revision(config.client.knowledge.embedding_model_revision.clone());
        Ok(Self {
            config,
            index,
            sessions: BTreeMap::new(),
            embedding,
        })
    }

    pub async fn synchronize(&mut self) -> Result<(), String> {
        let endpoint = format!(
            "{}/api/v1/kb",
            self.config.client.center.api_url.trim_end_matches('/')
        );
        KnowledgeSyncClient::new(
            endpoint,
            Duration::from_millis(self.config.client.knowledge.query_embedding_timeout_ms),
        )
        .synchronize(&mut self.index)
        .await
        .map_err(|error| error.to_string())
    }

    pub async fn call_tool(&mut self, name: &str, arguments: Value) -> Value {
        match name {
            "kb_search" => self.kb_search(arguments).await,
            "kb_outline" => self.kb_outline(arguments),
            "kb_status" => self.kb_status(),
            "kb_read" => self.kb_read(arguments),
            "kb_backlinks" => self.kb_backlinks(arguments),
            "kb_extract" => self.kb_extract(arguments),
            "kb_reindex" => self.kb_reindex(),
            "sync_status" => self.sync_status().await,
            "sync_download" => self.sync_download(arguments).await,
            "sync_submit" => self.sync_submit(arguments).await,
            "sync_list_submissions" => self.sync_list_submissions(arguments).await,
            "sync_get_submission" => self.sync_get_submission(arguments).await,
            "ljb_session" => self.session_status(arguments),
            "ljb_connect" => self.connect(arguments).await,
            "ljb_disconnect" => self.disconnect(arguments).await,
            "ljb_devices" => self.devices(arguments),
            "ljb_call" => self.remote_call(arguments).await,
            _ => unavailable("unknown tool"),
        }
    }

    async fn kb_search(&mut self, arguments: Value) -> Value {
        let Some(query) = required_string(&arguments, "query") else {
            return invalid_params("query is required");
        };
        if query.trim().is_empty() {
            return invalid_params("query must not be empty");
        }
        let limit = match optional_u64(&arguments, "limit", 10) {
            Ok(value) => value,
            Err(message) => return invalid_params(message),
        };
        if !(1..=50).contains(&limit) {
            return invalid_params("limit must be between 1 and 50");
        }
        let filter = SearchFilter {
            service: arguments
                .get("service")
                .and_then(Value::as_str)
                .map(str::to_owned),
            version: arguments
                .get("version")
                .and_then(Value::as_str)
                .map(str::to_owned),
            error_code: arguments
                .get("error_code")
                .and_then(Value::as_str)
                .map(str::to_owned),
        };
        match self
            .index
            .search_remote(&mut self.embedding, query, limit as usize, &filter)
            .await
        {
            Ok(results) => {
                let scores = results.iter().map(|row| json!({"path": row.center_id, "keyword_score": row.keyword_score, "vector_score": row.vector_score, "vector_distance": row.vector_distance, "final_score": row.final_score})).collect::<Vec<_>>();
                let rows = results
                    .into_iter()
                    .map(|row| {
                        json!([
                            row.center_id,
                            row.title.unwrap_or_default(),
                            row.metadata
                                .get("tags")
                                .map(display_tags)
                                .unwrap_or_default(),
                            row.final_score,
                            row.origin
                        ])
                    })
                    .collect::<Vec<_>>();
                let total = rows.len();
                let mut result = json!({"keys": ["path", "title", "tags", "score", "origin"], "rows": rows, "total": total, "truncated": false, "scores": scores});
                if total == 0 {
                    result["miss"] = json!({"scope": "local", "reason": "no_local_match"});
                }
                result
            }
            Err(error) => unavailable(error.to_string()),
        }
    }

    fn kb_status(&self) -> Value {
        let revision = self.index.store().revision().unwrap_or(0);
        let version = self.index.store().version().unwrap_or_default();
        let documents = self.index.store().document_count().unwrap_or(0);
        json!({"index": {"ready": true, "documents": documents}, "mirror": {"version": if version.is_empty() { Value::Null } else { json!(version) }, "revision": revision}, "uncommitted": {"count": 0}, "images": {"broken": 0}, "warnings": []})
    }

    fn kb_read(&self, arguments: Value) -> Value {
        let Some(path) = arguments.get("path").and_then(Value::as_str) else {
            return invalid_params("path is required");
        };
        let offset = match optional_u64(&arguments, "offset", 0) {
            Ok(value) => value as usize,
            Err(message) => return invalid_params(message),
        };
        let max_lines = match optional_u64(&arguments, "max_lines", 200) {
            Ok(value) => value as usize,
            Err(message) => return invalid_params(message),
        };
        if max_lines > 10_000 {
            return invalid_params("max_lines must be between 0 and 10000");
        }
        match self.index.store().get(path) {
            Ok(Some(document)) => {
                let lines = document.content.lines().collect::<Vec<_>>();
                let end = if max_lines == 0 {
                    lines.len()
                } else {
                    (offset + max_lines).min(lines.len())
                };
                json!({"path": path, "content": lines.get(offset..end).unwrap_or_default().join("\n"), "returned_lines": end.saturating_sub(offset), "total_lines": lines.len(), "truncated": end < lines.len()})
            }
            Ok(None) => error_result(ErrorCode::ENotFound, "knowledge document not found"),
            Err(error) => unavailable(error.to_string()),
        }
    }

    fn kb_reindex(&mut self) -> Value {
        let root = knowledge_root(&self.config);
        let mut indexed = 0;
        for path in markdown_files(&root) {
            if let Ok(content) = std::fs::read_to_string(&path) {
                let relative = path
                    .strip_prefix(&root)
                    .unwrap_or(&path)
                    .to_string_lossy()
                    .replace('\\', "/");
                let document = StoredDocument {
                    center_id: relative.clone(),
                    title: content
                        .lines()
                        .find_map(|line| line.strip_prefix("# ").map(str::to_owned)),
                    content: content.clone(),
                    service: None,
                    error_code: None,
                    version: None,
                    metadata: json!({"tags": []}),
                    title_tokens: tokenize(
                        content
                            .lines()
                            .find_map(|line| line.strip_prefix("# "))
                            .unwrap_or(""),
                    ),
                    content_tokens: tokenize(&content),
                    service_tokens: String::new(),
                    error_code_tokens: String::new(),
                    revision: 0,
                    deleted: false,
                    origin: "local".into(),
                    embedding: None,
                };
                if self.index.store_mut().upsert(&document).is_ok() {
                    indexed += 1;
                }
            }
        }
        let mut status = self.kb_status();
        status["reindexed_files"] = json!(indexed);
        status
    }

    fn kb_outline(&self, arguments: Value) -> Value {
        if !arguments.is_object() {
            return invalid_params("arguments must be an object");
        }
        let root = knowledge_root(&self.config);
        let mut dirs = BTreeMap::<String, usize>::new();
        for path in markdown_files(&root) {
            let relative = path
                .strip_prefix(&root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            let directory = relative
                .rsplit_once('/')
                .map(|(directory, _)| directory)
                .unwrap_or("")
                .to_owned();
            *dirs.entry(directory).or_default() += 1;
        }
        json!({"outline": dirs.keys().cloned().collect::<Vec<_>>().join("\n"), "dirs": dirs.into_iter().map(|(path, files)| json!({"path": path, "files": files, "origin": "local"})).collect::<Vec<_>>()})
    }

    fn kb_backlinks(&self, arguments: Value) -> Value {
        let Some(name) = required_string(&arguments, "name") else {
            return invalid_params("name is required");
        };
        let direction = arguments
            .get("direction")
            .and_then(Value::as_str)
            .unwrap_or("in");
        if !["in", "out", "both"].contains(&direction) {
            return invalid_params("direction must be in, out, or both");
        }
        let root = knowledge_root(&self.config);
        let mut rows = Vec::new();
        for path in markdown_files(&root) {
            let Ok(content) = std::fs::read_to_string(&path) else {
                continue;
            };
            let relative = path
                .strip_prefix(&root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            for (line_number, line) in content.lines().enumerate() {
                if (direction == "in" || direction == "both")
                    && line.contains(&format!("[[{name}]]"))
                {
                    rows.push(json!([relative, line_number + 1, "local"]));
                }
                if (direction == "out" || direction == "both")
                    && relative.trim_end_matches(".md") == name.trim_end_matches(".md")
                {
                    for link in line
                        .split("[[")
                        .skip(1)
                        .filter_map(|part| part.split("]]").next())
                    {
                        rows.push(json!([link, line_number + 1, "local"]));
                    }
                }
            }
        }
        json!({"keys": ["path", "line", "origin"], "rows": rows})
    }

    fn kb_extract(&self, arguments: Value) -> Value {
        let Some(source) = required_string(&arguments, "source") else {
            return invalid_params("source is required");
        };
        if source.starts_with("http://") || source.starts_with("https://") {
            return unavailable("network extraction is unavailable");
        }
        if source.contains("..") || std::path::Path::new(source).is_absolute() {
            return error_result(
                ErrorCode::EInvalidPath,
                "source must stay inside the knowledge workspace",
            );
        }
        let path = knowledge_root(&self.config).join(source);
        let Ok(content) = std::fs::read_to_string(&path) else {
            return error_result(ErrorCode::ENotFound, "source not found");
        };
        let truncated = content.len() > 64 * 1024;
        json!({"text": content.chars().take(64 * 1024).collect::<String>(), "source_type": "text", "bytes": content.len(), "truncated": truncated})
    }

    async fn sync_status(&self) -> Value {
        let version = self.index.store().version().unwrap_or_default();
        let url = format!(
            "{}/api/v1/kb/sync/status",
            self.config.client.center.api_url.trim_end_matches('/')
        );
        match reqwest::Client::new().get(url).send().await {
            Ok(response) => match response.error_for_status() {
                Ok(response) => match response.json::<Value>().await {
                    Ok(remote) => {
                        let remote_version = remote.get("version").cloned().unwrap_or(Value::Null);
                        json!({"local_version": if version.is_empty() { Value::Null } else { json!(version) }, "center_latest": remote_version, "update_available": remote.get("version").and_then(Value::as_str).is_some_and(|value| value != version), "can_download": true, "blocked_reason": Value::Null, "last_sync": {"revision": remote.get("revision")}, "warnings": []})
                    }
                    Err(error) => unavailable(error.to_string()),
                },
                Err(error) => unavailable(error.to_string()),
            },
            Err(error) => unavailable(error.to_string()),
        }
    }

    async fn sync_download(&mut self, arguments: Value) -> Value {
        let mode = arguments
            .get("mode")
            .and_then(Value::as_str)
            .unwrap_or("auto");
        if !["auto", "full", "delta"].contains(&mode) {
            return invalid_params("mode must be auto, full, or delta");
        }
        if arguments
            .get("discard_uncommitted")
            .and_then(Value::as_bool)
            .unwrap_or(false)
            && arguments
                .get("discard_reason")
                .and_then(Value::as_str)
                .is_none()
        {
            return invalid_params("discard_reason is required when discard_uncommitted is true");
        }
        if let Some(version) = arguments.get("version")
            && !version.is_string()
        {
            return invalid_params("version must be a string");
        }
        let before_version = self.index.store().version().unwrap_or_default();
        let before_revision = self.index.store().revision().unwrap_or(0);
        match self.synchronize().await {
            Ok(()) => {
                json!({"version": self.index.store().version().unwrap_or_default(), "from_version": before_version, "mode": if mode == "auto" { if before_revision == 0 { "full" } else { "delta" } } else { mode }, "changed_files": self.index.store().document_count().unwrap_or(0), "applied": true, "discarded": {"count": 0}, "already_latest": before_revision == self.index.store().revision().unwrap_or(0)})
            }
            Err(error) => unavailable(error),
        }
    }

    async fn sync_submit(&self, arguments: Value) -> Value {
        let Some(changes) = arguments.get("changes") else {
            return invalid_params("changes is required");
        };
        if !changes.is_array() {
            return invalid_params("changes must be an array");
        }
        let url = format!(
            "{}/api/v1/kb/sync/submissions",
            self.config.client.center.api_url.trim_end_matches('/')
        );
        match reqwest::Client::new()
            .post(url)
            .json(&arguments)
            .send()
            .await
        {
            Ok(response) => match response.error_for_status() {
                Ok(response) => match response.json::<Value>().await {
                    Ok(value) => value,
                    Err(error) => unavailable(error.to_string()),
                },
                Err(error) => unavailable(error.to_string()),
            },
            Err(error) => unavailable(error.to_string()),
        }
    }

    async fn sync_list_submissions(&self, arguments: Value) -> Value {
        if let Some(limit) = arguments.get("limit")
            && (!limit.is_u64() || !(1..=200).contains(&limit.as_u64().unwrap()))
        {
            return invalid_params("limit must be between 1 and 200");
        }
        let url = format!(
            "{}/api/v1/kb/sync/submissions",
            self.config.client.center.api_url.trim_end_matches('/')
        );
        match reqwest::Client::new()
            .get(url)
            .query(&arguments.as_object().cloned().unwrap_or_default())
            .send()
            .await
        {
            Ok(response) => match response.error_for_status() {
                Ok(response) => match response.json::<Value>().await {
                    Ok(value) => value,
                    Err(error) => unavailable(error.to_string()),
                },
                Err(error) => unavailable(error.to_string()),
            },
            Err(error) => unavailable(error.to_string()),
        }
    }

    async fn sync_get_submission(&self, arguments: Value) -> Value {
        let Some(id) = required_string(&arguments, "submission_id") else {
            return invalid_params("submission_id is required");
        };
        let url = format!(
            "{}/api/v1/kb/sync/submissions/{id}",
            self.config.client.center.api_url.trim_end_matches('/')
        );
        match reqwest::Client::new().get(url).send().await {
            Ok(response) => match response.error_for_status() {
                Ok(response) => match response.json::<Value>().await {
                    Ok(value) => value,
                    Err(error) => unavailable(error.to_string()),
                },
                Err(error) => unavailable(error.to_string()),
            },
            Err(error) => unavailable(error.to_string()),
        }
    }

    fn session_status(&self, arguments: Value) -> Value {
        let selected = arguments.get("conn_id").and_then(Value::as_str);
        let sessions = self.sessions.values().filter(|session| selected.is_none_or(|id| id == session.conn_id)).map(|session| json!({"conn_id": session.conn_id, "device_id": session.device_id, "purpose": session.purpose, "state": session.state, "credential": {"source": "session", "persistent": false}})).collect::<Vec<_>>();
        json!({"active_conn_id": sessions.first().and_then(|session| session["conn_id"].as_str()), "sessions": sessions, "warnings": []})
    }

    async fn connect(&mut self, arguments: Value) -> Value {
        let Some(device_id) = arguments.get("device_id").and_then(Value::as_str) else {
            return invalid_params("device_id is required");
        };
        let Some(password) = arguments.get("password").and_then(Value::as_str) else {
            return invalid_params("password is required");
        };
        if self.config.client_id.is_empty() || self.config.client_secret.is_empty() {
            return unavailable("COGLINK_CLIENT_ID and COGLINK_CLIENT_SECRET are required");
        }
        let request_id = uuid::Uuid::new_v4().to_string();
        let conn_id = format!("conn-{}", uuid::Uuid::new_v4());
        let Ok(Ok((mut socket, _))) = tokio::time::timeout(
            Duration::from_secs(5),
            connect_async(&self.config.client.center.ws_url),
        )
        .await
        else {
            return unavailable("Center WebSocket is unreachable");
        };
        let register = RegisterMessage::new(
            request_id.clone(),
            WsRole::Client,
            &self.config.client_id,
            &self.config.client_secret,
        );
        if socket
            .send(Message::Text(
                serde_json::to_string(&register).unwrap().into(),
            ))
            .await
            .is_err()
        {
            return unavailable("Center registration failed");
        }
        let Ok(Some(Ok(Message::Text(frame)))) =
            tokio::time::timeout(Duration::from_secs(5), socket.next()).await
        else {
            return unavailable("Center registration failed");
        };
        let registered: Value = serde_json::from_str(&frame).unwrap_or_default();
        if registered.get("ok") != Some(&Value::Bool(true)) {
            return unavailable("Center registration rejected");
        }
        let connect = ConnectRequestMessage::new(
            request_id,
            &conn_id,
            device_id,
            password,
            arguments
                .get("purpose")
                .and_then(Value::as_str)
                .unwrap_or("client request"),
        );
        if socket
            .send(Message::Text(
                serde_json::to_string(&connect).unwrap().into(),
            ))
            .await
            .is_err()
        {
            return unavailable("device connection request failed");
        }
        let Ok(Some(Ok(Message::Text(frame)))) =
            tokio::time::timeout(Duration::from_secs(5), socket.next()).await
        else {
            return unavailable("device connection timed out");
        };
        let response: Value = serde_json::from_str(&frame).unwrap_or_default();
        if response.get("type").and_then(Value::as_str) != Some("connect_response")
            || response.get("ok") != Some(&Value::Bool(true))
        {
            return response
                .get("error")
                .cloned()
                .unwrap_or_else(|| unavailable("device connection rejected"));
        }
        self.sessions.insert(
            conn_id.clone(),
            Session {
                socket,
                conn_id: conn_id.clone(),
                device_id: device_id.into(),
                purpose: arguments
                    .get("purpose")
                    .and_then(Value::as_str)
                    .unwrap_or("client request")
                    .into(),
                state: "ready".into(),
                devices: Vec::new(),
            },
        );
        json!({"conn_id": conn_id, "device_id": device_id, "purpose": arguments.get("purpose").and_then(Value::as_str).unwrap_or("client request"), "credential": {"source": "session", "persistent": false}, "warnings": []})
    }

    async fn disconnect(&mut self, arguments: Value) -> Value {
        let id = arguments
            .get("conn_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| self.sessions.keys().next().cloned());
        let Some(id) = id else {
            return json!({"closed": false});
        };
        let Some(mut session) = self.sessions.remove(&id) else {
            return json!({"closed": false});
        };
        let _ = session.socket.close(None).await;
        let closed = true;
        json!({"closed": closed})
    }

    fn devices(&self, arguments: Value) -> Value {
        if let Some(device_id) = arguments.get("device_id")
            && !device_id.is_string()
        {
            return invalid_params("device_id must be a string");
        }
        let selected = arguments.get("device_id").and_then(Value::as_str);
        let mut devices = self
            .sessions
            .values()
            .flat_map(|session| session.devices.iter())
            .filter(|device| {
                selected
                    .is_none_or(|id| device.get("device_id").and_then(Value::as_str) == Some(id))
            })
            .cloned()
            .collect::<Vec<_>>();
        if let Some(limit) = arguments.get("limit") {
            if !limit.is_u64() || !(1..=100).contains(&limit.as_u64().unwrap()) {
                return invalid_params("limit must be between 1 and 100");
            }
            devices.truncate(limit.as_u64().unwrap() as usize);
        }
        json!({"devices": devices, "fetched_at": Value::Null, "stale": devices.is_empty()})
    }

    async fn remote_call(&mut self, arguments: Value) -> Value {
        let Some(action) = required_string(&arguments, "action") else {
            return invalid_params("action is required");
        };
        if ![
            "tcp_probe",
            "exec",
            "ssh_exec",
            "http_request",
            "crip_scan",
            "crip_call",
            "serial_exec",
        ]
        .contains(&action)
        {
            return invalid_params("unsupported action");
        }
        let Some(session_id) = self.sessions.keys().next().cloned() else {
            return error_result(ErrorCode::ETaskNotStarted, "no active session");
        };
        let Some(session) = self.sessions.get_mut(&session_id) else {
            return error_result(ErrorCode::ETaskNotStarted, "no active session");
        };
        if session.state != "ready" {
            return error_result(ErrorCode::ESessionPeerGone, "session is not ready");
        }
        let request_id = arguments
            .get("request_id")
            .and_then(Value::as_str)
            .unwrap_or("generated")
            .to_owned();
        let task_id = format!("task-{}", uuid::Uuid::new_v4());
        let frame = json!({"type":"task","request_id":request_id,"task_id":task_id,"conn_id":session.conn_id,"action":action,"params":arguments.get("args").cloned().unwrap_or_else(|| json!({})),"heartbeat_interval_ms":arguments.get("heartbeat_interval_ms").and_then(Value::as_u64).unwrap_or(30_000),"deadline_ms":arguments.get("deadline_ms").and_then(Value::as_u64).unwrap_or(1_800_000),"stale_ttl_ms":arguments.get("stale_ttl_ms").and_then(Value::as_u64).unwrap_or(60_000)});
        if session
            .socket
            .send(Message::Text(frame.to_string().into()))
            .await
            .is_err()
        {
            session.state = "lost".into();
            return error_result(ErrorCode::ESessionPeerGone, "session peer disconnected");
        }
        let deadline = Duration::from_millis(
            arguments
                .get("deadline_ms")
                .and_then(Value::as_u64)
                .unwrap_or(30_000)
                .min(600_000),
        );
        let read = async {
            while let Some(message) = session.socket.next().await {
                let Ok(Message::Text(text)) = message else {
                    continue;
                };
                let value: Value = serde_json::from_str(&text).unwrap_or_default();
                if value.get("type").and_then(Value::as_str) == Some("result")
                    && value.get("task_id").and_then(Value::as_str) == Some(task_id.as_str())
                {
                    return value;
                }
            }
            json!({"code":"E_SESSION_PEER_GONE","message":"session peer disconnected"})
        };
        match tokio::time::timeout(deadline, read).await {
            Ok(value) => value,
            Err(_) => error_result(ErrorCode::ETaskUnknown, "task waiter timed out"),
        }
    }
}

pub struct McpServer {
    runtime: ClientRuntime,
    initialized: bool,
}

impl McpServer {
    pub fn new(runtime: ClientRuntime) -> Self {
        Self {
            runtime,
            initialized: false,
        }
    }

    pub async fn serve<R: BufRead, W: Write>(
        &mut self,
        reader: R,
        mut writer: W,
    ) -> std::io::Result<()> {
        for line in reader.lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            let request: Value = match serde_json::from_str(&line) {
                Ok(value) => value,
                Err(_) => {
                    writeln!(writer, "{}", jsonrpc_error(None, -32700, "parse error"))?;
                    writer.flush()?;
                    continue;
                }
            };
            if let Some(response) = self.handle(request).await {
                writeln!(writer, "{}", response)?;
                writer.flush()?;
            }
        }
        Ok(())
    }

    async fn handle(&mut self, request: Value) -> Option<Value> {
        let id = request.get("id").cloned();
        if id.is_none() && request.get("method").and_then(Value::as_str) == Some("initialize") {
            return None;
        }
        let method = request
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let result = match method {
            "initialize" => {
                self.initialized = true;
                json!({"protocolVersion": MCP_PROTOCOL_VERSION, "capabilities": {"tools": {"listChanged": false}}, "serverInfo": {"name": "coglink-client", "version": env!("CARGO_PKG_VERSION")}})
            }
            "notifications/initialized" => return None,
            "ping" => json!({}),
            "tools/list" => json!({"tools": tool_definitions()}),
            "tools/call" => {
                let Some(name) = request.pointer("/params/name").and_then(Value::as_str) else {
                    return Some(jsonrpc_error(id, -32602, "tool name is required"));
                };
                let arguments = request
                    .pointer("/params/arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                let content = self.runtime.call_tool(name, arguments).await;
                let is_error = content.get("code").is_some();
                let payload = if is_error {
                    json!({"error": content})
                } else {
                    content
                };
                json!({"content": [{"type": "text", "text": serde_json::to_string(&payload).unwrap()}], "structuredContent": payload, "isError": is_error})
            }
            _ => return Some(jsonrpc_error(id, -32601, "method not found")),
        };
        Some(json!({"jsonrpc": "2.0", "id": id, "result": result}))
    }
}

fn tool_definitions() -> Vec<Value> {
    ToolName::ALL.iter().map(|name| {
        let name = serde_json::to_value(name).unwrap().as_str().unwrap().to_owned();
        let schema = match name.as_str() {
            "kb_search" => json!({"type":"object","properties":{"query":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":50},"service":{"type":"string"},"version":{"type":"string"},"error_code":{"type":"string"}},"required":["query"],"additionalProperties":false}),
            "kb_read" => json!({"type":"object","properties":{"path":{"type":"string"},"offset":{"type":"integer","minimum":0},"max_lines":{"type":"integer","minimum":0,"maximum":10000}},"required":["path"],"additionalProperties":false}),
            "kb_backlinks" => json!({"type":"object","properties":{"name":{"type":"string"},"direction":{"type":"string","enum":["in","out","both"]}},"required":["name"],"additionalProperties":false}),
            "kb_extract" => json!({"type":"object","properties":{"source":{"type":"string"}},"required":["source"],"additionalProperties":false}),
            "ljb_connect" => json!({"type":"object","properties":{"device_id":{"type":"string"},"password":{"type":"string"},"purpose":{"type":"string"}},"required":["device_id","password"],"additionalProperties":false}),
            "ljb_call" => json!({"type":"object","properties":{"action":{"type":"string","enum":["tcp_probe","exec","ssh_exec","http_request","crip_scan","crip_call","serial_exec"]},"args":{"type":"object"},"deadline_ms":{"type":"integer"}},"required":["action"],"additionalProperties":false}),
            "sync_submit" => json!({"type":"object","properties":{"changes":{"type":"array"},"node_id":{"type":"string"},"base_version":{"type":"string"},"summary":{"type":"string"}},"required":["changes"],"additionalProperties":false}),
            "sync_get_submission" => json!({"type":"object","properties":{"submission_id":{"type":"string"},"paths":{"type":"array"},"max_bytes":{"type":"integer"}},"required":["submission_id"],"additionalProperties":false}),
            _ => json!({"type":"object","additionalProperties":false}),
        };
        json!({"name": name, "description": format!("CogLink {name} tool"), "inputSchema": schema})
    }).collect()
}

fn required_string<'a>(arguments: &'a Value, name: &str) -> Option<&'a str> {
    arguments.get(name).and_then(Value::as_str)
}
fn optional_u64(arguments: &Value, name: &str, default: u64) -> Result<u64, &'static str> {
    match arguments.get(name) {
        None => Ok(default),
        Some(value) => value.as_u64().ok_or("value must be a non-negative integer"),
    }
}
fn display_tags(value: &Value) -> String {
    match value {
        Value::Array(values) => values
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join(" "),
        Value::String(value) => value.clone(),
        _ => String::new(),
    }
}
fn knowledge_root(config: &ClientRuntimeConfig) -> std::path::PathBuf {
    std::env::var("COGLINK_KB_PATH")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| {
            std::path::Path::new(&expand_user_path(&config.client.state_dir)).join("knowledge")
        })
}
fn markdown_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    let Ok(entries) = std::fs::read_dir(root) else {
        return files;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            files.extend(markdown_files(&path));
        } else if path.extension().is_some_and(|extension| {
            extension == "md" || extension == "txt" || extension == "html" || extension == "htm"
        }) {
            files.push(path);
        }
    }
    files
}

fn expand_user_path(path: &str) -> String {
    if path == "~" {
        std::env::var("HOME").unwrap_or_else(|_| ".".into())
    } else if let Some(rest) = path.strip_prefix("~/") {
        format!(
            "{}/{}",
            std::env::var("HOME").unwrap_or_else(|_| ".".into()),
            rest
        )
    } else {
        path.into()
    }
}
fn invalid_params(message: &str) -> Value {
    error_result(ErrorCode::EInvalidParams, message)
}
fn unavailable(message: impl Into<String>) -> Value {
    error_result(ErrorCode::EUnavailable, &message.into())
}
fn error_result(code: ErrorCode, message: &str) -> Value {
    serde_json::to_value(ErrorObject::new(
        code,
        message,
        ErrorSource::LocalClient,
        uuid::Uuid::new_v4().to_string(),
    ))
    .unwrap_or_else(|_| json!({"code": "E_INTERNAL", "message": message}))
}
fn jsonrpc_error(id: Option<Value>, code: i64, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

pub fn tool_names() -> Vec<String> {
    ToolName::ALL
        .iter()
        .map(|name| {
            serde_json::to_value(name)
                .unwrap()
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exposes_the_frozen_tool_set() {
        assert_eq!(tool_names().len(), 17);
        assert!(tool_names().contains(&"kb_search".into()));
    }

    #[tokio::test]
    async fn invalid_search_arguments_return_protocol_error() {
        let config = ClientRuntimeConfig::from_environment().unwrap();
        let mut runtime = ClientRuntime::new(config).await.unwrap();
        assert_eq!(
            runtime.kb_search(json!({"limit": 0})).await["code"],
            "E_INVALID_PARAMS"
        );
        assert_eq!(
            runtime
                .kb_search(json!({"query": "", "limit": "abc"}))
                .await["code"],
            "E_INVALID_PARAMS"
        );
    }
}
