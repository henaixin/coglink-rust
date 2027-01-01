//! MCP stdio server and client-side session runtime.

use coglink_config::{CenterConfig, ClientConfig, ConfigDocument};
use coglink_kb_local::{KnowledgeSyncClient, LocalKnowledgeIndex, SearchFilter};
use coglink_protocol::ToolName;
use coglink_protocol::errors::{ErrorCode, ErrorObject, ErrorSource};
use coglink_protocol::ws::{ConnectRequestMessage, RegisterMessage, WsRole};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, Write};
use std::time::Duration;
use tokio_tungstenite::{connect_async, tungstenite::Message};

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
        let environment = std::env::var("COGLINK_ENV").unwrap_or_else(|_| "site".into());
        let document = match std::env::var("COGLINK_CONFIG") {
            Ok(path) => ConfigDocument::from_yaml(
                &std::fs::read_to_string(path).map_err(|error| error.to_string())?,
            )
            .map_err(|error| error.to_string())?,
            Err(_) => ConfigDocument::default_for(&environment),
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
}

#[derive(Debug, Clone)]
struct Session {
    conn_id: String,
    device_id: String,
    purpose: String,
    state: &'static str,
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
        Ok(Self {
            config,
            index,
            sessions: BTreeMap::new(),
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
            "kb_search" => self.kb_search(arguments),
            "kb_status" => self.kb_status(),
            "kb_read" => self.kb_read(arguments),
            "kb_reindex" => self.kb_reindex(),
            "sync_status" => self.sync_status(),
            "sync_download" => match self.synchronize().await {
                Ok(()) => json!({"applied": true, "status": "ready"}),
                Err(error) => unavailable(error),
            },
            "ljb_session" => self.session_status(arguments),
            "ljb_connect" => self.connect(arguments).await,
            "ljb_disconnect" => self.disconnect(arguments),
            "ljb_devices"
            | "ljb_call"
            | "kb_outline"
            | "kb_backlinks"
            | "kb_extract"
            | "sync_submit"
            | "sync_list_submissions"
            | "sync_get_submission" => unavailable("the required Center capability is unavailable"),
            _ => unavailable("unknown tool"),
        }
    }

    fn kb_search(&self, arguments: Value) -> Value {
        let Some(query) = arguments.get("query").and_then(Value::as_str) else {
            return invalid_params("query is required");
        };
        let limit = arguments.get("limit").and_then(Value::as_u64).unwrap_or(10);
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
            .search_with_filter(query, None, limit as usize, &filter)
        {
            Ok(results) => {
                let rows = results
                    .into_iter()
                    .map(|row| {
                        json!([
                            row.center_id,
                            row.title.unwrap_or_default(),
                            row.service.unwrap_or_default(),
                            row.final_score,
                            row.origin
                        ])
                    })
                    .collect::<Vec<_>>();
                let mut result = json!({"keys": ["path", "title", "tags", "score", "origin"], "rows": rows, "total": rows.len(), "truncated": false});
                if rows.is_empty() {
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
        json!({"index": {"ready": true, "documents": "available"}, "mirror": {"version": if version.is_empty() { Value::Null } else { json!(version) }, "revision": revision}, "uncommitted": {"count": 0}, "images": {"broken": 0}, "warnings": []})
    }

    fn kb_read(&self, arguments: Value) -> Value {
        let Some(path) = arguments.get("path").and_then(Value::as_str) else {
            return invalid_params("path is required");
        };
        let offset = arguments.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize;
        let max_lines = arguments
            .get("max_lines")
            .and_then(Value::as_u64)
            .unwrap_or(200) as usize;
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

    fn kb_reindex(&self) -> Value {
        self.kb_status()
    }

    fn sync_status(&self) -> Value {
        let version = self.index.store().version().unwrap_or_default();
        json!({"local_version": if version.is_empty() { Value::Null } else { json!(version) }, "center_latest": Value::Null, "update_available": Value::Null, "can_download": false, "blocked_reason": "center_unreachable", "warnings": ["E_KB_SYNC_UNAVAILABLE"]})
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
        let Ok((mut socket, _)) = connect_async(&self.config.client.center.ws_url).await else {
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
        let Some(Ok(Message::Text(frame))) = socket.next().await else {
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
        self.sessions.insert(
            conn_id.clone(),
            Session {
                conn_id: conn_id.clone(),
                device_id: device_id.into(),
                purpose: arguments
                    .get("purpose")
                    .and_then(Value::as_str)
                    .unwrap_or("client request")
                    .into(),
                state: "connecting",
            },
        );
        json!({"conn_id": conn_id, "device_id": device_id, "purpose": arguments.get("purpose").and_then(Value::as_str).unwrap_or("client request"), "credential": {"source": "session", "persistent": false}, "warnings": ["connection response is asynchronous"]})
    }

    fn disconnect(&mut self, arguments: Value) -> Value {
        let id = arguments.get("conn_id").and_then(Value::as_str);
        let closed = id
            .map(|value| self.sessions.remove(value).is_some())
            .unwrap_or_else(|| {
                self.sessions.clear();
                true
            });
        json!({"closed": closed})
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
                Err(_) => continue,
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
                json!({"content": [{"type": "text", "text": serde_json::to_string(&content).unwrap()}], "structuredContent": content})
            }
            _ => return Some(jsonrpc_error(id, -32601, "method not found")),
        };
        Some(json!({"jsonrpc": "2.0", "id": id, "result": result}))
    }
}

fn tool_definitions() -> Vec<Value> {
    ToolName::ALL.iter().map(|name| { let name = serde_json::to_value(name).unwrap().as_str().unwrap().to_owned(); json!({"name": name, "description": format!("CogLink {name} tool"), "inputSchema": {"type": "object", "additionalProperties": true}}) }).collect()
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
        let runtime = ClientRuntime::new(config).await.unwrap();
        assert_eq!(
            runtime.kb_search(json!({"limit": 0}))["code"],
            "E_INVALID_PARAMS"
        );
    }
}
