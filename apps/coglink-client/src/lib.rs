//! MCP stdio server and client-side session runtime.

use base64::Engine;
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
use std::io::{BufRead, Read, Write};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

pub const MCP_PROTOCOL_VERSION: &str = "2024-11-05";
const REMOTE_ACTIONS: [&str; 7] = [
    "tcp_probe",
    "exec",
    "ssh_exec",
    "http_request",
    "crip_scan",
    "crip_call",
    "serial_exec",
];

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
        let path = path.or_else(|| std::env::var("COGLINK_CONFIG").ok());
        let (client, center) = match path {
            Some(path) => {
                let yaml = std::fs::read_to_string(path).map_err(|error| error.to_string())?;
                match ConfigDocument::from_yaml(&yaml) {
                    Ok(document) => (document.client, document.center),
                    Err(document_error) => {
                        let client = serde_yaml::from_str::<ClientConfig>(&yaml)
                            .map_err(|_| document_error.to_string())?;
                        (client, ConfigDocument::default_for(&environment).center)
                    }
                }
            }
            None => {
                let document = ConfigDocument::default_for(&environment);
                (document.client, document.center)
            }
        };
        Ok(Self {
            client,
            center,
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
    active_conn_id: Option<String>,
    pending_added: std::collections::BTreeSet<String>,
    pending_modified: std::collections::BTreeSet<String>,
}

struct Session {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
    conn_id: String,
    device_id: String,
    purpose: String,
    state: String,
    devices: Vec<Value>,
}

#[derive(Default)]
struct WorkspaceState {
    added: Vec<String>,
    modified: Vec<String>,
    deleted: Vec<String>,
    broken_images: usize,
    links: usize,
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
            active_conn_id: None,
            pending_added: std::collections::BTreeSet::new(),
            pending_modified: std::collections::BTreeSet::new(),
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
            "kb_extract" => self.kb_extract(arguments).await,
            "kb_reindex" => self.kb_reindex(),
            "sync_status" => self.sync_status().await,
            "sync_download" => self.sync_download(arguments).await,
            "sync_submit" => self.sync_submit(arguments).await,
            "sync_list_submissions" => self.sync_list_submissions(arguments).await,
            "sync_get_submission" => self.sync_get_submission(arguments).await,
            "ljb_session" => self.session_status(arguments),
            "ljb_connect" => self.connect(arguments).await,
            "ljb_disconnect" => self.disconnect(arguments).await,
            "ljb_devices" => self.devices(arguments).await,
            "ljb_call" => self.remote_call(arguments).await,
            _ => invalid_params("unknown tool"),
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
            .search_remote(&mut self.embedding, query, 200, &filter)
            .await
        {
            Ok(results) => {
                let scores = results.iter().map(|row| json!({"path": row.center_id, "keyword_score": row.keyword_score, "vector_score": row.vector_score, "vector_distance": row.vector_distance, "final_score": row.final_score})).collect::<Vec<_>>();
                let total = results.len();
                let truncated = total > limit as usize;
                let rows = results
                    .into_iter()
                    .take(limit as usize)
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
                let mut result = json!({"keys": ["path", "title", "tags", "score", "origin"], "rows": rows, "total": total, "truncated": truncated, "scores": scores});
                if total == 0 {
                    let version = self.index.store().version().unwrap_or_default();
                    result["miss"] = json!({"scope": "local", "local_version": if version.is_empty() { Value::Null } else { json!(version) }, "next": "sync_status", "reason": "no_local_match"});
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
        let workspace = self.workspace_state();
        json!({"index": {"ready": true, "documents": documents, "version": "knowledge-v2"}, "mirror": {"version": if version.is_empty() { Value::Null } else { json!(version) }, "revision": revision}, "uncommitted": {"count": workspace.added.len() + workspace.modified.len() + workspace.deleted.len(), "added": workspace.added, "modified": workspace.modified, "deleted": workspace.deleted}, "images": {"broken": workspace.broken_images}, "links": workspace.links, "warnings": []})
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
        let before = self
            .index
            .store()
            .documents_by_origin("local")
            .unwrap_or_default()
            .into_iter()
            .map(|document| (document.center_id.clone(), document))
            .collect::<BTreeMap<_, _>>();
        let mut current = std::collections::BTreeSet::new();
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
                current.insert(relative.clone());
                if !before.contains_key(&relative) {
                    self.pending_added.insert(relative.clone());
                } else if before
                    .get(&relative)
                    .is_some_and(|old| old.content != content)
                {
                    self.pending_modified.insert(relative.clone());
                }
                if self.index.store_mut().upsert(&document).is_ok() {
                    indexed += 1;
                }
            }
        }
        for path in before
            .keys()
            .filter(|path| !current.contains(*path))
            .cloned()
            .collect::<Vec<_>>()
        {
            let _ = self.index.store_mut().remove_document(&path);
            self.pending_added.remove(&path);
            self.pending_modified.remove(&path);
        }
        let mut status = self.kb_status();
        status["reindexed_files"] = json!(indexed);
        status["markdown_files"] = json!(indexed);
        status["index_schema"] = json!("knowledge-v2");
        status["status"] = json!("ready");
        status["version"] = status
            .get("mirror")
            .and_then(|mirror| mirror.get("version"))
            .cloned()
            .unwrap_or(Value::Null);
        status
    }

    fn workspace_state(&self) -> WorkspaceState {
        let root = knowledge_root(&self.config);
        let stored = self
            .index
            .store()
            .documents_by_origin("local")
            .unwrap_or_default();
        let stored_by_path = stored
            .into_iter()
            .map(|document| (document.center_id.clone(), document))
            .collect::<BTreeMap<_, _>>();
        let mut state = WorkspaceState::default();
        let mut seen = std::collections::BTreeSet::new();
        for path in markdown_files(&root) {
            let relative = path
                .strip_prefix(&root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            let Ok(content) = std::fs::read_to_string(&path) else {
                continue;
            };
            seen.insert(relative.clone());
            match stored_by_path.get(&relative) {
                None => state.added.push(relative.clone()),
                Some(document) if document.content != content => {
                    state.modified.push(relative.clone())
                }
                _ => {}
            }
            state.links += content.matches("[[").count();
            for image in content.split("![").skip(1).filter_map(|part| {
                part.split('(')
                    .nth(1)
                    .and_then(|value| value.split(')').next())
            }) {
                if !root.join(image).exists() {
                    state.broken_images += 1;
                }
            }
        }
        for path in stored_by_path.keys() {
            if !seen.contains(path) {
                state.deleted.push(path.clone());
            }
        }
        state.added.extend(
            self.pending_added
                .iter()
                .filter(|path| !state.deleted.contains(*path))
                .cloned(),
        );
        state.modified.extend(
            self.pending_modified
                .iter()
                .filter(|path| !state.deleted.contains(*path))
                .cloned(),
        );
        state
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
        if name.trim().is_empty() {
            return invalid_params("name must not be empty");
        }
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

    async fn kb_extract(&self, arguments: Value) -> Value {
        let Some(source) = required_string(&arguments, "source") else {
            return invalid_params("source is required");
        };
        if source.starts_with("http://") || source.starts_with("https://") {
            return match reqwest::Client::new()
                .get(source)
                .timeout(Duration::from_secs(10))
                .send()
                .await
            {
                Ok(response) => match response.error_for_status() {
                    Ok(response) => match response.text().await {
                        Ok(content) => {
                            json!({"text": strip_html(&content), "source_type": "html", "bytes": content.len(), "truncated": content.len() > 64 * 1024})
                        }
                        Err(error) => error_result(ErrorCode::EExtractFailed, &error.to_string()),
                    },
                    Err(error) => error_result(ErrorCode::EExtractFailed, &error.to_string()),
                },
                Err(error) => error_result(ErrorCode::EExtractFailed, &error.to_string()),
            };
        }
        if source.starts_with("ftp://") {
            return error_result(
                ErrorCode::EExtractUnsupported,
                "unsupported source protocol",
            );
        }
        let extension = std::path::Path::new(source)
            .extension()
            .and_then(|extension| extension.to_str())
            .unwrap_or("");
        if source.contains("..") || std::path::Path::new(source).is_absolute() {
            return error_result(
                ErrorCode::EInvalidPath,
                "source must stay inside the knowledge workspace",
            );
        }
        let path = knowledge_root(&self.config).join(source);
        let Ok(bytes) = std::fs::read(&path) else {
            return error_result(ErrorCode::ENotFound, "source not found");
        };
        if bytes.len() > 20 * 1024 * 1024 {
            return error_result(ErrorCode::EPayloadTooLarge, "source exceeds 20 MiB");
        }
        if extension == "pdf" {
            let output = match std::process::Command::new("pdftotext")
                .args(["-layout", path.to_string_lossy().as_ref(), "-"])
                .output()
            {
                Ok(output) => output,
                Err(_) => {
                    return error_result(
                        ErrorCode::EExtractFailed,
                        "PDF text extraction requires pdftotext",
                    );
                }
            };
            if output.status.success() {
                let text = String::from_utf8_lossy(&output.stdout).into_owned();
                if !text.trim().is_empty() {
                    let truncated = text.len() > 64 * 1024;
                    return json!({"text": text.chars().take(64 * 1024).collect::<String>(), "source_type": "pdf", "bytes": bytes.len(), "truncated": truncated});
                }
            }
        }
        let content = if extension == "pdf" {
            extract_pdf_text(&bytes)
        } else if extension == "docx" || extension == "pptx" {
            let Ok(mut archive) = zip::ZipArchive::new(std::io::Cursor::new(bytes.clone())) else {
                return error_result(ErrorCode::EExtractFailed, "document extraction failed");
            };
            let mut text = String::new();
            for index in 0..archive.len() {
                let Ok(mut file) = archive.by_index(index) else {
                    continue;
                };
                let name = file.name().to_owned();
                if (extension == "docx" && name == "word/document.xml")
                    || (extension == "pptx"
                        && name.starts_with("ppt/slides/slide")
                        && name.ends_with(".xml"))
                {
                    let mut xml = String::new();
                    let _ = std::io::Read::read_to_string(&mut file, &mut xml);
                    text.push_str(&strip_html(&xml));
                    text.push(' ');
                }
            }
            text.trim().to_owned()
        } else {
            String::from_utf8_lossy(&bytes).into_owned()
        };
        let truncated = content.len() > 64 * 1024;
        json!({"text": if extension == "html" || extension == "htm" { strip_html(&content.chars().take(64 * 1024).collect::<String>()) } else { content.chars().take(64 * 1024).collect::<String>() }, "source_type": extension, "bytes": content.len(), "truncated": truncated})
    }

    async fn sync_status(&self) -> Value {
        let version = self.index.store().version().unwrap_or_default();
        let workspace = self.workspace_state();
        let uncommitted =
            workspace.added.len() + workspace.modified.len() + workspace.deleted.len();
        let url = format!(
            "{}/api/v1/kb/sync/status",
            self.config.client.center.api_url.trim_end_matches('/')
        );
        match reqwest::Client::new().get(url).send().await {
            Ok(response) => match response.error_for_status() {
                Ok(response) => match response.json::<Value>().await {
                    Ok(remote) => {
                        let remote_version = remote.get("version").cloned().unwrap_or(Value::Null);
                        let center_version =
                            remote.get("version").and_then(Value::as_str).unwrap_or("");
                        let blocked_reason = if uncommitted > 0 {
                            "uncommitted_changes"
                        } else if !version.is_empty() && center_version == version {
                            "already_latest"
                        } else {
                            ""
                        };
                        json!({"local_version": if version.is_empty() { Value::Null } else { json!(version) }, "applied_version": if version.is_empty() { Value::Null } else { json!(version) }, "center_latest": remote_version, "update_available": if center_version.is_empty() { Value::Null } else { json!(center_version != version) }, "uncommitted": {"count": uncommitted, "added": workspace.added, "modified": workspace.modified, "deleted": workspace.deleted}, "can_download": blocked_reason.is_empty(), "blocked_reason": if blocked_reason.is_empty() { Value::Null } else { json!(blocked_reason) }, "pending_report": Value::Null, "last_sync": {"revision": remote.get("revision")}, "warnings": []})
                    }
                    Err(error) => unavailable(error.to_string()),
                },
                Err(_) => {
                    json!({"local_version": if version.is_empty() { Value::Null } else { json!(version) }, "applied_version": if version.is_empty() { Value::Null } else { json!(version) }, "center_latest": Value::Null, "update_available": Value::Null, "uncommitted": {"count": uncommitted, "added": workspace.added, "modified": workspace.modified, "deleted": workspace.deleted}, "can_download": false, "blocked_reason": "center_unreachable", "pending_report": Value::Null, "warnings": ["E_KB_SYNC_UNAVAILABLE"]})
                }
            },
            Err(_) => {
                json!({"local_version": if version.is_empty() { Value::Null } else { json!(version) }, "applied_version": if version.is_empty() { Value::Null } else { json!(version) }, "center_latest": Value::Null, "update_available": Value::Null, "uncommitted": {"count": uncommitted, "added": workspace.added, "modified": workspace.modified, "deleted": workspace.deleted}, "can_download": false, "blocked_reason": "center_unreachable", "pending_report": Value::Null, "warnings": ["E_KB_SYNC_UNAVAILABLE"]})
            }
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
        let discard = arguments
            .get("discard_uncommitted")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let reason = arguments.get("discard_reason").and_then(Value::as_str);
        if discard != reason.is_some() {
            return invalid_params(
                "discard_uncommitted and discard_reason must be provided together",
            );
        }
        if let Some(reason) = reason
            && !(1..=200).contains(&reason.chars().count())
        {
            return invalid_params("discard_reason must contain 1 to 200 characters");
        }
        if let Some(version) = arguments.get("version")
            && !version.is_string()
        {
            return invalid_params("version must be a string");
        }
        let workspace = self.workspace_state();
        let uncommitted =
            workspace.added.len() + workspace.modified.len() + workspace.deleted.len();
        if uncommitted > 0 && !discard {
            return error_with_details(
                ErrorCode::EKbUncommitted,
                "local knowledge changes must be submitted first",
                json!({"count": uncommitted, "added": workspace.added, "modified": workspace.modified, "deleted": workspace.deleted, "paths_sample": []}),
            );
        }
        let before_version = self.index.store().version().unwrap_or_default();
        let before_revision = self.index.store().revision().unwrap_or(0);
        if discard {
            let _ = self.index.store_mut().remove_local_documents();
            let state_dir = expand_user_path(&self.config.client.state_dir);
            let _ = std::fs::create_dir_all(&state_dir);
            let audit = std::path::Path::new(&state_dir).join("sync-audit.log");
            let line = json!({"discarded": workspace.added.iter().chain(workspace.modified.iter()).chain(workspace.deleted.iter()).collect::<Vec<_>>(), "reason": reason}).to_string();
            let _ = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(audit)
                .and_then(|mut file| {
                    use std::io::Write;
                    writeln!(file, "{line}")
                });
        }
        let status = self.sync_status().await;
        if status.get("blocked_reason").and_then(Value::as_str) == Some("center_unreachable") {
            return error_result(
                ErrorCode::EKbSyncUnavailable,
                "Center knowledge sync is unavailable",
            );
        }
        if let Some(requested) = arguments.get("version").and_then(Value::as_str)
            && status.get("center_latest").and_then(Value::as_str) != Some(requested)
        {
            return error_with_details(
                ErrorCode::EKbVersionNotFound,
                "requested knowledge version was not found",
                json!({"available": status.get("center_latest")}),
            );
        }
        if !discard
            && status.get("blocked_reason").and_then(Value::as_str) == Some("already_latest")
        {
            return json!({"version": before_version, "from_version": before_version, "mode": "delta", "changed_files": 0, "manifest_md5": fingerprint(&before_version), "applied": false, "discarded": {"count": 0, "paths_sample": []}, "already_latest": true});
        }
        match self.synchronize().await {
            Ok(()) => {
                let version = self.index.store().version().unwrap_or_default();
                json!({"version": version, "from_version": before_version, "mode": if mode == "auto" { if before_revision == 0 { "full" } else { "delta" } } else { mode }, "changed_files": self.index.store().document_count().unwrap_or(0), "manifest_md5": fingerprint(&version), "applied": true, "discarded": {"count": if discard { uncommitted } else { 0 }, "paths_sample": if discard { workspace.added.iter().chain(workspace.modified.iter()).chain(workspace.deleted.iter()).take(20).cloned().collect::<Vec<_>>() } else { Vec::new() }}, "already_latest": false})
            }
            Err(_) => error_result(
                ErrorCode::EKbSyncUnavailable,
                "Center knowledge sync is unavailable",
            ),
        }
    }

    async fn sync_submit(&self, arguments: Value) -> Value {
        let Some(changes) = arguments.get("changes") else {
            return invalid_params("changes is required");
        };
        if let Err(error) = validate_changes(changes, &knowledge_root(&self.config)) {
            return error;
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
                Err(error) => map_http_error(error),
            },
            Err(error) => unavailable(error.to_string()),
        }
    }

    async fn sync_list_submissions(&self, arguments: Value) -> Value {
        if arguments.get("scope").is_some() {
            return invalid_params("scope is not supported");
        }
        if let Some(status) = arguments.get("status").and_then(Value::as_str)
            && !["pending", "accepted", "rejected", "all"].contains(&status)
        {
            return invalid_params("invalid status");
        }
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
                Err(error) => map_http_error(error),
            },
            Err(error) => unavailable(error.to_string()),
        }
    }

    async fn sync_get_submission(&self, arguments: Value) -> Value {
        let Some(id) = required_string(&arguments, "submission_id") else {
            return invalid_params("submission_id is required");
        };
        if let Some(paths) = arguments.get("paths")
            && !paths.is_array()
        {
            return invalid_params("paths must be an array");
        }
        let max_bytes = arguments
            .get("max_bytes")
            .and_then(Value::as_u64)
            .unwrap_or(65_536);
        if !(1..=10 * 1024 * 1024).contains(&max_bytes) {
            return invalid_params("max_bytes must be between 1 and 10485760");
        }
        let url = format!(
            "{}/api/v1/kb/sync/submissions/{id}",
            self.config.client.center.api_url.trim_end_matches('/')
        );
        match reqwest::Client::new().get(url).send().await {
            Ok(response) => match response.error_for_status() {
                Ok(response) => match response.json::<Value>().await {
                    Ok(mut value) => {
                        truncate_submission(&mut value, max_bytes as usize);
                        value
                    }
                    Err(error) => unavailable(error.to_string()),
                },
                Err(error) => map_http_error(error),
            },
            Err(error) => unavailable(error.to_string()),
        }
    }

    fn session_status(&self, arguments: Value) -> Value {
        let selected = arguments.get("conn_id").and_then(Value::as_str);
        let sessions = self.sessions.values().filter(|session| selected.is_none_or(|id| id == session.conn_id)).map(|session| json!({"conn_id": session.conn_id, "device_id": session.device_id, "purpose": session.purpose, "state": session.state, "credential": {"source": "session", "persistent": false}})).collect::<Vec<_>>();
        json!({"active_conn_id": self.active_conn_id, "sessions": sessions, "warnings": []})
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
            return registered
                .get("error")
                .cloned()
                .unwrap_or_else(|| unavailable("Center registration rejected"));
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
        let started = tokio::time::Instant::now();
        let mut devices = Vec::new();
        let response = loop {
            let remaining = Duration::from_secs(5).saturating_sub(started.elapsed());
            let Ok(Some(Ok(Message::Text(frame)))) =
                tokio::time::timeout(remaining, socket.next()).await
            else {
                return unavailable("device connection timed out");
            };
            let response: Value = serde_json::from_str(&frame).unwrap_or_default();
            match response.get("type").and_then(Value::as_str) {
                Some("peers") | Some("peers_update") => {
                    if let Some(values) = response.get("devices").and_then(Value::as_array) {
                        devices = values.clone();
                    }
                }
                Some("connect_response") => break response,
                Some("error") => {
                    return response
                        .get("error")
                        .cloned()
                        .unwrap_or_else(|| unavailable("device connection rejected"));
                }
                _ => {}
            }
        };
        if response.get("ok") != Some(&Value::Bool(true)) {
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
                devices,
            },
        );
        self.active_conn_id = Some(conn_id.clone());
        json!({"conn_id": conn_id, "device_id": device_id, "purpose": arguments.get("purpose").and_then(Value::as_str).unwrap_or("client request"), "credential": {"source": "session", "persistent": false}, "warnings": []})
    }

    async fn disconnect(&mut self, arguments: Value) -> Value {
        let id = arguments
            .get("conn_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| self.active_conn_id.clone());
        let Some(id) = id else {
            return json!({"closed": false});
        };
        let Some(mut session) = self.sessions.remove(&id) else {
            return json!({"closed": false});
        };
        let _ = session.socket.close(None).await;
        if self.active_conn_id.as_deref() == Some(id.as_str()) {
            self.active_conn_id = self.sessions.keys().next().cloned();
        }
        let closed = true;
        json!({"closed": closed})
    }

    async fn devices(&mut self, arguments: Value) -> Value {
        if let Some(device_id) = arguments.get("device_id")
            && !device_id.is_string()
        {
            return invalid_params("device_id must be a string");
        }
        if let Some(active) = self.active_conn_id.clone()
            && let Some(session) = self.sessions.get_mut(&active)
        {
            while let Ok(Some(Ok(Message::Text(text)))) =
                tokio::time::timeout(Duration::from_millis(250), session.socket.next()).await
            {
                let value: Value = serde_json::from_str(&text).unwrap_or_default();
                if let Some(values) = value.get("devices").and_then(Value::as_array) {
                    session.devices = values.clone();
                }
                if value.get("type").and_then(Value::as_str) != Some("peers")
                    && value.get("type").and_then(Value::as_str) != Some("peers_update")
                {
                    break;
                }
            }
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
        let stale = devices.is_empty();
        json!({"devices": devices, "fetched_at": if stale { Value::Null } else { json!(format!("{}", std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs())) }, "stale": stale})
    }

    async fn remote_call(&mut self, arguments: Value) -> Value {
        let Some(action) = required_string(&arguments, "action") else {
            return invalid_params("action is required");
        };
        if !REMOTE_ACTIONS.contains(&action) {
            return invalid_params("unsupported action");
        }
        let Some(session_id) = self.active_conn_id.clone() else {
            return error_result(ErrorCode::ETaskNotStarted, "no active session");
        };
        let Some(session) = self.sessions.get_mut(&session_id) else {
            return error_result(ErrorCode::ETaskNotStarted, "no active session");
        };
        if session.state != "ready" {
            return error_result(ErrorCode::ESessionPeerGone, "session is not ready");
        }
        if let Some(args) = arguments.get("args")
            && !args.is_object()
        {
            return invalid_params("args must be an object");
        }
        let deadline_ms = arguments
            .get("deadline_ms")
            .and_then(Value::as_u64)
            .unwrap_or(1_800_000);
        if deadline_ms == 0 || deadline_ms > 1_800_000 {
            return error_result(
                ErrorCode::ETtlExceed,
                "deadline_ms must be between 1 and 1800000",
            );
        }
        let request_id = arguments
            .get("request_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let request_id = if request_id.is_empty() {
            uuid::Uuid::new_v4().to_string()
        } else {
            request_id
        };
        let task_id = format!("task-{}", uuid::Uuid::new_v4());
        let frame = json!({"type":"task","request_id":request_id,"task_id":task_id,"conn_id":session.conn_id,"action":action,"params":arguments.get("args").cloned().unwrap_or_else(|| json!({})),"heartbeat_interval_ms":arguments.get("heartbeat_interval_ms").and_then(Value::as_u64).unwrap_or(30_000),"deadline_ms":deadline_ms,"stale_ttl_ms":arguments.get("stale_ttl_ms").and_then(Value::as_u64).unwrap_or(65_000)});
        if session
            .socket
            .send(Message::Text(frame.to_string().into()))
            .await
            .is_err()
        {
            session.state = "lost".into();
            return error_result(ErrorCode::ESessionPeerGone, "session peer disconnected");
        }
        let read = async {
            while let Some(message) = session.socket.next().await {
                let Ok(Message::Text(text)) = message else {
                    continue;
                };
                let value: Value = serde_json::from_str(&text).unwrap_or_default();
                if value.get("type").and_then(Value::as_str) == Some("error") {
                    return value.get("error").cloned().unwrap_or_else(|| {
                        error_result(ErrorCode::EInternal, "remote error frame")
                    });
                }
                if value.get("type").and_then(Value::as_str) == Some("peers_update") {
                    if let Some(values) = value.get("devices").and_then(Value::as_array) {
                        session.devices = values.clone();
                    }
                    continue;
                }
                if value.get("type").and_then(Value::as_str) == Some("result")
                    && value.get("task_id").and_then(Value::as_str) == Some(task_id.as_str())
                {
                    if value
                        .get("outcome")
                        .and_then(Value::as_str)
                        .is_some_and(|outcome| outcome != "succeeded")
                    {
                        return value.get("error").cloned().unwrap_or_else(|| {
                            error_result(ErrorCode::ETaskFailed, "remote task failed")
                        });
                    }
                    return json!({"task_id": task_id, "outcome": "succeeded", "data": value.get("data").cloned().unwrap_or(Value::Null)});
                }
            }
            session.state = "lost".into();
            error_result(ErrorCode::ETaskUnknown, "session peer disconnected")
        };
        match tokio::time::timeout(
            Duration::from_millis(deadline_ms).saturating_add(Duration::from_secs(5)),
            read,
        )
        .await
        {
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
        id.as_ref()?;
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
            "kb_outline" | "kb_status" | "kb_reindex" => json!({"type":"object","properties":{},"additionalProperties":false}),
            "sync_status" => json!({"type":"object","properties":{"node_id":{"type":"string"}},"additionalProperties":false}),
            "ljb_devices" => json!({"type":"object","properties":{"device_id":{"type":"string"},"query":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":100},"include_offline":{"type":"boolean"}},"additionalProperties":false}),
            "ljb_session" | "ljb_disconnect" => json!({"type":"object","properties":{"conn_id":{"type":"string"}},"additionalProperties":false}),
            "ljb_connect" => json!({"type":"object","properties":{"device_id":{"type":"string"},"password":{"type":"string"},"purpose":{"type":"string"}},"required":["device_id","password"],"additionalProperties":false}),
            "ljb_call" => json!({"type":"object","properties":{"action":{"type":"string","enum":REMOTE_ACTIONS},"args":{"type":"object"},"request_id":{"type":"string"},"heartbeat_interval_ms":{"type":"integer"},"deadline_ms":{"type":"integer"},"stale_ttl_ms":{"type":"integer"}},"required":["action"],"additionalProperties":false}),
            "sync_submit" => json!({"type":"object","properties":{"changes":{"type":"array"},"node_id":{"type":"string"},"base_version":{"type":"string"},"summary":{"type":"string"}},"required":["changes"],"additionalProperties":false}),
            "sync_download" => json!({"type":"object","properties":{"node_id":{"type":"string"},"version":{"type":"string"},"mode":{"type":"string","enum":["auto","full","delta"]},"discard_uncommitted":{"type":"boolean"},"discard_reason":{"type":"string"}},"additionalProperties":false}),
            "sync_list_submissions" => json!({"type":"object","properties":{"status":{"type":"string","enum":["pending","accepted","rejected","all"]},"limit":{"type":"integer","minimum":1,"maximum":200},"cursor":{"type":"string"}},"additionalProperties":false}),
            "sync_get_submission" => json!({"type":"object","properties":{"submission_id":{"type":"string"},"paths":{"type":"array"},"max_bytes":{"type":"integer"}},"required":["submission_id"],"additionalProperties":false}),
            _ => json!({"type":"object","additionalProperties":false}),
        };
        let description = match name.as_str() { "kb_search" => "Search the local and mirrored knowledge index", "kb_read" => "Read a knowledge document with pagination", "ljb_call" => "Run an action on the active device session", "sync_download" => "Download a validated knowledge mirror", "sync_submit" => "Submit knowledge changes for review", _ => "CogLink client operation" };
        json!({"name": name, "description": description, "inputSchema": schema})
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
fn strip_html(input: &str) -> String {
    let mut output = String::new();
    let mut inside = false;
    for character in input.chars() {
        match character {
            '<' => inside = true,
            '>' => inside = false,
            _ if !inside => output.push(character),
            _ => {}
        }
    }
    output.split_whitespace().collect::<Vec<_>>().join(" ")
}
fn extract_pdf_text(bytes: &[u8]) -> String {
    let mut streams = Vec::new();
    let mut cursor = bytes;
    while let Some(start) = cursor.windows(6).position(|window| window == b"stream") {
        cursor = &cursor[start + 6..];
        if cursor.starts_with(b"\r\n") {
            cursor = &cursor[2..];
        } else if cursor.starts_with(b"\n") {
            cursor = &cursor[1..];
        }
        let Some(end) = cursor.windows(9).position(|window| window == b"endstream") else {
            break;
        };
        let stream = &cursor[..end];
        let mut decoded = Vec::new();
        if flate2::read::ZlibDecoder::new(stream)
            .read_to_end(&mut decoded)
            .is_ok()
        {
            streams.push(String::from_utf8_lossy(&decoded).into_owned());
        } else {
            streams.push(String::from_utf8_lossy(stream).into_owned());
        }
        cursor = &cursor[end + 9..];
    }
    if streams.is_empty() {
        streams.push(String::from_utf8_lossy(bytes).into_owned());
    }
    let mut cmap = std::collections::BTreeMap::<u16, char>::new();
    for text in &streams {
        parse_pdf_cmap(text, &mut cmap);
    }
    let mut extracted = Vec::new();
    for text in &streams {
        extract_pdf_hex_text(text, &cmap, &mut extracted);
        let mut rest = text.as_str();
        while let Some(start) = rest.find('(') {
            rest = &rest[start + 1..];
            if let Some(end) = rest.find(')') {
                extracted.push(rest[..end].to_owned());
                rest = &rest[end + 1..];
            } else {
                break;
            }
        }
    }
    let result = extracted.join(" ");
    if result.is_empty() {
        String::from_utf8_lossy(bytes).into_owned()
    } else {
        result
    }
}
fn parse_pdf_cmap(text: &str, cmap: &mut std::collections::BTreeMap<u16, char>) {
    for line in text.lines() {
        let values = line
            .split('<')
            .skip(1)
            .filter_map(|part| part.split('>').next())
            .collect::<Vec<_>>();
        if values.len() >= 3
            && let (Ok(start), Ok(end), Ok(target_start)) = (
                u16::from_str_radix(values[0], 16),
                u16::from_str_radix(values[1], 16),
                u32::from_str_radix(values[2], 16),
            )
        {
            for code in start..=end {
                if let Some(character) = char::from_u32(target_start + u32::from(code - start)) {
                    cmap.insert(code, character);
                }
            }
        } else if values.len() >= 2
            && let (Ok(source), Ok(target)) = (
                u16::from_str_radix(values[0], 16),
                u32::from_str_radix(values[1], 16),
            )
            && let Some(character) = char::from_u32(target)
        {
            cmap.insert(source, character);
        }
    }
}
fn extract_pdf_hex_text(
    text: &str,
    cmap: &std::collections::BTreeMap<u16, char>,
    output: &mut Vec<String>,
) {
    let mut rest = text;
    while let Some(start) = rest.find('<') {
        rest = &rest[start + 1..];
        let Some(end) = rest.find('>') else { break };
        let token = &rest[..end];
        let tail_end = rest.len().min(end + 128);
        let tail = &rest.as_bytes()[end + 1..tail_end];
        if tail.windows(2).any(|window| window == b"Tj") && token.len() % 4 == 0 {
            let mut value = String::new();
            for chunk in token.as_bytes().chunks(4) {
                let text = std::str::from_utf8(chunk).unwrap_or("");
                let character = u16::from_str_radix(text, 16)
                    .ok()
                    .and_then(|code| cmap.get(&code).copied())
                    .or_else(|| {
                        chunk
                            .get(2..)
                            .and_then(|suffix| {
                                u16::from_str_radix(std::str::from_utf8(suffix).unwrap_or(""), 16)
                                    .ok()
                            })
                            .and_then(|code| cmap.get(&code).copied())
                    });
                if let Some(character) = character {
                    value.push(character);
                }
            }
            if !value.is_empty() {
                output.push(value);
            }
        }
        rest = &rest[end + 1..];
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
fn error_with_details(code: ErrorCode, message: &str, details: Value) -> Value {
    let error = ErrorObject::new(
        code,
        message,
        ErrorSource::LocalClient,
        uuid::Uuid::new_v4().to_string(),
    )
    .with_details(details)
    .unwrap();
    serde_json::to_value(error).unwrap()
}
fn map_http_error(error: reqwest::Error) -> Value {
    if error.status() == Some(reqwest::StatusCode::NOT_FOUND) {
        error_result(ErrorCode::ENotFound, "submission not found")
    } else if error.status() == Some(reqwest::StatusCode::FORBIDDEN)
        || error.status() == Some(reqwest::StatusCode::UNAUTHORIZED)
    {
        error_result(ErrorCode::EAuthForbidden, "Center rejected the request")
    } else {
        unavailable(error.to_string())
    }
}
fn fingerprint(value: &str) -> String {
    use md5::{Digest, Md5};
    let mut hasher = Md5::new();
    hasher.update(value.as_bytes());
    format!("{:x}", hasher.finalize())
}
fn validate_changes(changes: &Value, root: &std::path::Path) -> Result<(), Value> {
    let Some(changes) = changes.as_array() else {
        return Err(invalid_params("changes must be an array"));
    };
    if changes.is_empty() {
        return Err(invalid_params("changes must not be empty"));
    }
    let mut paths = std::collections::BTreeSet::new();
    for change in changes {
        let Some(object) = change.as_object() else {
            return Err(invalid_params("each change must be an object"));
        };
        let Some(path) = object.get("path").and_then(Value::as_str) else {
            return Err(invalid_params("change path is required"));
        };
        if path.is_empty()
            || path.contains("..")
            || std::path::Path::new(path).is_absolute()
            || !paths.insert(path)
        {
            return Err(invalid_params("path is invalid or duplicated"));
        }
        let Some(action) = object.get("action").and_then(Value::as_str) else {
            return Err(invalid_params("change action is required"));
        };
        if !["add", "modify", "delete"].contains(&action) {
            return Err(invalid_params("invalid change action"));
        }
        let has_content = object.contains_key("content");
        let has_base64 = object.contains_key("content_base64");
        if (action == "add" || action == "modify") && (has_content == has_base64) {
            return Err(invalid_params(
                "add and modify require exactly one content field",
            ));
        }
        if action == "delete" && (has_content || has_base64) {
            return Err(invalid_params("delete cannot contain content"));
        }
        if action == "delete" && !root.join(path).exists() {
            return Err(error_result(
                ErrorCode::EKbPathMissing,
                "path does not exist",
            ));
        }
        if let Some(md5) = object.get("md5").and_then(Value::as_str) {
            let content = if let Some(content) = object.get("content").and_then(Value::as_str) {
                content.as_bytes().to_vec()
            } else if let Some(content) = object.get("content_base64").and_then(Value::as_str) {
                match base64::engine::general_purpose::STANDARD.decode(content) {
                    Ok(bytes) => bytes,
                    Err(_) => return Err(invalid_params("content_base64 is invalid")),
                }
            } else {
                Vec::new()
            };
            use md5::{Digest, Md5};
            let mut hasher = Md5::new();
            hasher.update(content);
            let expected = format!("{:x}", hasher.finalize());
            if !md5.eq_ignore_ascii_case(&expected) {
                return Err(error_result(
                    ErrorCode::EKbHashMismatch,
                    "md5 does not match content",
                ));
            }
        }
    }
    Ok(())
}
fn truncate_submission(value: &mut Value, max_bytes: usize) {
    if let Some(diff) = value.get("diff").and_then(Value::as_str)
        && diff.len() > max_bytes
    {
        let truncated = diff.chars().take(max_bytes).collect::<String>();
        *value.get_mut("diff").unwrap() = json!(truncated);
        value["truncated"] = json!(true);
    }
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

    #[test]
    fn advertises_all_python_remote_actions() {
        let tool = tool_definitions()
            .into_iter()
            .find(|tool| tool["name"] == "ljb_call")
            .unwrap();
        let actions = tool["inputSchema"]["properties"]["action"]["enum"]
            .as_array()
            .unwrap();
        assert_eq!(actions.len(), REMOTE_ACTIONS.len());
        for action in REMOTE_ACTIONS {
            assert!(actions.iter().any(|value| value == action));
        }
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
