use crate::errors::ErrorObject;
use serde::{Deserialize, Serialize};
pub const PROTOCOL_VERSION: u32 = 1;
pub const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
pub const MAX_RESULT_OUTPUT_BYTES: usize = 64 * 1024;
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WsMessageType {
    Register,
    Registered,
    Peers,
    PeersUpdate,
    Ping,
    Pong,
    ConnectRequest,
    ConnectResponse,
    ConnClose,
    Task,
    Progress,
    Control,
    Result,
    Error,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WsRole {
    Client,
    Edge,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskOutcome {
    Succeeded,
    Failed,
    NotExecuted,
    Unknown,
    Busy,
    Cancelled,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlOp {
    Cancel,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WsMessage {
    pub r#type: WsMessageType,
    pub request_id: String,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegisterMessage {
    pub r#type: WsMessageType,
    pub request_id: String,
    pub role: WsRole,
    pub entity_id: String,
    pub secret: String,
    #[serde(default = "default_protocol")]
    pub protocol: u32,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub client_version: Option<String>,
    #[serde(default)]
    pub ts: Option<String>,
}
fn default_protocol() -> u32 {
    PROTOCOL_VERSION
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegisteredMessage {
    pub r#type: WsMessageType,
    pub request_id: String,
    pub ok: bool,
    pub protocol: u32,
    pub server_time: String,
    #[serde(default)]
    pub heartbeat_interval_ms: Option<u64>,
    #[serde(default)]
    pub error: Option<ErrorObject>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PingMessage {
    pub r#type: WsMessageType,
    pub request_id: String,
    pub ts: String,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PongMessage {
    pub r#type: WsMessageType,
    pub request_id: String,
    pub ts: String,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErrorMessage {
    pub r#type: WsMessageType,
    pub request_id: String,
    pub error: ErrorObject,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeersMessage {
    pub r#type: WsMessageType,
    pub request_id: String,
    pub devices: Vec<serde_json::Value>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeersUpdateMessage {
    pub r#type: WsMessageType,
    pub request_id: String,
    pub devices: Vec<serde_json::Value>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectRequestMessage {
    pub r#type: WsMessageType,
    pub request_id: String,
    pub conn_id: String,
    pub device_id: String,
    pub password: String,
    pub purpose: String,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectResponseMessage {
    pub r#type: WsMessageType,
    pub request_id: String,
    pub conn_id: String,
    pub ok: bool,
    #[serde(default)]
    pub error: Option<ErrorObject>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnCloseMessage {
    pub r#type: WsMessageType,
    pub request_id: String,
    pub conn_id: String,
    pub reason: String,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskMessage {
    pub r#type: WsMessageType,
    pub request_id: String,
    pub task_id: String,
    pub conn_id: String,
    pub action: String,
    pub params: serde_json::Value,
    pub heartbeat_interval_ms: u64,
    pub deadline_ms: u64,
    pub stale_ttl_ms: u64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProgressMessage {
    pub r#type: WsMessageType,
    pub request_id: String,
    pub task_id: String,
    pub phase: String,
    pub elapsed_ms: u64,
    #[serde(default)]
    pub output: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlMessage {
    pub r#type: WsMessageType,
    pub request_id: String,
    pub task_id: String,
    pub op: ControlOp,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResultMessage {
    pub r#type: WsMessageType,
    pub request_id: String,
    pub task_id: String,
    pub outcome: TaskOutcome,
    #[serde(default)]
    pub data: Option<serde_json::Value>,
    #[serde(default)]
    pub error: Option<ErrorObject>,
}
