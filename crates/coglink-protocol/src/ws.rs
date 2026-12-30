use crate::errors::ErrorObject;
use serde::de::Deserializer;
use serde::{Deserialize, Serialize};
pub const PROTOCOL_VERSION: u32 = 1;
pub const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
pub const MAX_RESULT_OUTPUT_BYTES: usize = 64 * 1024;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretString(String);
impl SecretString {
    pub fn exposed(&self) -> &str {
        &self.0
    }
}
impl std::fmt::Debug for SecretString {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SecretString([REDACTED])")
    }
}
fn fixed_type<'de, D: Deserializer<'de>>(
    deserializer: D,
    expected: WsMessageType,
) -> Result<WsMessageType, D::Error> {
    let actual = WsMessageType::deserialize(deserializer)?;
    if actual == expected {
        Ok(actual)
    } else {
        Err(serde::de::Error::custom(
            "message type discriminator mismatch",
        ))
    }
}
macro_rules! fixed_type_fn {
    ($name:ident, $value:ident) => {
        fn $name<'de, D: Deserializer<'de>>(d: D) -> Result<WsMessageType, D::Error> {
            fixed_type(d, WsMessageType::$value)
        }
    };
}
fixed_type_fn!(register_type, Register);
fixed_type_fn!(registered_type, Registered);
fixed_type_fn!(peers_type, Peers);
fixed_type_fn!(peers_update_type, PeersUpdate);
fixed_type_fn!(ping_type, Ping);
fixed_type_fn!(pong_type, Pong);
fixed_type_fn!(connect_request_type, ConnectRequest);
fixed_type_fn!(connect_response_type, ConnectResponse);
fixed_type_fn!(conn_close_type, ConnClose);
fixed_type_fn!(task_type, Task);
fixed_type_fn!(progress_type, Progress);
fixed_type_fn!(control_type, Control);
fixed_type_fn!(result_type, Result);
fixed_type_fn!(error_type, Error);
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
    #[serde(deserialize_with = "register_type")]
    r#type: WsMessageType,
    pub request_id: String,
    pub role: WsRole,
    pub entity_id: String,
    pub secret: SecretString,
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
    #[serde(deserialize_with = "registered_type")]
    r#type: WsMessageType,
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
    #[serde(deserialize_with = "ping_type")]
    r#type: WsMessageType,
    pub request_id: String,
    pub ts: String,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PongMessage {
    #[serde(deserialize_with = "pong_type")]
    r#type: WsMessageType,
    pub request_id: String,
    pub ts: String,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErrorMessage {
    #[serde(deserialize_with = "error_type")]
    r#type: WsMessageType,
    pub request_id: String,
    pub error: ErrorObject,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeersMessage {
    #[serde(deserialize_with = "peers_type")]
    r#type: WsMessageType,
    pub request_id: String,
    pub devices: Vec<serde_json::Value>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeersUpdateMessage {
    #[serde(deserialize_with = "peers_update_type")]
    r#type: WsMessageType,
    pub request_id: String,
    pub devices: Vec<serde_json::Value>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectRequestMessage {
    #[serde(deserialize_with = "connect_request_type")]
    r#type: WsMessageType,
    pub request_id: String,
    pub conn_id: String,
    pub device_id: String,
    pub password: SecretString,
    pub purpose: String,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectResponseMessage {
    #[serde(deserialize_with = "connect_response_type")]
    r#type: WsMessageType,
    pub request_id: String,
    pub conn_id: String,
    pub ok: bool,
    #[serde(default)]
    pub error: Option<ErrorObject>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnCloseMessage {
    #[serde(deserialize_with = "conn_close_type")]
    r#type: WsMessageType,
    pub request_id: String,
    pub conn_id: String,
    pub reason: String,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskMessage {
    #[serde(deserialize_with = "task_type")]
    r#type: WsMessageType,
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
    #[serde(deserialize_with = "progress_type")]
    r#type: WsMessageType,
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
    #[serde(deserialize_with = "control_type")]
    r#type: WsMessageType,
    pub request_id: String,
    pub task_id: String,
    pub op: ControlOp,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResultMessage {
    #[serde(deserialize_with = "result_type")]
    r#type: WsMessageType,
    pub request_id: String,
    pub task_id: String,
    pub outcome: TaskOutcome,
    #[serde(default)]
    pub data: Option<serde_json::Value>,
    #[serde(default)]
    pub error: Option<ErrorObject>,
}

macro_rules! message_type_getter {
    ($(($message:ident, $variant:ident)),+ $(,)?) => { $(impl $message { pub const fn message_type(&self) -> WsMessageType { WsMessageType::$variant } })+ };
}
message_type_getter!(
    (RegisterMessage, Register),
    (RegisteredMessage, Registered),
    (PingMessage, Ping),
    (PongMessage, Pong),
    (ErrorMessage, Error),
    (PeersMessage, Peers),
    (PeersUpdateMessage, PeersUpdate),
    (ConnectRequestMessage, ConnectRequest),
    (ConnectResponseMessage, ConnectResponse),
    (ConnCloseMessage, ConnClose),
    (TaskMessage, Task),
    (ProgressMessage, Progress),
    (ControlMessage, Control),
    (ResultMessage, Result)
);

impl RegisterMessage {
    pub fn new(
        request_id: impl Into<String>,
        role: WsRole,
        entity_id: impl Into<String>,
        secret: impl Into<String>,
    ) -> Self {
        Self {
            r#type: WsMessageType::Register,
            request_id: request_id.into(),
            role,
            entity_id: entity_id.into(),
            secret: SecretString(secret.into()),
            protocol: PROTOCOL_VERSION,
            capabilities: Vec::new(),
            client_version: None,
            ts: None,
        }
    }
}
impl ConnectRequestMessage {
    pub fn new(
        request_id: impl Into<String>,
        conn_id: impl Into<String>,
        device_id: impl Into<String>,
        password: impl Into<String>,
        purpose: impl Into<String>,
    ) -> Self {
        Self {
            r#type: WsMessageType::ConnectRequest,
            request_id: request_id.into(),
            conn_id: conn_id.into(),
            device_id: device_id.into(),
            password: SecretString(password.into()),
            purpose: purpose.into(),
        }
    }
}
impl RegisteredMessage {
    pub fn new(
        request_id: impl Into<String>,
        ok: bool,
        protocol: u32,
        server_time: impl Into<String>,
        heartbeat_interval_ms: Option<u64>,
        error: Option<ErrorObject>,
    ) -> Self {
        Self {
            r#type: WsMessageType::Registered,
            request_id: request_id.into(),
            ok,
            protocol,
            server_time: server_time.into(),
            heartbeat_interval_ms,
            error,
        }
    }
}
impl PeersMessage {
    pub fn new(request_id: impl Into<String>, devices: Vec<serde_json::Value>) -> Self {
        Self {
            r#type: WsMessageType::Peers,
            request_id: request_id.into(),
            devices,
        }
    }
}
impl PeersUpdateMessage {
    pub fn new(request_id: impl Into<String>, devices: Vec<serde_json::Value>) -> Self {
        Self {
            r#type: WsMessageType::PeersUpdate,
            request_id: request_id.into(),
            devices,
        }
    }
}
impl PingMessage {
    pub fn new(request_id: impl Into<String>, ts: impl Into<String>) -> Self {
        Self {
            r#type: WsMessageType::Ping,
            request_id: request_id.into(),
            ts: ts.into(),
        }
    }
}
impl PongMessage {
    pub fn new(request_id: impl Into<String>, ts: impl Into<String>) -> Self {
        Self {
            r#type: WsMessageType::Pong,
            request_id: request_id.into(),
            ts: ts.into(),
        }
    }
}
impl ErrorMessage {
    pub fn new(request_id: impl Into<String>, error: ErrorObject) -> Self {
        Self {
            r#type: WsMessageType::Error,
            request_id: request_id.into(),
            error,
        }
    }
}
impl ConnectResponseMessage {
    pub fn new(
        request_id: impl Into<String>,
        conn_id: impl Into<String>,
        ok: bool,
        error: Option<ErrorObject>,
    ) -> Self {
        Self {
            r#type: WsMessageType::ConnectResponse,
            request_id: request_id.into(),
            conn_id: conn_id.into(),
            ok,
            error,
        }
    }
}
impl ConnCloseMessage {
    pub fn new(
        request_id: impl Into<String>,
        conn_id: impl Into<String>,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            r#type: WsMessageType::ConnClose,
            request_id: request_id.into(),
            conn_id: conn_id.into(),
            reason: reason.into(),
        }
    }
}
#[allow(clippy::too_many_arguments)]
impl TaskMessage {
    pub fn new(
        request_id: impl Into<String>,
        task_id: impl Into<String>,
        conn_id: impl Into<String>,
        action: impl Into<String>,
        params: serde_json::Value,
        heartbeat_interval_ms: u64,
        deadline_ms: u64,
        stale_ttl_ms: u64,
    ) -> Self {
        Self {
            r#type: WsMessageType::Task,
            request_id: request_id.into(),
            task_id: task_id.into(),
            conn_id: conn_id.into(),
            action: action.into(),
            params,
            heartbeat_interval_ms,
            deadline_ms,
            stale_ttl_ms,
        }
    }
}
impl ProgressMessage {
    pub fn new(
        request_id: impl Into<String>,
        task_id: impl Into<String>,
        phase: impl Into<String>,
        elapsed_ms: u64,
        output: Option<String>,
    ) -> Self {
        Self {
            r#type: WsMessageType::Progress,
            request_id: request_id.into(),
            task_id: task_id.into(),
            phase: phase.into(),
            elapsed_ms,
            output,
        }
    }
}
impl ControlMessage {
    pub fn new(request_id: impl Into<String>, task_id: impl Into<String>, op: ControlOp) -> Self {
        Self {
            r#type: WsMessageType::Control,
            request_id: request_id.into(),
            task_id: task_id.into(),
            op,
        }
    }
}
impl ResultMessage {
    pub fn new(
        request_id: impl Into<String>,
        task_id: impl Into<String>,
        outcome: TaskOutcome,
        data: Option<serde_json::Value>,
        error: Option<ErrorObject>,
    ) -> Self {
        Self {
            r#type: WsMessageType::Result,
            request_id: request_id.into(),
            task_id: task_id.into(),
            outcome,
            data,
            error,
        }
    }
}
