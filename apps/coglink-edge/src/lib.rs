use base64::{Engine as _, engine::general_purpose::STANDARD};
use coglink_config::EdgeCenterConfig;
use coglink_identity::DeviceIdentity;
use coglink_protocol::ws::{
    ConnectRequestMessage, ConnectResponseMessage, ControlMessage, PingMessage, PongMessage,
    ProgressMessage, RegisterMessage, RegisteredMessage, ResultMessage, TaskMessage, WsMessageType,
};
use coglink_protocol::{ErrorCode, ErrorObject, ErrorSource, TaskOutcome, WsRole};
use coglink_runner::{
    Runner, SubmitError, TaskError, TaskSpec, lane_for_action, progress_message_from_event,
    task_result_from_event, unsupported_task_result,
};
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use sm2::{PublicKey, elliptic_curve::common::getrandom::SysRng, pke::EncryptingKey};
use std::collections::{HashMap, HashSet};
use std::process::Stdio;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    Disconnected,
    Registering,
    Registered,
}

#[derive(Debug, Clone)]
pub struct ReconnectPolicy {
    pub minimum: Duration,
    pub maximum: Duration,
    pub register_timeout: Duration,
}

impl From<&EdgeCenterConfig> for ReconnectPolicy {
    fn from(config: &EdgeCenterConfig) -> Self {
        Self {
            minimum: Duration::from_millis(config.reconnect_min_ms.max(1)),
            maximum: Duration::from_millis(
                config.reconnect_max_ms.max(config.reconnect_min_ms.max(1)),
            ),
            register_timeout: Duration::from_secs(config.register_timeout_seconds.max(1)),
        }
    }
}

pub struct EdgeSession {
    identity: DeviceIdentity,
    policy: ReconnectPolicy,
    state: ConnectionState,
    next_delay: Duration,
    register_started: Option<Instant>,
    last_heartbeat: Option<Instant>,
    runner_config: RunnerConfig,
}

#[derive(Debug, Clone, Copy)]
struct RunnerConfig {
    fast_lane: usize,
    slow_lane: usize,
    queue_size: usize,
}

impl EdgeSession {
    pub fn new(identity: DeviceIdentity, policy: ReconnectPolicy) -> Self {
        let next_delay = policy.minimum;
        Self {
            identity,
            policy,
            state: ConnectionState::Disconnected,
            next_delay,
            register_started: None,
            last_heartbeat: None,
            runner_config: RunnerConfig {
                fast_lane: 8,
                slow_lane: 2,
                queue_size: 32,
            },
        }
    }

    pub fn new_with_runtime(
        identity: DeviceIdentity,
        policy: ReconnectPolicy,
        fast_lane: u32,
        slow_lane: u32,
        queue_size: u32,
    ) -> Self {
        let mut session = Self::new(identity, policy);
        session.runner_config = RunnerConfig {
            fast_lane: fast_lane.max(1) as usize,
            slow_lane: slow_lane.max(1) as usize,
            queue_size: queue_size.max(1) as usize,
        };
        session
    }

    pub fn state(&self) -> ConnectionState {
        self.state
    }

    pub fn begin_register(&mut self) -> RegisterMessage {
        self.state = ConnectionState::Registering;
        self.register_started = Some(Instant::now());
        let mut message = RegisterMessage::new(
            Uuid::new_v4().to_string(),
            WsRole::Edge,
            self.identity.device_id.clone(),
            self.identity.device_secret.clone(),
        );
        message.capabilities = edge_capabilities();
        message.client_version = Some(env!("CARGO_PKG_VERSION").into());
        message
    }

    pub fn mark_registered(&mut self) {
        self.state = ConnectionState::Registered;
        self.register_started = None;
        self.last_heartbeat = Some(Instant::now());
        self.next_delay = self.policy.minimum;
    }

    pub fn mark_disconnected(&mut self) {
        let was_registered = self.state == ConnectionState::Registered;
        self.state = ConnectionState::Disconnected;
        self.register_started = None;
        self.last_heartbeat = None;
        self.next_delay = if was_registered {
            self.policy.minimum
        } else {
            self.next_delay.saturating_mul(2).min(self.policy.maximum)
        };
    }

    pub fn reconnect_delay(&self) -> Duration {
        self.next_delay
    }

    pub fn registration_timed_out(&self, now: Instant) -> bool {
        self.state == ConnectionState::Registering
            && self
                .register_started
                .is_some_and(|started| now.duration_since(started) >= self.policy.register_timeout)
    }

    pub fn heartbeat_due(&self, now: Instant, interval: Duration) -> bool {
        self.state == ConnectionState::Registered
            && self
                .last_heartbeat
                .is_some_and(|last| now.duration_since(last) >= interval)
    }

    pub fn record_heartbeat(&mut self, now: Instant) {
        if self.state == ConnectionState::Registered {
            self.last_heartbeat = Some(now);
        }
    }

    pub async fn run_forever(
        &mut self,
        url: &str,
        heartbeat_interval: Duration,
    ) -> Result<(), EdgeTransportError> {
        let mut first_attempt = true;
        loop {
            if !first_attempt {
                tokio::time::sleep(self.reconnect_delay()).await;
            }
            first_attempt = false;
            match EdgeTransport::connect(url, self).await {
                Ok(mut transport) => {
                    let _ = transport
                        .run_until_disconnect(self, heartbeat_interval)
                        .await;
                }
                Err(error) => {
                    self.mark_disconnected();
                    if matches!(error, EdgeTransportError::Serialization(_)) {
                        return Err(error);
                    }
                }
            }
        }
    }
}

pub fn edge_capabilities() -> Vec<String> {
    let mut capabilities = coglink_actions::capabilities();
    capabilities.extend(
        [
            "tcp_probe",
            "exec",
            "ssh_exec",
            "http_request",
            "crip_scan",
            "crip_call",
        ]
        .into_iter()
        .map(str::to_owned),
    );
    capabilities.push(format!("agent_version={}", env!("CARGO_PKG_VERSION")));
    capabilities
}

#[derive(Debug)]
pub enum EdgeTransportError {
    Connect(String),
    Timeout,
    Protocol(String),
    Serialization(String),
}

pub struct EdgeTransport {
    writer: futures_util::stream::SplitSink<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        Message,
    >,
    reader: futures_util::stream::SplitStream<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
    >,
    runner: Runner,
    task_events_tx: mpsc::UnboundedSender<TaskEventEnvelope>,
    task_events_rx: mpsc::UnboundedReceiver<TaskEventEnvelope>,
    task_cancellations: HashMap<String, tokio::sync::watch::Sender<bool>>,
}

struct TaskEventEnvelope {
    request_id: String,
    task_id: String,
    event: coglink_runner::TaskEvent,
}

impl EdgeTransport {
    pub async fn connect(url: &str, session: &mut EdgeSession) -> Result<Self, EdgeTransportError> {
        let (stream, _) = timeout(session.policy.register_timeout, connect_async(url))
            .await
            .map_err(|_| EdgeTransportError::Timeout)?
            .map_err(|error| EdgeTransportError::Connect(error.to_string()))?;
        let (writer, reader) = stream.split();
        let (task_events_tx, task_events_rx) = mpsc::unbounded_channel();
        let mut transport = Self {
            writer,
            reader,
            runner: Runner::new(
                session.runner_config.queue_size,
                session.runner_config.queue_size,
                session.runner_config.fast_lane,
                session.runner_config.slow_lane,
            ),
            task_events_tx,
            task_events_rx,
            task_cancellations: HashMap::new(),
        };
        let register = session.begin_register();
        transport.send_json(&register).await?;
        loop {
            let message = timeout(session.policy.register_timeout, transport.reader.next())
                .await
                .map_err(|_| EdgeTransportError::Timeout)?
                .ok_or_else(|| {
                    EdgeTransportError::Connect("center closed registration socket".into())
                })?
                .map_err(|error| EdgeTransportError::Connect(error.to_string()))?;
            let Message::Text(text) = message else {
                continue;
            };
            let frame: serde_json::Value = serde_json::from_str(&text)
                .map_err(|error| EdgeTransportError::Serialization(error.to_string()))?;
            let message_type = frame_type(&frame)?;
            match message_type {
                WsMessageType::Registered => {
                    let registered: RegisteredMessage = serde_json::from_str(&text)
                        .map_err(|error| EdgeTransportError::Serialization(error.to_string()))?;
                    if !registered.ok {
                        return Err(EdgeTransportError::Protocol(
                            "center rejected registration".into(),
                        ));
                    }
                    session.mark_registered();
                    return Ok(transport);
                }
                WsMessageType::Ping => {
                    let ping: PingMessage = serde_json::from_str(&text)
                        .map_err(|error| EdgeTransportError::Serialization(error.to_string()))?;
                    transport
                        .send_json(&PongMessage::new(ping.request_id, ping.ts))
                        .await?;
                }
                WsMessageType::Error => {
                    return Err(EdgeTransportError::Protocol(text.to_string()));
                }
                _ => {}
            }
        }
    }

    pub async fn send_json<T: serde::Serialize>(
        &mut self,
        value: &T,
    ) -> Result<(), EdgeTransportError> {
        let text = serde_json::to_string(value)
            .map_err(|error| EdgeTransportError::Serialization(error.to_string()))?;
        self.writer
            .send(Message::Text(text.into()))
            .await
            .map_err(|error| EdgeTransportError::Connect(error.to_string()))
    }

    pub async fn run_until_disconnect(
        &mut self,
        session: &mut EdgeSession,
        heartbeat_interval: Duration,
    ) -> Result<(), EdgeTransportError> {
        let (heartbeat_tx, mut heartbeat_rx) = mpsc::unbounded_channel();
        if !heartbeat_interval.is_zero() {
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(heartbeat_interval).await;
                    if heartbeat_tx.send(()).is_err() {
                        return;
                    }
                }
            });
        }
        loop {
            tokio::select! {
                message = self.reader.next() => match message {
                    Some(Ok(Message::Text(text))) => self.handle_protocol_frame(&text).await?,
                    Some(Ok(Message::Close(_))) | None => {
                        session.mark_disconnected();
                        return Ok(())
                    }
                    Some(Err(error)) => {
                        session.mark_disconnected();
                        return Err(EdgeTransportError::Connect(error.to_string()))
                    }
                    _ => {}
                },
                event = self.task_events_rx.recv() => {
                    if let Some(event) = event {
                        self.send_task_event(event).await?;
                    }
                },
                _ = heartbeat_rx.recv() => {
                    self.writer.send(Message::Ping(Vec::new().into())).await
                        .map_err(|error| EdgeTransportError::Connect(error.to_string()))?;
                    session.record_heartbeat(Instant::now());
                },
            }
        }
    }

    async fn send_task_event(
        &mut self,
        event: TaskEventEnvelope,
    ) -> Result<(), EdgeTransportError> {
        let request_id = event.request_id;
        let task_id = event.task_id;
        let task_event = event.event;
        if let Some(progress) =
            progress_message_from_event(request_id.clone(), task_id.clone(), task_event.clone())
        {
            self.send_json(&progress).await?;
        }
        if let Some(result) = task_result_from_event(request_id, task_id.clone(), task_event) {
            self.task_cancellations.remove(&task_id);
            self.send_json(&result).await?;
        }
        Ok(())
    }

    async fn handle_protocol_frame(&mut self, text: &str) -> Result<(), EdgeTransportError> {
        let frame: serde_json::Value = serde_json::from_str(text)
            .map_err(|error| EdgeTransportError::Serialization(error.to_string()))?;
        match frame_type(&frame)? {
            WsMessageType::Ping => {
                let ping: PingMessage = serde_json::from_str(text)
                    .map_err(|error| EdgeTransportError::Serialization(error.to_string()))?;
                self.send_json(&PongMessage::new(ping.request_id, ping.ts))
                    .await
            }
            WsMessageType::Task => {
                let task: TaskMessage = serde_json::from_str(text)
                    .map_err(|error| EdgeTransportError::Serialization(error.to_string()))?;
                let progress = ProgressMessage::new(
                    task.request_id.clone(),
                    task.task_id.clone(),
                    "queued",
                    0,
                    None,
                );
                self.send_json(&progress).await?;
                let Some(lane) = lane_for_action(&task.action) else {
                    return self
                        .send_json(&unsupported_task_result(
                            task.request_id,
                            task.task_id,
                            task.action,
                        ))
                        .await;
                };
                let spec = TaskSpec {
                    task_id: task.task_id.clone(),
                    lane,
                    deadline: Duration::from_millis(task.deadline_ms.max(1)),
                    heartbeat_interval: Duration::from_millis(task.heartbeat_interval_ms),
                };
                let mut handle = match self.runner.submit(spec, async move {
                    match execute_task(task.action, task.params).await {
                        Ok(data) => Err(TaskError::Succeeded(Box::new(data))),
                        Err(error) => Err(error),
                    }
                }) {
                    Ok(handle) => handle,
                    Err(SubmitError::Busy) => {
                        return self
                            .send_json(&Runner::busy_result(task.request_id, task.task_id))
                            .await;
                    }
                    Err(SubmitError::Closed) => {
                        return Err(EdgeTransportError::Protocol("runner is closed".into()));
                    }
                };
                self.task_cancellations
                    .insert(task.task_id.clone(), handle.cancellation());
                let events_tx = self.task_events_tx.clone();
                let request_id = task.request_id;
                let task_id = task.task_id;
                tokio::spawn(async move {
                    while let Some(event) = handle.recv().await {
                        if events_tx
                            .send(TaskEventEnvelope {
                                request_id: request_id.clone(),
                                task_id: task_id.clone(),
                                event,
                            })
                            .is_err()
                        {
                            break;
                        }
                    }
                });
                Ok(())
            }
            WsMessageType::Control => {
                let control: ControlMessage = serde_json::from_str(text)
                    .map_err(|error| EdgeTransportError::Serialization(error.to_string()))?;
                if let Some(cancellation) = self.task_cancellations.get(&control.task_id) {
                    let _ = cancellation.send(true);
                    Ok(())
                } else {
                    let result = ResultMessage::new(
                        control.request_id.clone(),
                        control.task_id,
                        TaskOutcome::NotExecuted,
                        None,
                        Some(ErrorObject::new(
                            ErrorCode::ETaskUnknown,
                            "task is not running",
                            ErrorSource::EdgeAgent,
                            control.request_id,
                        )),
                    );
                    self.send_json(&result).await
                }
            }
            WsMessageType::ConnectRequest => {
                let request: ConnectRequestMessage = serde_json::from_str(text)
                    .map_err(|error| EdgeTransportError::Serialization(error.to_string()))?;
                let response = ConnectResponseMessage::new(
                    request.request_id.clone(),
                    request.conn_id,
                    false,
                    Some(ErrorObject::new(
                        ErrorCode::EUnavailable,
                        "connection dispatcher is not registered",
                        ErrorSource::EdgeAgent,
                        request.request_id,
                    )),
                );
                self.send_json(&response).await
            }
            _ => Ok(()),
        }
    }
}

async fn execute_task(
    action: String,
    params: serde_json::Value,
) -> Result<serde_json::Value, TaskError> {
    match action.as_str() {
        "tcp_probe" => {
            let host = params
                .get("host")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| TaskError::InvalidParams("tcp_probe requires host".into()))?;
            let port = params
                .get("port")
                .and_then(serde_json::Value::as_u64)
                .ok_or_else(|| TaskError::InvalidParams("tcp_probe requires port".into()))?;
            let port = u16::try_from(port)
                .map_err(|_| TaskError::InvalidParams("tcp_probe port is out of range".into()))?;
            tokio::time::timeout(
                Duration::from_millis(
                    params
                        .get("timeout_ms")
                        .and_then(serde_json::Value::as_u64)
                        .unwrap_or(5_000)
                        .min(60_000),
                ),
                tokio::net::TcpStream::connect((host, port)),
            )
            .await
            .map_err(|_| TaskError::TimedOut)?
            .map_err(|error| TaskError::Failed(format!("tcp_probe failed: {error}")))?;
            Ok(serde_json::json!({"host": host, "port": port, "connected": true}))
        }
        "exec" => execute_local_command(&params).await,
        "ssh_exec" => execute_ssh_command(&params).await,
        "http_request" => execute_http_request(&action, &params).await,
        "crip_scan" | "crip_call" => execute_crip_request(&action, &params).await,
        "serial_exec" => execute_serial_command(&params).await,
        _ => Err(TaskError::InvalidParams(format!(
            "unsupported action {action}"
        ))),
    }
}

async fn execute_local_command(params: &serde_json::Value) -> Result<serde_json::Value, TaskError> {
    let command = params
        .get("command")
        .and_then(serde_json::Value::as_str)
        .filter(|command| !command.trim().is_empty())
        .ok_or_else(|| TaskError::InvalidParams("exec requires command".into()))?;
    let mut process = if params
        .get("shell")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(true)
    {
        let mut process =
            tokio::process::Command::new(if cfg!(windows) { "cmd.exe" } else { "/bin/sh" });
        process
            .arg(if cfg!(windows) { "/C" } else { "-c" })
            .arg(command);
        process
    } else {
        let mut words = split_command_line(command)
            .ok_or_else(|| TaskError::InvalidParams("exec command has invalid quoting".into()))?
            .into_iter();
        let executable = words
            .next()
            .ok_or_else(|| TaskError::InvalidParams("exec command is empty".into()))?;
        let mut process = tokio::process::Command::new(executable);
        process.args(words);
        process
    };
    if let Some(cwd) = params.get("cwd").and_then(serde_json::Value::as_str) {
        process.current_dir(cwd);
    }
    let timeout_ms = params
        .get("timeout_ms")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(30_000)
        .min(600_000);
    if params
        .get("timeout_ms")
        .is_some_and(|value| value.as_u64().is_none())
    {
        return Err(TaskError::InvalidParams(
            "timeout_ms must be an integer".into(),
        ));
    }
    if params
        .get("timeout_ms")
        .is_some_and(|value| value.as_u64() == Some(0))
    {
        return Err(TaskError::InvalidParams(
            "timeout_ms must be greater than zero".into(),
        ));
    }
    let started = Instant::now();
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        process.as_std_mut().process_group(0);
    }
    let mut child = process
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| TaskError::Failed(format!("exec failed: {error}")))?;
    let stdout_pipe = child.stdout.take().expect("stdout pipe is configured");
    let stderr_pipe = child.stderr.take().expect("stderr pipe is configured");
    let stdout_task = tokio::spawn(async move {
        let mut bytes = Vec::new();
        let mut reader = stdout_pipe;
        tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut bytes)
            .await
            .map(|_| bytes)
    });
    let stderr_task = tokio::spawn(async move {
        let mut bytes = Vec::new();
        let mut reader = stderr_pipe;
        tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut bytes)
            .await
            .map(|_| bytes)
    });
    let child_id = child.id();
    let status = match tokio::time::timeout(Duration::from_millis(timeout_ms), child.wait()).await {
        Ok(result) => result.map_err(|error| TaskError::Failed(format!("exec failed: {error}")))?,
        Err(_) => {
            let _ = child.kill().await;
            #[cfg(unix)]
            if let Some(child_id) = child_id {
                let _ = std::process::Command::new("kill")
                    .args(["-KILL", &format!("-{child_id}")])
                    .status();
            }
            let stdout = stdout_task
                .await
                .unwrap_or_else(|_| Ok(Vec::new()))
                .unwrap_or_default();
            let stderr = stderr_task
                .await
                .unwrap_or_else(|_| Ok(Vec::new()))
                .unwrap_or_default();
            let (stdout, stdout_truncated) = truncate_output(&stdout);
            let (stderr, stderr_truncated) = truncate_output(&stderr);
            return Err(TaskError::TimedOutWithData {
                timeout_ms,
                data: Box::new(serde_json::json!({
                    "exit_code": null,
                    "stdout": stdout,
                    "stderr": stderr,
                    "stdout_truncated": stdout_truncated,
                    "stderr_truncated": stderr_truncated,
                    "duration_ms": started.elapsed().as_millis(),
                    "timed_out": true,
                    "timeout_ms": timeout_ms
                })),
            });
        }
    };
    let stdout = stdout_task
        .await
        .unwrap_or_else(|_| Ok(Vec::new()))
        .unwrap_or_default();
    let stderr = stderr_task
        .await
        .unwrap_or_else(|_| Ok(Vec::new()))
        .unwrap_or_default();
    let (stdout, stdout_truncated) = truncate_output(&stdout);
    let (stderr, stderr_truncated) = truncate_output(&stderr);
    Ok(
        serde_json::json!({"exit_code": status.code(), "stdout": stdout, "stderr": stderr, "stdout_truncated": stdout_truncated, "stderr_truncated": stderr_truncated, "duration_ms": started.elapsed().as_millis(), "timed_out": false}),
    )
}

fn truncate_output(bytes: &[u8]) -> (String, bool) {
    let truncated = bytes.len() > 65_536;
    let end = bytes.len().min(65_536);
    (
        String::from_utf8_lossy(&bytes[..end]).into_owned(),
        truncated,
    )
}

fn split_command_line(command: &str) -> Option<Vec<String>> {
    let mut words = Vec::new();
    let mut current = String::new();
    let mut quote = None;
    let mut escaped = false;
    for character in command.chars() {
        if escaped {
            current.push(character);
            escaped = false;
            continue;
        }
        if character == '\\' && quote != Some('\\') {
            escaped = true;
            continue;
        }
        if let Some(active) = quote {
            if character == active {
                quote = None;
            } else {
                current.push(character);
            }
        } else if character == '\'' || character == '"' {
            quote = Some(character);
        } else if character.is_whitespace() {
            if !current.is_empty() {
                words.push(std::mem::take(&mut current));
            }
        } else {
            current.push(character);
        }
    }
    if escaped || quote.is_some() {
        return None;
    }
    if !current.is_empty() {
        words.push(current);
    }
    Some(words)
}

async fn execute_ssh_command(params: &serde_json::Value) -> Result<serde_json::Value, TaskError> {
    let host = params
        .get("host")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| TaskError::InvalidParams("ssh_exec requires host".into()))?;
    if host.contains("@") || host.contains("/") || host.contains("://") {
        return Err(TaskError::InvalidParams(
            "ssh_exec host must be a hostname or IP".into(),
        ));
    }
    let username = params
        .get("username")
        .or_else(|| params.get("user"))
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| TaskError::InvalidParams("ssh_exec requires username".into()))?;
    let command = params
        .get("command")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| TaskError::InvalidParams("ssh_exec requires command".into()))?;
    let port = params
        .get("port")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(22);
    if port == 0 || port > u16::MAX as u64 {
        return Err(TaskError::InvalidParams(
            "ssh_exec port must be between 1 and 65535".into(),
        ));
    }
    if params.get("password").is_some()
        && params
            .get("auth")
            .and_then(|auth| auth.get("password"))
            .is_some()
    {
        return Err(TaskError::InvalidParams(
            "ssh_exec password was specified twice".into(),
        ));
    }
    let port = u16::try_from(port)
        .map_err(|_| TaskError::InvalidParams("ssh_exec port is out of range".into()))?;
    let timeout_ms = params
        .get("timeout_ms")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(30_000)
        .min(600_000);
    let started = Instant::now();
    let password = params
        .get("password")
        .or_else(|| params.get("auth").and_then(|auth| auth.get("password")))
        .and_then(serde_json::Value::as_str);
    let private_key = params
        .get("auth")
        .and_then(|auth| auth.get("private_key_path"))
        .and_then(serde_json::Value::as_str);
    if password.is_some() && private_key.is_some() {
        return Err(TaskError::InvalidParams(
            "ssh_exec password and private_key_path are mutually exclusive".into(),
        ));
    }
    let ssh_binary = std::env::var("COGLINK_SSH_BIN").unwrap_or_else(|_| "ssh".into());
    let mut ssh_process = if password.is_some() {
        let mut process = tokio::process::Command::new(
            std::env::var("COGLINK_SSHPASS_BIN").unwrap_or_else(|_| "sshpass".into()),
        );
        process.args(["-e", &ssh_binary]);
        if let Some(password) = password {
            process.env("SSHPASS", password);
        }
        process
    } else {
        tokio::process::Command::new(ssh_binary)
    };
    if let Some(key) = private_key {
        ssh_process.args(["-i", key]);
    }
    if let Some(known_hosts) = params
        .get("known_hosts")
        .and_then(serde_json::Value::as_str)
    {
        ssh_process.args([
            "-o",
            &format!("UserKnownHostsFile={known_hosts}"),
            "-o",
            "StrictHostKeyChecking=yes",
        ]);
    }
    ssh_process
        .args([
            "-o",
            "BatchMode=yes",
            "-p",
            &port.to_string(),
            &format!("{username}@{host}"),
            command,
        ])
        .stdin(Stdio::null());
    let output = tokio::time::timeout(Duration::from_millis(timeout_ms), ssh_process.output())
        .await
        .map_err(|_| TaskError::TimedOutWith(timeout_ms))?
        .map_err(|error| TaskError::Failed(format!("ssh_exec failed: {error}")))?;
    Ok(serde_json::json!({
        "exit_code": output.status.code(),
        "stdout": String::from_utf8_lossy(&output.stdout),
        "stderr": String::from_utf8_lossy(&output.stderr),
        "duration_ms": started.elapsed().as_millis(),
        "timed_out": false,
        "details": {"engine": "openssh", "password_channel": {"kind": if password.is_some() { "sshpass" } else { "none" }}}
    }))
}

async fn execute_crip_request(
    action: &str,
    params: &serde_json::Value,
) -> Result<serde_json::Value, TaskError> {
    let base = params
        .get("base_url")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| TaskError::InvalidParams("CRIP requires base_url".into()))?
        .trim_end_matches('/');
    let username = params
        .get("username")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| TaskError::InvalidParams("CRIP requires username".into()))?;
    let password = params
        .get("password")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| TaskError::InvalidParams("CRIP requires password".into()))?;
    let op = params.get("op").and_then(serde_json::Value::as_str);
    if action == "crip_call"
        && !matches!(op, Some("call" | "login" | "threshold" | "batch" | "flow"))
    {
        return Err(TaskError::InvalidParams(
            "crip_call requires a valid op".into(),
        ));
    }
    if matches!(op, Some("flow" | "threshold")) {
        return Err(TaskError::InvalidParams(format!(
            "crip_call op={} is not implemented",
            op.unwrap_or_default()
        )));
    }
    let call_method = params
        .get("method")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("GET")
        .to_ascii_uppercase();
    let call_path = params.get("path").and_then(serde_json::Value::as_str);
    if action == "crip_scan"
        && let Some(include) = params.get("include")
    {
        let Some(items) = include.as_array() else {
            return Err(TaskError::InvalidParams(
                "CRIP include must be an array".into(),
            ));
        };
        if items
            .iter()
            .any(|item| !matches!(item.as_str(), Some("menu" | "routes" | "apis")))
        {
            return Err(TaskError::InvalidParams(
                "CRIP include contains an unknown section".into(),
            ));
        }
    }
    validate_crip_query(params.get("query"))?;
    let call_risk = if op == Some("call") {
        Some(validate_crip_operation(
            params,
            &call_method,
            call_path.unwrap_or("/"),
            false,
        )?)
    } else {
        None
    };
    if op == Some("call") {
        let fields = unverified_fields(params);
        if call_method != "GET"
            && !fields.is_empty()
            && params
                .get("acknowledge_unverified")
                .and_then(serde_json::Value::as_bool)
                != Some(true)
            && !(call_risk == Some("R2") && params.get("confirm_token").is_some())
        {
            return Err(TaskError::InvalidParams(format!(
                "crip_call 参数非法：未验证字段需要 acknowledge_unverified=true：{}",
                fields.join(", ")
            )));
        }
    }
    if op == Some("batch") {
        let items = params
            .get("items")
            .and_then(serde_json::Value::as_array)
            .ok_or_else(|| TaskError::InvalidParams("crip_call batch requires items".into()))?;
        if items.is_empty() || items.len() > 20 {
            return Err(TaskError::InvalidParams(
                "CRIP batch items must contain 1 to 20 entries".into(),
            ));
        }
        for (index, item) in items.iter().enumerate() {
            if item.get("target").is_some() {
                return Err(TaskError::InvalidParams(
                    "CRIP batch items cannot set target".into(),
                ));
            }
            if item
                .get("op")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|value| value != "call" && value != "threshold")
            {
                return Err(TaskError::InvalidParams(
                    "CRIP batch item op must be call or threshold".into(),
                ));
            }
            validate_crip_query(item.get("query").or_else(|| params.get("query")))?;
            let method = item
                .get("method")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("GET")
                .to_ascii_uppercase();
            let path = item
                .get("path")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| TaskError::InvalidParams("CRIP batch item requires path".into()))?;
            validate_crip_operation(params, &method, path, true)?;
            let fields = unverified_fields(item);
            if method != "GET"
                && !fields.is_empty()
                && item
                    .get("acknowledge_unverified")
                    .and_then(serde_json::Value::as_bool)
                    != Some(true)
            {
                return Err(TaskError::InvalidParams(format!(
                    "crip_call 参数非法：批量第 {} 条 item 含未验证字段，需要 item 级 acknowledge_unverified=true：{}",
                    index + 1,
                    fields.join(", ")
                )));
            }
        }
    }
    let timeout_ms = params
        .get("timeout_ms")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(30_000)
        .min(120_000);
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::limited(5))
        .build()
        .map_err(|error| TaskError::Failed(format!("CRIP client failed: {error}")))?;
    let public_path = "/um/get_public_key";
    let user_agent = format!("coglink-edge/1.0 ({action})");
    let mut fingerprint =
        Hmac::<Sha256>::new_from_slice(b"7E#2p9!kLmNqR$sT&vWxYz@2024").expect("valid HMAC key");
    fingerprint.update(user_agent.as_bytes());
    let fingerprint = hex::encode(fingerprint.finalize().into_bytes());
    let public = client
        .get(format!("{base}{public_path}"))
        .timeout(Duration::from_millis(timeout_ms))
        .header("User-Agent", &user_agent)
        .header("X-Fingerprint", &fingerprint)
        .send()
        .await
        .map_err(|error| TaskError::Failed(format!("CRIP public key request failed: {error}")))?;
    let public_body: serde_json::Value = public.json().await.unwrap_or_default();
    let public_key = public_body
        .get("data")
        .and_then(serde_json::Value::as_str)
        .or_else(|| {
            public_body
                .get("public_key")
                .and_then(serde_json::Value::as_str)
        })
        .unwrap_or_default();
    let encrypted_password = sm2_encrypt_password(public_key, password)?;
    let login_path = "/um/user/login";
    let login = client
        .post(format!("{base}{login_path}"))
        .timeout(Duration::from_millis(timeout_ms))
        .header("User-Agent", &user_agent)
        .json(&serde_json::json!({"username": username, "password": encrypted_password}))
        .send()
        .await
        .map_err(|error| TaskError::Failed(format!("CRIP login failed: {error}")))?;
    let login_status = login.status().as_u16();
    let login_body: serde_json::Value = login.json().await.unwrap_or_default();
    let login_error_code = login_body
        .get("errorCode")
        .or_else(|| {
            login_body
                .get("data")
                .and_then(|value| value.get("errorCode"))
        })
        .and_then(serde_json::Value::as_i64);
    if login_status == 401 || login_error_code.is_some_and(|code| code != 0) {
        return Err(TaskError::AuthUnauthorized {
            message: login_body
                .get("message")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("CRIP authentication failed")
                .into(),
            details: Box::new(serde_json::json!({
                "status": login_status,
                "error_code": login_error_code,
                "error_msg": login_body.get("message").cloned().unwrap_or(serde_json::Value::Null)
            })),
            data: Some(Box::new(serde_json::json!({
                "op": op.unwrap_or("call"),
                "authenticated": false,
                "executed_on": params.get("target").and_then(serde_json::Value::as_str).unwrap_or("edge"),
                "target_reason": "explicit"
            }))),
        });
    }
    let token = login_body
        .get("user_token")
        .or_else(|| login_body.get("token"))
        .or_else(|| login_body.get("data").and_then(|value| value.get("token")))
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| TaskError::Failed("CRIP login response did not contain a token".into()))?;
    if op == Some("login") {
        return Ok(serde_json::json!({
            "op": "login",
            "authenticated": true,
            "executed_on": params.get("target").and_then(serde_json::Value::as_str).unwrap_or("edge"),
            "target_reason": "explicit",
            "user_id": login_body.get("user_id").or_else(|| login_body.get("data").and_then(|value| value.get("user_id"))).cloned().unwrap_or(serde_json::Value::Null),
            "expires_in": login_body.get("expires_in").cloned().unwrap_or(serde_json::Value::Null)
        }));
    }
    if call_risk == Some("R2") {
        let supplied = params
            .get("confirm_token")
            .and_then(serde_json::Value::as_str);
        let unverified_fields = unverified_fields(params);
        if supplied.is_none() {
            let token = confirmation_token(params);
            let body = params
                .get("body")
                .cloned()
                .unwrap_or_else(|| serde_json::json!({}));
            let mut impact = vec![format!(
                "将执行 {} {}",
                call_method,
                call_path.unwrap_or("/")
            )];
            if let Some(body_object) = body.as_object()
                && !body_object.is_empty()
            {
                impact.push(format!("将写入 {} 个字段：{}", body_object.len(), {
                    let mut keys = body_object.keys().cloned().collect::<Vec<_>>();
                    keys.sort();
                    keys.join(", ")
                }));
            }
            impact.push(format!(
                "执行位置：{}",
                params
                    .get("target")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("edge")
            ));
            return Ok(serde_json::json!({
                "op": "call",
                "authenticated": true,
                "executed_on": params.get("target").and_then(serde_json::Value::as_str).unwrap_or("edge"),
                "target_reason": "explicit",
                "risk_level": "R2",
                "plan": {
                    "method": call_method,
                    "path": call_path.unwrap_or("/"),
                    "body": body,
                    "before": null,
                    "before_source": "unavailable",
                    "before_read_at": rfc3339_now(),
                    "impact": impact,
                    "unverified_fields": unverified_fields,
                    "before_source_detail": {"path": call_path.unwrap_or("/"), "reason": "no_reader"},
                },
                "confirm_token": token
            }));
        }
        if params.get("confirmed").and_then(serde_json::Value::as_bool) != Some(true)
            || supplied.is_none_or(|token| !valid_confirmation_token(params, token))
            || used_confirmation_tokens()
                .lock()
                .expect("confirmation lock")
                .contains(supplied.unwrap_or_default())
        {
            return Err(TaskError::InvalidParams(
                "CRIP confirm_token is invalid or already used".into(),
            ));
        }
        used_confirmation_tokens()
            .lock()
            .expect("confirmation lock")
            .insert(supplied.unwrap_or_default().to_owned());
    }
    if action == "crip_scan" {
        let scan_paths = [
            "/mc/install_app_config",
            "/app/main-app/",
            "/app/main-app/user/login",
            "/app/main-app/static/js/app.js",
        ];
        let scan_started = Instant::now();
        let mut responses = Vec::new();
        for scan_path in scan_paths {
            let response = client
                .get(format!("{base}{scan_path}"))
                .bearer_auth(token)
                .header("User-Agent", &user_agent)
                .timeout(Duration::from_millis(timeout_ms))
                .send()
                .await
                .map_err(|error| TaskError::Failed(format!("CRIP scan failed: {error}")))?;
            if response.status().as_u16() == 401 {
                return Err(TaskError::AuthUnauthorized {
                    message: "CRIP scan unauthorized".into(),
                    details: Box::new(
                        serde_json::json!({"status": 401, "error_code": 401, "error_msg": "unauthorized"}),
                    ),
                    data: Some(Box::new(
                        serde_json::json!({"op": "scan", "authenticated": false, "executed_on": "edge", "target_reason": "explicit"}),
                    )),
                });
            }
            responses.push((scan_path, response.text().await.unwrap_or_default()));
        }
        let app_config = responses
            .first()
            .map(|(_, body)| body.clone())
            .unwrap_or_default();
        let mut dynamic_javascript = String::new();
        if let Ok(registry) = serde_json::from_str::<serde_json::Value>(&app_config) {
            let app_names = registry
                .get("register")
                .and_then(serde_json::Value::as_object)
                .map(|apps| apps.keys().cloned().collect::<Vec<_>>())
                .unwrap_or_default();
            for app in app_names {
                let app_path = format!("/app/{app}/");
                let response = client
                    .get(format!("{base}{app_path}"))
                    .bearer_auth(token)
                    .header("User-Agent", &user_agent)
                    .timeout(Duration::from_millis(timeout_ms))
                    .send()
                    .await
                    .map_err(|error| TaskError::Failed(format!("CRIP scan failed: {error}")))?;
                if response.status().as_u16() == 401 {
                    return Err(TaskError::AuthUnauthorized {
                        message: "CRIP scan unauthorized".into(),
                        details: Box::new(
                            serde_json::json!({"status": 401, "error_code": 401, "error_msg": "unauthorized"}),
                        ),
                        data: Some(Box::new(
                            serde_json::json!({"op": "scan", "authenticated": false, "executed_on": "edge", "target_reason": "explicit"}),
                        )),
                    });
                }
                let html = response.text().await.unwrap_or_default();
                responses.push(("dynamic", format!("{app_path}{html}")));
                for script in extract_script_paths(&html) {
                    let response = client
                        .get(format!("{base}{script}"))
                        .bearer_auth(token)
                        .header("User-Agent", &user_agent)
                        .timeout(Duration::from_millis(timeout_ms))
                        .send()
                        .await
                        .map_err(|error| TaskError::Failed(format!("CRIP scan failed: {error}")))?;
                    if response.status().as_u16() == 401 {
                        return Err(TaskError::AuthUnauthorized {
                            message: "CRIP scan unauthorized".into(),
                            details: Box::new(
                                serde_json::json!({"status": 401, "error_code": 401, "error_msg": "unauthorized"}),
                            ),
                            data: Some(Box::new(
                                serde_json::json!({"op": "scan", "authenticated": false, "executed_on": "edge", "target_reason": "explicit"}),
                            )),
                        });
                    }
                    let body = response.text().await.unwrap_or_default();
                    dynamic_javascript.push_str(&body);
                    responses.push(("dynamic-js", body));
                }
            }
        }
        let login_html = responses
            .iter()
            .find(|(path, _)| *path == "/app/main-app/user/login")
            .map(|(_, body)| body.clone())
            .unwrap_or_default();
        for script in extract_script_paths(&login_html) {
            let response = client
                .get(format!("{base}{script}"))
                .bearer_auth(token)
                .header("User-Agent", &user_agent)
                .timeout(Duration::from_millis(timeout_ms))
                .send()
                .await
                .map_err(|error| TaskError::Failed(format!("CRIP scan failed: {error}")))?;
            if response.status().as_u16() == 401 {
                return Err(TaskError::AuthUnauthorized {
                    message: "CRIP scan unauthorized".into(),
                    details: Box::new(
                        serde_json::json!({"status": 401, "error_code": 401, "error_msg": "unauthorized"}),
                    ),
                    data: Some(Box::new(
                        serde_json::json!({"op": "scan", "authenticated": false, "executed_on": "edge", "target_reason": "explicit"}),
                    )),
                });
            }
            let body = response.text().await.unwrap_or_default();
            dynamic_javascript.push_str(&body);
            responses.push(("login-js", body));
        }
        let html = responses
            .iter()
            .find(|(path, _)| *path == "/app/main-app/")
            .map(|(_, body)| body.as_str())
            .unwrap_or_default();
        let mut javascript = responses
            .iter()
            .find(|(path, _)| *path == "/app/main-app/static/js/app.js")
            .map(|(_, body)| body.to_owned())
            .unwrap_or_default();
        javascript.push_str(&dynamic_javascript);
        let (apps, mut routes_detail) = parse_crip_registry(&app_config);
        let (_, menu_routes) = parse_crip_registry(&app_config);
        if let Ok(registry) = serde_json::from_str::<serde_json::Value>(&app_config)
            && let Some(register) = registry
                .get("register")
                .and_then(serde_json::Value::as_object)
        {
            for app in register.keys() {
                routes_detail.push(serde_json::json!({"path": format!("/app/{app}/")}));
            }
        }
        let (js_routes, apis_detail) = parse_crip_javascript(&javascript);
        let include_menu = params
            .get("include")
            .and_then(serde_json::Value::as_array)
            .map(|items| items.iter().any(|item| item.as_str() == Some("menu")))
            .unwrap_or(true);
        let include_routes = params
            .get("include")
            .and_then(serde_json::Value::as_array)
            .map(|items| items.iter().any(|item| item.as_str() == Some("routes")))
            .unwrap_or(true);
        let include_apis = params
            .get("include")
            .and_then(serde_json::Value::as_array)
            .map(|items| items.iter().any(|item| item.as_str() == Some("apis")))
            .unwrap_or(true);
        if !include_routes {
            routes_detail.clear();
        }
        if include_menu && !include_routes {
            routes_detail = menu_routes;
        } else if !include_menu && include_routes {
            routes_detail.retain(|route| {
                route
                    .get("path")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|path| {
                        !menu_routes.iter().any(|menu| {
                            menu.get("path") == Some(&serde_json::Value::String(path.to_owned()))
                        })
                    })
            });
        }
        if !include_menu && !include_routes {
            routes_detail.clear();
        }
        if include_routes {
            routes_detail.extend(js_routes);
        }
        routes_detail
            .sort_by(|left, right| left["path"].to_string().cmp(&right["path"].to_string()));
        routes_detail.dedup_by(|left, right| left.get("path") == right.get("path"));
        return Ok(serde_json::json!({
            "op": "scan",
            "executed_on": params.get("target").and_then(serde_json::Value::as_str).unwrap_or("edge"),
            "target_reason": "explicit",
            "apps": apps,
            "routes": if include_routes { routes_detail.len() } else { 0 },
            "routes_detail": routes_detail,
            "apis": if include_apis { apis_detail.len() } else { 0 },
            "apis_detail": if include_apis { apis_detail } else { Vec::new() },
            "truncated": false,
            "registry_error": app_config.is_empty(),
            "login_page_error": html.is_empty(),
            "platform_error_codes": [],
            "skipped_over_limit": 0,
            "skipped_fetch_error": 0,
            "duration_ms": scan_started.elapsed().as_millis()
        }));
    }
    if op == Some("batch") {
        let items = params
            .get("items")
            .and_then(serde_json::Value::as_array)
            .ok_or_else(|| TaskError::InvalidParams("crip_call batch requires items".into()))?;
        let mut executed = Vec::new();
        for (index, item) in items.iter().enumerate() {
            let path = item
                .get("path")
                .and_then(serde_json::Value::as_str)
                .filter(|value| value.starts_with('/'))
                .ok_or_else(|| {
                    TaskError::InvalidParams("crip_call batch item requires path".into())
                })?;
            let method = item
                .get("method")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("GET")
                .to_ascii_uppercase()
                .parse::<reqwest::Method>()
                .map_err(|error| {
                    TaskError::InvalidParams(format!("CRIP invalid batch method: {error}"))
                })?;
            let mut request = client
                .request(method, format!("{base}{path}"))
                .bearer_auth(token)
                .header("User-Agent", &user_agent)
                .timeout(Duration::from_millis(timeout_ms));
            if let Some(body) = item.get("body") {
                request = request.json(body);
            }
            if let Some(query) = item
                .get("query")
                .or_else(|| params.get("query"))
                .and_then(serde_json::Value::as_object)
            {
                request = request.query(query);
            }
            let response = match request.send().await {
                Ok(response) => response,
                Err(error) => {
                    let message = if error.is_timeout() {
                        "请求超时"
                    } else {
                        "无法连接平台"
                    };
                    return Err(batch_failed_error(
                        executed,
                        index,
                        "E_TASK_FAILED",
                        message,
                    ));
                }
            };
            let status = response.status();
            if !status.is_success() {
                let text = response.text().await.unwrap_or_default();
                let payload: serde_json::Value =
                    serde_json::from_str(&text).unwrap_or(serde_json::Value::Null);
                let code = batch_error_code(&payload);
                return Err(batch_failed_error(
                    executed,
                    index,
                    code,
                    &format!("HTTP {}", status.as_u16()),
                ));
            }
            executed.push(serde_json::json!({
                "index": index,
                "ok": true,
                "code": "OK",
                "message": format!("HTTP {}", status.as_u16())
            }));
        }
        return Ok(
            serde_json::json!({"op": "batch", "authenticated": true, "executed_on": params.get("target").and_then(serde_json::Value::as_str).unwrap_or("edge"), "target_reason": "explicit", "count": executed.len(), "executed": executed.len(), "succeeded": true, "items": executed}),
        );
    }
    let path = params
        .get("path")
        .and_then(serde_json::Value::as_str)
        .filter(|value| value.starts_with('/'))
        .unwrap_or(if action == "crip_scan" {
            "/api/routes"
        } else {
            "/"
        });
    let method = params
        .get("method")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("GET")
        .to_ascii_uppercase()
        .parse::<reqwest::Method>()
        .map_err(|error| TaskError::InvalidParams(format!("CRIP invalid method: {error}")))?;
    let started = Instant::now();
    let mut request = client
        .request(method, format!("{base}{path}"))
        .bearer_auth(token)
        .timeout(Duration::from_millis(timeout_ms))
        .header("User-Agent", &user_agent);
    if let Some(body) = params.get("body") {
        request = request.json(body);
    }
    if let Some(query) = params.get("query").and_then(serde_json::Value::as_object) {
        request = request.query(query);
    }
    let response = request
        .send()
        .await
        .map_err(|error| TaskError::Failed(format!("CRIP call failed: {error}")))?;
    let status = response.status().as_u16();
    let headers = response
        .headers()
        .iter()
        .map(|(name, value)| {
            (
                name.to_string(),
                serde_json::Value::String(value.to_str().unwrap_or_default().to_owned()),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    let body = response.text().await.unwrap_or_default();
    let r2_after = if call_risk == Some("R2") {
        let response = client
            .get(format!("{base}{path}"))
            .bearer_auth(token)
            .header("User-Agent", &user_agent)
            .query(&[("page_size", "200")])
            .timeout(Duration::from_millis(timeout_ms))
            .send()
            .await
            .map_err(|error| {
                TaskError::Failed(format!("CRIP confirmation readback failed: {error}"))
            })?;
        let text = response.text().await.unwrap_or_default();
        Some(
            serde_json::from_str::<serde_json::Value>(&text)
                .unwrap_or(serde_json::Value::String(text)),
        )
    } else {
        None
    };
    let mut result = serde_json::json!({"op": if action == "crip_scan" { "scan" } else { op.unwrap_or("call") }, "authenticated": true, "executed_on": params.get("target").and_then(serde_json::Value::as_str).unwrap_or("edge"), "target_reason": "explicit", "risk_level": call_risk.unwrap_or("R0"), "status": status, "headers": headers, "body": body, "body_truncated": false, "duration_ms": started.elapsed().as_millis()});
    if call_risk == Some("R2") {
        let token = params
            .get("confirm_token")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        result["before"] = serde_json::Value::Null;
        result["after"] = r2_after.unwrap_or(serde_json::Value::Null);
        result["before_source"] = serde_json::Value::String("unavailable".into());
        result["before_source_detail"] = serde_json::json!({"path": path, "reason": "no_reader"});
        result["verified"] = serde_json::Value::Null;
        result["verify_reason"] = serde_json::Value::String("no_readback_path".into());
        result["verify_hint"] =
            serde_json::Value::String("该写路径未收录回读接口，必须人工核对写入结果".into());
        result["unverified_fields"] = serde_json::json!([]);
        result["confirmation"] = serde_json::json!({
            "token_sha256_prefix": confirmation_token_prefix(token),
            "issued_at": confirmation_issued_at(token).map(rfc3339_from_secs),
            "used_at": rfc3339_now()
        });
    }
    if action == "crip_scan" {
        result["apps"] = public_body
            .get("apps")
            .cloned()
            .unwrap_or_else(|| serde_json::json!([]));
        result["routes"] = public_body
            .get("routes")
            .cloned()
            .unwrap_or_else(|| serde_json::json!([]));
    }
    Ok(result)
}

fn parse_crip_registry(body: &str) -> (usize, Vec<serde_json::Value>) {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(body) else {
        return (0, Vec::new());
    };
    let apps = value
        .get("register")
        .and_then(serde_json::Value::as_object)
        .map_or(0, serde_json::Map::len);
    let mut routes = Vec::new();
    fn walk(value: &serde_json::Value, routes: &mut Vec<serde_json::Value>) {
        match value {
            serde_json::Value::Object(object) => {
                if let Some(path) = object
                    .get("path")
                    .or_else(|| object.get("fullPath"))
                    .and_then(serde_json::Value::as_str)
                    .filter(|path| !path.is_empty())
                {
                    routes.push(serde_json::json!({
                        "path": path,
                        "title": object.get("title").and_then(serde_json::Value::as_str)
                    }));
                }
                for child in object.values() {
                    walk(child, routes);
                }
            }
            serde_json::Value::Array(items) => {
                for item in items {
                    walk(item, routes);
                }
            }
            _ => {}
        }
    }
    walk(
        value.get("menu").unwrap_or(&serde_json::Value::Null),
        &mut routes,
    );
    routes.sort_by_key(|route| route["path"].to_string());
    routes.dedup_by(|left, right| left["path"] == right["path"]);
    (apps, routes)
}

fn quoted_values_after(source: &str, key: &str) -> Vec<String> {
    let mut values = Vec::new();
    let mut offset = 0;
    while let Some(relative) = source[offset..].find(key) {
        let start = offset + relative + key.len();
        let rest = &source[start..];
        let Some(quote) = rest.find(['\"', '\'']) else {
            break;
        };
        let quote_char = rest.as_bytes()[quote] as char;
        let tail = &rest[quote + 1..];
        let Some(end) = tail.find(quote_char) else {
            break;
        };
        values.push(tail[..end].to_owned());
        offset = start + quote + 1 + end;
    }
    values
}

fn extract_script_paths(html: &str) -> Vec<String> {
    html.split("<script")
        .filter_map(|part| {
            let source = part.find("src=")?;
            let rest = &part[source + 4..];
            let quote = rest.chars().next()?;
            let end = rest[1..].find(quote)? + 1;
            Some(rest[1..end].to_owned())
        })
        .filter(|path| path.starts_with('/'))
        .collect()
}

fn parse_crip_javascript(source: &str) -> (Vec<serde_json::Value>, Vec<serde_json::Value>) {
    let mut route_values = quoted_values_after(source, "path:");
    route_values.extend(quoted_values_after(source, "\"path\":"));
    let routes = route_values
        .into_iter()
        .filter(|path| path.starts_with('/') && !path.contains('.') && !path.contains(' '))
        .map(|path| serde_json::json!({"path": path}))
        .collect::<Vec<_>>();
    let mut apis = Vec::new();
    let mut url_values = quoted_values_after(source, "url:");
    url_values.extend(quoted_values_after(source, "\"url\":"));
    for url in url_values {
        if !url.starts_with('/') || url.contains(' ') {
            continue;
        }
        let index = source
            .find(&format!("url: \"{url}\""))
            .or_else(|| source.find(&format!("\"url\":\"{url}\"")))
            .or_else(|| source.find(&format!("url:\"{url}\"")));
        let Some(index) = index else { continue };
        let start = index.saturating_sub(400);
        let nearby = &source[start..(index + url.len() + 200).min(source.len())];
        let base = quoted_values_after(nearby, "baseURL:")
            .into_iter()
            .next()
            .or_else(|| {
                quoted_values_after(nearby, "\"baseURL\":")
                    .into_iter()
                    .next()
            });
        let Some(base) = base else { continue };
        let method = quoted_values_after(nearby, "method:")
            .into_iter()
            .next()
            .unwrap_or_default()
            .to_ascii_uppercase();
        apis.push(serde_json::json!({"endpoint": format!("{}{}", base.trim_end_matches('/'), url), "method": method}));
    }
    apis.sort_by_key(|api| api["endpoint"].to_string());
    apis.dedup_by(|left, right| left["endpoint"] == right["endpoint"]);
    (routes, apis)
}

fn sm2_encrypt_password(public_key: &str, password: &str) -> Result<String, TaskError> {
    let bytes = hex::decode(public_key.trim_start_matches("0x"))
        .or_else(|_| STANDARD.decode(public_key))
        .map_err(|_| TaskError::Failed("CRIP public key is not valid SEC1 data".into()))?;
    let public_key = PublicKey::from_sec1_bytes(&bytes)
        .map_err(|_| TaskError::Failed("CRIP public key is not a valid SM2 key".into()))?;
    let encrypted = EncryptingKey::new(public_key)
        .encrypt(&mut SysRng, password.as_bytes())
        .map_err(|_| TaskError::Failed("CRIP SM2 password encryption failed".into()))?;
    let encrypted = encrypted.strip_prefix(&[0x04]).unwrap_or(&encrypted);
    Ok(STANDARD.encode(encrypted))
}

fn validate_crip_path(path: &str) -> Result<(), TaskError> {
    if !path.starts_with('/')
        || path.starts_with("//")
        || path.contains("..")
        || path.contains("://")
    {
        return Err(TaskError::InvalidParams("CRIP path is invalid".into()));
    }
    Ok(())
}

fn crip_risk(method: &str, path: &str) -> &'static str {
    if method == "GET"
        || (method == "POST"
            && matches!(
                path,
                "/cb/log/search"
                    | "/cb/log/list"
                    | "/usm/camera/list"
                    | "/usm/v1/camera/list"
                    | "/usm/camera/check_cameras_exists"
                    | "/vam/stream/job/allocations/list"
                    | "/am/algorithm/library/list"
                    | "/am/algorithm/installed/list"
                    | "/am/app/installed/list"
            ))
    {
        return "R0";
    }
    if method == "DELETE"
        || [
            "/delete", "/remove", "/purge", "/batch", "/install", "/package", "/publish",
            "/job/run", "/start", "/stop",
        ]
        .iter()
        .any(|marker| path.contains(marker))
    {
        return "R2";
    }
    if matches!(method, "POST" | "PUT" | "PATCH") {
        "R1"
    } else {
        "R2"
    }
}

fn validate_crip_operation(
    params: &serde_json::Value,
    method: &str,
    path: &str,
    batch: bool,
) -> Result<&'static str, TaskError> {
    validate_crip_path(path)?;
    let risk = crip_risk(method, path);
    if batch && params.get("confirmed").and_then(serde_json::Value::as_bool) != Some(true) {
        return Err(TaskError::InvalidParams(
            "CRIP batch requires confirmed=true".into(),
        ));
    }
    if method != "GET"
        && params
            .get("target")
            .and_then(serde_json::Value::as_str)
            .is_none()
    {
        return Err(TaskError::InvalidParams(
            "CRIP write operation requires target".into(),
        ));
    }
    if let Some(target) = params.get("target").and_then(serde_json::Value::as_str)
        && !matches!(target, "edge" | "client")
    {
        return Err(TaskError::InvalidParams(
            "CRIP target must be edge or client".into(),
        ));
    }
    if risk == "R1" && params.get("confirmed").and_then(serde_json::Value::as_bool) != Some(true) {
        return Err(TaskError::InvalidParams(
            "CRIP R1 operation requires confirmed=true".into(),
        ));
    }
    if risk != "R2" && params.get("confirm_token").is_some() {
        return Err(TaskError::InvalidParams(
            "CRIP confirm_token is only valid for R2 operations".into(),
        ));
    }
    if risk == "R2" && batch {
        return Err(TaskError::InvalidParams(
            "CRIP batch does not allow R2 operations".into(),
        ));
    }
    Ok(risk)
}

fn confirmation_token(params: &serde_json::Value) -> String {
    let canonical = canonical_crip_params(params);
    let issued_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let nonce = Uuid::new_v4().simple().to_string();
    let material = format!(
        "{}|{issued_at}|{nonce}",
        serde_json::to_string(&canonical).unwrap_or_default()
    );
    let mut mac =
        Hmac::<Sha256>::new_from_slice(confirmation_secret().as_bytes()).expect("valid HMAC key");
    mac.update(material.as_bytes());
    format!(
        "{issued_at}:{nonce}:{}",
        hex::encode(mac.finalize().into_bytes())
    )
}

fn confirmation_secret() -> &'static String {
    static SECRET: OnceLock<String> = OnceLock::new();
    SECRET.get_or_init(|| Uuid::new_v4().to_string())
}

fn valid_confirmation_token(params: &serde_json::Value, token: &str) -> bool {
    let mut parts = token.splitn(3, ':');
    let Some(timestamp) = parts.next().and_then(|value| value.parse::<u64>().ok()) else {
        return false;
    };
    let Some(nonce) = parts.next().filter(|value| !value.is_empty()) else {
        return false;
    };
    let Some(signature) = parts.next() else {
        return false;
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    if timestamp > now || now.saturating_sub(timestamp) > 600_000 {
        return false;
    }
    let canonical = canonical_crip_params(params);
    let material = format!(
        "{}|{timestamp}|{nonce}",
        serde_json::to_string(&canonical).unwrap_or_default()
    );
    let mut mac =
        Hmac::<Sha256>::new_from_slice(confirmation_secret().as_bytes()).expect("valid HMAC key");
    mac.update(material.as_bytes());
    hex::encode(mac.finalize().into_bytes()) == signature
}

fn canonical_crip_value(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(object) => {
            let mut sorted = serde_json::Map::new();
            let mut keys = object.keys().collect::<Vec<_>>();
            keys.sort();
            for key in keys {
                sorted.insert(key.clone(), canonical_crip_value(&object[key]));
            }
            serde_json::Value::Object(sorted)
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.iter().map(canonical_crip_value).collect())
        }
        value => value.clone(),
    }
}

fn canonical_crip_params(params: &serde_json::Value) -> serde_json::Value {
    let serde_json::Value::Object(object) = params else {
        return canonical_crip_value(params);
    };
    let mut sorted = serde_json::Map::new();
    let mut keys = object.keys().collect::<Vec<_>>();
    keys.sort();
    for key in keys {
        if matches!(key.as_str(), "confirm_token" | "confirmed") {
            continue;
        }
        sorted.insert(key.clone(), canonical_crip_value(&object[key]));
    }
    serde_json::Value::Object(sorted)
}

fn unverified_fields(params: &serde_json::Value) -> Vec<String> {
    let mut fields = params
        .get("body")
        .and_then(serde_json::Value::as_object)
        .map(|body| {
            body.keys()
                .filter(|key| matches!(key.as_str(), "camera_type" | "camera_types" | "confidence"))
                .cloned()
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    fields.sort();
    fields
}

fn batch_error_code(payload: &serde_json::Value) -> &'static str {
    let raw = payload
        .get("errorCode")
        .or_else(|| payload.get("data").and_then(|value| value.get("errorCode")))
        .and_then(serde_json::Value::as_i64);
    match raw {
        Some(40001) => "E_INVALID_PARAMS",
        Some(40101) => "E_AUTH_UNAUTHORIZED",
        Some(40301) => "E_AUTH_FORBIDDEN",
        Some(40401) => "E_NOT_FOUND",
        Some(40901) => "E_CONFLICT",
        Some(42901) => "E_RATE_LIMITED",
        Some(50001) => "E_INTERNAL",
        Some(210032010) => "E_CONFLICT",
        Some(210014008) => "E_NOT_FOUND",
        Some(210014001) => "E_INTERNAL",
        Some(210050021) => "E_INTERNAL",
        Some(210050004) => "E_NOT_FOUND",
        Some(210014004) => "E_INVALID_PARAMS",
        _ => "E_INTERNAL",
    }
}

fn batch_failed_error(
    executed: Vec<serde_json::Value>,
    index: usize,
    code: &str,
    message: &str,
) -> TaskError {
    let mut items = executed;
    items.push(serde_json::json!({
        "index": index,
        "ok": false,
        "code": code,
        "message": message
    }));
    TaskError::FailedWithDetails {
        message: format!("批量第 {} 条失败，后续未执行", index + 1),
        details: Box::new(serde_json::json!({
            "items": items,
            "failed_index": index,
            "succeeded": false
        })),
    }
}

fn confirmation_issued_at(token: &str) -> Option<u64> {
    token.split(':').next()?.parse().ok()
}

fn rfc3339_from_secs(milliseconds: u64) -> String {
    chrono::DateTime::<chrono::Utc>::from(UNIX_EPOCH + Duration::from_millis(milliseconds))
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn rfc3339_now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn confirmation_token_prefix(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))[..8].to_owned()
}

fn used_confirmation_tokens() -> &'static Mutex<HashSet<String>> {
    static USED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    USED.get_or_init(|| Mutex::new(HashSet::new()))
}

fn validate_crip_query(value: Option<&serde_json::Value>) -> Result<(), TaskError> {
    let Some(object) = value else { return Ok(()) };
    let Some(object) = object.as_object() else {
        return Err(TaskError::InvalidParams(
            "CRIP query must be an object".into(),
        ));
    };
    if object.values().any(|value| !value.is_string()) {
        return Err(TaskError::InvalidParams(
            "CRIP query keys and values must be strings".into(),
        ));
    }
    Ok(())
}

async fn execute_http_request(
    action: &str,
    params: &serde_json::Value,
) -> Result<serde_json::Value, TaskError> {
    if matches!(action, "crip_scan" | "crip_call") {
        if params
            .get("base_url")
            .and_then(serde_json::Value::as_str)
            .is_none()
        {
            return Err(TaskError::InvalidParams(format!(
                "{action} requires base_url"
            )));
        }
        for field in ["username", "password"] {
            if params
                .get(field)
                .and_then(serde_json::Value::as_str)
                .is_none()
            {
                return Err(TaskError::InvalidParams(format!(
                    "{action} requires {field}"
                )));
            }
        }
        if action == "crip_call"
            && !matches!(
                params.get("op").and_then(serde_json::Value::as_str),
                Some("call" | "login" | "flow")
            )
        {
            return Err(TaskError::InvalidParams("crip_call requires op".into()));
        }
    }
    let explicit_url = params
        .get("url")
        .or_else(|| params.get("endpoint"))
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty());
    let base_url = params
        .get("base_url")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty());
    let path = params
        .get("path")
        .and_then(serde_json::Value::as_str)
        .unwrap_or(if action == "crip_scan" {
            "/api/routes"
        } else {
            "/"
        });
    let derived_url = base_url.map(|base| {
        format!(
            "{}{}",
            base.trim_end_matches('/'),
            if path.starts_with('/') {
                path.to_owned()
            } else {
                format!("/{path}")
            }
        )
    });
    let url = explicit_url
        .or(derived_url.as_deref())
        .ok_or_else(|| TaskError::InvalidParams(format!("{action} requires url or base_url")))?;
    let url = if let Some((scheme, rest)) = url.split_once("://") {
        format!("{}://{rest}", scheme.to_ascii_lowercase())
    } else {
        url.to_owned()
    };
    let method = params
        .get("method")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("GET")
        .to_ascii_uppercase()
        .parse::<reqwest::Method>()
        .map_err(|error| TaskError::InvalidParams(format!("{action} invalid method: {error}")))?;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::limited(5))
        .build()
        .map_err(|error| TaskError::Failed(format!("{action} client failed: {error}")))?;
    let timeout_ms = params
        .get("timeout_ms")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(30_000)
        .min(120_000);
    if params
        .get("timeout_ms")
        .is_some_and(|value| value.as_u64().is_none())
    {
        return Err(TaskError::InvalidParams(
            "timeout_ms must be an integer".into(),
        ));
    }
    if params
        .get("timeout_ms")
        .is_some_and(|value| value.as_u64() == Some(0))
    {
        return Err(TaskError::InvalidParams(
            "timeout_ms must be greater than zero".into(),
        ));
    }
    if !url.starts_with("http://") && !url.starts_with("https://") {
        return Err(TaskError::InvalidParams(format!(
            "{action} url must use http or https"
        )));
    }
    let mut request = client
        .request(method, url)
        .timeout(Duration::from_millis(timeout_ms));
    if matches!(action, "crip_scan" | "crip_call") {
        if let Some(token) = params.get("user_token").and_then(serde_json::Value::as_str) {
            request = request.bearer_auth(token);
        } else if params.get("op").and_then(serde_json::Value::as_str) == Some("login") {
            request = request.json(&serde_json::json!({
                "username": params["username"],
                "password": params["password"]
            }));
        } else {
            let login_url = format!("{}/login", base_url.unwrap().trim_end_matches('/'));
            let login = client
                .post(login_url)
                .timeout(Duration::from_millis(timeout_ms))
                .json(&serde_json::json!({
                    "username": params["username"],
                    "password": params["password"]
                }))
                .send()
                .await
                .map_err(|error| TaskError::Failed(format!("{action} login failed: {error}")))?;
            let login_body: serde_json::Value = login.json().await.unwrap_or_default();
            if let Some(token) = login_body
                .get("user_token")
                .or_else(|| login_body.get("token"))
                .and_then(serde_json::Value::as_str)
            {
                request = request.bearer_auth(token);
            }
        }
    }
    if let Some(headers_value) = params.get("headers") {
        let headers = headers_value
            .as_object()
            .ok_or_else(|| TaskError::InvalidParams("headers must be an object".into()))?;
        for (name, value) in headers {
            reqwest::header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| TaskError::InvalidParams(format!("invalid header name: {name}")))?;
            let value = value
                .as_str()
                .ok_or_else(|| TaskError::InvalidParams("headers values must be strings".into()))?;
            if value.contains('\r') || value.contains('\n') {
                return Err(TaskError::InvalidParams(
                    "headers values cannot contain CRLF".into(),
                ));
            }
            request = request.header(name, value);
        }
    }
    if let Some(body) = params.get("body") {
        let body = body
            .as_str()
            .ok_or_else(|| TaskError::InvalidParams("body must be a string".into()))?;
        request = request.body(body.to_owned());
    }
    let started = Instant::now();
    let response = match request.send().await {
        Ok(response) => response,
        Err(error) if error.is_timeout() => {
            return Err(TaskError::TimedOutWithData {
                timeout_ms,
                data: Box::new(serde_json::json!({
                    "timed_out": true,
                    "timeout_ms": timeout_ms,
                    "duration_ms": started.elapsed().as_millis()
                })),
            });
        }
        Err(error) => return Err(TaskError::Failed(format!("{action} failed: {error}"))),
    };
    let status = response.status().as_u16();
    let headers = response
        .headers()
        .iter()
        .filter(|(name, _)| !name.as_str().eq_ignore_ascii_case("set-cookie"))
        .fold(serde_json::Map::new(), |mut headers, (name, value)| {
            let value = value.to_str().unwrap_or_default();
            let entry = headers
                .entry(name.to_string())
                .or_insert_with(|| serde_json::Value::String(String::new()));
            let current = entry.as_str().unwrap_or_default();
            *entry = serde_json::Value::String(if current.is_empty() {
                value.to_owned()
            } else {
                format!("{current}, {value}")
            });
            headers
        });
    let mut body = response
        .bytes()
        .await
        .map_err(|error| TaskError::Failed(format!("{action} response failed: {error}")))?
        .to_vec();
    let body_truncated = body.len() > 65_536;
    if body_truncated {
        body.truncate(65_536);
    }
    let body = String::from_utf8_lossy(&body).into_owned();
    Ok(
        serde_json::json!({"status": status, "headers": headers, "body": body, "body_truncated": body_truncated, "duration_ms": started.elapsed().as_millis()}),
    )
}

async fn execute_serial_command(
    params: &serde_json::Value,
) -> Result<serde_json::Value, TaskError> {
    let target = params
        .get("target")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| TaskError::InvalidParams("serial_exec requires target".into()))?;
    if !matches!(target, "edge" | "client") {
        return Err(TaskError::InvalidParams(
            "serial_exec target is invalid".into(),
        ));
    }
    let op = params
        .get("op")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("exec");
    if !matches!(op, "exec" | "list") {
        return Err(TaskError::InvalidParams("serial_exec op is invalid".into()));
    }
    if op == "list" {
        return Ok(serde_json::json!({
            "op": "list",
            "ports": [],
            "allow_configured": false
        }));
    }
    if std::env::var("COGLINK_SERIAL_ALLOW").is_err() {
        return Err(TaskError::InvalidParams(
            "serial_exec serial.allow is not configured".into(),
        ));
    }
    let port = params
        .get("port")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    let baud = params
        .get("baudrate")
        .or_else(|| params.get("baud"))
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(115_200);
    let input = params
        .get("write")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .as_bytes()
        .to_vec();
    let bytes_written = input.len();
    let params =
        coglink_actions::parse_serial_params(port, u32::try_from(baud).unwrap_or(0), &input)
            .map_err(|error| TaskError::InvalidParams(error.to_string()))?;
    let executable = std::env::var("COGLINK_PLINK_BIN").unwrap_or_else(|_| "plink.exe".into());
    tokio::task::spawn_blocking(move || coglink_actions::execute_serial(executable, &params))
        .await
        .map_err(|error| TaskError::Failed(format!("serial_exec worker failed: {error}")))?
        .map_err(|error| TaskError::Failed(error.to_string()))?;
    Ok(
        serde_json::json!({"bytes_written": bytes_written, "rx_hex": "", "rx_text": "", "matched": false, "truncated": false}),
    )
}

fn frame_type(frame: &serde_json::Value) -> Result<WsMessageType, EdgeTransportError> {
    serde_json::from_value(frame.get("type").cloned().unwrap_or_default())
        .map_err(|error| EdgeTransportError::Serialization(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity() -> DeviceIdentity {
        DeviceIdentity {
            device_id: "edge-1".into(),
            device_code: "ABCD-1234-5678".into(),
            device_secret: "secret".into(),
            center_url: None,
            enrolled_at: None,
            local_password: "password".into(),
            extra: Default::default(),
        }
    }

    fn policy() -> ReconnectPolicy {
        ReconnectPolicy {
            minimum: Duration::from_millis(10),
            maximum: Duration::from_millis(40),
            register_timeout: Duration::from_millis(20),
        }
    }

    #[test]
    fn register_uses_device_identity_and_edge_role() {
        let mut session = EdgeSession::new(identity(), policy());
        let message = session.begin_register();
        assert_eq!(message.entity_id, "edge-1");
        assert_eq!(message.secret.exposed(), "secret");
        assert_eq!(message.role, WsRole::Edge);
        assert!(
            message
                .capabilities
                .iter()
                .any(|value| value.starts_with("os="))
        );
        assert!(message.client_version.is_some());
        assert_eq!(session.state(), ConnectionState::Registering);
    }

    #[test]
    fn reconnect_backoff_grows_and_resets_after_registration() {
        let mut session = EdgeSession::new(identity(), policy());
        session.begin_register();
        session.mark_registered();
        session.mark_disconnected();
        assert_eq!(session.reconnect_delay(), Duration::from_millis(10));
        session.begin_register();
        session.mark_disconnected();
        assert_eq!(session.reconnect_delay(), Duration::from_millis(20));
        session.begin_register();
        session.mark_disconnected();
        assert_eq!(session.reconnect_delay(), Duration::from_millis(40));
        session.begin_register();
        session.mark_registered();
        assert_eq!(session.reconnect_delay(), Duration::from_millis(10));
    }

    #[test]
    fn registration_timeout_and_heartbeat_are_observable() {
        let mut session = EdgeSession::new(identity(), policy());
        let now = Instant::now();
        session.begin_register();
        assert!(session.registration_timed_out(now + Duration::from_millis(25)));
        session.mark_registered();
        assert!(session.heartbeat_due(now + Duration::from_secs(1), Duration::from_millis(1)));
        session.record_heartbeat(now + Duration::from_secs(1));
        assert!(!session.heartbeat_due(now + Duration::from_secs(1), Duration::from_millis(1)));
    }

    #[test]
    fn advertises_python_remote_actions() {
        let capabilities = edge_capabilities();
        for action in [
            "tcp_probe",
            "exec",
            "ssh_exec",
            "http_request",
            "crip_scan",
            "crip_call",
        ] {
            assert!(capabilities.iter().any(|value| value == action));
        }
    }

    #[tokio::test]
    async fn executes_local_exec_action() {
        let result = execute_task(
            "exec".into(),
            serde_json::json!({"command": "printf coglink", "shell": true}),
        )
        .await
        .unwrap();
        assert_eq!(result["stdout"], "coglink");
        assert_eq!(result["exit_code"], 0);
    }

    #[tokio::test]
    async fn rejects_unverified_crip_fields_before_login() {
        let result = execute_task(
            "crip_call".into(),
            serde_json::json!({
                "op": "call",
                "base_url": "http://127.0.0.1:1",
                "username": "user",
                "password": "secret",
                "target": "edge",
                "confirmed": true,
                "method": "POST",
                "path": "/usm/camera/add",
                "body": {"confidence": 0.7, "camera_type": "IPC"}
            }),
        )
        .await;
        match result {
            Err(TaskError::InvalidParams(message)) => assert_eq!(
                message,
                "crip_call 参数非法：未验证字段需要 acknowledge_unverified=true：camera_type, confidence"
            ),
            other => panic!("expected pre-login invalid params, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn rejects_unverified_batch_items_before_login() {
        let result = execute_task(
            "crip_call".into(),
            serde_json::json!({
                "op": "batch",
                "base_url": "http://127.0.0.1:1",
                "username": "user",
                "password": "secret",
                "target": "edge",
                "confirmed": true,
                "items": [
                    {"method": "GET", "path": "/echo"},
                    {"method": "POST", "path": "/usm/camera/add", "body": {"camera_type": "IPC"}}
                ]
            }),
        )
        .await;
        match result {
            Err(TaskError::InvalidParams(message)) => assert_eq!(
                message,
                "crip_call 参数非法：批量第 2 条 item 含未验证字段，需要 item 级 acknowledge_unverified=true：camera_type"
            ),
            other => panic!("expected pre-login invalid params, got {other:?}"),
        }
    }

    #[test]
    fn canonical_params_only_strip_top_level_confirmation_fields() {
        let params = serde_json::json!({
            "confirmed": true,
            "confirm_token": "top",
            "b": 1,
            "a": {"z": 2, "a": 1},
            "body": {
                "confirmed": true,
                "confirm_token": "nested",
                "camera_type": "IPC"
            },
            "items": [{"confirm_token": "inner", "confirmed": true}]
        });
        let canonical = canonical_crip_params(&params);
        assert!(canonical.get("confirmed").is_none());
        assert!(canonical.get("confirm_token").is_none());
        assert_eq!(canonical["body"]["confirmed"], true);
        assert_eq!(canonical["body"]["confirm_token"], "nested");
        assert_eq!(canonical["items"][0]["confirm_token"], "inner");
        assert_eq!(canonical["items"][0]["confirmed"], true);
        let text = serde_json::to_string(&canonical).unwrap();
        assert_eq!(
            text,
            r#"{"a":{"a":1,"z":2},"b":1,"body":{"camera_type":"IPC","confirm_token":"nested","confirmed":true},"items":[{"confirm_token":"inner","confirmed":true}]}"#
        );
    }

    #[test]
    fn batch_failure_carries_structured_item_details() {
        assert_eq!(batch_error_code(&serde_json::json!({})), "E_INTERNAL");
        assert_eq!(
            batch_error_code(&serde_json::json!({"errorCode": 50001})),
            "E_INTERNAL"
        );
        assert_eq!(
            batch_error_code(&serde_json::json!({"data": {"errorCode": 40101}})),
            "E_AUTH_UNAUTHORIZED"
        );
        assert_eq!(
            batch_error_code(&serde_json::json!({"errorCode": 210014004})),
            "E_INVALID_PARAMS"
        );
        let error = batch_failed_error(
            vec![serde_json::json!({
                "index": 0,
                "ok": true,
                "code": "OK",
                "message": "HTTP 200"
            })],
            1,
            "E_INTERNAL",
            "HTTP 500",
        );
        match error {
            TaskError::FailedWithDetails { message, details } => {
                assert_eq!(message, "批量第 2 条失败，后续未执行");
                assert_eq!(details["failed_index"], 1);
                assert_eq!(details["succeeded"], false);
                assert_eq!(details["items"].as_array().unwrap().len(), 2);
                assert_eq!(details["items"][1]["code"], "E_INTERNAL");
                assert_eq!(details["items"][1]["message"], "HTTP 500");
            }
            other => panic!("expected failed details, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn rejects_missing_action_parameters_with_invalid_params() {
        assert!(matches!(
            execute_task("exec".into(), serde_json::json!({})).await,
            Err(TaskError::InvalidParams(_))
        ));
        assert!(matches!(
            execute_task("crip_call".into(), serde_json::json!({})).await,
            Err(TaskError::InvalidParams(_))
        ));
    }

    #[test]
    fn validates_crip_write_confirmation_and_paths() {
        let params = serde_json::json!({"target": "edge"});
        assert!(matches!(
            validate_crip_operation(&params, "POST", "/usm/camera/add", false),
            Err(TaskError::InvalidParams(_))
        ));
        assert!(matches!(
            validate_crip_path("/../etc"),
            Err(TaskError::InvalidParams(_))
        ));
        assert_eq!(crip_risk("GET", "/echo"), "R0");
        assert_eq!(crip_risk("DELETE", "/usm/camera/delete"), "R2");
    }

    #[tokio::test]
    async fn connects_and_registers_over_websocket() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let Some(Ok(Message::Text(frame))) = socket.next().await else {
                panic!("missing register frame")
            };
            let register: RegisterMessage = serde_json::from_str(&frame).unwrap();
            assert_eq!(register.role, WsRole::Edge);
            let response = RegisteredMessage::new(
                register.request_id,
                true,
                coglink_protocol::ws::PROTOCOL_VERSION,
                "2027-01-01T00:00:00Z",
                Some(30_000),
                None,
            );
            socket
                .send(Message::Text(
                    serde_json::to_string(&response).unwrap().into(),
                ))
                .await
                .unwrap();
        });
        let mut session = EdgeSession::new(identity(), policy());
        let _transport = EdgeTransport::connect(&format!("ws://{address}"), &mut session)
            .await
            .unwrap();
        assert_eq!(session.state(), ConnectionState::Registered);
        server.await.unwrap();
    }
}
