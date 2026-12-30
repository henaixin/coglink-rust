//! State and commands for the Edge desktop UI.
//!
//! A Tokio task owns the Edge connection and receives [`ControllerCommand`]
//! values through a bounded channel. This keeps window events synchronous and
//! makes the model usable by a GPUI view without tying the controller to GPUI's
//! executor.

use std::collections::VecDeque;
use tokio::sync::mpsc;

pub const CRATE_NAME: &str = "coglink-ui-gpui";
pub const MAX_TASK_LOG_ENTRIES: usize = 500;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnrollmentRequest {
    pub center_url: String,
    pub enrollment_token: String,
    pub device_name: String,
}

impl EnrollmentRequest {
    pub fn validate(&self) -> Result<(), EnrollmentError> {
        if self.center_url.trim().is_empty() {
            return Err(EnrollmentError::MissingCenterUrl);
        }
        if self.enrollment_token.trim().is_empty() {
            return Err(EnrollmentError::MissingEnrollmentToken);
        }
        if self.device_name.trim().is_empty() {
            return Err(EnrollmentError::MissingDeviceName);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnrollmentError {
    MissingCenterUrl,
    MissingEnrollmentToken,
    MissingDeviceName,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceInfo {
    pub device_id: String,
    pub name: String,
    pub platform: String,
    pub serial_number: Option<String>,
    pub capabilities: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ConnectionStatus {
    #[default]
    Disconnected,
    Enrolling,
    Connecting,
    Connected,
    Reconnecting,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskLogLevel {
    Info,
    Warning,
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskLogEntry {
    pub task_id: String,
    pub timestamp: String,
    pub level: TaskLogLevel,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ControllerCommand {
    Enroll(EnrollmentRequest),
    Connect,
    Disconnect,
    RefreshDevice,
    CancelTask { task_id: String },
}

#[derive(Debug, Clone, PartialEq)]
pub enum ControllerEvent {
    EnrollmentStarted,
    EnrollmentSucceeded(DeviceInfo),
    EnrollmentFailed(String),
    ConnectionChanged(ConnectionStatus),
    DeviceUpdated(DeviceInfo),
    TaskLog(TaskLogEntry),
}

#[derive(Clone, Debug)]
pub struct TokioController {
    command_tx: mpsc::Sender<ControllerCommand>,
}

impl TokioController {
    pub fn new(command_tx: mpsc::Sender<ControllerCommand>) -> Self {
        Self { command_tx }
    }

    pub async fn send(&self, command: ControllerCommand) -> Result<(), ControllerClosed> {
        self.command_tx
            .send(command)
            .await
            .map_err(|_| ControllerClosed::ChannelClosed)
    }

    pub async fn enroll(&self, request: EnrollmentRequest) -> Result<(), ControllerClosed> {
        request
            .validate()
            .map_err(ControllerClosed::InvalidEnrollment)?;
        self.send(ControllerCommand::Enroll(request)).await
    }

    pub async fn connect(&self) -> Result<(), ControllerClosed> {
        self.send(ControllerCommand::Connect).await
    }

    pub async fn disconnect(&self) -> Result<(), ControllerClosed> {
        self.send(ControllerCommand::Disconnect).await
    }

    pub async fn refresh_device(&self) -> Result<(), ControllerClosed> {
        self.send(ControllerCommand::RefreshDevice).await
    }

    pub async fn cancel_task(&self, task_id: impl Into<String>) -> Result<(), ControllerClosed> {
        self.send(ControllerCommand::CancelTask {
            task_id: task_id.into(),
        })
        .await
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControllerClosed {
    ChannelClosed,
    InvalidEnrollment(EnrollmentError),
}

#[derive(Debug, Default)]
pub struct EdgeUiState {
    pub enrollment: EnrollmentPage,
    pub connection: ConnectionPage,
    pub device: DevicePage,
    pub task_log: TaskLogPage,
}

impl EdgeUiState {
    pub fn apply(&mut self, event: ControllerEvent) {
        match event {
            ControllerEvent::EnrollmentStarted => {
                self.enrollment.submitting = true;
                self.enrollment.error = None;
                self.connection.status = ConnectionStatus::Enrolling;
            }
            ControllerEvent::EnrollmentSucceeded(device) => {
                self.enrollment.submitting = false;
                self.enrollment.error = None;
                self.device.info = Some(device);
                self.connection.status = ConnectionStatus::Disconnected;
            }
            ControllerEvent::EnrollmentFailed(error) => {
                self.enrollment.submitting = false;
                self.enrollment.error = Some(error);
                self.connection.status = ConnectionStatus::Failed;
            }
            ControllerEvent::ConnectionChanged(status) => self.connection.status = status,
            ControllerEvent::DeviceUpdated(device) => self.device.info = Some(device),
            ControllerEvent::TaskLog(entry) => self.task_log.push(entry),
        }
    }
}

#[derive(Debug, Default)]
pub struct EnrollmentPage {
    pub center_url: String,
    pub enrollment_token: String,
    pub device_name: String,
    pub submitting: bool,
    pub error: Option<String>,
}

impl EnrollmentPage {
    pub fn request(&self) -> EnrollmentRequest {
        EnrollmentRequest {
            center_url: self.center_url.clone(),
            enrollment_token: self.enrollment_token.clone(),
            device_name: self.device_name.clone(),
        }
    }
}

#[derive(Debug, Default)]
pub struct ConnectionPage {
    pub status: ConnectionStatus,
}

impl ConnectionPage {
    pub fn can_connect(&self) -> bool {
        matches!(
            self.status,
            ConnectionStatus::Disconnected | ConnectionStatus::Failed
        )
    }
}

#[derive(Debug, Default)]
pub struct DevicePage {
    pub info: Option<DeviceInfo>,
}

#[derive(Debug, Default)]
pub struct TaskLogPage {
    entries: VecDeque<TaskLogEntry>,
}

impl TaskLogPage {
    pub fn entries(&self) -> impl Iterator<Item = &TaskLogEntry> {
        self.entries.iter()
    }

    pub fn push(&mut self, entry: TaskLogEntry) {
        if self.entries.len() == MAX_TASK_LOG_ENTRIES {
            self.entries.pop_front();
        }
        self.entries.push_back(entry);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> EnrollmentRequest {
        EnrollmentRequest {
            center_url: "https://center.example/ws".into(),
            enrollment_token: "enroll-token".into(),
            device_name: "edge-01".into(),
        }
    }

    #[test]
    fn enrollment_rejects_missing_fields_before_channel_send() {
        let mut invalid = request();
        invalid.enrollment_token.clear();
        assert_eq!(
            invalid.validate(),
            Err(EnrollmentError::MissingEnrollmentToken)
        );
    }

    #[test]
    fn state_reduces_enrollment_and_connection_events() {
        let device = DeviceInfo {
            device_id: "device-1".into(),
            name: "edge-01".into(),
            platform: "linux-x86_64".into(),
            serial_number: None,
            capabilities: vec!["shell".into()],
        };
        let mut state = EdgeUiState::default();
        state.apply(ControllerEvent::EnrollmentStarted);
        assert!(state.enrollment.submitting);
        assert_eq!(state.connection.status, ConnectionStatus::Enrolling);
        state.apply(ControllerEvent::EnrollmentSucceeded(device.clone()));
        assert_eq!(state.device.info, Some(device));
        state.apply(ControllerEvent::ConnectionChanged(
            ConnectionStatus::Connected,
        ));
        assert_eq!(state.connection.status, ConnectionStatus::Connected);
    }

    #[test]
    fn controller_sends_commands_over_tokio_channel() {
        let (tx, mut rx) = mpsc::channel(2);
        let controller = TokioController::new(tx);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            controller.enroll(request()).await.expect("send enrollment");
            assert_eq!(rx.recv().await, Some(ControllerCommand::Enroll(request())));
        });
    }

    #[test]
    fn task_log_is_bounded() {
        let mut log = TaskLogPage::default();
        for index in 0..=MAX_TASK_LOG_ENTRIES {
            log.push(TaskLogEntry {
                task_id: index.to_string(),
                timestamp: "now".into(),
                level: TaskLogLevel::Info,
                message: "running".into(),
            });
        }
        assert_eq!(log.entries().count(), MAX_TASK_LOG_ENTRIES);
        assert_eq!(
            log.entries().next().map(|entry| entry.task_id.as_str()),
            Some("1")
        );
    }
}
