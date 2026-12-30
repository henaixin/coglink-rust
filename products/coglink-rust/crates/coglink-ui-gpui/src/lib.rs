//! State and commands for the Edge desktop UI.
//!
//! A Tokio task owns the Edge connection and receives [`ControllerCommand`]
//! values through a bounded channel. This keeps window events synchronous and
//! makes the model usable by a GPUI view without tying the controller to GPUI's
//! executor.

use gpui::{App, Context, Render, Window, WindowOptions, div, prelude::*, rgb};
use gpui_platform::application;
use std::collections::VecDeque;
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, oneshot};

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

impl std::fmt::Display for EnrollmentError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let message = match self {
            Self::MissingCenterUrl => "Center URL is required",
            Self::MissingEnrollmentToken => "Enrollment token is required",
            Self::MissingDeviceName => "Device name is required",
        };
        formatter.write_str(message)
    }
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

    async fn send(&self, command: ControllerCommand) -> Result<(), ControllerClosed> {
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

/// Owns the Tokio runtime used by the Edge controller. Dropping or stopping
/// this value shuts down the command loop before the GPUI window is released.
pub struct ControllerRuntime {
    runtime: Option<Runtime>,
    shutdown: Option<oneshot::Sender<()>>,
    controller: TokioController,
}

impl ControllerRuntime {
    pub fn start() -> Result<Self, std::io::Error> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        let (command_tx, mut command_rx) = mpsc::channel(32);
        let (shutdown, mut shutdown_rx) = oneshot::channel();
        runtime.spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    command = command_rx.recv() => {
                        if command.is_none() {
                            break;
                        }
                    }
                }
            }
        });
        Ok(Self {
            runtime: Some(runtime),
            shutdown: Some(shutdown),
            controller: TokioController::new(command_tx),
        })
    }

    pub fn controller(&self) -> TokioController {
        self.controller.clone()
    }

    pub fn stop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_timeout(Duration::from_secs(1));
        }
    }
}

impl Drop for ControllerRuntime {
    fn drop(&mut self) {
        self.stop();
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

#[derive(Default)]
pub struct EnrollmentPage {
    pub center_url: String,
    pub enrollment_token: String,
    pub device_name: String,
    pub submitting: bool,
    pub error: Option<String>,
    pub center_url_error: Option<String>,
    pub enrollment_token_error: Option<String>,
    pub device_name_error: Option<String>,
}

impl EnrollmentPage {
    pub fn validate(&mut self) -> Result<EnrollmentRequest, EnrollmentError> {
        self.center_url_error = None;
        self.enrollment_token_error = None;
        self.device_name_error = None;
        let request = self.request();
        match request.validate() {
            Ok(()) => Ok(request),
            Err(error) => {
                let message = error.to_string();
                match error {
                    EnrollmentError::MissingCenterUrl => self.center_url_error = Some(message),
                    EnrollmentError::MissingEnrollmentToken => {
                        self.enrollment_token_error = Some(message)
                    }
                    EnrollmentError::MissingDeviceName => self.device_name_error = Some(message),
                }
                Err(error)
            }
        }
    }

    pub fn request(&self) -> EnrollmentRequest {
        EnrollmentRequest {
            center_url: self.center_url.clone(),
            enrollment_token: self.enrollment_token.clone(),
            device_name: self.device_name.clone(),
        }
    }
}

impl std::fmt::Debug for EnrollmentPage {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EnrollmentPage")
            .field("center_url", &self.center_url)
            .field("enrollment_token", &"[REDACTED]")
            .field("device_name", &self.device_name)
            .field("submitting", &self.submitting)
            .field("error", &self.error)
            .field("center_url_error", &self.center_url_error)
            .field("enrollment_token_error", &self.enrollment_token_error)
            .field("device_name_error", &self.device_name_error)
            .finish()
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

/// The four-page Edge window. Each page is deliberately rendered as a small
/// card so the data model remains easy to bind to richer GPUI controls later.
pub struct EdgeDashboard {
    pub state: EdgeUiState,
    controller_runtime: Option<ControllerRuntime>,
}

impl EdgeDashboard {
    pub fn new(controller_runtime: ControllerRuntime) -> Self {
        Self {
            state: EdgeUiState::default(),
            controller_runtime: Some(controller_runtime),
        }
    }

    pub fn stop_controller(&mut self) {
        if let Some(runtime) = self.controller_runtime.as_mut() {
            runtime.stop();
        }
        self.controller_runtime = None;
    }

    fn card(title: &'static str, body: impl Into<gpui::SharedString>) -> gpui::Div {
        div()
            .flex()
            .flex_col()
            .gap_1()
            .p_3()
            .rounded_md()
            .border_1()
            .border_color(rgb(0xd6d9e0))
            .bg(rgb(0xffffff))
            .child(div().font_weight(gpui::FontWeight::SEMIBOLD).child(title))
            .child(body.into())
    }
}

impl Render for EdgeDashboard {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        let device = self
            .state
            .device
            .info
            .as_ref()
            .map(|info| format!("{} · {} · {}", info.name, info.platform, info.device_id))
            .unwrap_or_else(|| "No device enrolled".into());
        let logs = self.state.task_log.entries().count();
        let enrollment = &self.state.enrollment;
        let enrollment_body = format!(
            "Center URL: {}{}\nEnrollment token: {}{}\nDevice name: {}{}",
            enrollment.center_url,
            field_error(enrollment.center_url_error.as_deref()),
            if enrollment.enrollment_token.is_empty() {
                "missing"
            } else {
                "provided"
            },
            field_error(enrollment.enrollment_token_error.as_deref()),
            enrollment.device_name,
            field_error(enrollment.device_name_error.as_deref()),
        );

        div()
            .size_full()
            .flex()
            .flex_col()
            .gap_3()
            .p_6()
            .bg(rgb(0xf3f5f8))
            .text_color(rgb(0x20242b))
            .child(
                div()
                    .text_2xl()
                    .font_weight(gpui::FontWeight::BOLD)
                    .child("Coglink Edge"),
            )
            .child(
                div()
                    .flex()
                    .gap_3()
                    .child(Self::card("首次登记", enrollment_body))
                    .child(Self::card(
                        "连接状态",
                        format!("{:?}", self.state.connection.status),
                    )),
            )
            .child(
                div()
                    .flex()
                    .gap_3()
                    .child(Self::card("设备信息", device))
                    .child(Self::card("任务日志", format!("{} 条日志", logs))),
            )
    }
}

fn field_error(error: Option<&str>) -> String {
    error
        .map(|error| format!(" [error: {error}]"))
        .unwrap_or_default()
}

/// Start the native GPUI application and stop the Tokio controller when its
/// only window closes.
pub fn run_edge_ui(controller_runtime: ControllerRuntime) {
    application().run(move |cx: &mut App| {
        let dashboard = cx.new(|_| EdgeDashboard::new(controller_runtime));
        let dashboard_on_close = dashboard.clone();
        let _window_closed_subscription = cx.on_window_closed(move |cx, _window_id| {
            dashboard_on_close.update(cx, |dashboard, _| dashboard.stop_controller());
            cx.quit();
        });
        cx.open_window(WindowOptions::default(), move |_, _| dashboard.clone())
            .detach_and_log_err(cx);
        cx.activate(true);
    });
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

    #[test]
    fn enrollment_page_exposes_field_errors_without_logging_token() {
        let mut page = EnrollmentPage {
            center_url: "https://center.example".into(),
            enrollment_token: "secret-token".into(),
            device_name: String::new(),
            ..Default::default()
        };
        assert_eq!(page.validate(), Err(EnrollmentError::MissingDeviceName));
        assert_eq!(
            page.device_name_error.as_deref(),
            Some("Device name is required")
        );
        assert!(!format!("{page:?}").contains("secret-token"));
    }

    #[test]
    fn controller_runtime_can_stop_command_loop() {
        let mut runtime = ControllerRuntime::start().expect("runtime");
        let controller = runtime.controller();
        runtime.stop();
        let check = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        check.block_on(async {
            assert_eq!(
                controller.connect().await,
                Err(ControllerClosed::ChannelClosed)
            );
        });
    }
}
