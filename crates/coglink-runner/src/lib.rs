use coglink_protocol::ws::ResultMessage;
use coglink_protocol::{ErrorCode, ErrorObject, ErrorSource, TaskOutcome};
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};

pub const CRATE_NAME: &str = "coglink-runner";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lane {
    Fast,
    Slow,
}

#[derive(Debug, Clone)]
pub struct TaskSpec {
    pub task_id: String,
    pub lane: Lane,
    pub deadline: Duration,
    pub heartbeat_interval: Duration,
}

impl TaskSpec {
    pub fn new(task_id: impl Into<String>, lane: Lane, deadline: Duration) -> Self {
        Self {
            task_id: task_id.into(),
            lane,
            deadline,
            heartbeat_interval: Duration::from_secs(30),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskEvent {
    Progress {
        phase: String,
        elapsed_ms: u64,
    },
    Heartbeat {
        elapsed_ms: u64,
    },
    Finished {
        outcome: TaskOutcome,
    },
    FinishedWithError {
        outcome: TaskOutcome,
        message: String,
    },
    FinishedWithFailure {
        message: String,
        details: serde_json::Value,
    },
    FinishedWithAuthError {
        message: String,
        details: serde_json::Value,
        data: Option<serde_json::Value>,
    },
    FinishedWithData {
        data: serde_json::Value,
    },
    FinishedWithTimeout {
        timeout_ms: u64,
    },
    FinishedWithTimeoutData {
        timeout_ms: u64,
        data: serde_json::Value,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubmitError {
    Busy,
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskError {
    Cancelled,
    TimedOut,
    TimedOutWith(u64),
    TimedOutWithData {
        timeout_ms: u64,
        data: Box<serde_json::Value>,
    },
    InvalidParams(String),
    AuthUnauthorized {
        message: String,
        details: Box<serde_json::Value>,
        data: Option<Box<serde_json::Value>>,
    },
    Succeeded(Box<serde_json::Value>),
    Failed(String),
    FailedWithDetails {
        message: String,
        details: Box<serde_json::Value>,
    },
}

pub type Job = Pin<Box<dyn Future<Output = Result<(), TaskError>> + Send + 'static>>;
type JobFactory = Box<dyn FnOnce(TaskContext) -> Job + Send + 'static>;

#[derive(Clone)]
pub struct TaskContext {
    events: mpsc::Sender<TaskEvent>,
    cancel: watch::Receiver<bool>,
    started: Instant,
}

impl TaskContext {
    pub async fn progress(&self, phase: impl Into<String>) {
        let _ = self
            .events
            .send(TaskEvent::Progress {
                phase: phase.into(),
                elapsed_ms: self.started.elapsed().as_millis() as u64,
            })
            .await;
    }

    pub fn is_cancelled(&self) -> bool {
        *self.cancel.borrow()
    }
}

#[derive(Clone)]
pub struct Runner {
    fast_tx: mpsc::Sender<WorkItem>,
    slow_tx: mpsc::Sender<WorkItem>,
}

struct WorkItem {
    spec: TaskSpec,
    job: JobFactory,
    events: mpsc::Sender<TaskEvent>,
    cancel: watch::Receiver<bool>,
}

pub struct TaskHandle {
    pub task_id: String,
    events: mpsc::Receiver<TaskEvent>,
    cancel: watch::Sender<bool>,
}

impl TaskHandle {
    pub async fn recv(&mut self) -> Option<TaskEvent> {
        self.events.recv().await
    }

    pub fn cancel(&self) {
        let _ = self.cancel.send(true);
    }

    pub fn cancellation(&self) -> watch::Sender<bool> {
        self.cancel.clone()
    }
}

impl Runner {
    pub fn new(
        fast_queue: usize,
        slow_queue: usize,
        fast_workers: usize,
        slow_workers: usize,
    ) -> Self {
        let (fast_tx, fast_rx) = mpsc::channel(fast_queue);
        let (slow_tx, slow_rx) = mpsc::channel(slow_queue);
        let fast_rx = Arc::new(tokio::sync::Mutex::new(fast_rx));
        let slow_rx = Arc::new(tokio::sync::Mutex::new(slow_rx));
        for _ in 0..fast_workers.max(1) {
            tokio::spawn(worker(fast_rx.clone()));
        }
        for _ in 0..slow_workers.max(1) {
            tokio::spawn(worker(slow_rx.clone()));
        }
        Self { fast_tx, slow_tx }
    }

    pub fn submit<F>(&self, spec: TaskSpec, job: F) -> Result<TaskHandle, SubmitError>
    where
        F: Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        self.submit_factory(spec, move |_| Box::pin(job))
    }

    pub fn submit_with_context<F, Fut>(
        &self,
        spec: TaskSpec,
        job: F,
    ) -> Result<TaskHandle, SubmitError>
    where
        F: FnOnce(TaskContext) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        self.submit_factory(spec, move |context| Box::pin(job(context)))
    }

    fn submit_factory(
        &self,
        spec: TaskSpec,
        job: impl FnOnce(TaskContext) -> Job + Send + 'static,
    ) -> Result<TaskHandle, SubmitError> {
        let (events_tx, events_rx) = mpsc::channel(32);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let item = WorkItem {
            spec: spec.clone(),
            job: Box::new(job),
            events: events_tx,
            cancel: cancel_rx,
        };
        let result = match spec.lane {
            Lane::Fast => self.fast_tx.try_send(item),
            Lane::Slow => self.slow_tx.try_send(item),
        };
        match result {
            Ok(()) => Ok(TaskHandle {
                task_id: spec.task_id,
                events: events_rx,
                cancel: cancel_tx,
            }),
            Err(mpsc::error::TrySendError::Full(_)) => Err(SubmitError::Busy),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(SubmitError::Closed),
        }
    }

    pub fn busy_result(request_id: impl Into<String>, task_id: impl Into<String>) -> ResultMessage {
        let request_id = request_id.into();
        ResultMessage::new(
            request_id.clone(),
            task_id,
            TaskOutcome::Busy,
            None,
            Some(ErrorObject::new(
                ErrorCode::EBusy,
                "execution lane is full",
                ErrorSource::EdgeAgent,
                request_id,
            )),
        )
    }
}

async fn worker(receiver: Arc<tokio::sync::Mutex<mpsc::Receiver<WorkItem>>>) {
    loop {
        let item = receiver.lock().await.recv().await;
        let Some(item) = item else { return };
        if *item.cancel.borrow() {
            let _ = item
                .events
                .send(TaskEvent::Finished {
                    outcome: TaskOutcome::Cancelled,
                })
                .await;
            continue;
        }
        run_item(item).await;
    }
}

async fn run_item(mut item: WorkItem) {
    let started = Instant::now();
    let context = TaskContext {
        events: item.events.clone(),
        cancel: item.cancel.clone(),
        started,
    };
    let job = match catch_unwind(AssertUnwindSafe(|| (item.job)(context))) {
        Ok(job) => job,
        Err(_) => {
            let _ = item
                .events
                .send(TaskEvent::Finished {
                    outcome: TaskOutcome::Failed,
                })
                .await;
            return;
        }
    };
    let events = item.events.clone();
    let heartbeat = tokio::spawn(heartbeat_loop(
        events.clone(),
        item.spec.heartbeat_interval,
        started,
    ));
    let mut task = tokio::spawn(job);
    let result = tokio::time::timeout(item.spec.deadline, async {
        tokio::select! {
            result = &mut task => Some(result),
            _ = item.cancel.changed() => {
                task.abort();
                None
            },
        }
    })
    .await;
    if result.is_err() {
        task.abort();
    }
    heartbeat.abort();

    let terminal = match result {
        Ok(Some(Ok(Ok(())))) => TaskEvent::Finished {
            outcome: TaskOutcome::Succeeded,
        },
        Ok(Some(Ok(Err(TaskError::Succeeded(data))))) => {
            TaskEvent::FinishedWithData { data: *data }
        }
        Ok(None) | Ok(Some(Ok(Err(TaskError::Cancelled)))) => TaskEvent::Finished {
            outcome: TaskOutcome::Cancelled,
        },
        Ok(Some(Ok(Err(TaskError::TimedOut)))) | Err(_) => TaskEvent::FinishedWithError {
            outcome: TaskOutcome::Failed,
            message: "task timed out".into(),
        },
        Ok(Some(Ok(Err(TaskError::TimedOutWith(timeout_ms))))) => {
            TaskEvent::FinishedWithTimeout { timeout_ms }
        }
        Ok(Some(Ok(Err(TaskError::TimedOutWithData { timeout_ms, data })))) => {
            TaskEvent::FinishedWithTimeoutData {
                timeout_ms,
                data: *data,
            }
        }
        Ok(Some(Ok(Err(TaskError::Failed(message))))) => TaskEvent::FinishedWithError {
            outcome: TaskOutcome::Failed,
            message,
        },
        Ok(Some(Ok(Err(TaskError::FailedWithDetails { message, details })))) => {
            TaskEvent::FinishedWithFailure {
                message,
                details: *details,
            }
        }
        Ok(Some(Ok(Err(TaskError::AuthUnauthorized {
            message,
            details,
            data,
        })))) => TaskEvent::FinishedWithAuthError {
            message,
            details: *details,
            data: data.map(|value| *value),
        },
        Ok(Some(Ok(Err(TaskError::InvalidParams(message))))) => TaskEvent::FinishedWithError {
            outcome: TaskOutcome::NotExecuted,
            message,
        },
        Ok(Some(Err(_))) => TaskEvent::Finished {
            outcome: TaskOutcome::Failed,
        },
    };
    let _ = item.events.send(terminal).await;
}

async fn heartbeat_loop(events: mpsc::Sender<TaskEvent>, interval: Duration, started: Instant) {
    if interval.is_zero() {
        return;
    }
    loop {
        tokio::time::sleep(interval).await;
        if events
            .send(TaskEvent::Heartbeat {
                elapsed_ms: started.elapsed().as_millis() as u64,
            })
            .await
            .is_err()
        {
            return;
        }
    }
}

pub fn task_result_from_event(
    request_id: impl Into<String>,
    task_id: impl Into<String>,
    event: TaskEvent,
) -> Option<ResultMessage> {
    let request_id = request_id.into();
    match event {
        TaskEvent::Finished { outcome } => {
            let error = match outcome {
                TaskOutcome::Failed => Some(ErrorObject::new(
                    ErrorCode::ETaskFailed,
                    "task failed",
                    ErrorSource::EdgeAgent,
                    request_id.clone(),
                )),
                TaskOutcome::Cancelled => Some(ErrorObject::new(
                    ErrorCode::ETaskCancelled,
                    "task cancelled",
                    ErrorSource::EdgeAgent,
                    request_id.clone(),
                )),
                _ => None,
            };
            Some(ResultMessage::new(
                request_id, task_id, outcome, None, error,
            ))
        }
        TaskEvent::FinishedWithError { outcome, message } => Some(result_for_task_error(
            request_id,
            task_id,
            if outcome == TaskOutcome::NotExecuted {
                TaskError::InvalidParams(message)
            } else if outcome == TaskOutcome::Cancelled {
                TaskError::Cancelled
            } else if message == "task timed out" {
                TaskError::TimedOut
            } else {
                TaskError::Failed(message)
            },
        )),
        TaskEvent::FinishedWithFailure { message, details } => Some(result_for_task_error(
            request_id,
            task_id,
            TaskError::FailedWithDetails {
                message,
                details: Box::new(details),
            },
        )),
        TaskEvent::FinishedWithAuthError {
            message,
            details,
            data,
        } => Some(result_for_task_error(
            request_id,
            task_id,
            TaskError::AuthUnauthorized {
                message,
                details: Box::new(details),
                data: data.map(Box::new),
            },
        )),
        TaskEvent::FinishedWithData { data } => Some(ResultMessage::new(
            request_id,
            task_id,
            TaskOutcome::Succeeded,
            Some(data),
            None,
        )),
        TaskEvent::FinishedWithTimeout { timeout_ms } => {
            Some(result_for_timeout(request_id, task_id.into(), timeout_ms))
        }
        TaskEvent::FinishedWithTimeoutData { timeout_ms, data } => Some(result_for_timeout_data(
            request_id,
            task_id.into(),
            timeout_ms,
            data,
        )),
        TaskEvent::Progress { .. } | TaskEvent::Heartbeat { .. } => None,
    }
}

pub fn progress_message_from_event(
    request_id: impl Into<String>,
    task_id: impl Into<String>,
    event: TaskEvent,
) -> Option<coglink_protocol::ws::ProgressMessage> {
    let request_id = request_id.into();
    let task_id = task_id.into();
    match event {
        TaskEvent::Progress { phase, elapsed_ms } => {
            Some(coglink_protocol::ws::ProgressMessage::new(
                request_id, task_id, phase, elapsed_ms, None,
            ))
        }
        TaskEvent::Heartbeat { elapsed_ms } => Some(coglink_protocol::ws::ProgressMessage::new(
            request_id, task_id, "running", elapsed_ms, None,
        )),
        TaskEvent::Finished { .. }
        | TaskEvent::FinishedWithError { .. }
        | TaskEvent::FinishedWithFailure { .. }
        | TaskEvent::FinishedWithAuthError { .. }
        | TaskEvent::FinishedWithData { .. }
        | TaskEvent::FinishedWithTimeout { .. }
        | TaskEvent::FinishedWithTimeoutData { .. } => None,
    }
}

pub fn lane_for_action(action: &str) -> Option<Lane> {
    match action {
        "tcp_probe" | "http_request" | "crip_call" | "serial_exec" => Some(Lane::Fast),
        "exec" | "ssh_exec" | "crip_scan" => Some(Lane::Slow),
        _ => None,
    }
}

pub fn unsupported_task_result(
    request_id: impl Into<String>,
    task_id: impl Into<String>,
    action: impl Into<String>,
) -> ResultMessage {
    let request_id = request_id.into();
    ResultMessage::new(
        request_id.clone(),
        task_id,
        TaskOutcome::NotExecuted,
        None,
        Some(ErrorObject::new(
            ErrorCode::ETaskNotStarted,
            format!("unsupported action {}", action.into()),
            ErrorSource::EdgeAgent,
            request_id,
        )),
    )
}

pub fn result_for_task_error(
    request_id: impl Into<String>,
    task_id: impl Into<String>,
    error: TaskError,
) -> ResultMessage {
    let request_id = request_id.into();
    let (outcome, code, message): (TaskOutcome, ErrorCode, String) = match error {
        TaskError::Cancelled => (
            TaskOutcome::Cancelled,
            ErrorCode::ETaskCancelled,
            "task cancelled".into(),
        ),
        TaskError::TimedOut => {
            let error = ErrorObject::new(
                ErrorCode::ETaskFailed,
                "task timed out",
                ErrorSource::EdgeAgent,
                request_id.clone(),
            )
            .with_details(serde_json::json!({"timed_out": true}))
            .expect("timeout details are an object");
            return ResultMessage::new(request_id, task_id, TaskOutcome::Failed, None, Some(error));
        }
        TaskError::TimedOutWith(timeout_ms) => {
            return result_for_timeout(request_id, task_id.into(), timeout_ms);
        }
        TaskError::TimedOutWithData { timeout_ms, data } => {
            return result_for_timeout_data(request_id, task_id.into(), timeout_ms, *data);
        }
        TaskError::InvalidParams(message) => {
            (TaskOutcome::Failed, ErrorCode::EInvalidParams, message)
        }
        TaskError::AuthUnauthorized {
            message,
            details,
            data,
        } => {
            return ResultMessage::new(
                request_id.clone(),
                task_id,
                TaskOutcome::Failed,
                data.map(|value| *value),
                Some(
                    ErrorObject::new(
                        ErrorCode::EAuthUnauthorized,
                        message,
                        ErrorSource::EdgeAgent,
                        request_id,
                    )
                    .with_details(*details)
                    .expect("authentication details are an object"),
                ),
            );
        }
        TaskError::Succeeded(_) => (
            TaskOutcome::Succeeded,
            ErrorCode::ETaskFailed,
            String::new(),
        ),
        TaskError::Failed(message) => (TaskOutcome::Failed, ErrorCode::ETaskFailed, message),
        TaskError::FailedWithDetails { message, details } => {
            let error = ErrorObject::new(
                ErrorCode::ETaskFailed,
                message,
                ErrorSource::EdgeAgent,
                request_id.clone(),
            )
            .with_details(*details)
            .expect("failure details are an object");
            return ResultMessage::new(request_id, task_id, TaskOutcome::Failed, None, Some(error));
        }
    };
    ResultMessage::new(
        request_id.clone(),
        task_id,
        outcome,
        None,
        Some(ErrorObject::new(
            code,
            message,
            ErrorSource::EdgeAgent,
            request_id,
        )),
    )
}

fn result_for_timeout(request_id: String, task_id: String, timeout_ms: u64) -> ResultMessage {
    let error = ErrorObject::new(
        ErrorCode::ETaskFailed,
        "task timed out",
        ErrorSource::EdgeAgent,
        request_id.clone(),
    )
    .with_details(serde_json::json!({"timed_out": true, "timeout_ms": timeout_ms}))
    .expect("timeout details are an object");
    ResultMessage::new(request_id, task_id, TaskOutcome::Failed, None, Some(error))
}

fn result_for_timeout_data(
    request_id: String,
    task_id: String,
    timeout_ms: u64,
    data: serde_json::Value,
) -> ResultMessage {
    let error = ErrorObject::new(
        ErrorCode::ETaskFailed,
        "task timed out",
        ErrorSource::EdgeAgent,
        request_id.clone(),
    )
    .with_details(serde_json::json!({"timed_out": true, "timeout_ms": timeout_ms}))
    .expect("timeout details are an object");
    ResultMessage::new(
        request_id,
        task_id,
        TaskOutcome::Failed,
        Some(data),
        Some(error),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct RunningGuard(Arc<AtomicBool>);

    impl Drop for RunningGuard {
        fn drop(&mut self) {
            self.0.store(false, Ordering::SeqCst);
        }
    }
    use tokio::time::sleep;

    #[tokio::test]
    async fn full_slow_lane_returns_busy_without_blocking_fast_lane() {
        let runner = Runner::new(1, 2, 1, 1);
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let started = Arc::new(tokio::sync::Notify::new());
        let started_in_job = started.clone();
        let first = runner
            .submit(
                TaskSpec::new("slow-1", Lane::Slow, Duration::from_secs(1)),
                async move {
                    started_in_job.notify_one();
                    let _ = release_rx.await;
                    Ok(())
                },
            )
            .unwrap();
        started.notified().await;
        let _second = runner
            .submit(
                TaskSpec::new("slow-2", Lane::Slow, Duration::from_secs(1)),
                async { Ok(()) },
            )
            .unwrap();
        let _third = runner
            .submit(
                TaskSpec::new("slow-3", Lane::Slow, Duration::from_secs(1)),
                async { Ok(()) },
            )
            .unwrap();
        assert!(matches!(
            runner.submit(
                TaskSpec::new("slow-4", Lane::Slow, Duration::from_secs(1)),
                async { Ok(()) }
            ),
            Err(SubmitError::Busy)
        ));
        assert!(
            runner
                .submit(
                    TaskSpec::new("fast", Lane::Fast, Duration::from_secs(1)),
                    async { Ok(()) }
                )
                .is_ok()
        );
        let _ = release_tx.send(());
        drop(first);
    }

    #[tokio::test]
    async fn context_progress_and_delayed_heartbeat_are_emitted() {
        let runner = Runner::new(1, 1, 1, 1);
        let mut task = runner
            .submit_with_context(
                TaskSpec {
                    heartbeat_interval: Duration::from_millis(20),
                    ..TaskSpec::new("progress", Lane::Fast, Duration::from_secs(1))
                },
                |context| async move {
                    context.progress("started").await;
                    sleep(Duration::from_millis(35)).await;
                    Ok(())
                },
            )
            .unwrap();
        assert!(matches!(
            task.recv().await,
            Some(TaskEvent::Progress { phase, .. }) if phase == "started"
        ));
        assert!(matches!(
            task.recv().await,
            Some(TaskEvent::Heartbeat { .. })
        ));
        assert!(matches!(
            task.recv().await,
            Some(TaskEvent::Finished {
                outcome: TaskOutcome::Succeeded
            })
        ));
    }

    #[tokio::test]
    async fn zero_heartbeat_is_disabled_and_panic_has_failed_terminal_event() {
        let runner = Runner::new(1, 1, 1, 1);
        let mut panic_task = runner
            .submit(
                TaskSpec::new("panic", Lane::Fast, Duration::from_secs(1)),
                async { panic!("test panic") },
            )
            .unwrap();
        assert!(matches!(
            panic_task.recv().await,
            Some(TaskEvent::Finished {
                outcome: TaskOutcome::Failed
            })
        ));
        let mut task = runner
            .submit(
                TaskSpec {
                    heartbeat_interval: Duration::ZERO,
                    ..TaskSpec::new("zero", Lane::Fast, Duration::from_secs(1))
                },
                async {
                    sleep(Duration::from_millis(10)).await;
                    Ok(())
                },
            )
            .unwrap();
        assert!(matches!(
            task.recv().await,
            Some(TaskEvent::Finished {
                outcome: TaskOutcome::Succeeded
            })
        ));
    }

    #[tokio::test]
    async fn cancellation_stops_running_and_queued_jobs_and_recovers_factory_panic() {
        let runner = Runner::new(2, 1, 1, 1);
        let running = Arc::new(AtomicBool::new(false));
        let running_job = running.clone();
        let mut task = runner
            .submit(
                TaskSpec::new("running", Lane::Fast, Duration::from_secs(1)),
                async move {
                    running_job.store(true, Ordering::SeqCst);
                    let _guard = RunningGuard(running_job.clone());
                    sleep(Duration::from_secs(5)).await;
                    Ok(())
                },
            )
            .unwrap();
        tokio::task::yield_now().await;
        task.cancel();
        assert_eq!(
            task.recv().await,
            Some(TaskEvent::Finished {
                outcome: TaskOutcome::Cancelled
            })
        );
        sleep(Duration::from_millis(10)).await;
        assert!(!running.load(Ordering::SeqCst));
        sleep(Duration::from_millis(10)).await;

        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let blocker = runner
            .submit(
                TaskSpec::new("blocker", Lane::Fast, Duration::from_secs(1)),
                async move {
                    let _ = release_rx.await;
                    Ok(())
                },
            )
            .unwrap();
        let queued_ran = Arc::new(AtomicBool::new(false));
        let queued_flag = queued_ran.clone();
        let mut queued = runner
            .submit(
                TaskSpec::new("queued", Lane::Fast, Duration::from_secs(1)),
                async move {
                    queued_flag.store(true, Ordering::SeqCst);
                    Ok(())
                },
            )
            .unwrap();
        queued.cancel();
        let _ = release_tx.send(());
        drop(blocker);
        assert_eq!(
            queued.recv().await,
            Some(TaskEvent::Finished {
                outcome: TaskOutcome::Cancelled
            })
        );
        assert!(!queued_ran.load(Ordering::SeqCst));

        let mut panic_factory = runner
            .submit_with_context(
                TaskSpec::new("factory", Lane::Fast, Duration::from_secs(1)),
                |_ctx| -> Job { panic!("factory panic") },
            )
            .unwrap();
        assert_eq!(
            panic_factory.recv().await,
            Some(TaskEvent::Finished {
                outcome: TaskOutcome::Failed
            })
        );
        assert!(
            runner
                .submit(
                    TaskSpec::new("after-factory", Lane::Fast, Duration::from_secs(1)),
                    async { Ok(()) }
                )
                .is_ok()
        );
    }

    #[test]
    fn maps_queue_and_progress_events_to_protocol_frames() {
        let busy = serde_json::to_value(Runner::busy_result("request", "task")).unwrap();
        assert_eq!(busy["outcome"], "busy");
        assert_eq!(busy["error"]["code"], "E_BUSY");
        let progress = progress_message_from_event(
            "request",
            "task",
            TaskEvent::Progress {
                phase: "running".into(),
                elapsed_ms: 12,
            },
        )
        .unwrap();
        assert_eq!(progress.task_id, "task");
        assert_eq!(progress.phase, "running");
    }

    #[test]
    fn invalid_params_results_are_failed_with_e_invalid_params() {
        let result = task_result_from_event(
            "req-1",
            "task-1",
            TaskEvent::FinishedWithError {
                outcome: TaskOutcome::NotExecuted,
                message: "bad params".into(),
            },
        )
        .expect("terminal event");
        assert_eq!(result.outcome, TaskOutcome::Failed);
        let error = result.error.expect("error");
        assert_eq!(error.code(), ErrorCode::EInvalidParams);
        assert_eq!(error.message(), "bad params");
    }

    #[test]
    fn failed_task_details_are_preserved() {
        let details = serde_json::json!({
            "items": [{"index": 0, "ok": false, "code": "E_INTERNAL", "message": "HTTP 500"}],
            "failed_index": 0,
            "succeeded": false
        });
        let result = task_result_from_event(
            "req-1",
            "task-1",
            TaskEvent::FinishedWithFailure {
                message: "批量第 1 条失败，后续未执行".into(),
                details: details.clone(),
            },
        )
        .expect("terminal event");
        assert_eq!(result.outcome, TaskOutcome::Failed);
        assert!(result.data.is_none());
        let error = result.error.expect("error");
        assert_eq!(error.code(), ErrorCode::ETaskFailed);
        assert_eq!(error.message(), "批量第 1 条失败，后续未执行");
        assert_eq!(error.details(), Some(&details));
    }
}
