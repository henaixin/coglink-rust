use coglink_protocol::TaskOutcome;
use std::future::Future;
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
    Progress { phase: String, elapsed_ms: u64 },
    Heartbeat { elapsed_ms: u64 },
    Finished { outcome: TaskOutcome },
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
    Failed(String),
}

pub type Job = Pin<Box<dyn Future<Output = Result<(), TaskError>> + Send + 'static>>;

#[derive(Clone)]
pub struct Runner {
    fast_tx: mpsc::Sender<WorkItem>,
    slow_tx: mpsc::Sender<WorkItem>,
}

struct WorkItem {
    spec: TaskSpec,
    job: Job,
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
        let (events_tx, events_rx) = mpsc::channel(16);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let item = WorkItem {
            spec: spec.clone(),
            job: Box::pin(job),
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
}

async fn worker(receiver: Arc<tokio::sync::Mutex<mpsc::Receiver<WorkItem>>>) {
    loop {
        let item = receiver.lock().await.recv().await;
        let Some(item) = item else { return };
        run_item(item).await;
    }
}

async fn run_item(mut item: WorkItem) {
    let started = Instant::now();
    let result = tokio::time::timeout(item.spec.deadline, async {
        tokio::select! {
            result = &mut item.job => result,
            _ = item.cancel.changed() => Err(TaskError::Cancelled),
            _ = heartbeat_loop(&item.events, item.spec.heartbeat_interval, started) => unreachable!(),
        }
    }).await;
    let outcome = match result {
        Ok(Ok(())) => TaskOutcome::Succeeded,
        Ok(Err(TaskError::Cancelled)) => TaskOutcome::Cancelled,
        Ok(Err(TaskError::TimedOut)) | Err(_) | Ok(Err(TaskError::Failed(_))) => {
            TaskOutcome::Failed
        }
    };
    let _ = item.events.send(TaskEvent::Finished { outcome }).await;
}

async fn heartbeat_loop(events: &mpsc::Sender<TaskEvent>, interval: Duration, started: Instant) {
    let mut ticker = tokio::time::interval(interval.max(Duration::from_millis(1)));
    loop {
        ticker.tick().await;
        let _ = events
            .send(TaskEvent::Heartbeat {
                elapsed_ms: started.elapsed().as_millis() as u64,
            })
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
        let fast = runner
            .submit(
                TaskSpec::new("fast", Lane::Fast, Duration::from_secs(1)),
                async { Ok(()) },
            )
            .unwrap();
        assert_eq!(fast.task_id, "fast");
        let _ = release_tx.send(());
        drop(first);
    }

    #[tokio::test]
    async fn cancellation_produces_terminal_event() {
        let runner = Runner::new(1, 1, 1, 1);
        let mut task = runner
            .submit(
                TaskSpec::new("cancel", Lane::Fast, Duration::from_secs(1)),
                async {
                    sleep(Duration::from_secs(5)).await;
                    Ok(())
                },
            )
            .unwrap();
        task.cancel();
        assert_eq!(
            task.recv().await,
            Some(TaskEvent::Finished {
                outcome: TaskOutcome::Cancelled
            })
        );
    }
}
