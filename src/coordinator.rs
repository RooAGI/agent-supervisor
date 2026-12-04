//! Event-driven in-memory coordination state for the long-lived Supervisor
//! service. The service transport authenticates callers and translates its
//! wire messages into these typed commands; this module owns state ordering,
//! attempt generations, deadlines, and non-blocking event publication.

// These internal command handlers mirror the service protocol's field sets;
// some recovery and coordinator operations are intentionally reserved for
// service routes that are not enabled in every build configuration.
#![allow(dead_code)]
#![allow(clippy::too_many_arguments)]

use crate::coordinator_store::{
    CommitOutcome, CoordinatorStore, CoordinatorStoreError, RecoveryDiagnostics, RecoveryState,
    ReservationOutcome, RestartClassification,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::time::{sleep_until, Instant};

const COMMAND_CAPACITY: usize = 256;
const EVENT_CAPACITY: usize = 256;
const MAX_RETAINED_REPORTS: usize = 64;
const MAX_RETAINED_COORDINATOR_EVENTS: usize = 256;
const MAX_REPORT_DETAIL_BYTES: usize = 32 * 1024;
/// Every change persists the whole snapshot, and the store caps a snapshot at
/// 4 MiB, so finished records cannot be kept forever. These bound how many
/// finished runs (with their activities and attempts) and exited processes the
/// snapshot keeps; records still in use are always kept.
const MAX_RETAINED_FINISHED_RUNS: usize = 128;
const MAX_RETAINED_EXITED_PROCESSES: usize = 256;
const HEALTH_STALE_AFTER: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) enum ExecutionStatus {
    Queued,
    Running,
    Succeeded,
    Failed,
    Cancelled,
    Blocked,
    Unknown,
}

impl ExecutionStatus {
    fn terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) enum ActivityStatus {
    Queued,
    Running,
    WaitingForInput,
    WaitingForApproval,
    Succeeded,
    Failed,
    Cancelled,
    TimedOut,
    Blocked,
    Unknown,
}

impl ActivityStatus {
    fn terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Cancelled | Self::TimedOut
        )
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Health {
    Unknown,
    Healthy,
    Stale,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) enum CancellationState {
    None,
    Requested,
    Delivered,
    Completed,
    Failed,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RunRecord {
    pub run_id: String,
    pub manager_id: String,
    pub status: ExecutionStatus,
    pub context: Value,
    pub revision: u64,
    pub updated_at_ms: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ActivityRecord {
    pub activity_id: String,
    pub run_id: String,
    pub kind: String,
    pub status: ActivityStatus,
    pub health: Health,
    pub last_contact_at_ms: Option<u64>,
    pub waiting_reason: Option<String>,
    pub revision: u64,
    pub updated_at_ms: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AttemptReport {
    pub status: ExecutionStatus,
    pub detail: Value,
    pub revision: u64,
    pub reported_at_ms: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AttemptRecord {
    pub attempt_id: String,
    pub activity_id: String,
    pub run_id: String,
    pub generation: u64,
    pub status: ExecutionStatus,
    pub cancellation: CancellationState,
    pub process_ids: Vec<String>,
    pub reports: Vec<AttemptReport>,
    pub revision: u64,
    pub updated_at_ms: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ProcessRecord {
    pub process_id: String,
    pub run_id: Option<String>,
    pub attempt_id: Option<String>,
    pub alive: bool,
    pub exit_status: Option<String>,
    pub revision: u64,
    pub updated_at_ms: u64,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CoordinatorSnapshot {
    pub manager_id: String,
    pub epoch: String,
    pub cursor: u64,
    pub revision: u64,
    pub runs: Vec<RunRecord>,
    pub activities: Vec<ActivityRecord>,
    pub attempts: Vec<AttemptRecord>,
    pub processes: Vec<ProcessRecord>,
    pub counts: CoordinatorCounts,
    #[serde(default)]
    pub recovery: Option<CoordinatorRecoveryInfo>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CoordinatorRecoveryInfo {
    pub previous_epoch: Option<String>,
    pub attempts: Vec<RecoveredAttemptInfo>,
    pub diagnostics: RecoveryDiagnostics,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RecoveredAttemptInfo {
    pub attempt_id: String,
    pub generation: u64,
    pub classification: RestartClassification,
    pub reason: String,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CoordinatorCounts {
    pub runs: usize,
    pub active_runs: usize,
    pub activities: usize,
    pub active_activities: usize,
    pub attempts: usize,
    pub active_attempts: usize,
    pub processes: usize,
    pub active_processes: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CoordinatorEvent {
    pub sequence: u64,
    pub cursor: u64,
    pub epoch: String,
    pub kind: String,
    pub run_id: Option<String>,
    pub activity_id: Option<String>,
    pub attempt_id: Option<String>,
    pub process_id: Option<String>,
    pub revision: u64,
    pub occurred_at_ms: u64,
    pub detail: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CoordinatorReplay {
    pub epoch: String,
    pub cursor: u64,
    pub resync_required: bool,
    pub events: Vec<CoordinatorEvent>,
}

/// Why a change could not be written to the journal.
#[derive(Debug)]
enum PersistFailure {
    /// The snapshot or another part of the record is over the store's bound;
    /// dropping finished records can make it fit.
    TooLarge,
    Other(String),
}

impl fmt::Display for PersistFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge => f.write_str(
                "the record exceeds the journal's size bound even with only records in use kept",
            ),
            Self::Other(message) => f.write_str(message),
        }
    }
}

#[derive(Debug)]
pub(crate) enum CoordinatorError {
    Closed,
    NotFound(&'static str),
    InvalidParent(&'static str),
    StaleGeneration,
    TerminalTransition,
    InvalidReport,
    Persistence,
    IdempotencyConflict,
    Workflow(String),
}

impl fmt::Display for CoordinatorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => f.write_str("coordinator loop is closed"),
            Self::NotFound(kind) => write!(f, "unknown {kind}"),
            Self::InvalidParent(kind) => write!(f, "invalid parent for {kind}"),
            Self::StaleGeneration => f.write_str("attempt generation is stale"),
            Self::TerminalTransition => f.write_str("terminal state cannot be replaced"),
            Self::InvalidReport => f.write_str("report detail exceeds the size limit"),
            Self::Persistence => {
                f.write_str("coordinator persistence failed; reopen the service to recover")
            }
            Self::IdempotencyConflict => {
                f.write_str("request ID was already committed with a different command")
            }
            Self::Workflow(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for CoordinatorError {}

/// A command handle for the event loop. The service keeps one handle for its
/// lifetime and uses `snapshot()` after reconnect; broadcast receivers are
/// deliberately lossy and must resync from the watched snapshot on lag.
#[derive(Clone)]
pub(crate) struct CoordinatorHandle {
    commands: mpsc::Sender<Command>,
    snapshot: watch::Receiver<CoordinatorSnapshot>,
    events: broadcast::Sender<CoordinatorEvent>,
    startup: watch::Receiver<i8>,
}

impl CoordinatorHandle {
    pub(crate) fn spawn(manager_id: impl Into<String>) -> Self {
        Self::spawn_inner(manager_id.into(), None, None)
    }

    pub(crate) fn spawn_persistent(
        manager_id: impl Into<String>,
        store: CoordinatorStore,
        recovered: RecoveryState,
    ) -> Self {
        Self::spawn_inner(manager_id.into(), Some(store), Some(recovered))
    }

    fn spawn_inner(
        manager_id: String,
        store: Option<CoordinatorStore>,
        recovered: Option<RecoveryState>,
    ) -> Self {
        let (commands, receiver) = mpsc::channel(COMMAND_CAPACITY);
        let (snapshot_tx, snapshot) = watch::channel(CoordinatorSnapshot {
            manager_id: manager_id.clone(),
            epoch: manager_id.clone(),
            ..CoordinatorSnapshot::default()
        });
        let (events, _) = broadcast::channel(EVENT_CAPACITY);
        let (startup_tx, startup) = watch::channel(0i8);
        let actor = CoordinatorActor::new(
            manager_id,
            snapshot_tx,
            events.clone(),
            store.map(|store| Arc::new(Mutex::new(store))),
            recovered,
        );
        tokio::spawn(actor.run(receiver, startup_tx));
        Self {
            commands,
            snapshot,
            events,
            startup,
        }
    }

    pub(crate) async fn wait_ready(&self) -> Result<(), CoordinatorError> {
        let mut startup = self.startup.clone();
        loop {
            match *startup.borrow() {
                1 => return Ok(()),
                -1 => return Err(CoordinatorError::Persistence),
                _ => {}
            }
            startup
                .changed()
                .await
                .map_err(|_| CoordinatorError::Closed)?;
        }
    }

    pub(crate) fn snapshot(&self) -> CoordinatorSnapshot {
        self.snapshot.borrow().clone()
    }

    pub(crate) fn subscribe_snapshots(&self) -> watch::Receiver<CoordinatorSnapshot> {
        self.snapshot.clone()
    }

    pub(crate) fn subscribe(&self) -> broadcast::Receiver<CoordinatorEvent> {
        self.events.subscribe()
    }

    /// Subscribe before reading replay so changes between those operations
    /// remain observable. Consumers discard live events at or below the
    /// replay cursor; a lag or explicit resync result requires a fresh
    /// snapshot.
    pub(crate) async fn subscribe_from(
        &self,
        epoch: String,
        cursor: u64,
    ) -> (broadcast::Receiver<CoordinatorEvent>, CoordinatorReplay) {
        let receiver = self.subscribe();
        let replay = self
            .request(|reply| Command::Replay {
                epoch,
                cursor,
                reply,
            })
            .await
            .unwrap_or_else(|_| CoordinatorReplay {
                epoch: String::new(),
                cursor: 0,
                resync_required: true,
                events: Vec::new(),
            });
        (receiver, replay)
    }

    pub(crate) async fn register_run(&self, context: Value) -> Result<RunRecord, CoordinatorError> {
        self.request(|reply| Command::RegisterRun {
            request_id: new_id(),
            context,
            reply,
        })
        .await
    }

    pub(crate) async fn register_run_with_id(
        &self,
        request_id: String,
        context: Value,
    ) -> Result<RunRecord, CoordinatorError> {
        self.request(|reply| Command::RegisterRun {
            request_id,
            context,
            reply,
        })
        .await
    }

    pub(crate) async fn register_activity(
        &self,
        run_id: String,
        kind: String,
    ) -> Result<ActivityRecord, CoordinatorError> {
        self.request(|reply| Command::RegisterActivity {
            request_id: new_id(),
            run_id,
            kind,
            reply,
        })
        .await
    }

    pub(crate) async fn register_activity_with_id(
        &self,
        request_id: String,
        run_id: String,
        kind: String,
    ) -> Result<ActivityRecord, CoordinatorError> {
        self.request(|reply| Command::RegisterActivity {
            request_id,
            run_id,
            kind,
            reply,
        })
        .await
    }

    pub(crate) async fn register_attempt(
        &self,
        activity_id: String,
    ) -> Result<AttemptRecord, CoordinatorError> {
        self.request(|reply| Command::RegisterAttempt {
            request_id: new_id(),
            activity_id,
            reply,
        })
        .await
    }

    pub(crate) async fn register_attempt_with_id(
        &self,
        request_id: String,
        activity_id: String,
    ) -> Result<AttemptRecord, CoordinatorError> {
        self.request(|reply| Command::RegisterAttempt {
            request_id,
            activity_id,
            reply,
        })
        .await
    }

    pub(crate) async fn report_attempt(
        &self,
        attempt_id: String,
        generation: u64,
        status: ExecutionStatus,
        detail: Value,
    ) -> Result<AttemptRecord, CoordinatorError> {
        self.request(|reply| Command::ReportAttempt {
            request_id: new_id(),
            attempt_id,
            generation,
            status,
            detail,
            reply,
        })
        .await
    }

    pub(crate) async fn report_attempt_with_id(
        &self,
        request_id: String,
        attempt_id: String,
        generation: u64,
        status: ExecutionStatus,
        detail: Value,
    ) -> Result<AttemptRecord, CoordinatorError> {
        self.request(|reply| Command::ReportAttempt {
            request_id,
            attempt_id,
            generation,
            status,
            detail,
            reply,
        })
        .await
    }

    pub(crate) async fn request_cancel(
        &self,
        attempt_id: String,
        generation: u64,
    ) -> Result<AttemptRecord, CoordinatorError> {
        self.request(|reply| Command::RequestCancel {
            request_id: new_id(),
            attempt_id,
            generation,
            reply,
        })
        .await
    }

    pub(crate) async fn request_cancel_with_id(
        &self,
        request_id: String,
        attempt_id: String,
        generation: u64,
    ) -> Result<AttemptRecord, CoordinatorError> {
        self.request(|reply| Command::RequestCancel {
            request_id,
            attempt_id,
            generation,
            reply,
        })
        .await
    }

    pub(crate) async fn mark_cancel_delivered(
        &self,
        attempt_id: String,
        generation: u64,
    ) -> Result<AttemptRecord, CoordinatorError> {
        self.request(|reply| Command::MarkCancelDelivered {
            request_id: new_id(),
            attempt_id,
            generation,
            reply,
        })
        .await
    }

    pub(crate) async fn mark_cancel_delivered_with_id(
        &self,
        request_id: String,
        attempt_id: String,
        generation: u64,
    ) -> Result<AttemptRecord, CoordinatorError> {
        self.request(|reply| Command::MarkCancelDelivered {
            request_id,
            attempt_id,
            generation,
            reply,
        })
        .await
    }

    pub(crate) async fn associate_process(
        &self,
        process_id: String,
        attempt_id: Option<String>,
        generation: Option<u64>,
    ) -> Result<ProcessRecord, CoordinatorError> {
        self.request(|reply| Command::AssociateProcess {
            request_id: new_id(),
            process_id,
            attempt_id,
            generation,
            reply,
        })
        .await
    }

    pub(crate) async fn associate_process_with_id(
        &self,
        request_id: String,
        process_id: String,
        attempt_id: Option<String>,
        generation: Option<u64>,
    ) -> Result<ProcessRecord, CoordinatorError> {
        self.request(|reply| Command::AssociateProcess {
            request_id,
            process_id,
            attempt_id,
            generation,
            reply,
        })
        .await
    }

    /// Call after a process stream has finished draining and the child has
    /// been reaped. It can wait for coordinator queue capacity without
    /// stalling stdout/stderr draining.
    pub(crate) async fn process_exited(
        &self,
        process_id: String,
        exit_status: String,
    ) -> Result<ProcessRecord, CoordinatorError> {
        self.request(|reply| Command::ProcessExited {
            request_id: new_id(),
            process_id,
            exit_status,
            reply,
        })
        .await
    }

    pub(crate) async fn process_exited_with_id(
        &self,
        request_id: String,
        process_id: String,
        exit_status: String,
    ) -> Result<ProcessRecord, CoordinatorError> {
        self.request(|reply| Command::ProcessExited {
            request_id,
            process_id,
            exit_status,
            reply,
        })
        .await
    }

    pub(crate) async fn set_waiting(
        &self,
        request_id: String,
        activity_id: String,
        reason: Option<String>,
        status: ActivityStatus,
    ) -> Result<ActivityRecord, CoordinatorError> {
        self.request(|reply| Command::SetActivityStatus {
            request_id,
            activity_id,
            reason: reason.clone(),
            status,
            reply,
        })
        .await
    }

    pub(crate) async fn set_run_status(
        &self,
        request_id: String,
        run_id: String,
        status: ExecutionStatus,
    ) -> Result<RunRecord, CoordinatorError> {
        self.request(|reply| Command::SetRunStatus {
            request_id,
            run_id,
            status,
            reply,
        })
        .await
    }

    pub(crate) async fn set_activity_timeout(
        &self,
        request_id: String,
        activity_id: String,
        timeout: Duration,
    ) -> Result<(), CoordinatorError> {
        self.request(|reply| Command::SetActivityTimeout {
            request_id,
            activity_id,
            timeout_ms: timeout.as_millis().min(u64::MAX as u128) as u64,
            deadline: Instant::now() + timeout,
            reply,
        })
        .await
    }

    pub(crate) async fn reserve_launch_with_id(
        &self,
        request_id: String,
        command_fingerprint: Value,
    ) -> Result<ReservationOutcome, CoordinatorError> {
        self.request(|reply| Command::ReserveLaunch {
            request_id,
            command_fingerprint,
            reply,
        })
        .await
    }

    pub(crate) async fn complete_launch_reservation_with_id(
        &self,
        request_id: String,
        result: Value,
    ) -> Result<CommitOutcome, CoordinatorError> {
        self.request(|reply| Command::CompleteLaunchReservation {
            request_id,
            result,
            reply,
        })
        .await
    }

    async fn request<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<Result<T, CoordinatorError>>) -> Command,
    ) -> Result<T, CoordinatorError> {
        let (reply, receive) = oneshot::channel();
        self.commands
            .send(make(reply))
            .await
            .map_err(|_| CoordinatorError::Closed)?;
        receive.await.map_err(|_| CoordinatorError::Closed)?
    }
}

enum Command {
    RegisterRun {
        request_id: String,
        context: Value,
        reply: oneshot::Sender<Result<RunRecord, CoordinatorError>>,
    },
    RegisterActivity {
        request_id: String,
        run_id: String,
        kind: String,
        reply: oneshot::Sender<Result<ActivityRecord, CoordinatorError>>,
    },
    RegisterAttempt {
        request_id: String,
        activity_id: String,
        reply: oneshot::Sender<Result<AttemptRecord, CoordinatorError>>,
    },
    ReportAttempt {
        request_id: String,
        attempt_id: String,
        generation: u64,
        status: ExecutionStatus,
        detail: Value,
        reply: oneshot::Sender<Result<AttemptRecord, CoordinatorError>>,
    },
    RequestCancel {
        request_id: String,
        attempt_id: String,
        generation: u64,
        reply: oneshot::Sender<Result<AttemptRecord, CoordinatorError>>,
    },
    MarkCancelDelivered {
        request_id: String,
        attempt_id: String,
        generation: u64,
        reply: oneshot::Sender<Result<AttemptRecord, CoordinatorError>>,
    },
    AssociateProcess {
        request_id: String,
        process_id: String,
        attempt_id: Option<String>,
        generation: Option<u64>,
        reply: oneshot::Sender<Result<ProcessRecord, CoordinatorError>>,
    },
    ProcessExited {
        request_id: String,
        process_id: String,
        exit_status: String,
        reply: oneshot::Sender<Result<ProcessRecord, CoordinatorError>>,
    },
    SetActivityStatus {
        request_id: String,
        activity_id: String,
        reason: Option<String>,
        status: ActivityStatus,
        reply: oneshot::Sender<Result<ActivityRecord, CoordinatorError>>,
    },
    SetRunStatus {
        request_id: String,
        run_id: String,
        status: ExecutionStatus,
        reply: oneshot::Sender<Result<RunRecord, CoordinatorError>>,
    },
    Replay {
        epoch: String,
        cursor: u64,
        reply: oneshot::Sender<Result<CoordinatorReplay, CoordinatorError>>,
    },
    SetActivityTimeout {
        request_id: String,
        activity_id: String,
        timeout_ms: u64,
        deadline: Instant,
        reply: oneshot::Sender<Result<(), CoordinatorError>>,
    },
    ReserveLaunch {
        request_id: String,
        command_fingerprint: Value,
        reply: oneshot::Sender<Result<ReservationOutcome, CoordinatorError>>,
    },
    CompleteLaunchReservation {
        request_id: String,
        result: Value,
        reply: oneshot::Sender<Result<CommitOutcome, CoordinatorError>>,
    },
}

struct CoordinatorActor {
    manager_id: String,
    revision: u64,
    sequence: u64,
    retained_events: std::collections::VecDeque<CoordinatorEvent>,
    runs: BTreeMap<String, RunRecord>,
    activities: BTreeMap<String, ActivityRecord>,
    attempts: BTreeMap<String, AttemptRecord>,
    processes: BTreeMap<String, ProcessRecord>,
    latest_generation: HashMap<String, u64>,
    activity_contact_deadlines: HashMap<String, Instant>,
    activity_timeouts: HashMap<String, (Instant, Option<u64>)>,
    store: Option<Arc<Mutex<CoordinatorStore>>>,
    recovery: Option<CoordinatorRecoveryInfo>,
    persistence_failed: bool,
    active_request_id: String,
    active_command: Value,
    snapshot_tx: watch::Sender<CoordinatorSnapshot>,
    event_tx: broadcast::Sender<CoordinatorEvent>,
}

impl CoordinatorActor {
    fn new(
        manager_id: String,
        snapshot_tx: watch::Sender<CoordinatorSnapshot>,
        event_tx: broadcast::Sender<CoordinatorEvent>,
        store: Option<Arc<Mutex<CoordinatorStore>>>,
        recovered: Option<RecoveryState>,
    ) -> Self {
        let mut actor = Self {
            manager_id,
            revision: 0,
            sequence: 0,
            retained_events: std::collections::VecDeque::new(),
            runs: BTreeMap::new(),
            activities: BTreeMap::new(),
            attempts: BTreeMap::new(),
            processes: BTreeMap::new(),
            latest_generation: HashMap::new(),
            activity_contact_deadlines: HashMap::new(),
            activity_timeouts: HashMap::new(),
            store,
            recovery: None,
            persistence_failed: false,
            active_request_id: String::new(),
            active_command: Value::Null,
            snapshot_tx,
            event_tx,
        };
        if let Some(recovered) = recovered {
            actor.restore(recovered);
        }
        actor
    }

    fn restore(&mut self, recovered: RecoveryState) {
        self.recovery = Some(CoordinatorRecoveryInfo {
            previous_epoch: recovered.previous_epoch,
            attempts: recovered
                .recovered_attempts
                .into_iter()
                .map(|attempt| RecoveredAttemptInfo {
                    attempt_id: attempt.attempt_id,
                    generation: attempt.generation,
                    classification: attempt.classification,
                    reason: attempt.reason,
                })
                .collect(),
            diagnostics: recovered.diagnostics,
        });
        let Some(snapshot) = recovered
            .snapshot
            .as_ref()
            .and_then(|value| serde_json::from_value::<CoordinatorSnapshot>(value.clone()).ok())
        else {
            return;
        };
        self.runs = snapshot
            .runs
            .into_iter()
            .map(|mut run| {
                if !run.status.terminal() {
                    run.status = ExecutionStatus::Unknown;
                }
                run.manager_id = self.manager_id.clone();
                (run.run_id.clone(), run)
            })
            .collect();
        self.activities = snapshot
            .activities
            .into_iter()
            .map(|mut activity| {
                if !activity.status.terminal() {
                    activity.status = ActivityStatus::Unknown;
                    activity.health = Health::Stale;
                    activity.waiting_reason = Some(
                        "service restarted; prior activity state requires reconciliation"
                            .to_owned(),
                    );
                }
                (activity.activity_id.clone(), activity)
            })
            .collect();
        self.attempts = snapshot
            .attempts
            .into_iter()
            .map(|mut attempt| {
                if !attempt.status.terminal() {
                    attempt.status = ExecutionStatus::Unknown;
                }
                let current = self
                    .latest_generation
                    .entry(attempt.activity_id.clone())
                    .or_insert(0);
                *current = (*current).max(attempt.generation);
                (attempt.attempt_id.clone(), attempt)
            })
            .collect();
        // Never restore process ownership from an old PID or process record.
        self.processes.clear();
        self.publish_snapshot();
    }

    async fn reserve_launch(
        &mut self,
        request_id: &str,
        command_fingerprint: Value,
    ) -> Result<ReservationOutcome, CoordinatorError> {
        let store = self.store.as_ref().ok_or(CoordinatorError::Persistence)?;
        let store = Arc::clone(store);
        let request_id = request_id.to_owned();
        let operation = tokio::task::spawn_blocking(move || {
            let mut store = store.lock().map_err(|_| CoordinatorError::Persistence)?;
            let result = store
                .reserve_command(&request_id, command_fingerprint)
                .map_err(map_store_error);
            Ok::<_, CoordinatorError>((result, store.diagnostics()))
        })
        .await
        .map_err(|_| CoordinatorError::Persistence)?;
        let (result, diagnostics) = operation?;
        if let Some(recovery) = self.recovery.as_mut() {
            recovery.diagnostics = diagnostics;
        }
        result
    }

    async fn complete_launch_reservation(
        &mut self,
        request_id: &str,
        result: Value,
    ) -> Result<CommitOutcome, CoordinatorError> {
        let store = self.store.as_ref().ok_or(CoordinatorError::Persistence)?;
        let store = Arc::clone(store);
        let request_id = request_id.to_owned();
        let operation = tokio::task::spawn_blocking(move || {
            let mut store = store.lock().map_err(|_| CoordinatorError::Persistence)?;
            let result = store
                .complete_reservation(&request_id, result)
                .map_err(map_store_error);
            Ok::<_, CoordinatorError>((result, store.diagnostics()))
        })
        .await
        .map_err(|_| CoordinatorError::Persistence)?;
        let (result, diagnostics) = operation?;
        if let Some(recovery) = self.recovery.as_mut() {
            recovery.diagnostics = diagnostics;
        }
        result
    }

    async fn run(mut self, mut commands: mpsc::Receiver<Command>, startup: watch::Sender<i8>) {
        startup.send_replace(1);
        loop {
            let next_deadline = self.next_deadline();
            if let Some(deadline) = next_deadline {
                tokio::select! {
                    command = commands.recv() => match command {
                        Some(command) => {
                            self.handle(command).await;
                            if self.persistence_failed { break; }
                        },
                        None => break,
                    },
                    _ = sleep_until(deadline) => {
                        self.active_request_id = format!("internal:{}:{}", self.manager_id, self.sequence.saturating_add(1));
                        self.active_command = json!({"type":"deadline"});
                        self.expire_deadlines(Instant::now()).await;
                        if self.persistence_failed { break; }
                    },
                }
            } else if let Some(command) = commands.recv().await {
                self.handle(command).await;
                if self.persistence_failed {
                    break;
                }
            } else {
                break;
            }
        }
        if self.persistence_failed {
            Self::refuse_after_persistence_failure(commands).await;
        }
    }

    /// Once a change could not be persisted, memory and the journal disagree,
    /// so no further command may run. Callers are told persistence failed
    /// rather than that the loop is closed, so the cause stays visible.
    async fn refuse_after_persistence_failure(mut commands: mpsc::Receiver<Command>) {
        while let Some(command) = commands.recv().await {
            command.reply_error(CoordinatorError::Persistence);
        }
    }

    async fn handle(&mut self, command: Command) {
        // Reservation commands must query the store's reservation state even
        // after completion: their stored receipt contains the launch
        // fingerprint, while `ReserveLaunch::durable_payload` is the wire
        // command wrapper. `reserve_command` performs the correct comparison.
        if !matches!(&command, Command::ReserveLaunch { .. }) {
            if let (Some(request_id), Some(store)) = (command.request_id(), self.store.as_ref()) {
                let request_id = request_id.to_owned();
                let store = Arc::clone(store);
                let receipt = tokio::task::spawn_blocking(move || {
                    store
                        .lock()
                        .map_err(|_| ())
                        .map(|store| store.receipt(&request_id).cloned())
                })
                .await;
                match receipt {
                    Ok(Ok(Some(receipt))) => {
                        if receipt.command != command.durable_payload() {
                            command.reply_error(CoordinatorError::IdempotencyConflict);
                        } else {
                            command.reply_cached(receipt.result);
                        }
                        return;
                    }
                    Ok(Ok(None)) => {}
                    _ => {
                        self.persistence_failed = true;
                        command.reply_error(CoordinatorError::Persistence);
                        return;
                    }
                }
            }
        }
        self.active_request_id = command.request_id().map(str::to_owned).unwrap_or_else(|| {
            format!(
                "internal:{}:{}",
                self.manager_id,
                self.sequence.saturating_add(1)
            )
        });
        self.active_command = command.durable_payload();
        match command {
            Command::RegisterRun { context, reply, .. } => {
                let now = timestamp_ms();
                let run = RunRecord {
                    run_id: uuid::Uuid::new_v4().to_string(),
                    manager_id: self.manager_id.clone(),
                    status: ExecutionStatus::Running,
                    context,
                    revision: 1,
                    updated_at_ms: now,
                };
                self.runs.insert(run.run_id.clone(), run.clone());
                self.changed(
                    "runRegistered",
                    Some(run.run_id.clone()),
                    None,
                    None,
                    None,
                    json!({}),
                )
                .await;
                let result = if self.persistence_failed {
                    Err(CoordinatorError::Persistence)
                } else {
                    Ok(run)
                };
                let _ = reply.send(result);
            }
            Command::RegisterActivity {
                run_id,
                kind,
                reply,
                ..
            } => {
                let result = if !self.runs.contains_key(&run_id) {
                    Err(CoordinatorError::InvalidParent("activity"))
                } else {
                    let now = timestamp_ms();
                    let activity = ActivityRecord {
                        activity_id: uuid::Uuid::new_v4().to_string(),
                        run_id,
                        kind,
                        status: ActivityStatus::Running,
                        health: Health::Unknown,
                        last_contact_at_ms: None,
                        waiting_reason: None,
                        revision: 1,
                        updated_at_ms: now,
                    };
                    self.activities
                        .insert(activity.activity_id.clone(), activity.clone());
                    self.changed(
                        "activityRegistered",
                        Some(activity.run_id.clone()),
                        Some(activity.activity_id.clone()),
                        None,
                        None,
                        json!({}),
                    )
                    .await;
                    if self.persistence_failed {
                        Err(CoordinatorError::Persistence)
                    } else {
                        Ok(activity)
                    }
                };
                let _ = reply.send(result);
            }
            Command::RegisterAttempt {
                activity_id, reply, ..
            } => {
                let result = if let Some(activity) = self.activities.get(&activity_id).cloned() {
                    let generation = self
                        .latest_generation
                        .entry(activity_id.clone())
                        .or_insert(0);
                    *generation = generation.saturating_add(1);
                    let now = timestamp_ms();
                    let attempt = AttemptRecord {
                        attempt_id: uuid::Uuid::new_v4().to_string(),
                        activity_id,
                        run_id: activity.run_id,
                        generation: *generation,
                        status: ExecutionStatus::Running,
                        cancellation: CancellationState::None,
                        process_ids: Vec::new(),
                        reports: Vec::new(),
                        revision: 1,
                        updated_at_ms: now,
                    };
                    self.attempts
                        .insert(attempt.attempt_id.clone(), attempt.clone());
                    self.changed(
                        "attemptRegistered",
                        Some(attempt.run_id.clone()),
                        Some(attempt.activity_id.clone()),
                        Some(attempt.attempt_id.clone()),
                        None,
                        json!({"generation":attempt.generation}),
                    )
                    .await;
                    if self.persistence_failed {
                        Err(CoordinatorError::Persistence)
                    } else {
                        Ok(attempt)
                    }
                } else {
                    Err(CoordinatorError::InvalidParent("attempt"))
                };
                let _ = reply.send(result);
            }
            Command::ReportAttempt {
                attempt_id,
                generation,
                status,
                detail,
                reply,
                ..
            } => {
                let mut result = self
                    .report_attempt(&attempt_id, generation, status, detail)
                    .await;
                if self.persistence_failed {
                    result = Err(CoordinatorError::Persistence);
                }
                let _ = reply.send(result);
            }
            Command::RequestCancel {
                attempt_id,
                generation,
                reply,
                ..
            } => {
                let prior_revision = self
                    .attempts
                    .get(&attempt_id)
                    .map(|attempt| attempt.revision);
                let mut result = self.update_attempt(&attempt_id, generation, |attempt| {
                    if attempt.status.terminal() {
                        return Ok(());
                    }
                    if attempt.cancellation == CancellationState::None {
                        attempt.cancellation = CancellationState::Requested;
                        attempt.revision = attempt.revision.saturating_add(1);
                        attempt.updated_at_ms = timestamp_ms();
                    }
                    Ok(())
                });
                if let Ok(attempt) = &result {
                    if prior_revision != Some(attempt.revision) {
                        self.changed(
                            "attemptCancelRequested",
                            Some(attempt.run_id.clone()),
                            Some(attempt.activity_id.clone()),
                            Some(attempt.attempt_id.clone()),
                            None,
                            json!({"cancellation":attempt.cancellation}),
                        )
                        .await;
                    }
                }
                if self.persistence_failed {
                    result = Err(CoordinatorError::Persistence);
                }
                let _ = reply.send(result);
            }
            Command::MarkCancelDelivered {
                attempt_id,
                generation,
                reply,
                ..
            } => {
                let prior_revision = self
                    .attempts
                    .get(&attempt_id)
                    .map(|attempt| attempt.revision);
                let mut result = self.update_attempt(&attempt_id, generation, |attempt| {
                    if attempt.status.terminal() {
                        return Ok(());
                    }
                    if attempt.cancellation == CancellationState::Requested {
                        attempt.cancellation = CancellationState::Delivered;
                        attempt.revision = attempt.revision.saturating_add(1);
                        attempt.updated_at_ms = timestamp_ms();
                    }
                    Ok(())
                });
                if let Ok(attempt) = &result {
                    if prior_revision != Some(attempt.revision) {
                        self.changed(
                            "attemptCancelDelivered",
                            Some(attempt.run_id.clone()),
                            Some(attempt.activity_id.clone()),
                            Some(attempt.attempt_id.clone()),
                            None,
                            json!({"cancellation":attempt.cancellation}),
                        )
                        .await;
                    }
                }
                if self.persistence_failed {
                    result = Err(CoordinatorError::Persistence);
                }
                let _ = reply.send(result);
            }
            Command::AssociateProcess {
                process_id,
                attempt_id,
                generation,
                reply,
                ..
            } => {
                let mut result = self
                    .associate_process(process_id, attempt_id, generation)
                    .await;
                if self.persistence_failed {
                    result = Err(CoordinatorError::Persistence);
                }
                let _ = reply.send(result);
            }
            Command::ProcessExited {
                process_id,
                exit_status,
                reply,
                ..
            } => {
                let mut result = self.process_exited(&process_id, exit_status).await;
                if self.persistence_failed {
                    result = Err(CoordinatorError::Persistence);
                }
                let _ = reply.send(result);
            }
            Command::SetActivityStatus {
                activity_id,
                reason,
                status,
                reply,
                ..
            } => {
                let mut result = self.set_activity_status(&activity_id, status, reason).await;
                if self.persistence_failed {
                    result = Err(CoordinatorError::Persistence);
                }
                let _ = reply.send(result);
            }
            Command::SetRunStatus {
                run_id,
                status,
                reply,
                ..
            } => {
                let mut result = self.set_run_status(&run_id, status).await;
                if self.persistence_failed {
                    result = Err(CoordinatorError::Persistence);
                }
                let _ = reply.send(result);
            }
            Command::Replay {
                epoch,
                cursor,
                reply,
            } => {
                let result = self.replay(&epoch, cursor);
                let _ = reply.send(Ok(result));
            }
            Command::SetActivityTimeout {
                request_id: _,
                activity_id,
                timeout_ms: _,
                deadline,
                reply,
            } => {
                let result = if let Some(activity) = self.activities.get(&activity_id) {
                    if activity.status.terminal() {
                        Err(CoordinatorError::TerminalTransition)
                    } else {
                        let generation = self.latest_generation.get(&activity_id).copied();
                        self.activity_timeouts
                            .insert(activity_id, (deadline, generation));
                        Ok(())
                    }
                } else {
                    Err(CoordinatorError::NotFound("activity"))
                };
                let _ = reply.send(result);
            }
            Command::ReserveLaunch {
                request_id,
                command_fingerprint,
                reply,
            } => {
                let result = self.reserve_launch(&request_id, command_fingerprint).await;
                let _ = reply.send(result);
            }
            Command::CompleteLaunchReservation {
                request_id,
                result,
                reply,
            } => {
                let result = self.complete_launch_reservation(&request_id, result).await;
                let _ = reply.send(result);
            }
        }
    }

    async fn report_attempt(
        &mut self,
        attempt_id: &str,
        generation: u64,
        status: ExecutionStatus,
        detail: Value,
    ) -> Result<AttemptRecord, CoordinatorError> {
        let detail_size = serde_json::to_vec(&detail).map_or(usize::MAX, |bytes| bytes.len());
        if detail_size > MAX_REPORT_DETAIL_BYTES {
            return Err(CoordinatorError::InvalidReport);
        }
        let prior_revision = self
            .attempts
            .get(attempt_id)
            .ok_or(CoordinatorError::NotFound("attempt"))?
            .revision;
        let attempt = self.update_attempt(attempt_id, generation, |attempt| {
            if attempt.status.terminal() {
                return if attempt.status == status {
                    Ok(())
                } else {
                    Err(CoordinatorError::TerminalTransition)
                };
            }
            attempt.status = status;
            if status == ExecutionStatus::Cancelled
                && attempt.cancellation != CancellationState::None
            {
                attempt.cancellation = CancellationState::Completed;
            } else if status == ExecutionStatus::Failed
                && matches!(
                    attempt.cancellation,
                    CancellationState::Requested | CancellationState::Delivered
                )
            {
                attempt.cancellation = CancellationState::Failed;
            }
            attempt.revision = attempt.revision.saturating_add(1);
            attempt.updated_at_ms = timestamp_ms();
            attempt.reports.push(AttemptReport {
                status,
                detail: detail.clone(),
                revision: attempt.revision,
                reported_at_ms: attempt.updated_at_ms,
            });
            if attempt.reports.len() > MAX_RETAINED_REPORTS {
                attempt.reports.remove(0);
            }
            Ok(())
        })?;
        if attempt.revision != prior_revision {
            self.touch_activity(&attempt.activity_id, None);
            if let Some(activity) = self.activities.get_mut(&attempt.activity_id) {
                activity.status = match status {
                    ExecutionStatus::Queued => ActivityStatus::Queued,
                    ExecutionStatus::Running => ActivityStatus::Running,
                    ExecutionStatus::Succeeded => ActivityStatus::Succeeded,
                    ExecutionStatus::Failed => ActivityStatus::Failed,
                    ExecutionStatus::Cancelled => ActivityStatus::Cancelled,
                    ExecutionStatus::Blocked => ActivityStatus::Blocked,
                    ExecutionStatus::Unknown => ActivityStatus::Unknown,
                };
                activity.waiting_reason = detail
                    .get("reasonCode")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned);
                activity.revision = activity.revision.saturating_add(1);
                activity.updated_at_ms = timestamp_ms();
            }
            if let Some(run) = self.runs.get_mut(&attempt.run_id) {
                if status.terminal() || status == ExecutionStatus::Running {
                    run.status = status;
                    run.revision = run.revision.saturating_add(1);
                    run.updated_at_ms = timestamp_ms();
                }
            }
            self.changed(
                "attemptReported",
                Some(attempt.run_id.clone()),
                Some(attempt.activity_id.clone()),
                Some(attempt.attempt_id.clone()),
                None,
                json!({"status":status,"generation":generation,"detail":detail}),
            )
            .await;
        }
        Ok(attempt)
    }

    fn update_attempt(
        &mut self,
        attempt_id: &str,
        generation: u64,
        update: impl FnOnce(&mut AttemptRecord) -> Result<(), CoordinatorError>,
    ) -> Result<AttemptRecord, CoordinatorError> {
        let attempt = self
            .attempts
            .get_mut(attempt_id)
            .ok_or(CoordinatorError::NotFound("attempt"))?;
        if attempt.generation != generation
            || self.latest_generation.get(&attempt.activity_id).copied() != Some(generation)
        {
            return Err(CoordinatorError::StaleGeneration);
        }
        update(attempt)?;
        Ok(attempt.clone())
    }

    async fn associate_process(
        &mut self,
        process_id: String,
        attempt_id: Option<String>,
        generation: Option<u64>,
    ) -> Result<ProcessRecord, CoordinatorError> {
        let now = timestamp_ms();
        let (run_id, activity_id) = match (attempt_id.as_deref(), generation) {
            (Some(_), None) | (None, Some(_)) => {
                return Err(CoordinatorError::InvalidParent("process"));
            }
            (Some(id), Some(generation)) => {
                let attempt = self
                    .attempts
                    .get_mut(id)
                    .ok_or(CoordinatorError::NotFound("attempt"))?;
                if generation != attempt.generation
                    || self.latest_generation.get(&attempt.activity_id).copied()
                        != Some(attempt.generation)
                {
                    return Err(CoordinatorError::StaleGeneration);
                }
                if !attempt.process_ids.contains(&process_id) {
                    attempt.process_ids.push(process_id.clone());
                    attempt.revision = attempt.revision.saturating_add(1);
                    attempt.updated_at_ms = now;
                }
                (
                    Some(attempt.run_id.clone()),
                    Some(attempt.activity_id.clone()),
                )
            }
            (None, None) => (None, None),
        };
        let process = ProcessRecord {
            process_id: process_id.clone(),
            run_id: run_id.clone(),
            attempt_id: attempt_id.clone(),
            alive: true,
            exit_status: None,
            revision: self
                .processes
                .get(&process_id)
                .map_or(1, |p| p.revision.saturating_add(1)),
            updated_at_ms: now,
        };
        self.processes.insert(process_id.clone(), process.clone());
        self.changed(
            "processStarted",
            run_id,
            activity_id,
            attempt_id,
            Some(process_id),
            json!({"alive":true}),
        )
        .await;
        Ok(process)
    }

    async fn process_exited(
        &mut self,
        process_id: &str,
        exit_status: String,
    ) -> Result<ProcessRecord, CoordinatorError> {
        let process = self
            .processes
            .get_mut(process_id)
            .ok_or(CoordinatorError::NotFound("process"))?;
        if !process.alive {
            return Ok(process.clone());
        }
        process.alive = false;
        process.exit_status = Some(exit_status.clone());
        process.revision = process.revision.saturating_add(1);
        process.updated_at_ms = timestamp_ms();
        let record = process.clone();
        if let Some(attempt_id) = record.attempt_id.as_deref() {
            let activity_id = self
                .attempts
                .get(attempt_id)
                .map(|attempt| attempt.activity_id.clone());
            if let Some(activity_id) = activity_id {
                self.touch_activity(&activity_id, Some(Health::Unknown));
            }
        }
        self.changed(
            "processExited",
            record.run_id.clone(),
            None,
            record.attempt_id.clone(),
            Some(record.process_id.clone()),
            json!({"exitStatus":exit_status}),
        )
        .await;
        Ok(record)
    }

    async fn set_activity_status(
        &mut self,
        activity_id: &str,
        status: ActivityStatus,
        reason: Option<String>,
    ) -> Result<ActivityRecord, CoordinatorError> {
        let activity = self
            .activities
            .get_mut(activity_id)
            .ok_or(CoordinatorError::NotFound("activity"))?;
        if activity.status.terminal() {
            return if activity.status == status {
                Ok(activity.clone())
            } else {
                Err(CoordinatorError::TerminalTransition)
            };
        }
        activity.status = status;
        activity.waiting_reason = reason;
        activity.revision = activity.revision.saturating_add(1);
        activity.updated_at_ms = timestamp_ms();
        let record = activity.clone();
        let health = if status == ActivityStatus::Unknown {
            Health::Unknown
        } else {
            Health::Healthy
        };
        self.touch_activity(activity_id, Some(health));
        self.changed(
            "activityStatusChanged",
            Some(record.run_id.clone()),
            Some(record.activity_id.clone()),
            None,
            None,
            json!({"status":status,"waitingReason":record.waiting_reason}),
        )
        .await;
        Ok(record)
    }

    async fn set_run_status(
        &mut self,
        run_id: &str,
        status: ExecutionStatus,
    ) -> Result<RunRecord, CoordinatorError> {
        let run = self
            .runs
            .get_mut(run_id)
            .ok_or(CoordinatorError::NotFound("run"))?;
        if run.status.terminal() {
            return if run.status == status {
                Ok(run.clone())
            } else {
                Err(CoordinatorError::TerminalTransition)
            };
        }
        run.status = status;
        run.revision = run.revision.saturating_add(1);
        run.updated_at_ms = timestamp_ms();
        let record = run.clone();
        self.changed(
            "runStatusChanged",
            Some(record.run_id.clone()),
            None,
            None,
            None,
            json!({"status":status}),
        )
        .await;
        Ok(record)
    }

    fn touch_activity(&mut self, activity_id: &str, health: Option<Health>) {
        if let Some(activity) = self.activities.get_mut(activity_id) {
            let now = Instant::now();
            activity.last_contact_at_ms = Some(timestamp_ms());
            if let Some(health) = health {
                activity.health = health;
            } else if !activity.status.terminal() {
                activity.health = Health::Healthy;
            }
            activity.revision = activity.revision.saturating_add(1);
            activity.updated_at_ms = timestamp_ms();
            let terminal = activity.status.terminal();
            if !terminal && activity.health == Health::Healthy {
                self.activity_contact_deadlines
                    .insert(activity_id.to_owned(), now + HEALTH_STALE_AFTER);
            } else if activity.health != Health::Healthy {
                self.activity_contact_deadlines.remove(activity_id);
            }
            if terminal {
                self.activity_contact_deadlines.remove(activity_id);
                self.activity_timeouts.remove(activity_id);
            }
        }
    }

    fn next_deadline(&self) -> Option<Instant> {
        self.activity_contact_deadlines
            .values()
            .copied()
            .chain(
                self.activity_timeouts
                    .values()
                    .map(|(deadline, _)| *deadline),
            )
            .min()
    }

    async fn expire_deadlines(&mut self, now: Instant) {
        let expired_health = self
            .activity_contact_deadlines
            .iter()
            .filter_map(|(id, deadline)| (*deadline <= now).then_some(id.clone()))
            .collect::<Vec<_>>();
        let stale_timeouts = self
            .activity_timeouts
            .iter()
            .filter_map(|(id, (_, generation))| {
                (self.latest_generation.get(id).copied() != *generation).then_some(id.clone())
            })
            .collect::<Vec<_>>();
        for id in stale_timeouts {
            self.activity_timeouts.remove(&id);
        }
        for id in expired_health {
            self.activity_contact_deadlines.remove(&id);
            let stale_run = if let Some(activity) = self.activities.get_mut(&id) {
                if !activity.status.terminal() && activity.health == Health::Healthy {
                    activity.health = Health::Stale;
                    activity.revision = activity.revision.saturating_add(1);
                    activity.updated_at_ms = timestamp_ms();
                    Some(activity.run_id.clone())
                } else {
                    None
                }
            } else {
                None
            };
            if let Some(run_id) = stale_run {
                self.changed(
                    "activityHealthStale",
                    Some(run_id),
                    Some(id),
                    None,
                    None,
                    json!({"health":"stale"}),
                )
                .await;
                if self.persistence_failed {
                    break;
                }
            }
        }
        let expired_timeouts = self
            .activity_timeouts
            .iter()
            .filter_map(|(id, (deadline, generation))| {
                (*deadline <= now && self.latest_generation.get(id).copied() == *generation)
                    .then_some(id.clone())
            })
            .collect::<Vec<_>>();
        for id in expired_timeouts {
            self.activity_timeouts.remove(&id);
            let timed_out_run = if let Some(activity) = self.activities.get_mut(&id) {
                if !activity.status.terminal() {
                    activity.status = ActivityStatus::TimedOut;
                    activity.health = Health::Stale;
                    activity.revision = activity.revision.saturating_add(1);
                    activity.updated_at_ms = timestamp_ms();
                    Some(activity.run_id.clone())
                } else {
                    None
                }
            } else {
                None
            };
            if let Some(run_id) = timed_out_run {
                self.activity_contact_deadlines.remove(&id);
                self.changed(
                    "activityTimedOut",
                    Some(run_id),
                    Some(id),
                    None,
                    None,
                    json!({"status":"timedOut","health":"stale"}),
                )
                .await;
                if self.persistence_failed {
                    break;
                }
            }
        }
        if !self.persistence_failed {
            self.publish_snapshot();
        }
    }

    async fn changed(
        &mut self,
        kind: &str,
        run_id: Option<String>,
        activity_id: Option<String>,
        attempt_id: Option<String>,
        process_id: Option<String>,
        detail: Value,
    ) {
        self.revision = self.revision.saturating_add(1);
        self.sequence = self.sequence.saturating_add(1);
        let event = CoordinatorEvent {
            sequence: self.sequence,
            cursor: self.sequence,
            epoch: self.manager_id.clone(),
            kind: kind.to_owned(),
            run_id,
            activity_id,
            attempt_id,
            process_id,
            revision: self.revision,
            occurred_at_ms: timestamp_ms(),
            detail,
        };
        self.retained_events.push_back(event.clone());
        while self.retained_events.len() > MAX_RETAINED_COORDINATOR_EVENTS {
            self.retained_events.pop_front();
        }
        self.prune_retained(
            MAX_RETAINED_FINISHED_RUNS,
            MAX_RETAINED_EXITED_PROCESSES,
            &event,
        );
        if let Some(store) = self.store.as_ref().map(Arc::clone) {
            let mut persisted = self.persist(&store, &event).await;
            // Keep only records still in use and try once more.
            if matches!(persisted, Err(PersistFailure::TooLarge))
                && self.prune_retained(0, 0, &event)
            {
                persisted = self.persist(&store, &event).await;
            }
            if let Err(failure) = persisted {
                eprintln!(
                    "agent-supervisor-service: coordinator stopped; change {} ({}) could not be persisted: {}",
                    event.sequence, event.kind, failure
                );
                self.persistence_failed = true;
                return;
            }
        }
        let _ = self.event_tx.send(event);
        self.publish_snapshot();
    }

    async fn persist(
        &self,
        store: &Arc<Mutex<CoordinatorStore>>,
        event: &CoordinatorEvent,
    ) -> Result<(), PersistFailure> {
        let store = Arc::clone(store);
        let request_id = if self.active_request_id.starts_with("internal:") {
            format!("{}:{}", self.active_request_id, self.sequence)
        } else {
            self.active_request_id.clone()
        };
        let command = self.active_command.clone();
        let event_value = serde_json::to_value(event).unwrap_or(Value::Null);
        let snapshot_value = serde_json::to_value(self.build_snapshot()).unwrap_or(Value::Null);
        let result_value = self.result_for_event(event);
        let persisted = tokio::task::spawn_blocking(move || {
            store
                .lock()
                .map_err(|_| PersistFailure::Other("coordinator store lock poisoned".to_owned()))?
                .commit(
                    &request_id,
                    command,
                    event_value,
                    snapshot_value,
                    result_value,
                )
                .map(|_| ())
                .map_err(|error| match error {
                    CoordinatorStoreError::PayloadTooLarge => PersistFailure::TooLarge,
                    error => PersistFailure::Other(error.to_string()),
                })
        })
        .await;
        match persisted {
            Ok(result) => result,
            Err(error) => Err(PersistFailure::Other(format!(
                "persistence task failed: {error}"
            ))),
        }
    }

    /// Drops the oldest finished runs (with their activities, attempts and
    /// processes) beyond `keep_finished_runs`, and the oldest exited processes
    /// beyond `keep_exited_processes`. Anything still in use is kept: live
    /// processes, records an open FlowRun's tasks refer to, attempts with a
    /// pending approval or tool request, and the records of `event`, whose
    /// result is persisted with it. Returns whether anything was dropped.
    fn prune_retained(
        &mut self,
        keep_finished_runs: usize,
        keep_exited_processes: usize,
        event: &CoordinatorEvent,
    ) -> bool {
        let mut used_runs = std::collections::HashSet::<String>::new();
        let mut used_activities = std::collections::HashSet::<String>::new();
        let mut used_attempts = std::collections::HashSet::<String>::new();
        let mut used_processes = std::collections::HashSet::<String>::new();
        used_runs.extend(event.run_id.clone());
        used_activities.extend(event.activity_id.clone());
        used_attempts.extend(event.attempt_id.clone());
        used_processes.extend(event.process_id.clone());
        for process in self.processes.values().filter(|process| process.alive) {
            used_runs.extend(process.run_id.clone());
            used_attempts.extend(process.attempt_id.clone());
        }
        // A run is only as finished as its activities and attempts. Unknown
        // counts as finished: it is what a restart leaves behind, and nothing
        // can resume it once its processes are gone.
        let finished_execution =
            |status: ExecutionStatus| status.terminal() || status == ExecutionStatus::Unknown;
        for attempt in self.attempts.values() {
            if !finished_execution(attempt.status)
                || used_attempts.contains(&attempt.attempt_id)
                || used_activities.contains(&attempt.activity_id)
            {
                used_runs.insert(attempt.run_id.clone());
            }
        }
        for activity in self.activities.values() {
            if !(activity.status.terminal() || activity.status == ActivityStatus::Unknown)
                || used_activities.contains(&activity.activity_id)
            {
                used_runs.insert(activity.run_id.clone());
            }
        }

        let mut finished_runs = self
            .runs
            .values()
            .filter(|run| finished_execution(run.status) && !used_runs.contains(&run.run_id))
            .map(|run| (run.updated_at_ms, run.run_id.clone()))
            .collect::<Vec<_>>();
        finished_runs.sort_unstable_by(|left, right| right.cmp(left));
        let dropped_runs = finished_runs
            .into_iter()
            .skip(keep_finished_runs)
            .map(|(_, run_id)| run_id)
            .collect::<std::collections::HashSet<_>>();
        let mut pruned = !dropped_runs.is_empty();
        if pruned {
            self.runs.retain(|run_id, _| !dropped_runs.contains(run_id));
            let dropped_activities = self
                .activities
                .values()
                .filter(|activity| dropped_runs.contains(&activity.run_id))
                .map(|activity| activity.activity_id.clone())
                .collect::<Vec<_>>();
            for activity_id in &dropped_activities {
                self.activities.remove(activity_id);
                self.latest_generation.remove(activity_id);
                self.activity_contact_deadlines.remove(activity_id);
                self.activity_timeouts.remove(activity_id);
            }
            self.attempts
                .retain(|_, attempt| !dropped_runs.contains(&attempt.run_id));
            self.processes.retain(|_, process| {
                process.alive
                    || !process
                        .run_id
                        .as_ref()
                        .is_some_and(|run_id| dropped_runs.contains(run_id))
            });
        }

        let mut exited = self
            .processes
            .values()
            .filter(|process| !process.alive && !used_processes.contains(&process.process_id))
            .map(|process| (process.updated_at_ms, process.process_id.clone()))
            .collect::<Vec<_>>();
        exited.sort_unstable_by(|left, right| right.cmp(left));
        let dropped_processes = exited
            .into_iter()
            .skip(keep_exited_processes)
            .map(|(_, process_id)| process_id)
            .collect::<std::collections::HashSet<_>>();
        if !dropped_processes.is_empty() {
            pruned = true;
            self.processes
                .retain(|process_id, _| !dropped_processes.contains(process_id));
            for attempt in self.attempts.values_mut() {
                attempt
                    .process_ids
                    .retain(|process_id| !dropped_processes.contains(process_id));
            }
        }
        pruned
    }

    fn replay(&self, epoch: &str, cursor: u64) -> CoordinatorReplay {
        let oldest = self.retained_events.front().map(|event| event.cursor);
        let history_gap = oldest.is_some_and(|oldest| cursor.saturating_add(1) < oldest);
        let resync_required = epoch != self.manager_id || history_gap || cursor > self.sequence;
        CoordinatorReplay {
            epoch: self.manager_id.clone(),
            cursor: self.sequence,
            resync_required,
            events: if resync_required {
                Vec::new()
            } else {
                self.retained_events
                    .iter()
                    .filter(|event| event.cursor > cursor)
                    .cloned()
                    .collect()
            },
        }
    }

    fn publish_snapshot(&self) {
        self.snapshot_tx.send_replace(self.build_snapshot());
    }

    fn build_snapshot(&self) -> CoordinatorSnapshot {
        let active_runs = self
            .runs
            .values()
            .filter(|run| !run.status.terminal())
            .count();
        let active_activities = self
            .activities
            .values()
            .filter(|activity| !activity.status.terminal())
            .count();
        let active_attempts = self
            .attempts
            .values()
            .filter(|attempt| !attempt.status.terminal())
            .count();
        let active_processes = self
            .processes
            .values()
            .filter(|process| process.alive)
            .count();
        CoordinatorSnapshot {
            manager_id: self.manager_id.clone(),
            epoch: self.manager_id.clone(),
            cursor: self.sequence,
            revision: self.revision,
            runs: self.runs.values().cloned().collect(),
            activities: self.activities.values().cloned().collect(),
            attempts: self.attempts.values().cloned().collect(),
            processes: self.processes.values().cloned().collect(),
            counts: CoordinatorCounts {
                runs: self.runs.len(),
                active_runs,
                activities: self.activities.len(),
                active_activities,
                attempts: self.attempts.len(),
                active_attempts,
                processes: self.processes.len(),
                active_processes,
            },
            recovery: self.recovery.clone(),
        }
    }

    fn result_for_event(&self, event: &CoordinatorEvent) -> Value {
        if event.kind.starts_with("run") {
            if let Some(record) = event.run_id.as_ref().and_then(|id| self.runs.get(id)) {
                return serde_json::to_value(record).unwrap_or(Value::Null);
            }
        }
        if event.kind.starts_with("activity") {
            if let Some(record) = event
                .activity_id
                .as_ref()
                .and_then(|id| self.activities.get(id))
            {
                return serde_json::to_value(record).unwrap_or(Value::Null);
            }
        }
        if event.kind.starts_with("attempt") {
            if let Some(record) = event
                .attempt_id
                .as_ref()
                .and_then(|id| self.attempts.get(id))
            {
                return serde_json::to_value(record).unwrap_or(Value::Null);
            }
        }
        if event.kind.starts_with("process") {
            if let Some(record) = event
                .process_id
                .as_ref()
                .and_then(|id| self.processes.get(id))
            {
                return serde_json::to_value(record).unwrap_or(Value::Null);
            }
        }
        Value::Null
    }
}

impl Command {
    fn reply_error(self, error: CoordinatorError) {
        match self {
            Self::RegisterRun { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::RegisterActivity { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::RegisterAttempt { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::ReportAttempt { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::RequestCancel { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::MarkCancelDelivered { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::AssociateProcess { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::ProcessExited { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::SetActivityStatus { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::SetRunStatus { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::Replay { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::SetActivityTimeout { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::ReserveLaunch { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::CompleteLaunchReservation { reply, .. } => {
                let _ = reply.send(Err(error));
            }
        }
    }

    fn reply_cached(self, value: Value) {
        fn decode<T: for<'de> Deserialize<'de>>(value: Value) -> Result<T, CoordinatorError> {
            serde_json::from_value(value).map_err(|_| CoordinatorError::Persistence)
        }
        match self {
            Self::RegisterRun { reply, .. } => {
                let _ = reply.send(decode(value));
            }
            Self::RegisterActivity { reply, .. } => {
                let _ = reply.send(decode(value));
            }
            Self::RegisterAttempt { reply, .. } => {
                let _ = reply.send(decode(value));
            }
            Self::ReportAttempt { reply, .. } => {
                let _ = reply.send(decode(value));
            }
            Self::RequestCancel { reply, .. } => {
                let _ = reply.send(decode(value));
            }
            Self::MarkCancelDelivered { reply, .. } => {
                let _ = reply.send(decode(value));
            }
            Self::AssociateProcess { reply, .. } => {
                let _ = reply.send(decode(value));
            }
            Self::ProcessExited { reply, .. } => {
                let _ = reply.send(decode(value));
            }
            Self::SetActivityStatus { reply, .. } => {
                let _ = reply.send(decode(value));
            }
            Self::SetRunStatus { reply, .. } => {
                let _ = reply.send(decode(value));
            }
            Self::Replay { reply, .. } => {
                let _ = reply.send(decode(value));
            }
            Self::SetActivityTimeout { reply, .. } => {
                let _ = reply.send(decode(value));
            }
            Self::ReserveLaunch { reply, .. } => {
                let _ = reply.send(Err(CoordinatorError::Persistence));
            }
            Self::CompleteLaunchReservation { reply, .. } => {
                let _ = reply.send(Err(CoordinatorError::Persistence));
            }
        }
    }

    fn request_id(&self) -> Option<&str> {
        match self {
            Self::RegisterRun { request_id, .. }
            | Self::RegisterActivity { request_id, .. }
            | Self::RegisterAttempt { request_id, .. }
            | Self::ReportAttempt { request_id, .. }
            | Self::RequestCancel { request_id, .. }
            | Self::MarkCancelDelivered { request_id, .. }
            | Self::AssociateProcess { request_id, .. }
            | Self::ProcessExited { request_id, .. }
            | Self::SetActivityStatus { request_id, .. }
            | Self::SetRunStatus { request_id, .. } => Some(request_id),
            Self::Replay { .. }
            | Self::ReserveLaunch { .. }
            | Self::CompleteLaunchReservation { .. } => None,
            Self::SetActivityTimeout { request_id, .. } => Some(request_id),
        }
    }

    fn durable_payload(&self) -> Value {
        match self {
            Self::RegisterRun { context, .. } => json!({"type":"registerRun","context":context}),
            Self::RegisterActivity { run_id, kind, .. } => {
                json!({"type":"registerActivity","runId":run_id,"kind":kind})
            }
            Self::RegisterAttempt { activity_id, .. } => {
                json!({"type":"registerAttempt","activityId":activity_id})
            }
            Self::ReportAttempt {
                attempt_id,
                generation,
                status,
                detail,
                ..
            } => {
                json!({"type":"reportAttempt","attemptId":attempt_id,"generation":generation,"status":status,"detail":detail})
            }
            Self::RequestCancel {
                attempt_id,
                generation,
                ..
            } => json!({"type":"requestCancel","attemptId":attempt_id,"generation":generation}),
            Self::MarkCancelDelivered {
                attempt_id,
                generation,
                ..
            } => {
                json!({"type":"markCancelDelivered","attemptId":attempt_id,"generation":generation})
            }
            Self::AssociateProcess {
                process_id,
                attempt_id,
                generation,
                ..
            } => {
                json!({"type":"associateProcess","processId":process_id,"attemptId":attempt_id,"generation":generation})
            }
            Self::ProcessExited {
                process_id,
                exit_status,
                ..
            } => json!({"type":"processExited","processId":process_id,"exitStatus":exit_status}),
            Self::SetActivityStatus {
                activity_id,
                reason,
                status,
                ..
            } => {
                json!({"type":"setActivityStatus","activityId":activity_id,"reason":reason,"status":status})
            }
            Self::SetRunStatus { run_id, status, .. } => {
                json!({"type":"setRunStatus","runId":run_id,"status":status})
            }
            Self::Replay { epoch, cursor, .. } => {
                json!({"type":"replay","epoch":epoch,"cursor":cursor})
            }
            Self::SetActivityTimeout {
                activity_id,
                timeout_ms,
                ..
            } => {
                json!({"type":"setActivityTimeout","activityId":activity_id,"timeoutMs":timeout_ms})
            }
            Self::ReserveLaunch {
                command_fingerprint,
                ..
            } => {
                json!({"type":"reserveLaunch","command":command_fingerprint})
            }
            Self::CompleteLaunchReservation { result, .. } => {
                json!({"type":"completeLaunchReservation","result":result})
            }
        }
    }
}

fn timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

fn new_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

fn map_store_error(error: CoordinatorStoreError) -> CoordinatorError {
    match error {
        CoordinatorStoreError::IdempotencyConflict => CoordinatorError::IdempotencyConflict,
        _ => CoordinatorError::Persistence,
    }
}

#[cfg(test)]
mod persistence_tests {
    use super::*;

    #[tokio::test]
    async fn failed_durable_commit_is_not_published_and_freezes_actor() {
        let dir = tempfile::tempdir().expect("temp dir");
        let (store, recovered) =
            CoordinatorStore::open(dir.path().join("coordinator-v1.jsonl")).expect("open store");
        let handle = CoordinatorHandle::spawn_persistent("epoch-test", store, recovered);
        let mut events = handle.subscribe();
        let oversized = json!({"payload":"x".repeat(5 * 1024 * 1024)});

        let result = handle
            .register_run_with_id("failed-commit".into(), oversized)
            .await;
        assert!(matches!(result, Err(CoordinatorError::Persistence)));
        assert_eq!(handle.snapshot().cursor, 0);
        assert!(matches!(
            events.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));

        // Later callers are told persistence failed, not that the loop closed.
        let later = handle
            .register_run_with_id("after-failure".into(), json!({}))
            .await;
        assert!(matches!(later, Err(CoordinatorError::Persistence)));
        assert_eq!(handle.snapshot().cursor, 0);
    }

    async fn finish_runs(handle: &CoordinatorHandle, count: usize, context: &Value) {
        for index in 0..count {
            let run = handle
                .register_run_with_id(format!("register-{index}"), context.clone())
                .await
                .unwrap_or_else(|error| panic!("register run {index}: {error}"));
            handle
                .set_run_status(
                    format!("finish-{index}"),
                    run.run_id,
                    ExecutionStatus::Succeeded,
                )
                .await
                .unwrap_or_else(|error| panic!("finish run {index}: {error}"));
        }
    }

    #[tokio::test]
    async fn finished_runs_beyond_the_retention_cap_are_dropped() {
        let handle = CoordinatorHandle::spawn("prune-runs");
        let running = handle.register_run(json!({})).await.expect("running run");
        finish_runs(&handle, MAX_RETAINED_FINISHED_RUNS + 50, &json!({})).await;

        let snapshot = handle.snapshot();
        let finished = snapshot
            .runs
            .iter()
            .filter(|run| run.status.terminal())
            .count();
        // The cap, plus the run the last change finished: a change's own
        // records are always kept.
        assert_eq!(finished, MAX_RETAINED_FINISHED_RUNS + 1);
        assert!(snapshot.runs.iter().any(|run| run.run_id == running.run_id));
    }

    #[tokio::test]
    async fn a_change_that_would_overflow_the_snapshot_drops_finished_runs_and_is_persisted() {
        let dir = tempfile::tempdir().expect("temp dir");
        let journal = dir.path().join("coordinator-v1.jsonl");
        let (store, recovered) = CoordinatorStore::open(&journal).expect("open store");
        let handle = CoordinatorHandle::spawn_persistent("prune-overflow", store, recovered);
        handle.wait_ready().await.expect("ready");
        // 40 finished runs of ~110 KiB is ~4.3 MiB: under the retention cap,
        // but over the store's 4 MiB snapshot bound.
        finish_runs(&handle, 40, &json!({"payload":"x".repeat(110 * 1024)})).await;
        let running = handle
            .register_run_with_id("running".into(), json!({}))
            .await
            .expect("coordinator still accepts changes");
        let snapshot = handle.snapshot();
        assert!(snapshot.runs.len() < 41, "finished runs were dropped");
        assert!(snapshot.runs.iter().any(|run| run.run_id == running.run_id));

        // What was persisted restores.
        drop(handle);
        tokio::task::yield_now().await;
        let (store, recovered) = CoordinatorStore::open(&journal).expect("reopen store");
        let restored = CoordinatorHandle::spawn_persistent("prune-overflow-2", store, recovered);
        restored.wait_ready().await.expect("restored");
        assert!(restored
            .snapshot()
            .runs
            .iter()
            .any(|run| run.run_id == running.run_id));
    }

    // Earlier versions also kept workflow runs, approvals and tool requests in
    // the snapshot. Recovery skips a snapshot it cannot read, so those fields
    // must not stop the runs beside them from loading.
    #[test]
    fn a_snapshot_from_a_version_with_workflow_records_still_loads() {
        let snapshot: CoordinatorSnapshot = serde_json::from_value(json!({
            "managerId": "old", "epoch": "old", "cursor": 4, "revision": 4,
            "runs": [{
                "runId": "run-1", "managerId": "old", "status": "succeeded",
                "context": {"flowRunId": "flow-1"}, "revision": 2, "updatedAtMs": 10
            }],
            "activities": [], "attempts": [], "processes": [],
            "flowRuns": [{"flowId": "flow-1", "tasks": {}}],
            "approvals": [{"requestId": "approval-1"}],
            "toolRequests": [{"requestId": "tool-1"}],
            "counts": {
                "runs": 1, "activeRuns": 0, "activities": 0, "activeActivities": 0,
                "attempts": 0, "activeAttempts": 0, "processes": 0, "activeProcesses": 0
            }
        }))
        .unwrap();
        assert_eq!(snapshot.runs.len(), 1);
        assert_eq!(snapshot.runs[0].context["flowRunId"], "flow-1");
    }

    #[tokio::test]
    async fn exited_processes_are_bounded_and_live_ones_are_kept() {
        let handle = CoordinatorHandle::spawn("prune-processes");
        let run = handle.register_run(json!({})).await.expect("run");
        let activity = handle
            .register_activity(run.run_id.clone(), "worker".into())
            .await
            .expect("activity");
        let attempt = handle
            .register_attempt(activity.activity_id.clone())
            .await
            .expect("attempt");
        let total = MAX_RETAINED_EXITED_PROCESSES + 40;
        for index in 0..total {
            handle
                .associate_process(
                    format!("process-{index}"),
                    Some(attempt.attempt_id.clone()),
                    Some(attempt.generation),
                )
                .await
                .expect("associate process");
            if index + 1 < total {
                handle
                    .process_exited(format!("process-{index}"), "exited".into())
                    .await
                    .expect("process exited");
            }
        }

        let snapshot = handle.snapshot();
        let exited = snapshot.processes.iter().filter(|p| !p.alive).count();
        assert_eq!(exited, MAX_RETAINED_EXITED_PROCESSES);
        let live = format!("process-{}", total - 1);
        assert!(snapshot
            .processes
            .iter()
            .any(|process| process.alive && process.process_id == live));
        // The run with a live process is kept, and the attempt no longer
        // lists processes that were dropped.
        assert!(snapshot.runs.iter().any(|r| r.run_id == run.run_id));
        let kept = &snapshot.attempts[0].process_ids;
        assert_eq!(kept.len(), MAX_RETAINED_EXITED_PROCESSES + 1);
        assert!(kept.contains(&live));
    }

    #[tokio::test]
    async fn lagged_subscriber_does_not_block_mutations_and_can_resync() {
        let coordinator = CoordinatorHandle::spawn("slow-subscriber-test");
        let mut events = coordinator.subscribe();
        let mut snapshot_updates = coordinator.subscribe_snapshots();
        for index in 0..(EVENT_CAPACITY + 8) {
            coordinator
                .register_run_with_id(
                    format!("slow-subscriber-run-{index}"),
                    json!({"index":index}),
                )
                .await
                .expect("slow subscriber must not block actor mutations");
        }
        assert!(matches!(
            events.recv().await,
            Err(broadcast::error::RecvError::Lagged(_))
        ));
        let (receiver, replay) = coordinator.subscribe_from("stale-epoch".into(), 0).await;
        assert!(replay.resync_required);
        assert!(replay.events.is_empty());
        let latest = coordinator.snapshot();
        assert_eq!(latest.runs.len(), EVENT_CAPACITY + 8);
        snapshot_updates.changed().await.expect("snapshot advanced");
        assert_eq!(snapshot_updates.borrow().runs.len(), EVENT_CAPACITY + 8);
        drop(receiver);
    }
}
