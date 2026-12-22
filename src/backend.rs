use crate::{
    ActivityId, ActivityMapTask, ActivityName, ActivityTask, ChildStartOutboxMessage,
    ChildWorkflowMapTask, DurableFailure, EventId, Namespace, NewHistoryEvent, PayloadRef,
    PayloadStorageConfig, Result, RunId, ShardId, SignalId, SignalName, TaskQueue, TimestampMs,
    WaitId, WorkerId, WorkflowId, WorkflowType,
};
use futures::future::BoxFuture;
use std::time::Duration;

/// Storage a workflow runtime commits against.
///
/// Every defaulted method here must stay correct when `self` is a **wrapper**
/// around another backend, because that is the shape the compiler cannot
/// check: a default that answers for itself rather than delegating to `self`
/// turns a forgotten override into silent data loss instead of a build error.
/// `payload_storage_config` and `hydrate_payload` have no default for exactly
/// that reason — a wrapper that dropped them would report the wrong config and
/// hand back unhydrated blobs. The batch and convenience methods default to
/// driving `self`'s own single-item method, which stays correct through any
/// number of wrappers and only costs a round trip per item.
pub trait DurableBackend: Clone + Send + Sync + 'static {
    fn payload_storage_config(&self) -> PayloadStorageConfig;

    fn start_workflow(
        &self,
        req: StartWorkflowRequest,
    ) -> BoxFuture<'static, Result<StartWorkflowOutcome>>;

    fn cancel_workflow(
        &self,
        req: CancelWorkflowRequest,
    ) -> BoxFuture<'static, Result<CancelWorkflowOutcome>>;

    fn current_time(&self) -> BoxFuture<'static, Result<TimestampMs>>;

    fn claim_workflow_task(
        &self,
        worker_id: WorkerId,
        opts: ClaimWorkflowTaskOptions,
    ) -> BoxFuture<'static, Result<Option<ClaimedWorkflowTask>>>;

    fn claim_workflow_tasks(
        &self,
        worker_id: WorkerId,
        opts: ClaimWorkflowTasksOptions,
    ) -> BoxFuture<'static, Result<Vec<ClaimedWorkflowTask>>> {
        let backend = self.clone();
        Box::pin(async move {
            let mut claimed = Vec::new();
            for _ in 0..opts.limit {
                let Some(task) = backend
                    .claim_workflow_task(worker_id.clone(), opts.claim.clone())
                    .await?
                else {
                    break;
                };
                claimed.push(task);
            }
            Ok(claimed)
        })
    }

    fn stream_history(&self, req: StreamHistoryRequest)
    -> BoxFuture<'static, Result<HistoryChunk>>;

    fn stream_history_for_replay(
        &self,
        req: StreamHistoryRequest,
    ) -> BoxFuture<'static, Result<HistoryChunk>> {
        self.stream_history(req)
    }

    /// Resolves an offloaded payload to inline bytes. A backend that never
    /// offloads returns the payload unchanged.
    fn hydrate_payload(&self, payload: PayloadRef) -> BoxFuture<'static, Result<PayloadRef>>;

    fn hydrate_activity_map_result_manifest(
        &self,
        payload: PayloadRef,
    ) -> BoxFuture<'static, Result<PayloadRef>> {
        self.hydrate_payload(payload)
    }

    fn hydrate_child_workflow_map_result_manifest(
        &self,
        payload: PayloadRef,
    ) -> BoxFuture<'static, Result<PayloadRef>> {
        self.hydrate_payload(payload)
    }

    /// Applies one workflow task's writes atomically and returns the run's new
    /// history tail.
    ///
    /// The claim token is the whole fence. Only the claim holder appends
    /// replay-window events, and the three paths that append one from outside
    /// a claim — `cancel_workflow` and the two parent-close paths — revoke the
    /// claim in the same transaction. So a provider rejects a commit whose
    /// token no longer owns the run ([`Error::StaleLease`]) and needs no
    /// further check: facts appended concurrently by activity workers, timer
    /// sweeps, and child dispatch never invalidate a task.
    fn commit_workflow_task(
        &self,
        claim: WorkflowTaskClaim,
        batch: WorkflowTaskCommit,
    ) -> BoxFuture<'static, Result<EventId>>;

    fn commit_workflow_tasks(
        &self,
        batch: WorkflowTaskCommitBatch,
    ) -> BoxFuture<'static, Result<Vec<WorkflowTaskCommitBatchResult>>> {
        let backend = self.clone();
        Box::pin(async move {
            let mut results = Vec::with_capacity(batch.commits.len());
            for input in batch.commits {
                let claim = input.claim;
                let result = backend
                    .commit_workflow_task(claim.clone(), input.commit)
                    .await;
                results.push(WorkflowTaskCommitBatchResult { claim, result });
            }
            Ok(results)
        })
    }

    fn release_workflow_task(
        &self,
        claim: WorkflowTaskClaim,
        release: WorkflowTaskRelease,
    ) -> BoxFuture<'static, Result<()>>;

    fn signal_workflow(
        &self,
        req: SignalWorkflowRequest,
    ) -> BoxFuture<'static, Result<SignalWorkflowOutcome>>;

    fn read_signal_inbox(
        &self,
        req: ReadSignalInboxRequest,
    ) -> BoxFuture<'static, Result<Option<SignalInboxRecord>>>;

    fn read_signal_inboxes(
        &self,
        req: ReadSignalInboxesRequest,
    ) -> BoxFuture<'static, Result<Vec<Option<SignalInboxRecord>>>> {
        let backend = self.clone();
        Box::pin(async move {
            let mut records = Vec::with_capacity(req.requests.len());
            for request in req.requests {
                records.push(backend.read_signal_inbox(request).await?);
            }
            Ok(records)
        })
    }

    fn fire_due_timers(
        &self,
        req: FireDueTimersRequest,
    ) -> BoxFuture<'static, Result<FireDueTimersOutcome>>;

    fn timeout_due_activities(
        &self,
        req: TimeoutDueActivitiesRequest,
    ) -> BoxFuture<'static, Result<TimeoutDueActivitiesOutcome>>;

    fn run_due_maintenance(
        &self,
        req: RunDueMaintenanceRequest,
    ) -> BoxFuture<'static, Result<RunDueMaintenanceOutcome>> {
        let backend = self.clone();
        Box::pin(async move {
            let timers = backend
                .fire_due_timers(FireDueTimersRequest {
                    namespace: req.namespace.clone(),
                    now: req.now,
                    limit: req.timer_limit,
                })
                .await?;
            let activities = backend
                .timeout_due_activities(TimeoutDueActivitiesRequest {
                    namespace: req.namespace,
                    now: req.now,
                    limit: req.activity_limit,
                })
                .await?;
            Ok(RunDueMaintenanceOutcome {
                timers_fired: timers.fired,
                activities_timed_out: activities.timed_out,
            })
        })
    }

    /// Blocks until work may be claimable for the given queues or `max_wait`
    /// elapses. The default is a plain bounded sleep, so polling drivers work
    /// against every provider. The built-in providers return early when a
    /// clone of the same handle publishes work; work published through another
    /// handle or process is found when `max_wait` elapses. Spurious wakeups
    /// are allowed; callers must re-check for work after every return.
    fn wait_for_ready(&self, req: WaitForReadyRequest) -> BoxFuture<'static, Result<()>> {
        Box::pin(async move {
            tokio::time::sleep(req.max_wait).await;
            Ok(())
        })
    }

    fn claim_activity_task(
        &self,
        worker_id: WorkerId,
        opts: ClaimActivityOptions,
    ) -> BoxFuture<'static, Result<Option<ClaimedActivityTask>>>;

    fn claim_activity_tasks(
        &self,
        worker_id: WorkerId,
        opts: ClaimActivityTasksOptions,
    ) -> BoxFuture<'static, Result<Vec<ClaimedActivityTask>>> {
        let backend = self.clone();
        Box::pin(async move {
            let mut claimed = Vec::new();
            for _ in 0..opts.limit {
                let Some(task) = backend
                    .claim_activity_task(worker_id.clone(), opts.claim.clone())
                    .await?
                else {
                    break;
                };
                claimed.push(task);
            }
            Ok(claimed)
        })
    }

    fn heartbeat_activity(
        &self,
        req: ActivityHeartbeatRequest,
    ) -> BoxFuture<'static, Result<ActivityHeartbeatOutcome>>;

    fn complete_activity(
        &self,
        req: CompleteActivityRequest,
    ) -> BoxFuture<'static, Result<CompleteActivityOutcome>>;

    fn complete_activity_tasks(
        &self,
        req: CompleteActivityTasksRequest,
    ) -> BoxFuture<'static, Result<Vec<CompleteActivityTaskBatchResult>>> {
        let backend = self.clone();
        Box::pin(async move {
            let mut results = Vec::with_capacity(req.completions.len());
            for completion in req.completions {
                let claim = completion.claim.clone();
                let result = backend.complete_activity(completion).await;
                results.push(CompleteActivityTaskBatchResult { claim, result });
            }
            Ok(results)
        })
    }

    fn fail_activity(
        &self,
        req: FailActivityRequest,
    ) -> BoxFuture<'static, Result<FailActivityOutcome>>;

    fn dispatch_child_workflow_starts(
        &self,
        req: DispatchChildWorkflowStartsRequest,
    ) -> BoxFuture<'static, Result<DispatchChildWorkflowStartsOutcome>>;

    fn query_projection(
        &self,
        req: QueryProjectionRequest,
    ) -> BoxFuture<'static, Result<QueryProjectionOutcome>>;

    fn workflow_change_versions(
        &self,
        req: WorkflowChangeVersionsRequest,
    ) -> BoxFuture<'static, Result<WorkflowChangeVersionsOutcome>>;

    fn payload_roots(&self) -> BoxFuture<'static, Result<PayloadRootsOutcome>>;

    fn gc_payload_blobs(
        &self,
        req: PayloadGarbageCollectionRequest,
    ) -> BoxFuture<'static, Result<PayloadGarbageCollectionOutcome>>;
}

#[derive(Clone, Debug)]
pub struct StartWorkflowRequest {
    pub namespace: Namespace,
    pub workflow_id: WorkflowId,
    pub workflow_type: WorkflowType,
    pub task_queue: TaskQueue,
    pub input: PayloadRef,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartWorkflowOutcome {
    Started { run_id: RunId },
    AlreadyStarted { run_id: RunId },
}

impl StartWorkflowOutcome {
    pub fn run_id(&self) -> &RunId {
        match self {
            Self::Started { run_id } | Self::AlreadyStarted { run_id } => run_id,
        }
    }
}

#[derive(Clone, Debug)]
pub struct CancelWorkflowRequest {
    pub namespace: Namespace,
    pub workflow_id: WorkflowId,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CancelWorkflowOutcome {
    Cancelled { run_id: RunId, event_id: EventId },
    AlreadyTerminal { run_id: RunId },
}

#[derive(Clone, Debug)]
pub struct WaitForReadyRequest {
    pub namespace: Namespace,
    /// The queue the caller claims workflow tasks from, or `None` if it claims
    /// none. A provider may leave the caller asleep for work it does not claim.
    pub workflow_task_queue: Option<TaskQueue>,
    /// The queue the caller claims activity tasks from, or `None` if it claims
    /// none.
    pub activity_task_queue: Option<TaskQueue>,
    /// Upper bound on the wait; providers without push notifications sleep
    /// this long, providers with them use it as the staleness bound for
    /// notifications that raced past the waiter's registration.
    pub max_wait: Duration,
}

#[derive(Clone, Debug)]
pub struct ClaimWorkflowTaskOptions {
    pub namespace: Namespace,
    pub task_queue: TaskQueue,
    pub registered_workflow_types: Vec<WorkflowType>,
    pub lease_duration: Duration,
    /// Restricts the claim to these shards. It lives here rather than on the
    /// batch options so the batched default — which drives
    /// `claim_workflow_task` — honors it too; a filter only the batch path
    /// could express would be silently dropped by any backend that does not
    /// override the batch method.
    pub shard_filter: Option<Vec<ShardId>>,
}

#[derive(Clone, Debug)]
pub struct ClaimWorkflowTasksOptions {
    pub claim: ClaimWorkflowTaskOptions,
    pub limit: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum WorkflowTaskReason {
    WorkflowStarted,
    ActivityCompleted,
    ActivityFailed,
    ActivityTimedOut,
    ActivityMapCompleted,
    ActivityMapFailed,
    ChildWorkflowStarted,
    ChildWorkflowCompleted,
    ChildWorkflowFailed,
    ChildWorkflowCancelled,
    ChildWorkflowMapCompleted,
    ChildWorkflowMapFailed,
    TimerFired,
    SignalReceived,
    CacheEvicted,
}

/// Hands a claimed workflow task back without committing. The run keeps
/// the wake reason it was claimed with, so the next claim reports what a
/// fresh claim would have; `delay` hides the run for that long.
#[derive(Clone, Debug)]
pub struct WorkflowTaskRelease {
    pub delay: Duration,
}

impl WorkflowTaskRelease {
    pub fn immediate() -> Self {
        Self {
            delay: Duration::ZERO,
        }
    }

    pub fn delayed(delay: Duration) -> Self {
        Self { delay }
    }
}

/// The clock a provider reads for leases, deadlines, and `current_time`.
/// `System` is the wall clock; `Manual` is driven by the caller and only
/// moves forward, which lets a test or an embedding host set the time every
/// provider decision is made against.
#[derive(Clone, Debug)]
pub enum ProviderClock {
    System,
    Manual(std::sync::Arc<std::sync::atomic::AtomicI64>),
}

impl ProviderClock {
    pub fn manual(start: TimestampMs) -> Self {
        Self::Manual(std::sync::Arc::new(std::sync::atomic::AtomicI64::new(
            start.0,
        )))
    }

    pub fn now(&self) -> TimestampMs {
        match self {
            Self::System => TimestampMs(crate::provider_util::unix_epoch_millis()),
            Self::Manual(clock) => TimestampMs(clock.load(std::sync::atomic::Ordering::Relaxed)),
        }
    }

    /// Moves a manual clock forward to `now`; an earlier reading leaves it
    /// where it is, and the system clock ignores the call.
    pub fn advance_to(&self, now: TimestampMs) {
        if let Self::Manual(clock) = self {
            clock.fetch_max(now.0, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

#[derive(Clone, Debug)]
pub struct WorkflowTaskClaim {
    pub run_id: RunId,
    pub worker_id: WorkerId,
    pub token: u64,
}

#[derive(Clone, Debug)]
pub struct ClaimedWorkflowTask {
    pub run_id: RunId,
    pub workflow_id: WorkflowId,
    pub workflow_type: WorkflowType,
    pub claim: WorkflowTaskClaim,
    pub replay_target_event_id: EventId,
    pub reason: WorkflowTaskReason,
    pub prefetched_history: Vec<crate::HistoryEvent>,
}

#[derive(Clone, Debug)]
pub struct StreamHistoryRequest {
    pub run_id: RunId,
    pub after_event_id: EventId,
    pub up_to_event_id: EventId,
    pub max_events: usize,
    pub max_bytes: usize,
}

#[derive(Clone, Debug)]
pub struct HistoryChunk {
    pub events: Vec<crate::HistoryEvent>,
    pub last_event_id: EventId,
    pub has_more: bool,
}

/// Everything one workflow task writes, applied atomically (see the
/// `commit_workflow_task` contract). The claim token is the fence: a provider
/// applies this only while `claim` still owns the run.
#[derive(Clone, Debug, Default)]
pub struct WorkflowTaskCommit {
    pub append_events: Vec<NewHistoryEvent>,
    pub upsert_waits: Vec<WaitRecord>,
    pub schedule_activities: Vec<ActivityTask>,
    pub schedule_activity_maps: Vec<ActivityMapTask>,
    pub schedule_child_workflow_maps: Vec<ChildWorkflowMapTask>,
    pub start_child_workflows: Vec<ChildStartOutboxMessage>,
    pub consume_signals: Vec<SignalId>,
    pub delete_waits: Vec<WaitId>,
    pub cancel_commands: Vec<crate::CommandId>,
    pub query_projection: Option<PayloadRef>,
}

impl WorkflowTaskCommit {
    // This check is independent of storage. Providers also fence the existing
    // owner of each wait and signal inside the same transaction. Map item
    // tasks and child links are created by the map engine alone.
    pub(crate) fn validate_owner(&self, run: &RunId) -> Result<()> {
        let foreign = |id: &crate::CommandId| &id.run_id != run;
        if self.cancel_commands.iter().any(foreign)
            || self
                .append_events
                .iter()
                .filter_map(|event| event.data.command_id())
                .any(foreign)
            || self
                .schedule_activity_maps
                .iter()
                .any(|task| foreign(&task.map_command_id))
            || self
                .schedule_child_workflow_maps
                .iter()
                .any(|task| foreign(&task.map_command_id))
            || self
                .start_child_workflows
                .iter()
                .any(|message| foreign(&message.command_id) || message.child_map_item.is_some())
            || self.schedule_activities.iter().any(|task| {
                foreign(&task.command_id)
                    || &task.run_id != run
                    || task.map_item.is_some()
                    || !task.activity_id.matches_command(&task.command_id)
            })
        {
            return Err(crate::Error::Nondeterminism(format!(
                "invalid command owner or derived task identity for workflow run {run}"
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
pub struct WorkflowTaskCommitBatch {
    pub commits: Vec<WorkflowTaskCommitInput>,
}

#[derive(Clone, Debug)]
pub struct WorkflowTaskCommitInput {
    pub claim: WorkflowTaskClaim,
    pub commit: WorkflowTaskCommit,
}

#[derive(Clone, Debug)]
pub struct WorkflowTaskCommitBatchResult {
    pub claim: WorkflowTaskClaim,
    /// The run's new history tail, or why this item could not be applied.
    pub result: Result<EventId>,
}

#[derive(Clone, Debug)]
pub struct ClaimActivityOptions {
    pub namespace: Namespace,
    pub task_queue: TaskQueue,
    pub registered_activity_names: Vec<ActivityName>,
    pub lease_duration: Duration,
}

#[derive(Clone, Debug)]
pub struct ClaimActivityTasksOptions {
    pub claim: ClaimActivityOptions,
    pub limit: usize,
}

#[derive(Clone, Debug)]
pub struct ActivityTaskClaim {
    pub activity_id: ActivityId,
    pub worker_id: WorkerId,
    pub token: u64,
}

#[derive(Clone, Debug)]
pub struct ClaimedActivityTask {
    pub task: ActivityTask,
    pub claim: ActivityTaskClaim,
}

#[derive(Clone, Debug)]
pub struct ActivityHeartbeatRequest {
    pub claim: ActivityTaskClaim,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActivityHeartbeatOutcome {
    Recorded,
    AlreadyCompleted,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum WaitKind {
    Timer,
    Signal,
}

#[derive(Clone, Debug)]
pub struct WaitRecord {
    pub wait_id: WaitId,
    pub run_id: RunId,
    pub command_id: crate::CommandId,
    pub kind: WaitKind,
    pub key: String,
    pub ready_at: Option<TimestampMs>,
}

#[derive(Clone, Debug)]
pub struct SignalWorkflowRequest {
    pub namespace: Namespace,
    pub workflow_id: WorkflowId,
    pub signal_id: SignalId,
    pub signal_name: SignalName,
    pub payload: PayloadRef,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SignalWorkflowOutcome {
    Accepted,
    Duplicate,
}

#[derive(Clone, Debug)]
pub struct ReadSignalInboxRequest {
    pub run_id: RunId,
    pub signal_name: SignalName,
}

#[derive(Clone, Debug, Default)]
pub struct ReadSignalInboxesRequest {
    pub requests: Vec<ReadSignalInboxRequest>,
}

#[derive(Clone, Debug)]
pub struct SignalInboxRecord {
    pub signal_id: SignalId,
    pub signal_name: SignalName,
    pub payload: PayloadRef,
}

#[derive(Clone, Debug)]
pub struct FireDueTimersRequest {
    pub namespace: Namespace,
    pub now: TimestampMs,
    pub limit: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FireDueTimersOutcome {
    pub fired: usize,
}

#[derive(Clone, Debug)]
pub struct TimeoutDueActivitiesRequest {
    pub namespace: Namespace,
    pub now: TimestampMs,
    pub limit: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TimeoutDueActivitiesOutcome {
    pub timed_out: usize,
}

#[derive(Clone, Debug)]
pub struct RunDueMaintenanceRequest {
    pub namespace: Namespace,
    pub now: TimestampMs,
    pub timer_limit: usize,
    pub activity_limit: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RunDueMaintenanceOutcome {
    pub timers_fired: usize,
    pub activities_timed_out: usize,
}

#[derive(Clone, Debug)]
pub struct CompleteActivityRequest {
    pub claim: ActivityTaskClaim,
    pub result: PayloadRef,
}

#[derive(Clone, Debug)]
pub struct CompleteActivityTasksRequest {
    pub completions: Vec<CompleteActivityRequest>,
}

#[derive(Debug)]
pub struct CompleteActivityTaskBatchResult {
    pub claim: ActivityTaskClaim,
    pub result: Result<CompleteActivityOutcome>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompleteActivityOutcome {
    Completed { event_id: EventId },
    AlreadyCompleted,
}

#[derive(Clone, Debug)]
pub struct FailActivityRequest {
    pub claim: ActivityTaskClaim,
    pub failure: DurableFailure,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FailActivityOutcome {
    /// The attempt the retry will carry and when it becomes claimable.
    RetryScheduled {
        next_attempt: u32,
        ready_at: TimestampMs,
    },
    Failed {
        event_id: EventId,
    },
    AlreadyCompleted,
}

#[derive(Clone, Debug)]
pub struct DispatchChildWorkflowStartsRequest {
    pub namespace: Namespace,
    pub limit: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DispatchChildWorkflowStartsOutcome {
    pub dispatched: usize,
}

#[derive(Clone, Debug)]
pub struct QueryProjectionRequest {
    pub namespace: Namespace,
    pub workflow_id: WorkflowId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum QueryProjectionOutcome {
    Found {
        run_id: RunId,
        event_id: EventId,
        payload: PayloadRef,
    },
    /// No workflow with that id exists in the namespace.
    NotFound,
    /// The workflow exists and has published no projection.
    NoProjection,
}

#[derive(Clone, Debug, Default)]
pub struct WorkflowChangeVersionsRequest {
    pub namespace: Namespace,
    pub workflow_id: Option<WorkflowId>,
    pub run_id: Option<RunId>,
    pub change_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkflowChangeVersionRecord {
    pub namespace: Namespace,
    pub workflow_id: WorkflowId,
    pub workflow_type: WorkflowType,
    pub run_id: RunId,
    pub change_id: String,
    pub version: i32,
    pub marker_kind: WorkflowChangeMarkerKind,
    pub status: WorkflowChangeVersionStatus,
    pub command_seq: crate::CommandSeq,
    pub first_event_id: EventId,
    pub last_seen_at: TimestampMs,
}

/// Grace period protecting blobs uploaded by in-flight commits. Blob uploads
/// happen before the durable commit. Age is a retention policy; it cannot
/// exclude racing writers. Destructive sweeps require quiescent writers.
pub const DEFAULT_PAYLOAD_GC_MIN_AGE: Duration = Duration::from_secs(60 * 60);

#[derive(Clone, Debug)]
pub struct PayloadGarbageCollectionRequest {
    pub dry_run: bool,
    /// The caller asserts that every writer sharing the provider/blob store
    /// is stopped and drained, and remains so until this sweep returns.
    /// Required for deletion; dry runs may run concurrently with writers.
    pub writers_quiescent: bool,
    /// The caller has verified that this database alone owns all external
    /// store objects. Required to sweep an external prefix, even offline.
    pub exclusive_store: bool,
    /// Minimum age of an orphan eligible for offline collection.
    pub min_age: Duration,
}

impl PayloadGarbageCollectionRequest {
    pub(crate) fn validate_external(&self) -> Result<()> {
        self.validate()?;
        if !self.dry_run && !self.exclusive_store {
            return Err(crate::Error::Backend(
                "destructive payload GC requires an exclusive store. Verify this database owns the entire prefix before setting exclusive_store".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if !self.dry_run && !self.writers_quiescent {
            return Err(crate::Error::Backend(
                "destructive payload GC requires quiescent writers; stop and drain all writers sharing the store, then set writers_quiescent".into(),
            ));
        }
        Ok(())
    }
}

impl Default for PayloadGarbageCollectionRequest {
    fn default() -> Self {
        Self {
            dry_run: false,
            writers_quiescent: false,
            exclusive_store: false,
            min_age: DEFAULT_PAYLOAD_GC_MIN_AGE,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PayloadRootsOutcome {
    pub roots: Vec<PayloadRootRef>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PayloadRootRef {
    Payload(PayloadRef),
    ActivityMapInputManifest(PayloadRef),
    ActivityMapResultManifest(PayloadRef),
    ChildWorkflowMapResultManifest(PayloadRef),
}

impl PayloadRootRef {
    pub fn payload(&self) -> &PayloadRef {
        match self {
            Self::Payload(payload)
            | Self::ActivityMapInputManifest(payload)
            | Self::ActivityMapResultManifest(payload)
            | Self::ChildWorkflowMapResultManifest(payload) => payload,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PayloadGarbageCollectionOutcome {
    pub scanned_blobs: usize,
    pub retained_blobs: usize,
    pub deleted_blobs: usize,
    /// Garbage blobs whose deletion failed. The sweep records them and
    /// continues instead of aborting; they stay candidates for the next run.
    pub failed_blobs: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkflowChangeMarkerKind {
    Version,
    DeprecatedPatch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkflowChangeVersionStatus {
    Open,
    Closed,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WorkflowChangeVersionsOutcome {
    pub records: Vec<WorkflowChangeVersionRecord>,
}

impl WorkflowChangeVersionsOutcome {
    pub fn safe_to_remove(&self) -> bool {
        self.records
            .iter()
            .all(|record| record.status == WorkflowChangeVersionStatus::Closed)
    }
}
