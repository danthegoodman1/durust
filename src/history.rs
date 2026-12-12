use crate::{
    ActivityId, ActivityName, CommandId, CommandSeq, DurableFailure, Error, EventId, PayloadRef,
    Result, RetryPolicy, RunId, SignalId, SignalName, TaskQueue, TimestampMs, WorkflowType,
};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandFingerprint {
    pub kind: CommandKind,
    pub name: String,
    pub input_digest: Option<String>,
    pub options_digest: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CommandKind {
    Activity,
    ActivityMap,
    ChildWorkflow,
    ChildWorkflowMap,
    Timer,
    Signal,
    VersionMarker,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityScheduled {
    pub command_id: CommandId,
    pub activity_name: ActivityName,
    pub task_queue: TaskQueue,
    pub retry_policy: RetryPolicy,
    pub start_to_close_timeout: Option<Duration>,
    pub heartbeat_timeout: Option<Duration>,
    pub input: PayloadRef,
    pub fingerprint: CommandFingerprint,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityCompleted {
    pub command_id: CommandId,
    pub result: PayloadRef,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityFailed {
    pub command_id: CommandId,
    pub failure: DurableFailure,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityTimedOut {
    pub command_id: CommandId,
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimerStarted {
    pub command_id: CommandId,
    pub fire_at: TimestampMs,
    pub fingerprint: CommandFingerprint,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimerFired {
    pub command_id: CommandId,
    pub fired_at: TimestampMs,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignalConsumed {
    pub command_id: CommandId,
    pub signal_id: SignalId,
    pub signal_name: SignalName,
    pub payload: PayloadRef,
    pub fingerprint: CommandFingerprint,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityMapInputManifest {
    pub item_count: usize,
    pub page_lengths: Vec<usize>,
    pub pages: Vec<PayloadRef>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityMapInputPage {
    pub items: Vec<PayloadRef>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityMapResultManifest {
    pub name: String,
    pub item_count: usize,
    pub page_lengths: Vec<usize>,
    pub pages: Vec<PayloadRef>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityMapResultPage {
    pub results: Vec<PayloadRef>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityMapScheduled {
    pub command_id: CommandId,
    pub activity_name: ActivityName,
    pub task_queue: TaskQueue,
    pub retry_policy: RetryPolicy,
    pub start_to_close_timeout: Option<Duration>,
    pub heartbeat_timeout: Option<Duration>,
    pub input_manifest: PayloadRef,
    pub result_manifest_name: String,
    pub max_in_flight: usize,
    pub fingerprint: CommandFingerprint,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityMapCompleted {
    pub command_id: CommandId,
    pub result_manifest: PayloadRef,
    pub item_count: usize,
    pub success_count: usize,
    pub failure_count: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityMapFailed {
    pub command_id: CommandId,
    pub failure: DurableFailure,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChildWorkflowMapFailureMode {
    #[default]
    FailFast,
    CollectAll,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ParentClosePolicy {
    #[default]
    Cancel,
    Abandon,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildWorkflowStartRequested {
    pub command_id: CommandId,
    pub workflow_type: WorkflowType,
    pub workflow_id: crate::WorkflowId,
    pub task_queue: TaskQueue,
    pub input: PayloadRef,
    pub parent_close_policy: ParentClosePolicy,
    pub fingerprint: CommandFingerprint,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildWorkflowStarted {
    pub command_id: CommandId,
    pub workflow_id: crate::WorkflowId,
    pub run_id: RunId,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildWorkflowCompleted {
    pub command_id: CommandId,
    pub result: PayloadRef,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildWorkflowFailed {
    pub command_id: CommandId,
    pub failure: DurableFailure,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildWorkflowCancelled {
    pub command_id: CommandId,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildWorkflowMapScheduled {
    pub command_id: CommandId,
    pub workflow_type: WorkflowType,
    pub task_queue: TaskQueue,
    pub input_manifest: PayloadRef,
    pub result_manifest_name: String,
    pub workflow_id_prefix: String,
    pub max_in_flight: usize,
    pub parent_close_policy: ParentClosePolicy,
    pub failure_mode: ChildWorkflowMapFailureMode,
    pub fingerprint: CommandFingerprint,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildWorkflowMapCompleted {
    pub command_id: CommandId,
    pub result_manifest: PayloadRef,
    pub item_count: usize,
    pub success_count: usize,
    pub failure_count: usize,
    pub cancellation_count: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildWorkflowMapFailed {
    pub command_id: CommandId,
    pub failure: DurableFailure,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChildWorkflowMapResultManifest {
    pub name: String,
    pub item_count: usize,
    pub page_lengths: Vec<usize>,
    pub pages: Vec<PayloadRef>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildWorkflowMapResultPage {
    pub outcomes: Vec<ChildWorkflowMapItemOutcome>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum ChildWorkflowMapItemOutcome {
    Succeeded { result: PayloadRef },
    Failed { failure: DurableFailure },
    Cancelled { reason: String },
}

/// The branch a `select!` or `select_all` chose, recorded so replay follows
/// the decision instead of recomputing it. `branches_digest` pins the branch
/// set the decision was made over.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectWinner {
    pub select_command_id: CommandId,
    pub branch_ordinal: u32,
    pub branches_digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionMarker {
    pub command_id: CommandId,
    pub change_id: String,
    pub version: i32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeprecatedPatchMarker {
    pub command_id: CommandId,
    pub patch_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SideEffectMarker {
    pub command_id: CommandId,
    pub key: String,
    pub value: PayloadRef,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum HistoryEventData {
    WorkflowStarted {
        workflow_type: WorkflowType,
        input: PayloadRef,
    },
    WorkflowCompleted {
        result: PayloadRef,
    },
    WorkflowFailed {
        failure: DurableFailure,
    },
    WorkflowCancelled {
        reason: String,
    },
    WorkflowContinuedAsNew {
        input: PayloadRef,
    },
    WorkflowTaskStarted,
    ActivityScheduled(ActivityScheduled),
    ActivityMapScheduled(ActivityMapScheduled),
    ActivityMapCompleted(ActivityMapCompleted),
    ActivityMapFailed(ActivityMapFailed),
    ActivityCompleted(ActivityCompleted),
    ActivityFailed(ActivityFailed),
    ActivityTimedOut(ActivityTimedOut),
    ChildWorkflowStartRequested(ChildWorkflowStartRequested),
    ChildWorkflowStarted(ChildWorkflowStarted),
    ChildWorkflowCompleted(ChildWorkflowCompleted),
    ChildWorkflowFailed(ChildWorkflowFailed),
    ChildWorkflowCancelled(ChildWorkflowCancelled),
    ChildWorkflowMapScheduled(ChildWorkflowMapScheduled),
    ChildWorkflowMapCompleted(ChildWorkflowMapCompleted),
    ChildWorkflowMapFailed(ChildWorkflowMapFailed),
    TimerStarted(TimerStarted),
    TimerFired(TimerFired),
    SignalConsumed(SignalConsumed),
    SelectWinner(SelectWinner),
    VersionMarker(VersionMarker),
    DeprecatedPatchMarker(DeprecatedPatchMarker),
    SideEffectMarker(SideEffectMarker),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryEvent {
    pub event_id: EventId,
    pub data: HistoryEventData,
}

impl HistoryEvent {
    /// The event's type, read from its data; nothing stores it separately.
    pub fn event_type(&self) -> HistoryEventType {
        self.data.event_type()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum HistoryEventType {
    WorkflowStarted,
    WorkflowCompleted,
    WorkflowFailed,
    WorkflowCancelled,
    WorkflowContinuedAsNew,
    WorkflowTaskStarted,
    ActivityScheduled,
    ActivityMapScheduled,
    ActivityMapCompleted,
    ActivityMapFailed,
    ActivityCompleted,
    ActivityFailed,
    ActivityTimedOut,
    ChildWorkflowStartRequested,
    ChildWorkflowStarted,
    ChildWorkflowCompleted,
    ChildWorkflowFailed,
    ChildWorkflowCancelled,
    ChildWorkflowMapScheduled,
    ChildWorkflowMapCompleted,
    ChildWorkflowMapFailed,
    TimerStarted,
    TimerFired,
    SignalConsumed,
    SelectWinner,
    VersionMarker,
    DeprecatedPatchMarker,
    SideEffectMarker,
}

impl HistoryEventData {
    pub fn event_type(&self) -> HistoryEventType {
        match self {
            Self::WorkflowStarted { .. } => HistoryEventType::WorkflowStarted,
            Self::WorkflowCompleted { .. } => HistoryEventType::WorkflowCompleted,
            Self::WorkflowFailed { .. } => HistoryEventType::WorkflowFailed,
            Self::WorkflowCancelled { .. } => HistoryEventType::WorkflowCancelled,
            Self::WorkflowContinuedAsNew { .. } => HistoryEventType::WorkflowContinuedAsNew,
            Self::WorkflowTaskStarted => HistoryEventType::WorkflowTaskStarted,
            Self::ActivityScheduled(_) => HistoryEventType::ActivityScheduled,
            Self::ActivityMapScheduled(_) => HistoryEventType::ActivityMapScheduled,
            Self::ActivityMapCompleted(_) => HistoryEventType::ActivityMapCompleted,
            Self::ActivityMapFailed(_) => HistoryEventType::ActivityMapFailed,
            Self::ActivityCompleted(_) => HistoryEventType::ActivityCompleted,
            Self::ActivityFailed(_) => HistoryEventType::ActivityFailed,
            Self::ActivityTimedOut(_) => HistoryEventType::ActivityTimedOut,
            Self::ChildWorkflowStartRequested(_) => HistoryEventType::ChildWorkflowStartRequested,
            Self::ChildWorkflowStarted(_) => HistoryEventType::ChildWorkflowStarted,
            Self::ChildWorkflowCompleted(_) => HistoryEventType::ChildWorkflowCompleted,
            Self::ChildWorkflowFailed(_) => HistoryEventType::ChildWorkflowFailed,
            Self::ChildWorkflowCancelled(_) => HistoryEventType::ChildWorkflowCancelled,
            Self::ChildWorkflowMapScheduled(_) => HistoryEventType::ChildWorkflowMapScheduled,
            Self::ChildWorkflowMapCompleted(_) => HistoryEventType::ChildWorkflowMapCompleted,
            Self::ChildWorkflowMapFailed(_) => HistoryEventType::ChildWorkflowMapFailed,
            Self::TimerStarted(_) => HistoryEventType::TimerStarted,
            Self::TimerFired(_) => HistoryEventType::TimerFired,
            Self::SignalConsumed(_) => HistoryEventType::SignalConsumed,
            Self::SelectWinner(_) => HistoryEventType::SelectWinner,
            Self::VersionMarker(_) => HistoryEventType::VersionMarker,
            Self::DeprecatedPatchMarker(_) => HistoryEventType::DeprecatedPatchMarker,
            Self::SideEffectMarker(_) => HistoryEventType::SideEffectMarker,
        }
    }

    /// The command sequence this event belongs to, when it carries one.
    /// Providers persist it as an indexed column so per-command lookups
    /// (for example child-terminal notification dedup) do not decode history
    /// payloads; the column stays derivable from the event data.
    pub fn command_seq(&self) -> Option<CommandSeq> {
        self.command_id().map(|id| id.seq)
    }

    pub(crate) fn command_id(&self) -> Option<&CommandId> {
        let command_id = match self {
            Self::WorkflowStarted { .. }
            | Self::WorkflowCompleted { .. }
            | Self::WorkflowFailed { .. }
            | Self::WorkflowCancelled { .. }
            | Self::WorkflowContinuedAsNew { .. }
            | Self::WorkflowTaskStarted => return None,
            Self::ActivityScheduled(event) => &event.command_id,
            Self::ActivityMapScheduled(event) => &event.command_id,
            Self::ActivityMapCompleted(event) => &event.command_id,
            Self::ActivityMapFailed(event) => &event.command_id,
            Self::ActivityCompleted(event) => &event.command_id,
            Self::ActivityFailed(event) => &event.command_id,
            Self::ActivityTimedOut(event) => &event.command_id,
            Self::ChildWorkflowStartRequested(event) => &event.command_id,
            Self::ChildWorkflowStarted(event) => &event.command_id,
            Self::ChildWorkflowCompleted(event) => &event.command_id,
            Self::ChildWorkflowFailed(event) => &event.command_id,
            Self::ChildWorkflowCancelled(event) => &event.command_id,
            Self::ChildWorkflowMapScheduled(event) => &event.command_id,
            Self::ChildWorkflowMapCompleted(event) => &event.command_id,
            Self::ChildWorkflowMapFailed(event) => &event.command_id,
            Self::TimerStarted(event) => &event.command_id,
            Self::TimerFired(event) => &event.command_id,
            Self::SignalConsumed(event) => &event.command_id,
            Self::SelectWinner(event) => &event.select_command_id,
            Self::VersionMarker(event) => &event.command_id,
            Self::DeprecatedPatchMarker(event) => &event.command_id,
            Self::SideEffectMarker(event) => &event.command_id,
        };
        Some(command_id)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewHistoryEvent {
    pub data: HistoryEventData,
}

impl NewHistoryEvent {
    pub fn new(data: HistoryEventData) -> Self {
        Self { data }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityTask {
    pub activity_id: ActivityId,
    pub run_id: RunId,
    pub command_id: CommandId,
    pub activity_name: ActivityName,
    pub task_queue: TaskQueue,
    pub retry_policy: RetryPolicy,
    pub start_to_close_timeout: Option<Duration>,
    pub heartbeat_timeout: Option<Duration>,
    pub attempt: u32,
    pub input: PayloadRef,
    pub map_item: Option<ActivityMapItem>,
}

impl ActivityTask {
    pub fn from_scheduled(scheduled: &ActivityScheduled) -> Self {
        Self {
            activity_id: ActivityId::new(&scheduled.command_id),
            run_id: scheduled.command_id.run_id.clone(),
            command_id: scheduled.command_id.clone(),
            activity_name: scheduled.activity_name.clone(),
            task_queue: scheduled.task_queue.clone(),
            retry_policy: scheduled.retry_policy.clone(),
            start_to_close_timeout: scheduled.start_to_close_timeout,
            heartbeat_timeout: scheduled.heartbeat_timeout,
            attempt: 1,
            input: scheduled.input.clone(),
            map_item: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityMapItem {
    pub map_command_id: CommandId,
    pub item_ordinal: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityMapTask {
    pub map_command_id: CommandId,
    pub activity_name: ActivityName,
    pub task_queue: TaskQueue,
    pub retry_policy: RetryPolicy,
    pub start_to_close_timeout: Option<Duration>,
    pub heartbeat_timeout: Option<Duration>,
    pub input_manifest: PayloadRef,
    pub result_manifest_name: String,
    pub max_in_flight: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildWorkflowMapItem {
    pub map_command_id: CommandId,
    pub item_ordinal: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildWorkflowMapTask {
    pub map_command_id: CommandId,
    pub workflow_type: WorkflowType,
    pub task_queue: TaskQueue,
    pub input_manifest: PayloadRef,
    pub result_manifest_name: String,
    pub workflow_id_prefix: String,
    pub max_in_flight: usize,
    pub parent_close_policy: ParentClosePolicy,
    pub failure_mode: ChildWorkflowMapFailureMode,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildStartOutboxMessage {
    pub command_id: CommandId,
    pub workflow_type: WorkflowType,
    pub workflow_id: crate::WorkflowId,
    pub task_queue: TaskQueue,
    pub input: PayloadRef,
    pub parent_close_policy: ParentClosePolicy,
    pub child_map_item: Option<ChildWorkflowMapItem>,
}

impl ChildStartOutboxMessage {
    pub fn from_requested(requested: &ChildWorkflowStartRequested) -> Self {
        Self {
            command_id: requested.command_id.clone(),
            workflow_type: requested.workflow_type.clone(),
            workflow_id: requested.workflow_id.clone(),
            task_queue: requested.task_queue.clone(),
            input: requested.input.clone(),
            parent_close_policy: requested.parent_close_policy,
            child_map_item: None,
        }
    }
}

pub fn activity_fingerprint(
    activity_name: ActivityName,
    input_digest: String,
    options_digest: String,
) -> CommandFingerprint {
    CommandFingerprint {
        kind: CommandKind::Activity,
        name: activity_name.0,
        input_digest: Some(input_digest),
        options_digest,
    }
}

pub fn activity_map_fingerprint(
    activity_name: ActivityName,
    input_manifest_digest: String,
    result_manifest_name: String,
    max_in_flight: usize,
    options_digest: String,
) -> CommandFingerprint {
    CommandFingerprint {
        kind: CommandKind::ActivityMap,
        name: activity_name.0,
        input_digest: Some(input_manifest_digest),
        options_digest: format!(
            "{options_digest}:result={result_manifest_name}:max={max_in_flight}"
        ),
    }
}

pub fn child_workflow_fingerprint(
    workflow_type: WorkflowType,
    workflow_id: crate::WorkflowId,
    input_digest: String,
    task_queue: TaskQueue,
    parent_close_policy: ParentClosePolicy,
) -> CommandFingerprint {
    CommandFingerprint {
        kind: CommandKind::ChildWorkflow,
        name: format!("{}@{}", workflow_type.name, workflow_type.version),
        input_digest: Some(input_digest),
        options_digest: if workflow_id.0.contains(":task_queue=")
            || task_queue.0.contains(":task_queue=")
        {
            serde_json::to_string(&(workflow_id.0, task_queue.0, parent_close_policy))
                .expect("child identity is a tuple of strings")
        } else {
            format!(
                "workflow_id={}:task_queue={}:parent_close_policy={:?}",
                workflow_id.0, task_queue.0, parent_close_policy
            )
        },
    }
}

#[allow(clippy::too_many_arguments)]
pub fn child_workflow_map_fingerprint(
    workflow_type: WorkflowType,
    input_manifest_digest: String,
    result_manifest_name: String,
    workflow_id_prefix: String,
    max_in_flight: usize,
    task_queue: TaskQueue,
    parent_close_policy: ParentClosePolicy,
    failure_mode: ChildWorkflowMapFailureMode,
) -> CommandFingerprint {
    CommandFingerprint {
        kind: CommandKind::ChildWorkflowMap,
        name: format!("{}@{}", workflow_type.name, workflow_type.version),
        input_digest: Some(input_manifest_digest),
        options_digest: if [&result_manifest_name, &workflow_id_prefix, &task_queue.0]
            .into_iter()
            .any(|s| s.contains(":prefix=") || s.contains(":max=") || s.contains(":task_queue="))
        {
            serde_json::to_string(&(
                result_manifest_name,
                workflow_id_prefix,
                max_in_flight,
                task_queue.0,
                parent_close_policy,
                failure_mode,
            ))
            .expect("child map identity contains strings and a count")
        } else {
            format!(
                "result={result_manifest_name}:prefix={workflow_id_prefix}:max={max_in_flight}:task_queue={}:parent_close_policy={:?}:failure_mode={:?}",
                task_queue.0, parent_close_policy, failure_mode
            )
        },
    }
}

pub fn timer_fingerprint(kind: &str, deadline: TimestampMs) -> CommandFingerprint {
    CommandFingerprint {
        kind: CommandKind::Timer,
        name: kind.to_owned(),
        input_digest: None,
        options_digest: format!("timestamp-ms:{}", deadline.0),
    }
}

pub fn signal_fingerprint(signal_name: SignalName) -> CommandFingerprint {
    CommandFingerprint {
        kind: CommandKind::Signal,
        name: signal_name.0,
        input_digest: None,
        options_digest: "sha256:default".to_owned(),
    }
}

pub fn version_marker_fingerprint(change_id: &str, version: i32) -> CommandFingerprint {
    CommandFingerprint {
        kind: CommandKind::VersionMarker,
        name: change_id.to_owned(),
        input_digest: None,
        options_digest: format!("version:{version}"),
    }
}

pub fn command_id(run_id: &RunId, seq: u64) -> CommandId {
    CommandId {
        run_id: run_id.clone(),
        seq: CommandSeq(seq),
    }
}

pub fn encode_activity_map_input_manifest(
    items: Vec<PayloadRef>,
    page_size: usize,
) -> Result<PayloadRef> {
    encode_activity_map_input_manifest_with_codec(items, page_size, crate::CodecId::MessagePack)
}

pub fn encode_activity_map_input_manifest_with_codec(
    items: Vec<PayloadRef>,
    page_size: usize,
    codec: crate::CodecId,
) -> Result<PayloadRef> {
    let page_size = page_size.max(1);
    let item_count = items.len();
    let mut page_lengths = Vec::new();
    let mut pages = Vec::new();
    for chunk in items.chunks(page_size) {
        page_lengths.push(chunk.len());
        pages.push(crate::encode_payload_with_codec(
            &ActivityMapInputPage {
                items: chunk.to_vec(),
            },
            codec,
        )?);
    }
    crate::encode_payload_with_codec(
        &ActivityMapInputManifest {
            item_count,
            page_lengths,
            pages,
        },
        codec,
    )
}

/// Fingerprint the ordered page boundaries, codecs and length-delimited
/// item bytes. Schema labels on embedded references are runtime-local.
/// Opaque manifests retain their byte identity without performing I/O.
pub(crate) fn map_input_digest(input: &PayloadRef) -> Result<String> {
    use sha2::{Digest, Sha256};
    if matches!(input, PayloadRef::Blob { .. }) {
        return Ok(crate::payload_digest(input));
    }
    let root: ActivityMapInputManifest = crate::decode_payload(input)?;
    if root.pages.len() != root.page_lengths.len() {
        return Err(Error::PayloadDecode("map page count mismatch".into()));
    }
    let mut hash = Sha256::new();
    hash.update(format!("{}:", root.item_count));
    let mut count = 0usize;
    for (length, page) in root.page_lengths.iter().zip(root.pages) {
        if matches!(page, PayloadRef::Blob { .. }) {
            return Ok(crate::payload_digest(input));
        }
        let page: ActivityMapInputPage = crate::decode_payload(&page)?;
        if page.items.len() != *length {
            return Err(Error::PayloadDecode("map page length mismatch".into()));
        }
        count += page.items.len();
        hash.update(format!("{length}:"));
        for item in page.items {
            let PayloadRef::Inline { codec, bytes, .. } = item else {
                return Ok(crate::payload_digest(input));
            };
            hash.update(format!("{codec:?}:{}:", bytes.len()));
            hash.update(bytes);
        }
    }
    if count != root.item_count {
        return Err(Error::PayloadDecode("map item count mismatch".into()));
    }
    Ok(format!("map-v1:{}", hex::encode(hash.finalize())))
}

pub fn activity_map_input_at(
    manifest: &ActivityMapInputManifest,
    item_ordinal: u64,
) -> Result<PayloadRef> {
    let item_ordinal = usize::try_from(item_ordinal)
        .map_err(|_| Error::PayloadDecode("activity map item ordinal overflow".to_owned()))?;
    if item_ordinal >= manifest.item_count {
        return Err(Error::PayloadDecode(format!(
            "activity map item ordinal {item_ordinal} out of bounds"
        )));
    }

    let mut base = 0usize;
    for (page_index, page_len) in manifest.page_lengths.iter().copied().enumerate() {
        let end = base.saturating_add(page_len);
        if item_ordinal < end {
            let page_ref = manifest.pages.get(page_index).ok_or_else(|| {
                Error::PayloadDecode(format!("activity map manifest missing page {page_index}"))
            })?;
            let page: ActivityMapInputPage = crate::decode_payload(page_ref)?;
            let page_offset = item_ordinal - base;
            return page.items.get(page_offset).cloned().ok_or_else(|| {
                Error::PayloadDecode(format!(
                    "activity map page {page_index} missing item offset {page_offset}"
                ))
            });
        }
        base = end;
    }

    Err(Error::PayloadDecode(format!(
        "activity map manifest page lengths do not cover item ordinal {item_ordinal}"
    )))
}

pub fn encode_activity_map_result_manifest_with_codec(
    name: String,
    results: Vec<PayloadRef>,
    page_lengths: &[usize],
    codec: crate::CodecId,
) -> Result<PayloadRef> {
    let item_count = results.len();
    let expected: usize = page_lengths.iter().copied().sum();
    if expected != item_count {
        return Err(Error::PayloadEncode(format!(
            "activity map result page lengths cover {expected} items, expected {item_count}"
        )));
    }

    let mut pages = Vec::new();
    let mut offset = 0usize;
    for page_len in page_lengths {
        let end = offset + page_len;
        pages.push(crate::encode_payload_with_codec(
            &ActivityMapResultPage {
                results: results[offset..end].to_vec(),
            },
            codec,
        )?);
        offset = end;
    }

    crate::encode_payload_with_codec(
        &ActivityMapResultManifest {
            name,
            item_count,
            page_lengths: page_lengths.to_vec(),
            pages,
        },
        codec,
    )
}

pub fn decode_activity_map_result_refs(manifest_ref: &PayloadRef) -> Result<Vec<PayloadRef>> {
    let manifest: ActivityMapResultManifest = crate::decode_payload(manifest_ref)?;
    let mut results = Vec::with_capacity(manifest.item_count);
    for (page_index, page_ref) in manifest.pages.iter().enumerate() {
        let page: ActivityMapResultPage = crate::decode_payload(page_ref)?;
        let expected_len = manifest
            .page_lengths
            .get(page_index)
            .copied()
            .ok_or_else(|| {
                Error::PayloadDecode(format!(
                    "activity map result manifest missing page length {page_index}"
                ))
            })?;
        if page.results.len() != expected_len {
            return Err(Error::PayloadDecode(format!(
                "activity map result page {page_index} has {} results, expected {expected_len}",
                page.results.len()
            )));
        }
        results.extend(page.results);
    }
    if results.len() != manifest.item_count {
        return Err(Error::PayloadDecode(format!(
            "activity map result manifest decoded {} results, expected {}",
            results.len(),
            manifest.item_count
        )));
    }
    Ok(results)
}

pub fn encode_child_workflow_map_result_manifest_with_codec(
    name: String,
    outcomes: Vec<ChildWorkflowMapItemOutcome>,
    page_lengths: &[usize],
    codec: crate::CodecId,
) -> Result<PayloadRef> {
    let item_count = outcomes.len();
    let expected: usize = page_lengths.iter().copied().sum();
    if expected != item_count {
        return Err(Error::PayloadEncode(format!(
            "child workflow map result page lengths cover {expected} items, expected {item_count}"
        )));
    }

    let mut pages = Vec::new();
    let mut offset = 0usize;
    for page_len in page_lengths {
        let end = offset + page_len;
        pages.push(crate::encode_payload_with_codec(
            &ChildWorkflowMapResultPage {
                outcomes: outcomes[offset..end].to_vec(),
            },
            codec,
        )?);
        offset = end;
    }

    crate::encode_payload_with_codec(
        &ChildWorkflowMapResultManifest {
            name,
            item_count,
            page_lengths: page_lengths.to_vec(),
            pages,
        },
        codec,
    )
}

pub fn decode_child_workflow_map_outcomes(
    manifest_ref: &PayloadRef,
) -> Result<Vec<ChildWorkflowMapItemOutcome>> {
    let manifest: ChildWorkflowMapResultManifest = crate::decode_payload(manifest_ref)?;
    let mut outcomes = Vec::with_capacity(manifest.item_count);
    for (page_index, page_ref) in manifest.pages.iter().enumerate() {
        let page: ChildWorkflowMapResultPage = crate::decode_payload(page_ref)?;
        let expected_len = manifest
            .page_lengths
            .get(page_index)
            .copied()
            .ok_or_else(|| {
                Error::PayloadDecode(format!(
                    "child workflow map result manifest missing page length {page_index}"
                ))
            })?;
        if page.outcomes.len() != expected_len {
            return Err(Error::PayloadDecode(format!(
                "child workflow map result page {page_index} has {} outcomes, expected {expected_len}",
                page.outcomes.len()
            )));
        }
        outcomes.extend(page.outcomes);
    }
    if outcomes.len() != manifest.item_count {
        return Err(Error::PayloadDecode(format!(
            "child workflow map result manifest decoded {} outcomes, expected {}",
            outcomes.len(),
            manifest.item_count
        )));
    }
    Ok(outcomes)
}

pub fn decode_child_workflow_map_success_refs(
    manifest_ref: &PayloadRef,
) -> Result<Vec<PayloadRef>> {
    decode_child_workflow_map_outcomes(manifest_ref)?
        .into_iter()
        .map(|outcome| match outcome {
            ChildWorkflowMapItemOutcome::Succeeded { result } => Ok(result),
            ChildWorkflowMapItemOutcome::Failed { failure } => {
                Err(Error::ChildWorkflowFailed(failure))
            }
            ChildWorkflowMapItemOutcome::Cancelled { reason } => {
                Err(Error::ChildWorkflowCancelled(reason))
            }
        })
        .collect()
}

pub const ACTIVITY_MAP_MANIFEST_PAGE_SIZE: usize = 1024;
pub const CHILD_WORKFLOW_MAP_MANIFEST_PAGE_SIZE: usize = 1024;
