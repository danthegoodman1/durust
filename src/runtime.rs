use crate::{
    Activity, ActivityMapCompleted, ActivityMapScheduled, ActivityMapTask, ActivityOptions,
    ActivityScheduled, ActivityTask, ChildStartOutboxMessage, ChildWorkflowCompleted,
    ChildWorkflowMapCompleted, ChildWorkflowMapFailureMode, ChildWorkflowMapScheduled,
    ChildWorkflowMapTask, ChildWorkflowStarted, CommandFingerprint, CommandId, CommandSeq,
    DeprecatedPatchMarker, Error, HistoryEvent, HistoryEventData, NewHistoryEvent,
    ParentClosePolicy, PayloadRef, Result, RunId, SelectWinner, SideEffectMarker, SignalConsumed,
    SignalId, SignalName, TaskQueue, TimerFired, TimerStarted, TimestampMs, VersionMarker, WaitId,
    WaitKind, WaitRecord, Workflow, WorkflowId, activity_fingerprint, activity_map_fingerprint,
    child_workflow_fingerprint, child_workflow_map_fingerprint, command_id, payload_digest,
    signal_fingerprint, timer_fingerprint,
};
use futures::future::BoxFuture;
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

thread_local! {
    static CURRENT_CONTEXT: Cell<*mut RuntimeContext> = const { Cell::new(std::ptr::null_mut()) };
    static CURRENT_ACTIVITY_CONTEXT: Cell<*const ActivityRuntimeContext> = const { Cell::new(std::ptr::null()) };
}

/// Address parked in a context slot while `with_context` /
/// `with_activity_context` holds the context borrow. It is never dereferenced.
/// It exists so a nested durable API call is reported as re-entrancy rather
/// than as "no context installed", which a plain null could not distinguish.
const BORROWED_CONTEXT_ADDR: usize = 1;

/// Lowest address a live context pointer can hold. Both context types are
/// pointer-aligned, so no live context can collide with the borrow sentinel and
/// one `addr() < LIVE_CONTEXT_ADDR` comparison rejects both unusable states for
/// the same single branch the previous null check cost.
const LIVE_CONTEXT_ADDR: usize = BORROWED_CONTEXT_ADDR + 1;

const _: () = assert!(std::mem::align_of::<RuntimeContext>() >= LIVE_CONTEXT_ADDR);
const _: () = assert!(std::mem::align_of::<ActivityRuntimeContext>() >= LIVE_CONTEXT_ADDR);

/// Restores a thread-local context slot when dropped, including when the
/// guarded call unwinds. Restoring sequentially after the call would leave a
/// freed context installed for the next task scheduled on this thread.
///
/// `P: Copy` is load-bearing, not a convenience. This `Drop` runs while an
/// unwind is in flight, and a panic raised during an unwind aborts the process,
/// so it must be structurally incapable of panicking. `Copy` and `Drop` are
/// mutually exclusive in Rust, so no instantiation of `P` can run a user
/// destructor here. Do not relax the bound to `Clone`.
struct ContextRestore<'slot, P: Copy> {
    slot: &'slot Cell<P>,
    previous: P,
}

impl<'slot, P: Copy> ContextRestore<'slot, P> {
    fn install(slot: &'slot Cell<P>, next: P) -> Self {
        let previous = slot.replace(next);
        Self { slot, previous }
    }
}

impl<P: Copy> Drop for ContextRestore<'_, P> {
    fn drop(&mut self) {
        self.slot.set(self.previous);
    }
}

#[cold]
#[inline(never)]
fn workflow_context_unavailable(installed: *mut RuntimeContext) -> ! {
    if installed.addr() == BORROWED_CONTEXT_ADDR {
        // Name the shapes of user code that can be running inside the borrow
        // rather than asserting one of them. The caller is not always a
        // `side_effect` closure: a `Serialize` impl encoded by a durable API
        // reaches here too, and so does any other callback a durable API
        // invokes. Naming the re-entered API instead would point at the wrong
        // end of the call.
        panic!(
            "durust durable APIs are not re-entrant: this call ran while another durable API held \
             the workflow context. The caller is user code executing inside that borrow — most \
             often a `side_effect` closure, but also a `Serialize` impl on a value a durable API \
             is encoding, or any other callback a durable API invokes. Compute the value first \
             and call the durable API outside the callback."
        );
    }
    panic!("durust durable APIs must be polled inside a workflow task");
}

#[cold]
#[inline(never)]
fn activity_context_unavailable(installed: *const ActivityRuntimeContext) -> ! {
    if installed.addr() == BORROWED_CONTEXT_ADDR {
        panic!(
            "durust activity APIs are not re-entrant: this call ran inside another activity API's \
             callback"
        );
    }
    panic!("durust activity APIs must be polled inside an activity task");
}

pub(crate) fn poll_with_runtime_context<F, T>(
    context: &mut RuntimeContext,
    poll: F,
) -> Poll<Result<T>>
where
    F: FnOnce() -> Poll<Result<T>>,
{
    CURRENT_CONTEXT.with(|slot| {
        // The guard restores the previous pointer even if `poll` unwinds. A
        // sequential restore would leak a dangling `*mut RuntimeContext` into
        // this thread's slot, which the next workflow task would dereference.
        let _restore = ContextRestore::install(slot, context as *mut RuntimeContext);
        poll()
    })
}

/// Encodes a workflow's output under the context borrow, so a durable API
/// reached from the output's `Serialize` impl trips the re-entrancy guard and
/// fails the task without committing, as TypeScript's completion frame does.
/// Outside the borrow the nested call would succeed and append its marker
/// ahead of `WorkflowCompleted`, and the two runtimes would commit different
/// histories for the same program.
pub(crate) fn encode_workflow_output<T>(output: &T, codec: crate::CodecId) -> Result<PayloadRef>
where
    T: serde::Serialize + ?Sized,
{
    with_context(|_| crate::encode_payload_with_codec(output, codec))
}

fn with_context<T>(f: impl FnOnce(&mut RuntimeContext) -> T) -> T {
    CURRENT_CONTEXT.with(|slot| {
        let ptr = slot.get();
        if ptr.addr() < LIVE_CONTEXT_ADDR {
            workflow_context_unavailable(ptr);
        }
        // Take the pointer out of the slot for the duration of `f`. A durable
        // API called from inside `f` — a `side_effect` closure is the reachable
        // case — would otherwise produce a second live `&mut RuntimeContext`,
        // which is aliasing UB, and would allocate its command seq and push its
        // marker ahead of the outer command's, poisoning replay permanently.
        // The guard also restores the pointer when `f` unwinds.
        let _restore = ContextRestore::install(
            slot,
            std::ptr::without_provenance_mut(BORROWED_CONTEXT_ADDR),
        );
        // SAFETY: the slot holds the pointer installed by
        // `poll_with_runtime_context`, which borrows the context for the whole
        // poll and does not move it. The guard above makes this the only live
        // `&mut RuntimeContext` for the duration of `f`.
        unsafe { f(&mut *ptr) }
    })
}

pub(crate) struct ActivityRuntimeContext {
    heartbeat:
        Box<dyn Fn() -> BoxFuture<'static, Result<crate::ActivityHeartbeatOutcome>> + Send + Sync>,
}

impl ActivityRuntimeContext {
    pub(crate) fn new(
        heartbeat: impl Fn() -> BoxFuture<'static, Result<crate::ActivityHeartbeatOutcome>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            heartbeat: Box::new(heartbeat),
        }
    }
}

pub(crate) fn poll_with_activity_context<F, T>(
    context: &ActivityRuntimeContext,
    poll: F,
) -> Poll<Result<T>>
where
    F: FnOnce() -> Poll<Result<T>>,
{
    CURRENT_ACTIVITY_CONTEXT.with(|slot| {
        // As in `poll_with_runtime_context`: restore on unwind, not after.
        let _restore = ContextRestore::install(slot, context as *const ActivityRuntimeContext);
        poll()
    })
}

fn with_activity_context<T>(f: impl FnOnce(&ActivityRuntimeContext) -> T) -> T {
    CURRENT_ACTIVITY_CONTEXT.with(|slot| {
        let ptr = slot.get();
        if ptr.addr() < LIVE_CONTEXT_ADDR {
            activity_context_unavailable(ptr);
        }
        // Taken out for the duration of `f` for the same reason as
        // `with_context`, and restored by the guard even if `f` unwinds.
        let _restore =
            ContextRestore::install(slot, std::ptr::without_provenance(BORROWED_CONTEXT_ADDR));
        // SAFETY: the slot holds the pointer installed by
        // `poll_with_activity_context`, which borrows the context for the whole
        // poll and does not move it.
        unsafe { f(&*ptr) }
    })
}

#[derive(Debug)]
pub(crate) struct RuntimeContext {
    run_id: RunId,
    worker_workflow_task_queue: TaskQueue,
    worker_activity_task_queue: TaskQueue,
    payload_codec: crate::CodecId,
    default_activity_options: ActivityOptions,
    now: TimestampMs,
    replay_events: Vec<HistoryEvent>,
    replay_cursor: usize,
    last_loaded_event_id: crate::EventId,
    replay_target_event_id: crate::EventId,
    needs_more_history: bool,
    last_ready_event_id: Option<crate::EventId>,
    probing_select: bool,
    select_offer: Option<SelectOffer>,
    next_command_seq: u64,
    indexes: ReadyEventIndexes,
    live_signals: BTreeMap<CommandSeq, SignalInboxRecordForRuntime>,
    // One entry per outstanding or consumed delivery in this task. A
    // consumed ID stays reserved until the provider commits the task.
    reserved_signal_ids: BTreeSet<SignalId>,
    // Keyed by payload content, so a fanout whose items share one payload
    // makes one request; the request carries how many consumers wait on it.
    payload_hydration_requests: BTreeMap<String, PayloadHydrationRequest>,
    hydrated_payloads: BTreeMap<String, (usize, PayloadRef)>,
    // The vector preserves poll order. A loser clears its own slot so a
    // wide select never shifts the remaining requests once per loser.
    signal_requests: Vec<Option<LiveSignalRequest>>,
    // The commit keeps first-cancellation order. Multiple branches may
    // refer to the same handle, so membership is separate from that order.
    cancelled_commands: BTreeSet<CommandId>,
    commit: crate::WorkflowTaskCommit,
}

/// Per-command-seq indexes over ready events (completions, failures, timer
/// fires, consumed signals, child lifecycle). They are the single consumption
/// path for ready events during replay (see `take_indexed`); the replay
/// cursor only skips over them. Entries a committed task did not consume are
/// carried into the worker's `CachedWorkflow` and seed the next task's
/// context, so a run holding an unawaited handle stays cached instead of
/// cold-replaying: chunks are `after_event_id`-based, so a carried entry can
/// never be re-collected from a later chunk.
#[derive(Debug, Default)]
pub(crate) struct ReadyEventIndexes {
    completions: BTreeMap<CommandSeq, (crate::EventId, PayloadRef)>,
    failures: BTreeMap<CommandSeq, (crate::EventId, ActivityTerminalError)>,
    map_completions: BTreeMap<CommandSeq, (crate::EventId, ActivityMapCompleted)>,
    map_failures: BTreeMap<CommandSeq, (crate::EventId, crate::DurableFailure)>,
    child_map_completions: BTreeMap<CommandSeq, (crate::EventId, ChildWorkflowMapCompleted)>,
    child_map_failures: BTreeMap<CommandSeq, (crate::EventId, crate::DurableFailure)>,
    child_starts: BTreeMap<CommandSeq, (crate::EventId, ChildWorkflowStarted)>,
    child_completions: BTreeMap<CommandSeq, (crate::EventId, ChildWorkflowCompleted)>,
    child_failures: BTreeMap<CommandSeq, (crate::EventId, crate::DurableFailure)>,
    child_cancellations: BTreeMap<CommandSeq, (crate::EventId, String)>,
    timers: BTreeMap<CommandSeq, (crate::EventId, TimerFired)>,
    consumed_signals: BTreeMap<CommandSeq, (crate::EventId, SignalConsumed)>,
}

impl ReadyEventIndexes {
    /// Partitions one chunk: ready events move into the per-command indexes
    /// and the command events come back for the replay window. Ready events
    /// never enter the window, so the cursor only ever sees commands and the
    /// indexes hold each ready payload exactly once, without a copy. Must run
    /// on both the initial history and every appended chunk so out-of-order
    /// arrivals stay claimable through the indexes.
    fn partition_events(&mut self, events: Vec<HistoryEvent>) -> Vec<HistoryEvent> {
        let mut commands = Vec::with_capacity(events.len());
        for event in events {
            let event_id = event.event_id;
            match event.data {
                HistoryEventData::ActivityCompleted(completed) => {
                    self.completions
                        .insert(completed.command_id.seq, (event_id, completed.result));
                }
                HistoryEventData::ActivityFailed(failed) => {
                    self.failures.insert(
                        failed.command_id.seq,
                        (event_id, ActivityTerminalError::Failed(failed.failure)),
                    );
                }
                HistoryEventData::ActivityTimedOut(timed_out) => {
                    self.failures.insert(
                        timed_out.command_id.seq,
                        (event_id, ActivityTerminalError::TimedOut(timed_out.message)),
                    );
                }
                HistoryEventData::ActivityMapCompleted(completed) => {
                    self.map_completions
                        .insert(completed.command_id.seq, (event_id, completed));
                }
                HistoryEventData::ActivityMapFailed(failed) => {
                    self.map_failures
                        .insert(failed.command_id.seq, (event_id, failed.failure));
                }
                HistoryEventData::ChildWorkflowMapCompleted(completed) => {
                    self.child_map_completions
                        .insert(completed.command_id.seq, (event_id, completed));
                }
                HistoryEventData::ChildWorkflowMapFailed(failed) => {
                    self.child_map_failures
                        .insert(failed.command_id.seq, (event_id, failed.failure));
                }
                HistoryEventData::ChildWorkflowStarted(started) => {
                    self.child_starts
                        .insert(started.command_id.seq, (event_id, started));
                }
                HistoryEventData::ChildWorkflowCompleted(completed) => {
                    self.child_completions
                        .insert(completed.command_id.seq, (event_id, completed));
                }
                HistoryEventData::ChildWorkflowFailed(failed) => {
                    self.child_failures
                        .insert(failed.command_id.seq, (event_id, failed.failure));
                }
                HistoryEventData::ChildWorkflowCancelled(cancelled) => {
                    self.child_cancellations
                        .insert(cancelled.command_id.seq, (event_id, cancelled.reason));
                }
                HistoryEventData::TimerFired(fired) => {
                    self.timers.insert(fired.command_id.seq, (event_id, fired));
                }
                HistoryEventData::SignalConsumed(consumed) => {
                    self.consumed_signals
                        .insert(consumed.command_id.seq, (event_id, consumed));
                }
                data => commands.push(HistoryEvent { data, ..event }),
            }
        }
        commands
    }
}

/// The command event a scheduling future expects to find in recorded history.
/// One variant per durable command that appends a command event, so
/// `match_or_append_command` can name the event in a divergence message and
/// borrow the recorded seq and fingerprint out of it without cloning.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CommandEventKind {
    Activity,
    ActivityMap,
    ChildWorkflow,
    ChildWorkflowMap,
    Timer,
}

impl CommandEventKind {
    /// History event variant name, used verbatim in the "expected X, found Y"
    /// divergence message.
    fn event_name(self) -> &'static str {
        match self {
            Self::Activity => "ActivityScheduled",
            Self::ActivityMap => "ActivityMapScheduled",
            Self::ChildWorkflow => "ChildWorkflowStartRequested",
            Self::ChildWorkflowMap => "ChildWorkflowMapScheduled",
            Self::Timer => "TimerStarted",
        }
    }

    /// Command label used in the fingerprint-drift message.
    fn command_label(self) -> &'static str {
        match self {
            Self::Activity => "activity",
            Self::ActivityMap => "activity map",
            Self::ChildWorkflow => "child workflow",
            Self::ChildWorkflowMap => "child workflow map",
            Self::Timer => "timer",
        }
    }

    /// Borrows the recorded command seq and fingerprint when `data` is this
    /// kind's command event, so matching never has to copy the event.
    ///
    /// What the borrow saves is a fixed per-event allocation cost, roughly
    /// eight allocations for a `HistoryEvent` — its `CommandId`'s run id, the
    /// activity or workflow type name, the task queue, the retry policy, the
    /// fingerprint's name and digest strings — measured at ~3.3 KiB and 75
    /// allocations across a nine-command replay. It is *not* usually a payload
    /// copy: `PayloadStorageConfig::inline_threshold_bytes` defaults to 8 KiB
    /// (`crate::DEFAULT_INLINE_THRESHOLD_BYTES`), so anything bigger is a blob
    /// ref by the time replay sees it, and `SideEffectMarker.value` is hard
    /// capped at that same 8 KiB. A payload copy is only avoided when the
    /// backend is configured with a larger inline threshold.
    fn recorded(self, data: &HistoryEventData) -> Option<(CommandSeq, &CommandFingerprint)> {
        match (self, data) {
            (Self::Activity, HistoryEventData::ActivityScheduled(scheduled)) => {
                Some((scheduled.command_id.seq, &scheduled.fingerprint))
            }
            (Self::ActivityMap, HistoryEventData::ActivityMapScheduled(scheduled)) => {
                Some((scheduled.command_id.seq, &scheduled.fingerprint))
            }
            (Self::ChildWorkflow, HistoryEventData::ChildWorkflowStartRequested(requested)) => {
                Some((requested.command_id.seq, &requested.fingerprint))
            }
            (Self::ChildWorkflowMap, HistoryEventData::ChildWorkflowMapScheduled(scheduled)) => {
                Some((scheduled.command_id.seq, &scheduled.fingerprint))
            }
            (Self::Timer, HistoryEventData::TimerStarted(started)) => {
                Some((started.command_id.seq, &started.fingerprint))
            }
            _ => None,
        }
    }
}

/// Which side of `match_or_append_command` produced the command, for the
/// per-kind tail that runs afterwards.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CommandDisposition {
    /// A recorded command event matched and the replay cursor advanced past
    /// it. Ready events for the command may already be indexed.
    Replayed,
    /// No recorded command event remained, so the command event and its side
    /// effect were appended.
    Appended,
}

#[derive(Clone, Debug)]
pub(crate) struct LiveSignalRequest {
    pub command_seq: CommandSeq,
    pub signal_name: SignalName,
}

#[derive(Clone, Debug)]
pub(crate) struct SignalInboxRecordForRuntime {
    pub signal_id: SignalId,
    pub signal_name: SignalName,
    pub payload: PayloadRef,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PayloadHydrationKind {
    Payload,
    ActivityMapResultManifest,
    ChildWorkflowMapResultManifest,
}

#[derive(Clone, Debug)]
pub(crate) struct PayloadHydrationRequest {
    pub kind: PayloadHydrationKind,
    pub payload: PayloadRef,
    /// How many consumers are blocked on this payload. A fanout whose items
    /// share one payload registers one request; without the count the first
    /// consumer would claim the hydrated value and the rest would re-request
    /// the same blob, costing one provider read per consumer.
    pub waiting: usize,
}

impl PayloadHydrationRequest {
    pub(crate) fn key(&self) -> String {
        payload_hydration_key(self.kind, &self.payload)
    }
}

fn payload_hydration_key(kind: PayloadHydrationKind, payload: &PayloadRef) -> String {
    let kind = match kind {
        PayloadHydrationKind::Payload => "payload",
        PayloadHydrationKind::ActivityMapResultManifest => "activity-map-result-manifest",
        PayloadHydrationKind::ChildWorkflowMapResultManifest => {
            "child-workflow-map-result-manifest"
        }
    };
    match payload {
        PayloadRef::Inline { bytes, .. } => {
            format!("{kind}:inline:{}", crate::digest_bytes(bytes))
        }
        PayloadRef::Blob {
            codec,
            schema_fingerprint,
            compression,
            encryption,
            digest,
            size,
            uri,
        } => format!(
            "{kind}:blob:{codec:?}:{}:{compression:?}:{encryption:?}:{digest}:{size}:{uri}",
            schema_fingerprint.0
        ),
    }
}

#[derive(Clone, Debug)]
enum ActivityTerminalError {
    Failed(crate::DurableFailure),
    TimedOut(String),
}

impl ActivityTerminalError {
    fn into_error(self) -> Error {
        match self {
            Self::Failed(failure) => Error::ActivityFailed(failure),
            Self::TimedOut(message) => Error::ActivityTimedOut(message),
        }
    }
}

impl RuntimeContext {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        run_id: RunId,
        worker_workflow_task_queue: TaskQueue,
        default_activity_task_queue: TaskQueue,
        payload_codec: crate::CodecId,
        now: TimestampMs,
        replay_events: Vec<HistoryEvent>,
        default_activity_options: ActivityOptions,
        next_command_seq: u64,
        last_loaded_event_id: crate::EventId,
        replay_target_event_id: crate::EventId,
        carried_indexes: ReadyEventIndexes,
    ) -> Self {
        // Carried entries all precede this task's chunk (their events were
        // loaded and committed by an earlier task), so indexing the new chunk
        // on top cannot collide with them.
        let mut indexes = carried_indexes;
        let replay_events = indexes.partition_events(replay_events);

        Self {
            run_id,
            worker_workflow_task_queue,
            worker_activity_task_queue: default_activity_task_queue,
            payload_codec,
            default_activity_options,
            now,
            replay_events,
            replay_cursor: 0,
            last_loaded_event_id,
            replay_target_event_id,
            needs_more_history: false,
            last_ready_event_id: None,
            probing_select: false,
            select_offer: None,
            next_command_seq,
            indexes,
            live_signals: BTreeMap::new(),
            reserved_signal_ids: BTreeSet::new(),
            payload_hydration_requests: BTreeMap::new(),
            hydrated_payloads: BTreeMap::new(),
            signal_requests: Vec::new(),
            cancelled_commands: BTreeSet::new(),
            commit: crate::WorkflowTaskCommit::default(),
        }
    }

    pub(crate) fn into_commit(self) -> (crate::WorkflowTaskCommit, ActivityOptions) {
        (self.commit, self.default_activity_options)
    }

    pub(crate) fn next_command_seq(&self) -> u64 {
        self.next_command_seq
    }

    /// Extracts the ready-event entries this task did not consume so the
    /// worker can carry them into `CachedWorkflow`; the next task's context
    /// is constructed with them and the run stays cached instead of
    /// cold-replaying to rebuild the indexes.
    pub(crate) fn take_unconsumed_ready_event_indexes(&mut self) -> ReadyEventIndexes {
        std::mem::take(&mut self.indexes)
    }

    fn encode_payload<T>(&self, value: &T) -> Result<PayloadRef>
    where
        T: serde::Serialize + ?Sized,
    {
        crate::encode_payload_with_codec(value, self.payload_codec)
    }

    pub(crate) fn needs_more_history_after(&mut self) -> Option<crate::EventId> {
        if self.needs_more_history {
            self.needs_more_history = false;
            Some(self.last_loaded_event_id)
        } else {
            None
        }
    }

    pub(crate) fn append_replay_events(
        &mut self,
        events: Vec<HistoryEvent>,
        last_loaded_event_id: crate::EventId,
    ) {
        if self.replay_cursor > 0 {
            self.replay_events.drain(..self.replay_cursor);
            self.replay_cursor = 0;
        }
        let commands = self.indexes.partition_events(events);
        self.replay_events.extend(commands);
        self.last_loaded_event_id = last_loaded_event_id;
    }

    pub(crate) fn take_signal_requests(&mut self) -> Vec<LiveSignalRequest> {
        std::mem::take(&mut self.signal_requests)
            .into_iter()
            .flatten()
            .collect()
    }

    /// Hands an inbox record to a live signal waiter and reports whether the
    /// record was accepted. Signal consumption only commits with the task, so
    /// the same inbox record can be re-read mid-task; a record already
    /// consumed by this task (`consume_signals`) or already handed to another
    /// waiter (`live_signals`) is dropped and the waiter stays pending until a
    /// distinct delivery arrives.
    pub(crate) fn fulfill_signal_request(
        &mut self,
        command_seq: CommandSeq,
        signal: Option<SignalInboxRecordForRuntime>,
    ) -> bool {
        let Some(signal) = signal else {
            return false;
        };
        if !self.reserved_signal_ids.insert(signal.signal_id.clone()) {
            return false;
        }
        self.live_signals.insert(command_seq, signal);
        true
    }

    pub(crate) fn take_payload_hydration_requests(&mut self) -> Vec<PayloadHydrationRequest> {
        std::mem::take(&mut self.payload_hydration_requests)
            .into_values()
            .collect()
    }

    pub(crate) fn fulfill_payload_hydration(
        &mut self,
        request: PayloadHydrationRequest,
        hydrated: PayloadRef,
    ) -> Result<()> {
        if matches!(hydrated, PayloadRef::Blob { .. }) {
            return Err(Error::PayloadDecode(
                "backend returned an unresolved blob for an observed replay payload".to_owned(),
            ));
        }
        self.hydrated_payloads
            .insert(request.key(), (request.waiting, hydrated));
        Ok(())
    }

    fn next_command_id(&mut self) -> CommandId {
        self.next_command_seq += 1;
        command_id(&self.run_id, self.next_command_seq)
    }

    fn record_ready_event_id(&mut self, event_id: crate::EventId) {
        self.last_ready_event_id = Some(event_id);
    }

    fn record_next_appended_ready_event_id(&mut self) {
        let offset = u64::try_from(self.commit.append_events.len()).unwrap_or(u64::MAX);
        self.last_ready_event_id = Some(crate::EventId(
            self.replay_target_event_id.0.saturating_add(offset),
        ));
    }

    fn take_last_ready_event_id(&mut self) -> Option<crate::EventId> {
        self.last_ready_event_id.take()
    }

    fn cancel_command(&mut self, command_id: CommandId) {
        if self.cancelled_commands.insert(command_id.clone()) {
            self.commit.cancel_commands.push(command_id);
        }
    }

    /// Peeks the next replay command event. Ready events never enter the
    /// window (`ReadyEventIndexes::partition_events`), so the event at the
    /// cursor is always a command event or nothing.
    fn peek_replay_command_event(&mut self) -> Option<&HistoryEvent> {
        self.replay_events.get(self.replay_cursor)
    }

    fn at_replay_tail(&self) -> bool {
        self.replay_cursor >= self.replay_events.len()
            && self.last_loaded_event_id >= self.replay_target_event_id
    }

    /// The next un-replayed command event still sitting in loaded history.
    /// Ready events never enter the window, so an unconsumed one (a spawned
    /// handle nobody awaited) cannot be left behind here; a command event
    /// left behind when the workflow blocks or finishes is divergence.
    pub(crate) fn unreplayed_command_event(
        &mut self,
    ) -> Option<(crate::EventId, crate::HistoryEventType)> {
        self.peek_replay_command_event()
            .map(|event| (event.event_id, event.event_type()))
    }

    // A recorded receive is mandatory even though it was indexed by command
    // for out-of-order replay. Other ready facts may belong to unused handles.
    pub(crate) fn check_received_signals(&self) -> Result<()> {
        if let Some((seq, (id, _))) = self.indexes.consumed_signals.first_key_value() {
            return Err(Error::Nondeterminism(format!(
                "SignalConsumed for command {} at event {id} was not replayed",
                seq.0
            )));
        }
        Ok(())
    }

    /// The last loaded event if the commit check still needs more history.
    pub(crate) fn unloaded_history_after(&self) -> Option<crate::EventId> {
        (self.last_loaded_event_id < self.replay_target_event_id)
            .then_some(self.last_loaded_event_id)
    }

    fn request_more_history_if_available(&mut self) -> bool {
        if self.last_loaded_event_id < self.replay_target_event_id {
            self.needs_more_history = true;
            true
        } else {
            false
        }
    }

    fn advance_replay(&mut self) {
        self.replay_cursor += 1;
    }

    /// The one scheduling protocol every command-appending future follows:
    /// block while the command position is still in unloaded history, allocate
    /// the command seq, build the fingerprint, then either match the recorded
    /// command event or append this command plus its side effect.
    ///
    /// The order is the invariant, not an implementation detail. Command seqs
    /// are baked into committed histories, so the seq must be allocated once
    /// per admitted poll and before `prepare` runs, the fingerprint must be
    /// computed from the same seq the match compares against, and `append`
    /// must not run when a recorded event matched. Holding all three steps in
    /// one function is what stops the five call sites from drifting apart
    /// again; they previously carried five hand-written copies of it.
    ///
    /// `prepare` returns the fingerprint plus whatever the append side needs,
    /// so the per-kind work happens exactly once whichever side wins. A
    /// `Poll::Pending` return means the command position is not loaded yet and
    /// the caller must return pending without touching its own state.
    fn match_or_append_command<T>(
        &mut self,
        kind: CommandEventKind,
        prepare: impl FnOnce(&mut Self) -> Result<(CommandFingerprint, T)>,
        append: impl FnOnce(&mut Self, &CommandId, CommandFingerprint, T),
    ) -> Poll<Result<(CommandId, CommandDisposition)>> {
        if self.peek_replay_command_event().is_none() && !self.at_replay_tail() {
            self.request_more_history_if_available();
            return Poll::Pending;
        }

        let command_id = self.next_command_id();
        let (fingerprint, prepared) = match prepare(self) {
            Ok(prepared) => prepared,
            Err(err) => return Poll::Ready(Err(err)),
        };

        if let Some(event) = self.peek_replay_command_event() {
            let Some((recorded_seq, recorded_fingerprint)) = kind.recorded(&event.data) else {
                let found = event.event_type();
                return Poll::Ready(Err(Error::Nondeterminism(format!(
                    "expected {} for command {}, found {:?}",
                    kind.event_name(),
                    command_id.seq.0,
                    found
                ))));
            };
            if recorded_seq != command_id.seq {
                return Poll::Ready(Err(Error::Nondeterminism(format!(
                    "expected command seq {}, found {}",
                    command_id.seq.0, recorded_seq.0
                ))));
            }
            if recorded_fingerprint != &fingerprint {
                return Poll::Ready(Err(Error::Nondeterminism(format!(
                    "{} command fingerprint changed for command {}",
                    kind.command_label(),
                    command_id.seq.0
                ))));
            }
            self.advance_replay();
            return Poll::Ready(Ok((command_id, CommandDisposition::Replayed)));
        }

        append(self, &command_id, fingerprint, prepared);
        Poll::Ready(Ok((command_id, CommandDisposition::Appended)))
    }

    /// True once every loaded replay event has been matched, consumed, or
    /// skipped and no more history remains to load. Live (non-replay) signal
    /// consumption must wait for this point: a consumption recorded in a
    /// not-yet-loaded chunk must win over handing the waiter a fresh inbox
    /// record for the same wait.
    fn replay_drained_for_live_events(&mut self) -> bool {
        self.peek_replay_command_event().is_none() && self.at_replay_tail()
    }

    /// Resolves a payload for consumption without cloning it: inline plain
    /// payloads short-circuit, a fulfilled hydration is claimed, and an
    /// unresolved blob registers a hydration request (cloning only the small
    /// blob ref) and hands the original back through `Err` so the caller can
    /// re-file it for the retry poll. Manifest kinds never short-circuit:
    /// they offload each level independently, so an inline root can still
    /// hold blob-backed pages and always goes through the provider's manifest
    /// hydrator.
    fn ready_payload_or_request(
        &mut self,
        kind: PayloadHydrationKind,
        payload: PayloadRef,
    ) -> std::result::Result<PayloadRef, PayloadRef> {
        if kind == PayloadHydrationKind::Payload && matches!(payload, PayloadRef::Inline { .. }) {
            return Ok(payload);
        }
        let key = payload_hydration_key(kind, &payload);
        if let Some((waiting, hydrated)) = self.hydrated_payloads.get_mut(&key) {
            // The last waiter takes the value; the others get a copy, which is
            // a memcpy against the provider read it replaces.
            if *waiting <= 1 {
                let (_, hydrated) = self
                    .hydrated_payloads
                    .remove(&key)
                    .expect("hydrated payload present");
                return Ok(hydrated);
            }
            *waiting -= 1;
            return Ok(hydrated.clone());
        }
        self.payload_hydration_requests
            .entry(key)
            .and_modify(|request| request.waiting += 1)
            .or_insert_with(|| PayloadHydrationRequest {
                kind,
                payload: payload.clone(),
                waiting: 1,
            });
        Err(payload)
    }

    /// Consumes an indexed ready event exactly once. Every ready event moves
    /// into its per-command-seq index map at chunk load and never enters the
    /// replay window, so the index is the single consumption path. The entry
    /// is removed before
    /// hydration and re-filed through `Err` when hydration is still pending,
    /// so a later poll can retry without ever cloning the value.
    fn take_indexed<V>(
        &mut self,
        command_id: &CommandId,
        index: impl Fn(&mut ReadyEventIndexes) -> &mut BTreeMap<CommandSeq, (crate::EventId, V)>,
        hydrate: impl FnOnce(&mut Self, V) -> std::result::Result<V, V>,
    ) -> Option<V> {
        if self.probing_select {
            if let Some((id, _)) = index(&mut self.indexes).get(&command_id.seq) {
                self.select_offer = Some(SelectOffer {
                    id: *id,
                    source: OfferSource::History(command_id.seq),
                });
            }
            return None;
        }
        let (event_id, value) = index(&mut self.indexes).remove(&command_id.seq)?;
        match hydrate(self, value) {
            Ok(value) => {
                self.record_ready_event_id(event_id);
                Some(value)
            }
            Err(value) => {
                index(&mut self.indexes).insert(command_id.seq, (event_id, value));
                None
            }
        }
    }

    fn take_completion(&mut self, command_id: &CommandId) -> Option<PayloadRef> {
        self.take_indexed(
            command_id,
            |indexes| &mut indexes.completions,
            |runtime, result| {
                runtime.ready_payload_or_request(PayloadHydrationKind::Payload, result)
            },
        )
    }

    fn take_failure(&mut self, command_id: &CommandId) -> Option<ActivityTerminalError> {
        self.take_indexed(command_id, |indexes| &mut indexes.failures, |_, v| Ok(v))
    }

    fn take_timer(&mut self, command_id: &CommandId) -> Option<TimerFired> {
        self.take_indexed(command_id, |indexes| &mut indexes.timers, |_, v| Ok(v))
    }

    fn take_map_completion(&mut self, command_id: &CommandId) -> Option<ActivityMapCompleted> {
        self.take_indexed(
            command_id,
            |indexes| &mut indexes.map_completions,
            |runtime, mut completed| match runtime.ready_payload_or_request(
                PayloadHydrationKind::ActivityMapResultManifest,
                completed.result_manifest,
            ) {
                Ok(manifest) => {
                    completed.result_manifest = manifest;
                    Ok(completed)
                }
                Err(manifest) => {
                    completed.result_manifest = manifest;
                    Err(completed)
                }
            },
        )
    }

    fn take_map_failure(&mut self, command_id: &CommandId) -> Option<crate::DurableFailure> {
        self.take_indexed(
            command_id,
            |indexes| &mut indexes.map_failures,
            |_, v| Ok(v),
        )
    }

    fn take_child_map_completion(
        &mut self,
        command_id: &CommandId,
    ) -> Option<ChildWorkflowMapCompleted> {
        self.take_indexed(
            command_id,
            |indexes| &mut indexes.child_map_completions,
            |runtime, mut completed| match runtime.ready_payload_or_request(
                PayloadHydrationKind::ChildWorkflowMapResultManifest,
                completed.result_manifest,
            ) {
                Ok(manifest) => {
                    completed.result_manifest = manifest;
                    Ok(completed)
                }
                Err(manifest) => {
                    completed.result_manifest = manifest;
                    Err(completed)
                }
            },
        )
    }

    fn take_child_map_failure(&mut self, command_id: &CommandId) -> Option<crate::DurableFailure> {
        self.take_indexed(
            command_id,
            |indexes| &mut indexes.child_map_failures,
            |_, v| Ok(v),
        )
    }

    fn take_child_started(&mut self, command_id: &CommandId) -> Option<ChildWorkflowStarted> {
        self.take_indexed(
            command_id,
            |indexes| &mut indexes.child_starts,
            |_, v| Ok(v),
        )
    }

    fn take_child_completion(&mut self, command_id: &CommandId) -> Option<ChildWorkflowCompleted> {
        self.take_indexed(
            command_id,
            |indexes| &mut indexes.child_completions,
            |runtime, mut completed| match runtime
                .ready_payload_or_request(PayloadHydrationKind::Payload, completed.result)
            {
                Ok(result) => {
                    completed.result = result;
                    Ok(completed)
                }
                Err(result) => {
                    completed.result = result;
                    Err(completed)
                }
            },
        )
    }

    fn take_child_failure(&mut self, command_id: &CommandId) -> Option<crate::DurableFailure> {
        self.take_indexed(
            command_id,
            |indexes| &mut indexes.child_failures,
            |_, v| Ok(v),
        )
    }

    fn take_child_cancellation(&mut self, command_id: &CommandId) -> Option<String> {
        self.take_indexed(
            command_id,
            |indexes| &mut indexes.child_cancellations,
            |_, v| Ok(v),
        )
    }

    fn take_live_signal(&mut self, command_id: &CommandId) -> Option<SignalInboxRecordForRuntime> {
        if !self.replay_drained_for_live_events() {
            return None;
        }
        if self.probing_select && self.live_signals.contains_key(&command_id.seq) {
            self.select_offer = Some(SelectOffer {
                id: crate::EventId(self.replay_target_event_id.0.saturating_add(1)),
                source: OfferSource::Inbox,
            });
            return None;
        }
        let mut signal = self.live_signals.remove(&command_id.seq)?;
        match self.ready_payload_or_request(PayloadHydrationKind::Payload, signal.payload) {
            Ok(payload) => {
                signal.payload = payload;
                Some(signal)
            }
            Err(payload) => {
                signal.payload = payload;
                self.live_signals.insert(command_id.seq, signal);
                None
            }
        }
    }

    fn take_consumed_signal(
        &mut self,
        command_id: &CommandId,
        name: &SignalName,
    ) -> Result<Option<SignalConsumed>> {
        let Some((_, consumed)) = self.indexes.consumed_signals.get(&command_id.seq) else {
            return Ok(None);
        };
        // Keep a mismatched fact in the index. Even if the workflow catches
        // this error, the worker must still reject the task before commit.
        if consumed.fingerprint != signal_fingerprint(name.clone()) {
            return Err(Error::Nondeterminism(format!(
                "signal command fingerprint changed for command {}",
                command_id.seq.0
            )));
        }
        Ok(self.take_indexed(
            command_id,
            |indexes| &mut indexes.consumed_signals,
            |runtime, mut consumed| match runtime
                .ready_payload_or_request(PayloadHydrationKind::Payload, consumed.payload)
            {
                Ok(payload) => {
                    consumed.payload = payload;
                    Ok(consumed)
                }
                Err(payload) => {
                    consumed.payload = payload;
                    Err(consumed)
                }
            },
        ))
    }

    fn has_recorded_signal_consumption(&self, command_id: &CommandId) -> bool {
        self.indexes.consumed_signals.contains_key(&command_id.seq)
    }

    fn signal_request_pending(&self, command_id: &CommandId, slot: usize) -> bool {
        matches!(self.signal_requests.get(slot), Some(Some(req)) if req.command_seq == command_id.seq)
    }

    fn request_signal(
        &mut self,
        command_id: &CommandId,
        signal_name: &SignalName,
        slot: &mut usize,
    ) {
        // Requesting a live inbox record before replay is drained could hand
        // the waiter a fresh record while its recorded consumption still sits
        // in a not-yet-loaded chunk, consuming two records for one wait.
        if !self.replay_drained_for_live_events() {
            return;
        }
        if self.live_signals.contains_key(&command_id.seq) {
            return;
        }
        // Every pending waiter reads its inbox on every wake, whatever woke
        // the run: a signal that arrived before an activity completion is
        // consumed in that task, which is the commit TypeScript produces for
        // the same input. Gating the read on the claim reason was measured
        // and rejected for that reason.
        // Cloned only when the request is new to this poll.
        if !self.signal_request_pending(command_id, *slot) {
            *slot = self.signal_requests.len();
            self.signal_requests.push(Some(LiveSignalRequest {
                command_seq: command_id.seq,
                signal_name: signal_name.clone(),
            }));
        }
    }

    /// Releases a waiter's claim on any pending live signal delivery, used
    /// when a select loser is cancelled so an already-fulfilled inbox record
    /// becomes available to other waiters instead of being blocked by the
    /// duplicate-delivery guard in `fulfill_signal_request`.
    fn abandon_live_signal(&mut self, command_id: &CommandId, slot: usize) {
        if let Some(signal) = self.live_signals.remove(&command_id.seq) {
            self.reserved_signal_ids.remove(&signal.signal_id);
        }
        if self.signal_request_pending(command_id, slot) {
            self.signal_requests[slot] = None;
        }
    }

    /// The activity options *before* the worker's task-queue fallback.
    ///
    /// The fallback is applied by the callers rather than here, because the two
    /// consumers of these options differ on exactly one field: the scheduled
    /// task carries the resolved queue, the command fingerprint does not. See
    /// [`Self::activity_fingerprint_options`].
    fn merged_activity_options(&self, overrides: ActivityOptions) -> ActivityOptions {
        self.default_activity_options
            .clone()
            .merge_overrides(overrides)
    }

    /// Fingerprint the explicit options with the logical default queue.
    /// The worker's local routing fallback only affects scheduling. The same
    /// normalized options drive the portable and legacy digest comparisons.
    fn activity_fingerprint_options(&self, merged: &ActivityOptions) -> ActivityOptions {
        ActivityOptions {
            task_queue: Some(merged.task_queue.clone().unwrap_or_default()),
            retry_policy: Some(merged.effective_retry_policy()),
            start_to_close_timeout: merged.start_to_close_timeout,
            heartbeat_timeout: merged.heartbeat_timeout,
        }
    }

    fn map_input_digest(&mut self, kind: CommandEventKind, input: &PayloadRef) -> Result<String> {
        if self
            .peek_replay_command_event()
            .and_then(|event| kind.recorded(&event.data))
            .and_then(|(_, fp)| fp.input_digest.as_deref())
            .is_some_and(|d| d.starts_with("sha256:"))
        {
            return Ok(payload_digest(input));
        }
        crate::history::map_input_digest(input)
    }

    // Before the shared JSON representation, Rust hashed named MessagePack.
    // Only accept the exact old encoding of the current options. The ordinary
    // command comparison still checks the name, input and any map suffix.
    fn activity_options_digest(
        &mut self,
        kind: CommandEventKind,
        options: &ActivityOptions,
    ) -> Result<String> {
        let digest = options.digest()?;
        if let Some((_, recorded)) = self
            .peek_replay_command_event()
            .and_then(|event| kind.recorded(&event.data))
        {
            let old = recorded
                .options_digest
                .split_once(":result=")
                .map_or(recorded.options_digest.as_str(), |(hash, _)| hash);
            if old != digest && old == options.legacy_digest()? {
                return Ok(old.to_owned());
            }
        }
        Ok(digest)
    }

    fn get_version(
        &mut self,
        change_id: String,
        min_supported: i32,
        max_supported: i32,
    ) -> Result<i32> {
        validate_version_range(&change_id, min_supported, max_supported)?;

        // Borrowed, not cloned: matching a marker only needs its change id,
        // recorded seq, and version.
        let recorded = match self.peek_replay_command_event().map(|event| &event.data) {
            Some(HistoryEventData::VersionMarker(marker)) => {
                if marker.change_id != change_id {
                    return Err(Error::Nondeterminism(format!(
                        "expected VersionMarker `{change_id}`, found `{}`",
                        marker.change_id
                    )));
                }
                Some((marker.command_id.seq, marker.version))
            }
            Some(HistoryEventData::DeprecatedPatchMarker(marker)) => {
                return Err(Error::Nondeterminism(format!(
                    "expected VersionMarker `{change_id}`, found DeprecatedPatchMarker `{}`",
                    marker.patch_id
                )));
            }
            Some(_) => {
                return validate_recorded_version(
                    change_id,
                    DEFAULT_VERSION,
                    min_supported,
                    max_supported,
                );
            }
            None => None,
        };
        if let Some((recorded_seq, recorded_version)) = recorded {
            let command_id = self.next_command_id();
            validate_marker_command(&change_id, &command_id, recorded_seq)?;
            self.advance_replay();
            return validate_recorded_version(
                change_id,
                recorded_version,
                min_supported,
                max_supported,
            );
        }

        let command_id = self.next_command_id();
        let marker = VersionMarker {
            command_id,
            change_id,
            version: max_supported,
        };
        self.commit
            .append_events
            .push(NewHistoryEvent::new(HistoryEventData::VersionMarker(
                marker,
            )));
        Ok(max_supported)
    }

    fn deprecate_patch(&mut self, patch_id: String) -> Result<()> {
        // Borrowed, not cloned, as in `get_version`. `Some(version)` carries a
        // recorded `VersionMarker` whose version still needs the bridge check;
        // `None` inside `Some(..)` carries a recorded `DeprecatedPatchMarker`.
        let recorded = match self.peek_replay_command_event().map(|event| &event.data) {
            Some(HistoryEventData::VersionMarker(marker)) => {
                if marker.change_id != patch_id {
                    return Err(Error::Nondeterminism(format!(
                        "expected patch marker `{patch_id}`, found VersionMarker `{}`",
                        marker.change_id
                    )));
                }
                Some((marker.command_id.seq, Some(marker.version)))
            }
            Some(HistoryEventData::DeprecatedPatchMarker(marker)) => {
                if marker.patch_id != patch_id {
                    return Err(Error::Nondeterminism(format!(
                        "expected DeprecatedPatchMarker `{patch_id}`, found `{}`",
                        marker.patch_id
                    )));
                }
                Some((marker.command_id.seq, None))
            }
            Some(_) => return Ok(()),
            None => None,
        };
        if let Some((recorded_seq, recorded_version)) = recorded {
            let command_id = self.next_command_id();
            validate_marker_command(&patch_id, &command_id, recorded_seq)?;
            if let Some(version) = recorded_version
                && version <= DEFAULT_VERSION
            {
                return Err(Error::UnsupportedWorkflowVersion {
                    change_id: patch_id,
                    version,
                    min_supported: 1,
                    max_supported: i32::MAX,
                });
            }
            self.advance_replay();
            return Ok(());
        }

        let command_id = self.next_command_id();
        self.commit.append_events.push(NewHistoryEvent::new(
            HistoryEventData::DeprecatedPatchMarker(DeprecatedPatchMarker {
                command_id,
                patch_id,
            }),
        ));
        Ok(())
    }
}

fn validate_version_range(change_id: &str, min_supported: i32, max_supported: i32) -> Result<()> {
    if min_supported > max_supported {
        return Err(Error::Backend(format!(
            "invalid version range for `{change_id}`: min {min_supported} exceeds max {max_supported}"
        )));
    }
    if max_supported <= DEFAULT_VERSION {
        return Err(Error::Backend(format!(
            "invalid max version for `{change_id}`: {max_supported}"
        )));
    }
    Ok(())
}

fn validate_recorded_version(
    change_id: String,
    version: i32,
    min_supported: i32,
    max_supported: i32,
) -> Result<i32> {
    if version < min_supported || version > max_supported {
        return Err(Error::UnsupportedWorkflowVersion {
            change_id,
            version,
            min_supported,
            max_supported,
        });
    }
    Ok(version)
}

fn validate_marker_command(
    change_id: &str,
    expected: &CommandId,
    recorded_seq: CommandSeq,
) -> Result<()> {
    if recorded_seq != expected.seq {
        return Err(Error::Nondeterminism(format!(
            "version marker `{change_id}` command sequence changed: expected {}, found {}",
            expected.seq.0, recorded_seq.0
        )));
    }
    Ok(())
}

impl<A> Unpin for ActivityFuture<A> where A: Activity {}

pub fn activity_call<A>(input: A::Input) -> ActivityFuture<A>
where
    A: Activity,
{
    ActivityFuture {
        input: Some(input),
        options: ActivityOptions::default(),
        state: ActivityFutureState::Init,
        _activity: std::marker::PhantomData,
    }
}

pub fn set_default_activity_options(options: ActivityOptions) {
    with_context(|runtime| {
        runtime.default_activity_options = options;
    });
}

pub const DEFAULT_VERSION: i32 = -1;

/// Records or replays a positional version marker, awaiting bounded history reads.
pub fn get_version(
    change_id: impl Into<String>,
    min_supported: i32,
    max_supported: i32,
) -> impl Future<Output = Result<i32>> + Send {
    // Reject durable API re-entry even if a callback drops the returned future.
    with_context(|_| ());
    let mut change_id = Some(change_id.into());
    futures::future::poll_fn(move |_| {
        with_context(|runtime| {
            if runtime.peek_replay_command_event().is_none() && !runtime.at_replay_tail() {
                runtime.needs_more_history = true;
                return Poll::Pending;
            }
            Poll::Ready(
                runtime.get_version(
                    change_id
                        .take()
                        .expect("version future polled after completion"),
                    min_supported,
                    max_supported,
                ),
            )
        })
    })
}

pub fn patched(patch_id: impl Into<String>) -> impl Future<Output = Result<bool>> + Send {
    let version = get_version(patch_id, DEFAULT_VERSION, 1);
    async move { Ok(version.await? != DEFAULT_VERSION) }
}

pub fn deprecate_patch(patch_id: impl Into<String>) -> impl Future<Output = Result<()>> + Send {
    with_context(|_| ());
    let mut patch_id = Some(patch_id.into());
    futures::future::poll_fn(move |_| {
        with_context(|runtime| {
            if runtime.peek_replay_command_event().is_none() && !runtime.at_replay_tail() {
                runtime.needs_more_history = true;
                return Poll::Pending;
            }
            Poll::Ready(
                runtime.deprecate_patch(
                    patch_id
                        .take()
                        .expect("patch future polled after completion"),
                ),
            )
        })
    })
}

pub fn continue_as_new<T, I>(input: I) -> Result<T>
where
    I: serde::Serialize,
{
    let input = with_context(|runtime| runtime.encode_payload(&input))?;
    Err(Error::ContinueAsNew { input })
}

/// Deterministic workflow time: the provider clock as observed by the task
/// that first evaluates this call, recorded as a side-effect marker so every
/// replay returns the same value. Each call records its own marker.
pub fn now() -> SideEffectFuture<TimestampMs, impl FnOnce() -> TimestampMs> {
    let observed = with_context(|runtime| runtime.now);
    side_effect("durust.now", move || observed)
}

pub fn side_effect<T, F>(key: impl Into<String>, effect: F) -> SideEffectFuture<T, F>
where
    T: serde::Serialize + serde::de::DeserializeOwned,
    F: FnOnce() -> T,
{
    SideEffectFuture {
        key: key.into(),
        effect: Some(effect),
        done: false,
        _value: std::marker::PhantomData,
    }
}

pub struct SideEffectFuture<T, F>
where
    T: serde::Serialize + serde::de::DeserializeOwned,
    F: FnOnce() -> T,
{
    key: String,
    effect: Option<F>,
    done: bool,
    _value: std::marker::PhantomData<T>,
}

impl<T, F> Unpin for SideEffectFuture<T, F>
where
    T: serde::Serialize + serde::de::DeserializeOwned,
    F: FnOnce() -> T,
{
}

impl<T, F> Future for SideEffectFuture<T, F>
where
    T: serde::Serialize + serde::de::DeserializeOwned,
    F: FnOnce() -> T,
{
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        with_context(|runtime| {
            if self.done {
                return Poll::Ready(Err(Error::Nondeterminism(
                    "side effect future polled after completion".to_owned(),
                )));
            }
            if self.key.is_empty() {
                return Poll::Ready(Err(Error::PayloadEncode(
                    "side effect key must not be empty".to_owned(),
                )));
            }

            // Borrowed, not cloned. The recorded marker carries the side
            // effect's whole recorded value, which the old `.cloned()` peek
            // duplicated on every replayed side effect only to decode it.
            // The recorded seq is copied out and everything else the match
            // needs is resolved inside the same borrow, in the order the
            // divergence checks run, so no check is evaluated against a marker
            // an earlier check already rejected: in particular the value is
            // only decoded as `T` once the key matches and the marker
            // validates, because a user `Deserialize` impl that panics on
            // unexpected input would otherwise turn a clean `Nondeterminism`
            // into a task panic.
            let peeked = match runtime.peek_replay_command_event() {
                Some(event) => match &event.data {
                    HistoryEventData::SideEffectMarker(marker) => Some((
                        marker.command_id.seq,
                        replayed_side_effect(marker, &self.key),
                    )),
                    _ => {
                        return Poll::Ready(Err(Error::Nondeterminism(format!(
                            "expected SideEffectMarker `{}`, found {:?}",
                            self.key,
                            event.event_type()
                        ))));
                    }
                },
                None => None,
            };
            if let Some((recorded_seq, replayed)) = peeked {
                let command_id = runtime.next_command_id();
                if recorded_seq != command_id.seq {
                    return Poll::Ready(Err(Error::Nondeterminism(format!(
                        "side effect `{}` command sequence changed: expected {}, found {}",
                        self.key, command_id.seq.0, recorded_seq.0
                    ))));
                }
                // A diverged marker leaves the cursor where it is; a decoded
                // one consumes it whether or not decoding succeeded, matching
                // the order the checks were written in.
                let decoded = match replayed {
                    ReplayedSideEffect::Diverged(err) => return Poll::Ready(Err(err)),
                    ReplayedSideEffect::Decoded(decoded) => decoded,
                };
                runtime.advance_replay();
                self.done = true;
                Poll::Ready(decoded)
            } else if runtime.at_replay_tail() {
                let command_id = runtime.next_command_id();
                let Some(effect) = self.effect.take() else {
                    return Poll::Ready(Err(Error::Nondeterminism(
                        "side effect closure missing".to_owned(),
                    )));
                };
                let value = effect();
                let payload = match runtime.encode_payload(&value) {
                    Ok(payload) => payload,
                    Err(err) => return Poll::Ready(Err(err)),
                };
                if let Err(err) = crate::validate_inline_side_effect_payload(&payload) {
                    return Poll::Ready(Err(err));
                }
                runtime.commit.append_events.push(NewHistoryEvent::new(
                    HistoryEventData::SideEffectMarker(SideEffectMarker {
                        command_id,
                        key: self.key.clone(),
                        value: payload,
                    }),
                ));
                self.done = true;
                Poll::Ready(Ok(value))
            } else {
                runtime.request_more_history_if_available();
                Poll::Pending
            }
        })
    }
}

/// Outcome of matching a workflow's `side_effect` call against the marker the
/// replay cursor is parked on, resolved while the marker is still borrowed so
/// the recorded value is read in place rather than copied out of history.
enum ReplayedSideEffect<T> {
    /// The marker does not belong to this call. The cursor must not advance.
    Diverged(Error),
    /// The marker matched. The cursor advances and this is the call's result,
    /// success or decode failure.
    Decoded(Result<T>),
}

fn replayed_side_effect<T>(marker: &SideEffectMarker, key: &str) -> ReplayedSideEffect<T>
where
    T: serde::de::DeserializeOwned,
{
    if marker.key != key {
        return ReplayedSideEffect::Diverged(Error::Nondeterminism(format!(
            "expected side effect `{key}`, found `{}`",
            marker.key
        )));
    }
    if let Err(err) = crate::validate_side_effect_marker(marker) {
        return ReplayedSideEffect::Diverged(err);
    }
    ReplayedSideEffect::Decoded(crate::decode_payload(&marker.value))
}

pub fn publish<T>(view: &T) -> Result<()>
where
    T: serde::Serialize + ?Sized,
{
    with_context(|runtime| {
        runtime.commit.query_projection = Some(runtime.encode_payload(view)?);
        Ok(())
    })
}

pub fn heartbeat_activity() -> ActivityHeartbeatFuture {
    ActivityHeartbeatFuture {
        state: ActivityHeartbeatState::Init,
    }
}

enum ActivityHeartbeatState {
    Init,
    Waiting(BoxFuture<'static, Result<crate::ActivityHeartbeatOutcome>>),
    Done,
}

pub struct ActivityHeartbeatFuture {
    state: ActivityHeartbeatState,
}

impl Unpin for ActivityHeartbeatFuture {}

impl Future for ActivityHeartbeatFuture {
    type Output = Result<crate::ActivityHeartbeatOutcome>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        loop {
            match &mut self.state {
                ActivityHeartbeatState::Init => {
                    let heartbeat = with_activity_context(|context| (context.heartbeat)());
                    self.state = ActivityHeartbeatState::Waiting(heartbeat);
                }
                ActivityHeartbeatState::Waiting(heartbeat) => {
                    let poll = Pin::new(heartbeat).poll(cx);
                    if poll.is_ready() {
                        self.state = ActivityHeartbeatState::Done;
                    }
                    return poll;
                }
                ActivityHeartbeatState::Done => {
                    return Poll::Ready(Err(Error::Backend(
                        "activity heartbeat future polled after completion".to_owned(),
                    )));
                }
            }
        }
    }
}

pub trait DurableSelectBranch: Future + Unpin {
    #[doc(hidden)]
    fn __durust_cancel_branch(&self);
    #[doc(hidden)]
    fn __durust_release_join_wait(&self) {}
}

pub trait DurableJoinBranch: Future + Unpin {
    #[doc(hidden)]
    fn __durust_release_wait(&self) {}
}

pub trait DurableBranchExt: DurableSelectBranch + Sized {
    fn map_ok<T, U, M>(self, mapper: M) -> MapOkBranch<Self, M>
    where
        Self: Future<Output = Result<T>>,
        M: FnOnce(T) -> U,
    {
        MapOkBranch {
            branch: self,
            mapper: Some(mapper),
        }
    }

    fn boxed<T>(self) -> BoxSelectBranch<T>
    where
        Self: Future<Output = Result<T>> + Send + 'static,
        T: 'static,
    {
        BoxSelectBranch {
            branch: Box::new(self),
        }
    }
}

impl<B> DurableBranchExt for B where B: DurableSelectBranch + Sized {}

pub struct MapOkBranch<B, M> {
    branch: B,
    mapper: Option<M>,
}

impl<B, M> Unpin for MapOkBranch<B, M>
where
    B: DurableSelectBranch,
    M: Unpin,
{
}

impl<B, M, T, U> Future for MapOkBranch<B, M>
where
    B: DurableSelectBranch + Future<Output = Result<T>>,
    M: FnOnce(T) -> U + Unpin,
{
    type Output = Result<U>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match Pin::new(&mut self.branch).poll(cx) {
            Poll::Ready(Ok(value)) => {
                let mapper = self
                    .mapper
                    .take()
                    .expect("durust map_ok branch polled after completion");
                Poll::Ready(Ok(mapper(value)))
            }
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<B, M, T, U> DurableSelectBranch for MapOkBranch<B, M>
where
    B: DurableSelectBranch + Future<Output = Result<T>>,
    M: FnOnce(T) -> U + Unpin,
{
    fn __durust_cancel_branch(&self) {
        self.branch.__durust_cancel_branch();
    }

    fn __durust_release_join_wait(&self) {
        self.branch.__durust_release_join_wait();
    }
}

impl<B, M, T, U> DurableJoinBranch for MapOkBranch<B, M>
where
    B: DurableSelectBranch + DurableJoinBranch + Future<Output = Result<T>>,
    M: FnOnce(T) -> U + Unpin,
{
    fn __durust_release_wait(&self) {
        self.branch.__durust_release_wait();
    }
}

pub struct BoxSelectBranch<T> {
    branch: Box<dyn DurableSelectBranch<Output = Result<T>> + Send>,
}

impl<T> Unpin for BoxSelectBranch<T> {}

impl<T> Future for BoxSelectBranch<T> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut *self.branch).poll(cx)
    }
}

impl<T> DurableSelectBranch for BoxSelectBranch<T> {
    fn __durust_cancel_branch(&self) {
        self.branch.__durust_cancel_branch();
    }

    fn __durust_release_join_wait(&self) {
        self.branch.__durust_release_join_wait();
    }
}

impl<T> DurableJoinBranch for BoxSelectBranch<T> {
    fn __durust_release_wait(&self) {
        self.branch.__durust_release_join_wait();
    }
}

pub fn join_all<I, B, T>(branches: I) -> JoinAllFuture<B, T>
where
    I: IntoIterator<Item = B>,
    B: DurableJoinBranch<Output = Result<T>>,
    T: Unpin,
{
    let branches = branches.into_iter().map(Some).collect::<Vec<Option<B>>>();
    let mut outputs = Vec::with_capacity(branches.len());
    outputs.resize_with(branches.len(), || None);
    JoinAllFuture {
        branches,
        outputs,
        done: false,
    }
}

pub struct JoinAllFuture<B, T>
where
    B: DurableJoinBranch<Output = Result<T>>,
    T: Unpin,
{
    branches: Vec<Option<B>>,
    outputs: Vec<Option<T>>,
    done: bool,
}

impl<B, T> Unpin for JoinAllFuture<B, T>
where
    B: DurableJoinBranch<Output = Result<T>>,
    T: Unpin,
{
}

impl<B, T> Future for JoinAllFuture<B, T>
where
    B: DurableJoinBranch<Output = Result<T>>,
    T: Unpin,
{
    type Output = Result<Vec<T>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.done {
            return Poll::Ready(Err(Error::Nondeterminism(
                "join_all future polled after completion".to_owned(),
            )));
        }
        if self.branches.is_empty() {
            self.done = true;
            return Poll::Ready(Ok(Vec::new()));
        }

        let mut made_progress = false;
        let mut first_error = None;
        for index in 0..self.branches.len() {
            if self.outputs[index].is_some() {
                continue;
            }
            let Some(branch) = self.branches[index].as_mut() else {
                continue;
            };
            __durust_select_clear_ready_event_id();
            match Pin::new(branch).poll(cx) {
                Poll::Ready(Ok(value)) => {
                    self.outputs[index] = Some(value);
                    self.branches[index] = None;
                    made_progress = true;
                }
                Poll::Ready(Err(err)) => __durust_join_error(&mut first_error, err),
                Poll::Pending => {}
            }
        }

        if let Some((_, error)) = first_error {
            for branch in self.branches.iter().flatten() {
                branch.__durust_release_wait();
            }
            self.done = true;
            return Poll::Ready(Err(error));
        }
        if self.outputs.iter().all(Option::is_some) {
            self.done = true;
            let outputs = self
                .outputs
                .iter_mut()
                .map(|output| output.take().expect("join_all output missing"))
                .collect();
            return Poll::Ready(Ok(outputs));
        }
        if made_progress {
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectAllWinner<T> {
    pub branch_index: usize,
    pub value: T,
}

impl<T> SelectAllWinner<T> {
    pub fn into_value(self) -> T {
        self.value
    }
}

pub fn select_all<I, B, T>(branches: I) -> SelectAllFuture<B, T>
where
    I: IntoIterator<Item = B>,
    B: DurableSelectBranch<Output = Result<T>>,
    T: Unpin,
{
    let branches = branches.into_iter().map(Some).collect::<Vec<Option<B>>>();
    let mut outputs = Vec::with_capacity(branches.len());
    outputs.resize_with(branches.len(), || None);
    SelectAllFuture {
        branches_digest: format!("select_all:{}", branches.len()),
        branches,
        outputs,
        select: __DurustSelect::default(),
        done: false,
    }
}

pub struct SelectAllFuture<B, T>
where
    B: DurableSelectBranch<Output = Result<T>>,
    T: Unpin,
{
    branches: Vec<Option<B>>,
    outputs: Vec<Option<Result<T>>>,
    select: __DurustSelect,
    branches_digest: String,
    done: bool,
}

impl<B, T> Unpin for SelectAllFuture<B, T>
where
    B: DurableSelectBranch<Output = Result<T>>,
    T: Unpin,
{
}

impl<B, T> Future for SelectAllFuture<B, T>
where
    B: DurableSelectBranch<Output = Result<T>>,
    T: Unpin,
{
    type Output = Result<SelectAllWinner<T>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.done {
            return Poll::Ready(Err(Error::Nondeterminism(
                "select_all future polled after completion".to_owned(),
            )));
        }
        if self.branches.is_empty() {
            self.done = true;
            return Poll::Ready(Err(Error::Backend(
                "select_all requires at least one durable branch".to_owned(),
            )));
        }
        let this = self.as_mut().get_mut();
        this.select.begin();
        for (index, branch) in this.branches.iter_mut().enumerate() {
            let branch = branch.as_mut().expect("select branch");
            this.select
                .probe(index as u32, branch, cx, &mut this.outputs[index])?;
        }
        let Poll::Ready(winner) = this.select.choose(&this.branches_digest)? else {
            return Poll::Pending;
        };
        let index = winner as usize;
        if this.outputs[index].is_none() {
            let branch = this.branches[index].as_mut().expect("selected branch");
            let Poll::Ready(value) = Pin::new(branch).poll(cx) else {
                return Poll::Pending;
            };
            this.outputs[index] = Some(value);
        }
        this.select.finish(winner, &this.branches_digest);
        for (ordinal, branch) in this.branches.iter().enumerate() {
            if ordinal != index
                && let Some(branch) = branch
            {
                this.select.cancel_loser(ordinal as u32, branch);
            }
        }
        this.done = true;
        Poll::Ready(
            this.outputs[index]
                .take()
                .expect("selected output")
                .map(|value| SelectAllWinner {
                    branch_index: index,
                    value,
                }),
        )
    }
}

#[doc(hidden)]
pub fn __durust_join_assert_branch<F>(_: &F)
where
    F: DurableJoinBranch,
{
}

#[derive(Debug, Clone, Copy)]
enum OfferSource {
    History(CommandSeq),
    Inbox,
    Immediate,
}

#[derive(Debug, Clone, Copy)]
struct SelectOffer {
    id: crate::EventId,
    source: OfferSource,
}

/// Shared by the heterogeneous macro and the dynamic selector. Probing a
/// branch registers its command but leaves the value in the ready index.
/// Only the chosen branch gets a normal poll, which can suspend for I/O.
#[doc(hidden)]
#[derive(Default)]
pub struct __DurustSelect {
    command: Option<CommandId>,
    offers: BTreeMap<u32, SelectOffer>,
    chosen: Option<u32>,
}

impl __DurustSelect {
    pub fn begin(&mut self) {
        self.command
            .get_or_insert_with(|| with_context(|r| r.next_command_id()));
    }

    pub fn probe<B: DurableSelectBranch<Output = Result<T>>, T>(
        &mut self,
        ordinal: u32,
        branch: &mut B,
        cx: &mut Context<'_>,
        output: &mut Option<Result<T>>,
    ) -> Result<()> {
        if self.chosen.is_some() || self.offers.contains_key(&ordinal) {
            return Ok(());
        }
        with_context(|r| {
            r.probing_select = true;
            r.last_ready_event_id = None;
        });
        let poll = Pin::new(branch).poll(cx);
        let (offer, id) = with_context(|r| {
            r.probing_select = false;
            (r.select_offer.take(), r.take_last_ready_event_id())
        });
        if let Poll::Ready(value) = poll {
            if id.is_none()
                && let Err(err) = value
            {
                return Err(err);
            }
            *output = Some(value);
            self.offers.insert(
                ordinal,
                SelectOffer {
                    id: id.unwrap_or(crate::EventId::ZERO),
                    source: OfferSource::Immediate,
                },
            );
        } else if let Some(offer) = offer {
            self.offers.insert(ordinal, offer);
        }
        Ok(())
    }

    pub fn choose(&mut self, digest: &str) -> Poll<Result<u32>> {
        if let Some(winner) = self.chosen {
            return Poll::Ready(Ok(winner));
        }
        let command = self.command.as_ref().expect("select command");
        with_context(|r| {
            let ordinal = if let Some(event) = r.peek_replay_command_event()
                && let HistoryEventData::SelectWinner(winner) = &event.data
            {
                if winner.select_command_id != *command {
                    return Poll::Ready(Err(Error::Nondeterminism(format!(
                        "expected SelectWinner command {}, found {}",
                        command.seq.0, winner.select_command_id.seq.0
                    ))));
                }
                if winner.branches_digest != digest {
                    return Poll::Ready(Err(Error::Nondeterminism(format!(
                        "select branch set changed for command {}: recorded digest `{}`, current `{}`",
                        command.seq.0, winner.branches_digest, digest
                    ))));
                }
                let ordinal = winner.branch_ordinal;
                if !self.offers.contains_key(&ordinal) {
                    if r.request_more_history_if_available() {
                        return Poll::Pending;
                    }
                    return Poll::Ready(Err(Error::Nondeterminism(format!(
                        "select command {} recorded branch {ordinal} as the winner, but replay never produced that branch's result",
                        command.seq.0
                    ))));
                }
                ordinal
            } else {
                if r.request_more_history_if_available() {
                    return Poll::Pending;
                }
                let Some((&ordinal, _)) = self
                    .offers
                    .iter()
                    .min_by_key(|(ordinal, offer)| (offer.id, **ordinal))
                else {
                    return Poll::Pending;
                };
                ordinal
            };
            self.chosen = Some(ordinal);
            Poll::Ready(Ok(ordinal))
        })
    }

    pub fn finish(&mut self, ordinal: u32, digest: &str) {
        with_context(|r| {
            if r.peek_replay_command_event()
                .is_some_and(|e| matches!(e.data, HistoryEventData::SelectWinner(_)))
            {
                r.advance_replay();
            } else {
                r.commit
                    .append_events
                    .push(NewHistoryEvent::new(HistoryEventData::SelectWinner(
                        SelectWinner {
                            select_command_id: self.command.take().expect("select command"),
                            branch_ordinal: ordinal,
                            branches_digest: digest.to_owned(),
                        },
                    )));
            }
        })
    }

    pub fn cancel_loser<B: DurableSelectBranch>(&self, ordinal: u32, branch: &B) {
        match self.offers.get(&ordinal).map(|offer| offer.source) {
            Some(OfferSource::History(seq)) => with_context(|r| {
                let indexes = &mut r.indexes;
                let id = self.offers[&ordinal].id;
                // A child start and result can share a sequence. Retire only the offered fact.
                fn retire<T>(
                    index: &mut BTreeMap<CommandSeq, (crate::EventId, T)>,
                    seq: CommandSeq,
                    id: crate::EventId,
                ) {
                    if index.get(&seq).is_some_and(|(event, _)| *event == id) {
                        index.remove(&seq);
                    }
                }
                retire(&mut indexes.completions, seq, id);
                retire(&mut indexes.failures, seq, id);
                retire(&mut indexes.child_starts, seq, id);
                retire(&mut indexes.child_completions, seq, id);
                retire(&mut indexes.child_failures, seq, id);
                retire(&mut indexes.child_cancellations, seq, id);
                retire(&mut indexes.timers, seq, id);
                retire(&mut indexes.consumed_signals, seq, id);
            }),
            Some(OfferSource::Immediate) => {}
            Some(OfferSource::Inbox) | None => branch.__durust_cancel_branch(),
        }
    }
}

#[doc(hidden)]
pub fn __durust_select_clear_ready_event_id() {
    with_context(|r| {
        r.take_last_ready_event_id();
    });
}

#[doc(hidden)]
pub fn __durust_join_error(current: &mut Option<(crate::EventId, Error)>, error: Error) {
    // Poll order already supplies the ordinal tie break. Task faults have
    // no durable ID and must escape the race ahead of recorded failures.
    let id = with_context(|r| r.take_last_ready_event_id()).unwrap_or(crate::EventId::ZERO);
    if current.as_ref().is_none_or(|(earlier, _)| id < *earlier) {
        *current = Some((id, error));
    }
}

pub struct ActivityFuture<A>
where
    A: Activity,
{
    input: Option<A::Input>,
    options: ActivityOptions,
    state: ActivityFutureState,
    _activity: std::marker::PhantomData<A>,
}

impl<A> ActivityFuture<A>
where
    A: Activity,
{
    pub fn task_queue(mut self, task_queue: impl Into<String>) -> Self {
        self.options = self.options.task_queue(task_queue);
        self
    }

    pub fn retry(mut self, retry_policy: crate::RetryPolicy) -> Self {
        self.options = self.options.retry(retry_policy);
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.options = self.options.timeout(timeout);
        self
    }

    pub fn heartbeat_timeout(mut self, timeout: Duration) -> Self {
        self.options = self.options.heartbeat_timeout(timeout);
        self
    }

    pub fn spawn(self) -> ActivitySpawnFuture<A> {
        ActivitySpawnFuture {
            input: self.input,
            options: self.options,
            state: ActivitySpawnState::Init,
            _activity: std::marker::PhantomData,
        }
    }
}

#[derive(Debug)]
enum ActivityFutureState {
    Init,
    Waiting(CommandId),
    Done,
}

impl<A> Future for ActivityFuture<A>
where
    A: Activity,
{
    type Output = Result<A::Output>;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        with_context(|runtime| match &self.state {
            ActivityFutureState::Init => self.poll_init(runtime),
            ActivityFutureState::Waiting(command_id) => {
                let command_id = command_id.clone();
                self.poll_waiting(runtime, &command_id)
            }
            ActivityFutureState::Done => Poll::Ready(Err(Error::Nondeterminism(
                "activity future polled after completion".to_owned(),
            ))),
        })
    }
}

impl<A> DurableSelectBranch for ActivityFuture<A>
where
    A: Activity,
{
    fn __durust_cancel_branch(&self) {
        if let ActivityFutureState::Waiting(command_id) = &self.state {
            with_context(|runtime| runtime.cancel_command(command_id.clone()));
        }
    }
}

impl<A> DurableJoinBranch for ActivityFuture<A> where A: Activity {}

impl<A> ActivityFuture<A>
where
    A: Activity,
{
    fn poll_init(&mut self, runtime: &mut RuntimeContext) -> Poll<Result<A::Output>> {
        let command_id =
            match poll_activity_schedule::<A>(&mut self.input, self.options.clone(), runtime) {
                Poll::Ready(Ok(command_id)) => command_id,
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                Poll::Pending => return Poll::Pending,
            };
        self.state = ActivityFutureState::Waiting(command_id.clone());
        self.poll_waiting(runtime, &command_id)
    }

    fn poll_waiting(
        &mut self,
        runtime: &mut RuntimeContext,
        command_id: &CommandId,
    ) -> Poll<Result<A::Output>> {
        if let Some(result) = runtime.take_completion(command_id) {
            self.state = ActivityFutureState::Done;
            return Poll::Ready(crate::decode_payload::<A::Output>(&result));
        }
        if let Some(error) = runtime.take_failure(command_id) {
            self.state = ActivityFutureState::Done;
            return Poll::Ready(Err(error.into_error()));
        }

        runtime.request_more_history_if_available();
        Poll::Pending
    }
}

#[derive(Debug)]
enum ActivitySpawnState {
    Init,
    Done,
}

pub struct ActivitySpawnFuture<A>
where
    A: Activity,
{
    input: Option<A::Input>,
    options: ActivityOptions,
    state: ActivitySpawnState,
    _activity: std::marker::PhantomData<A>,
}

impl<A> Unpin for ActivitySpawnFuture<A> where A: Activity {}

#[derive(Debug)]
pub struct ActivityHandle<A>
where
    A: Activity,
{
    command_id: CommandId,
    _activity: std::marker::PhantomData<A>,
}

impl<A> ActivityHandle<A>
where
    A: Activity,
{
    pub fn result(self) -> ActivityResultFuture<A> {
        ActivityResultFuture {
            command_id: self.command_id,
            done: false,
            _activity: std::marker::PhantomData,
        }
    }
}

impl<A> Future for ActivitySpawnFuture<A>
where
    A: Activity,
{
    type Output = Result<ActivityHandle<A>>;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        with_context(|runtime| match self.state {
            ActivitySpawnState::Init => {
                let options = self.options.clone();
                match poll_activity_schedule::<A>(&mut self.input, options, runtime) {
                    Poll::Ready(Ok(command_id)) => {
                        self.state = ActivitySpawnState::Done;
                        Poll::Ready(Ok(ActivityHandle {
                            command_id,
                            _activity: std::marker::PhantomData,
                        }))
                    }
                    Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
                    Poll::Pending => Poll::Pending,
                }
            }
            ActivitySpawnState::Done => Poll::Ready(Err(Error::Nondeterminism(
                "activity spawn future polled after completion".to_owned(),
            ))),
        })
    }
}

impl<A> DurableJoinBranch for ActivitySpawnFuture<A> where A: Activity {}

pub struct ActivityResultFuture<A>
where
    A: Activity,
{
    command_id: CommandId,
    done: bool,
    _activity: std::marker::PhantomData<A>,
}

impl<A> Unpin for ActivityResultFuture<A> where A: Activity {}

impl<A> Future for ActivityResultFuture<A>
where
    A: Activity,
{
    type Output = Result<A::Output>;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        with_context(|runtime| {
            if self.done {
                return Poll::Ready(Err(Error::Nondeterminism(
                    "activity result future polled after completion".to_owned(),
                )));
            }
            if let Some(result) = runtime.take_completion(&self.command_id) {
                self.done = true;
                return Poll::Ready(crate::decode_payload::<A::Output>(&result));
            }
            if let Some(error) = runtime.take_failure(&self.command_id) {
                self.done = true;
                return Poll::Ready(Err(error.into_error()));
            }
            runtime.request_more_history_if_available();
            Poll::Pending
        })
    }
}

impl<A> DurableSelectBranch for ActivityResultFuture<A>
where
    A: Activity,
{
    fn __durust_cancel_branch(&self) {
        with_context(|runtime| runtime.cancel_command(self.command_id.clone()));
    }
}

impl<A> DurableJoinBranch for ActivityResultFuture<A> where A: Activity {}

fn poll_activity_schedule<A>(
    input: &mut Option<A::Input>,
    options: ActivityOptions,
    runtime: &mut RuntimeContext,
) -> Poll<Result<CommandId>>
where
    A: Activity,
{
    let Poll::Ready((command_id, _)) = runtime.match_or_append_command(
        CommandEventKind::Activity,
        |runtime| {
            let merged = runtime.merged_activity_options(options);
            let fingerprint_options = runtime.activity_fingerprint_options(&merged);
            let options =
                merged.with_task_queue_fallback(runtime.worker_activity_task_queue.clone());
            let task_queue = options
                .task_queue
                .clone()
                .expect("effective activity options include task queue fallback");
            let retry_policy = options.effective_retry_policy();
            let activity_input = input
                .as_ref()
                .expect("activity input exists before schedule");
            let input_ref = runtime.encode_payload(activity_input)?;
            let fingerprint = activity_fingerprint(
                A::activity_name(),
                payload_digest(&input_ref),
                runtime
                    .activity_options_digest(CommandEventKind::Activity, &fingerprint_options)?,
            );
            Ok((fingerprint, (options, task_queue, retry_policy, input_ref)))
        },
        |runtime, command_id, fingerprint, (options, task_queue, retry_policy, input_ref)| {
            let scheduled = ActivityScheduled {
                command_id: command_id.clone(),
                activity_name: A::activity_name(),
                task_queue,
                retry_policy,
                start_to_close_timeout: options.start_to_close_timeout,
                heartbeat_timeout: options.heartbeat_timeout,
                input: input_ref,
                fingerprint,
            };
            // Derive the task from the borrow, then move the event in. The
            // reverse order cloned the whole `ActivityScheduled` — including
            // the encoded input — for every scheduled activity.
            runtime
                .commit
                .schedule_activities
                .push(ActivityTask::from_scheduled(&scheduled));
            runtime.commit.append_events.push(NewHistoryEvent::new(
                HistoryEventData::ActivityScheduled(scheduled),
            ));
        },
    )?
    else {
        return Poll::Pending;
    };
    *input = None;
    Poll::Ready(Ok(command_id))
}

pub fn activity_map<A>(_activity: A) -> ActivityMapBuilder<A>
where
    A: Activity,
{
    ActivityMapBuilder {
        options: ActivityOptions::default(),
        input_manifest: None,
        result_manifest_name: "results".to_owned(),
        max_in_flight: 1,
        _activity: std::marker::PhantomData,
    }
}

pub fn activity_map_manifest<T>(items: impl IntoIterator<Item = T>) -> Result<PayloadRef>
where
    T: serde::Serialize,
{
    // The codec is the only thing this needs from the context, so read it and
    // release the borrow before touching caller-supplied code. Draining the
    // iterator inside the borrow would run the caller's adapter closures — and
    // each item's `Serialize` impl — while the context is checked out, which
    // the re-entrancy guard rejects. One collect, not two: encoding happens in
    // the same pass now that it no longer needs the context.
    let codec = with_context(|runtime| runtime.payload_codec);
    let items = items
        .into_iter()
        .map(|item| crate::encode_payload_with_codec(&item, codec))
        .collect::<Result<Vec<_>>>()?;
    crate::encode_activity_map_input_manifest_with_codec(
        items,
        crate::ACTIVITY_MAP_MANIFEST_PAGE_SIZE,
        codec,
    )
}

pub struct ActivityMapBuilder<A>
where
    A: Activity,
{
    options: ActivityOptions,
    input_manifest: Option<PayloadRef>,
    result_manifest_name: String,
    max_in_flight: usize,
    _activity: std::marker::PhantomData<A>,
}

impl<A> ActivityMapBuilder<A>
where
    A: Activity,
{
    pub fn task_queue(mut self, task_queue: impl Into<String>) -> Self {
        self.options = self.options.task_queue(task_queue);
        self
    }

    pub fn retry(mut self, retry_policy: crate::RetryPolicy) -> Self {
        self.options = self.options.retry(retry_policy);
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.options = self.options.timeout(timeout);
        self
    }

    pub fn heartbeat_timeout(mut self, timeout: Duration) -> Self {
        self.options = self.options.heartbeat_timeout(timeout);
        self
    }

    pub fn input_manifest(mut self, input_manifest: PayloadRef) -> Self {
        self.input_manifest = Some(input_manifest);
        self
    }

    pub fn result_manifest(mut self, name: impl Into<String>) -> Self {
        self.result_manifest_name = name.into();
        self
    }

    /// Zero is rejected, not clamped, when the map is scheduled. See
    /// [`ActivityMapSpawnFuture::poll_init`].
    pub fn max_in_flight(mut self, max_in_flight: usize) -> Self {
        self.max_in_flight = max_in_flight;
        self
    }

    pub fn spawn(self) -> ActivityMapSpawnFuture<A> {
        ActivityMapSpawnFuture {
            options: self.options,
            input_manifest: self.input_manifest,
            result_manifest_name: self.result_manifest_name,
            max_in_flight: self.max_in_flight,
            state: ActivityMapSpawnState::Init,
            _activity: std::marker::PhantomData,
        }
    }
}

pub struct ActivityMapSpawnFuture<A>
where
    A: Activity,
{
    options: ActivityOptions,
    input_manifest: Option<PayloadRef>,
    result_manifest_name: String,
    max_in_flight: usize,
    state: ActivityMapSpawnState,
    _activity: std::marker::PhantomData<A>,
}

impl<A> Unpin for ActivityMapSpawnFuture<A> where A: Activity {}

#[derive(Debug)]
enum ActivityMapSpawnState {
    Init,
    Done,
}

#[derive(Clone, Debug)]
pub struct ActivityMapHandle {
    command_id: CommandId,
}

/// Stable address of a successful map result in the append history. Pass
/// this to an activity to avoid expanding the results during workflow replay.
/// It is valid for the retention lifetime of the original run.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MapResultLocation {
    pub run_id: RunId,
    pub event_id: crate::EventId,
}

impl MapResultLocation {
    /// Read only the root in activity or client code. Decode the root as
    /// `ActivityMapResultManifest` or `ChildWorkflowMapResultManifest` and
    /// call `DurableBackend::hydrate_payload` on each page and item in turn.
    pub async fn read_manifest<B: crate::DurableBackend>(&self, backend: &B) -> Result<PayloadRef> {
        let chunk = backend
            .stream_history_for_replay(crate::StreamHistoryRequest {
                run_id: self.run_id.clone(),
                after_event_id: crate::EventId(self.event_id.0.saturating_sub(1)),
                up_to_event_id: self.event_id,
                max_events: 1,
                max_bytes: usize::MAX,
            })
            .await?;
        let root = match chunk
            .events
            .into_iter()
            .next()
            .filter(|e| e.event_id == self.event_id)
            .map(|e| e.data)
        {
            Some(HistoryEventData::ActivityMapCompleted(done)) => done.result_manifest,
            Some(HistoryEventData::ChildWorkflowMapCompleted(done)) => done.result_manifest,
            _ => {
                return Err(Error::PayloadDecode(
                    "map completion missing at result location".into(),
                ));
            }
        };
        backend.hydrate_payload(root).await
    }
}

impl ActivityMapHandle {
    /// Await the same outcome as `result_manifest`, leaving the results in
    /// storage for a reducer. Observe the handle once, through either method.
    pub async fn result_location(&self) -> Result<MapResultLocation> {
        std::future::poll_fn(|_| {
            with_context(|runtime| {
                let id = &self.command_id;
                if let Some((event_id, _)) = runtime.indexes.map_completions.remove(&id.seq) {
                    runtime.record_ready_event_id(event_id);
                    return Poll::Ready(Ok(MapResultLocation {
                        run_id: id.run_id.clone(),
                        event_id,
                    }));
                }
                if let Some(failure) = runtime.take_map_failure(id) {
                    return Poll::Ready(Err(Error::ActivityFailed(failure)));
                }
                runtime.request_more_history_if_available();
                Poll::Pending
            })
        })
        .await
    }

    pub fn result_manifest(&self) -> ActivityMapResultFuture {
        ActivityMapResultFuture {
            command_id: self.command_id.clone(),
            done: false,
        }
    }
}

impl<A> Future for ActivityMapSpawnFuture<A>
where
    A: Activity,
{
    type Output = Result<ActivityMapHandle>;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        with_context(|runtime| match self.state {
            ActivityMapSpawnState::Init => self.poll_init(runtime),
            ActivityMapSpawnState::Done => Poll::Ready(Err(Error::Nondeterminism(
                "activity map spawn future polled after completion".to_owned(),
            ))),
        })
    }
}

impl<A> ActivityMapSpawnFuture<A>
where
    A: Activity,
{
    fn poll_init(&mut self, runtime: &mut RuntimeContext) -> Poll<Result<ActivityMapHandle>> {
        // A zero bound is rejected rather than clamped to one; see
        // `map_engine::validate_map_slot_bound` for why, and for why the
        // engine's clamp is not in tension with it. Every provider repeats the
        // check at descriptor creation, because a hand-built `ActivityMapTask`
        // never passes through this builder.
        //
        // Checked before the command seq is allocated, so a caught rejection
        // does not renumber the commands that follow it, matching TypeScript's
        // `assertMapOptions`.
        if let Err(err) = crate::map_engine::validate_map_slot_bound(
            crate::map_engine::ACTIVITY_MAP_LABEL,
            self.max_in_flight,
        ) {
            return Poll::Ready(Err(err));
        }
        let max_in_flight = self.max_in_flight;
        let Poll::Ready((command_id, _)) = runtime.match_or_append_command(
            CommandEventKind::ActivityMap,
            |runtime| {
                if self.input_manifest.is_none() {
                    return Err(Error::Backend(
                        "activity_map requires input_manifest".to_owned(),
                    ));
                }
                let result_manifest_name = self.result_manifest_name.clone();
                let merged = runtime.merged_activity_options(self.options.clone());
                let fingerprint_options = runtime.activity_fingerprint_options(&merged);
                let options =
                    merged.with_task_queue_fallback(runtime.worker_activity_task_queue.clone());
                let task_queue = options
                    .task_queue
                    .clone()
                    .expect("effective activity options include task queue fallback");
                let retry_policy = options.effective_retry_policy();
                let options_digest = runtime
                    .activity_options_digest(CommandEventKind::ActivityMap, &fingerprint_options)?;
                // Taken, not cloned, so a replayed map does not copy the
                // manifest root it never uses. Taken only after every fallible
                // step above has passed, so a rejected build leaves the future
                // exactly as it found it. `ChildWorkflowMapSpawnFuture` follows
                // the same discipline; keep them in step.
                let input_manifest = self
                    .input_manifest
                    .take()
                    .expect("input manifest checked above");
                let fingerprint = activity_map_fingerprint(
                    A::activity_name(),
                    runtime.map_input_digest(CommandEventKind::ActivityMap, &input_manifest)?,
                    result_manifest_name.clone(),
                    max_in_flight,
                    options_digest,
                );
                Ok((
                    fingerprint,
                    (
                        options,
                        task_queue,
                        retry_policy,
                        input_manifest,
                        result_manifest_name,
                    ),
                ))
            },
            |runtime, command_id, fingerprint, prepared| {
                let (options, task_queue, retry_policy, input_manifest, result_manifest_name) =
                    prepared;
                runtime.commit.schedule_activity_maps.push(ActivityMapTask {
                    map_command_id: command_id.clone(),
                    activity_name: A::activity_name(),
                    task_queue: task_queue.clone(),
                    retry_policy: retry_policy.clone(),
                    start_to_close_timeout: options.start_to_close_timeout,
                    heartbeat_timeout: options.heartbeat_timeout,
                    input_manifest: input_manifest.clone(),
                    result_manifest_name: result_manifest_name.clone(),
                    max_in_flight,
                });
                runtime.commit.append_events.push(NewHistoryEvent::new(
                    HistoryEventData::ActivityMapScheduled(ActivityMapScheduled {
                        command_id: command_id.clone(),
                        activity_name: A::activity_name(),
                        task_queue,
                        retry_policy,
                        start_to_close_timeout: options.start_to_close_timeout,
                        heartbeat_timeout: options.heartbeat_timeout,
                        input_manifest,
                        result_manifest_name,
                        max_in_flight,
                        fingerprint,
                    }),
                ));
            },
        )?
        else {
            return Poll::Pending;
        };
        self.state = ActivityMapSpawnState::Done;
        Poll::Ready(Ok(ActivityMapHandle { command_id }))
    }
}

impl<A> DurableJoinBranch for ActivityMapSpawnFuture<A> where A: Activity {}

pub struct ActivityMapResultFuture {
    command_id: CommandId,
    done: bool,
}

impl Unpin for ActivityMapResultFuture {}

impl Future for ActivityMapResultFuture {
    type Output = Result<PayloadRef>;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        with_context(|runtime| {
            if self.done {
                return Poll::Ready(Err(Error::Nondeterminism(
                    "activity map result future polled after completion".to_owned(),
                )));
            }
            if let Some(completed) = runtime.take_map_completion(&self.command_id) {
                self.done = true;
                return Poll::Ready(Ok(completed.result_manifest));
            }
            if let Some(failure) = runtime.take_map_failure(&self.command_id) {
                self.done = true;
                return Poll::Ready(Err(Error::ActivityFailed(failure)));
            }
            runtime.request_more_history_if_available();
            Poll::Pending
        })
    }
}

impl DurableJoinBranch for ActivityMapResultFuture {}

pub fn child_workflow_map<W>() -> ChildWorkflowMapBuilder<W>
where
    W: Workflow,
{
    ChildWorkflowMapBuilder {
        input_manifest: None,
        result_manifest_name: "results".to_owned(),
        workflow_id_prefix: None,
        task_queue: None,
        max_in_flight: 1,
        parent_close_policy: ParentClosePolicy::Cancel,
        failure_mode: ChildWorkflowMapFailureMode::FailFast,
        _workflow: std::marker::PhantomData,
    }
}

pub fn child_workflow_map_manifest<T>(items: impl IntoIterator<Item = T>) -> Result<PayloadRef>
where
    T: serde::Serialize,
{
    // Same shape as `activity_map_manifest`: borrow the context only for the
    // codec, then run caller-supplied iterator and `Serialize` code outside it.
    let codec = with_context(|runtime| runtime.payload_codec);
    let items = items
        .into_iter()
        .map(|item| crate::encode_payload_with_codec(&item, codec))
        .collect::<Result<Vec<_>>>()?;
    crate::encode_activity_map_input_manifest_with_codec(
        items,
        crate::CHILD_WORKFLOW_MAP_MANIFEST_PAGE_SIZE,
        codec,
    )
}

pub struct ChildWorkflowMapBuilder<W>
where
    W: Workflow,
{
    input_manifest: Option<PayloadRef>,
    result_manifest_name: String,
    workflow_id_prefix: Option<String>,
    task_queue: Option<TaskQueue>,
    max_in_flight: usize,
    parent_close_policy: ParentClosePolicy,
    failure_mode: ChildWorkflowMapFailureMode,
    _workflow: std::marker::PhantomData<W>,
}

impl<W> ChildWorkflowMapBuilder<W>
where
    W: Workflow,
{
    pub fn task_queue(mut self, task_queue: impl Into<String>) -> Self {
        self.task_queue = Some(TaskQueue::new(task_queue));
        self
    }

    pub fn workflow_id_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.workflow_id_prefix = Some(prefix.into());
        self
    }

    pub fn input_manifest(mut self, input_manifest: PayloadRef) -> Self {
        self.input_manifest = Some(input_manifest);
        self
    }

    pub fn result_manifest(mut self, name: impl Into<String>) -> Self {
        self.result_manifest_name = name.into();
        self
    }

    /// Zero is rejected, not clamped, when the map is scheduled. See
    /// [`ChildWorkflowMapSpawnFuture::poll_init`].
    pub fn max_in_flight(mut self, max_in_flight: usize) -> Self {
        self.max_in_flight = max_in_flight;
        self
    }

    pub fn parent_close_policy(mut self, parent_close_policy: ParentClosePolicy) -> Self {
        self.parent_close_policy = parent_close_policy;
        self
    }

    pub fn failure_mode(mut self, failure_mode: ChildWorkflowMapFailureMode) -> Self {
        self.failure_mode = failure_mode;
        self
    }

    pub fn spawn(self) -> ChildWorkflowMapSpawnFuture<W> {
        ChildWorkflowMapSpawnFuture {
            input_manifest: self.input_manifest,
            result_manifest_name: self.result_manifest_name,
            workflow_id_prefix: self.workflow_id_prefix,
            task_queue: self.task_queue,
            max_in_flight: self.max_in_flight,
            parent_close_policy: self.parent_close_policy,
            failure_mode: self.failure_mode,
            state: ChildWorkflowMapSpawnState::Init,
            _workflow: std::marker::PhantomData,
        }
    }
}

pub struct ChildWorkflowMapSpawnFuture<W>
where
    W: Workflow,
{
    input_manifest: Option<PayloadRef>,
    result_manifest_name: String,
    workflow_id_prefix: Option<String>,
    task_queue: Option<TaskQueue>,
    max_in_flight: usize,
    parent_close_policy: ParentClosePolicy,
    failure_mode: ChildWorkflowMapFailureMode,
    state: ChildWorkflowMapSpawnState,
    _workflow: std::marker::PhantomData<W>,
}

impl<W> Unpin for ChildWorkflowMapSpawnFuture<W> where W: Workflow {}

#[derive(Debug)]
enum ChildWorkflowMapSpawnState {
    Init,
    Done,
}

#[derive(Clone, Debug)]
pub struct ChildWorkflowMapHandle {
    command_id: CommandId,
}

impl ChildWorkflowMapHandle {
    /// Await the same outcome as `result_manifest`, leaving the results in
    /// storage for a reducer. Observe the handle once, through either method.
    pub async fn result_location(&self) -> Result<MapResultLocation> {
        std::future::poll_fn(|_| {
            with_context(|runtime| {
                let id = &self.command_id;
                if let Some((event_id, _)) = runtime.indexes.child_map_completions.remove(&id.seq) {
                    runtime.record_ready_event_id(event_id);
                    return Poll::Ready(Ok(MapResultLocation {
                        run_id: id.run_id.clone(),
                        event_id,
                    }));
                }
                if let Some(failure) = runtime.take_child_map_failure(id) {
                    return Poll::Ready(Err(Error::ChildWorkflowMapFailed(failure)));
                }
                runtime.request_more_history_if_available();
                Poll::Pending
            })
        })
        .await
    }

    pub fn result_manifest(&self) -> ChildWorkflowMapResultFuture {
        ChildWorkflowMapResultFuture {
            command_id: self.command_id.clone(),
            done: false,
        }
    }
}

impl<W> Future for ChildWorkflowMapSpawnFuture<W>
where
    W: Workflow,
{
    type Output = Result<ChildWorkflowMapHandle>;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        with_context(|runtime| match self.state {
            ChildWorkflowMapSpawnState::Init => self.poll_init(runtime),
            ChildWorkflowMapSpawnState::Done => Poll::Ready(Err(Error::Nondeterminism(
                "child workflow map spawn future polled after completion".to_owned(),
            ))),
        })
    }
}

impl<W> ChildWorkflowMapSpawnFuture<W>
where
    W: Workflow,
{
    fn poll_init(&mut self, runtime: &mut RuntimeContext) -> Poll<Result<ChildWorkflowMapHandle>> {
        // Rejected, not clamped; see `ActivityMapSpawnFuture::poll_init`.
        if let Err(err) = crate::map_engine::validate_map_slot_bound(
            crate::map_engine::CHILD_WORKFLOW_MAP_LABEL,
            self.max_in_flight,
        ) {
            return Poll::Ready(Err(err));
        }
        let max_in_flight = self.max_in_flight;
        let parent_close_policy = self.parent_close_policy;
        let failure_mode = self.failure_mode;
        let Poll::Ready((command_id, _)) = runtime.match_or_append_command(
            CommandEventKind::ChildWorkflowMap,
            |runtime| {
                if self.input_manifest.is_none() {
                    return Err(Error::Backend(
                        "child_workflow_map requires input_manifest".to_owned(),
                    ));
                }
                let Some(workflow_id_prefix) = self.workflow_id_prefix.clone() else {
                    return Err(Error::Backend(
                        "child_workflow_map requires workflow_id_prefix".to_owned(),
                    ));
                };
                // Taken, not cloned, after every fallible step above: see
                // `ActivityMapSpawnFuture::poll_init`.
                let input_manifest = self
                    .input_manifest
                    .take()
                    .expect("input manifest checked above");
                let result_manifest_name = self.result_manifest_name.clone();
                let task_queue = self
                    .task_queue
                    .clone()
                    .unwrap_or_else(|| runtime.worker_workflow_task_queue.clone());
                let fingerprint = child_workflow_map_fingerprint(
                    W::workflow_type(),
                    runtime
                        .map_input_digest(CommandEventKind::ChildWorkflowMap, &input_manifest)?,
                    result_manifest_name.clone(),
                    workflow_id_prefix.clone(),
                    max_in_flight,
                    task_queue.clone(),
                    parent_close_policy,
                    failure_mode,
                );
                Ok((
                    fingerprint,
                    (
                        task_queue,
                        input_manifest,
                        result_manifest_name,
                        workflow_id_prefix,
                    ),
                ))
            },
            |runtime, command_id, fingerprint, prepared| {
                let (task_queue, input_manifest, result_manifest_name, workflow_id_prefix) =
                    prepared;
                runtime
                    .commit
                    .schedule_child_workflow_maps
                    .push(ChildWorkflowMapTask {
                        map_command_id: command_id.clone(),
                        workflow_type: W::workflow_type(),
                        task_queue: task_queue.clone(),
                        input_manifest: input_manifest.clone(),
                        result_manifest_name: result_manifest_name.clone(),
                        workflow_id_prefix: workflow_id_prefix.clone(),
                        max_in_flight,
                        parent_close_policy,
                        failure_mode,
                    });
                runtime.commit.append_events.push(NewHistoryEvent::new(
                    HistoryEventData::ChildWorkflowMapScheduled(ChildWorkflowMapScheduled {
                        command_id: command_id.clone(),
                        workflow_type: W::workflow_type(),
                        task_queue,
                        input_manifest,
                        result_manifest_name,
                        workflow_id_prefix,
                        max_in_flight,
                        parent_close_policy,
                        failure_mode,
                        fingerprint,
                    }),
                ));
            },
        )?
        else {
            return Poll::Pending;
        };
        self.state = ChildWorkflowMapSpawnState::Done;
        Poll::Ready(Ok(ChildWorkflowMapHandle { command_id }))
    }
}

impl<W> DurableJoinBranch for ChildWorkflowMapSpawnFuture<W> where W: Workflow {}

pub struct ChildWorkflowMapResultFuture {
    command_id: CommandId,
    done: bool,
}

impl Unpin for ChildWorkflowMapResultFuture {}

impl Future for ChildWorkflowMapResultFuture {
    type Output = Result<PayloadRef>;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        with_context(|runtime| {
            if self.done {
                return Poll::Ready(Err(Error::Nondeterminism(
                    "child workflow map result future polled after completion".to_owned(),
                )));
            }
            if let Some(completed) = runtime.take_child_map_completion(&self.command_id) {
                self.done = true;
                return Poll::Ready(Ok(completed.result_manifest));
            }
            if let Some(failure) = runtime.take_child_map_failure(&self.command_id) {
                self.done = true;
                return Poll::Ready(Err(Error::ChildWorkflowMapFailed(failure)));
            }
            runtime.request_more_history_if_available();
            Poll::Pending
        })
    }
}

impl DurableJoinBranch for ChildWorkflowMapResultFuture {}

pub fn child_workflow<W>(input: W::Input) -> ChildWorkflowBuilder<W>
where
    W: Workflow,
{
    ChildWorkflowBuilder {
        input: Some(input),
        workflow_id: None,
        task_queue: None,
        parent_close_policy: ParentClosePolicy::Cancel,
        _workflow: std::marker::PhantomData,
    }
}

pub struct ChildWorkflowBuilder<W>
where
    W: Workflow,
{
    input: Option<W::Input>,
    workflow_id: Option<WorkflowId>,
    task_queue: Option<TaskQueue>,
    parent_close_policy: ParentClosePolicy,
    _workflow: std::marker::PhantomData<W>,
}

impl<W> ChildWorkflowBuilder<W>
where
    W: Workflow,
{
    pub fn workflow_id(mut self, workflow_id: impl Into<String>) -> Self {
        self.workflow_id = Some(WorkflowId::new(workflow_id));
        self
    }

    pub fn task_queue(mut self, task_queue: impl Into<String>) -> Self {
        self.task_queue = Some(TaskQueue::new(task_queue));
        self
    }

    pub fn parent_close_policy(mut self, parent_close_policy: ParentClosePolicy) -> Self {
        self.parent_close_policy = parent_close_policy;
        self
    }

    pub fn spawn(self) -> ChildWorkflowSpawnFuture<W> {
        ChildWorkflowSpawnFuture {
            input: self.input,
            workflow_id: self.workflow_id,
            task_queue: self.task_queue,
            parent_close_policy: self.parent_close_policy,
            state: ChildWorkflowSpawnState::Init,
            _workflow: std::marker::PhantomData,
        }
    }
}

pub struct ChildWorkflowSpawnFuture<W>
where
    W: Workflow,
{
    input: Option<W::Input>,
    workflow_id: Option<WorkflowId>,
    task_queue: Option<TaskQueue>,
    parent_close_policy: ParentClosePolicy,
    state: ChildWorkflowSpawnState,
    _workflow: std::marker::PhantomData<W>,
}

impl<W> Unpin for ChildWorkflowSpawnFuture<W> where W: Workflow {}

#[derive(Debug)]
enum ChildWorkflowSpawnState {
    Init,
    Waiting(CommandId, WorkflowId),
    Done,
}

#[derive(Clone, Debug)]
pub struct ChildWorkflowHandle<W>
where
    W: Workflow,
{
    command_id: CommandId,
    workflow_id: WorkflowId,
    run_id: RunId,
    _workflow: std::marker::PhantomData<W>,
}

impl<W> ChildWorkflowHandle<W>
where
    W: Workflow,
{
    pub fn workflow_id(&self) -> &WorkflowId {
        &self.workflow_id
    }

    pub fn run_id(&self) -> &RunId {
        &self.run_id
    }

    pub fn result(&self) -> ChildWorkflowResultFuture<W> {
        ChildWorkflowResultFuture {
            command_id: self.command_id.clone(),
            done: false,
            _workflow: std::marker::PhantomData,
        }
    }
}

impl<W> Future for ChildWorkflowSpawnFuture<W>
where
    W: Workflow,
{
    type Output = Result<ChildWorkflowHandle<W>>;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        with_context(|runtime| match &self.state {
            ChildWorkflowSpawnState::Init => self.poll_init(runtime),
            ChildWorkflowSpawnState::Waiting(command_id, workflow_id) => {
                let command_id = command_id.clone();
                let workflow_id = workflow_id.clone();
                self.poll_waiting(runtime, &command_id, workflow_id)
            }
            ChildWorkflowSpawnState::Done => Poll::Ready(Err(Error::Nondeterminism(
                "child workflow spawn future polled after completion".to_owned(),
            ))),
        })
    }
}

impl<W> DurableSelectBranch for ChildWorkflowSpawnFuture<W>
where
    W: Workflow,
{
    fn __durust_cancel_branch(&self) {
        if let ChildWorkflowSpawnState::Waiting(command_id, _) = &self.state {
            with_context(|runtime| runtime.cancel_command(command_id.clone()));
        }
    }
}

impl<W> DurableJoinBranch for ChildWorkflowSpawnFuture<W> where W: Workflow {}

impl<W> ChildWorkflowSpawnFuture<W>
where
    W: Workflow,
{
    fn poll_init(&mut self, runtime: &mut RuntimeContext) -> Poll<Result<ChildWorkflowHandle<W>>> {
        let parent_close_policy = self.parent_close_policy;
        let Poll::Ready((command_id, disposition)) = runtime.match_or_append_command(
            CommandEventKind::ChildWorkflow,
            |runtime| {
                let Some(workflow_id) = self.workflow_id.clone() else {
                    return Err(Error::Backend(
                        "child workflow requires workflow_id".to_owned(),
                    ));
                };
                let task_queue = self
                    .task_queue
                    .clone()
                    .unwrap_or_else(|| runtime.worker_workflow_task_queue.clone());
                let input_ref = {
                    let input = self
                        .input
                        .as_ref()
                        .expect("child workflow input exists before schedule");
                    runtime.encode_payload(input)?
                };
                // `self.input` deliberately survives `prepare`. Clearing it
                // here would also clear it on the divergence path, where the
                // future can still be polled again with `state == Init`, and
                // the `expect` above would then panic instead of re-producing
                // the same clean `Error`. It is cleared below, on the append
                // path only, exactly where it always was.
                let fingerprint = child_workflow_fingerprint(
                    W::workflow_type(),
                    workflow_id.clone(),
                    payload_digest(&input_ref),
                    task_queue.clone(),
                    parent_close_policy,
                );
                Ok((fingerprint, (workflow_id, task_queue, input_ref)))
            },
            |runtime, command_id, fingerprint, (workflow_id, task_queue, input_ref)| {
                let requested = crate::ChildWorkflowStartRequested {
                    command_id: command_id.clone(),
                    workflow_type: W::workflow_type(),
                    workflow_id: workflow_id.clone(),
                    task_queue,
                    input: input_ref,
                    parent_close_policy,
                    fingerprint,
                };
                // Derive the outbox message from the borrow, then move the
                // event in, so the encoded child input is not deep-cloned.
                runtime
                    .commit
                    .start_child_workflows
                    .push(ChildStartOutboxMessage::from_requested(&requested));
                runtime.commit.append_events.push(NewHistoryEvent::new(
                    HistoryEventData::ChildWorkflowStartRequested(requested),
                ));
                self.state = ChildWorkflowSpawnState::Waiting(command_id.clone(), workflow_id);
            },
        )?
        else {
            return Poll::Pending;
        };

        if disposition == CommandDisposition::Appended {
            self.input = None;
            return Poll::Pending;
        }

        if let Some(started) = runtime.take_child_started(&command_id) {
            self.state = ChildWorkflowSpawnState::Done;
            return Poll::Ready(Ok(ChildWorkflowHandle {
                command_id,
                workflow_id: started.workflow_id,
                run_id: started.run_id,
                _workflow: std::marker::PhantomData,
            }));
        }
        if let Some(failure) = runtime.take_child_failure(&command_id) {
            self.state = ChildWorkflowSpawnState::Done;
            return Poll::Ready(Err(Error::ChildWorkflowFailed(failure)));
        }
        let workflow_id = self
            .workflow_id
            .clone()
            .expect("child workflow id exists after schedule");
        self.state = ChildWorkflowSpawnState::Waiting(command_id, workflow_id);
        runtime.request_more_history_if_available();
        Poll::Pending
    }

    fn poll_waiting(
        &mut self,
        runtime: &mut RuntimeContext,
        command_id: &CommandId,
        workflow_id: WorkflowId,
    ) -> Poll<Result<ChildWorkflowHandle<W>>> {
        if let Some(started) = runtime.take_child_started(command_id) {
            self.state = ChildWorkflowSpawnState::Done;
            return Poll::Ready(Ok(ChildWorkflowHandle {
                command_id: command_id.clone(),
                workflow_id: started.workflow_id,
                run_id: started.run_id,
                _workflow: std::marker::PhantomData,
            }));
        }
        if let Some(failure) = runtime.take_child_failure(command_id) {
            self.state = ChildWorkflowSpawnState::Done;
            return Poll::Ready(Err(Error::ChildWorkflowFailed(failure)));
        }

        self.state = ChildWorkflowSpawnState::Waiting(command_id.clone(), workflow_id);
        runtime.request_more_history_if_available();
        Poll::Pending
    }
}

pub struct ChildWorkflowResultFuture<W>
where
    W: Workflow,
{
    command_id: CommandId,
    done: bool,
    _workflow: std::marker::PhantomData<W>,
}

impl<W> Unpin for ChildWorkflowResultFuture<W> where W: Workflow {}

impl<W> Future for ChildWorkflowResultFuture<W>
where
    W: Workflow,
{
    type Output = Result<W::Output>;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        with_context(|runtime| {
            if self.done {
                return Poll::Ready(Err(Error::Nondeterminism(
                    "child workflow result future polled after completion".to_owned(),
                )));
            }
            if let Some(completed) = runtime.take_child_completion(&self.command_id) {
                self.done = true;
                return Poll::Ready(crate::decode_payload::<W::Output>(&completed.result));
            }
            if let Some(failure) = runtime.take_child_failure(&self.command_id) {
                self.done = true;
                return Poll::Ready(Err(Error::ChildWorkflowFailed(failure)));
            }
            if let Some(reason) = runtime.take_child_cancellation(&self.command_id) {
                self.done = true;
                return Poll::Ready(Err(Error::ChildWorkflowCancelled(reason)));
            }
            runtime.request_more_history_if_available();
            Poll::Pending
        })
    }
}

impl<W> DurableSelectBranch for ChildWorkflowResultFuture<W>
where
    W: Workflow,
{
    fn __durust_cancel_branch(&self) {}
}

impl<W> DurableJoinBranch for ChildWorkflowResultFuture<W> where W: Workflow {}

pub fn sleep(duration: Duration) -> TimerFuture {
    TimerFuture {
        timer: TimerSpec::After(duration),
        state: TimerFutureState::Init,
    }
}

pub fn sleep_until(deadline: SystemTime) -> TimerFuture {
    TimerFuture {
        timer: TimerSpec::At(system_time_to_timestamp(deadline)),
        state: TimerFutureState::Init,
    }
}

pub struct TimerFuture {
    timer: TimerSpec,
    state: TimerFutureState,
}

impl Unpin for TimerFuture {}

#[derive(Clone, Copy, Debug)]
enum TimerSpec {
    After(Duration),
    At(TimestampMs),
}

#[derive(Debug)]
enum TimerFutureState {
    Init,
    Waiting(CommandId),
    Done,
}

impl Future for TimerFuture {
    type Output = Result<()>;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        with_context(|runtime| match &self.state {
            TimerFutureState::Init => self.poll_init(runtime),
            TimerFutureState::Waiting(command_id) => {
                let command_id = command_id.clone();
                self.poll_waiting(runtime, &command_id)
            }
            TimerFutureState::Done => Poll::Ready(Err(Error::Nondeterminism(
                "timer future polled after completion".to_owned(),
            ))),
        })
    }
}

impl DurableSelectBranch for TimerFuture {
    fn __durust_release_join_wait(&self) {
        self.__durust_cancel_branch();
    }
    fn __durust_cancel_branch(&self) {
        if let TimerFutureState::Waiting(command_id) = &self.state {
            with_context(|runtime| runtime.commit.delete_waits.push(timer_wait_id(command_id)));
        }
    }
}

impl DurableJoinBranch for TimerFuture {
    fn __durust_release_wait(&self) {
        self.__durust_cancel_branch();
    }
}

impl TimerFuture {
    fn poll_init(&mut self, runtime: &mut RuntimeContext) -> Poll<Result<()>> {
        let timer = self.timer;
        let Poll::Ready((command_id, disposition)) = runtime.match_or_append_command(
            CommandEventKind::Timer,
            |runtime| Ok(timer.fingerprint_and_fire_at(runtime.now)),
            |runtime, command_id, fingerprint, fire_at| {
                runtime.commit.append_events.push(NewHistoryEvent::new(
                    HistoryEventData::TimerStarted(TimerStarted {
                        command_id: command_id.clone(),
                        fire_at,
                        fingerprint,
                    }),
                ));
                runtime.commit.upsert_waits.push(WaitRecord {
                    wait_id: timer_wait_id(command_id),
                    run_id: runtime.run_id.clone(),
                    command_id: command_id.clone(),
                    kind: WaitKind::Timer,
                    key: "timer".to_owned(),
                    ready_at: Some(fire_at),
                });
            },
        )?
        else {
            return Poll::Pending;
        };

        if disposition == CommandDisposition::Replayed && runtime.take_timer(&command_id).is_some()
        {
            self.state = TimerFutureState::Done;
            return Poll::Ready(Ok(()));
        }

        self.state = TimerFutureState::Waiting(command_id);
        if disposition == CommandDisposition::Replayed {
            runtime.request_more_history_if_available();
        }
        Poll::Pending
    }

    fn poll_waiting(
        &mut self,
        runtime: &mut RuntimeContext,
        command_id: &CommandId,
    ) -> Poll<Result<()>> {
        if runtime.take_timer(command_id).is_some() {
            self.state = TimerFutureState::Done;
            return Poll::Ready(Ok(()));
        }

        runtime.request_more_history_if_available();
        Poll::Pending
    }
}

impl TimerSpec {
    fn fingerprint_and_fire_at(self, now: TimestampMs) -> (crate::CommandFingerprint, TimestampMs) {
        match self {
            TimerSpec::After(duration) => {
                let duration_ms = duration_millis_i64(duration);
                (
                    timer_fingerprint("sleep", TimestampMs(duration_ms)),
                    TimestampMs(now.0.saturating_add(duration_ms)),
                )
            }
            TimerSpec::At(deadline) => (timer_fingerprint("sleep_until", deadline), deadline),
        }
    }
}

pub fn signal<T>(signal_name: impl Into<String>) -> SignalFuture<T> {
    SignalFuture {
        signal_name: SignalName::new(signal_name),
        state: SignalFutureState::Init,
        request_slot: 0,
        _output: std::marker::PhantomData,
    }
}

pub struct SignalFuture<T> {
    signal_name: SignalName,
    state: SignalFutureState,
    // Hint only. The worker drains requests between polls, and cached
    // futures can outlive the whole task. Always check the command before
    // reusing or clearing a slot, even when the position is still valid.
    request_slot: usize,
    _output: std::marker::PhantomData<T>,
}

impl<T> Unpin for SignalFuture<T> {}

#[derive(Debug)]
enum SignalFutureState {
    Init,
    Waiting(CommandId),
    Done,
}

impl<T> Future for SignalFuture<T>
where
    T: serde::de::DeserializeOwned,
{
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        with_context(
            |runtime| match std::mem::replace(&mut self.state, SignalFutureState::Done) {
                SignalFutureState::Init => {
                    self.state = SignalFutureState::Init;
                    self.poll_init(runtime)
                }
                SignalFutureState::Waiting(command_id) => {
                    // Taken, not cloned: a waiter is polled on every wake of its
                    // run, and the id goes back into the state when it stays
                    // pending.
                    let poll = self.poll_waiting(runtime, &command_id);
                    if poll.is_pending() {
                        self.state = SignalFutureState::Waiting(command_id);
                    }
                    poll
                }
                SignalFutureState::Done => Poll::Ready(Err(Error::Nondeterminism(
                    "signal future polled after completion".to_owned(),
                ))),
            },
        )
    }
}

impl<T> DurableSelectBranch for SignalFuture<T>
where
    T: serde::de::DeserializeOwned,
{
    fn __durust_release_join_wait(&self) {
        self.__durust_cancel_branch();
    }
    fn __durust_cancel_branch(&self) {
        if let SignalFutureState::Waiting(command_id) = &self.state {
            with_context(|runtime| {
                runtime.commit.delete_waits.push(signal_wait_id(command_id));
                runtime.abandon_live_signal(command_id, self.request_slot);
            });
        }
    }
}

impl<T> DurableJoinBranch for SignalFuture<T>
where
    T: serde::de::DeserializeOwned,
{
    fn __durust_release_wait(&self) {
        self.__durust_cancel_branch();
    }
}

impl<T> SignalFuture<T>
where
    T: serde::de::DeserializeOwned,
{
    fn poll_init(&mut self, runtime: &mut RuntimeContext) -> Poll<Result<T>> {
        if runtime.peek_replay_command_event().is_none() && !runtime.at_replay_tail() {
            runtime.request_more_history_if_available();
            return Poll::Pending;
        }

        let command_id = runtime.next_command_id();
        if let Some(consumed) = runtime.take_consumed_signal(&command_id, &self.signal_name)? {
            self.state = SignalFutureState::Done;
            return Poll::Ready(crate::decode_payload(&consumed.payload));
        }
        if runtime.has_recorded_signal_consumption(&command_id) {
            // The recorded consumption is loaded but its payload hydration is
            // still pending; wait without registering a live wait.
            self.state = SignalFutureState::Waiting(command_id);
            runtime.request_more_history_if_available();
            return Poll::Pending;
        }

        self.register_wait(runtime, &command_id);
        runtime.request_more_history_if_available();
        self.state = SignalFutureState::Waiting(command_id);
        Poll::Pending
    }

    fn poll_waiting(
        &mut self,
        runtime: &mut RuntimeContext,
        command_id: &CommandId,
    ) -> Poll<Result<T>> {
        if let Some(consumed) = runtime.take_consumed_signal(command_id, &self.signal_name)? {
            self.state = SignalFutureState::Done;
            return Poll::Ready(crate::decode_payload(&consumed.payload));
        }
        if runtime.has_recorded_signal_consumption(command_id) {
            // Recorded consumption pending payload hydration.
            runtime.request_more_history_if_available();
            return Poll::Pending;
        }
        if let Some(signal) = runtime.take_live_signal(command_id) {
            runtime
                .commit
                .consume_signals
                .push(signal.signal_id.clone());
            runtime.commit.delete_waits.push(signal_wait_id(command_id));
            runtime.commit.append_events.push(NewHistoryEvent::new(
                HistoryEventData::SignalConsumed(SignalConsumed {
                    command_id: command_id.clone(),
                    signal_id: signal.signal_id,
                    signal_name: signal.signal_name,
                    payload: signal.payload.clone(),
                    fingerprint: signal_fingerprint(self.signal_name.clone()),
                }),
            ));
            runtime.record_next_appended_ready_event_id();
            self.state = SignalFutureState::Done;
            return Poll::Ready(crate::decode_payload::<T>(&signal.payload));
        }

        runtime.request_signal(command_id, &self.signal_name, &mut self.request_slot);
        runtime.request_more_history_if_available();
        Poll::Pending
    }

    fn register_wait(&mut self, runtime: &mut RuntimeContext, command_id: &CommandId) {
        runtime.commit.upsert_waits.push(WaitRecord {
            wait_id: signal_wait_id(command_id),
            run_id: runtime.run_id.clone(),
            command_id: command_id.clone(),
            kind: WaitKind::Signal,
            key: self.signal_name.0.clone(),
            ready_at: None,
        });
        runtime.request_signal(command_id, &self.signal_name, &mut self.request_slot);
    }
}

pub(crate) fn is_terminal(data: &HistoryEventData) -> bool {
    matches!(
        data,
        HistoryEventData::WorkflowCompleted { .. }
            | HistoryEventData::WorkflowFailed { .. }
            | HistoryEventData::WorkflowCancelled { .. }
            | HistoryEventData::WorkflowContinuedAsNew { .. }
    )
}

pub(crate) fn event_payload_len(data: &HistoryEventData) -> usize {
    match data {
        HistoryEventData::WorkflowStarted { input, .. } => input.encoded_len(),
        HistoryEventData::WorkflowCompleted { result } => result.encoded_len(),
        HistoryEventData::WorkflowFailed { failure } => event_failure_len(failure),
        HistoryEventData::WorkflowCancelled { reason } => reason.len(),
        HistoryEventData::WorkflowContinuedAsNew { input } => input.encoded_len(),
        HistoryEventData::WorkflowTaskStarted => 0,
        HistoryEventData::ActivityScheduled(scheduled) => scheduled.input.encoded_len(),
        HistoryEventData::ActivityMapScheduled(scheduled) => scheduled.input_manifest.encoded_len(),
        HistoryEventData::ActivityMapCompleted(completed) => {
            completed.result_manifest.encoded_len()
        }
        HistoryEventData::ActivityMapFailed(failed) => event_failure_len(&failed.failure),
        HistoryEventData::ChildWorkflowMapScheduled(scheduled) => {
            scheduled.input_manifest.encoded_len()
                + scheduled.workflow_id_prefix.len()
                + scheduled.result_manifest_name.len()
                + scheduled.fingerprint.options_digest.len()
        }
        HistoryEventData::ChildWorkflowMapCompleted(completed) => {
            completed.result_manifest.encoded_len()
        }
        HistoryEventData::ChildWorkflowMapFailed(failed) => event_failure_len(&failed.failure),
        HistoryEventData::ActivityCompleted(completed) => completed.result.encoded_len(),
        HistoryEventData::ActivityFailed(failed) => event_failure_len(&failed.failure),
        HistoryEventData::ActivityTimedOut(timed_out) => timed_out.message.len(),
        HistoryEventData::ChildWorkflowStartRequested(requested) => {
            requested.workflow_type.name.len()
                + requested.workflow_id.0.len()
                + requested.task_queue.0.len()
                + requested.input.encoded_len()
                + requested.fingerprint.options_digest.len()
        }
        HistoryEventData::ChildWorkflowStarted(started) => {
            started.workflow_id.0.len() + started.run_id.0.len()
        }
        HistoryEventData::ChildWorkflowCompleted(completed) => completed.result.encoded_len(),
        HistoryEventData::ChildWorkflowFailed(failed) => event_failure_len(&failed.failure),
        HistoryEventData::ChildWorkflowCancelled(cancelled) => cancelled.reason.len(),
        HistoryEventData::TimerStarted(_) | HistoryEventData::TimerFired(_) => 16,
        HistoryEventData::SignalConsumed(signal) => signal.payload.encoded_len(),
        HistoryEventData::SelectWinner(winner) => winner.branches_digest.len() + 32,
        HistoryEventData::VersionMarker(marker) => marker.change_id.len() + 16,
        HistoryEventData::DeprecatedPatchMarker(marker) => marker.patch_id.len() + 16,
        HistoryEventData::SideEffectMarker(marker) => marker.key.len() + marker.value.encoded_len(),
    }
}

fn event_failure_len(failure: &crate::DurableFailure) -> usize {
    failure.error_type.len()
        + failure.message.len()
        + usize::from(failure.non_retryable)
        + failure
            .details
            .as_ref()
            .map(PayloadRef::encoded_len)
            .unwrap_or_default()
}

fn timer_wait_id(command_id: &CommandId) -> WaitId {
    WaitId::new(format!("{}:{}:timer", command_id.run_id, command_id.seq.0))
}

fn signal_wait_id(command_id: &CommandId) -> WaitId {
    WaitId::new(format!("{}:{}:signal", command_id.run_id, command_id.seq.0))
}

fn system_time_to_timestamp(value: SystemTime) -> TimestampMs {
    TimestampMs(
        i64::try_from(
            value
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis(),
        )
        .unwrap_or(i64::MAX),
    )
}

fn duration_millis_i64(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ActivityCompleted, ActivityFailed, ActivityMapCompleted, ActivityMapFailed,
        ActivityTimedOut, ChildWorkflowCancelled, ChildWorkflowCompleted, ChildWorkflowFailed,
        ChildWorkflowMapFailed, ChildWorkflowStarted, CodecId, DurableFailure, EventId,
        TimerStarted,
    };

    #[test]
    fn durable_api_inside_a_real_side_effect_closure_records_no_marker_pair() {
        // Drives the reachable hazard through the real `SideEffectFuture`
        // rather than synthesising it with a bare nested `with_context`, so a
        // later restructuring of `SideEffectFuture::poll` — running `effect()`
        // outside the borrow, or threading `&mut RuntimeContext` through the
        // way `poll_init`/`poll_waiting` do — cannot silently change the
        // property this row establishes while the test still passes.
        let mut context = workflow_context("run/side-effect-reentrancy");
        let outcome = poll_with_runtime_context::<_, ()>(&mut context, || {
            let mut effect = side_effect("make-id", || {
                futures::FutureExt::now_or_never(patched("v2"))
                    .expect("tail marker is ready")
                    .unwrap()
            });
            let mut poll_context = Context::from_waker(std::task::Waker::noop());
            let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                Pin::new(&mut effect).poll(&mut poll_context)
            }));
            let payload =
                panicked.expect_err("a durable API called from a side effect closure must panic");
            let message = panic_message(payload.as_ref());
            assert!(
                message.contains("durable APIs are not re-entrant"),
                "side effect re-entrancy must be reported as re-entrancy, found: {message}"
            );
            assert!(
                message.contains("side_effect"),
                "the message must name the reachable cause, found: {message}"
            );
            Poll::Ready(Ok(()))
        });
        assert!(matches!(outcome, Poll::Ready(Ok(()))));

        // The invariant this row exists for: no out-of-order marker pair. The
        // nested `patched` never pushed its `VersionMarker`, and the side
        // effect never reached its `SideEffectMarker`, so history stays empty
        // and replay of this side effect is not poisoned.
        assert!(
            context.commit.append_events.is_empty(),
            "a rejected re-entrant call must append nothing, found {:?}",
            context
                .commit
                .append_events
                .iter()
                .map(|event| event.data.event_type())
                .collect::<Vec<_>>()
        );
        // The side effect allocated command seq 1 before invoking the closure.
        // That allocation dies with the context because the task never commits,
        // so the burned seq is never observable in history.
        assert_eq!(context.next_command_seq, 1);
    }

    #[test]
    fn nested_durable_api_call_is_rejected_instead_of_aliasing_the_context() {
        // `side_effect` runs the user closure inside the `with_context` borrow.
        // A durable API called from that closure must fail loudly: two live
        // `&mut RuntimeContext` is aliasing UB, and the nested call would also
        // allocate the next command seq and push its marker ahead of the outer
        // command's, poisoning every future replay of that side effect.
        let mut context = workflow_context("run/nested-durable-api");
        let outcome = poll_with_runtime_context::<_, ()>(&mut context, || {
            with_context(|runtime| {
                let nested = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    with_context(|_| ());
                }));
                let payload = nested.expect_err("nested durable API call must panic");
                let message = panic_message(payload.as_ref());
                assert!(
                    message.contains("durable APIs are not re-entrant"),
                    "nested call must report re-entrancy, found: {message}"
                );
                assert!(
                    message.contains("side_effect"),
                    "re-entrancy message must name the reachable cause, found: {message}"
                );
                // The outer borrow must still be usable: rejecting the nested
                // call is what keeps it valid.
                assert_eq!(runtime.next_command_seq, 0);
            });
            Poll::Ready(Ok(()))
        });
        assert!(matches!(outcome, Poll::Ready(Ok(()))));
    }

    #[test]
    fn manifest_builders_run_caller_iterators_outside_the_context_borrow() {
        // A lazy adapter passed to a manifest builder is user code, and a
        // workflow author can plausibly call a durable API from it. The
        // builders read the codec and drop the borrow before draining the
        // iterator, so this stays a legal, deterministic call rather than
        // tripping the re-entrancy guard: the `VersionMarker` is appended
        // before the map command allocates its own seq, in record and replay
        // alike.
        let mut context = workflow_context("run/manifest-iterator");
        let outcome = poll_with_runtime_context::<_, ()>(&mut context, || {
            let manifest = activity_map_manifest((0..3_u64).map(|index| {
                // The durable call is caller code running inside the adapter,
                // which is exactly what the borrow hoist makes legal.
                let legacy = index == 0
                    && futures::FutureExt::now_or_never(patched("v2"))
                        .expect("tail marker is ready")
                        .unwrap();
                (index, legacy)
            }))
            .expect("manifest built from a lazy adapter calling a durable API");
            assert!(matches!(manifest, PayloadRef::Inline { .. }));

            let manifest = child_workflow_map_manifest((0..2_u64).map(|index| {
                let legacy = index == 0
                    && futures::FutureExt::now_or_never(patched("v3"))
                        .expect("tail marker is ready")
                        .unwrap();
                (index, legacy)
            }))
            .expect("child manifest built from a lazy adapter calling a durable API");
            assert!(matches!(manifest, PayloadRef::Inline { .. }));
            Poll::Ready(Ok(()))
        });
        assert!(matches!(outcome, Poll::Ready(Ok(()))));

        // One marker per change id, allocated in call order, appended before
        // any map command exists.
        let markers = context
            .commit
            .append_events
            .iter()
            .filter_map(|event| match &event.data {
                HistoryEventData::VersionMarker(marker) => {
                    Some((marker.change_id.clone(), marker.command_id.seq.0))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            markers,
            vec![("v2".to_owned(), 1), ("v3".to_owned(), 2)],
            "durable calls from the adapters must allocate seqs in call order"
        );
        assert_eq!(context.commit.append_events.len(), 2);
    }

    #[test]
    fn nested_activity_api_call_is_rejected_instead_of_aliasing_the_context() {
        let context = activity_context();
        let outcome = poll_with_activity_context::<_, ()>(&context, || {
            with_activity_context(|_| {
                let nested = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    with_activity_context(|_| ());
                }));
                let payload = nested.expect_err("nested activity API call must panic");
                let message = panic_message(payload.as_ref());
                assert!(
                    message.contains("activity APIs are not re-entrant"),
                    "nested call must report re-entrancy, found: {message}"
                );
            });
            Poll::Ready(Ok(()))
        });
        assert!(matches!(outcome, Poll::Ready(Ok(()))));
    }

    #[test]
    fn panicking_workflow_poll_leaves_no_dangling_context_for_the_next_task() {
        // Phase 1D wraps this poll in `catch_unwind`, so an unwind must not be
        // allowed to leave a freed `RuntimeContext` installed on this thread.
        let mut context = workflow_context("run/panicking-poll");
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            poll_with_runtime_context::<_, ()>(&mut context, || panic!("workflow poll panic"))
        }));
        assert!(panicked.is_err(), "the poll panic must propagate");
        drop(context);

        // The slot must be null rather than dangling: a durable API outside any
        // install reports "no workflow task" instead of dereferencing freed
        // memory.
        let outside = std::panic::catch_unwind(|| with_context(|_| ()));
        let payload = outside.expect_err("durable APIs outside a workflow task must panic");
        let message = panic_message(payload.as_ref());
        assert!(
            message.contains("must be polled inside a workflow task"),
            "restored slot must report a missing context, found: {message}"
        );
    }

    #[test]
    fn panicking_activity_poll_leaves_no_dangling_context_for_the_next_task() {
        let context = activity_context();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            poll_with_activity_context::<_, ()>(&context, || panic!("activity poll panic"))
        }));
        assert!(panicked.is_err(), "the poll panic must propagate");
        drop(context);

        let outside = std::panic::catch_unwind(|| with_activity_context(|_| ()));
        let payload = outside.expect_err("activity APIs outside an activity task must panic");
        let message = panic_message(payload.as_ref());
        assert!(
            message.contains("must be polled inside an activity task"),
            "restored slot must report a missing context, found: {message}"
        );
    }

    #[test]
    fn context_installs_restore_their_slot_on_normal_and_unwinding_paths() {
        for unwinds in [false, true] {
            assert_workflow_poll_restores_slot(unwinds);
            assert_workflow_borrow_restores_slot(unwinds);
            assert_activity_poll_restores_slot(unwinds);
            assert_activity_borrow_restores_slot(unwinds);
        }
    }

    fn assert_workflow_poll_restores_slot(unwinds: bool) {
        assert!(
            current_workflow_context().is_null(),
            "workflow slot must start clear"
        );
        let mut context = workflow_context("run/workflow-poll-restore");
        let installed = std::ptr::from_mut(&mut context).addr();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            poll_with_runtime_context::<_, ()>(&mut context, || {
                assert_eq!(
                    current_workflow_context().addr(),
                    installed,
                    "poll must install the context"
                );
                if unwinds {
                    panic!("workflow poll panic");
                }
                Poll::Ready(Ok(()))
            })
        }));
        assert_eq!(outcome.is_err(), unwinds);
        assert!(
            current_workflow_context().is_null(),
            "poll must restore the slot (unwinds={unwinds})"
        );
    }

    fn assert_workflow_borrow_restores_slot(unwinds: bool) {
        let mut context = workflow_context("run/workflow-borrow-restore");
        let installed = std::ptr::from_mut(&mut context).addr();
        let outcome = poll_with_runtime_context::<_, ()>(&mut context, || {
            let borrow = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                with_context(|_| {
                    assert_eq!(
                        current_workflow_context().addr(),
                        BORROWED_CONTEXT_ADDR,
                        "the context pointer must be out of the slot while a durable API holds it"
                    );
                    if unwinds {
                        panic!("durable api panic");
                    }
                });
            }));
            assert_eq!(borrow.is_err(), unwinds);
            assert_eq!(
                current_workflow_context().addr(),
                installed,
                "the borrow guard must restore the context pointer (unwinds={unwinds})"
            );
            Poll::Ready(Ok(()))
        });
        assert!(matches!(outcome, Poll::Ready(Ok(()))));
        assert!(
            current_workflow_context().is_null(),
            "poll must restore the slot (unwinds={unwinds})"
        );
    }

    fn assert_activity_poll_restores_slot(unwinds: bool) {
        assert!(
            current_activity_context().is_null(),
            "activity slot must start clear"
        );
        let context = activity_context();
        let installed = std::ptr::from_ref(&context).addr();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            poll_with_activity_context::<_, ()>(&context, || {
                assert_eq!(
                    current_activity_context().addr(),
                    installed,
                    "poll must install the activity context"
                );
                if unwinds {
                    panic!("activity poll panic");
                }
                Poll::Ready(Ok(()))
            })
        }));
        assert_eq!(outcome.is_err(), unwinds);
        assert!(
            current_activity_context().is_null(),
            "poll must restore the slot (unwinds={unwinds})"
        );
    }

    fn assert_activity_borrow_restores_slot(unwinds: bool) {
        let context = activity_context();
        let installed = std::ptr::from_ref(&context).addr();
        let outcome = poll_with_activity_context::<_, ()>(&context, || {
            let borrow = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                with_activity_context(|_| {
                    assert_eq!(
                        current_activity_context().addr(),
                        BORROWED_CONTEXT_ADDR,
                        "the context pointer must be out of the slot while an activity API holds it"
                    );
                    if unwinds {
                        panic!("activity api panic");
                    }
                });
            }));
            assert_eq!(borrow.is_err(), unwinds);
            assert_eq!(
                current_activity_context().addr(),
                installed,
                "the borrow guard must restore the context pointer (unwinds={unwinds})"
            );
            Poll::Ready(Ok(()))
        });
        assert!(matches!(outcome, Poll::Ready(Ok(()))));
        assert!(
            current_activity_context().is_null(),
            "poll must restore the slot (unwinds={unwinds})"
        );
    }

    fn current_workflow_context() -> *mut RuntimeContext {
        CURRENT_CONTEXT.with(|slot| slot.get())
    }

    fn current_activity_context() -> *const ActivityRuntimeContext {
        CURRENT_ACTIVITY_CONTEXT.with(|slot| slot.get())
    }

    fn workflow_context(run_id: &str) -> RuntimeContext {
        runtime_with_history(RunId::new(run_id), Vec::new())
    }

    #[test]
    fn repeated_cancellations_keep_first_occurrence_order_and_full_identity() {
        let mut runtime = workflow_context("run/cancel");
        let mut ids: Vec<_> = (0..64).map(|_| runtime.next_command_id()).collect();
        // A foreign command must still reach the provider's ownership check.
        ids.push(command_id(&RunId::new("other"), 1));
        let mut expected = Vec::new();
        for step in 0..3 * ids.len() {
            let id = &ids[(step * 17) % ids.len()];
            if !expected.contains(id) {
                expected.push(id.clone());
            }
            runtime.cancel_command(id.clone());
        }
        assert_eq!(runtime.into_commit().0.cancel_commands, expected);
    }

    #[test]
    fn signal_requests_follow_poll_order_across_withdrawal_and_repoll() {
        let mut runtime = workflow_context("run/order");
        let ids: Vec<_> = (0..24).map(|_| runtime.next_command_id()).collect();
        let mut slots = [0; 24];
        let name = SignalName::new("same");
        // Poll order can differ from command order. Compare the batch to
        // the simple ordered model across repeated polls and withdrawals.
        let mut expected = Vec::new();
        for round in 0..4 {
            for step in 0..48 {
                let index = (step * 13 + round * 5) % ids.len();
                let id = &ids[index];
                if (step + round) % 5 == 0 {
                    runtime.abandon_live_signal(id, slots[index]);
                    expected.retain(|seq| *seq != id.seq);
                } else {
                    runtime.request_signal(id, &name, &mut slots[index]);
                    if !expected.contains(&id.seq) {
                        expected.push(id.seq);
                    }
                }
            }
            let batch = runtime.take_signal_requests();
            assert_eq!(
                batch.iter().map(|r| r.command_seq).collect::<Vec<_>>(),
                expected,
            );
            assert!(runtime.take_signal_requests().is_empty());
            expected.clear();
        }
    }

    #[test]
    fn signal_delivery_stays_reserved_through_hydration_and_consumption() {
        let mut runtime = workflow_context("run/reserve");
        let first = runtime.next_command_id();
        let second = runtime.next_command_id();
        let inline = payload(&17_u64);
        let record = SignalInboxRecordForRuntime {
            signal_id: SignalId::new("id"),
            signal_name: SignalName::new("gate"),
            payload: inline.to_blob_ref("test://gate".to_owned()).unwrap(),
        };
        assert!(runtime.fulfill_signal_request(first.seq, Some(record.clone())));
        assert!(runtime.take_live_signal(&first).is_none());
        assert!(!runtime.fulfill_signal_request(second.seq, Some(record.clone())));
        let hydration = runtime.take_payload_hydration_requests().pop().unwrap();
        runtime
            .fulfill_payload_hydration(hydration, inline)
            .unwrap();
        // A select loser gives up its reservation. A consumed delivery
        // remains unavailable even if the waiter is later withdrawn.
        runtime.abandon_live_signal(&first, 0);
        assert!(runtime.fulfill_signal_request(second.seq, Some(record.clone())));
        assert!(matches!(
            signal::<u64>("gate").poll_waiting(&mut runtime, &second),
            Poll::Ready(Ok(17))
        ));
        runtime.abandon_live_signal(&second, 0);
        assert!(!runtime.fulfill_signal_request(first.seq, Some(record)));
        assert_eq!(runtime.commit.consume_signals, [SignalId::new("id")]);
    }

    fn activity_context() -> ActivityRuntimeContext {
        ActivityRuntimeContext::new(|| {
            Box::pin(std::future::ready(Ok(
                crate::ActivityHeartbeatOutcome::Recorded,
            )))
        })
    }

    fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
        if let Some(message) = payload.downcast_ref::<&'static str>() {
            (*message).to_owned()
        } else if let Some(message) = payload.downcast_ref::<String>() {
            message.clone()
        } else {
            "<non-string panic payload>".to_owned()
        }
    }

    #[test]
    fn indexed_ready_events_are_skipped_when_consumed_before_the_replay_cursor() {
        assert_indexed_ready_event_skips(
            "activity_completed",
            |command_id| {
                HistoryEventData::ActivityCompleted(ActivityCompleted {
                    command_id,
                    result: payload(&22_u64),
                })
            },
            |runtime, command_id| runtime.take_completion(command_id).is_some(),
        );
        assert_indexed_ready_event_skips(
            "activity_failed",
            |command_id| {
                HistoryEventData::ActivityFailed(ActivityFailed {
                    command_id,
                    failure: failure("boom"),
                })
            },
            |runtime, command_id| runtime.take_failure(command_id).is_some(),
        );
        assert_indexed_ready_event_skips(
            "activity_timed_out",
            |command_id| {
                HistoryEventData::ActivityTimedOut(ActivityTimedOut {
                    command_id,
                    message: "timeout".to_owned(),
                })
            },
            |runtime, command_id| runtime.take_failure(command_id).is_some(),
        );
        assert_indexed_ready_event_skips(
            "activity_map_completed",
            |command_id| {
                HistoryEventData::ActivityMapCompleted(ActivityMapCompleted {
                    command_id,
                    result_manifest: payload(&"map-result"),
                    item_count: 2,
                    success_count: 2,
                    failure_count: 0,
                })
            },
            |runtime, command_id| {
                take_after_hydration(runtime, |runtime| runtime.take_map_completion(command_id))
                    .is_some()
            },
        );
        assert_indexed_ready_event_skips(
            "activity_map_failed",
            |command_id| {
                HistoryEventData::ActivityMapFailed(ActivityMapFailed {
                    command_id,
                    failure: failure("map failed"),
                })
            },
            |runtime, command_id| runtime.take_map_failure(command_id).is_some(),
        );
        assert_indexed_ready_event_skips(
            "child_workflow_started",
            |command_id| {
                HistoryEventData::ChildWorkflowStarted(ChildWorkflowStarted {
                    command_id,
                    workflow_id: WorkflowId::new("wf/child"),
                    run_id: RunId::new("run/child"),
                })
            },
            |runtime, command_id| runtime.take_child_started(command_id).is_some(),
        );
        assert_indexed_ready_event_skips(
            "child_workflow_completed",
            |command_id| {
                HistoryEventData::ChildWorkflowCompleted(ChildWorkflowCompleted {
                    command_id,
                    result: payload(&44_u64),
                })
            },
            |runtime, command_id| runtime.take_child_completion(command_id).is_some(),
        );
        assert_indexed_ready_event_skips(
            "child_workflow_failed",
            |command_id| {
                HistoryEventData::ChildWorkflowFailed(ChildWorkflowFailed {
                    command_id,
                    failure: failure("child failed"),
                })
            },
            |runtime, command_id| runtime.take_child_failure(command_id).is_some(),
        );
        assert_indexed_ready_event_skips(
            "child_workflow_cancelled",
            |command_id| {
                HistoryEventData::ChildWorkflowCancelled(ChildWorkflowCancelled {
                    command_id,
                    reason: "cancelled".to_owned(),
                })
            },
            |runtime, command_id| runtime.take_child_cancellation(command_id).is_some(),
        );
        assert_indexed_ready_event_skips(
            "timer_fired",
            |command_id| {
                HistoryEventData::TimerFired(TimerFired {
                    command_id,
                    fired_at: TimestampMs(10),
                })
            },
            |runtime, command_id| runtime.take_timer(command_id).is_some(),
        );
        assert_indexed_ready_event_skips(
            "signal_consumed",
            |command_id| {
                HistoryEventData::SignalConsumed(SignalConsumed {
                    command_id,
                    signal_id: SignalId::new("signal/1"),
                    signal_name: SignalName::new("ready"),
                    payload: payload(&"ready"),
                    fingerprint: signal_fingerprint(SignalName::new("ready")),
                })
            },
            |runtime, command_id| {
                runtime
                    .take_consumed_signal(command_id, &SignalName::new("ready"))
                    .unwrap()
                    .is_some()
            },
        );
    }

    #[test]
    fn peek_replay_command_event_skips_unconsumed_ready_events_without_consuming_them() {
        // An unconsumed ready event at the cursor head must not block command
        // matching: the peek skips it, it stays claimable through the index
        // exactly once, and the following command event is returned.
        let run_id = RunId::new("run/skip-unconsumed");
        let completion_command_id = command_id(&run_id, 1);
        let timer_command_id = command_id(&run_id, 2);
        let mut runtime = runtime_with_history(
            run_id,
            vec![
                event(
                    1,
                    HistoryEventData::ActivityCompleted(ActivityCompleted {
                        command_id: completion_command_id.clone(),
                        result: payload(&11_u64),
                    }),
                ),
                event(
                    2,
                    HistoryEventData::TimerStarted(TimerStarted {
                        command_id: timer_command_id,
                        fire_at: TimestampMs(10),
                        fingerprint: timer_fingerprint("sleep", TimestampMs(10)),
                    }),
                ),
            ],
        );

        let next = runtime
            .peek_replay_command_event()
            .expect("command event past the unconsumed completion");
        assert!(matches!(next.data, HistoryEventData::TimerStarted(_)));
        assert_eq!(next.event_id, EventId(2));

        assert!(
            runtime.take_completion(&completion_command_id).is_some(),
            "skipped completion must remain claimable through the index"
        );
        assert!(
            runtime.take_completion(&completion_command_id).is_none(),
            "skipped completion must be consumable exactly once"
        );
    }

    #[test]
    fn appended_child_workflow_map_terminals_are_indexed_for_out_of_order_replay() {
        // A child-workflow-map terminal that streams in a later recovery chunk must be
        // indexed by `append_replay_events`, not only by `new()`. Otherwise the indexed
        // lookup path misses a completion/failure that arrives out of order relative to
        // the blocked command. These cases fail if append-time child-map indexing regresses.
        assert_appended_indexed_event_skips(
            "child_workflow_map_completed",
            |command_id| {
                HistoryEventData::ChildWorkflowMapCompleted(ChildWorkflowMapCompleted {
                    command_id,
                    result_manifest: payload(&"child-map-result"),
                    item_count: 2,
                    success_count: 2,
                    failure_count: 0,
                    cancellation_count: 0,
                })
            },
            |runtime, command_id| {
                take_after_hydration(runtime, |runtime| {
                    runtime.take_child_map_completion(command_id)
                })
                .is_some()
            },
        );
        assert_appended_indexed_event_skips(
            "child_workflow_map_failed",
            |command_id| {
                HistoryEventData::ChildWorkflowMapFailed(ChildWorkflowMapFailed {
                    command_id,
                    failure: failure("child map failed"),
                })
            },
            |runtime, command_id| runtime.take_child_map_failure(command_id).is_some(),
        );
    }

    // Mirrors `assert_indexed_ready_event_skips` but introduces the indexed terminal via
    // a second appended chunk rather than the initial `new()` history, exercising the
    // append-time indexing path specifically.
    fn assert_appended_indexed_event_skips(
        case_name: &str,
        indexed_event: impl FnOnce(CommandId) -> HistoryEventData,
        consume_indexed: impl FnOnce(&mut RuntimeContext, &CommandId) -> bool,
    ) {
        let run_id = RunId::new(format!("run/append-{case_name}"));
        let first_command_id = command_id(&run_id, 1);
        let indexed_command_id = command_id(&run_id, 2);
        let after_skipped_command_id = command_id(&run_id, 3);
        let first_event = HistoryEventData::ActivityCompleted(ActivityCompleted {
            command_id: first_command_id.clone(),
            result: payload(&11_u64),
        });
        let after_skipped = HistoryEventData::TimerStarted(TimerStarted {
            command_id: after_skipped_command_id,
            fire_at: TimestampMs(10),
            fingerprint: timer_fingerprint("sleep", TimestampMs(10)),
        });
        // First chunk only holds the in-cursor event; the child-map terminal and the
        // following command stream in via a later chunk.
        let mut runtime = RuntimeContext::new(
            run_id,
            TaskQueue::new("workflows"),
            TaskQueue::new("activities"),
            CodecId::MessagePack,
            TimestampMs(0),
            vec![event(1, first_event)],
            ActivityOptions::default(),
            0,
            EventId(1),
            EventId(3),
            ReadyEventIndexes::default(),
        );
        runtime.append_replay_events(
            vec![
                event(2, indexed_event(indexed_command_id.clone())),
                event(3, after_skipped),
            ],
            EventId(3),
        );

        assert!(
            consume_indexed(&mut runtime, &indexed_command_id),
            "{case_name} appended terminal should be consumable via the index before the cursor reaches it"
        );
        assert!(
            runtime.take_completion(&first_command_id).is_some(),
            "{case_name} should still consume the in-cursor event"
        );
        let next = runtime
            .peek_replay_command_event()
            .unwrap_or_else(|| panic!("{case_name} should skip the consumed indexed event"));
        assert!(
            matches!(next.data, HistoryEventData::TimerStarted(_)),
            "{case_name} should continue at the next unconsumed event, found {:?}",
            next.event_type()
        );
        assert_eq!(next.event_id, EventId(3));
    }

    // Mirrors the worker's hydration round trip for manifest takes: the first
    // take registers a hydration request (an inline manifest root may still
    // hold blob-backed pages), the worker fulfills it, and the retry take
    // consumes the event.
    fn take_after_hydration<T>(
        runtime: &mut RuntimeContext,
        mut take: impl FnMut(&mut RuntimeContext) -> Option<T>,
    ) -> Option<T> {
        if let Some(value) = take(runtime) {
            return Some(value);
        }
        let requests = runtime.take_payload_hydration_requests();
        if requests.is_empty() {
            return None;
        }
        for request in requests {
            let payload = request.payload.clone();
            runtime
                .fulfill_payload_hydration(request, payload)
                .expect("inline manifest hydration fulfillment");
        }
        take(runtime)
    }

    fn assert_indexed_ready_event_skips(
        case_name: &str,
        indexed_event: impl FnOnce(CommandId) -> HistoryEventData,
        consume_indexed: impl FnOnce(&mut RuntimeContext, &CommandId) -> bool,
    ) {
        let run_id = RunId::new(format!("run/{case_name}"));
        let first_command_id = command_id(&run_id, 1);
        let indexed_command_id = command_id(&run_id, 2);
        let after_skipped_command_id = command_id(&run_id, 3);
        let first_event = HistoryEventData::ActivityCompleted(ActivityCompleted {
            command_id: first_command_id.clone(),
            result: payload(&11_u64),
        });
        let after_skipped = HistoryEventData::TimerStarted(TimerStarted {
            command_id: after_skipped_command_id,
            fire_at: TimestampMs(10),
            fingerprint: timer_fingerprint("sleep", TimestampMs(10)),
        });
        let mut runtime = runtime_with_history(
            run_id,
            vec![
                event(1, first_event),
                event(2, indexed_event(indexed_command_id.clone())),
                event(3, after_skipped),
            ],
        );

        assert!(
            consume_indexed(&mut runtime, &indexed_command_id),
            "{case_name} indexed event should be consumable before the cursor reaches it"
        );
        assert!(
            runtime.take_completion(&first_command_id).is_some(),
            "{case_name} should still consume the in-cursor event"
        );

        let next = runtime
            .peek_replay_command_event()
            .unwrap_or_else(|| panic!("{case_name} should skip the consumed indexed event"));
        assert!(
            matches!(next.data, HistoryEventData::TimerStarted(_)),
            "{case_name} should skip consumed ready event and continue at the next unconsumed event, found {:?}",
            next.event_type()
        );
        assert_eq!(next.event_id, EventId(3));
    }

    /// The worker's `activity_task_queue` decides which queue an unqueued
    /// `call_activity!` is *scheduled onto*, and must not decide what its
    /// command fingerprint *is*.
    ///
    /// Folding the fallback into `options_digest` made a command's identity
    /// readable from the configuration of whichever worker happened to
    /// schedule it: two workflow workers with different activity queues
    /// fingerprinted the same call differently, so a run scheduled by one
    /// failed its next replay on the other with `nondeterministic replay:
    /// activity command fingerprint changed for command N`.
    ///
    /// The third assertion is the compatibility bound, and it is narrower than
    /// a retraction — on Rust this **is** a breaking change, recorded in
    /// `README.md`'s `## Upgrading` section. What it pins is that the narrowed
    /// digest is byte-identical to the one an explicit `"default"` produces,
    /// which is what a *default-configured* 0.2.0 or 0.2.1 worker recorded for
    /// an unqueued activity. Those deployments are unaffected; every other
    /// worker queue moves.
    #[test]
    fn an_unqueued_activity_fingerprints_the_same_on_workers_with_different_activity_queues() {
        let on_queue_a = runtime_with_worker_activity_queue("queue-a");
        let on_queue_b = runtime_with_worker_activity_queue("queue-b");
        let unqueued = ActivityOptions::new();

        // The resolution still happens. An unqueued activity is scheduled onto
        // the queue its own worker claims from, which is why the fallback
        // exists at all.
        let scheduled_a = on_queue_a
            .merged_activity_options(unqueued.clone())
            .with_task_queue_fallback(on_queue_a.worker_activity_task_queue.clone());
        let scheduled_b = on_queue_b
            .merged_activity_options(unqueued.clone())
            .with_task_queue_fallback(on_queue_b.worker_activity_task_queue.clone());
        assert_eq!(scheduled_a.task_queue, Some(TaskQueue::new("queue-a")));
        assert_eq!(scheduled_b.task_queue, Some(TaskQueue::new("queue-b")));

        let digest = |runtime: &RuntimeContext, overrides: ActivityOptions| {
            runtime
                .activity_fingerprint_options(&runtime.merged_activity_options(overrides))
                .digest()
                .expect("activity options digest")
        };
        let fingerprint_a = digest(&on_queue_a, unqueued.clone());
        let fingerprint_b = digest(&on_queue_b, unqueued.clone());
        assert_eq!(
            fingerprint_a, fingerprint_b,
            "an unqueued activity's fingerprint must not depend on the scheduling worker's queue"
        );
        assert_eq!(
            fingerprint_a,
            digest(&on_queue_a, ActivityOptions::new().task_queue("default")),
            "the narrowed digest must equal the one already-recorded unqueued activities carry"
        );

        // The counterweight: an explicitly named queue is still part of the
        // command's identity, so this narrowing cannot be read as "the task
        // queue left the fingerprint".
        assert_ne!(
            fingerprint_a,
            digest(&on_queue_a, ActivityOptions::new().task_queue("queue-a")),
            "an explicitly named queue must still change the fingerprint"
        );
    }

    #[test]
    fn legacy_options_match_only_the_original_command() {
        let id = RunId::new("legacy");
        let options = ActivityOptions::new()
            .task_queue("echo")
            .retry(crate::RetryPolicy::none());
        let old = options.legacy_digest().unwrap();
        assert_ne!(options.digest().unwrap(), old);
        let scheduled = ActivityScheduled {
            command_id: command_id(&id, 1),
            activity_name: crate::ActivityName::new("echo"),
            task_queue: TaskQueue::new("echo"),
            retry_policy: crate::RetryPolicy::none(),
            start_to_close_timeout: None,
            heartbeat_timeout: None,
            input: payload(&1),
            fingerprint: activity_fingerprint(
                crate::ActivityName::new("echo"),
                "input".into(),
                old.clone(),
            ),
        };
        let mut runtime = runtime_with_history(
            id,
            vec![event(1, HistoryEventData::ActivityScheduled(scheduled))],
        );
        assert_eq!(
            runtime
                .activity_options_digest(CommandEventKind::Activity, &options)
                .unwrap(),
            old
        );
        for changed in [
            options.clone().task_queue("other"),
            options.clone().timeout(Duration::from_millis(1)),
            options.retry(crate::RetryPolicy::exponential()),
        ] {
            assert_ne!(
                runtime
                    .activity_options_digest(CommandEventKind::Activity, &changed)
                    .unwrap(),
                old
            );
        }
    }

    fn runtime_with_worker_activity_queue(activity_queue: &str) -> RuntimeContext {
        RuntimeContext::new(
            RunId::new("run/activity-fingerprint"),
            TaskQueue::new("workflows"),
            TaskQueue::new(activity_queue),
            CodecId::MessagePack,
            TimestampMs(0),
            Vec::new(),
            ActivityOptions::default(),
            0,
            EventId(1),
            EventId(1),
            ReadyEventIndexes::default(),
        )
    }

    fn runtime_with_history(run_id: RunId, events: Vec<HistoryEvent>) -> RuntimeContext {
        RuntimeContext::new(
            run_id,
            TaskQueue::new("workflows"),
            TaskQueue::new("activities"),
            CodecId::MessagePack,
            TimestampMs(0),
            events,
            ActivityOptions::default(),
            0,
            EventId(3),
            EventId(3),
            ReadyEventIndexes::default(),
        )
    }

    fn event(event_id: u64, data: HistoryEventData) -> HistoryEvent {
        HistoryEvent {
            event_id: EventId(event_id),
            data,
        }
    }

    fn payload<T: serde::Serialize + ?Sized>(value: &T) -> PayloadRef {
        crate::encode_payload(value).expect("test payload should encode")
    }

    fn failure(message: &str) -> DurableFailure {
        DurableFailure::new("tests.failure", message)
    }
}
