# Plan: Replay-First Durable Rust Runtime

The new foundation should be:

```text
Normal Rust workflow function
        ↓
Durable APIs append commands and facts
        ↓
History is streamed during recovery
        ↓
Workflow locals are reconstructed by replay
        ↓
Live workflow future stays cached in memory
        ↓
No macro-lowered continuation frames
```

This gets you Temporal-style ergonomics without asking a proc macro to serialize arbitrary Rust locals. Temporal’s own model is based on deterministic workflow code, replay, workflow-safe alternatives for time/concurrency, and history markers for versioning; the Go SDK docs explicitly describe workflows as procedural coordination code whose state is recreated on another worker, with restrictions such as deterministic execution, using SDK time/sleep/select equivalents, and avoiding randomized map iteration. ([Go Packages][1])

The durability posture is append-first: keep the happy-path persistence path append-only so durable commits are cheap and backend implementations can optimize around their native log/write model. The deliberate execution-state choice is that this runtime should keep the live workflow future cached on a worker while the workflow is running, and only reconstruct locals by replay after worker loss, cache eviction, or explicit recovery. Recovery from durable storage happens on cache miss or failure, not at every wait boundary.

The core accepted tradeoff becomes:

```text
Recovery memory: bounded
DB row size: bounded
Payload materialization: bounded/lazy
DX: high
Recovery time: grows with replay distance
```

That is a good trade.

---

# 1. New Architecture

## 1.1 Core components

```text
Workflow history
  Append-only replay facts and command events.
  Segmented and streamed.
  Required for recovery.

Active wait indexes
  Operational indexes for timers, signals, activities, children, cancellation.
  Used to wake workflows without scanning history.

Workflow cache
  In-memory pinned Rust futures.
  Used for fast steady-state progress.
  Kept until terminal state when possible.
  Droppable under cache pressure, worker shutdown, or recovery.

Payload store
  Inline small payloads.
  Offload large inputs/results/signals/query state to blob storage.
  Hidden behind provider-owned PayloadRef handling.

Query projection store
  Latest committed query/read-model payload.
  Queries do not require replay.

Audit log
  Optional/debuggable.
  Not necessarily the same as replay history.
```

The replay history is authoritative. The in-memory workflow future is only a cache, but it is an important performance cache: a running workflow should normally stay alive on the worker until it completes, fails, or is cancelled.

## 1.2 What is normative, and what is language-local

Durust has two implementations, Rust and TypeScript, and this specification is
the contract between them. Exactly two things in it are normative.

1. **The committed history.** Every field of the workflow task commit in §8.2:
   the events it appends and their order; their command sequence numbers,
   fingerprints, and payload encoding; the waits it upserts and deletes; the
   activities, activity maps, child workflow maps, and child workflows it
   schedules; the signals it consumes; the commands it cancels; the query
   projection it publishes; and its visibility patch. Given the same workflow
   program, the same input history, the same live signals, and the same
   deterministic clock, both runtimes must produce the same commit. Where one
   runtime has no representation for a field §8.2 lists, that absence is a gap
   in that runtime, not a narrowing of this list.
2. **The provider contract.** Section 8's backend surface: the operations, their
   arguments, their outcomes, their atomicity, and the durable state each one is
   obliged to leave behind.

Everything else is *language-local mechanism*: how a runtime schedules the
workflow's own code, where it holds the workflow's locals between tasks, how it
represents a suspended durable call, and how it installs the workflow context.
Rust polls futures; TypeScript keeps a promise chain alive. Section 4.2 records
that divergence concretely. Neither implementation is obliged to imitate the
other's mechanism, and neither may be changed to imitate it if doing so would
change a commit.

**The boundary is drawn by observability, not by module.** A difference is
language-local only if it cannot be observed in the committed history or in the
provider contract — neither in what a commit contains, nor in *whether it
happens at all*. If it reaches either — a different event, a different order, a
different fingerprint, a different wait, a different scheduled task, a different
consumed signal, a different durable row, or the same rows never written — it is
normative, and the divergence is a defect no matter which layer produced it.
Three corollaries, each of which has been got wrong at least once:

- **Living inside the execution machinery does not make a behavior local.** The
  execution machinery is where commits are produced. "It is only how we run the
  workflow" is not an argument; the question is whether the commit moves, **or
  stops happening**. A change that leaves every commit it produces byte-identical
  while producing fewer of them has not passed this test.
- **Being a performance or memory change does not make a behavior local.** A
  change that bounds replay memory is language-local exactly as long as the
  commits it produces stay byte-identical to the unbounded one's, and it stops
  being language-local the moment they do not.
- **Being configuration does not make a behavior local.** A worker option may
  change *when* durable work happens — its cadence, its batching. It may not
  change *whether* durable work that some component is obliged to perform
  happens at all. An opt-out is legitimate only when three things hold at once:
  this specification names another component as the owner of **that specific
  obligation** — not merely mentions a component that performs some adjacent
  mechanism, and not a component whose scope this specification defines
  narrowly elsewhere; the option's **safe state is its default**, so a
  deployment that never reads this section still discharges the obligation; and
  the option reaches only the work that other owner takes on, not whatever
  happens to sit beside it in the same
  loop. Section 11 is the model on all three counts — a timer service owns due
  timers, a worker "may also scan for due timers, **and by default it does**",
  and the opt-out covers the timer and activity-deadline scan and nothing
  adjacent. An option whose legitimacy rests on a deployment fact this
  specification does not state, and that the library cannot check, is a defect
  in the option rather than an exercise of this section.

**No divergence is specified.** The rule above makes a commit difference a
defect, and the two that this section once carried as tracked exceptions have
converged: a workflow-code fault (§4.2) and a durable API reached from the
workflow output's conversion (§16) fail the task without committing in both
runtimes, so the same program leaves both runtimes with the same open run.
`PARITY.md` §3 records the convergence and the tests that pin it.

This list may not grow by paragraph. An entry requires an explicit recorded
decision — the same bar as a breaking history-format change — stating what
diverges, which runtime is expected to move, and why convergence was rejected for
now. Text added here without that decision is not a carve-out; it is an
undocumented defect.

This section grants no permission to skip durable work, to drop a durable
obligation, to weaken a guarantee that a caller can observe, or to let the two
runtimes settle on different committed histories for the same program. It states
only that the *mechanism* of execution is unspecified. Nothing here may be cited
as authority for a behavioral change; a behavioral change needs its own
justification and its own test in both runtimes.

`PARITY.md` records, for each cross-cutting invariant, the named test in each
language that proves it, names the invariants proved in only one language, and
lists the divergences the host languages force.

---

# 2. Public DX Target

The user writes normal-looking async Rust:

```rust
#[durust::workflow(name = "order", version = 1, query_state = OrderView)]
pub async fn order(input: OrderInput) -> durust::Result<OrderOutput> {
    let mut view = OrderView::new(&input);
    durust::publish(&view)?;

    let quote = durust::call_activity!(price_quote(QuoteInput {
        sku: input.sku.clone(),
        qty: input.qty,
    }))
    .retry(RetryPolicy::exponential().max_attempts(5))
    .await?;

    view.status = OrderStatus::Quoted;
    view.quote = Some(quote.summary());
    durust::publish(&view)?;

    let approval = durust::select! {
        approval = durust::signal::<Approval>("approved") => approval?,
        _ = durust::sleep_until(input.deadline) => {
            return Err(durust::Error::timeout("approval timed out"));
        }
    };

    let payment = durust::call_activity!(charge_card(ChargeInput {
        order_id: input.order_id.clone(),
        amount: quote.total,
        approval_id: approval.id.clone(),
    }))
    .idempotency_key(("charge", &input.order_id))
    .await?;

    let child = durust::child!(ship_order(ShipInput {
        order_id: input.order_id.clone(),
        payment_id: payment.id.clone(),
    }))
    .workflow_id(format!("ship/{}", input.order_id))
    .spawn()
    .await?;

    let shipment = child.result().await?;

    Ok(OrderOutput {
        order_id: input.order_id,
        payment_id: payment.id,
        shipment_id: shipment.id,
    })
}
```

No `WorkflowCtx` parameter is required. Durable APIs use task-local workflow context internally.

Workflow and activity handlers must take exactly one named input struct. Scalar
root inputs, tuple inputs, collection root inputs, references, and `()` are not
valid handler inputs. Use explicit request objects even for no-input handlers:

```rust
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct NoInput {}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ChargeInput {
    pub order_id: String,
    pub amount_cents: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_scope: Option<String>,
}
```

Durust enforces the single named input shape. Field-level backward
compatibility, defaulting, and semantic versioning of those input types remain
the application developer's responsibility.

The `#[workflow]` macro should **not** lower the function into continuation frames. It should only generate:

```text
workflow registration
typed workflow stub
input/output metadata
workflow name/version metadata
durable manifest metadata
determinism lint scanning
```

## 2.1 Durable type identity

Workflow and activity identity must be stable and collision-resistant.

```rust
pub struct WorkflowType {
    pub name: DurableName,
    pub version: u32,
}

pub struct ActivityType {
    pub name: DurableName,
}
```

Durable names are what get stored in history, tasks, indexes, and child-start requests. They are not Rust symbol names.

Recommended production style is an explicit durable name:

```rust
#[durust::workflow(name = "orders.order", version = 1)]
pub async fn order(input: OrderInput) -> durust::Result<OrderOutput> {
    // ...
}

#[durust::activity(name = "payments.charge-card")]
pub async fn charge_card(input: ChargeInput) -> durust::Result<ChargeOutput> {
    // ...
}
```

If `name` is omitted, the macro may derive a default from the fully qualified Rust path:

```text
{cargo_package_name}::{module_path}::{function_name}
```

For example:

```text
order_service::workflows::checkout::order
order_service::workflows::returns::order
```

Those two functions have the same Rust function name, but different durable names because the module path is included.

Default names are convenient for tests and examples, but explicit names are safer for shipped workflows because Rust module refactors would otherwise change the durable identity. Strict mode may require explicit names for workflows and activities.

Collision rules:

```text
workflow registry key = namespace + workflow_name + workflow_version
activity registry key = namespace + activity_name
two handlers with the same registry key on one worker are an error
two generated registrations with the same registry key in one binary are an error when detectable
same function name in different modules is allowed when durable names differ
same durable name for different code is not allowed without an explicit versioning plan
```

The macro should also record the Rust source path as diagnostic metadata:

```text
rust_path = {cargo_package_name}::{module_path}::{function_name}
```

`rust_path` is for logs, errors, and debugging. Replay and provider matching must use only the durable workflow/activity identity.

## 2.2 Durable manifest

The macros should emit current workflow/activity metadata, and a CLI should manage a checked-in durable manifest baseline:

```text
durable.manifest.json
```

The manifest records every workflow and activity exported by the crate:

```json
{
  "workflows": [
    {
      "name": "orders.order",
      "version": 1,
      "rustPath": "order_service::workflows::checkout::order",
      "inputType": "order_service::types::OrderInput",
      "outputType": "order_service::types::OrderOutput",
      "inputTypeNameHash": "sha256:...",
      "outputTypeNameHash": "sha256:..."
    }
  ],
  "activities": [
    {
      "name": "payments.charge-card",
      "rustPath": "order_service::activities::payments::charge_card",
      "inputType": "order_service::types::ChargeInput",
      "outputType": "order_service::types::ChargeOutput",
      "inputTypeNameHash": "sha256:...",
      "outputTypeNameHash": "sha256:..."
    }
  ]
}
```

The `*TypeNameHash` fields are SHA-256 fingerprints of the Rust type names.
They detect type-identity changes (a handler switching to a different
input/output type), not structural changes: fields added, removed, or retyped
inside the same-named type do not change the hash. Structural evolution is
governed by the Serde guidance and version markers, not the manifest.

The `#[workflow]` and `#[activity]` macros submit linked handler metadata into
Durust's manifest inventory. A binary or test harness that links the handlers can
call `durust::exported_manifest()` to materialize the current metadata, then
write it with `durust::write_manifest(...)`. This keeps metadata generation tied
to compiled handler code while leaving manifest review and CI failure policy to
the explicit cargo helper.

CLI:

```text
cargo durable manifest normalize
cargo durable manifest check
cargo durable manifest diff
cargo durable manifest accept
```

`manifest normalize` re-serializes the `--current` manifest to `--output` in
canonical form; it does not regenerate metadata (that requires a binary that
links the handlers).

Normal local compilation should not fail just because the manifest changed. If a checked-in manifest exists, the macro/build integration may emit warnings for obvious drift, but the explicit CLI is the source of hard failures.

`manifest check` should exit 1 in CI when:

```text
a workflow identity vanished
an activity identity vanished
a workflow input/output schema changed without a version bump
an activity input/output schema changed without an explicit compatibility decision
an implicit durable name changed because a function moved modules
two exported handlers collide on the same durable identity
```

Intentional changes should be accepted through the tool, not by hand-editing random generated output:

```text
cargo durable manifest accept --all
cargo durable manifest accept --workflow orders.order --version 2
cargo durable manifest accept --activity payments.charge-card
```

Accepting updates the local baseline to the current code after the developer has decided the change is safe. The tool should show the diff before writing unless `--yes` is passed.

Moving a function with an explicit durable name updates `rustPath` but preserves durable identity. Moving a function that relies on the default Rust-path-derived name appears as one removed identity and one added identity. `manifest check` fails until the developer restores the old path, adds an explicit durable name, or accepts the new baseline with an intentional migration plan.

The manifest check is a deployment guardrail. Runtime correctness still depends on durable names, versions, replay, and command fingerprints.

## 2.3 Supported workflow feature surface

Durust supports the durable coordination features directly inside normal workflow code:

```text
activities
manifest-backed activity maps
signals
projection queries updated from workflow code and read outside workflow execution
version/patch branches with normal if/match
child workflow spawn and wait
child workflow spawn and parent exit
timers
select over durable async operations
join/fanout over durable async operations
continue-as-new
```

The intended DX is ordinary Rust control flow around durable futures:

```rust
if durust::patched("new-payment-flow").await? {
    durust::call_activity!(charge_v2(input)).await?;
} else {
    durust::call_activity!(charge_v1(input)).await?;
}

let outcome = durust::select! {
    approval = durust::signal::<Approval>("approved") => {
        ApprovalOutcome::Approved(approval?)
    }

    cancel = durust::signal::<Cancel>("cancel") => {
        ApprovalOutcome::Cancelled(cancel?)
    }

    _ = durust::sleep_until(deadline) => {
        ApprovalOutcome::TimedOut
    }
};

match outcome {
    ApprovalOutcome::Approved(approval) => approve(approval).await?,
    ApprovalOutcome::Cancelled(cancel) => return Err(cancel.into()),
    ApprovalOutcome::TimedOut => return Err(durust::Error::timeout("approval")),
}

let child = durust::child!(ship_order(input))
    .parent_close_policy(ParentClosePolicy::Cancel)
    .spawn()
    .await?;

let shipment = child.result().await?;
```

No feature should require users to write a state machine, manually inspect history, or pass an explicit workflow context. Durable APIs should preserve deterministic command order while letting users express coordination with `if`, `match`, loops, `select!`, and `join!`.

## 2.4 Developer example suite

Every core pattern should have a minimal, runnable example. Examples are part of the product surface, not optional demos.

Rules:

```text
one concept per example
small inputs and outputs
explicit worker registration
explicit client start/signal/query calls
no unrelated framework code
comments explain the durable behavior being demonstrated
each example has an integration test or snapshot test
```

Required examples:

```text
hello activity
worker registration with separate workflow and activity workers
signal wait
timer wait
select over approval, cancellation signal, and timeout
join over bounded parallel activities
query projection with publish
version branch with patched/get_version
child workflow spawn and wait
child workflow spawn and abandon
parent close policy cancellation
manifest-backed activity map
map reduce with partition, map manifest, and reduce manifest
continue-as-new for long histories
payload offloading through provider-owned PayloadRef handling
recovery after worker crash
SQLite provider setup for local testing
```

Example layout:

```text
examples/
  hello_activity.rs
  worker_registration.rs
  signal_wait.rs
  timer_wait.rs
  select_approval.rs
  join_activities.rs
  query_projection.rs
  version_branch.rs
  child_wait.rs
  child_abandon.rs
  parent_close_cancel.rs
  activity_map.rs
  map_reduce.rs
  continue_as_new.rs
  payload_offload.rs
  crash_recovery.rs
  sqlite_provider.rs
```

Each example should be copyable into a new project with minimal edits. If an API cannot be explained cleanly in one small example, revisit the API before expanding documentation.

---

# 3. Execution Model

## 3.1 Normal steady-state execution

When a workflow is hot on a worker:

```text
1. Worker has a pinned Rust Future for the workflow.
2. Durable activity/timer/signal/child futures return Pending when waiting.
3. Backend appends command events and active waits.
4. Activity/signal/timer/child completions append replay facts.
5. Worker polls the cached future again.
6. Local Rust variables remain in memory.
```

So in the common path, there is no replay and no local-state serialization.

Example:

```rust
let mut x = 0;

for i in 0..10 {
    x += durust::call_activity!(compute(i)).await?;
}
```

During normal execution, `x` is just a Rust local inside the pinned future.

## 3.2 Recovery execution

If the worker crashes or the workflow cache evicts the future:

```text
1. Load WorkflowStarted input.
2. Recreate the Rust future by calling the workflow function from the beginning.
3. Stream replay history in small chunks.
4. Durable APIs consume recorded facts instead of scheduling new work.
5. Rust code naturally reconstructs locals.
6. When the replay cursor reaches the tail, execution switches to live mode.
```

For the loop:

```rust
let mut x = 0;

for i in 0..10 {
    x += durust::call_activity!(compute(i)).await?;
}
```

Recovery streams:

```text
ActivityCompleted compute/0 -> returns 5  -> x = 5
ActivityCompleted compute/1 -> returns 7  -> x = 12
ActivityCompleted compute/2 -> returns 9  -> x = 21
...
```

Only the current locals and a small history buffer are in memory.

---

# 4. Workflow Worker Design

## 4.1 Workflow cache

```rust
pub struct WorkflowCacheEntry {
    pub run_id: RunId,
    pub workflow_type: WorkflowType,
    pub last_replayed_event_id: EventId,
    pub last_committed_event_id: EventId,
    pub future: Pin<Box<dyn WorkflowFuture>>,
    pub current_waits: Vec<WaitId>,
    pub last_accessed_at: Instant,
}
```

Properties:

```text
Cache is an optimization.
Cache entries are evictable.
Eviction never loses durable state.
A cache miss causes streaming replay.
Replay happens on cache miss, not at every durable wait boundary.
Keep non-terminal workflows resident while cache limits allow.
Abandoned executions settle deterministically and never commit.
```

A worker that drops a live workflow execution without committing it settles that
execution. The causes are a rejected commit, a task that failed before commit,
cache eviction, supersession by a cold replay, and a worker configured with no
execution cache at all. In every case the dropped execution is disposed: its
outstanding durable-API waiters settle, and it can never produce a commit
afterwards. The run is re-claimed and replayed from durable history.

Deterministic disposal is a property of the runtime, not of one language. The
Rust runtime obtains it by dropping the boxed workflow future, which takes the
whole tree of parked awaits with it. The TypeScript runtime cannot drop a pending
promise chain, so it disposes the hot execution explicitly, raising a disposal
error into every parked waiter and refusing every later commit from that
execution.

## 4.2 Worker loop

```text
1. Claim ready workflow task.
2. Check workflow cache.
3. If cached and current, feed new events into context.
4. If missing/stale, recreate future and stream replay from event 1.
5. Poll workflow future until:
   - it blocks on durable waits
   - it completes
   - it fails
   - it needs more history
6. Commit generated commands/facts atomically.
7. Keep future cached if still running.
```

A failing workflow task fails that task, not the worker. Workflow code that
panics in the Rust runtime, or throws in the TypeScript runtime, is caught by the
runtime instead of escaping the worker loop. Nothing from the failed attempt is
committed, and runs whose tasks were claimed in the same batch still commit.

Some failures mean the attempt cannot be trusted rather than that the workflow is
wrong: a detected nondeterministic command sequence, an unsupported workflow
version, a re-entrant durable API call, a `sideEffect` callback returning a
thenable, and a panic in Rust workflow code. These abort the task without
appending `WorkflowFailed`. The worker releases the run with a worker-configured
retry backoff, and the next claim replays it from durable history, so a redeploy
that fixes the defect recovers the run.

A durable API reached from a workflow's **output** conversion is on that list
in both runtimes: Rust encodes the output under the context borrow, so the call
trips the re-entrancy guard, and TypeScript's completion runs outside the
workflow's context, so the call finds none. Either way the task fails without
committing and the run keeps its progress (§16).

A panic in particular can be raised while
replaying a run that has already made durable progress; appending a terminal
failure there would discard recorded progress — in-flight activities, pending
timers, consumed signals — on the evidence of a defect that says nothing about
whether that progress was correct.

A workflow that intends to fail terminally reports it through its normal return
path: a Rust workflow returns `Err(...)`, a TypeScript workflow throws a durable
failure — a `WorkflowFailure`, a propagated activity or child failure, or any
value with the `DurableFailure` shape. That is the path that appends
`WorkflowFailed`. Any other rejection is a workflow-code fault in both runtimes:
a Rust panic or a `PayloadEncode`/`PayloadDecode` error returned by a durable
API for the workflow's own values, and a TypeScript throw of a plain `Error`
(a `TypeError`, a failed assertion, a caller error raised by a durable API),
fail the task without committing, and the worker releases the claim with the
nondeterminism backoff (`Error::TaskPanic` or the faulted counter in Rust,
`WorkflowCodeError` in TypeScript). Terminating a
run on a replay-time bug is unrecoverable; releasing the task lets a fixed
redeploy recover it.

Panic isolation depends on unwinding, which is a deployment consideration for
Rust binaries. A profile built with `panic = "abort"` gives `catch_unwind`
nothing to catch, so a workflow or activity panic aborts the process and takes
every cached run with it. This repository sets no `panic` profile key, so every
profile here unwinds; a downstream crate that sets `panic = "abort"` is choosing
process abort as its workflow-panic behavior.

### The execution mechanism is language-local

Step 5 above says "poll the workflow future". The two runtimes reach the same
place by different means, and neither can adopt the other's. This is the
concrete case §1.2 is about.

**Rust polls.** A workflow is a `Pin<Box<dyn Future>>` held in the workflow
cache. Every workflow task builds a *fresh* runtime context from the claim, the
newly loaded history chunk, and the cursor state carried forward from the cached
entry — the next command sequence number, the change-version map, and the ready
events the previous task left unconsumed — installs it, polls the future until
it blocks, and drops the context. A durable call that is still waiting returns
`Pending`. The worker learns the task is over because the poll returned.

**TypeScript keeps the chain hot.** A hot workflow execution constructs its
runtime context once and invokes the handler once, inside an `AsyncLocalStorage`
scope; the handler's promise chain then stays parked across workflow tasks, and
the workflow's locals live in that parked chain. Every later task *mutates that
same context in place* — new claim, new clock, new live signals, newly ingested
events — and resolves the parked waiters. A durable call that is still waiting
is a promise nobody has resolved yet. The worker learns the task is over because
the execution reports quiescence.

The host languages force this. Rust cannot resume a future without polling it,
and JavaScript cannot poll a promise: a promise's continuation runs when it is
resolved, and no caller can ask it to make progress. Rebuilding the TypeScript
context per task would discard the workflow's locals, which exist only in the
parked closure chain; parking a Rust future the way TypeScript parks a promise
would require a scheduler the runtime does not own. Neither is a defect and
neither will be converged.

The divergence is invisible in the commit, which is the only reason it is
allowed. Both mechanisms consume the same recorded facts in the same order,
allocate the same command sequence numbers, and append the same events. Where a
behavior *is* observable in the commit — command ordering, fingerprints, wait
upserts and deletes, signal consumption, terminal detection — §1.2 applies and
the two runtimes must agree, including when the disagreement originates inside
this machinery.

## 4.3 Replay stream backpressure

The replay cursor must not bulk-load history.

```rust
pub trait HistoryStream {
    async fn next_chunk(
        &mut self,
        after: EventId,
        max_events: usize,
        max_bytes: usize,
    ) -> durust::Result<HistoryChunk>;
}
```

The workflow poll loop should support this state:

```rust
enum PollOutcome {
    BlockedOnDurableWait,
    Completed,
    Failed,
    NeedsMoreHistory { after: EventId },
    HasNewCommands,
}
```

If replay needs more history, the driver fetches the next segment and polls again.

### Suspendable change markers

`NeedsMoreHistory` assumes the durable API that ran out of history can suspend.
All durable command APIs can suspend, including `get_version`, `patched`, and
`deprecate_patch`. Marker calls await the next bounded replay chunk before
matching or appending a marker. Their recorded event format, positional matching,
and command sequence semantics do not change. Both Rust and TypeScript callers
must await marker results. Recovery never reloads the whole history to resolve a
marker at a chunk boundary.

## 4.4 Worker registration and task queues

Workers are local processes that register code they can execute and poll durable task queues. Workflow workers and activity workers may be the same process or separate processes.

Registration is local capability registration, not durable schema mutation:

```rust
let mut worker = durust::Worker::builder(backend.clone())
    .namespace("prod")
    .worker_id("orders-a")
    .workflow_task_queue("orders")
    .register_workflow(order)
    .activity_task_queue("payments")
    .register_activity(price_quote)
    .register_activity(charge_card)
    .max_local_activities_per_workflow_task(64)
    .max_cached_workflows(10_000)
    .max_concurrent_workflow_tasks(256)
    .max_concurrent_activities(512)
    .activity_completion_batch_size(32)
    .build();

let shutdown = worker.shutdown_handle();
worker.run().await?;
```

`Worker::run` drives workflow, activity and maintenance loops independently.
Idle task loops wait for provider readiness, a publication by another loop
on the same worker, or the polling deadline. Hints coalesce and only
trigger a fresh claim. They cannot grant a lease, interrupt error backoff
or change maintenance pacing. The built-in providers signal readiness when
any clone of the same handle publishes work that the waiting loop claims, so a
client in the worker's process reaches a parked worker at once. Work published
by another process relies on bounded polling. `shutdown.shutdown()` stops the worker gracefully.
`WorkerBuilder::run` builds and runs in one step for workers that never need
the `Worker` value itself.

Workflow-only worker:

```rust
durust::Worker::builder(backend.clone())
    .namespace("prod")
    .worker_id("order-workflows-a")
    .workflow_task_queue("orders")
    .register_workflow(order)
    .run()
    .await?;
```

Activity-only worker on another machine:

```rust
durust::Worker::builder(backend.clone())
    .namespace("prod")
    .worker_id("payment-activities-a")
    .activity_task_queue("payments")
    .register_activity(price_quote)
    .register_activity(charge_card)
    .run()
    .await?;
```

Client start chooses the workflow task queue:

```rust
let handle = durust::Client::new(backend.clone())
    .start(order(input))
    .workflow_id("order/123")
    .task_queue("orders")
    .await?;
```

Activity calls choose an activity task queue, either from activity metadata or per-call override:

```rust
let payment = durust::call_activity!(charge_card(input))
    .task_queue("payments")
    .await?;
```

Workflow code may set workflow-local defaults for subsequent activity calls:

```rust
durust::set_default_activity_options(
    durust::ActivityOptions::new()
        .task_queue("payments")
        .retry(durust::RetryPolicy::exponential().max_attempts(5))
        .timeout(std::time::Duration::from_secs(30))
        .heartbeat_timeout(std::time::Duration::from_secs(10)),
);
```

Defaults are part of deterministic workflow execution. They may be changed with
normal workflow control flow, apply only to later activity calls in that
workflow, and are superseded by explicit per-call options.

Queue matching rules:

```text
workflow tasks are claimed by workers polling the workflow's task_queue
activity tasks are claimed by workers polling the activity's task_queue
workers must only claim activity tasks whose activity_name is registered locally
workers must only claim workflow tasks whose workflow_type is registered locally
task queues are logical names, not process identities
multiple worker processes may poll the same task queue
one process may poll workflow queues, activity queues, or both
```

Local activity preference uses the same registration data. If a workflow worker
also has the requested activity registered for the selected activity task queue
and `max_local_activities_per_workflow_task` has available slots, it should
execute locally after the workflow task commit. Otherwise the scheduled activity
task remains available to remote workers polling that queue. Setting the local
limit to `0` disables the extra local pass. The independent activity loop
can still claim work for its registered activities on that queue.

Worker builder registration should fail before polling starts if two handlers register the same durable workflow identity or activity identity on the same worker. A worker that receives a task for an unregistered type should reject or release it without executing user code; provider conformance should ensure that such tasks can be claimed by a capable worker later.

## 4.5 Recovery stream API

Recovery should stream committed history in bounded chunks. It should not request one event row at a time in the normal path, and it should not bulk-load an entire workflow history.

Claiming a workflow task establishes the replay target:

```rust
pub struct ClaimedWorkflowTask {
    pub run_id: RunId,
    pub workflow_type: WorkflowType,
    pub claim: WorkflowTaskClaim,
    pub replay_target_event_id: EventId,
    pub reason: WorkflowTaskReason,
}
```

The worker replays up to `replay_target_event_id`:

```rust
pub struct StreamHistoryRequest {
    pub run_id: RunId,
    pub after_event_id: EventId,
    pub up_to_event_id: EventId,
    pub max_events: usize,
    pub max_bytes: usize,
}

pub struct HistoryChunk {
    pub events: Vec<HistoryEvent>,
    pub last_event_id: EventId,
    pub has_more: bool,
}
```

Provider behavior:

```text
return events with after_event_id < event_id <= up_to_event_id
honor max_events and max_bytes
return fewer events when a segment boundary or provider page boundary is reached
set has_more when more events remain at or below up_to_event_id
never include uncommitted rows
never include future events beyond up_to_event_id
```

Backends may internally read history segments, journal ranges, rows, pages, or object chunks. The runtime-facing API is chunked event streaming with byte and event backpressure.

External appends that commit after the claim's `replay_target_event_id` are not part of that recovery stream. They do not invalidate the task: they are facts looked up by command sequence rather than matched positionally, so they cannot contradict what the task replayed. The commit still lands, the run stays ready because the fact arrived under the claim, and the next workflow task observes it. The worker drops the cached future when the committed tail is past what this task alone appended, so that next task replays from the newer tail.

Live operational state is separate from replay history:

```text
unconsumed signal inbox rows are not streamed during replay
pending timer rows are not streamed during replay
activity tasks and leases are not streamed during replay
ready rows are not streamed during replay
```

When replay reaches `replay_target_event_id`, the workflow switches to live mode. Live durable futures may then consult bounded operational indexes:

```text
signal(name):
  read the lowest unconsumed matching signal, if any
  buffer SignalConsumed plus signal_id for the workflow task commit

timer:
  wait for TimerFired to be appended by the timer service

activity/child:
  wait for completion facts appended by activity or child dispatch
```

Those live reads do not mutate correctness state by themselves. The signal remains unconsumed until `commit_workflow_task` atomically appends `SignalConsumed` and consumes the signal id. If the worker crashes before commit, the signal remains available and the recovered workflow observes it again.

## 4.6 Recovery flow control

Streaming replay bounds per-workflow memory, but it does not by itself protect
the durability provider from a fleet-wide recovery storm. Recovery therefore has
explicit admission control and cooperative replay quanta separate from normal
cached workflow progress.

Worker/runtime policy owns semantic recovery throttling:

```text
max_concurrent_recoveries
recovery_replay_event_budget
recovery_replay_byte_budget
recovery_prefetch_chunks
recovery_defer_delay
per_queue or per_namespace recovery limits
separate cached-wake and cold-replay budgets
```

The worker must acquire cold-recovery capacity before recreating a missing
workflow future and streaming history beyond the start event. Each cold recovery
attempt clamps replay stream requests by event count, byte count, and chunk
count. These limits describe a scheduling quantum, not a ceiling on history
length. When a quantum is exhausted, the worker yields to the executor and
renews the quantum while retaining the replay cursor, future, context, and claim.
A finite history therefore progresses with any positive quantum. Zero values
are clamped to one; a single oversized event is allowed by the stream contract.
No new provider API is required. Existing fencing rejects the task if ownership
changes during replay. Admission saturation and provider backpressure still
release the task with delayed visibility. Cached workflow wakes use their
existing tail and are not blocked behind cold replay saturation. Within a claimed
batch, the worker polls preparations in claim order and submits ready tasks in
bounded batches without waiting for cold replay to finish. A commit or claim
release gets the first poll. While it is pending, preparations keep making
progress so they can return shared provider resources. Prepared results stay
in their claim slots until the current commit has settled. If the entire
commit fails, the worker cancels the remaining reads before releasing any
outstanding claims.

Provider implementations own physical protection for the storage system:

```text
honor max_events and max_bytes on every history stream request
enforce optional provider-wide read budgets by namespace, queue, or shard
return generic backpressure or retry-after signals when saturated
rate-limit provider startup replay and derived-index rebuilds
keep provider throttling independent of workflow semantics
```

Providers must not know whether replay is caused by cache eviction, worker
restart, nondeterminism retry, or deployment churn. They may expose generic
mechanisms such as delayed task visibility, recovery permits, stream budgets, or
retry-after responses. The worker chooses semantic policy and retry timing.

Provider conformance includes delayed release and bounded history stream
requests. Provider backpressure remains generic: a provider may return a
retry-after result when its own read budget is exhausted, and the worker defers
the workflow task without appending workflow failure history. Simulation includes
recovery storms, cache eviction storms, provider read-budget exhaustion, and
fairness between hot cached workflows and cold recoveries.

---

# 5. History Model

## 5.1 History is segmented

Do not store history as one large row.

```text
history_segments
  namespace
  workflow_id
  run_id
  segment_id
  first_event_id
  last_event_id
  event_count
  byte_count
  compressed_payload_ref
  created_at
```

Default segment target:

```text
256 KiB to 4 MiB compressed
```

Configurable by backend.

## 5.2 History event envelope

```rust
pub struct HistoryEvent {
    pub event_id: EventId,
    pub event_time: Timestamp,
    pub event_type: HistoryEventType,
    pub payload_ref: PayloadRef,
}
```

## 5.3 Required event types

```rust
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
    ActivityMapCancelled,
    ChildWorkflowMapScheduled,
    ChildWorkflowMapCompleted,
    ChildWorkflowMapFailed,
    ActivityCompleted,
    ActivityFailed,
    ActivityTimedOut,
    ActivityCancelled,

    TimerStarted,
    TimerFired,
    TimerCancelled,

    SignalConsumed,

    ChildWorkflowStartRequested,
    ChildWorkflowStarted,
    ChildWorkflowCompleted,
    ChildWorkflowFailed,
    ChildWorkflowCancelled,

    VersionMarker,
    PatchMarker,
    DeprecatedPatchMarker,

    SideEffectMarker,
    QueryStatePublished,

    ExternalSignalSent,
    ExternalCancellationRequested,
}
```

`SignalReceived` may exist in an audit/inbox table, but replay only needs `SignalConsumed`, because unconsumed signals should not force workflow-local state changes.

## 5.4 Command events versus completion facts

For deterministic replay, record both command scheduling and observed results.

Example activity lifecycle:

```text
ActivityScheduled {
  command_id,
  command_seq,
  activity_name,
  input_ref,
  options_hash,
}

ActivityCompleted {
  command_id,
  result_ref,
}
```

Example activity map lifecycle:

```text
ActivityMapScheduled {
  command_id,
  command_seq,
  activity_name,
  input_manifest_ref,
  result_manifest_ref,
  max_in_flight,
  options_hash,
}

ActivityMapCompleted {
  command_id,
  result_manifest_ref,
  item_count,
  success_count,
  failure_count,
}
```

Example child workflow map lifecycle:

```text
ChildWorkflowMapScheduled {
  command_id,
  command_seq,
  workflow_name,
  input_manifest_ref,
  workflow_id_prefix,
  result_manifest_ref,
  max_in_flight,
  parent_close_policy,
  failure_mode,
  options_hash,
}

ChildWorkflowMapCompleted {
  command_id,
  result_manifest_ref,
  item_count,
  success_count,
  failure_count,
  cancelled_count,
}
```

Why record scheduling?

```text
It lets replay detect if code changed activity type, input, options, or command order.
It lets recovery know an activity was already scheduled but not yet completed.
It prevents duplicate scheduling.
```

Replay matches completion and ready facts by `command_id`, not only by the
current stream cursor. Valid histories can contain ready facts in an order that
differs from workflow polling order, for example `TimerFired` before
`SignalConsumed` or child workflow events before an earlier activity result.
When replay consumes a ready fact before the cursor reaches that event, the
runtime records the consumed `event_id` and skips that exact event when the
cursor advances. This rule applies to activity completion/failure/timeout,
activity-map completion/failure, child-workflow-map completion/failure, child
workflow start/completion/failure/cancel, timer fire, and signal consumption
facts.

---

# 6. Durable Command Matching

## 6.1 Command sequence

Each workflow run has a deterministic command sequence.

```rust
pub struct CommandId {
    pub run_id: RunId,
    pub command_seq: u64,
}
```

Each durable command encountered by workflow code increments `command_seq`.

During replay, the runtime expects the workflow code to emit the same command sequence.

## 6.2 Command fingerprint

Each command has a fingerprint:

```rust
pub struct CommandFingerprint {
    pub kind: CommandKind,
    pub site_id: Option<SiteId>,
    pub name: String,
    pub input_digest: Option<Sha256>,
    pub options_digest: Sha256,
}
```

During replay:

```text
If emitted command fingerprint != recorded command fingerprint:
    raise NondeterminismError
```

A fingerprint is a function of the workflow program and its inputs, and of
nothing a worker is configured with. `options_digest` therefore hashes the
options the *caller* supplied — including the in-workflow defaults §4.4 calls
part of deterministic workflow execution — with this specification's own
defaults filled in for the rest, and never a value resolved from the scheduling
worker. The concrete case is the activity task queue: an activity that names no
queue is *scheduled onto* the worker's activity task queue (§4.4), and its
fingerprint hashes the default queue name regardless. Folding the resolved
queue in instead makes a command's identity readable from worker configuration,
so two workflow workers configured with different activity queues fingerprint
the same unqueued call differently and a run scheduled by one fails replay on
the other — a nondeterminism error caused by deployment topology rather than by
a code change.

When a workflow task raises nondeterminism, the worker must abort that task
without appending `WorkflowFailed`. The worker releases the run with a
worker-configured retry backoff so bad workflow code does not hot-loop. Providers
must only enforce generic delayed workflow-task visibility; they do not classify
nondeterminism or choose retry durations.

This catches unsafe changes such as:

```text
renaming an activity
changing an activity input before a version branch
changing timer duration before a version branch
reordering command-producing awaits
removing a command-producing await
```

Temporal’s docs call out adding, removing, or reordering command-producing awaits, such as activities and timers, as common causes of nondeterminism. ([Temporal Docs][2])

## 6.3 Activity future behavior

For:

```rust
let quote = durust::call_activity!(price_quote(input)).await?;
```

The scheduled activity records the resolved task queue, retry policy,
per-attempt start-to-close timeout, and optional heartbeat timeout after merging
current workflow defaults with per-call overrides. The activity command
fingerprint includes that resolved option set, so changing defaults or
overrides before a recorded activity command is a nondeterministic replay change
unless it is protected by a version marker.

Activity liveness has three deadline sources. An explicit start-to-close
timeout stamps the task's `timeout_at` when an attempt is claimed, so a task
waiting in the queue has no start-to-close deadline and a retry's clock starts
at its next claim. An explicit heartbeat timeout starts an operational
heartbeat deadline when the activity task is claimed; each accepted heartbeat
refreshes it by the explicit interval. A task with neither timeout uses its
claim lease as an implicit heartbeat interval: the claim stamps the heartbeat
deadline one lease ahead and persists the interval on the claimed row, and
each accepted heartbeat re-arms it, so a faithfully heartbeating holder
survives indefinitely while a hung or crashed one is reclaimed one lease after
its last heartbeat (or one lease after the claim if it never heartbeat).
Activity code may call `durust::heartbeat_activity().await?`; providers must
accept only the currently claimed activity token, reject stale heartbeat
claims, and refresh the deadline, with an explicit heartbeat timeout taking
precedence over the implicit lease interval. Missed deadlines are handled by
the generic activity timeout scanner: retry attempts are rescheduled according
to the stored retry policy, and only the terminal miss appends
`ActivityTimedOut`, attributed to the start-to-close deadline, the missed
heartbeat, or the expired claim lease.

Activity and workflow errors must be represented as a serializable Durust
failure envelope before they are written to history:

```text
DurableFailure {
  error_type
  message
  non_retryable
  details_payload_ref?
}
```

The worker converts returned `durust::Error` values into this envelope.
Providers do not classify application errors; they only honor the generic
`non_retryable` flag on a failed activity request. If `non_retryable` is true,
the provider records the terminal activity failure immediately even when the
stored retry policy has remaining attempts.

`error_type` is a durable contract: once a value reaches history, replay,
audit, and retry classification read it. The runtime itself writes four:
`durust.activity_panic` (the worker, for an activity that panicked or threw),
`durust.activity_timed_out` (a provider, for a lapsed start-to-close or
heartbeat deadline), `durust.child_workflow_cancelled` (a provider, for a
`Cancel`-policy child closed with its parent), and
`durust.child_workflow_id_conflict` (a provider, for a child whose workflow id
already exists). A `WorkflowFailed` or `ActivityFailed` written from
application code carries the application's own `error_type`, and a
`durust::Error` the runtime converts carries the `durust.<variant>` name
`src/error.rs` assigns it; those names are stable, and `durust::Error` is
`#[non_exhaustive]` so a new variant is not a breaking change.

Activity code that panics in the Rust runtime, or throws in the TypeScript
runtime, fails that attempt through the same envelope. The worker records the
panic or throw as a retryable `DurableFailure`, so the stored retry policy
decides whether the activity runs again, exactly as for an activity that returned
an error. A panicking activity is not a worker fault and does not disturb the
other activities that worker has claimed.

Retry pacing is provider-enforced through delayed visibility. A retry policy
is `{ initial_interval, max_interval, max_attempts, backoff_coefficient,
non_retryable_error_types }` in both runtimes, and the delay before the attempt
after attempt `n` fails is `min(max_interval, round(initial_interval *
backoff_coefficient^(n - 1)))`. When a failed attempt is rescheduled, the
provider stamps the task with `visible_at = now + delay` (saturating) and claim
queries skip tasks whose `visible_at` is in the future, so a fast-failing
activity cannot hot-loop; a zero delay leaves the retry immediately visible.
The retry's start-to-close clock starts at the visibility instant, which keeps
the timeout scanner from firing on a task that was never claimable. A failure
whose `error_type` is listed in `non_retryable_error_types` ends retries like a
`non_retryable` failure. A plain activity's timed-out attempt is retried under
the same pacing; a map item's timed-out attempt is retried at once, because the
lapsed deadline already paced it and the map engine measures the restarted
deadline from that instant.

The durable future behaves like this:

```text
Replay mode:
  If ActivityScheduled exists:
      validate fingerprint.
  If ActivityCompleted exists:
      return recorded result.
  If ActivityFailed exists:
      return recorded durable failure.
  If ActivityTimedOut exists:
      return recorded timeout.
  If scheduled but incomplete:
      return Pending.
  If history cursor is at tail:
      schedule new activity and return Pending.

Live cached mode:
  If already scheduled and waiting:
      return Pending.
  If completion event was delivered:
      return Ready(result).
  If timeout event was delivered:
      return Ready(timeout error).
  If first poll:
      buffer ActivityScheduled command and return Pending.
```

## 6.4 Activity map scheduling

Large fanout should not require one workflow command per activity or one in-memory `Vec` of inputs. Provide one manifest-based API for map-style fanout:

```rust
let partitions = durust::call_activity!(partition_input(input.source_ref))
    .task_queue("storage")
    .await?;

let mapped = durust::activity_map(map_chunk)
    .task_queue("mappers")
    .input_manifest(partitions.manifest_ref)
    .max_in_flight(10_000)
    .result_manifest("partials")
    .spawn()
    .await?;

let location = mapped.result_location().await?;
let output = durust::call_activity!(reduce_manifest(location))
    .task_queue("reducers")
    .await?;
```

`map_chunk` is a normal user-defined activity. It is invoked once per item in the input manifest, with provider-managed leases, retries, and backpressure.

Semantics:

```text
one durable command schedules one manifest-backed map operation
the map command increments command_seq once
the map fingerprint includes activity name, input_manifest digest/ref, result_manifest config, max_in_flight, and options digest
max_in_flight must be at least 1; the scheduling boundary rejects a zero bound rather than clamping it, while providers read a persisted zero bound as 1 so an existing descriptor cannot stall
an empty input manifest (item_count == 0) is terminal at descriptor creation: the provider writes an empty result manifest and appends the terminal map fact in the same commit that schedules the map
the engine's descriptor-creation transition never rejects a commit: when that same commit also closes the run, the descriptor is closed with no result manifest and no terminal map fact, because the run's terminal cleanup deletes the descriptor and a map fact behind the run's own terminal event would corrupt its history
workflow history records ActivityMapScheduled and terminal ActivityMapCompleted/Failed facts
workflow history does not record one ActivityScheduled or ActivityCompleted fact per item
the provider pages through the input manifest and materializes item tasks up to max_in_flight
each item gets deterministic identity: map_command_id + manifest item ordinal
per-item state lives in provider map/activity tables and indexes
results are written to the result manifest, not collected into workflow memory
replay reconstructs the same map handle from ActivityMapScheduled
workflow cancellation is recorded as WorkflowCancelled and atomically clears provider-owned waits, activity tasks, and activity-map state for the run
```

The canonical input is a paged manifest, not an iterator:

```text
input_manifest_ref -> ActivityMapInputManifest {
  item_count
  page_lengths
  pages: [PayloadRef<ActivityMapInputPage>, ...]
}

page 0 -> input refs 0..9999
page 1 -> input refs 10000..19999
page 2 -> input refs 20000..29999
```

Result manifests use the same root-plus-pages shape. `ActivityMapCompleted`
stores the result root manifest ref, and result pages contain ordered result
refs using the same page boundaries as the input manifest. This keeps both input
and result manifests out of one oversized provider row.

Small in-memory inputs should be converted to a manifest before scheduling:

```rust
let manifest_ref = durust::manifest::from_iter(chunk_refs)
    .spill_to_blob()
    .await?;

let mapped = durust::activity_map(map_chunk)
    .task_queue("mappers")
    .input_manifest(manifest_ref)
    .max_in_flight(100)
    .result_manifest("partials")
    .spawn()
    .await?;
```

The manifest helper is convenience sugar. The durable scheduling semantics remain manifest-based.

When called from workflow code, manifest creation must itself be a durable API with provider-owned payload handling and idempotent commit behavior. For large or externally sourced inputs, prefer an activity such as `partition_input` that writes the manifest and returns its ref.

Activity maps must preserve local activity preference. A workflow worker may
execute materialized map items locally when the map activity is registered
locally and `max_local_activities_per_workflow_task` has available slots;
otherwise materialized item tasks are claimed by remote activity workers on the
selected task queue.

Provider implementations must enforce manifest page limits, `max_in_flight`, retry policy, cancellation, and result manifest writes without loading all inputs or results into workflow memory or a single durable row.

Both kinds of map index the normalized input pages by first ordinal. A refill
reads each intersecting page once and passes through the requested item
references. The index is derived state. A missing index is rebuilt from the
descriptor's input manifest. A hole in a requested range fails the transaction.
Each admitted slot is released once, including after the last admission, so
the recorded count of a live map is the admitted count less the in-flight
count. A legacy fully admitted descriptor can recover its count from durable
outcome rows.

The transaction that publishes the result seals one page of outcomes at a
time in ordinal order using the input page lengths. Finalization still does
linear work. The root holds one reference per page. The inline threshold
determines which pages and items are stored as blobs.

A Rust handle can observe a successful result as a `MapResultLocation`
through `result_location()`. This returns the original run ID and completion
event ID and observes the same failure as `result_manifest()`. It adds no
history and keeps storage URIs out of workflow commands. A reducer reads
the root from that event in retained history and resolves each page and
item outside the workflow through `hydrate_payload`. The eager observation
still resolves the entire manifest for consumers that need it.

## 6.5 Child workflow map scheduling

Large fanout where each item owns durable multi-step orchestration should not
write one parent child workflow lifecycle per item. Provide one
manifest-backed API for map-style child fanout:

```rust
let mapped = durust::child_workflow_map::<ProcessPartitionWorkflow>()
    .task_queue("partition-workers")
    .workflow_id_prefix(format!("jobs/{}/partitions", job_id))
    .input_manifest(partitions.manifest_ref)
    .max_in_flight(256)
    .result_manifest("partition-results")
    .parent_close_policy(ParentClosePolicy::Cancel)
    .failure_mode(ChildWorkflowMapFailureMode::FailFast)
    .spawn()
    .await?;

let results = mapped.result_manifest().await?;
```

The workflow type parameter selects the child workflow type. Each input manifest
item starts one child workflow with deterministic workflow id
`{workflow_id_prefix}/{ordinal}`. The provider persists the map descriptor,
materializes child starts up to `max_in_flight`, and routes terminal child
results back into provider-owned map item state.

Semantics:

```text
one durable command schedules one manifest-backed child workflow map
the map command increments command_seq once
the map fingerprint includes workflow type, input manifest digest/ref, result manifest config, workflow_id_prefix, task queue, max_in_flight, parent_close_policy, failure_mode, and options digest
max_in_flight must be at least 1; the scheduling boundary rejects a zero bound rather than clamping it, while providers read a persisted zero bound as 1 so an existing descriptor cannot stall
an empty input manifest (item_count == 0) is terminal at descriptor creation: the provider writes an empty result manifest and appends the terminal map fact in the same commit that schedules the map
the engine's descriptor-creation transition never rejects a commit: when that same commit also closes the run, the descriptor is closed with no result manifest and no terminal map fact, because the run's terminal cleanup deletes the descriptor and a map fact behind the run's own terminal event would corrupt its history
cancelling a live map command cancels the children it already started; a map whose parent run reaches a terminal event leaves its children to parent_close_policy
a child of a closed parent's map answers a missing map descriptor as already handled, so an abandoned child can still reach a terminal state
workflow history records ChildWorkflowMapScheduled and terminal ChildWorkflowMapCompleted/Failed facts
workflow history does not record ChildWorkflowStarted, ChildWorkflowCompleted, ChildWorkflowFailed, or ChildWorkflowCancelled facts per map item
the provider pages through the input manifest and materializes child starts up to max_in_flight
each item gets deterministic identity: map_command_id + manifest item ordinal
each child workflow gets deterministic workflow id: workflow_id_prefix + "/" + item ordinal
per-item state lives in provider child-map descriptor/result tables and indexes
results are written to the result manifest, not collected into workflow memory
replay reconstructs the same map handle from ChildWorkflowMapScheduled
```

Failure mode controls map terminal behavior. `FailFast` records
`ChildWorkflowMapFailed`, wakes waiters with `Error::ChildWorkflowMapFailed`,
and cancels pending/running map children according to the map's parent close
policy. `CollectAll` records success, failure, and cancellation outcomes in
ordinal order, continues materializing remaining items, and completes with an
outcome manifest once every item is terminal.

Child workflow maps use the same paged manifest model as activity maps. Input
items are payload refs, result pages contain ordered item outcomes, and
providers must not load all inputs or results into workflow memory or a single
durable row. When a `PayloadBackend` object-store wrapper is configured, input
manifests, result pages, terminal events, and child-map descriptors are
normalized through the same inline-threshold/offload path as other payload
roots.

## 6.6 Activity dispatch locality

Activity workers do not need to run on the same machine as the workflow worker.

Scheduling policy:

```text
If the activity type is registered locally and local capacity is available:
    run it on the same process/machine.
Otherwise:
    dispatch through the durable activity queue to a remote worker.
```

Local preference is only an optimization. The activity still uses the same
durable schedule event, idempotency key, retry policy, timeout, lease fencing,
and completion append as a remote activity. If local execution capacity is zero
or exhausted, the task remains eligible for remote workers according to the
backend's normal claiming rules.

---

# 7. Active Wait Indexes

History is for replay. Active wait indexes are for efficient wakeups.

```text
active_waits
  namespace
  workflow_id
  run_id
  wait_id
  command_id
  wait_kind
  wait_key
  ready_at
  state
  created_at
```

Indexes:

```text
timer index:
  ready_at -> run_id

activity index:
  activity_id -> run_id

signal index:
  workflow_id + signal_name -> run_id

child index:
  child_workflow_id + child_run_id -> parent_run_id

cancellation index:
  workflow_id -> run_id
```

Workers should not scan history to find ready workflows.

---

# 8. Backend Provider Trait

## 8.1 Core backend trait

The backend trait is a logical durability contract, not a SQLite-shaped API.

Provider implementations should optimize the happy path around appending compact durable records and updating the minimal indexes required to wake, query, and fence work. The API must not expose table names, SQL row ids, SQLite transaction modes, or any storage detail that would make Postgres, FoundationDB, DynamoDB, RocksDB, object-backed logs, or custom append logs second-class implementations.

```rust
#[async_trait::async_trait]
pub trait DurableBackend: Clone + Send + Sync + 'static {
    async fn start_workflow(
        &self,
        req: StartWorkflowRequest,
    ) -> durust::Result<StartWorkflowOutcome>;

    async fn cancel_workflow(
        &self,
        req: CancelWorkflowRequest,
    ) -> durust::Result<CancelWorkflowOutcome>;

    async fn current_time(&self) -> durust::Result<TimestampMs>;

    async fn claim_workflow_task(
        &self,
        worker_id: WorkerId,
        opts: ClaimWorkflowTaskOptions,
    ) -> durust::Result<Option<ClaimedWorkflowTask>>;

    async fn claim_workflow_tasks(
        &self,
        worker_id: WorkerId,
        opts: ClaimWorkflowTasksOptions,
    ) -> durust::Result<Vec<ClaimedWorkflowTask>>;

    async fn stream_history(
        &self,
        req: StreamHistoryRequest,
    ) -> durust::Result<HistoryChunk>;

    async fn stream_history_for_replay(
        &self,
        req: StreamHistoryRequest,
    ) -> durust::Result<HistoryChunk>;

    async fn hydrate_payload(&self, payload: PayloadRef) -> durust::Result<PayloadRef>;

    async fn hydrate_activity_map_result_manifest(
        &self,
        payload: PayloadRef,
    ) -> durust::Result<PayloadRef>;

    async fn hydrate_child_workflow_map_result_manifest(
        &self,
        payload: PayloadRef,
    ) -> durust::Result<PayloadRef>;

    async fn commit_workflow_task(
        &self,
        claim: WorkflowTaskClaim,
        batch: WorkflowTaskCommit,
    ) -> durust::Result<EventId>;

    async fn commit_workflow_tasks(
        &self,
        batch: WorkflowTaskCommitBatch,
    ) -> durust::Result<Vec<WorkflowTaskCommitBatchResult>>;

    async fn release_workflow_task(
        &self,
        claim: WorkflowTaskClaim,
        release: WorkflowTaskRelease,
    ) -> durust::Result<()>;

    async fn signal_workflow(
        &self,
        req: SignalWorkflowRequest,
    ) -> durust::Result<SignalWorkflowOutcome>;

    async fn read_signal_inbox(
        &self,
        req: ReadSignalInboxRequest,
    ) -> durust::Result<Option<SignalInboxRecord>>;

    async fn read_signal_inboxes(
        &self,
        req: ReadSignalInboxesRequest,
    ) -> durust::Result<Vec<Option<SignalInboxRecord>>>;

    async fn fire_due_timers(
        &self,
        req: FireDueTimersRequest,
    ) -> durust::Result<FireDueTimersOutcome>;

    async fn timeout_due_activities(
        &self,
        req: TimeoutDueActivitiesRequest,
    ) -> durust::Result<TimeoutDueActivitiesOutcome>;

    async fn claim_activity_task(
        &self,
        worker_id: WorkerId,
        opts: ClaimActivityOptions,
    ) -> durust::Result<Option<ClaimedActivityTask>>;

    async fn heartbeat_activity(
        &self,
        req: ActivityHeartbeatRequest,
    ) -> durust::Result<ActivityHeartbeatOutcome>;

    async fn complete_activity(
        &self,
        req: CompleteActivityRequest,
    ) -> durust::Result<CompleteActivityOutcome>;

    async fn fail_activity(
        &self,
        req: FailActivityRequest,
    ) -> durust::Result<FailActivityOutcome>;

    async fn dispatch_child_workflow_starts(
        &self,
        req: DispatchChildWorkflowStartsRequest,
    ) -> durust::Result<DispatchChildWorkflowStartsOutcome>;

    async fn query_projection(
        &self,
        req: QueryProjectionRequest,
    ) -> durust::Result<QueryProjectionOutcome>;

    async fn workflow_change_versions(
        &self,
        req: WorkflowChangeVersionsRequest,
    ) -> durust::Result<WorkflowChangeVersionsOutcome>;
}
```

`read_signal_inbox` is a live-tail read for workflow code that reaches `signal(...)` after replay has caught up. It must return a bounded result, usually one record, and it must not mark the signal consumed. `read_signal_inboxes` is the provider-neutral batch form for multiple live signal requests produced by one workflow poll; it returns one optional record per request in request order and has the same non-consuming semantics. Consumption happens only through `commit_workflow_task.consume_signals` in the same atomic commit that appends the corresponding `SignalConsumed` replay fact.

`release_workflow_task` hands a claimed task back without committing. The run
keeps the wake reason it was claimed with, so the next claim reports what a
fresh claim would have reported; `WorkflowTaskRelease` carries only the
visibility delay. A release whose claim token has been superseded leaves the
newer claim alone.

`query_projection` answers `NotFound` when no workflow has that id in the
namespace, `NoProjection` when the workflow exists and has published nothing,
and `Found` otherwise.

Claim options carry local worker capabilities so providers do not hand out tasks that the worker cannot execute:

```rust
pub struct ClaimWorkflowTaskOptions {
    pub namespace: Namespace,
    pub task_queue: TaskQueue,
    pub registered_workflow_types: Vec<WorkflowType>,
    pub lease_duration: Duration,
    pub shard_filter: Option<Vec<ShardId>>,
}

pub struct ClaimWorkflowTasksOptions {
    pub claim: ClaimWorkflowTaskOptions,
    pub limit: usize,
}

pub struct ClaimActivityOptions {
    pub namespace: Namespace,
    pub task_queue: TaskQueue,
    pub registered_activity_names: Vec<ActivityName>,
    pub lease_duration: Duration,
}
```

The provider should match both queue and registered type/name. If no matching task exists, it returns `Ok(None)`. A task for an unregistered type must remain claimable by another worker that advertises the matching capability.

An activity claim must be durable before the provider returns it, because it
starts an attempt that counts against the activity's retry policy. A provider may
lose a workflow-task claim to a power failure if every holder fails with it. The
task then becomes claimable again, as after a lease expiry. A later durable
commit must never reach the disk without the claims committed before it.

Batch claim and batch commit methods are a provider-neutral optimization
surface. Memory may implement them by looping over the one-at-a-time methods.
SQLite runs each batch in one transaction, so a batch costs one fsync, with a
savepoint per item. Postgres and other shard-native or log-backed provider
layouts should use them to reduce durable round trips. Every implementation
preserves the lease fencing, event ordering, and conflict semantics of
individual calls.
Providers may internally bulk-apply eligible batch items, such as non-terminal
single-run workflow commits that only append ordinary workflow-local events and
update provider-owned wait/activity/query indexes. Items that require broader
semantics, such as terminal handling, child workflow side effects, activity-map
state, change-marker indexing, or cancellation cleanup, may fall back to the
one-at-a-time path inside the same provider implementation.

Batch commit returns one result per input commit in input order:

```rust
pub struct WorkflowTaskCommitBatch {
    pub commits: Vec<WorkflowTaskCommitInput>,
}

pub struct WorkflowTaskCommitInput {
    pub claim: WorkflowTaskClaim,
    pub commit: WorkflowTaskCommit,
}

pub struct WorkflowTaskCommitBatchResult {
    pub claim: WorkflowTaskClaim,
    pub result: durust::Result<EventId>,
}
```

A per-item `Ok` carries that run's new history tail. Per-item `Error::StaleLease`
means the claim or owning shard lease was stale. Providers may fail the outer
batch result only when the batch could not be evaluated at all.

Batch activity claim and completion methods follow the same optimization
contract. Batch activity completion returns one result per input completion in
input order whenever the batch can be evaluated. Per-item
`CompleteActivityOutcome::AlreadyCompleted` preserves idempotent duplicate
completion behavior; per-item `Error::StaleLease`, `Error::RunNotFound`, or
`Error::TerminalWorkflow` report ordinary item-level fencing or workflow state.
Providers should reserve an outer batch error for transaction, storage, decode,
or other failures that prevent evaluating the batch safely.

## 8.2 Workflow task commit

```rust
pub struct WorkflowTaskCommit {
    pub append_events: Vec<NewHistoryEvent>,

    pub upsert_waits: Vec<WaitRecord>,
    pub delete_waits: Vec<WaitId>,

    pub schedule_activities: Vec<ActivityTask>,
    pub schedule_activity_maps: Vec<ActivityMapTask>,
    pub schedule_child_workflow_maps: Vec<ChildWorkflowMapTask>,
    pub start_child_workflows: Vec<ChildStartOutboxMessage>,

    pub consume_signals: Vec<SignalId>,
    pub cancel_commands: Vec<CommandId>,

    pub query_projection: Option<QueryProjectionUpdate>,
}
```

`upsert_waits`, `delete_waits`, and `consume_signals` are fenced to the claimed
run: a provider skips a wait record naming another run, and leaves a signal or
wait that belongs to another run untouched, so no commit can act on state the
claim does not own. The commit itself is still accepted. A wait update must
match both the command owner and the stored owner of the wait ID.

History commands, schedules, child starts and cancellations must belong to
the claim. An activity ID must derive from the submitted command. Only the
map engine can create item links. Reject malformed work atomically per
batch item, retaining valid siblings and the rejected item's existing lease.

```rust
pub struct ActivityMapTask {
    pub map_command_id: CommandId,
    pub activity_name: ActivityName,
    pub task_queue: TaskQueue,
    pub input_manifest: PayloadRef,
    pub result_manifest_name: String,
    pub max_in_flight: usize,
    pub start_to_close_timeout: Option<Duration>,
    pub heartbeat_timeout: Option<Duration>,
    pub retry_policy_ref: Option<PayloadRef>,
    pub options_hash: Sha256,
}

pub struct ActivityMapItemId {
    pub map_command_id: CommandId,
    pub item_ordinal: u64,
}
```

The provider persists a compact map descriptor and materializes item tasks from
manifest pages subject to `max_in_flight`. The root input manifest contains page
refs and page lengths; providers should load only the page needed for the item
range they are materializing. Result manifests are written as root-plus-page
payloads. The runtime contract is that each item is independently claimable,
lease-fenced, retryable, and completable by `ActivityMapItemId`, while workflow
history remains compact at the map-operation level.

```rust
pub struct ChildWorkflowMapTask {
    pub map_command_id: CommandId,
    pub workflow_name: WorkflowName,
    pub task_queue: TaskQueue,
    pub workflow_id_prefix: String,
    pub input_manifest: PayloadRef,
    pub result_manifest_name: String,
    pub max_in_flight: usize,
    pub parent_close_policy: ParentClosePolicy,
    pub failure_mode: ChildWorkflowMapFailureMode,
    pub options_hash: Sha256,
}
```

The provider persists a compact child-map descriptor and materializes child
workflow starts from manifest pages subject to `max_in_flight`. Map item child
starts reuse ordinary child workflow start semantics and idempotency, but they
are tagged with the map item ordinal. Terminal child events update the
provider-owned child-map item state and do not append per-item child lifecycle
facts to the parent history. The parent sees only the scheduled map and its
terminal map event.

`dispatch_child_workflow_starts` is the provider-neutral child-start handoff
drain for providers that cannot apply the child-side state in the same local
transaction as the parent workflow-task commit. It claims a bounded number of
durable child-start messages, starts each child idempotently, and appends the
corresponding `ChildWorkflowStarted` or `ChildWorkflowFailed` fact to the parent
run for ordinary child workflow commands. Map-item child starts skip those
per-item parent facts and update child-map state instead. Providers that keep
both parent and child state inside one transactional store boundary, such as
one Postgres database connection, may apply the child start and parent wake
event inline during `commit_workflow_task`; for those providers this drain is a
no-op. Providers must keep either path generic: the runtime chooses child
options and parent close policy; the provider only persists and dispatches
durable visibility.

## 8.3 Atomicity requirement

Every rejected provider mutation preserves authoritative state and ownership.
The memory provider stages fallible mutations against persistent ordered tables
and publishes the new roots only on success. In-place mutations validate before
their first write and perform no fallible operation afterward. Records and history share unchanged storage, so
rollback does not require copying the database or replaying undo operations.

The memory provider is a development, test, and deterministic simulation engine.
It must preserve the same atomicity, fencing, ordering, and idempotency contract
as persistent providers. Prefer a simple shared transaction boundary over
specialized throughput optimizations. Its performance gates protect practical
test execution and scaling with data size; production throughput goals are
evaluated on persistent providers.

The backend must atomically:

```text
1. verify workflow task fence token
2. append history events
3. update active waits
4. create activity tasks
5. create activity map descriptors
6. create child workflow map descriptors
7. enqueue child handoff messages or apply inline child starts
8. consume signals
9. update query projection
10. mark workflow ready/not ready
```

The fence token is the whole fence. A provider rejects a commit whose token no
longer owns the run with `Error::StaleLease`, and checks nothing else.

That is sufficient because of a property every provider must uphold: **an actor
that appends a replay-window event without holding the claim must revoke the
claim in the same transaction.** The window is the events replay matches
positionally — the command events, the markers, and the terminal events. Only
`cancel_workflow` and the two parent-close paths append one from outside a
claim, and all three revoke. Everything else a provider appends concurrently —
activity results, fired timers, child terminals — is a fact keyed by command
sequence, which replay looks up rather than matching in sequence, so it cannot
contradict a task that never observed it.

A commit must not consume readiness that arrived underneath it. A provider
records the run's tail when it hands out a claim and compares it at commit: if
the tail has moved, facts landed that this task never saw, and the run keeps its
standing wake reason so the next task picks them up.

## 8.4 Append-journal provider shape

The preferred storage shape follows the runtime's performance goal: accepted mutations append to a journal/log in the happy path, with operational indexes maintained as derived state.

Provider requirements:

```text
append accepted workflow-visible facts in event_id order
append external completions and signals idempotently
atomically update active wait, ready, lease, idempotency, and query indexes
stream ordered history by run without loading the full log
allow implementation-specific compaction outside the runtime contract
```

The runtime contract is append journal only. Backends may keep caches, materialized indexes, or compacted internal representations, but workflow recovery must be based on the start input plus the ordered append history. Provider conformance should prove that deleting in-memory runtime state and replaying from the append history is sufficient.

A SQLite implementation is required for tests and local development. It should exercise the same backend trait and append-journal semantics as production providers, but its schema must not define the public provider abstraction.

The TypeScript native binding loads provider-specific dependencies only when
that provider is constructed. Memory and Postgres use an addon without SQLite;
`NativeBackend.sqlite()` loads a companion addon linked to the system SQLite
shared library. Both addons ship in the same platform package and share the
binding implementation. SQLite is not bundled, and using another provider does
not require installing it.

## 8.5 Scale-out, shards, and outbox handoff

Mega-scale providers should partition runtime state by logical shards.

Shard key:

```text
namespace
+ workflow_id
```

Default v1 Postgres shard assignment:

```text
shard_id = hash(namespace, workflow_id) % logical_shards
```

Run IDs must record or be resolvable to the owning shard, but the default v1
route is workflow-identity based rather than run-ID based. This keeps signals,
queries, continue-as-new, and default child workflow IDs shard-stable.

The authoritative execution state for one workflow run should live on one logical shard:

```text
workflow instance row
append history for the run
active waits
ready workflow task row
signal inbox for the run
activity map descriptors owned by the run
child outbox rows owned by the run
idempotency records scoped to the run
query projection for the run
```

This keeps `commit_workflow_task` shard-local. The provider must not require a distributed transaction to commit a normal workflow task.

Worker/runtime scale-out knobs bound provider pressure and write-combining
latency:

```rust
pub struct WorkerConcurrencyOptions {
    pub max_concurrent_workflow_tasks: usize,
    pub workflow_task_prefetch_limit: usize,
    pub workflow_task_commit_batch_size: usize,
    pub workflow_task_commit_max_delay: Duration,
    pub shard_filter: Option<Vec<ShardId>>,
    pub max_concurrent_payload_hydrations: usize,
}
```

These options affect provider polling, buffering, and commit grouping only.
They must not introduce wall-clock reads, native async scheduling choices, or
other nondeterminism inside workflow replay or workflow code.

Workers claim shard leases or queue leases depending on provider design:

```rust
pub struct ShardLease {
    pub shard_id: ShardId,
    pub owner_id: WorkerId,
    pub lease_epoch: u64,
    pub lease_until: Timestamp,
}
```

Provider implementations may expose shard leasing internally rather than in the public runtime API, but conformance must prove stale lease owners cannot commit workflow tasks, activity completions, or map item completions.

Cross-shard operations that cannot be applied inside one local provider
transaction use transactional outbox/inbox handoff:

```text
1. Source shard commits local workflow state and an outbox message atomically.
2. Dispatcher reads undispatched outbox messages.
3. Dispatcher delivers to the target shard inbox idempotently.
4. Target shard applies the message and writes any target-side state.
5. Source shard records dispatch/ack state idempotently.
```

Use outbox/inbox handoff when these operations cross a non-atomic provider
boundary:

```text
parent starting child on another shard
child completion notifying parent on another shard
parent cancellation propagating to child on another shard
signal routing when the caller lands on a non-owner shard
activity map item completion routed back to owner shard if item execution is partitioned elsewhere
```

If a provider maps multiple logical shards into one transactional database
boundary, it may update both logical shards directly in the same transaction
instead of using an outbox. This is valid only when the commit is a normal local
database transaction, not a distributed transaction across independent stores.
The provider must still preserve stable command identity, idempotency, fencing,
and deterministic history order.

Outbox message identity must be stable:

```text
source_shard_id
+ source_run_id
+ command_id
+ message_kind
+ target_run_id or target_key
```

Target inbox application must be idempotent. Dispatchers may crash, retry, duplicate messages, or deliver messages out of order. Correctness comes from stable message identity, target-side idempotency, and source/target shard-local commits.

Cross-shard handoff affects visibility latency, not correctness. A committed source outbox row is enough to recover and eventually deliver the message.

Physical partitions are provider implementation details. Logical shards are the runtime scaling unit; providers may map many logical shards onto a database partition, Kafka partition, RocksDB instance, or object-backed log segment.

---

# 9. External Event Appends

External completions may append history independently of workflow-task commits.

Examples:

```text
activity completes
timer fires
child completes
workflow receives cancellation
```

These appends must be atomic and idempotent.

Example activity completion:

```text
1. verify activity exists
2. verify activity not already terminal
3. write ActivityCompleted event to workflow history
4. delete/update activity active wait
5. mark workflow ready
6. store activity result payload
```

A valid lease may still commit against the claimed replay target. A concurrent completion beyond that target queues a later wake under §8.3.

---

# 10. Signals

## 10.1 Signal send

The durable identity of a delivery is (namespace, workflow ID, signal ID).
The current run reads the logical inbox in received order. Continue-as-new
switches the current run atomically without rewriting any inbox row. Each
consumption stays in the journal of the consuming run. Every recorded
receive must match before a task can publish its commit. Final close retains
undelivered signals and drops consumed deduplication rows (§19.1).

Stop old writers before opening an older SQLite database or Postgres v6
schema for upgrade. An old signal whose run no longer identifies a workflow
requires operator reconciliation from a backup or delivery log. The upgrade
fails atomically in this case. Never infer ownership from a signal name or
delivery order.

External signal send writes to durable inbox:

```text
signals
  workflow_id
  run_id
  signal_id
  signal_name
  payload_ref
  idempotency_key
  received_sequence
  consumed_at
```

If matching active signal wait exists:

```text
mark workflow ready
```

Do not necessarily append to replay history yet.

## 10.2 Signal consume

When workflow code executes:

```rust
let approval = durust::signal::<Approval>("approved").await?;
```

At tail, if a matching signal is available:

```text
1. read lowest received_sequence matching signal with read_signal_inbox
2. return payload to workflow and buffer SignalConsumed
3. commit SignalConsumed and consume signal_id atomically
```

During replay:

```text
SignalConsumed event returns the recorded payload.
```

This keeps unconsumed signals out of replay history.

If multiple matching signals are already waiting, the runtime must not load them all as part of recovery. Each `signal(...).await` consumes at most one matching signal.

---

# 11. Timers

Core timers are UTC instants.

```rust
durust::sleep(Duration::from_secs(30)).await;
durust::sleep_until(deadline_utc).await;
```

Scheduling appends:

```text
TimerStarted { command_id, fire_at }
```

Timer service later appends:

```text
TimerFired { command_id, fired_at }
```

Replay validates `TimerStarted` and returns when `TimerFired` is reached.

A pending timer is an active wait index row, not a future history row. Recovery streams `TimerStarted` and any committed `TimerFired` event at or below the claimed replay target. If the timer fires after that target while recovery is running, the timer service appends `TimerFired` as a later event; the current workflow task will catch it through a later wakeup or a commit conflict.

A due-timer scan must never append `TimerFired` to a run that has reached a
terminal event. §19.1 already requires the terminal transition to delete the
run's waits in the same transaction, so a wait outliving its run is a defect
rather than a state to handle; the scan checks anyway, because the failure mode
is not a resurrected run — the next claim still refuses a closed run — but a
history with an event past its terminal event, which every replay, audit and
cleanup path assumes cannot exist. A wait skipped for this reason is skipped,
not deleted: deleting it would hide the defect the cleanup is supposed to have
prevented.

Firing due timers is the timer service's obligation. A worker may also scan for
due timers, and by default it does, but that is worker configuration rather than
a durability guarantee: no run depends on any particular worker scanning, and a
deployment may turn it off on every worker once a timer service is running.
Because the guarantee does not rest on it, the scan is paced by elapsed time
rather than by the worker's task rate, with per-worker jitter derived from the
worker id so a fleet does not scan in lockstep. Timer latency is therefore
bounded by the scan interval and not by how busy any worker is, and provider
load from scanning is bounded by fleet size rather than by throughput. The same
holds for reaping activities past their start-to-close deadline.

This opt-out covers the due-timer and activity-deadline scan, and nothing else.
It is legitimate only because a timer service discharges the obligation instead;
it is not a general licence to disable maintenance. A worker's maintenance loop
may carry other work that nothing else in a deployment performs — the Rust
worker also drains a provider's child-workflow start outbox where one exists,
and no timer service touches that hook — and such work is not optional. The
built-in providers start children inside the commit that requests them, so
their drain finds nothing; the hook stays for a provider whose child rows live
across a transactional boundary. §1.2 states the general rule: an
option may change *when* durable work happens, never *whether* work that nothing
else discharges happens at all.

For wall-clock schedules, require explicit timezone ambiguity policies:

```rust
durust::schedule::daily_at("America/Los_Angeles", LocalTime::from_hms(9, 0, 0))
    .on_ambiguous_time(AmbiguousTimePolicy::Earlier)
    .on_nonexistent_time(NonexistentTimePolicy::NextValid);
```

---

# 12. Select

Do not use `tokio::select!`.

Provide:

```rust
let outcome = durust::select! {
    approval = durust::signal::<Approval>("approved") => {
        ApprovalOutcome::Approved(approval?)
    }

    cancel = durust::signal::<Cancel>("cancel") => {
        ApprovalOutcome::Cancelled(cancel?)
    }

    _ = durust::sleep_until(deadline) => {
        ApprovalOutcome::TimedOut
    }
};
```

Branches may wait on any durable future:

```text
activity completion
signal receive
timer fire
child start
child result
workflow cancellation
future created by deterministic workflow-local spawn
```

Semantics:

```text
1. The select reserves its own command_seq before any branch registers, so a
   two-branch select numbers select, branch, branch.
2. The reservation happens on the select's first evaluation whether or not any
   branch is ready, so a workflow task in which the select parks still consumes
   the number.
3. Branches are registered in lexical order.
4. Each branch creates a deterministic command/wait.
5. The selected winner's branch ordinal is recorded in history.
6. Replay uses the recorded branch ordinal to evaluate the same branch body.
7. Losing waits are cancelled or ignored according to policy.
```

Rules 1 and 2 are normative rather than incidental. The command sequence is
durable: a runtime that allocated the select's number after resolving a winner
would number the same program's branches one lower and would burn nothing at
all in a task that parked, so its histories and the other's could not be
replayed across a select in either direction. Both runtimes reserve first.

The value returned by `select!` is the value returned by the winning branch body. Branches should usually return an explicit enum when the caller needs to know which path won:

```rust
enum ApprovalOutcome {
    Approved(Approval),
    Cancelled(Cancel),
    TimedOut,
}
```

A signal named `cancel` is just a user-defined signal. It does not automatically cancel or fail the workflow. The workflow is cancelled only when an external cancellation request is recorded or when user code maps a signal into a terminal return/error.

Replay event:

```rust
SelectWinner {
    select_command_id: CommandId,
    branch_ordinal: u32,
    branches_digest: String, // "select:{branch_count}"
}
```

Tie-break, applied only when the select first runs:

```text
1. earliest history event id
2. lexical branch order
```

Replay does not re-apply it. The recorded `branch_ordinal` is authoritative:
replay drives that branch to its result and cancels the rest. Recomputing the
tie-break would order the winning fact against every other branch's by arrival,
which holds only while nothing unrelated can be appended to the run between a
task's claim and its commit — a constraint the commit fence deliberately does
not impose (§8.3).

`branches_digest` is structural: it records only the branch count
(`select:{count}`; `select_all` records `select_all:{count}`), so benign
refactors of branch source text replay cleanly. Reordering or swapping
branches is detected through the recorded winner ordinal and the per-command
fingerprints of the branch commands, and a changed branch count fails digest
validation as nondeterminism.

---

## 12.1. Persisted identity and worker upgrades

Both runtimes key timer and signal waits by `run:seq:kind`. The signal
schema upgrade rewrites a legacy `run:kind:seq` key only when the stored
run, kind and command sequence reproduce that exact key. A collision
aborts the upgrade. Stop older workers before migration.

Activity option digests use SHA-256 of compact UTF-8 JSON in the order
`taskQueue, retryPolicy, startToCloseTimeoutMs, heartbeatTimeoutMs`.
The queue defaults to the logical `default`. Retry fields are
`initialIntervalMs, maxIntervalMs, maxAttempts, backoffCoefficient,
nonRetryableErrorTypes` in that order. Use whole milliseconds and safe
integers for counts and durations. An absent timeout is null. Rust retains
its named MessagePack encoding for higher precision or range. Child
identities containing ambiguous field separators use ordered JSON tuples.

For inline map inputs, `map-v1:` prefixes SHA-256 of the decimal item count
and a colon, followed by each page's decimal length and a colon, followed
by its ordered items. Each item contributes the codec name, a colon,
decimal byte count, a colon and the exact encoded bytes. Pin page size and
item codec in both runtimes. Opaque references retain their payload digest.

New workers read old histories in the language that wrote them. Rust checks
the original MessagePack option digest on mismatch. TypeScript verifies
legacy select key hashes against the ordered keys. Keep these runs on their
original runtime until completion or continuation. Drain legacy child names
containing reserved separators before upgrade. Do not run old readers on
new writes. For mixed workers, pin codecs, payload schemas, object field
order and command order. A handoff never rewrites the journal.

# 13. Child Workflows

Spawn and wait:

```rust
let child = durust::child!(ship_order(input))
    .workflow_id(format!("ship/{}", order_id))
    .parent_close_policy(ParentClosePolicy::Cancel)
    .spawn()
    .await?;

let shipment = child.result().await?;
```

Spawn and let the parent exit without cancelling the child:

```rust
let child = durust::child!(send_receipt(input))
    .workflow_id(format!("receipt/{}", order_id))
    .parent_close_policy(ParentClosePolicy::Abandon)
    .spawn()
    .await?;

durust::publish(&OrderView {
    receipt_run_id: Some(child.run_id().clone()),
    ..view
})?;
```

Events:

```text
ChildWorkflowStartRequested
ChildWorkflowStarted
ChildWorkflowCompleted
ChildWorkflowFailed
```

A provider whose parent and child rows share one transaction starts the child
inside the parent's commit, which is what every built-in provider does:

```text
1. Parent workflow task appends ChildWorkflowStartRequested.
2. The same commit starts the child idempotently and appends
   ChildWorkflowStarted to the parent.
3. Child completion appends ChildWorkflowCompleted to the parent.
```

A provider whose child rows live across a transactional boundary uses an
outbox/inbox handoff instead of a distributed transaction:

```text
1. Parent workflow task appends ChildWorkflowStartRequested.
2. The commit writes a child-start outbox message.
3. A dispatcher (the worker's drain) starts the child idempotently.
4. The dispatcher appends ChildWorkflowStarted to the parent.
5. Child completion appends ChildWorkflowCompleted to the parent.
```

`spawn().await` resolves after `ChildWorkflowStarted`.

`result().await` resolves after child completion.

Parent close policy:

```rust
pub enum ParentClosePolicy {
    Cancel,
    Abandon,
}
```

`Cancel` is the default. When the parent reaches a terminal state, running children with `Cancel` receive a cancellation request. Children with `Abandon` keep running and can be observed through their own workflow id/run id or an explicit query/projection written by the parent before exit.

Each closing run applies its outgoing close policy, including a cancelled
descendant, a failed map item and a run that continues as new. Continuation
preserves its incoming parent link. Cancellation descends through Cancel
edges and stops at Abandon. Fencing, wait removal and terminal events for
the affected subtree commit atomically. Descendant cancellation during a
parent close does not notify that already closing parent.

The child start itself must be durable before `spawn().await` returns. A parent that exits after `spawn().await` and before `result().await` must apply the configured parent close policy; it must not silently orphan a child unless `Abandon` was requested.

---

# 14. Query Model

Because workflow locals live inside an opaque Rust future, generic low-latency queries should use explicit projections.

```rust
#[derive(Serialize, Deserialize)]
pub struct OrderView {
    pub status: OrderStatus,
    pub quote: Option<QuoteSummary>,
}

durust::publish(&view)?;
```

Query handler:

```rust
#[durust::query(workflow = order)]
pub fn status(view: &OrderView) -> OrderStatus {
    view.status.clone()
}
```

Query reads:

```text
latest committed query projection
```

No replay required.

Queries are not durable workflow futures. They should not be called from workflow code, participate in `select!`, or change workflow state. Workflow code updates queryable state with `durust::publish(&view)`, and external callers read the latest committed projection through generated query APIs.

Projection queries are the query model. They read committed query state and avoid replaying workflow code for user-facing reads.

---

# 15. Versioning and Patching

This is the key part for safe workflow code changes without keeping old worker binaries online.

Temporal’s Go SDK `GetVersion` records a marker in Event History for new executions, and future calls for that change ID return the recorded version; workflows that had already passed the call before it was introduced return `DefaultVersion`, while new workflows return the newer max version. ([Temporal Docs][3])

Implement the same concept.

## 15.1 API

```rust
pub const DEFAULT_VERSION: i32 = -1;

let v = durust::get_version("charge-flow", DEFAULT_VERSION, 2).await?;

match v {
    DEFAULT_VERSION => {
        // old path
    }

    1 => {
        // version 1 path
    }

    2 => {
        // new path
    }

    _ => unreachable!(),
}
```

Boolean sugar:

```rust
if durust::patched("new-charge-flow").await? {
    // new path
} else {
    // old path
}
```

Deprecation bridge:

```rust
durust::deprecate_patch("new-charge-flow").await?;
```

## 15.2 `get_version` semantics

```rust
durust::get_version(change_id, min_supported, max_supported)
```

During replay:

```text
If VersionMarker(change_id, version) exists:
    if version < min_supported or version > max_supported:
        fail with UnsupportedWorkflowVersion
    return version

If no marker exists and replay cursor is not at tail:
    if DEFAULT_VERSION < min_supported:
        fail with UnsupportedWorkflowVersion
    return DEFAULT_VERSION

If replay cursor is at tail:
    append VersionMarker(change_id, max_supported)
    return max_supported
```

The marker is part of command history and participates in deterministic replay.
Markers are matched positionally like every other command, and one marker is
recorded per call, so a change id consulted twice records two markers.
`get_version` returns an awaitable result. At a loaded-window boundary, the
runtime parks the call until the next bounded chunk arrives. It allocates no
command id and records no marker until the positional replay decision is known.

Unsupported workflow versions and marker-order mismatches abort the workflow
task without appending `WorkflowFailed`; the worker releases the task with
retry backoff just like nondeterminism.

## 15.3 `patched` semantics

```rust
durust::patched("id")
```

Equivalent to:

```rust
durust::get_version("id", DEFAULT_VERSION, 1).await? != DEFAULT_VERSION
```

## 15.4 Deployment flow

### Stage 1: original code

```rust
let result = durust::call_activity!(activity_a(input)).await?;
```

### Stage 2: patch in new code

```rust
if durust::patched("replace-a-with-b").await? {
    let result = durust::call_activity!(activity_b(input)).await?;
} else {
    let result = durust::call_activity!(activity_a(input)).await?;
}
```

One new worker binary can handle both old and new executions.

No old worker binary needs to stay online.

### Stage 3: after no open workflows need the old branch

```rust
durust::deprecate_patch("replace-a-with-b").await?;

let result = durust::call_activity!(activity_b(input)).await?;
```

### Stage 4: after no histories with the patch marker remain relevant

```rust
let result = durust::call_activity!(activity_b(input)).await?;
```

Temporal documents the same general patching lifecycle: introduce the patch branch, later deprecate it, and only remove the deprecation bridge after old executions are gone. ([Temporal Docs][2])

Important limitation:

```text
Patching removes the need to keep old worker binaries online.
It does not remove the need to keep old branch code until no open histories need that branch.
```

That is unavoidable with deterministic replay.

## 15.5 Version marker index

Maintain an index so users know when it is safe to remove branches:

```text
workflow_change_versions
  namespace
  workflow_type
  workflow_id
  run_id
  change_id
  version
  marker_kind
  command_seq
  status
  first_event_id
  last_seen_at
```

CLI:

```text
cargo durable versions list order
cargo durable versions check --change-id replace-a-with-b
cargo durable versions safe-to-remove --change-id replace-a-with-b
```

---

# 16. Determinism Rules

Replay-first removes macro-lowering fragility, but workflow code still must be deterministic.

Forbidden in workflow code:

```rust
tokio::time::sleep(...)
tokio::select! { ... }
tokio::spawn(...)
std::time::SystemTime::now()
std::time::Instant::now()
rand::random()
reqwest::get(...).await
db.query(...).await
ordinary_future.await
HashMap iteration for command-producing logic
```

Use durable replacements:

```rust
durust::sleep(...)
durust::select! { ... }
durust::spawn(...)
durust::now()
durust::side_effect(...).await
durust::call_activity!(...)
BTreeMap or sorted Vec
```

Durable APIs are not re-entrant. In both runtimes a durable API fails the
workflow task with an explicit error when it is called from inside a
`side_effect`/`sideEffect` closure, from a `Serialize` impl, `toJSON()`,
`valueOf()`, or schema `encode()` that a durable API invokes while converting
user-supplied values, or from any other callback a durable API invokes. The Rust
runtime rejects the same nesting for activity APIs called from inside an activity
API's callback.

The map-manifest builders are the exception, in both runtimes. They allocate no
command and hold no context borrow across caller code, so the iterator adapters
and item conversions the caller supplies run outside the guarded window. A
durable API called from one of them is legal: its command is allocated and
appended before the map command that consumes the manifest exists, in record and
replay alike.

Converting a workflow's returned output is not a durable API call, and the
runtimes differ on it — sharply, and in the run's final outcome rather than in
timing.

TypeScript rejects a durable API called from the output's `toJSON()` or schema
`encode()`, appends no marker, and **commits a terminal `WorkflowFailed`**. Note
what that is not: this is *not* "failing the task" in the sense §4.2 defines,
where nothing terminal is appended and the next claim replays the run. The run
is over and cannot be recovered by a redeploy. The mechanism is also not the
re-entrancy guard — output conversion runs in a continuation attached outside
the workflow's `AsyncLocalStorage` scope, so the call finds no workflow context
at all and fails as an unawaited durable call — but the observable contract this
section fixes is the absence of a marker ahead of the terminal event, and that
holds whichever mechanism enforces it.

Rust rejects the same call by a different mechanism: the output is encoded
under the context borrow (`encode_workflow_output`), so the nested durable API
trips the re-entrancy guard and the task fails as `Error::TaskPanic` with
nothing committed. Both runtimes leave the run open with its history intact;
`PARITY.md` row 4 names the test on each side.

Rejection everywhere else is forced by command order. A durable API allocates its
command sequence number before it runs user code and appends its command event
after, so a nested call appends ahead of the call that contains it:

```text
side_effect("make-id", || { patched("add-fee"); ... })

    allocate command seq N          side effect
    run closure
        allocate command seq N+1    version marker
        append VersionMarker(N+1)
    append SideEffectMarker(N)

recorded order: [VersionMarker(N+1), SideEffectMarker(N)]
replay expects: [SideEffectMarker(N), VersionMarker(N+1)]
```

No replay of the same code can reproduce the recorded order, so the run would be
permanently unreplayable. Compute the durable value first and call the durable
API outside the callback.

Strict mode is a fail-closed variant of the lint layer:

```rust
#[durust::workflow(strict)]
```

Strict mode is not implemented yet. Until it ships, the `strict` argument is
rejected at compile time with an explicit error so a build can never silently
claim strict guarantees it does not have. When implemented, strict mode should
reject:

```text
unknown .await
tokio APIs
system time
randomness
native spawn
native select
known network/database calls
```

Diagnostics should point to the offending expression and suggest the durable replacement:

```text
tokio::time::sleep      -> durust::sleep
std::time::Instant::now -> durust::now
std::time::SystemTime   -> durust::now
tokio::select!          -> durust::select!
tokio::spawn            -> durust::spawn or durust::join!
rand/uuid generation    -> durust::side_effect(...).await
direct network/db calls -> durust::call_activity!
```

The lint is intentionally a guardrail, not the correctness mechanism. It may miss nondeterminism hidden behind helper functions, aliases, trait dispatch, dependencies, or data-structure iteration that is not syntactically obvious. Correctness still depends on replay and command fingerprint checks detecting divergent durable command sequences.

---

# 17. Side Effects and Workflow Time

## 17.1 Deterministic time

```rust
let now = durust::now().await?;
```

`durust::now()` (TypeScript `now()`) returns deterministic workflow time: the provider clock the evaluating task observed, recorded as a `SideEffectMarker` under the key `durust.now`, so every replay returns the recorded value and each call records its own marker.

## 17.2 Side effect marker

```rust
let id = durust::side_effect("make-id", || Uuid::new_v4()).await?;
```

Behavior:

```text
Replay with marker:
    return recorded value

At tail:
    run closure
    append SideEffectMarker
    return value
```

`SideEffectMarker` payloads are small inline facts. They are capped at 8 KiB and
are never offloaded to blob storage, so replay can return the recorded value
without async blob hydration. Larger values should be produced by activities or
ordinary payload-ref APIs.

The closure may run again if the workflow task crashes before commit, so it must
not perform external side effects. External side effects belong in activities.

The closure is synchronous. The marker records the closure's return value at the
moment the closure returns, so a closure returning a future or a promise would
record that object rather than the value it resolves to, and every replay would
return the recorded encoding of the unresolved object. Rust's `FnOnce() -> T`
cannot be asynchronous by construction; the TypeScript runtime rejects a
`sideEffect` callback that returns a thenable and fails the workflow task.
Asynchronous work belongs in activities.

Durable APIs are not re-entrant and must not be called from inside the closure.

---

# 18. Payload Offloading

Every event payload is a `PayloadRef`.

The public workflow, activity, signal, child, and query APIs are blind to inline versus blob storage. User code passes and receives typed payloads. The durability provider implementation owns serialization, compression metadata, encryption metadata, inline/blob selection, blob upload/download, and `PayloadRef` persistence.

```rust
pub enum PayloadRef {
    Inline {
        codec: CodecId,
        schema_fingerprint: SchemaFingerprint,
        compression: CompressionId,
        encryption: Option<EncryptionMetadata>,
        bytes: Bytes,
    },

    Blob {
        codec: CodecId,
        schema_fingerprint: SchemaFingerprint,
        compression: CompressionId,
        encryption: Option<EncryptionMetadata>,
        digest: Sha256Digest,
        size: u64,
        uri: String,
    },
}
```

A `PayloadRef` that is itself stored inside a payload (a map manifest's pages,
a page's items, a child map outcome's result or failure details) is encoded in
one shape by both runtimes: a `kind`-tagged object with camelCase fields
(`schemaFingerprint`, `encryption` as `null` when absent) and inline `bytes`
as a byte string in MessagePack or an array of byte values in JSON. The
`itemCount` and `pageLengths` manifest fields and the `errorType`,
`nonRetryable`, and optional `details` failure fields follow the same
convention, so a manifest written by one runtime is readable by the other's
provider.

Pipeline:

```text
serde encode with configured codec
compression = none
optional encryption metadata
inline if small
blob if large
```

Default durable payload codec:

```text
MessagePack via rmp-serde
```

Supported codec policy:

```text
MessagePack:
  default durable payload codec.
  Serde-native, compact, fast, and portable.

JSON:
  supported for debugging, export, CLI inspection, and explicit provider config.
  not the default durable payload codec.
```

Default inline threshold:

```text
4 KiB to 16 KiB, backend configurable
```

Provider config should expose this as an explicit knob:

```rust
pub struct PayloadStorageConfig {
    pub codec: CodecId,
    pub inline_threshold_bytes: usize,
    pub blob_store: Option<BlobStoreConfig>,
}

pub enum CodecId {
    MessagePack,
    Json,
}

#[non_exhaustive]
pub enum BlobStoreConfig {
    LocalDirectory {
        root: PathBuf,
        prefix: String,
    },
}
```

Production object-store target:

```rust
pub trait PayloadBlobStore {
    fn put_payload_blob(&self, digest: String, bytes: Vec<u8>) -> BoxFuture<'static, Result<String>>;
    fn get_payload_blob(&self, digest: String) -> BoxFuture<'static, Result<Vec<u8>>>;
    fn payload_blob_exists(&self, digest: String) -> BoxFuture<'static, Result<bool>>;
    fn list_payload_blobs(&self) -> BoxFuture<'static, Result<BTreeMap<String, TimestampMs>>>;
    fn delete_payload_blob(&self, digest: String) -> BoxFuture<'static, Result<()>>;
    fn owns_payload_blob_uri(&self, uri: &str) -> bool;
}

pub struct PayloadBackend<B, S> {
    inner: B,
    blob_store: S,
}

pub struct S3BlobStoreConfig {
    pub bucket: String,
    pub endpoint: String,
    pub region: String,
    pub prefix: String,
    pub access_key_id: String,
    pub secret_access_key: String,
}
```

Providers must implement `MessagePack` and `Json`. `MessagePack` is the default for durable payloads. `Json` is required for debug/export flows and explicit provider configuration.

Payload refs reserve compression metadata, but the current runtime writes
`CompressionId::None` and does not expose a compression policy. Compression is a
provider option to add only with explicit corpus, network, storage, and CPU
evidence; it is not part of the 0007 payload-offload contract.

Durability implementation docs should recommend offloading larger workflow
inputs, activity parameters, activity results, signals, child results, and query
projections to object storage such as S3, then storing only a `PayloadRef` in
the durable store. Side-effect markers are excluded because they are capped
inline facts. Large DB rows reduce write throughput, increase WAL/journal
pressure, and make hot indexes and history scans more expensive.

The inline threshold is a performance default, not a correctness boundary. Backends may choose a smaller limit for databases where row size strongly affects write amplification.

Concrete durability providers may implement provider-owned blob storage, such as
SQLite row blobs or a local-directory object store for deterministic tests and
local deployments. Production object stores should be provider-agnostic: wrap the
durability provider in `PayloadBackend<B, S>`, where `S` is an async
`PayloadBlobStore` such as `S3BlobStore`. The wrapper uploads external payloads
before delegating durable writes to the inner provider and hydrates external
`PayloadRef::Blob` values after reads.

Blob URI ownership is exclusive and total: every blob ref has exactly one owner,
identified by its URI scheme. A concrete provider validates, hydrates, and
garbage-collects only refs carrying its own scheme(s) and persists every other
scheme opaquely; it must not know S3, signing, endpoints, retry policy,
or the set of schemes other layers use. A ref whose scheme no layer owns commits
and persists unchanged and surfaces an error only when hydration is attempted at
the outermost payload layer.

Tests should use a local S3-compatible service so
`PayloadBackend<SqliteBackend, S3BlobStore>` behavior is covered without
depending on AWS.

Provider conformance should test both inline and blob-backed payloads through the same public API so application code cannot accidentally depend on where the bytes are stored. Conformance should force both paths by setting a tiny inline threshold and then a larger threshold.

Replay streaming has a separate contract from public reads. Public
`stream_history` returns provider-hydrated payloads for compatibility with
debugging, inspection, and conformance helpers. Worker replay uses
`stream_history_for_replay`, which must preserve compact `PayloadRef::Blob`
values and avoid fetching large payload bytes until workflow execution reaches a
payload-observing operation. When the runtime observes such a payload, the
worker calls `hydrate_payload` or, for paged activity-map result manifests,
`hydrate_activity_map_result_manifest` or
`hydrate_child_workflow_map_result_manifest` at an explicit async boundary
before polling the workflow again. Manifest hydration runs even when the root
manifest is inline: each manifest level offloads independently by size, so an
inline root can still hold blob-backed pages or item results. Only plain
payloads short-circuit hydration when inline. Workflow polling must not perform
hidden object-store or database I/O.

The TypeScript worker requests a compact claim with `demandDriven`. A
provider accepting this mode echoes the flag and omits eager history and
inbox entries. A provider omitting the flag retains the legacy claim
contract. The native Postgres adapter disables provider claim prefetch
because the worker streams its own range. Rust Postgres clients retain
prefetch by default. This setting cannot change the lease or replay target.
The native replay stream preserves command inputs as references
and hydrates workflow-visible result, failure, marker and consumption
values by chunk. Hydrated values awaiting observation may remain in ready
indexes. A cached execution validates each contiguous chunk and defers
resuming waiters until the whole suffix reaches the target. Any failed
stream discards the staged execution.

After replay, the worker requests only distinct pending signal names, in
registration order, in groups of at most 32. A name yields at most one
FIFO head per task. Reads leave the inbox unchanged. Only the accepted
commit consumes a signal. Discard unused heads at that boundary.

Providers should expose generic payload garbage collection for provider-owned
blob stores. GC treats workflow history, activity tasks, activity map manifests
and results, child workflow map manifests and results, child outbox entries,
signal inbox rows, and query projections as roots. A dry-run mode must report
retained and deleted blob counts without mutating storage. Counts are for blobs
owned by the GC target: concrete providers count provider-owned blobs, while
wrapper GC counts wrapper-owned object-store blobs.

External blob collection requires a dedicated directory, prefix or store.
Before deleting, verify that this database alone owns **every** digest in it,
including objects from older deployments and any backups that still need them.
Set `exclusive_store: true` (TypeScript `exclusiveStore: true`) only after
verifying this operationally. Durust cannot discover other databases. Shared
and unverified stores support dry runs only. Migrate a legacy deployment by
copying its objects into a private prefix and verifying all references there
before enabling collection. Never infer ownership from age or writer inactivity.
Local and S3 sweeps consider only canonical lowercase SHA-256 digest names.

Destructive payload GC is an offline operation. The caller must stop and drain
all writers that can publish references into the target provider or shared blob
store, keep them stopped through the sweep, and set
`PayloadGarbageCollectionRequest::writers_quiescent = true`. This includes
clients, workers, maintenance services, pending uploads, other processes, and
other providers sharing the store. A provider rejects a destructive request
without this explicit assertion before reading roots or deleting anything.
Dry runs remain available online; their counts describe a snapshot and are not
a promise about a later sweep. The native TypeScript option is
`writersQuiescent: true`.

A grace period is a retention policy, not a writer/collector exclusion protocol.
`min_age` (default one hour) retains young orphans even during offline collection.
Neither a timestamp refresh nor a pre-delete HEAD closes the gap between a root
snapshot and a concurrent reference commit, especially when a writer reuses an
old content-addressed object. Durust does not offer destructive online GC without
a transactional publication/reclamation protocol.

Local-directory blob publication syncs the file before publishing its name, and
syncs the containing directory and its ancestor entries before returning success.
A deduplicated put crosses the same file and directory durability barriers.
Failures propagate before a provider commits the reference. These guarantees
require a filesystem and storage stack that honor file and directory sync and
atomic rename; clean process restart alone does not establish power-loss safety.

Reachability marks leaf blobs from the ref's digest alone; only manifest
containers load, because traversal needs their contents. If a committed
reachable container is missing or fails digest/size validation, GC must fail
rather than deleting unrelated blobs. Object-store deletes (decorator blob
stores and the SQLite local directory) continue past individual failures: the
failure count is reported in the outcome and the blob remains a candidate for
the next run. SQL-provider row deletes run inside the sweep's transaction and
abort atomically, so those sweeps report zero failed blobs by construction.

For provider-agnostic object stores, concrete providers also expose durable
payload roots without object-store policy. Roots are typed so an outer
`PayloadBackend` can recursively traverse activity-map input and result
manifests and child-workflow-map input and result manifests, validate
wrapper-owned blob refs through `PayloadBlobStore`, and delete only unreachable
wrapper-owned objects. Concrete providers may persist unknown external blob refs
opaquely and must not know whether they point at S3 or another object
store. Operational map task state still requires provider-decodable manifest
containers so providers can materialize bounded map items without
object-store-specific logic.

---

# 19. Storage Shape

This is a logical storage shape, not a required table schema. Implementations may store accepted mutations as an append journal plus derived indexes, normalized relational tables, partitioned logs, or an embedded engine layout, as long as they satisfy the backend trait and replay semantics.

```text
workflow_instances
  namespace
  shard_id
  workflow_id
  run_id
  workflow_type
  status
  current_event_id
  task_queue
  query_projection_ref
  output_ref
  failure_ref
  created_at
  updated_at

history_segments
  namespace
  shard_id
  workflow_id
  run_id
  segment_id
  first_event_id
  last_event_id
  event_count
  byte_count
  payload_ref

active_waits
  namespace
  shard_id
  workflow_id
  run_id
  wait_id
  command_id
  wait_kind
  wait_key
  ready_at
  state

ready_workflows
  namespace
  shard_id
  workflow_id
  run_id
  latest_event_id
  reason
  claim_token
  lease_until

signals
  namespace
  shard_id
  workflow_id
  run_id
  signal_id
  signal_name
  payload_ref
  idempotency_key
  received_sequence
  consumed_at

activities
  activity_id
  workflow_id
  run_id
  command_id
  map_command_id
  map_item_ordinal
  activity_name
  task_queue
  input_ref
  result_ref
  failure_ref
  attempt
  retry_policy_ref
  claim_token
  timeout_at
  heartbeat_deadline_at
  implicit_heartbeat_ms
  visible_at
  status

activity_maps
  workflow_id
  run_id
  map_command_id
  activity_name
  task_queue
  input_manifest_ref
  result_manifest_ref
  max_in_flight
  item_count
  success_count
  failure_count
  status

child_outbox
  outbox_id
  source_shard_id
  target_shard_id
  parent_workflow_id
  parent_run_id
  command_id
  child_workflow_id
  child_run_id
  payload_ref
  idempotency_key
  dispatched_at

cross_shard_inbox
  target_shard_id
  message_id
  source_shard_id
  source_run_id
  target_run_id
  message_kind
  payload_ref
  applied_at

shard_leases
  shard_id
  owner_id
  lease_epoch
  lease_until

workflow_change_versions
  namespace
  workflow_type
  workflow_id
  run_id
  change_id
  version
  status
  first_event_id
  last_seen_at

query_projections
  namespace
  workflow_id
  run_id
  event_id
  payload_ref

idempotency
  scope
  key
  result_ref
  expires_at
```

Claims carry a fencing `claim_token`, not an owner identity: every claim and
reclaim mints a fresh token and stale holders are rejected by token
comparison, which is strictly stronger than matching an owner id. A
`lease_owner` column is deliberately omitted; an implementation that records
the claiming worker id keeps it as observability metadata only. Workflow
claims store `lease_until` for reclaim eligibility. Activity claims need no
separate lease column: explicit deadlines reclaim through `timeout_at` and
`heartbeat_deadline_at`, and a timeout-less activity persists its claim lease
as `implicit_heartbeat_ms`, which drives the same heartbeat deadline (section
6.3).

## 19.1 Terminal cleanup

Operational rows exist to drive a live run; append history stays the
authoritative record. When a run reaches a terminal state, the provider
deletes the run's waits, activity tasks, map descriptors, map results, and
dispatched child outbox rows in the same transaction as the terminal
transition, so operational storage does not grow with closed runs and claim,
timeout, and dispatch scans never revisit them. Late activity completions,
failures, and heartbeats for a cleaned-up run answer `AlreadyCompleted` from
the row's absence, identically on every retry.

Signal rows are the exception. Undelivered signal rows stay readable through
the inbox after the run closes. Consumed signal rows are the `signal_id`
dedup record: a closed run (completed, failed, or cancelled) deletes them
because those rows are then only reachable by retried sends against the
closed run, which are rejected with `TerminalWorkflow` once the row is gone —
no delivery can result either way. A signal or cancellation naming a
workflow id the provider never started in that namespace answers
`Error::WorkflowNotFound`. Continue-as-new keeps them because the
next run continues to accept sends under the same workflow id. Undispatched
child outbox rows also survive cleanup so an abandoned child can still start
after its parent closes.

---

# 20. Concurrency

## 20.1 Bounded coordination

Successful and failed durable completions both enter a race in event ID
order, then branch order. A recorded winner is authoritative even when
other completions arrived during the original claim. Register all branches
before observing the winning payload. A live inbox offer comes after
recorded events. Consume only the winning live signal. Already recorded
consumptions from older workers remain consumed, including losing branches.

Both join forms report the earliest durable failure, breaking ties by input
order. Release pending signal and timer waits on failure. Scheduled work
continues under its existing completion and parent-close policies. A task
fault such as replay divergence always takes precedence. Before upgrading,
drain workflows whose continuation depends on an older lexical choice
between multiple failures. There is no historical marker for that choice.

Support:

```rust
durust::select! { ... }
durust::join!(...)
durust::join_all(branches)
durust::select_all(branches)
```

`durust::join!` should register multiple durable operations in deterministic order, then wait until all have completed. It is the bounded fanout-and-collect primitive for launching all branches before observing any one result.

Example:

```rust
let (a, b) = durust::join!(
    durust::call_activity!(task_a()),
    durust::call_activity!(task_b()),
).await?;
```

Plain Rust futures are lazy, so creating variables and then awaiting them one by one must not be treated as concurrent durable launch. If code awaits `task_a` before `task_b` has been registered, then the operations are sequential. For bounded concurrent launch, use `durust::join!` so the runtime registers every branch in deterministic lexical order before waiting for completions.

`join!` should work over the same durable future families as `select!`: activities, signals, timers, child starts, child results, and deterministic workflow-local spawned futures.

Use `join_all` for bounded dynamic collect-all fanout when the branch count is
known at runtime:

```rust
let mut branches = Vec::new();
for item in items {
    let handle = durust::call_activity!(work_item(item)).spawn().await?;
    branches.push(handle.result());
}

let outputs = durust::join_all(branches).await?;
```

`join_all` polls and registers branches in deterministic collection order and
returns outputs in that same order, regardless of completion order. It records no
extra replay fact; each branch's own command fingerprint and terminal event are
the replay contract. Plain Rust futures must not be accepted. Empty input
returns an empty `Vec`.

Use explicit spawned activity handles when users need to launch work now and collect later:

```rust
let a = durust::call_activity!(task_a()).spawn().await?;
let b = durust::call_activity!(task_b()).spawn().await?;

let a = a.result().await?;
let b = b.result().await?;
```

`spawn().await` emits the deterministic `ActivityScheduled` command immediately.
The backend must make that schedule durable in the same atomic workflow-task
commit before the activity can execute. The handle can then be awaited
sequentially because the durable work has already been launched.

Use `select_all` for bounded dynamic races and worker-pool style refill loops:

```rust
let mut branches = Vec::new();
for item in items {
    let handle = durust::call_activity!(score(item)).spawn().await?;
    branches.push(handle.result().map_ok(RaceWinner::Score).boxed());
}
branches.push(durust::sleep(deadline).map_ok(|_| RaceWinner::Timeout).boxed());

let winner = durust::select_all(branches).await?;
```

`select_all` accepts a deterministic ordered collection of durable select
branches whose outputs have been mapped to one Rust type. It records the winner
with the same `SelectWinner` replay fact as `select!`; the branch ordinal is the
collection index. Winner choice is by earliest ready event id, then branch
ordinal. Replay follows the recorded ordinal. The branch-count digest
detects obvious collection-size changes; command fingerprints remain the
backstop for activity/timer/signal/child command changes.

Loser policy matches `select!`: pending timers and signals remove waits,
pending spawned activity results cancel their activity command, and child-result
losers are ignored rather than implicitly cancelling the child. Already-ready
losing terminal facts may be ignored during replay before the recorded
`SelectWinner`.

`select_all` is not the large collect-all primitive. For very large activity
fanout, use manifest-backed `activity_map` so workflow history and workflow
memory stay bounded.

## 20.2 V2 deterministic fibers

Support:

```rust
let h1 = durust::spawn(async move {
    durust::call_activity!(task_a()).await
});

let h2 = durust::spawn(async move {
    durust::signal::<Approval>("approved").await
});

let result = durust::select! {
    r = h1 => r?,
    approval = h2 => approval?,
};
```

Internally:

```text
No Tokio task.
No OS thread.
No nondeterministic scheduler.
```

Use a deterministic workflow-local scheduler:

```rust
pub struct WorkflowFiber {
    pub fiber_id: FiberId,
    pub future: Pin<Box<dyn Future<Output = FiberOutput>>>,
    pub status: FiberStatus,
}
```

Polling order:

```text
lowest fiber_id first
```

Command IDs include:

```text
run_id + fiber_id + command_seq
```

---

# 21. Continue-As-New

Even though there is no hard history length limit, users need a way to cap recovery time.

```rust
if durust::history().event_count() > 100_000 {
    return durust::continue_as_new(SumInput {
        start_i: i + 1,
        initial_x: x,
        n: input.n,
    });
}
```

`continue_as_new`:

```text
1. completes current run with WorkflowContinuedAsNew
2. starts new run with same workflow_id
3. resets replay history
4. passes compacted state as new input
```

This is not required for correctness. It is an operational latency tool.
The continued run keeps the same workflow type, task queue, and parent link when
the continuing workflow is itself a child. A parent waiting on that child is
not notified by the intermediate `WorkflowContinuedAsNew`; it is woken only
when the latest continued run completes, fails, or is cancelled. Query
projections are keyed by workflow id, so the last committed projection remains
visible across the transition until the new run publishes a replacement.

---

# 22. Testing Plan, Including DST

DST here means deterministic simulation testing.

The deterministic simulation harness is part of the core test model and is used for each feature as it lands. The implementation plan expands fault profiles and seed counts as runtime behavior grows.

## 22.1 Replay tests

Required:

```text
replay simple workflow
replay loop with 10,000 activity completions
stream history in tiny chunks
stream history up to a claimed tail watermark
do not stream rows beyond the claimed tail watermark
stream large payload refs lazily
recover with no full-history allocation
recover after cache eviction
recover after worker crash
recover without loading unconsumed signal inbox rows
recover without loading pending timer rows
detect activity reorder nondeterminism
detect changed activity input fingerprint
detect removed timer
detect changed select branch order
```

## 22.2 Versioning tests

Required:

```text
get_version returns DEFAULT_VERSION for old history
get_version records max version at tail
recorded version is stable on replay
unsupported min version fails
patched returns false for pre-patch history
patched returns true for new history
deprecate_patch bridges existing patched histories
removing patch too early causes nondeterminism
version marker index is updated
safe-to-remove query works
```

## 22.3 Streaming tests

Required:

```text
history chunk size = 1 event
history chunk size = 1 byte-ish boundary
large compressed segments
blob payloads fetched only when observed
prefetch buffer stays bounded
replay pauses to fetch more history
```

## 22.4 Active wait tests

Required:

```text
activity completion wakes workflow
timer firing wakes workflow
timer firing during recovery appends a later event or causes commit conflict
signal matching active wait wakes workflow
signal before wait is buffered
signal before wait is read at live tail and consumed only on commit
child completion wakes parent
duplicate ready rows do not double-run workflow
```

## 22.5 Crash/fault tests

Inject crashes at:

```text
after command generated before commit
after history append before ready update
after activity completion append before wake
after signal append before wake
after timer fire before wake
after child outbox dispatch before mark dispatched
after source outbox commit before cross-shard dispatch
after target inbox write before apply
after target apply before source ack
after payload upload before history commit
after history commit before worker ack
```

Invariants:

```text
no duplicate activity schedule for same command
no duplicate signal consumption
no missing committed payload ref
no two events share event_id
workflow event_id strictly increases
stale workflow task commit fails
stale activity lease completion fails
completed workflow cannot append new commands
```

## 22.6 Deterministic simulation

```rust
durust::run_many_seeds(
    1,
    2_048,
    durust::FaultProfile::Aggressive,
    |sim| {
        sim.schedule("recover:workflow-1");
        sim.run_until_idle(1_000, |sim, step| {
            if sim.inject(durust::FaultPoint::WorkerCrash) {
                sim.schedule_after(Duration::from_millis(1), step.label);
                return Ok(());
            }

            sim.record("recovered", step.label);
            Ok(())
        })?;
        sim.ensure("workflow_recovered", true, "workflow did not recover")
    },
)?;
```

`SimRun` owns virtual time, deterministic scheduling, fault injection, trace
logging, and invariant failure reporting. `SimFailure` includes the failing seed
and trace so a CI failure can be replayed locally.

Simulations exercise production code, not models of it: `FaultInjectingBackend`
wraps a real provider (the in-memory provider, whose clock is fully virtual)
with seeded per-call fault decisions — transient errors on any backend method,
duplicated activity completions replayed through the provider's idempotency
path, scripted crashes that strand a live claim between claim and commit, and
a post-claim hook for racing appends that force genuine commit conflicts. Real
`Worker` instances run over the wrapped backend and every invariant is
asserted from durable state (streamed history), with a same-seed rerun pinning
byte-identical final histories.

Run profiles:

```text
no faults
cache eviction storm
worker crash storm
activity duplicate completion
timer duplicate fire
signal storm
history streaming tiny chunks
blob store transient errors
commit conflicts
shard lease loss
cross-shard outbox duplicate delivery
cross-shard outbox delayed delivery
child fanout
version patch rollout
```

CI should run many seeds.

## 22.7 Example tests

Every public example should be compiled and exercised in CI.

Required:

```text
examples compile with stable toolchain
examples run against memory backend
SQLite-compatible examples run against SQLite backend
examples use the same public APIs documented in the spec
example assertions verify the behavior being demonstrated
example comments stay focused on durable semantics
```

Examples should avoid hidden test-only helpers except for fixture setup. The goal is for users and implementation agents to copy the example shape directly.

## 22.8 Provider conformance and benchmarks

Every `DurableBackend` implementation must pass the same conformance suite. Provider-specific tests may exist, but they cannot replace the shared suite.

Shape:

```rust
durable_test::provider_conformance()
    .provider("memory", memory_provider_factory)
    .provider("sqlite", sqlite_provider_factory)
    .run_all()
    .await?;
```

Required:

```text
memory backend passes provider conformance
SQLite backend passes the same conformance suite as memory backend
new provider implementations are not accepted without conformance registration
append-journal backend recovers from append history alone
backend trait tests do not depend on SQLite-specific behavior
local activity registration is preferred over remote dispatch
remote activity worker still works when no local registration exists
```

Conformance cases:

```text
start workflow idempotency and conflict policy
worker registry rejects duplicate workflow identity
worker registry rejects duplicate activity identity
default durable names include package and module path
claim workflow task lease fencing
claim workflow task filters by task_queue and workflow_type
workflow task commit is shard-local for one run
stale shard lease owner cannot commit
stream_history honors up_to_event_id, max_events, and max_bytes
stream_history never returns uncommitted or future events
commit_workflow_task rejects a claim token that no longer owns the run
a fact appended under a claim does not void that task's commit
a fact appended under a claim leaves the run ready for the next task
append event ids are strictly ordered per run
claim activity task filters by task_queue and activity_name
activity map scheduling creates a compact map descriptor
activity map materializes deterministic item tasks from manifest pages
activity map item completions are idempotent by map_command_id and item_ordinal
activity map replay reconstructs the same map handle without per-item history
activity map respects max_in_flight across retries and worker restarts
child workflow map scheduling creates a compact map descriptor
child workflow map materializes deterministic child starts from manifest pages
child workflow map uses deterministic child workflow ids by prefix and ordinal
child workflow map item completions are idempotent by map_command_id and item_ordinal
child workflow map replay reconstructs the same map handle without per-item child lifecycle history
child workflow map respects max_in_flight across worker restarts
child workflow map fail-fast cancellation and collect-all outcomes are ordered and durable
external activity completion is idempotent
stale activity lease completion is rejected
signal send idempotency key returns first signal record
read_signal_inbox does not consume the signal
SignalConsumed and signal consumption commit atomically
timer due index wakes the workflow without history scanning
query projection reads latest committed projection only
child outbox dispatch is idempotent
cross-shard outbox delivery is idempotent
cross-shard inbox apply is idempotent
cross-shard child start and completion survive dispatcher crash
parent close policy is persisted and enforced
inline and blob-backed payloads behave identically through public APIs
SQLite provider offloads payloads above configured threshold
PayloadBackend over SQLite passes blob payload conformance against a local S3 service
derived indexes can be rebuilt from append history
provider restart loses no committed facts
terminal workflow rejects new workflow-visible commands
```

The suite should include crash/restart variants for each provider that can persist across process boundaries. For SQLite, tests should close and reopen the provider and verify recovery from the append journal, not from in-memory state.

Throughput targets should meet or exceed checked-in Durust benchmark baselines for comparable workload dimensions. Use a stable benchmark vocabulary: workflows per second, activations per second, mixed actions per second, worker count, shard count, activation concurrency, prefetch limit, commit batch size, and activity completion batch size.
Postgres benchmark outputs also report workflow-task commit latency percentiles,
WAL bytes/sec, and active connections when local server statistics are
available.

Benchmark profiles:

```text
warm cached workflow happy path
worker crash plus streaming replay
activity local-preferred
activity remote-only
signal-heavy
timer-heavy
child-workflow fanout
manifest-backed activity map fanout
manifest-backed child workflow map fanout
large payload refs without DB row inflation
SQLite test backend
production-oriented append backend
```

Report warm-cache throughput separately from recovery throughput. The main performance target is the steady-state cached path, where workflows stay resident until terminal state and persistence is mostly append-only.

---

# 23. Final Shape

The durable runtime should be:

```text
Replay-first
Streaming-history
Append-journal optimized
Workflow-cache optimized
Patch-marker versioned
Backend-agnostic
SQLite-testable without being SQLite-shaped
Payload-ref based
Deterministically tested
```

The most important workflow invariant:

```text
Workflow start input plus streamed replay history is sufficient to reconstruct local state and continue execution.
```

The most important backend invariant:

```text
Every workflow-visible fact is appended exactly once to the workflow’s ordered replay history, and every replay emits the same durable command sequence or fails with nondeterminism.
```

This gives you the Temporal-like authoring model, avoids fragile Rust syntax lowering, removes DB-row and memory pressure from long histories, and leaves recovery latency as the explicit, accepted cost.

[1]: https://pkg.go.dev/go.temporal.io/sdk/workflow "workflow package - go.temporal.io/sdk/workflow - Go Packages"
[2]: https://docs.temporal.io/develop/typescript/workflows/versioning "Versioning - TypeScript SDK | Temporal Platform Documentation"
[3]: https://docs.temporal.io/develop/go/workflows/versioning "Versioning - Go SDK | Temporal Platform Documentation"
