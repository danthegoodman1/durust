# 0020. Runtime and provider correctness

## Overarching goal

Keep an accepted workflow recoverable and make the same durable facts produce
the same decisions across workers, replay chunk sizes, payload placement and
languages. Keep recovery and fanout costs proportional to the work requested.

**Keep destructive GC off for shared or mixed-use blob
directories and prefixes.** Even with all writers stopped, a sweep can delete
another database's committed input. Next, fix ordinary workflows that choose
the wrong branch, lose a signal or leave descendants running.

| Order | Outcome | Reason for priority |
| --- | --- | --- |
| [1](#phase-1-protect-shared-blob-stores) | Safe reclamation | Permanent data loss without any concurrent writer |
| [2](#phase-2-decide-branches-from-durable-facts) · [3](#phase-3-give-signals-a-stable-owner-across-runs) | Deterministic coordination and signal delivery | Valid programs change outcomes or stall after a restart |
| [4](#phase-4-confine-every-commit-to-its-claim) · [5](#phase-5-apply-parent-close-policy-at-every-level) | Run isolation and child closure | Incorrect cancellation can suppress a real completion or allow further work |
| [6](#phase-6-prove-durable-identity-with-actual-worker-handoffs) | Compatible durable identities | A real Rust-to-TypeScript restart fails despite a passing shared corpus |
| [7](#phase-7-bound-map-reads-by-page) · [8](#phase-8-read-only-what-a-typescript-task-needs) | Bounded map and worker reads | Quadratic SQL work and multi-megabyte claims for unrelated signals |

## Implementation principles

- Keep the append journal, token fence, shared map transition model and
  provider-specific transactions. Share the decisions that currently drift.
  Start with a branch resolver per runtime and a run-ownership check per
  commit. A new storage engine would still need both.
- Decide observable semantics before changing writers. Preserve recorded
  winners and old consumption facts. Ship compatible readers first, or
  document a drain and migration when legacy histories are ambiguous.
  Use the handoff probe in phase 6 as a preflight for any earlier phase
  that changes persisted values.
- Keep provider reads outside workflow execution. Minimize new public surface.
  Record any contract change and its scaling invariant in [SPEC.md](../SPEC.md)
  before implementation. Update both READMEs and [PARITY.md](../PARITY.md)
  with the corresponding deployment and recovery tests.

## Testing strategy

### Baseline

Reviewed [main at `6955a5f`](https://github.com/danthegoodman1/durust/commit/6955a5f1c6326ab58bdfdc6f9851bf24ea827286)
(0.2.3) and checkout `ec3e8d3`. Only release manifests and lockfiles differ.
On main, 267 tests passed across Rust `behavioral_corpus`, `durability_boundaries`,
`provider_conformance`, `replay_core`, `sim_worker` and `worker_run` with
`postgres,testing`. Another 379 passed across TypeScript core runtime, worker,
behavioral corpus and native conformance with the published Linux x64 addons.
Both runs required Postgres 17. These were focused runs. S3 was untested.

### Reproduction

The [Rust probes](evidence/0020-review-probes.rs) and
[Node probes](evidence/0020-native-probes.mjs) are outside test discovery.
All 11 Rust cases ran, including the Node handoff. They assert the observed
baseline, so a pass reproduces the issue. The map case supplies the workload
for the separate counter in phase 7. To reproduce in an isolated copy of
`6955a5f`, place the Rust file at `tests/review_0020.rs` and the Node file at
its linked path. The Rust test target uses default features. Its ignored
`handoff` case requires the built TypeScript workspace, Node 24 and native
addons. Each fix needs a positive regression in the regular suites.

### Shared checks

- Compare hot and evicted executions at every relevant chunk boundary using
  the same event IDs, live signals and provider clock. Compare the entire
  commit and the next claim, including the absence of a commit on failure.
- For storage changes run shared conformance on memory, SQLite after reopen
  and required Postgres, including native and wrapped paths. Use virtual time,
  seeded delivery and reproducible traces for races, failures and restarts.
- Measure changed hot paths with Criterion and native workload controls on
  the same host. Pair latency with counts of reads, bytes and retained state.
  Explain any regression against the same revision and workload.

## Phase 1. Protect shared blob stores

**Goal**

A collector can delete only owned objects proven unreachable from
every database allowed to reference them.

**Scope**

In [PayloadBackend](../src/payload_backend.rs#L498), `gc_payload_blobs`
marks roots from one inner provider but lists the whole store. [`list_sync`](../src/payload_backend.rs#L1408)
includes nearly every regular file. Quiescence stops new references. It says
nothing about references already stored elsewhere.

Prefer a dedicated prefix per durable database with verified ownership.
Refuse destructive collection on shared, legacy or unverified prefixes until
ownership is established. If sharing is required, collect the union of all
participating root sets before deletion. A timeout or a second listing
cannot prove completeness. Apply exact digest-key validation to local and S3
enumeration, including SQLite's direct local store. Preserve online dry runs.

**Completion gate**

An incomplete inventory fails before any deletion.
A private store still reclaims old orphans and preserves all reachable bytes.

**Testing plan**

Age a unique input committed by B, a shared digest, a true
orphan and a sentinel file. Close both databases, sweep A, reopen B and replay.
Repeat with nested manifests, missing roots, interrupted enumeration and S3.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Probe | 1A. Offline data loss | `shared_directory_gc` deleted both B's live blob and `unrelated.txt`. B's reopened history returned `missing payload blob`. |
| Complete | Scope | 1B. Store ownership and migration | §18, both SDK guides and `PayloadGarbageCollectionRequest::validate_external` require the operator to verify a private prefix. The assertion defaults to false. Shared stores remain dry-run only. |
| Complete | Work | 1C. Limit sweep candidates | `is_blob_digest` filters local and S3 inventories. `PayloadBackend` completes listing and manifest traversal before the inner sweep. |
| Complete | Test | 1D. Two databases and non-blob objects | `shared_directory_gc_preserves_other_database_after_reopen`, direct SQLite GC, S3 conformance, interrupted listing and native dry-run tests cover the refusal and deletion paths. |
| Complete | Gate | 1E. Recover every surviving reference | Reopened SQLite and S3 projection and history checks, plus `refuse_unverified_store` on the alternate database, exercise both outcomes. |

## Phase 2. Decide branches from durable facts

**Goal**

A race follows the earliest eligible fact and a replay follows its
recorded winner. Joins report a stable error when several branches fail.

**Scope**

[Rust polling](../src/runtime.rs#L869) conflates availability of a fact
with availability of its decoded value. The [worker](../src/worker.rs#L1753) can
poll a completed future again after servicing pending hydration. In
[TypeScript](../typescript/packages/core/src/runtime.ts#L4269), an activity failure
can throw during registration or return early from `resolveHotSelect` before
the winner comparison.

- Register in order. Represent a durable success or failure by its event ID
  and ordinal before decoding. Resolve once, then hydrate the selected value.
  A recorded winner awaiting bytes stays pending. Stop driving a finished
  future. Keep task faults separate from eligible branch failures.
- Reserve live signals during a race. Consume only the winner in the commit.
  Replay legacy multiple consumptions exactly as stored. Use one decision
  rule for fixed and dynamic selects, leaving type assembly to the macros.
- Specify fail-fast joins by earliest durable failure, then ordinal. Preserve
  input order on success and account for every registered wait on failure.
  Prove the choice from history across task boundaries before adding any
  new marker. Explicitly handle ambiguous old lexical choices.

**Completion gate**

For a given claim and inbox, all four coordination
forms reproduce decisions and subsequent commands independently of read
timing, chunking or offloading.

**Testing plan**

Arrange both completion orders before one wake and across
two wakes. Vary inline thresholds, injected read latency, eviction, one-event
chunks, claim-window appends, success, timeout and failure. Check consumed
IDs, cancellations, follow-up waits, final output and worker fault counts.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Probe | 2A. Offloading changes the winner | `select_blob` completes 2,048 bytes then one byte. Threshold 4,096 selects branch 0, threshold 64 selects 1. A 256-event cold replay hits `TaskPanic` even with only the first completion. One-event replay succeeds. |
| Complete | Probe | 2B. Late failure overrides success | Node `race` appends `WorkflowFailed` after `ActivityCompleted, ActivityFailed`, with no `SelectWinner` on either hot or cold execution. |
| Complete | Probe | 2C. Loss of a ready signal | `losing_signal` and Node `inbox` queue A and B. Both are consumed before A wins. The next receive of B parks. |
| Complete | Probe | 2D. Join error changes on replay | `join_error` fails branch 2, records its error type as a marker key, then fails 1. A 256-event replay expects `failed-1` instead of `failed-2`. One-event replay finishes. |
| Complete | Test | 2E. Restore the default replay test target first | Default `replay_core` passed all 139 tests on the ungated imports. CI now runs the target alongside the default library. |
| Complete | Work | 2F. Resolve selects before observation | `__DurustSelect` probes indexed facts and observes the chosen payload. `coordinate` shares both TypeScript paths. The worker stops on Ready. |
| Complete | Decision | 2G. Join failure order and compatibility | §20.1 and both README upgrade sections specify earliest failure and draining ambiguous old histories. `join_error` checks a later failure after a durable marker. |
| In Progress | Test | 2H. Replay and scheduler matrix | `tests/coordination.rs` passes both chunk sizes for fixed and dynamic branches. Ten TypeScript cases cover cold and hot readers. The seeded worker suite passed. Additional per-branch fault injection and performance comparisons remain. |
| Complete | Gate | 2I. Stable decision and continuation | `select_blob`, `join_error` and `losing_signal` passed on the corrected Rust execution, alongside 217 existing TypeScript tests and 10 matching coordination cases. |

## Phase 3. Give signals a stable owner across runs

**Goal**

A signal accepted for a logical workflow stays available through
continuation until consumed once. A recorded receive must be matched.

**Scope**

[Memory](../src/memory.rs#L1149), [SQLite](../src/sqlite.rs#L989) and
[Postgres](../src/postgres.rs#L3234) key deduplication globally by `signal_id`, while
reads are scoped to `run_id`. Continuation switches the run and strands
pending deliveries. Separately, [`ReadyEventIndexes::partition_events`](../src/runtime.rs#L268) moves
`SignalConsumed` out of the positional window. A terminal replay check that
examines only the window silently accepts removal of a recorded receive.

**Proposed contract**

Scope deduplication in §§10, 19.1 and 21 by namespace,
workflow ID and signal ID. Bind pending deliveries to the logical workflow,
preserving order through continuation without copying the backlog. Keep
consumed facts on their original run. Define final-close retention and a
migration for old rows whose workflow identity cannot be recovered safely.
Keep command-ID lookup for out-of-order replay. Track the matching receive
even if later commands register first. Reject unmatched consumption before
committing new live work or terminating.

**Completion gate**

Retries cannot redeliver or suppress an independent
workflow's signal. A removed receive fails the task with history intact.

**Testing plan**

Cross namespaces and workflows with repeated IDs. Race sends
with a continuation, restart twice, retry before and after consumption, and
replay renamed or removed receives alongside unrelated timers and activities.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Probe | 3A. Inbox lifetime | `inbox_scope` on memory and SQLite returned `Duplicate` in another namespace. After continuation the original delivery remained readable only on the old run. A retry returned `Duplicate`. |
| Complete | Probe | 3B. Skipped receive | `removed_receive` replaced a two-receive handler with an immediate return under the same identity. Memory committed `WorkflowCompleted` after an unmatched `SignalConsumed`. |
| Complete | Decision | 3C. Delivery and deduplication scope | `MemoryState::inbox_owner`, SQLite `init_inbox` and Postgres schema 7 bind rows to namespace and workflow. The upgrade refuses unresolved legacy owners. Both SDK guides include rollout steps. |
| Complete | Work | 3D. Match every recorded receive | `RuntimeContext::check_received_signals` and `WorkflowRuntimeContext.toCommit` reject unmatched receives. Rust `removed_receive` and its TypeScript equivalent pass. |
| In Progress | Test | 3E. Continuation races | Shared `consumed_signal_dedup_survives_continue_as_new` covers a send under claim, ordered pending delivery, retry and isolation. SQLite rollback and double reopen, and Postgres v6 upgrades passed. Backlog measurements follow in phase 8. |
| Complete | Gate | 3F. No silently lost delivery | The shared provider and worker suites pass after migration. The removed-receive tests retain the original two events without a terminal commit. |

## Phase 4. Confine every commit to its claim

**Goal**

Even a malformed provider request cannot modify another run's work.

**Scope**

[WorkflowTaskCommit](../src/backend.rs#L463) exposes independent lists
of events, scheduling records, waits and cancellations. The providers check
the claim, then pass arbitrary command IDs to cancellation. Wait upserts
check the supplied run but can overwrite an existing foreign wait by ID.

Introduce one internal validation step before single or batch application.
Check command ownership, derived IDs and parent links. For existing wait IDs,
guard ownership inside the transaction, including Postgres bulk upserts.
Preserve §8.2's skip semantics for foreign waits and signals. Reject malformed
schedules and cancellations atomically per item. Keep valid child starts and
provider-generated notifications explicit. Have `RuntimeContext` build the
commit directly. Keep cache state separate and remove the duplicate field
list in `RuntimeCommitParts`.

**Completion gate**

A foreign mutation leaves the target's history, lease,
waits and ability to complete untouched. Valid siblings still commit.

**Testing plan**

Extend the two-run test in
[provider conformance](../tests/provider_conformance.rs) with reused wait IDs,
foreign cancellations, tasks, map IDs, parent links and stale tokens. Include
single-item, mixed batch, native and decorated calls.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Probe | 4A. Cross-run cancellation | `foreign_cancellation` submits B's command under A's valid claim. Single and batch commits succeed, B's actual holder gets `AlreadyCompleted` and B has no completion. Reproduced on memory, SQLite and separately Postgres. |
| Complete | Work | 4B. Common validation and commit construction | `WorkflowTaskCommit::validate_owner` runs after lease fencing in all providers including Postgres batches. Rust builds the final commit once in the runtime. |
| Complete | Work | 4C. Existing wait ownership | Guarded single and bulk wait upserts reject a foreign owner before replacement. Conformance exercises conflicting and local IDs. |
| In Progress | Test | 4D. Conformance and cost | Extended shared ownership conformance and native cancellation regression pass. Measure append latency on the final stack. |
| Complete | Gate | 4E. Isolation | All 90 provider tests passed with Postgres enabled. The mixed batch preserves the healthy sibling and the real activity holder can complete once. |

## Phase 5. Apply parent close policy at every level

**Goal**

Every closed run discharges its child obligations, including a run
cancelled by its own parent.

**Scope**

The [memory](../src/memory.rs#L2506), [SQLite](../src/sqlite.rs#L3607) and
[Postgres](../src/postgres.rs#L6349) parent-close paths and map cancellation
write terminal state directly. They bypass the child's own closure path. Use one terminal
transition per provider, driven by the same policy table for ordinary
completion, cancellation, continuation and map failure. Keep upward
notification distinct from downward closure. Stop traversal at `Abandon`.
Preserve the incoming parent link when a child continues and specify what
happens to its own outgoing links.

Process descendants iteratively in bounded batches. If work spans transactions,
persist the outstanding closure and fence affected work before acknowledging
close. An in-memory queue alone cannot survive a crash.

**Completion gate**

No cancelled descendant can commit further work or keep
a live wait. An abandoned subtree stays independently runnable.

**Testing plan**

Exercise three levels, deep chains and wide fanout, ordinary
and map children, mixed policies, continued children, stale completions and
restart during closure. Verify one terminal per run and no duplicate parent wake.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Probe | 5A. Grandchild survives | `parent_close` cancels a three-level default-policy tree. The child rejects a signal as terminal and the grandchild accepts one. Observed on memory, SQLite and separately Postgres. |
| Complete | Work | 5B. One closure policy | All three providers close descendants on terminal transitions and continuation. Traversal uses parent links in memory and SQLite and a bounded batch plus transactional overflow in Postgres. |
| In Progress | Test | 5C. Recovery, races and cost | `recursive_parent_close` covers nested maps, Abandon, stale activity holders and continuation. `sqlite_descendant_fencing_survives_reopen` checks recovery. Measure child fanout on the final stack. |
| Complete | Gate | 5D. Durable closure | Provider tests pass across memory, reopened SQLite and Postgres including 129 children, preserved abandoned edges and stale descendants. |

## Phase 6. Prove durable identity with actual worker handoffs

**Goal**

Both runtimes can resume supported histories written by the other
and reject meaningful changes to recorded commands.

**Scope**

Keep the readable behavioral corpus. Add a second check that
records a run, closes the provider and resumes with the other runtime.
The [Rust projection](../tests/behavioral_corpus.rs#L342) and
[TypeScript projection](../typescript/packages/core/test/behavioral-corpus.test.ts#L362)
substitute placeholders for replay-critical digests. They can agree while
the readers reject each other.

Rust hashes MessagePack activity options and TypeScript hashes JSON.
Rust emits `run:seq:timer` where TypeScript emits `run:timer:seq`. Pin
shared vectors for these fields, select kind and count, durations, retry
policy and portable manifest identities. Use structured fields or
length-delimited encodings for child options. Identify legacy formats
explicitly and keep drift checks strict. Preserve the original journal.

**Completion gate**

Both directions resume with unchanged results and no
stranded waits. A changed durable field still fails replay.

**Testing plan**

Test mixed workers on SQLite and Postgres with both codecs,
fixed and dynamic selects, retries, queues, signals, timers and paged maps.
Include old releases, changed choices and separator-containing names.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Probe | 6A. Incompatible winner identity | `handoff` records a Rust two-signal select, closes SQLite and resumes in Node. Rust writes `select:2`. TypeScript hashes branch keys and rejects the run with `select branches changed`. |
| Complete | Probe | 6B. Ambiguous child options | `ambiguous_child_identity` gives identical [fingerprints](../src/history.rs#L565) for ID and queue pairs `(x:task_queue=y, z)` and `(x, y:task_queue=z)`. |
| Complete | Work | 6C. Encoding and rollout | The corpus compares full retry and option fields, select shapes, literal wait IDs and map digests. Both SQL migrations convert exact legacy waits. SPEC §12.1 records the old-reader restrictions. |
| In Progress | Test | 6D. Handoff and drift | Both SQLite and Postgres handoff tests passed all 16 combinations including paged map, retry options, clock wake, two codecs and fixed/dynamic selects. Drift and compatibility tests added. Measure command overhead in the final layer. |
| Complete | Gate | 6E. Enforce §1.2 | Cold replay from either writer produces alpha/xxx/x,xx,xxx/beta with one scheduled activity. SQLite has zero residual waits after reopen. Old key hashes stay on TypeScript, old named MessagePack on Rust. |

## Phase 7. Bound map reads by page

**Goal**

Refilling one slot touches the relevant page and item. Result
publication and forwarding keep large values out of workflow memory.

**Scope**

SQLite [`insert_map_item_batch`](../src/sqlite.rs#L4441) and Postgres
[`insert_map_item_batch_tx`](../src/postgres.rs#L7724) hydrate the whole input before selecting a range.
[activity_map_input_at](../src/history.rs#L674) starts scanning lengths at zero and
decodes the page again per ordinal. Terminal paths collect all results.
[Worker hydration](../src/worker.rs#L1826) expands a result manifest even when the
workflow only forwards it to a reducer.

- Keep the pure [map engine](../src/map_engine.rs). Give its storage adapters
  a shared ordinal-range calculation. Retain a page cursor or indexed
  offsets, read intersecting pages once per batch and pass item refs through.
  Avoid rescanning even the root on every refill.
- Seal result pages incrementally, preserving ordinal order, failure details,
  retry fencing, GC reachability and the existing history bound.

**API budget**

First test forwarding the existing compact `PayloadRef`
through the reducer activity. The eager decoder requires inline pages.
If the current interface forces full expansion, specify an explicit bounded
page read at the activity boundary with generic provider hydration. Require
replay, provider, example and memory benchmarks before adding public API.

**Completion gate**

Refilling a slot reads no unrelated page or item.
At fixed page size and concurrency, total reads grow linearly. Retained
data scales with active pages, in-flight work and compact metadata. Parent
history keeps a constant event count and compact references.

**Testing plan**

Count loads and decoded bytes separately for admission,
refill, finalization and reducer handoff. Cover partial pages, out-of-order
completion, retry, restart, GC and both map kinds. Benchmark slot limits
1 and 64 over increasing page counts on SQLite and Postgres.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Probe | 7A. Quadratic refill cost | `map_loads` uses eight items per page, one slot and a one-byte threshold. At 16, 32, 64 and 128 items, SQLite made 300, 1,178, 4,662 and 18,542 blob loads. Counted calls from `hydrate_payload_from_storage` to `load_payload_blob` between `REFILL` and `LAST` in an instrumented copy. History stayed at four events. |
| Incomplete | Work | 7B. Bounded refill | Missing range-based reads, stable cursor recovery and load counters on both SQL providers. |
| Incomplete | Work | 7C. Bounded output | Missing incremental sealing, compact reducer example and a decision on page reads with legacy decoder compatibility. |
| Incomplete | Test | 7D. Scale and recovery | Missing deterministic allocation and I/O budgets, map conformance, seeded faults and Criterion slopes. |
| Incomplete | Gate | 7E. Linear work with bounded memory | Missing evidence across both map types, including the last completion and cold replay. |

## Phase 8. Read only what a TypeScript task needs

**Goal**

Claim cost stays independent of unrelated signal names. A cached
wake reads only the needed suffix within explicit bounds.

**Scope**

The [native binding](../durust-node/src/lib.rs#L705) calls
`with_prefetched_history` and `live_signals` before the worker knows whether
it has a cache hit. SQL scans pending rows and the binding returns one
hydrated payload per name. [The worker](../typescript/packages/core/src/worker.ts#L1045)
also collects the whole hot suffix in `wakeHistory` before advancing.

**API budget**

Replace required all-name `liveSignals` with demand-driven
reads through the existing non-consuming inbox operation after replay catches
up. Batch only requested names. Expose the existing Rust raw replay and
hydration operations through the native boundary. Keep public inspection
reads hydrated. Retire redundant provider scans after migrating TypeScript
adapters. A fixed inbox limit would silently hide a requested name.

**Completion gate**

Unrequested signals cause zero payload reads. Claim
bytes are bounded independently of the inbox. Replay stays deterministic
under backpressure and hot and cold paths retain bounded buffers.

**Testing plan**

Vary distinct names and depth per name independently.
Inject an unreadable unrelated blob and a failing requested read. Check
release of every affected claim, retry, FIFO delivery, same-name waiters,
hot bursts and cold replay. Record wire bytes, provider reads, peak memory
and throughput on the native binding.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Probe | 8A. Claim amplification | Node probe on native memory with 16 KiB offloaded signals and a 32-byte threshold. Re-encoded MessagePack claims for 1, 64 and 256 unrelated names measured 17,055, 1,062,839 and 4,250,351 bytes. |
| Incomplete | Work | 8B. Requested names only | Missing bounded inbox reads, adapter migration and removal of eager `live_signals` scans. |
| Incomplete | Work | 8C. Incremental replay | Missing compact claim history, raw native streaming and chunk-wise hot advancement without exposing partial decisions. |
| Incomplete | Test | 8D. Native cost and liveness | Missing backlog slopes, retained-memory tests, native conformance and seeded read-failure and lease-expiry cases. |
| Incomplete | Gate | 8E. Bounded reads | Missing zero unrelated fetches, stable claim-size evidence, unchanged outcomes and measured cached-wake cost. |
