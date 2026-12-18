# Memory backend scaling

The [mixed workload](../../benchtools/src/bin/durust-benchmark-workload.rs)
completed 8,192 root workflows in 1.91 s, down from 19.54 s including
setup and verification. With 32 roots the same comparison was 4.16 ms
versus 4.95 ms. The benefit grows with the number of records that earlier
versions revisited on each claim, completion or cleanup.

## What changed

- The [memory provider](../../src/memory.rs) keeps outstanding tasks
  together by namespace and queue. It chooses the first eligible run in
  lexical ID order across registered types. A held task stays in the index
  for lease expiry. A wake can supersede its reason without advancing its
  replay window. Completed activities keep their payload roots and deduplication
  identities until close, outside the claim and timeout scans.
- Terminal cleanup visits the owner's records. Reverse links identify live
  children, and dispatch reads a snapshot of pending starts in ID order.
  Staged transactions share immutable keys and records. A table can hold
  its first row without a tree. An index can be dropped as a unit when the
  owner's contiguous range spans both endpoints.
- Timers and signals have separate ID indexes with shared ownership checks.
  Each run also indexes its own waits. The first batch of a single kind
  shares its tree with the global index until a write separates them.
- The [Rust runtime](../../src/runtime.rs) uses ordered membership checks to
  deduplicate cancelled commands and keeps first-cancellation order in the
  commit. On close the memory provider clears scalar activities once.
  Map cancellation and child close policies still run independently.
- [Map refills](../../src/map_pages.rs) validate page coverage and exact
  ordinal positions. Memory can reuse one partially consumed input page
  per backend, limited to 1,024 slots and 1 MiB of encoded data. The cache
  checks the identity of the immutable manifest and the first ordinal.
  A weak reference lets the manifest go when the map closes. Eviction or
  a larger page falls back to decoding. SQL providers retain their read
  budgets.

No public API, history format, lease duration or worker tuning changed.

## Workload measurements

The control is `44cfd31` and the candidate is `80dab9c`. Both include
the child-map hydration correction. At `e790b39` the memory provider and
the benchmark wrapper omitted nested result hydration. A 128-item run
stalled after 257 of the expected 258 workflow tasks. A
[shared conformance test](../../tests/provider_conformance.rs) checks
replay hydration against the public read, including offloaded pages and
results completed out of order.

Each workload used the memory backend, one Rust worker, one shard, one
physical partition, activation concurrency and prefetch one, batch 32,
activity completion batch one, zero activity delay and up to 100,000 rounds.
Rust 1.100.0 release binaries ran on Linux x86-64 pinned to logical CPU 4
of an Intel Core Ultra 9 285. Each entry is the median of three runs per
version. Total time includes setup and verification. Peak resident memory
comes from GNU time. Timings include the workload runner's provider metrics.

- `mixed` size counts root workflows. Each has three activities including
  the child's activity, a signal, a timer and one child.
- `child-map` size counts children of one root with 16 in flight.
- `signal-batch` size counts buffered signal names per root. Width 8 uses
  64 roots. The two larger widths use one root each.

The runner checked each terminal result including the child-map item count
and sum or the exact ordered signal values. All runs completed, and every
comparison matched the entire options and counter objects.

| Workload | Size | Processing ms | Processing speedup | Total ms | Total speedup | Peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| mixed | 32 | 4.621 → 3.876 | 1.19× | 4.953 → 4.155 | 1.19× | 10.3 → 10.0 |
| mixed | 128 | 20.461 → 16.535 | 1.24× | 22.292 → 17.734 | 1.26× | 12.2 → 11.6 |
| mixed | 1,024 | 303.71 → 157.39 | 1.93× | 323.49 → 171.13 | 1.89× | 32.2 → 24.9 |
| mixed | 4,096 | 5,546.7 → 822.80 | 6.74× | 5,659.0 → 897.69 | 6.30× | 100.1 → 73.1 |
| mixed | 8,192 | 19,294.4 → 1,747.3 | 11.04× | 19,542.4 → 1,905.1 | 10.26× | 191.6 → 134.6 |
| child-map | 16 | 0.670 → 0.661 | 1.01× | 0.730 → 0.728 | 1.00× | 9.6 → 10.0 |
| child-map | 128 | 10.361 → 4.328 | 2.39× | 10.553 → 4.525 | 2.33× | 10.7 → 10.4 |
| child-map | 512 | 112.88 → 18.202 | 6.20× | 113.56 → 18.916 | 6.00× | 13.9 → 13.2 |
| child-map | 2,048 | 892.39 → 83.293 | 10.71× | 895.24 → 86.203 | 10.39× | 28.0 → 23.5 |
| child-map | 8,192 | 6,186.0 → 363.51 | 17.02× | 6,196.4 → 374.56 | 16.54× | 78.5 → 60.7 |
| signal-batch | 8 | 3.499 → 2.086 | 1.68× | 8.101 → 4.210 | 1.92× | 10.2 → 10.2 |
| signal-batch | 8,192 | 35.840 → 24.277 | 1.48× | 160.36 → 73.531 | 2.18× | 34.2 → 29.9 |
| signal-batch | 65,536 | 339.50 → 241.86 | 1.40× | 1,595.3 → 733.11 | 2.18× | 188.1 → 162.8 |

For 8,192 mixed roots the processing times were 19,294 / 19,230 / 21,803 ms
before and 1,747 / 1,750 / 1,743 ms after. The median total time spent
inside workflow claim calls fell from 10,785 to 94 ms, and workflow commit
calls from 6,879 to 878 ms. The run included 65,536 semantic actions,
24,576 activity tasks and 8,192 timer fires. The child-map run with 8,192
items needed 16,386 workflow tasks and 8,192 activity tasks on both builds.

## Criterion measurements

Both builds ran the same [memory fixtures](../../benches/replay_core.rs)
with the `postgres` feature in release mode. Each cell gives p50 / p95 / p99
of sample averages in microseconds, with the median speedup in the last
column. The three runs per version used 200 ms of warmup and a 650 ms
measurement target per case. Backlog and cached signal groups used ten
flat samples per run. Other groups used 30 samples per run. Upper
percentiles use nearest rank, so p99 is the largest sample. The machine
also ran builds and conformance tests on other CPUs during some samples.

- `memory_backlog/workflows` times draining already-started runs through
  claim and terminal commit.
- `memory_backlog/activity_map` includes the full map with eight inputs per
  page and 16 slots.
- `memory_backlog/activity_race` times the cached wake and withdrawal
  of losing handles after one completion. Every iteration verifies that
  no losing activity remains claimable.
- `idle_timer_scan_memory` checks one future timer alongside the given
  number of signal waits. After timing, the timer must fire exactly once.
- The dispatch benchmark includes the scheduling commit. The mixed
  SQLite benchmark separately verifies completion of all 1,000 roots and
  the expected 400 recorded child starts outside its timed drain.

| Benchmark | Before µs | After µs | Speedup |
| --- | ---: | ---: | ---: |
| `activity_claim_complete_memory` | 2.416 / 2.551 / 2.592 | 1.412 / 1.430 / 1.480 | 1.71× |
| `activity_heartbeat_memory` | 0.999 / 1.248 / 13.826 | 0.715 / 0.838 / 1.078 | 1.40× |
| `activity_map_item_complete_memory` | 27.821 / 28.377 / 29.160 | 24.712 / 25.517 / 26.160 | 1.13× |
| `activity_map_materialize_memory` | 156.92 / 158.65 / 159.82 | 156.92 / 160.39 / 177.91 | 1.00× |
| `cached_signal_race_memory/16384` | 11,550.4 / 11,933.1 / 12,213.3 | 7,244.4 / 7,728.0 / 8,105.0 | 1.59× |
| `cached_signal_race_memory/2048` | 1,282.8 / 1,297.9 / 1,307.1 | 870.78 / 953.34 / 982.59 | 1.47× |
| `cached_signal_race_memory/8` | 7.889 / 8.283 / 8.306 | 6.069 / 6.211 / 6.231 | 1.30× |
| `child_fanout_completion_memory` | 199.99 / 202.53 / 211.73 | 193.19 / 200.75 / 212.82 | 1.04× |
| `child_start_dispatch_memory` | 2.045 / 2.300 / 2.372 | 1.785 / 1.827 / 1.970 | 1.15× |
| `child_workflow_map_item_complete_memory` | 56.067 / 57.328 / 59.524 | 53.893 / 54.978 / 56.865 | 1.04× |
| `child_workflow_map_materialize_memory` | 237.24 / 245.28 / 249.13 | 244.83 / 247.39 / 250.21 | 0.97× |
| `idle_timer_scan_memory/0` | 0.167 / 0.172 / 0.175 | 0.144 / 0.155 / 0.157 | 1.16× |
| `idle_timer_scan_memory/128` | 0.720 / 0.768 / 0.785 | 0.127 / 0.136 / 0.137 | 5.68× |
| `idle_timer_scan_memory/4096` | 21.119 / 23.684 / 24.168 | 0.127 / 0.137 / 0.140 | 166.52× |
| `memory_backlog/activity_map/128` | 1,401.8 / 1,408.5 / 1,414.2 | 831.29 / 840.83 / 843.43 | 1.69× |
| `memory_backlog/activity_map/4096` | 92,564.4 / 94,895.9 / 95,007.8 | 37,610.2 / 39,877.3 / 43,768.2 | 2.46× |
| `memory_backlog/activity_race/128` | 413.32 / 418.69 / 419.34 | 46.893 / 48.360 / 48.471 | 8.81× |
| `memory_backlog/activity_race/4096` | 148,400.0 / 158,876.2 / 159,135.7 | 1,413.3 / 3,041.7 / 3,225.8 | 105.00× |
| `memory_backlog/workflows/128` | 560.92 / 566.92 / 568.64 | 436.48 / 450.73 / 457.09 | 1.29× |
| `memory_backlog/workflows/4096` | 222,759.6 / 232,787.3 / 232,928.8 | 25,963.1 / 26,680.0 / 27,262.7 | 8.58× |
| `query_projection_read_memory` | 0.887 / 1.209 / 5.781 | 0.589 / 0.598 / 0.603 | 1.51× |
| `query_projection_update_memory` | 1.630 / 3.235 / 16.006 | 1.086 / 1.113 / 1.737 | 1.50× |
| `select_all_activity_race_memory` | 7.970 / 8.255 / 11.217 | 5.846 / 5.961 / 6.072 | 1.36× |
| `select_registration_memory` | 4.004 / 4.406 / 11.335 | 3.617 / 3.776 / 3.946 | 1.11× |
| `select_replay_recorded_winner_memory` | 8.502 / 9.782 / 10.315 | 6.596 / 7.215 / 7.307 | 1.29× |
| `signal_send_consume_memory` | 4.110 / 4.289 / 6.713 | 2.305 / 2.348 / 2.481 | 1.78× |
| `timer_due_scan_wakeup_memory` | 1.435 / 1.641 / 3.042 | 1.197 / 1.245 / 1.276 | 1.20× |
| `workflow_cached_wake_poll_memory` | 4.608 / 4.793 / 4.874 | 3.857 / 4.286 / 5.363 | 1.19× |
| `workflow_replay_large_history_memory` | 35.090 / 35.982 / 36.179 | 33.118 / 34.160 / 35.998 | 1.06× |
| `workflow_replay_small_history_memory` | 6.797 / 6.987 / 8.514 | 6.018 / 6.479 / 7.375 | 1.13× |
| `workflow_task_append_commit_memory` | 1.910 / 2.543 / 10.908 | 1.425 / 1.578 / 1.645 | 1.34× |
| `workflow_task_claim_memory` | 1.061 / 2.123 / 7.135 | 0.664 / 0.811 / 0.869 | 1.60× |
| `workflow_task_schedule_activity_memory` | 4.171 / 4.865 / 12.699 | 3.591 / 3.731 / 3.880 | 1.16× |

## Checks for regressions

All 33 median throughput ratios above cleared the 0.95 gate. The
largest median slowdown was child-map materialization, where this fixture
admits and dispatches 64 of 128 children. Tracking the live children and
the pending outbox separately adds work to this first commit. Sharing
run IDs and identical workflow types reduced that cost. Three extra
comparisons during development measured 237.12 versus 243.28 µs at p50.

Cached wake and activity-map materialization had higher p99 sample averages
in the broad run. Three further pairs after the builds and tests finished
used the same sample settings and alternated which version ran first.

| Benchmark | Before µs | After µs | Speedup |
| --- | ---: | ---: | ---: |
| `activity_map_materialize_memory` | 156.86 / 158.28 / 159.89 | 156.13 / 158.65 / 161.66 | 1.00× |
| `child_workflow_map_materialize_memory` | 236.03 / 237.89 / 245.23 | 243.17 / 244.61 / 259.75 | 0.97× |
| `workflow_cached_wake_poll_memory` | 3.952 / 4.229 / 4.754 | 3.158 / 3.385 / 3.526 | 1.25× |

The child-map setup cost persisted at 3.0% at p50 and 5.9% at p99 in
these pairs. The 16-item end-to-end workload was essentially flat, and the
128-item workload more than doubled throughput. The cached wake and
activity-map tail increases from the broad run did not recur at that size.

### Queue and registration diagnostics

A separate release-mode probe compared three repetitions per build on the
same CPU. Each immediate-release measurement cloned the worker's claim
options, claimed the first run and released it without committing, 50
times per repetition with 1,024 open runs. Values are medians of the
per-repetition averages.

| Queue layout | Before | After |
| --- | ---: | ---: |
| One run per queue, worker serves the first queue | 384 ns | 541 ns |
| One queue, distinct types, worker serves only the first type | 383 ns | 452 ns |
| One queue, worker registers all 1,024 types | 15.51 µs | 14.92 µs |

Routing a release back to the ready queue adds a lookup. In the first row,
this costs 157 ns per cycle, a 41% increase for this isolated operation.
A hash table eliminated most of the first-row penalty in a trial and
increased the cost of the second row. Grouping by workflow type made
a claim search every registered type, even with the first run eligible.
The chosen index groups only by namespace and queue. It preserves the
worker's run order and avoids the type-by-type search.

A separate probe held all claims, registered one signal wait per run,
sent one matching delivery to each run, then claimed and closed them.
At 32 runs the registration phase rose from 87 to 110 µs. Sending fell
from 147 to 76 µs, and closing from 269 to 181 µs. At 4,096 runs those
three phases fell from 84.5 to 40.0 ms, 119.4 to 33.4 ms, and 614.9 to
72.9 ms. A worker polling the wrong queue 300 times averaged 30.5 µs
per miss before and 62 ns after.

For a single 16,384-way signal race, duplicating the entire wait index
during registration initially slowed the first task. Sharing one persistent
tree on the first homogeneous batch brought registration from 9.37 to
7.39 ms. Registration, delivery of the last branch and the cached wake
together fell from 19.35 to 12.75 ms. The probe checked the four events,
winner index and value after each race.

## Correctness and limits

The [memory tests](../../src/memory.rs) compare ordered tables with a
standard ordered map and check snapshot isolation, mixed registration
order, delayed release, expiry, stale leases, foreign wait IDs, replacement
across wait kinds, rollback after failed child routing, cancellation and
continuation, payload roots and interleaved map pages. The
[runtime tests](../../src/runtime.rs) verify cancellation order and
identity. The full provider suite ran with PostgreSQL and S3-compatible
storage enabled. SQLite and PostgreSQL handoff tests ran against the
rebuilt native module.

Claims can still skip a prefix of held, delayed or unregistered work in
the selected queue. Maintenance scans active timers and outstanding
activities. Additional eligibility indexes would add writes and more
state to reconcile on every wake, release and lease expiry. The results
here describe one local memory provider and do not predict SQL throughput.
