# Latency between workflow and activity loops

A worker can put its workflow loop to sleep just before its activity loop
commits a result. The next claim can then wait for a polling deadline,
starting at 100 ms and backing off to one second. The reverse handoff can
also stall. Benchmarks that repeatedly call `run_until_idle` skip these waits.

A client that starts a workflow on a parked worker waits the same way.

Two signals end these waits early:

- **Between one worker's loops.** The [Rust](../../src/worker.rs) and
  [TypeScript](../../typescript/packages/core/src/worker.ts) workers wake an
  idle peer after a successful publication. Each loop starts listening before
  its claim so that a publication racing with an empty response still wakes it.
- **Between users of one provider handle.** The memory, SQLite and Postgres
  providers return from `wait_for_ready` when any clone of the handle publishes
  work the caller claims. This covers client starts, signals, cancellations and
  other workers in the process. The Rust worker uses it; the TypeScript worker
  finds that work by polling.

Hints coalesce. A fresh provider claim still determines ownership. Error
backoff, maintenance cadence and the polling defaults stay unchanged. Work
published by another process or a separately opened handle is found by polling.

## API budget for `WaitForReadyRequest`

The two queue fields are optional, and each worker loop names only the queue it
claims from. A request that always named both would hide which loop is waiting,
and every client start would cost the idle activity loop an empty claim. Measured
that way, Postgres throughput fell 4% while a client started activity-free
workflows continuously (226 to 217 workflows/sec); with one queue named it
matched the control. The bounded invariant is at most one extra claim per
publication, made only by a loop that can use it. The contract stays generic:
a provider may ignore the fields, and the trait's default still sleeps.
[Provider conformance](../../tests/provider_conformance.rs) runs one table of
operations against all three providers and checks which callers each one wakes.

## Handoffs between a Rust worker's loops

The [Criterion group](../../benches/replay_core.rs) is
`worker_run_activity_chain/{sqlite,postgres}`. One workflow doubles 5 three
times on a single worker serving both queues. Timing starts at entry to
`Worker::run` and stops when the driver observes the fourth workflow commit.
Setup, workflow start, shutdown and verification are outside that interval.
Every iteration checks three completed activities, eight history events and
the terminal value 40.

| Provider | Revision | Median (ms) | p95 (ms) | p99 (ms) | Median speedup |
| --- | --- | ---: | ---: | ---: | ---: |
| Postgres | Control | 596.777 | 1,043.295 | 1,106.401 | |
| Postgres | Local wakeups | 65.912 | 176.720 | 392.400 | 9.05× |
| SQLite | Control | 342.957 | 584.398 | 725.470 | |
| SQLite | Local wakeups | 63.303 | 102.514 | 203.900 | 5.42× |

Each comparison uses the same harness on `89a7331` with and without the
worker change. Six paired rounds alternated which binary ran first, with
ten flat samples per round and one chain per sample. The table pools all
60 observations per revision and provider. The upper percentiles use
nearest rank, so p99 is the maximum observed. Host load varied during the
runs. The per-round medians in milliseconds show the spread.

| Round | Postgres control | Postgres wakeups | SQLite control | SQLite wakeups |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 539.79 | 112.20 | 365.14 | 61.04 |
| 2 | 583.96 | 66.33 | 340.57 | 64.78 |
| 3 | 669.77 | 134.25 | 347.20 | 86.90 |
| 4 | 887.64 | 58.11 | 532.98 | 74.95 |
| 5 | 561.38 | 52.35 | 338.59 | 60.38 |
| 6 | 741.48 | 49.97 | 344.70 | 61.10 |

The benchmark used a release build of `replay_core` with the `postgres`
feature, Rust 1.100.0, Linux x86-64 and one logical CPU on an Intel Core
Ultra 9 285. Criterion used a 150 ms warmup and an 850 ms measurement
target. SQLite used a fresh file on ext4 on NVMe with WAL and FULL sync.
Postgres 17 ran locally in Docker with default durability, a fresh schema
and a pool limit of eight. Set `DURUST_POSTGRES_URL` to enable that case.
One shard and one partition served the workflow. Concurrency, prefetch,
claim and commit batch sizes were one. The extra local activity pass was
disabled. The activity inputs and outputs were inline.

Saturated queues and slow activities can hide the idle waits.

## Starts on a parked Rust worker

`worker_run_parked_start/{sqlite,postgres}` starts a workflow with no
activities through a clone of the worker's handle, 150 ms after the previous one
finished. Timing starts at the client's call and stops at the commit that
completes the run.

| Provider | Revision | Median (ms) | p95 (ms) | p99 (ms) | Median speedup |
| --- | --- | ---: | ---: | ---: | ---: |
| Postgres | Control | 183.573 | 192.189 | 198.818 | |
| Postgres | Provider wakeups | 27.574 | 45.259 | 65.930 | 6.66× |
| SQLite | Control | 164.412 | 167.603 | 170.631 | |
| SQLite | Provider wakeups | 17.932 | 21.468 | 26.043 | 9.17× |

The control is `540577a` with the same harness. Six paired rounds alternated
which binary ran first, for 60 samples each, on the machine and SQLite
configuration above with Postgres 16 in Docker. The pause fixes where the
control's sleep ends: a worker idle for longer waits up to one second. The
activity chain above was unchanged by provider wakeups: Postgres medians were
91.4 ms before and 86.1 ms after, and SQLite 61.3 ms and 62.1 ms.

Saturated throughput was within noise in every profile except one. On tmpfs,
where a commit costs no fsync, a worker with concurrency 32 drained workflows of
two activities 5% more slowly while a client was still starting them (3,482
against 3,320 workflows/sec, 11 paired runs). It wakes sooner and so takes
smaller batches.

## Cost of a cross-process signal on Postgres

Work published by another process waits for the poll. `NOTIFY` could end that
wait, and where it runs decides its cost. `pgbench` committed one-row inserts for
five seconds per run against Postgres 16 with default durability:

| Connections | Insert only (commits/s) | `NOTIFY` in the same transaction (commits/s) |
| ---: | ---: | ---: |
| 1 | 459 | 450 |
| 8 | 1,987 | 442 |
| 32 | 7,741 | 444 |

Each cell is the median of three runs. A notifying transaction holds one
cluster-wide lock while it commits, so such transactions commit one at a time. Sent as its own statement 100 times a second, `NOTIFY` left the
32-connection insert rate unchanged (7,720 against 7,714, four paired runs).

A cross-process signal should therefore run after the commit, outside its
transaction, and coalesce publications. Polling remains the fallback for a lost
one.

## Handoffs between a TypeScript worker's loops

[worker-wake-benchmark.mjs](../../typescript/scripts/worker-wake-benchmark.mjs)
times the same three-activity chain from entering `Worker.run` to the fourth
workflow commit, 30 times in sequence per provider. Two rounds per revision
alternated order. SQLite used ext4 on NVMe.

| Provider | Revision | Medians (ms) | p95s (ms) |
| --- | --- | ---: | ---: |
| Memory | Control | 257.20, 158.30 | 457.84, 358.02 |
| Memory | Local wakeups | 1.73, 1.18 | 4.04, 2.88 |
| SQLite | Control | 305.13, 224.14 | 488.13, 384.84 |
| SQLite | Local wakeups | 38.79, 39.26 | 74.91, 75.86 |

## Regression checks

[Loop tests](../../tests/worker_run.rs) suppress provider wakeups and drive
the worker directly. The control strands the first chain. The tests cover
an empty claim delayed through publication, cached and evicted workflows,
scalar and batched commits, a stale completion beside a successful one,
a parked sibling, timer maintenance, a terminal failure and an activity map.
The SQLite integration tests set the idle fallback to one hour, both for
handoffs and for a client start on a parked worker. Another test opens the
database twice and checks that the bounded wait finds the other handle's work.

[TypeScript loop tests](../../typescript/packages/core/test/worker.test.ts) use
one-hour sleeps and cover the same handoffs, the queue and activity-name match,
and an error backoff that hints leave alone. Removing the publication, the
snapshot taken before the claim, either match condition, or the batch or failure
publication makes at least one of them fail.
