# Latency between workflow and activity loops

A worker can put its workflow loop to sleep just before its activity loop
commits a result. The next claim can then wait for a polling deadline,
starting at 100 ms and backing off to one second. The reverse handoff can
also stall. Benchmarks that repeatedly call `run_until_idle` skip these waits.

The [Rust worker](../../src/worker.rs) now wakes an idle peer after a
successful publication. Each loop starts listening before its claim so
that a publication racing with an empty response still wakes it. Hints
coalesce. A fresh provider claim still determines ownership. Error backoff,
maintenance cadence and the polling defaults stay unchanged.

## End-to-end measurements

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

These results apply to handoffs between loops on the same idle worker.
Other workers and external clients still rely on provider readiness or
polling. Saturated queues and slow activities can hide the idle waits.

## Regression checks

[Loop tests](../../tests/worker_run.rs) suppress provider wakeups and drive
the worker directly. The control strands the first chain. The tests cover
an empty claim delayed through publication, cached and evicted workflows,
scalar and batched commits, a stale completion beside a successful one,
a parked sibling, timer maintenance, a terminal failure and an activity map.
The SQLite integration test sets the idle fallback to one hour.
