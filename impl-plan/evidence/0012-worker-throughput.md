# Worker throughput under backlog

Two different bottlenecks showed up in the mixed workload. Postgres benefited
from fewer round trips per workflow. SQLite spent most of its time sorting
ready tasks and scanning unrelated rows during cleanup. These results apply
to separate providers and workloads.

## Postgres workflow prefetch

The [worker](../../src/worker.rs) limits each claim to the smaller of
`max_concurrent_workflow_tasks` and `workflow_task_prefetch_limit`. Both
default to one. The separate `workflow_task_commit_batch_size` also defaults
to one. Setting concurrency alone leaves the worker claiming one task per pass.

One worker processed 128 parent workflows on local Postgres 17.12 with 40
connections, activation concurrency 32 and activity completion batch 32.
Only `--activation-prefetch-limit` changed between runs of the same binary.

| Prefetch | Processing seconds, three runs | Median parents/s | Median claim calls | Median commit calls |
| ---: | --- | ---: | ---: | ---: |
| 1 | 7.301, 7.317, 7.282 | 17.53 | 1,029 | 1,023 |
| 32 | 0.755, 0.770, 0.725 | 169.64 | 54 | 57 |

Processing was **9.68× faster**. Including setup and verification, median
elapsed time fell from 8.111 to 1.509 seconds (5.37×). Each run verified
1,024 semantic actions, 384 activity tasks and 128 timer fires. Individual
commit calls took longer as each carried more tasks. Median run p50/p95/p99
went from 3.13/4.44/4.85 ms to 5.00/8.91/11.36 ms.

**Pool pressure can stop progress.** With eight connections and prefetch 32,
the same workload stalled with 32 claims held and 30 terminal runs. Three
samples five seconds apart showed unchanged counts before the 25-second
timeout. A separate run on `89a7331` also stalled. With eight connections
and prefetch eight, one run completed in 1.417 processing seconds. This does
not establish a safe pool size for other workloads or worker counts. The
cause needs a deterministic reproduction. Worker defaults are unchanged.

## SQLite queue depth

Both old claim indexes had extra keys ahead of SQLite's implicit rowid.
Returning the first eligible row in queue order required sorting the eligible
set on every claim. The [new queries and indexes](../../src/sqlite.rs) stream
immediate work in rowid order and merge in due workflow releases. Future
releases are skipped by the workflow index. Due releases can still require a
sort, and the worker may need to skip held or unregistered tasks. Terminal
cleanup now looks up activities and children by owner.

Single-file SQLite 3.46.1 used WAL and `synchronous=FULL` throughout. The
following runs used fresh files on tmpfs to isolate CPU and query costs.
Activation concurrency, prefetch and activity completion batch were all one.

| Parents | Workers | Before, processing seconds | After, processing seconds | Median speedup |
| ---: | ---: | --- | --- | ---: |
| 1,000 | 1 | 2.164, 2.100, 2.252 | 1.155, 1.038, 1.075 | 2.01× |
| 1,000 | 4 | 2.486, 3.295, 2.170 | 1.254, 1.354, 1.161 | 1.98× |
| 10,000 | 1 | 118.771, 145.854, 139.327 | 10.843, 10.699, 10.775 | **12.93×** |

At 10,000 parents, throughput rose from 71.77 to 928.03 parents/s. Median
elapsed time including setup and verification fell from 139.962 to 11.354
seconds. All six runs completed 80,000 semantic actions, 80,000 workflow
tasks, 30,000 activity tasks and 10,000 timer fires. One cross-check on
`89a7331`, which already had the parent workflow index, took 108.366 seconds
before and 10.214 after applying the remaining SQLite changes.

| Operation at 10,000 parents | Median total seconds | Median run p50/p95/p99 in µs |
| --- | ---: | --- |
| Workflow claim before | 78.26 | 1,115 / 1,400 / 1,519 |
| Workflow claim after | 1.26 | 14 / 23 / 28 |
| Workflow commit before | 54.11 | 84 / 3,381 / 4,178 |
| Workflow commit after | 5.35 | 61 / 122 / 158 |

**Storage matters.** On ext4, one worker processing 1,000 parents took
49.906 seconds before and 48.526 after in a quiet run (1.03×). A pair under
concurrent build load took 58.820 and 51.386 seconds. Even after the change,
median claim and commit latencies were about 2 ms each on disk. The tmpfs
results do not measure durable storage latency.

## Cold cost and regression coverage

The [Criterion backlog group](../../benches/replay_core.rs) times the first
claim of each kind on a fresh backend, excluding setup and teardown. Ranges
below span the point estimates of two runs per revision, in microseconds.

| Benchmark | Before | After |
| --- | ---: | ---: |
| Workflow claim, 1 ready | 30.0–30.2 | 59.4–59.5 |
| Workflow claim, 1,024 ready | 185.8–192.2 | 67.8–69.5 |
| Activity claim, 1 ready | 42.2–42.5 | 38.7–39.2 |
| Activity claim, 1,024 ready | 431.7–485.4 | 55.2–56.3 |
| One workflow with one activity, end to end | 536–537 | 557–579 |

The more complex workflow query costs about 29 µs extra on first use at
depth one. A persistent connection caches the prepared statement. This
tradeoff favors workers draining backlogs over one-shot workloads.

Before the change, growing a ready queue from 1 to 1,024 rows raised SQLite
VM steps to the first workflow from 40 to 14,362 and to the first activity
from 39 to 18,453. The regression test bounds both at twice their one-row
cost after migrating old indexes, before and after `ANALYZE`. Separate tests
check future releases, cleanup plans, queue order across reopen, lease
expiry, stale commits and skipping unregistered types.

## Measurement setup

The control was `ec3e8d3` on Linux x86-64, Intel Core Ultra 9 285, Rust
1.100.0 release builds. The [workload runner](../../benchtools/src/bin/durust-benchmark-workload.rs)
used mixed mode, one shard, one physical partition, zero activity delay,
`--batch 32` and JSON output. This batch option sets workflow commit size,
activity claim size and activity concurrency. The round limits were 10,000
for Postgres and 20,000 for SQLite. Postgres ran in a local container with
`fsync` and `synchronous_commit` enabled. Each comparison kept CPU affinity
fixed. Criterion used a 0.2 s warmup, 1 s measurement target, 10 samples
for the backlog group and 20 for the existing one-activity benchmark.

Setup starts parents and buffers signals. Processing runs the boot activity,
child workflow and its activity, signal handling, zero-duration timer and
finish activity. Verification checks each output. Ratios use unrounded median
times. These local comparisons leave the checked-in release baselines intact.
