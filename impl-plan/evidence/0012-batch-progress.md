# Batched workflow progress under pool pressure

With a prefetch limit of 32, a worker could stall with 32 claims held even
when the database was idle. A ready task was waiting for a connection to
commit. Other tasks in the same batch held or were queued for all the
connections. Only this worker could poll those reads to completion, and it
was waiting exclusively for the commit. A per-item claim release could
encounter the same cycle.

The [worker](../../src/worker.rs) gives the write the first poll, then
continues polling pending preparations in claim order while the write is
blocked. A finished result occupies its existing slot until the worker can
submit it. A failed commit RPC cancels outstanding reads before attempting
releases. The prefetch bound, recovery budgets and provider fencing still
apply. The worker never starts a second commit while one is pending.

## Proof of progress

The [two-task regression](../../tests/replay_core.rs) gates a history
read, a commit and a claim release on the same permit. The control stalls
on the first case. The worker now commits both tasks, recovers from a
rejected item and recovers from a rejected batch with either read delayed.
Each case checks the history before retry and completes without advancing
the provider clock. The cached recovery tests also check that a long cold
replay cannot hold up the first ready commit.

The [Criterion benchmark](../../benches/replay_core.rs)
`postgres_provider_hot_paths/workflow_batch_under_pool_pressure` runs one
immediately ready task alongside 15 signal reads with eight connections.
It checks all 16 commits and times only the batch. The estimate was
13.91 ms with ten samples, a one-second warmup and a five-second target.

## Mixed workload

The release build of `durust-benchmark-workload` ran on Linux x86-64 with
Rust 1.100.0 and one logical CPU on an Intel Core Ultra 9 285. Postgres 17
ran locally in Docker with normal durability. Each run used a fresh database,
one worker, 128 parents, one shard, one partition, activation concurrency 32,
batch 32, activity completion batch 32, zero activity delay and a limit of
10,000 rounds. Every completed run verified 128 parents, 1,024 semantic
actions, 384 activities and 128 timer fires.

| Pool | Prefetch | Worker | Processing times (ms) | Median parents/s |
| ---: | ---: | --- | --- | ---: |
| 8 | 32 | Before | Stalled at the 12 s timeout | |
| 8 | 32 | After | 644, 648, 635 | 198.89 |
| 1 | 32 | After | 656, 647, 648 | 197.67 |
| 40 | 32 | Before | 709, 711, 710 | 180.20 |
| 40 | 32 | After | 685, 678, 670 | 188.71 |

The control was `a8815da`. With 40 connections the median processing time
fell by 4.5%. Median total time changed from 1.511 s to 1.516 s. Commit
calls fell from a median of 57 to 49, with median run p99 per call rising
from 10.65 ms to 24.68 ms as the batches grew.

## Effect of prefetch on the fixed worker

In three more paired runs with eight connections, only the prefetch limit
changed. The order alternated between pairs.

| Prefetch | Processing times (ms) | Median elapsed (ms) | Claim calls | Commit calls | Median parents/s |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | 7,353, 7,494, 7,448 | 8,239 | 1,029 | 1,023 | 17.19 |
| 32 | 629, 642, 645 | 1,424 | 54 | 49 | 199.26 |

Processing throughput improved **11.59×**. Including setup and verification,
the speedup was **5.78×**. Median run p50/p95/p99 commit latency went from
3.37/4.70/5.06 ms to 4.98/7.77/13.30 ms per call. These ratios measure
batching on the same binary. The code change lets the smaller pool finish
the larger batches. Worker defaults stay unchanged.
