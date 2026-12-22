# SQLite batches and fsyncs

SQLite runs one write transaction at a time, and each durable commit waits for
an fsync. On the machine below an fsync takes 4 ms, so the number of fsyncs per
workflow sets the throughput.

A claim, commit or completion batch runs in one transaction and costs one
fsync, whatever its size. Each item has its own savepoint: a rejected item rolls
back alone, and its neighbors commit. A task that fails to claim ends the batch,
which returns the tasks claimed before it.

Batches form only when a worker raises its limits. Every limit defaults to one;
see [worker configuration](../../README.md#worker-registration).

## Workflow claims wait for the next commit's fsync

A workflow claim commits to the WAL and returns without an fsync. The WAL is
written in order, so the next durable commit's fsync covers the claim too.

A power loss in between forgets the claim. That is the state an expired lease
leaves: the task is claimable again. Every holder died with the host, because
WAL mode confines a database to one machine, so no stale worker can commit under
a token that is handed out again.

A crashed process loses nothing. The operating system still holds the write.

Activity claims keep their fsync. A claim starts an attempt that counts against
the activity's retry policy. If a power loss forgot it, an activity limited to
one attempt could run twice.

## Draining a backlog

[`worker_run_backlog/sqlite`](../../benches/replay_core.rs) starts 64 workflows
of one activity each, then times one worker from entering `Worker::run` to the
last workflow commit. Width sets the worker's concurrency and all its batch
limits.

| Width | Revision | Median (ms) | p95 (ms) | p99 (ms) | Median speedup |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Control | 1,022.2 | 1,221.7 | 1,268.4 | |
| 1 | Batch transactions | 1,024.2 | 1,191.6 | 1,225.6 | 1.00× |
| 1 | And deferred claim fsync | 699.8 | 829.8 | 880.2 | 1.46× |
| 32 | Control | 1,004.6 | 1,185.6 | 1,269.6 | |
| 32 | Batch transactions | 68.3 | 88.5 | 136.5 | 14.7× |
| 32 | And deferred claim fsync | 49.0 | 64.3 | 70.2 | 20.5× |

The control is `af7bd8e` with the same harness. Six paired rounds alternated the
order, for 60 samples each.

## Mixed workload

`durust-benchmark-workload --backend sqlite --mode mixed --batch 32`, in median
workflows per second. Width sets activation concurrency, prefetch and the
activity completion batch.

| Storage | Width | Workers | Workflows | Control | Batch transactions | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| NVMe | 1 | 1 | 200 | 18.3 | 20.4 | 1.11× |
| NVMe | 1 | 4 | 200 | 17.8 | 20.7 | 1.16× |
| NVMe | 32 | 1 | 300 | 20.3 | 347.5 | 17.1× |
| NVMe | 32 | 4 | 300 | 20.3 | 331.6 | 16.3× |
| tmpfs | 1 | 1 | 1,000 | 579 | 584 | 1.01× |
| tmpfs | 1 | 4 | 1,000 | 568 | 576 | 1.01× |
| tmpfs | 32 | 1 | 2,000 | 858 | 976 | 1.14× |
| tmpfs | 32 | 4 | 2,000 | 748 | 873 | 1.17× |

Each cell is the median of four to seven runs that alternated revisions.

A separate set of three to seven runs adds the deferred claim fsync:

| Storage | Width | Workers | Workflows | Control | Batch transactions | And deferred claim fsync |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| NVMe | 1 | 1 | 200 | 18.8 | 21.1 | 33.1 |
| NVMe | 1 | 4 | 200 | 18.0 | 19.9 | 31.1 |
| NVMe | 32 | 1 | 1,000 | | 336.6 | 425.5 |
| NVMe | 32 | 4 | 1,000 | | 320.5 | 396.5 |
| tmpfs | 1 | 1 | 1,000 | 524 | 536 | 502 |
| tmpfs | 32 | 1 | 2,000 | 805 | 916 | 887 |

Switching the sync mode costs CPU on every claim. The tmpfs medians fell 3% and
6%, within the spread of the runs.

All runs used one shared SQLite connection, fresh databases, WAL and Rust
1.100.0 on Linux x86-64 with an Intel Core Ultra 9 285. NVMe rows used ext4.
On tmpfs an fsync is free, so those rows isolate CPU cost.

## Regression checks

[The durability tests](../../tests/sqlite_durability.rs) wrap SQLite's VFS to
count fsyncs and record how much of the WAL each one covers. They assert the
fsync count of every claim, commit and completion. Restarts from a WAL cut at
and inside each frame, with the tail missing or zeroed, check that a batch
survives a power loss whole or not at all. They also check that a workflow claim lost this way is claimable again, that the
next commit carries it to disk, and that an activity claim survives.

[Provider conformance](../../tests/provider_conformance.rs) fails the middle
commit of three after its history row is written, on every provider, and checks
that only that item rolls back.
