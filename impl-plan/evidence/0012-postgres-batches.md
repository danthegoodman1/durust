# Postgres claims, commits and child-map contention

The control is `b63e53a`, which already includes the shared worker changes
for [wakeups](0012-worker-wakeups.md) and [pool pressure](0012-batch-progress.md).
The candidate is `4b9cd27`. It uses the same worker settings, durability
settings and history format. The subsequent merge of #20 changes SQLite
and leaves the Postgres provider unchanged.

## Workload measurements

Release builds of `durust-benchmark-workload` used Rust 1.100.0 on an
Intel Core Ultra 9 285 running Linux x86-64. A local Docker container ran
PostgreSQL 16.16 from `postgres:16-alpine`, with `pg_stat_statements`
preloaded. Fsync, synchronous commit and full-page writes were on.
Each invocation created a new database. The runner verified the outputs
and every reported success had zero database deadlocks.

The table uses three pairs per profile. The candidate ran first, second
and first in the three pairs. Except for the individual processing runs,
each column reports the median for that metric. Processing excludes
setup and verification. Elapsed time includes both. SQL calls are from
the processing window. Latencies are percentiles of workflow commit
calls, which can contain multiple tasks.

| Profile | Roots | Workers | Shards | Partitions | Pool | Concurrency | Prefetch | Activity completion batch |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Mixed | 1,000 | 4 | 1 | 1 | 8 | 1 | 1 | 1 |
| Sharded mixed | 1,000 | 10 | 100 | 16 | 24 | 8 | 32 | 32 |
| Batched mixed | 128 | 1 | 1 | 1 | 8 | 32 | 32 | 32 |
| Signal batch | 32 | 4 | 1 | 1 | 8 | 1 | 1 | 1 |

All used batch 32, 12 passes per round and zero activity delay. Each
mixed root completed eight semantic actions, including three activities,
a child start and completion, and a timer fire. Signal batch used 32
pre-buffered signals per root. The measurements include time to send
them in setup. Each delivery still commits independently.

| Profile | Version | Processing runs (ms) | Elapsed (ms) | SQL calls | Commit p50 / p95 / p99 (ms) |
| --- | --- | --- | ---: | ---: | --- |
| Mixed | Control | 27,170 / 27,209 / 27,247 | 33,065 | 160,643 | 4.00 / 7.42 / 8.22 |
| Mixed | Candidate | 24,810 / 24,640 / 24,691 | 29,540 | 134,435 | 3.95 / 5.62 / 6.25 |
| Sharded mixed | Control | 2,422 / 2,334 / 2,372 | 8,166 | 33,859 | 6.46 / 10.05 / 11.81 |
| Sharded mixed | Candidate | 1,735 / 1,786 / 1,744 | 6,810 | 26,439 | 5.70 / 7.39 / 9.30 |
| Batched mixed | Control | 637 / 647 / 646 | 1,407 | 1,729 | 5.08 / 7.97 / 11.62 |
| Batched mixed | Candidate | 545 / 557 / 537 | 1,212 | 1,091 | 4.63 / 7.04 / 10.20 |
| Signal batch | Control | 287 / 284 / 288 | 3,554 | 3,822 | 24.52 / 28.10 / 28.36 |
| Signal batch | Candidate | 127 / 128 / 131 | 2,703 | 588 | 5.56 / 8.84 / 8.88 |

Processing throughput rose from 294 to 324 actions/s for mixed (1.10×),
3,372 to 4,587 for sharded mixed (1.36×), 1,585 to 1,880 for batched
mixed (1.19×), and 3,682 to 8,221 for signal batch (2.23×). Including
setup and verification the corresponding ratios were 1.12×, 1.20×,
1.16× and 1.31×. One candidate batched run had a 22.58 ms commit p99
and one sharded run spent 10.22 s in setup.

`durust-benchmark-compare` passed the 0.95 throughput gate on the
median-processing runs against both the control and the checked-in
Postgres baselines. Ratios against the checked-in files were 1.053 and
4.046 for one and 100 shards. Those files predate other optimizations.
The same-server `postgres-write-ceiling` diagnostic used the sharded
settings and completed 8,000 operations in 3,292, 3,297 and 3,271 ms.
It uses one transaction per operation. Mixed mode can group several
semantic actions in a transaction.

An initial pair overlapped the test suite on a second database server
on the same machine. For context, the single-shard processing times
in that pair were 27.99 s and 28.47 s. The measurements above start
after those tests ended. Short exploratory runs also showed large swings
in WAL sync waits. In one trial the same 128-root control took 12.96 s
compared with 3.18 s in an earlier trial. The statement counts help
distinguish changes in database work from timing noise.

## Individual operations

[Criterion](../../benches/replay_core.rs) uses the
`postgres_provider_hot_paths` group, 10 samples, a one-second warmup and
a five-second measurement target. The control compiled the new cases
against the original provider. The 256-activity cases time one commit
with real scheduled activities. The cancellation case withdraws every
command in that commit. The timer burst fires 64 waits for a run in
one sweep. The backlog case closes a different run while 16,384
activities are pending. Fixture construction is outside the timed
operation. The table reports Criterion point estimates on the integrated
branch (`52fa640`). The backlog comparison starts at `e12374a`, just before indexed
cleanup, to isolate that change from the earlier work.

| Operation | Control (ms) | Candidate (ms) | Ratio |
| --- | ---: | ---: | ---: |
| Claim one workflow task | 3.019 | 2.557 | 1.18× |
| Commit one activity | 3.132 | 2.685 | 1.17× |
| Commit 256 activities | 29.655 | 6.463 | 4.59× |
| Schedule and cancel 256 activities | 150.530 | 9.672 | 15.56× |
| Terminal commit with 16,384 unrelated tasks | 3.957 | 2.853 | 1.39× |
| History stream | 0.131 | 0.080 | 1.63× |
| Chunked history stream | 1.253 | 0.771 | 1.63× |
| Activity claim and completion | 5.361 | 4.843 | 1.11× |
| One due timer | 2.774 | 2.463 | 1.13× |
| 64 due timers | 28.283 | 3.185 | 8.88× |
| Signal send and consume | 3.441 | 2.704 | 1.27× |
| Child start and parent wakeup | 3.529 | 2.803 | 1.26× |

## Child-map contention

With the sharded mixed settings above, `--mode child-map` used 32 items
per parent and eight in flight. At 40 parents, both the control and
`e7efbbf` exhausted transaction retries with SQLSTATE `40P01`. The server
reported workers waiting on each other's `child_workflow_maps` rows.
There is no successful control time for this profile.

Two batches can contain disjoint children from the same parents in
opposite orders. The provider locks the affected descriptors in key
order before locking parent rows in run order. Sibling outcomes are
applied in submitted order. Each step reads the counters left by the
preceding step. In the [two-connection regression](../../src/postgres/tests.rs),
one connection holds the first key and observes the other connection
waiting for it. It then acquires the second key with `NOWAIT` before
releasing both. Both maps must complete.

| 40 parents, 1,280 children | Processing runs (ms) | Median elapsed (ms) | Commit p50 / p95 / p99 (ms) |
| --- | --- | ---: | --- |
| Ordered locks, `9d66798` | 1,672 / 1,702 / 1,784 | 1,904 | 10.58 / 69.78 / 119.08 |
| Plus prepared map statements, `4b9cd27` | 1,276 / 1,362 / 1,410 | 1,504 | 8.52 / 51.32 / 85.71 |

The candidate also verified 120 parents and 3,840 child completions in
4.29 s of processing with zero deadlocks. These tests exercise overlapping
child completions. Cancellation, retries and other transaction shapes
still need the existing transaction abort handling.

## Storage work and correctness

- The pool reuses fixed SQL on each physical connection. Schema names are
  fixed per pool. Per-request values, including batches, stay in parameters.
  A one-connection test varies queues, runs and batch widths and checks that
  the cache size stabilizes. See [deployment notes](../../README.md#postgres-connection-pooling-and-cleanup-indexes).
- Single and batch claims use the same selection, shard and lease checks.
  The single workflow path previously ignored the caller's shard filter.
  A test first reproduced this with an empty filter. The lease update
  allocates tokens and pairs returned rows by ID before committing.
  Tests permute the rows and reject missing, negative and null tokens.
- A nonempty timer batch with live runs issues five statements excluding
  transaction control, down from 257 for 64 waits. The limited selection
  keeps its due order and skips locked waits. Each run receives contiguous
  event IDs and publishes its last wake in the same transaction.
  [Shared conformance](../../tests/provider_conformance.rs) covers
  interleaved runs, repeated wait IDs, foreign owners and duplicate deletes.
  A Postgres test rolls back after another worker skips the held waits.
- Scheduling and withdrawing ordinary activities, upserting and deleting
  waits, and consuming signals each use set operations. The transaction
  checks the run and the claim first. Map cancellations still go through
  the map engine, including cancellation of started descendants.
- One statement removes terminal operational data. Deleted descriptors
  supply the page and result keys. Continued runs retain signal deduplication
  rows. A plan and ownership test closes two of 4,000 runs and checks the
  remaining rows in each table.

In a separate rolled-back SQL probe, each table had 100,000 rows with
distinct run IDs and a 300-byte task field. After `ANALYZE`, a one-run
delete with `EXPLAIN (ANALYZE, BUFFERS)` rejected 99,999 rows in each
sequential scan. The run indexes changed all three to index scans.

| Table | Sequential (ms) | Indexed (ms) |
| --- | ---: | ---: |
| `activity_tasks` | 5.443 | 0.038 |
| `activity_maps` | 4.707 | 0.039 |
| `child_workflow_maps` | 4.936 | 0.039 |

These are single-statement observations. The extra indexes cost space
and add writes. The 256-activity scheduling estimate moved from 6.88 ms
before the cleanup change to 6.96 ms after it. The schedule-and-cancel
estimate moved from 8.89 ms to 9.86 ms in those two runs. Both operations
remain faster than the control.
