# Wide signal waits

The [Rust runtime](../../src/runtime.rs) used to search all earlier requests
when registering a waiter. It scanned outstanding and consumed deliveries
for each inbox reply. Cancelling a select loser also filtered the entire
request vector. Doubling the branch count could quadruple the work.

A waiter now remembers its position in the current poll's request vector.
The command sequence must match before it can reuse or clear that position.
This check matters after the worker drains the vector or resumes a cached
future. The worker skips cleared slots in one pass and preserves poll order.
Registration and withdrawal take amortized constant time in the request
vector. A task-local ordered set checks delivery IDs in logarithmic time.
Its entries cover outstanding offers and consumed deliveries. A losing
offer frees its ID. Hydration and consumption keep the ID reserved.

The hint costs one machine word per signal future. The set owns one extra
copy of each reserved ID until the task ends. Neither changes persisted
history, the provider interface or worker defaults.

## Cached select

The [Criterion group](../../benches/replay_core.rs)
`cached_signal_race_memory` registers all waits on the first task. Only the
last branch receives a signal. The timed second task includes the claim,
inbox reads, winner selection, withdrawals and commit. Every iteration
checks four history events and the selected branch and value.

| Branches | Before p50 / p95 / p99 (µs) | After p50 / p95 / p99 (µs) | Median speedup |
| ---: | ---: | ---: | ---: |
| 8 | 8.40 / 8.83 / 8.91 | 8.00 / 8.18 / 8.26 | 1.05× |
| 256 | 197 / 208 / 217 | 157 / 158 / 159 | 1.26× |
| 2,048 | 3,886 / 4,179 / 4,206 | 1,337 / 1,363 / 1,381 | 2.91× |
| 8,192 | 55,915 / 59,720 / 60,162 | 5,941 / 6,284 / 6,298 | 9.41× |
| 16,384 | 220,660 / 232,300 / 232,365 | 12,479 / 13,196 / 13,531 | **17.68×** |

Each column pools three runs of ten flat samples, with a 200 ms warmup
and 650 ms measurement target. Each sample is the average time per
iteration in that sample. The upper percentiles use nearest rank, so p99
is the maximum sample. Both revisions used the same harness and default
worker settings with a single memory backend per iteration.

## Join over buffered signals

The [workload runner](../../benchtools/src/bin/durust-benchmark-workload.rs)
used memory, `signal-batch` mode, one worker, one shard, one partition,
activation concurrency and prefetch one, batch 32 and activity completion
batch one. Each workflow consumed one delivery per name in one task and one
inbox batch. Every run verified the exact ordered output and the history
length. Histories above 10,000 events require multiple verification pages.

| Width | Workflows | Before processing (ms) | After processing (ms) | Processing speedup | Total speedup |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 64 | 3.82 | 3.73 | 1.02× | 1.02× |
| 256 | 4 | 3.81 | 3.54 | 1.07× | 1.00× |
| 2,048 | 1 | 11.87 | 7.80 | 1.52× | 1.12× |
| 8,192 | 1 | 115.67 | 40.02 | 2.89× | 1.43× |
| 16,384 | 1 | 351.61 | 83.02 | 4.24× | 1.78× |
| 32,768 | 1 | 2,099.21 | 183.02 | 11.47× | 3.48× |
| 65,536 | 1 | 10,559.12 | 354.46 | **29.79×** | **7.21×** |

At width 65,536, processing took 10,559 / 11,302 / 10,362 ms before
and 354 / 354 / 381 ms after. Median elapsed time including setup and
verification fell from 11,849 to 1,643 ms. Median peak process RSS was
188.66 MiB before and 188.36 MiB after. Sending 65,536 signals during
setup now accounts for most of the elapsed time.

Storage costs limit the benefit. A single SQLite cross-check with a fresh
WAL/FULL file on tmpfs took 3,599 ms before and 827 ms after for processing
32,768 signals. Time including setup and verification went from 4,225 ms
to 1,414 ms. This check excludes physical disk latency.

## Small-workload checks

The first implementation used a second ordered index for request positions.
It slowed the eight-way race by about 6%. Letting each waiter carry a
checked position removed that index. The first three short comparisons
also showed a 5% increase in median cached activity wake time. Six longer
pairs with 40 Criterion samples each, a 300 ms warmup and a 1.2 s target
gave the following results.

| Benchmark | Before p50 / p95 / p99 (µs) | After p50 / p95 / p99 (µs) |
| --- | ---: | ---: |
| `workflow_cached_wake_poll_memory` | 4.017 / 4.317 / 4.408 | 4.035 / 4.722 / 5.104 |
| `select_registration_memory` | 4.034 / 4.355 / 6.876 | 4.062 / 4.539 / 6.757 |
| `select_replay_recorded_winner_memory` | 8.492 / 8.722 / 9.058 | 8.485 / 8.859 / 9.064 |

Cached activity wake p99 rose in the six pairs. Eight more isolated pairs
with the same settings measured 5.458 µs before and 5.663 µs after at p99.
Pooling all 14 longer pairs gives 4.036 / 4.734 / 5.282 µs before and
4.066 / 4.913 / 5.516 µs after. The median increase was 0.7% and the p99
increase was 4.4%. These are percentiles of sample averages. This control
uses no signals and remains within the throughput gate.

## Measurement and correctness

The control used `3d47047` with the same benchmark and verification changes
as the candidate. Rust 1.100.0 release builds ran on Linux x86-64 pinned
to logical CPU 4 of an Intel Core Ultra 9 285. The two versions alternated
which ran first in the three pairs for each signal workload. The tables
include every pair.
Large widths stress the scaling of one workflow. They do not predict a
similar gain for a service handling many small workflows.

The [runtime tests](../../src/runtime.rs) compare repeated polls with an
ordered model and check reservations across blob hydration. A
[97-way replay test](../../tests/replay_core.rs) supplies two offers in
reverse order, reuses the losing delivery, rejects a duplicate, and wakes
on a fresh delivery. It runs cached and after a restart with one event per
history page. The verifier test checks the terminal event on page two.
