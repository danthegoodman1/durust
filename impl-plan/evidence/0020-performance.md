# 0020 performance evidence

These measurements compare the complete stack with [main at 6955a5f](https://github.com/danthegoodman1/durust/commit/6955a5f1c6326ab58bdfdc6f9851bf24ea827286).
Both checkouts ran the same workloads on the same Linux host under an
exclusive benchmark lock. The comparisons used Rust 1.100.0 and Node 24.18.0. The map benchmark
used Postgres 17 and the native mixed profile used Postgres 16. The TypeScript baseline used the published
0.2.3 native addon. The stack used the local release build.

### Map scheduling and completion

The Criterion group `paged_map_refill` starts a workflow, runs all activities
and observes the result with the existing eager API. It verifies four
parent history events. Each input page contains eight items. A one-byte
inline threshold forces offload. Values are point estimates in milliseconds
for a complete run, excluding database setup. The 64-slot runs admit up
to 64 items and complete them serially.

| Provider | Slots | 16 items, main → stack | 64 items | 128 items |
| --- | ---: | ---: | ---: | ---: |
| SQLite | 1 | 3.23 → 2.41 | 22.20 → 7.26 | 73.89 → 14.00 |
| SQLite | 64 | 2.11 → 2.11 | 6.75 → 6.44 | 44.85 → 14.53 |
| Postgres | 1 | 153.5 → 124.1 | 866.9 → 441.9 | 2,903 → 880 |
| Postgres | 64 | 123.4 → 122.4 | 429.4 → 414.7 | 1,885 → 1,033 |

The last Postgres estimate had two high outliers and a wide interval
(838–1,340 ms). At 64 slots the small maps require no refills. The largest
gains appear when a full input scan would otherwise repeat on every completion.

The durable regression gate is `map_blob_io_is_linear`. It counts provider
hydrations and decoded blob bytes, excluding writes, digest verification
and the eager inspection APIs. For one slot the original SQLite
[probe](0020-review-probes.rs) counted all but the last activity, including
the input read for each claim. The new test checks the same offload pattern
using fixed-width arrays, with separate counters at each boundary.

| Items | Original SQLite loads before last activity | Stack loads before last activity | SQLite refill bytes alone | Postgres refill bytes alone |
| ---: | ---: | ---: | ---: | ---: |
| 16 | 300 | 30 | 39,600 | 39,840 |
| 32 | 1,178 | 62 | 81,840 | 82,336 |
| 64 | 4,662 | 126 | 166,320 | 167,328 |
| 128 | 18,542 | 254 | 335,280 | 337,312 |

At 128 items SQLite admission loaded two roots and one page (13,338 bytes).
Every claim loaded its item. Each replacement loaded one page. Publication
loaded the root once (5,349 bytes). Memory reused its index at publication.
With 127 items and 64 slots all three providers read 63 replacement pages.

Publication still reads ordered result rows and seals pages in one transaction.
The manifest retains one reference per page. Inline page data can be part of
the root. A Rust reducer can request `result_location()` to bound the
workflow input to two IDs. The allocator test compares seventeen 1 KiB and
64 KiB results in both hot and cold executions and requires growth smaller
than one additional item. Eager result observation still scales with the
total decoded result size.

### Native cached wake

[worker-read-benchmark.mjs](../../typescript/scripts/worker-read-benchmark.mjs)
uses native memory, a 32-byte threshold and one pending 16 KiB payload per
unrelated name. It re-encodes the initial claim with MessagePack, then times
only the cached workflow task after sending one requested signal, with five
warmups and forty samples. It checks all cache hits, the terminal event and
the history length. Each stack run read only `tick`, once at registration
and once per wake. A separate unreadable-blob regression checks that an
unrelated payload cannot prevent progress.

| Other names | Claim bytes, main → stack | Median µs | p95 µs |
| ---: | ---: | ---: | ---: |
| 0 | 449 → 195 | 139.6 → 133.1 | 306.9 → 275.4 |
| 1 | 17,045 → 195 | 143.9 → 128.4 | 215.3 → 169.2 |
| 64 | 1,062,703 → 195 | 970.8 → 117.9 | 1,304.3 → 125.7 |
| 256 | 4,249,831 → 195 | 3,740.0 → 116.6 | 4,102.7 → 171.1 |

Claim bytes measure the wire representation. They exclude provider prefetch
and pending rows. The worker no longer buffers a second copy of the whole
hot suffix. Ready values awaiting observation can still occupy memory, and
the TypeScript result API still hydrates a complete map.

Explicit history streams replace implicit claim hydration. The single-worker
mixed fixture now counts 32 chunks and 48 events for four parents. The
four-worker memory and SQLite runs measured 8.33 and 8.16 chunks and 18.58
and 16.38 events per parent respectively. The multi-worker guard allows up
to 12 chunks and 32 events per parent to accommodate cache ownership changes.
Single-worker guards use exact counts. Existing throughput, latency,
correctness, eviction and operation error checks remain in force.

### Postgres mixed workload

The accepted TypeScript profile runs 1,000 parents and 8,000 mixed actions
with ten workers, a batch size of 32 and a pool of 24. Both versions ran
on an isolated `postgres:16-alpine` instance with `pg_stat_statements`
preloaded. The historical baseline had a missing statement snapshot and
could never evaluate its required ratio. Only that reference was supplied
from main (90,619 statements for 8,000 actions). The original transaction,
speed and latency thresholds are unchanged.

| Measure | Main | Stack |
| --- | ---: | ---: |
| Actions per processing second | 1,398 | 1,313 |
| Commit p95 | 7.36 ms | 7.55 ms |
| Statements per action | 11.327 | 11.843 |
| Transactions per action | 2.816 | 3.237 |

The stack trades additional history reads for bounded claim size. An
intermediate run with redundant Postgres prefetch reached 1,300 actions/s.
The final version skips that query in native claims. Its measured change
from the intermediate run was small, and throughput was still about 6%
below main. Both versions completed every workflow. The final stack passed
all 15 threshold tests with statement statistics required.

### Other hot paths

Criterion used ten samples, 150 ms warmup and a 700 ms target per workload.
Slow workloads ran for the minimum ten iterations. The original child fanout
benchmark counted starts deferred to dispatch. Both checkouts now verify
the parent's result because providers can start children inside the commit.

| Workload | Main | Stack |
| --- | ---: | ---: |
| Memory append commit | 2.86 µs | 3.01 µs |
| SQLite append commit | 80.82 µs | 92.06 µs |
| Memory schedule activity | 4.81 µs | 4.74 µs |
| Memory cached wake | 5.37 µs | 5.67 µs |
| Memory eight-child fanout | 196.4 µs | 198.0 µs |
| SQLite eight-child fanout | 4.13 ms | 4.19 ms |
| Memory replay recorded select | 7.48 µs | 8.58 µs |
| Memory send and consume one signal | 3.41 µs | 4.70 µs |

A first pass measured 103.0 µs for SQLite append and 4.57 ms for child
fanout. Reusing the resolved owner in the signal recheck and skipping map
cleanup for runs without maps reduced both. The table uses a fresh paired
comparison for those rows. A small append still costs about 11 µs more.

The single-signal workload pays for a persistent ordered pending index on
insert and consumption. The index allows targeted lookup even with a large
backlog. Recorded select replay also got slower across the stack, which now
validates portable command identities and branch outcomes. These are
end-to-end comparisons. They do not isolate individual changes. The added
costs are accepted to preserve replay decisions and bound unrelated work.
Small differences in these short runs should be treated cautiously.

### Reproduction

Copy the checked-in benchmark harnesses to a detached 6955a5f checkout to
compare main. Build the native and TypeScript packages for each checkout.
Use a disposable Postgres database for the Rust group. Run the native script
with `--baseline` on main and without it on the stack.

```bash
cargo test --locked --all-features --lib map_blob_io_is_linear -- --nocapture
cargo test --locked --all-features --test coordination --test worker_hot_path_budget
cargo bench --locked --features postgres --bench replay_core -- '^(paged_map_refill/|workflow_task_append_commit_(memory|sqlite)$|workflow_cached_wake_poll_memory$|child_fanout_completion_(memory|sqlite)$|signal_send_consume_memory$|select_replay_recorded_winner_memory$|workflow_task_schedule_activity_memory$)' --warm-up-time 0.15 --measurement-time 0.7 --sample-size 10 --noplot
node typescript/scripts/worker-read-benchmark.mjs
# Use the Postgres 16 fixture for this suite.
DURUST_REQUIRE_POSTGRES=1 DURUST_REQUIRE_POSTGRES_STATEMENT_STATS=1 npm run test:benchmark-thresholds --prefix typescript
```
