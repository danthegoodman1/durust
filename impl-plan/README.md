# Implementation Plan

This directory tracks implementation work as small issue-shaped Markdown files.
`SPEC.md` describes the design. These files describe the build order, acceptance
gates, and test expectations.

Work through the plan in order unless a user explicitly asks for a different
slice. If a task discovers a design gap, update `SPEC.md` first, then update the
affected plan file.

## Plan Items

1. [`0001-replay-core.md`](0001-replay-core.md)
2. [`0002-durable-activity-timer-signal.md`](0002-durable-activity-timer-signal.md)
3. [`0003-select-and-join.md`](0003-select-and-join.md)
4. [`0004-query-projections.md`](0004-query-projections.md)
5. [`0005-child-workflows.md`](0005-child-workflows.md)
6. [`0006-versioning.md`](0006-versioning.md)
7. [`0007-payload-offloading-and-continue-as-new.md`](0007-payload-offloading-and-continue-as-new.md)
8. [`0008-deterministic-simulation-hardening.md`](0008-deterministic-simulation-hardening.md)
9. [`0009-recovery-flow-control.md`](0009-recovery-flow-control.md)
10. [`0011-postgres-provider.md`](0011-postgres-provider.md)
11. [`0012-performance-hardening.md`](0012-performance-hardening.md)
12. [`0013-postgres-shard-native.md`](0013-postgres-shard-native.md)
13. [`0014-typescript-parity.md`](0014-typescript-parity.md)
14. [`0015-review-remediation.md`](0015-review-remediation.md)
15. [`0016-typescript-remediation.md`](0016-typescript-remediation.md)
16. [`0017-architecture-hot-path-remediation.md`](0017-architecture-hot-path-remediation.md)
17. [`0018-simplification-and-core-consolidation.md`](0018-simplification-and-core-consolidation.md)
18. [`0019-durability-and-recovery-boundaries.md`](0019-durability-and-recovery-boundaries.md)
19. [`0020-runtime-and-provider-correctness.md`](0020-runtime-and-provider-correctness.md)

Item 0020 reviews main at `6955a5f` (0.2.3). It prioritizes safe blob
collection, deterministic coordination and run ownership, then addresses
cross-runtime replay and measured map and claim costs.

Item 0019 records the 2026-09-16 review and its reproduced failure cases. Its
blob-publication and commit-atomicity gates precede the remaining broad payload
and provider migrations in 0018; its recovery phases revisit 0009's fixed-budget
policy and the synchronous-marker full-history fallback.

## Shared Gate

Every item must leave behind:

- Focused unit tests for local invariants.
- Deterministic replay or simulation tests for workflow behavior.
- Provider conformance coverage for backend behavior.
- Example coverage when the item adds public DX.
- Criterion benchmarks for new hot paths.
- Clear docs when public behavior changes.
- A public API budget for every new first-class API, explaining why existing
  primitives are insufficient and what scalability or determinism invariant the
  API protects.
