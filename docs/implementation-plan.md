# SnapFlow Implementation Plan

This plan translates the high-level design in `docs/design.md` into a practical execution sequence.

## Goal

Build SnapFlow as a reusable, event-driven, durable pipeline framework with:
- `StateContext[T]`-based routing and persistence
- Executor + Gate separation of concerns
- At-least-once processing with visibility-timeout recovery
- Queryable DLQ with redrive support
- Strong developer experience (CLI, local dev modes, seeder)

## Current Baseline

- `src/` is effectively empty, so implementation is greenfield.
- `pyproject.toml` already includes core and optional dependencies aligned with the design.
- Existing demos in `example/` target older APIs and should be migrated once core contracts are implemented.

## Progress Status (April 1, 2026)

- Phase 0 is complete.
- Phase 1 is complete.
- Phase 2 is complete.
- Phase 3 is complete.
- Phase 4 is complete.
- Phase 5 is complete (optional adapters + TUI scaffold).

Implemented so far:
- Package scaffolding under `src/snapflow/`.
- Core models: context, result, run records, DLQ entry, topology.
- Interfaces: executor, gate, queue/store adapters, artifact registry.
- In-memory adapters: queue and store.
- Runtime core: poller, router, stage controller, pipeline runner.
- SQLite queue/store durability and DLQ flows.
- Developer CLI commands, seeder, and migrated demos.
- 6-stage validation demo with DLQ redrive workflow.
- Project-level store extension example (`ProjectSQLiteStoreAdapter`) with custom table integration.
- Optional backend scaffolding (Redis queue, Postgres store, local/S3 artifact registries) with lazy import behavior.
- Textual TUI module scaffolding (dashboard, queue depths, run inspector, DLQ browser).
- Compatibility export: `src/pipeline/__init__.py` re-exports from `snapflow`.
- Tests: core model + topology tests + Phase 1 runner e2e tests.

Current test status:
- `15 passed, 2 skipped` via `pytest -q`.

## Implementation Phases

### Phase 0: Foundation and Contracts

Scope:
- Create package structure under `src/snapflow/`.
- Implement core models and enums:
  - `StateContext[T]`, `ArtifactRef`
  - `StageResult[T]`, `ErrorCategory`, `BlockedError`
  - `RunStatus`, `RunRecord`, `DLQEntry`
- Implement core interfaces:
  - `Executor`, `Gate`, `QueueAdapter`, `StoreAdapter`, `ArtifactRegistry`
- Implement topology models:
  - `StageNode`, `Topology`, edge representation
- Expose public imports (`snapflow` and compatibility `pipeline` namespace if required).
- Add unit tests for model validation and serialization.

Exit criteria:
- Models and interfaces compile and type-check.
- Core contract tests pass.
- Import surface is stable.

### Phase 1: Runtime Core (Single Process)

Scope:
- Implement `MessagePoller` (claim/ack/nack lifecycle).
- Implement `Router`:
  - Dispatch to next stage queue
  - Completion path
  - DLQ routing path
- Implement `StageController` processing flow:
  1. claim
  2. load context
  3. execute with timeout
  4. save context
  5. evaluate gate
  6. route
  7. ack
- Implement `PipelineRunner`:
  - worker lifecycle by per-stage concurrency
  - run seeding/enqueueing
  - topology/gate return validation
  - graceful shutdown (`drain` / `hard`)
- Provide in-memory queue/store adapters for fast local tests.

Exit criteria:
- End-to-end pipeline run works in memory.
- Loop and block behavior follows design.
- Runner startup fails fast on invalid gate targets.

### Phase 2: Durable SQLite Backends (MVP)

Scope:
- Implement SQLite queue adapter with visibility timeout semantics.
- Implement SQLite store adapter with:
  - context persistence
  - run status persistence
  - DLQ persistence and redrive markers
- Implement schema initialization and indexes from design.
- Add integration tests for:
  - claim/ack/nack and redelivery
  - executor failure -> DLQ
  - gate blocked -> DLQ
  - redrive behavior and attempt reset
  - restart durability

Exit criteria:
- Pipeline resumes safely across process restarts using SQLite.
- DLQ is queryable and redrivable.
- Persistent demo path is viable.

### Phase 3: Developer Experience and Operations

Scope:
- Implement CLI commands:
  - queue (`depth`, `inspect`, `purge`)
  - dlq (`list`, `show`, `redrive`, `purge`)
  - runs (`list`, `show`, `cancel`)
  - dev (`worker`, `inject`)
- Implement `PipelineSeeder` base class with CLI/FastAPI adapters.
- Add structured logging and tracing spans around runner/controller/router.
- Add docs and examples for new APIs.
- Migrate `example/demo_pipeline.py` and `example/demo_persistent_pipeline.py`.

Exit criteria:
- Operators can inspect and redrive DLQ via CLI.
- Developers can iterate via both live worker and inject mode.
- Examples run against current API.

### Phase 4: Validation Pipeline (6 Stages)

Scope:
- Create a dedicated validation pipeline under `example/` or `tests/integration/` with exactly 6 stages.
- Each stage validates a distinct framework scenario:
  - Stage 1: happy-path transformation and context persistence
  - Stage 2: gate PASS routing to the next stage
  - Stage 3: controlled loop-back routing with attempt increment
  - Stage 4: executor failure path to DLQ (`StageResult.fail`)
  - Stage 5: gate block path to DLQ (`BlockedError`)
  - Stage 6: completion/finalization behavior and run status transition
- Add assertions for:
  - queue depth transitions
  - run status transitions (`running -> completed|blocked`)
  - DLQ record structure and redrive eligibility
  - context field ownership behavior across loops
- Keep topology wiring intentionally open for project customization.

Pipeline configuration template (fill in as needed):

```python
topology = Topology(
    stages=[
        # TODO: StageNode(id="stage_1", executor=..., gate=...)
        # TODO: StageNode(id="stage_2", executor=..., gate=...)
        # TODO: StageNode(id="stage_3", executor=..., gate=...)
        # TODO: StageNode(id="stage_4", executor=..., gate=...)
        # TODO: StageNode(id="stage_5", executor=..., gate=...)
        # TODO: StageNode(id="stage_6", executor=..., gate=...)
    ],
    edges=[
        # TODO: ("stage_1", "stage_2"),
        # TODO: ("stage_2", "stage_3"),
        # TODO: ("stage_3", "stage_4"),
        # TODO: ("stage_4", "stage_5"),
        # TODO: ("stage_5", "stage_6"),
        # TODO: add loop edges and alternate paths for validation scenarios
    ],
    default_dlq="global_dlq",
    queue_backend=...,  # TODO
    store_backend=...,  # TODO
)
```

Exit criteria:
- A 6-stage validation pipeline runs locally and in CI.
- All targeted scenarios are exercised and asserted.
- Pipeline template remains intentionally open for custom topology wiring.

### Phase 5: Optional Backends and TUI

Scope:
- Add optional adapters with lazy imports:
  - queue: Redis (then SQS/RabbitMQ/Kafka if in scope)
  - store: Postgres
  - artifacts: local filesystem, S3
- Add Textual TUI screens incrementally:
  - dashboard
  - queue depths
  - run inspector
  - DLQ browser
- Add coverage for optional adapter loading and fallback behavior.

Exit criteria:
- Optional backends load only when installed/configured.
- TUI uses StoreAdapter as read path.
- Core behavior remains stable.

## Recommended PR Sequence

1. PR 1: Package scaffold, core models/interfaces/topology, unit tests.
2. PR 2: In-memory runtime (poller/router/controller/runner), e2e tests.
3. PR 3: SQLite queue + store + DLQ + redrive, integration tests.
4. PR 4: CLI + seeder + demo migration.
5. PR 5: 6-stage validation pipeline + scenario-driven integration assertions.
6. PR 6: Observability hardening + docs updates.
7. PR 7+: Optional adapters and TUI screens.

## Key Risks and Mitigations

1. Idempotency under at-least-once delivery
- Mitigation: strict executor contract docs + tests simulating redelivery.

2. Queue/store consistency around claim and ack boundaries
- Mitigation: transactional claim/ack paths and crash-path integration tests.

3. Loop attempt semantics drift
- Mitigation: central helper for attempt increment/reset and gate-focused tests.

4. Backward compatibility with existing examples/import paths
- Mitigation: temporary compatibility exports and explicit migration commits.

5. Shutdown correctness with in-flight messages
- Mitigation: explicit `drain` timeout behavior and shutdown integration tests.

## Definition of Done (MVP)

MVP is complete when:
- A 3-stage pipeline runs end-to-end with loops and gate-based blocking.
- State is durable in SQLite and recovers after process restart.
- DLQ entries are persisted, listable, inspectable, and redrivable.
- CLI supports core run/queue/dlq/dev workflows.
- Tests cover core contracts and durability-critical flows.
