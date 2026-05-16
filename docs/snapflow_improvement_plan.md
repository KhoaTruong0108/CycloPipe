# SnapFlow Improvement Plan

## Purpose

This document captures a high-level roadmap for improving SnapFlow based on lessons from AutoRole, then expands each roadmap item into concrete design guidance.

The goal is not to move AutoRole business logic into SnapFlow. The goal is to strengthen SnapFlow as a reusable workflow runtime so product-grade systems do not need to rebuild the same operational and extension layers.

## Design Principles

1. Keep SnapFlow generic and runtime-focused.
2. Pull common operational patterns into the framework.
3. Keep domain behavior in applications, not in SnapFlow core.
4. Prefer public runtime APIs over direct database mutation.
5. Make production debugging and recovery first-class concerns.
6. Support progressive adoption so existing apps can migrate incrementally.

## Roadmap Summary

### P0: Core Runtime Maturity

1. First-class resumability and replay controls.
2. Rich seeding model for many-run, idempotent workflows.
3. Framework-managed artifact system.
4. Stable runtime admin APIs.

### P1: Operator Experience and Extensibility

1. Integrity checks and diagnostics.
2. Extensible CLI plugin model.
3. Extensible TUI plugin model.
4. Formal projection-store extension pattern.

### P2: Evolution and Ecosystem Fit

1. Stage naming and alias migration helpers.
2. Richer run metadata and lifecycle annotations.
3. Production-grade reference examples.

## P0 Detailed Design

### 1. First-Class Resumability and Replay Controls

#### High-Level Goal

Allow operators and applications to safely restart a run from a chosen stage, retry the current stage, repair a stuck run, and requeue blocked work without manual SQLite edits or app-specific scripts.

#### Why This Matters

AutoRole already needs recovery behavior that goes beyond the current SnapFlow runner abstraction. In the absence of framework support, downstream systems fall back to direct table edits, ad hoc scripts, or private runtime access. That makes recovery inconsistent and risky.

#### Design Requirements

1. Support restart from a specific stage.
2. Support retry of the current stage with attempt policy awareness.
3. Support redrive from DLQ into the correct stage queue.
4. Support operator-visible repair of runs that are stuck between queue, context, and run-status state.
5. Make all recovery actions auditable.
6. Preserve idempotency expectations where the application depends on them.

#### Proposed Framework Additions

Introduce a runtime control service, exposed as both Python APIs and CLI commands.

Suggested APIs:

```python
class RuntimeController:
    async def restart_from_stage(
        self,
        correlation_id: str,
        stage_id: str,
        *,
        reset_attempt: bool = False,
        clear_pending_dlq: bool = False,
        reason: str = "",
    ) -> None: ...

    async def retry_current_stage(
        self,
        correlation_id: str,
        *,
        reason: str = "",
    ) -> None: ...

    async def redrive_dlq_entry(
        self,
        dlq_entry_id: str,
        *,
        reason: str = "",
    ) -> None: ...

    async def repair_run_state(
        self,
        correlation_id: str,
        *,
        policy: str = "safe",
        reason: str = "",
    ) -> dict[str, object]: ...
```

#### Data Model Implications

SnapFlow should add a runtime events table or an equivalent audit log projection.

Suggested schema concept:

```text
runtime_events
  id              TEXT PRIMARY KEY
  correlation_id  TEXT NOT NULL
  event_type      TEXT NOT NULL
  stage_name      TEXT
  actor           TEXT
  reason          TEXT
  payload_json    TEXT NOT NULL
  created_at      TEXT NOT NULL
```

This avoids hidden operator mutations and gives the framework a recoverable history of why a run changed state.

#### State Transition Rules

1. `restart_from_stage` updates context `current_stage` to the requested stage.
2. It ensures queue state contains exactly one runnable message for that stage for the target run.
3. It updates run status back to `running`.
4. It can optionally clear unresolved DLQ entries tied to the same run.
5. It should not silently remove unrelated queued work for the same run unless explicitly requested.

#### CLI Surface

Suggested commands:

```bash
snapflow runs restart <correlation_id> --from-stage packaging
snapflow runs retry-current <correlation_id>
snapflow dlq redrive-entry <dlq_entry_id>
snapflow runs repair <correlation_id> --policy safe
```

#### Risks

1. Replaying a non-idempotent stage can cause external side effects.
2. Restarting mid-pipeline may invalidate downstream artifacts.
3. Applications may need hooks to clean or mark stale outputs.

#### Recommended Safeguards

1. Require explicit flags for replay of known side-effecting stages.
2. Record recovery actions in runtime events.
3. Support optional application hooks before and after restart.
4. Warn if the target stage is behind already-produced artifacts.

#### Migration Path

1. Start with a controller API on SQLite-backed runtimes.
2. Add CLI bindings.
3. Add store adapter hooks so other backends can implement the same semantics.

### 2. Rich Seeding Model for Many-Run, Idempotent Workflows

#### High-Level Goal

Upgrade seeding from a thin single-run helper into a first-class framework mechanism for fan-out workflows, idempotent ingestion, and richer run creation.

#### Why This Matters

AutoRole’s seeders handle discovery, normalization, deduplication, metadata enrichment, and targeted stage selection. SnapFlow’s current `PipelineSeeder` is useful for demos but too limited for real ingestion workflows.

#### Design Requirements

1. Seed one or many runs in a single operation.
2. Allow callers to supply correlation IDs.
3. Support duplicate policies such as skip, replace, merge, or error.
4. Support start-at-stage selection.
5. Support metadata enrichment during seed creation.
6. Return structured seed results rather than only a single correlation ID.

#### Proposed Framework Additions

Introduce a richer seeding contract.

Suggested concepts:

```python
class SeedRequest(Generic[T]):
    data: T
    metadata: dict[str, object]
    correlation_id: str | None
    initial_stage: str | None


class SeedResult:
    correlation_id: str
    status: str
    reason: str = ""


class DuplicatePolicy(str, Enum):
    SKIP = "skip"
    ERROR = "error"
    REPLACE = "replace"
    MERGE_METADATA = "merge_metadata"


class PipelineSeeder(ABC, Generic[T]):
    async def seed_one(self, request: SeedRequest[T]) -> SeedResult: ...
    async def seed_many(self, requests: list[SeedRequest[T]]) -> list[SeedResult]: ...
```

#### Behavior Model

1. `seed_one` should be the primitive operation.
2. `seed_many` should support partial success and structured per-item outcomes.
3. Duplicate handling should be pluggable by adapter or seeder policy.
4. Seeding should not require the first topology stage to be the only legal entry point.

#### Runner Integration

The runner should expose a public method that accepts explicit `StateContext` creation inputs instead of forcing all callers through `run(data)`.

Suggested API:

```python
await runner.enqueue_context(
    correlation_id=correlation_id,
    stage_id="scoring",
    data=payload,
    metadata=metadata,
)
```

This avoids private topology access from advanced seeders.

#### CLI Surface

Suggested commands:

```bash
snapflow seed one --payload payload.json --stage scoring
snapflow seed many --payload-file requests.json --duplicate-policy skip
```

#### Output Model

Return JSON-friendly structured results:

```json
[
  {
    "correlation_id": "abc",
    "status": "seeded",
    "reason": ""
  },
  {
    "correlation_id": "def",
    "status": "duplicate",
    "reason": "duplicate policy=skip"
  }
]
```

#### Risks

1. Framework-level duplicate policies can be too generic if tied to app semantics.
2. Some dedupe rules belong in app projection stores, not SnapFlow core.

#### Recommended Boundary

SnapFlow should provide the mechanics for explicit seeding, batching, and structured outcomes. Applications should still own domain-specific identity rules and dedupe keys.

### 3. Framework-Managed Artifact System

#### High-Level Goal

Make artifacts such as rendered files, reports, stage outputs, exported payloads, and trace attachments a supported runtime feature rather than an application convention.

#### Why This Matters

SnapFlow already carries `artifact_refs`, but it stops at storage of raw references. AutoRole shows that production usage needs artifact registration, indexing, discoverability, and operator access.

#### Design Requirements

1. Allow stages to register artifacts in a standard way.
2. Support per-stage and per-run artifact listing.
3. Track artifact metadata such as type, label, path, stage, and timestamps.
4. Keep artifact storage implementation flexible.
5. Expose artifacts in CLI and TUI.

#### Proposed Framework Additions

Introduce an artifact registry abstraction.

Suggested API:

```python
class ArtifactRecord(BaseModel):
    id: str
    correlation_id: str
    stage_name: str
    label: str
    kind: str
    uri: str
    metadata: dict[str, object]
    created_at: str


class ArtifactStore(ABC):
    async def register(self, artifact: ArtifactRecord) -> None: ...
    async def list_for_run(self, correlation_id: str) -> list[ArtifactRecord]: ...
    async def list_for_stage(self, correlation_id: str, stage_name: str) -> list[ArtifactRecord]: ...
```

#### Storage Model

Two compatible approaches:

1. Keep `artifact_refs` in the context as a quick summary.
2. Add a normalized `pipeline_artifacts` table for richer indexing.

Suggested schema concept:

```text
pipeline_artifacts
  id              TEXT PRIMARY KEY
  correlation_id  TEXT NOT NULL
  stage_name      TEXT NOT NULL
  label           TEXT NOT NULL
  kind            TEXT NOT NULL
  uri             TEXT NOT NULL
  metadata        TEXT NOT NULL
  created_at      TEXT NOT NULL
```

#### Execution Model

Stages should be able to register artifacts either directly through a helper or by appending to the context through a supported utility.

Suggested helper:

```python
await artifact_manager.register_for_context(
    ctx,
    stage_name="scoring",
    label="criteria summary",
    kind="markdown",
    uri="file:///.../criteria.md",
    metadata={"attempt": 1},
)
```

#### CLI Surface

Suggested commands:

```bash
snapflow runs artifacts <correlation_id>
snapflow runs artifacts <correlation_id> --stage scoring
snapflow runs export-artifacts <correlation_id> --output ./artifacts
```

#### TUI Surface

Add an artifact panel to run inspection so operators can jump directly to generated outputs.

#### Risks

1. SnapFlow should not dictate the filesystem layout of every application.
2. Artifact registration can become noisy if every stage writes too much.

#### Recommended Boundary

SnapFlow should standardize artifact metadata and inspection, but let applications choose where files live and which artifacts are worth registering.

### 4. Stable Runtime Admin APIs

#### High-Level Goal

Provide a supported programmatic surface for queue depth, active runs, stage-scoped worker control, and run inspection so applications do not rely on private topology internals.

#### Why This Matters

AutoRole’s CLI currently reaches into runner and topology details to do stage worker operations and status reporting. That is a signal that SnapFlow lacks a proper admin layer.

#### Design Requirements

1. Inspect stage configuration.
2. Get queue depth per stage.
3. Count active or blocked runs per stage.
4. Start workers for selected stages.
5. Stop workers in controlled modes.
6. Expose these operations without reaching into private attributes.

#### Proposed Framework Additions

Suggested service:

```python
class RuntimeAdmin:
    async def list_stages(self) -> list[dict[str, object]]: ...
    async def queue_depth(self, stage_id: str) -> int: ...
    async def queue_depths(self) -> dict[str, int]: ...
    async def count_runs_by_stage(self, statuses: list[str] | None = None) -> dict[str, int]: ...
    async def start_workers(self, stage_ids: list[str] | None = None) -> None: ...
    async def stop_workers(self, mode: str = "drain") -> None: ...
```

#### CLI Surface

Suggested commands:

```bash
snapflow runtime stages
snapflow runtime queue-depths
snapflow runtime workers start --stage packaging
snapflow runtime workers stop --mode drain
```

#### TUI Impact

The TUI should rely on the same admin service, not on direct store or queue calls from each screen.

#### Risks

1. Long-lived worker control has different needs in embedded vs standalone runtimes.
2. Some backends may not support all operational queries cheaply.

#### Recommended Approach

Start with a best-effort admin API for supported backends and document backend-specific capability gaps.

## P1 Detailed Design

### 5. Integrity Checks and Diagnostics

#### High-Level Goal

Provide built-in validation tools that tell operators whether runtime tables, run state, DLQ state, and context state are consistent.

#### Why This Matters

As soon as a workflow becomes persistent and recoverable, debugging shifts from code inspection to runtime state inspection. AutoRole added store integrity checks because production systems need them.

#### Design Requirements

1. Validate required tables and columns.
2. Detect orphaned run/context/DLQ state.
3. Detect stuck runs and queue inconsistencies.
4. Report actionable fixes, not just failures.

#### Proposed Framework Additions

Suggested API:

```python
class IntegrityIssue(BaseModel):
    category: str
    severity: str
    message: str
    correlation_id: str | None = None
    recommended_action: str = ""


class IntegrityChecker:
    async def run_all(self) -> list[IntegrityIssue]: ...
    async def check_schema(self) -> list[IntegrityIssue]: ...
    async def check_run_consistency(self) -> list[IntegrityIssue]: ...
    async def check_dlq_consistency(self) -> list[IntegrityIssue]: ...
```

#### CLI Surface

Suggested commands:

```bash
snapflow doctor
snapflow doctor --json
snapflow doctor run <correlation_id>
```

#### Recommended Checks

1. Context exists without run record.
2. Run is marked running but has no active queue work and no worker ownership.
3. DLQ entry references missing context.
4. Queue references missing context.
5. Required runtime tables or indexes are absent.

### 6. Extensible CLI Plugin Model

#### High-Level Goal

Let applications extend the SnapFlow CLI while continuing to reuse framework-native runtime commands.

#### Why This Matters

Once an application has domain-specific operations, it often forks the operator surface. SnapFlow should make it easy to add app commands without copying the core runtime CLI.

#### Design Requirements

1. Allow registration of app command groups.
2. Keep core runtime commands stable.
3. Avoid tight coupling between core CLI and app modules.

#### Proposed Framework Additions

Allow the framework CLI to load optional command registrars.

Suggested pattern:

```python
def build_cli(plugins: list[Callable[[Typer], None]] | None = None) -> Typer:
    ...
```

Applications can register custom groups such as domain reporting, seed commands, or specialized repair operations.

#### CLI Example

```python
def register_autorole_commands(app: typer.Typer) -> None:
    app.add_typer(autorole_run_app, name="autorole")
```

#### Risks

1. Plugin loading can complicate packaging.
2. The framework should not become dependent on app modules.

#### Recommended Approach

Make plugin loading opt-in and explicit rather than auto-discovered by default.

### 7. Extensible TUI Plugin Model

#### High-Level Goal

Allow applications to add business-specific screens while reusing the framework’s runtime monitoring screens.

#### Why This Matters

AutoRole composes its own TUI to combine SnapFlow runtime screens with domain views. That is a reusable pattern and should be supported without forcing full TUI forks.

#### Design Requirements

1. Support custom tabs or panes.
2. Share provider interfaces across core and app screens.
3. Keep Textual optional.

#### Proposed Framework Additions

Introduce a composable TUI builder.

Suggested pattern:

```python
class TuiTabSpec(BaseModel):
    title: str
    factory: Callable[[], object]


def create_tui_app(extra_tabs: list[TuiTabSpec] | None = None):
    ...
```

#### Recommended Core Tabs

1. Stage monitor.
2. Queue depths.
3. Run inspector.
4. DLQ browser.

Applications should be able to inject tabs such as listings, applications, or domain artifact browsers.

### 8. Formal Projection-Store Extension Pattern

#### High-Level Goal

Document and support the common architecture where SnapFlow owns runtime state, while applications own domain projections in a store subclass or companion store.

#### Why This Matters

AutoRole’s `AutoRoleStoreAdapter` is a clean example of this pattern. It extends SnapFlow persistence without polluting runtime tables with domain data.

#### Design Requirements

1. Keep runtime schema framework-owned.
2. Allow app stores to initialize domain tables.
3. Allow integrity checks to span framework and app tables.
4. Avoid forcing applications to patch framework internals.

#### Proposed Framework Additions

1. Document store subclass hooks clearly.
2. Add optional lifecycle hooks such as `after_context_saved`, `after_run_completed`, or `initialize_domain_schema`.
3. Provide a reference implementation pattern in docs.

#### Recommended Documentation Topics

1. Runtime tables vs domain tables.
2. Correlation ID as the canonical join key.
3. How to expose domain-specific integrity checks.
4. How to keep projection writes idempotent.

## P2 Detailed Design

### 9. Stage Naming and Alias Migration Helpers

#### High-Level Goal

Help applications evolve stage names without breaking older scripts, dashboards, or stored operational knowledge.

#### Why This Matters

AutoRole already carries canonical stage IDs and deprecated aliases. That usually appears once a system has been operated long enough for names to change.

#### Design Requirements

1. Support alias resolution.
2. Warn on deprecated stage names.
3. Keep topology configuration canonical.

#### Proposed Framework Additions

Provide an optional resolver utility:

```python
class StageIdResolver:
    def canonicalize(self, stage_id: str) -> str: ...
    def is_deprecated(self, stage_id: str) -> bool: ...
```

This should remain optional because not every pipeline needs alias migration.

### 10. Richer Run Metadata and Lifecycle Annotations

#### High-Level Goal

Make it easier to understand where a run came from, why it exists, and how it has been manipulated over time.

#### Why This Matters

Generic metadata blobs work, but production systems benefit from consistent fields for seed provenance, trigger source, labels, notes, and control actions.

#### Design Requirements

1. Keep metadata flexible.
2. Add a few standard lifecycle fields.
3. Preserve compatibility with existing metadata usage.

#### Proposed Framework Additions

Suggested standard metadata concepts:

1. `trigger_type`
2. `source_name`
3. `labels`
4. `operator_note`
5. `seed_batch_id`

These should be conventions or optional typed wrappers, not rigid mandatory schema.

### 11. Production-Grade Reference Examples

#### High-Level Goal

Show how SnapFlow should be used in real systems, not only in minimal demos.

#### Why This Matters

Framework quality is not only API quality. It is also how clearly the framework teaches production patterns. AutoRole demonstrates several patterns that downstream users will likely need.

#### Recommended Example Packs

1. Multi-run seeding and dedupe.
2. Projection store subclassing.
3. Artifact registration and export.
4. Recovery and DLQ redrive.
5. Custom CLI and TUI extension.

#### Expected Outcome

Better examples reduce bad framework usage more effectively than adding abstractions alone.

## Recommended Delivery Sequence

### Phase 1

1. Runtime controller for restart, retry, redrive, and repair.
2. Public runner API for explicit context enqueue.
3. Seed-many and structured seeding results.

### Phase 2

1. Artifact registry and artifact inspection commands.
2. Runtime admin APIs for stages, depths, and workers.
3. Doctor and integrity commands.

### Phase 3

1. CLI plugin registration.
2. TUI tab extension model.
3. Store extension documentation and examples.

### Phase 4

1. Stage alias helpers.
2. Rich metadata conventions.
3. Production reference applications.

## Explicit Non-Goals

The following should remain outside SnapFlow core:

1. ATS-specific adapters.
2. Resume tailoring logic.
3. Job scoring logic.
4. Domain-specific extraction configs.
5. Product-specific schemas and business projections.

SnapFlow should provide the runtime extension mechanisms these systems use, but not absorb the business logic itself.

## Expected Outcome

If this plan is executed, SnapFlow evolves from a clean async pipeline runtime into a framework that is still generic, but much more capable in production settings.

The main shift is this:

1. Today SnapFlow is strong at execution semantics.
2. With these changes SnapFlow becomes strong at execution, recovery, observability, and operability.

That is the key improvement AutoRole demonstrates.

## Implementation Status Checklist

### P0: Core Runtime Maturity

- [x] First-class resumability and replay controls
- [x] Rich seeding model for many-run, idempotent workflows
- [ ] Framework-managed artifact system
- [x] Stable runtime admin APIs

### P1: Operator Experience and Extensibility

- [x] Integrity checks and diagnostics
- [x] Extensible CLI plugin model
- [x] Extensible TUI plugin model
- [ ] Formal projection-store extension pattern

### P2: Evolution and Ecosystem Fit

- [ ] Stage naming and alias migration helpers
- [ ] Richer run metadata and lifecycle annotations
- [ ] Production-grade reference examples

### Notes

- [x] Runtime controller, recovery commands, and runtime event audit trail are implemented.
- [x] Public runner context enqueue API and structured seeding APIs are implemented.
- [x] Doctor command, runtime inspection commands, and CLI/TUI extension hooks are implemented.
- [ ] Artifact registry, artifact inspection/export commands, and artifact-focused TUI views are still pending.
- [ ] Projection-store lifecycle hooks and documentation patterns are still pending.
- [ ] Stage alias helpers, metadata conventions, and production reference packs are still pending.