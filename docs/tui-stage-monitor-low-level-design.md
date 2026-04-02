# SnapFlow Stage Monitor TUI - Low-Level Design

## 1. Purpose

This document defines a low-level design for a stage-centric Textual TUI monitor that shows:
- In-process records by stage
- Blocked records by stage
- Common columns: `Id` (run_id alias), `artifact`, `status`, `attempt`

Primary goals:
1. Easy to reuse and extend in consuming projects
2. Simplicity in architecture and operational behavior

## 2. Scope

In scope:
- Stage tabs
- Per-stage in-process and blocked tables
- Row detail panel
- Poll-based refresh
- Framework-compatible default SQLite provider
- Extension hooks for project-specific fields and actions

Out of scope (v1):
- Push-based streaming updates
- Distributed lock/action coordination
- Full timeline reconstruction beyond current store records

## 3. Design Tenets

1. Reusable by default
- Core UI depends on an interface, not raw SQL
- Project-specific columns/actions plug into provider extensions

2. Simple runtime model
- Read-only polling every 2 seconds
- One provider instance per screen family
- No hard dependency on non-core adapters for base behavior

3. Backward compatibility
- Supports both `pipeline_runs.correlation_id` and legacy `pipeline_runs.run_id`

4. Fail-soft behavior
- Screen-level errors render inline and do not crash the app

## 4. Module Layout

```text
src/snapflow/tui/
  app.py
  store_provider.py
  providers/
    __init__.py
    base.py
    sqlite_stage_monitor.py
  models/
    __init__.py
    monitor_row.py
    monitor_filter.py
  screens/
    stage_monitor.py
    dashboard.py
    queue_depths.py
    run_inspector.py
    dlq_browser.py
  widgets/
    stage_table.py
    detail_pane.py
```

## 5. Data Models

### 5.1 MonitorFilter

```python
@dataclass(frozen=True)
class MonitorFilter:
    stage_name: str
    state: Literal["in_process", "blocked"]
    search: str = ""
    limit: int = 200
    offset: int = 0
```

### 5.2 MonitorRow

```python
@dataclass(frozen=True)
class MonitorRow:
    id: str                    # display as run_id alias
    correlation_id: str
    stage_name: str
    status: str                # running|blocked|completed|error
    attempt: int
    artifact: str              # compact display summary
    reason: str
    updated_at: str
    extra: dict[str, Any]      # extension fields from consuming project
```

## 6. Provider Interface

### 6.1 Base Protocol

```python
class StageMonitorProvider(Protocol):
    async def list_stage_names(self) -> list[str]: ...

    async def list_rows(self, f: MonitorFilter) -> list[MonitorRow]: ...

    async def get_details(self, row_id: str) -> dict[str, Any] | None: ...

    async def list_actions(self, row_id: str) -> list[str]: ...

    async def invoke_action(self, row_id: str, action: str, payload: dict[str, Any] | None = None) -> None: ...
```

### 6.2 Default SQLite Provider

Implementation class: `SQLiteStageMonitorProvider`

Responsibilities:
- Resolve run id column via store helper compatibility (`run_id` vs `correlation_id`)
- Join run + context + DLQ data into normalized `MonitorRow`
- Compute artifact summary from `context.artifact_refs`

## 7. SQL Read Model

### 7.1 In-process rows

Definition:
- `pipeline_runs.status = 'running'`
- `pipeline_contexts.current_stage = :stage_name`

Suggested query shape:

```sql
SELECT
  r.{run_id_col}      AS id,
  c.correlation_id    AS correlation_id,
  c.current_stage     AS stage_name,
  r.status            AS status,
  c.attempt           AS attempt,
  c.artifact_refs     AS artifact_refs_json,
  r.reason            AS reason,
  r.updated_at        AS updated_at
FROM pipeline_runs r
JOIN pipeline_contexts c
  ON r.{run_id_col} = c.correlation_id
WHERE r.status = 'running'
  AND c.current_stage = :stage_name
ORDER BY r.updated_at DESC
LIMIT :limit OFFSET :offset;
```

### 7.2 Blocked rows

Definition:
- `pipeline_runs.status = 'blocked'`
- blocked at selected stage from latest DLQ record

Suggested query shape:

```sql
SELECT
  r.{run_id_col}      AS id,
  d.correlation_id    AS correlation_id,
  d.stage_name        AS stage_name,
  r.status            AS status,
  d.attempt           AS attempt,
  d.context_snapshot  AS context_snapshot_json,
  d.error_message     AS reason,
  r.updated_at        AS updated_at
FROM pipeline_runs r
JOIN dlq_messages d
  ON r.{run_id_col} = d.correlation_id
WHERE r.status = 'blocked'
  AND d.stage_name = :stage_name
ORDER BY d.created_at DESC
LIMIT :limit OFFSET :offset;
```

### 7.3 Stage names

Source:
- Distinct `pipeline_contexts.current_stage`
- Optional provider override with topology stage order

## 8. Screen Composition

## 8.1 StageMonitorScreen

Layout:
- Top: stage selector (`Select` or `Tabs`)
- Middle split:
  - Left: in-process table
  - Right: blocked table
- Bottom: detail pane for selected row

Shared columns:
- `Id`
- `artifact`
- `status`
- `attempt`
- `updated_at`

Selection behavior:
- Selecting a row triggers `get_details(row_id)` and renders JSON summary in detail pane

## 8.2 Refresh Lifecycle

- Poll interval: 2 seconds
- Use `set_interval(..., _schedule_refresh)`
- `_schedule_refresh()` launches a worker with `exclusive=True`
- `_refresh()` fetches both tables for active stage and updates widgets
- On exception: show inline error banner + keep app running

Pseudo-flow:

```python
on_mount:
  timer every 2s -> _schedule_refresh
  _schedule_refresh()

_schedule_refresh:
  run_worker(_refresh(), exclusive=True)

_refresh:
  in_process = provider.list_rows(MonitorFilter(stage, "in_process", ...))
  blocked = provider.list_rows(MonitorFilter(stage, "blocked", ...))
  render tables
  update "Last refresh UTC"
```

## 9. Extension Model for Consuming Projects

### 9.1 Extra Columns

Provider may include `extra` keys (for example `interaction_status`, `owner`, `priority`).
Screen renders known core columns first, then optional extra columns configured in app settings.

### 9.2 Project Actions

Provider exposes `list_actions(row_id)` and `invoke_action(...)`.
Examples:
- `mark_fixed`
- `approve`
- `redrive`

UI can render a small actions menu in detail pane without knowing project DB internals.

### 9.3 Project-specific table integration

Project provider joins custom tables (for example `project_user_interaction_status`) and maps values into `extra`.
No framework package file changes required.

## 10. Compatibility and Fallbacks

1. If `pipeline_runs` has `run_id`, map to row `id`
2. If `pipeline_runs` has `correlation_id`, map to row `id`
3. If `artifact_refs`/`context_snapshot` are malformed JSON:
- set artifact to `"<invalid-json>"`
- keep row visible with reason noting decode issue

## 11. Performance Notes

1. Polling reads are bounded by `limit`
2. Use indexes:
- `idx_runs_status` on `(status, updated_at)`
- `idx_dlq_queue` on `(queue_name, redriven_at)`
- add `idx_ctx_stage` on `pipeline_contexts(current_stage, updated_at)` (recommended)
3. Avoid full details query unless row selected

## 12. Error Handling

- Provider errors are caught at screen layer
- Render error text in panel: `"Stage monitor error: ..."`
- Continue refresh on next tick

## 13. Public API (TUI entry)

```python
def create_stage_monitor_app(provider: StageMonitorProvider | None = None):
    # if provider is None: use SQLiteStageMonitorProvider from SNAPFLOW_TUI_DB
    ...
```

Default env config:
- `SNAPFLOW_TUI_DB` (SQLite DB path)
- `SNAPFLOW_TUI_REFRESH_SECONDS` (default 2)

## 14. Test Plan

1. Provider unit tests
- stage name discovery
- in-process mapping
- blocked mapping
- run_id/correlation_id compatibility
- artifact summary parsing

2. Screen tests (Textual pilot)
- refresh updates table rows
- selection updates detail pane
- errors are displayed, app remains responsive

3. Integration tests
- against demo DB with running + blocked rows
- project extension provider showing custom `interaction_status`

## 15. Rollout Plan

1. Add provider base/models
2. Implement SQLite provider
3. Implement StageMonitorScreen and route in app tabs
4. Wire project extension example provider in `example/`
5. Add tests and docs

## 16. Acceptance Criteria

1. Per-stage tab shows both in-process and blocked rows
2. Columns include `Id`, `artifact`, `status`, `attempt`
3. Works with both run id schema variants
4. Screen refreshes every ~2 seconds without freezing
5. Consuming project can add custom columns/actions via provider subclass only
