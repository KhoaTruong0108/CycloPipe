from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import orjson

from ...adapters.queues.sqlite import SQLiteQueueAdapter
from ...adapters.stores.sqlite import SQLiteStoreAdapter
from ...core.records import RunStatus
from ..models.monitor_filter import MonitorFilter
from ..models.monitor_row import MonitorRow


class SQLiteStageMonitorProvider:
    def __init__(self, store: SQLiteStoreAdapter) -> None:
        self._store = store
        self._queue = SQLiteQueueAdapter(store._db_path)  # noqa: SLF001 - intentional shared SQLite DB

    async def list_stage_names(self) -> list[str]:
        await self._store._ensure_initialized()  # noqa: SLF001 - intentional internal reuse
        aiosqlite = self._store._import_aiosqlite()  # noqa: SLF001 - intentional internal reuse

        async with aiosqlite.connect(self._store._db_path) as conn:  # noqa: SLF001 - intentional internal reuse
            cursor = await conn.execute(
                """
                SELECT DISTINCT stage_name FROM (
                    SELECT current_stage AS stage_name FROM pipeline_contexts
                    UNION ALL
                    SELECT stage_name FROM dlq_messages
                )
                WHERE stage_name IS NOT NULL AND stage_name != ''
                ORDER BY stage_name ASC
                """
            )
            rows = await cursor.fetchall()

        return [str(row[0]) for row in rows]

    async def list_rows(self, f: MonitorFilter) -> list[MonitorRow]:
        if f.state == "in_process":
            return await self._list_in_process_rows(f)
        return await self._list_blocked_rows(f)

    async def get_details(self, row_id: str) -> dict[str, Any] | None:
        run = await self._store.get_run(row_id)
        ctx = await self._store.load_context(row_id)
        if run is None and ctx is None:
            return None

        details: dict[str, Any] = {
            "run": None,
            "context": None,
            "dlq": [],
        }

        if run is not None:
            details["run"] = {
                "id": run.correlation_id,
                "status": run.status.value,
                "reason": run.reason,
                "started_at": str(run.started_at),
                "updated_at": str(run.updated_at),
            }

        if ctx is not None:
            details["context"] = ctx.model_dump(mode="json")

        dlq_items = await self._store.list_dlq("global_dlq", limit=1000, offset=0)
        details["dlq"] = [
            {
                "id": item.id,
                "queue_name": item.queue_name,
                "stage_name": item.stage_name,
                "attempt": item.attempt,
                "error_category": item.error_category.value,
                "error_message": item.error_message,
                "created_at": str(item.created_at),
                "redriven_at": str(item.redriven_at),
            }
            for item in dlq_items
            if item.correlation_id == row_id
        ]

        return details

    async def list_actions(self, row_id: str) -> list[str]:
        _ = row_id
        return ["redrive"]

    async def invoke_action(self, row_id: str, action: str, payload: dict[str, Any] | None = None) -> None:
        _ = payload
        if action != "redrive":
            raise ValueError(f"Unknown action: {action}")

        entries = await self._store.list_dlq("global_dlq", limit=2000, offset=0)
        for entry in entries:
            if entry.correlation_id != row_id or entry.redriven_at is not None:
                continue
            ctx = await self._store.load_context(entry.correlation_id)
            if ctx is None:
                continue

            now = datetime.now(timezone.utc)
            updated_ctx = ctx.model_copy(
                update={
                    "attempt": 0,
                    "current_stage": entry.stage_name,
                    "updated_at": now,
                }
            )
            await self._store.save_context(updated_ctx)
            await self._queue.put(entry.stage_name, entry.correlation_id)
            await self._store.mark_redriven(entry.id)
            await self._store.set_run_status(entry.correlation_id, RunStatus.RUNNING, reason="")

    async def _list_in_process_rows(self, f: MonitorFilter) -> list[MonitorRow]:
        rows: list[MonitorRow] = []
        runs = await self._store.list_runs(status=RunStatus.RUNNING, limit=2000, offset=0)

        for run in runs:
            ctx = await self._store.load_context(run.correlation_id)
            if ctx is None or ctx.current_stage != f.stage_name:
                continue

            row = MonitorRow(
                id=run.correlation_id,
                correlation_id=run.correlation_id,
                stage_name=ctx.current_stage,
                status=run.status.value,
                attempt=ctx.attempt,
                artifact=self._artifact_summary(ctx.model_dump(mode="json").get("artifact_refs", [])),
                artifact_uri=self._artifact_primary_uri(ctx.model_dump(mode="json").get("artifact_refs", [])),
                reason=run.reason,
                updated_at=str(run.updated_at),
            )
            if self._matches_search(row, f.search):
                rows.append(row)

        return rows[f.offset : f.offset + f.limit]

    async def _list_blocked_rows(self, f: MonitorFilter) -> list[MonitorRow]:
        rows: list[MonitorRow] = []
        entries = await self._store.list_dlq("global_dlq", limit=4000, offset=0)

        for entry in entries:
            if entry.stage_name != f.stage_name:
                continue

            run = await self._store.get_run(entry.correlation_id)
            status = run.status.value if run is not None else "blocked"
            if status != RunStatus.BLOCKED.value:
                continue

            snapshot = entry.context_snapshot.model_dump(mode="json")
            row = MonitorRow(
                id=entry.correlation_id,
                correlation_id=entry.correlation_id,
                stage_name=entry.stage_name,
                status=status,
                attempt=entry.attempt,
                artifact=self._artifact_summary(snapshot.get("artifact_refs", [])),
                artifact_uri=self._artifact_primary_uri(snapshot.get("artifact_refs", [])),
                reason=entry.error_message,
                updated_at=str(run.updated_at) if run is not None else str(entry.created_at),
                extra={"dlq_id": entry.id, "error_category": entry.error_category.value},
            )
            if self._matches_search(row, f.search):
                rows.append(row)

        return rows[f.offset : f.offset + f.limit]

    @staticmethod
    def _matches_search(row: MonitorRow, search: str) -> bool:
        text = search.strip().lower()
        if not text:
            return True
        blob = (
            f"{row.id} {row.correlation_id} {row.stage_name} {row.status} "
            f"{row.reason} {row.artifact} {row.artifact_uri}"
        ).lower()
        return text in blob

    @staticmethod
    def _artifact_primary_uri(artifact_refs: Any) -> str:
        if not artifact_refs or not isinstance(artifact_refs, list):
            return "-"

        first = artifact_refs[0]
        if isinstance(first, dict):
            uri = first.get("uri")
            return str(uri) if uri else "-"

        try:
            parsed = orjson.loads(first) if isinstance(first, str) else None
            if isinstance(parsed, dict):
                uri = parsed.get("uri")
                return str(uri) if uri else "-"
        except Exception:
            return "<invalid-json>"

        return "-"

    @staticmethod
    def _artifact_summary(artifact_refs: Any) -> str:
        if not artifact_refs:
            return "-"
        if not isinstance(artifact_refs, list):
            return "<invalid-json>"

        first = artifact_refs[0] if artifact_refs else None
        if isinstance(first, dict):
            name = str(first.get("name") or first.get("uri") or "artifact")
            if len(artifact_refs) == 1:
                return name
            return f"{name} (+{len(artifact_refs) - 1})"

        try:
            parsed = orjson.loads(first) if isinstance(first, str) else None
            if isinstance(parsed, dict):
                name = str(parsed.get("name") or parsed.get("uri") or "artifact")
                if len(artifact_refs) == 1:
                    return name
                return f"{name} (+{len(artifact_refs) - 1})"
        except Exception:
            return "<invalid-json>"

        return "artifact"
