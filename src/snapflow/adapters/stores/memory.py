from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any

from ...core.context import StateContext
from ...core.records import DLQEntry, RunRecord, RunStatus
from ...interfaces.store import StoreAdapter


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class InMemoryStoreAdapter(StoreAdapter):
    def __init__(self) -> None:
        self._contexts: dict[str, StateContext[Any]] = {}
        self._runs: dict[str, RunRecord] = {}
        self._dlq_entries: dict[str, DLQEntry] = {}
        self._lock = asyncio.Lock()

    async def save_context(self, ctx: StateContext[Any]) -> None:
        async with self._lock:
            self._contexts[ctx.correlation_id] = ctx.model_copy(deep=True)

    async def load_context(self, correlation_id: str) -> StateContext[Any] | None:
        async with self._lock:
            ctx = self._contexts.get(correlation_id)
            return None if ctx is None else ctx.model_copy(deep=True)

    async def create_run(self, correlation_id: str, metadata: dict[str, Any]) -> None:
        _ = metadata
        async with self._lock:
            self._runs[correlation_id] = RunRecord(correlation_id=correlation_id, status=RunStatus.RUNNING)

    async def set_run_status(self, correlation_id: str, status: RunStatus, reason: str = "") -> None:
        async with self._lock:
            current = self._runs.get(correlation_id)
            if current is None:
                self._runs[correlation_id] = RunRecord(
                    correlation_id=correlation_id,
                    status=status,
                    reason=reason,
                )
                return

            self._runs[correlation_id] = current.model_copy(
                update={
                    "status": status,
                    "reason": reason,
                }
            )

    async def get_run(self, correlation_id: str) -> RunRecord | None:
        async with self._lock:
            record = self._runs.get(correlation_id)
            return None if record is None else record.model_copy(deep=True)

    async def list_runs(self, status: RunStatus | None, limit: int, offset: int) -> list[RunRecord]:
        async with self._lock:
            records = list(self._runs.values())
            if status is not None:
                records = [record for record in records if record.status == status]
            records = records[offset : offset + limit]
            return [record.model_copy(deep=True) for record in records]

    async def record_dlq(self, entry: DLQEntry) -> None:
        async with self._lock:
            self._dlq_entries[entry.id] = entry.model_copy(deep=True)

    async def list_dlq(self, queue_name: str, limit: int, offset: int) -> list[DLQEntry]:
        async with self._lock:
            entries = [entry for entry in self._dlq_entries.values() if entry.queue_name == queue_name]
            entries = entries[offset : offset + limit]
            return [entry.model_copy(deep=True) for entry in entries]

    async def mark_redriven(self, dlq_entry_id: str) -> None:
        async with self._lock:
            existing = self._dlq_entries.get(dlq_entry_id)
            if existing is None:
                return
            self._dlq_entries[dlq_entry_id] = existing.model_copy(update={"redriven_at": _utcnow()})
