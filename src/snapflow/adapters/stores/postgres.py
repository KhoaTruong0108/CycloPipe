from __future__ import annotations

from typing import Any

from ...core.context import StateContext
from ...core.records import DLQEntry, RunRecord, RunStatus, RuntimeEvent
from ...interfaces.store import StoreAdapter


class PostgresStoreAdapter(StoreAdapter):
    """Optional Postgres adapter placeholder with lazy dependency import.

    This adapter intentionally reserves the contract and dependency wiring for Phase 5
    while SQLite remains the production-ready reference implementation.
    """

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._pool = None
        self._asyncpg = self._import_asyncpg_module()

    async def save_context(self, ctx: StateContext[Any]) -> None:
        raise NotImplementedError("PostgresStoreAdapter.save_context is not implemented yet")

    async def load_context(self, correlation_id: str) -> StateContext[Any] | None:
        raise NotImplementedError("PostgresStoreAdapter.load_context is not implemented yet")

    async def create_run(self, correlation_id: str, metadata: dict[str, Any]) -> None:
        raise NotImplementedError("PostgresStoreAdapter.create_run is not implemented yet")

    async def set_run_status(self, correlation_id: str, status: RunStatus, reason: str = "") -> None:
        raise NotImplementedError("PostgresStoreAdapter.set_run_status is not implemented yet")

    async def get_run(self, correlation_id: str) -> RunRecord | None:
        raise NotImplementedError("PostgresStoreAdapter.get_run is not implemented yet")

    async def list_runs(self, status: RunStatus | None, limit: int, offset: int) -> list[RunRecord]:
        raise NotImplementedError("PostgresStoreAdapter.list_runs is not implemented yet")

    async def record_dlq(self, entry: DLQEntry) -> None:
        raise NotImplementedError("PostgresStoreAdapter.record_dlq is not implemented yet")

    async def list_dlq(self, queue_name: str, limit: int, offset: int) -> list[DLQEntry]:
        raise NotImplementedError("PostgresStoreAdapter.list_dlq is not implemented yet")

    async def get_dlq_entry(self, dlq_entry_id: str) -> DLQEntry | None:
        raise NotImplementedError("PostgresStoreAdapter.get_dlq_entry is not implemented yet")

    async def mark_redriven(self, dlq_entry_id: str) -> None:
        raise NotImplementedError("PostgresStoreAdapter.mark_redriven is not implemented yet")

    async def clear_dlq_for_run(self, correlation_id: str) -> int:
        raise NotImplementedError("PostgresStoreAdapter.clear_dlq_for_run is not implemented yet")

    async def record_runtime_event(self, event: RuntimeEvent) -> None:
        raise NotImplementedError("PostgresStoreAdapter.record_runtime_event is not implemented yet")

    async def list_runtime_events(self, correlation_id: str, limit: int, offset: int) -> list[RuntimeEvent]:
        raise NotImplementedError("PostgresStoreAdapter.list_runtime_events is not implemented yet")

    @staticmethod
    def _import_asyncpg_module():
        try:
            import asyncpg
        except ImportError as exc:
            raise RuntimeError("asyncpg package is required for PostgresStoreAdapter") from exc
        return asyncpg
