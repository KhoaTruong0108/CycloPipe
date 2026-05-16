from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from ..core.context import StateContext
from ..core.records import DLQEntry, RunRecord, RunStatus, RuntimeEvent


class StoreAdapter(ABC):
    @abstractmethod
    async def save_context(self, ctx: StateContext[Any]) -> None:
        ...

    @abstractmethod
    async def load_context(self, correlation_id: str) -> StateContext[Any] | None:
        ...

    @abstractmethod
    async def create_run(self, correlation_id: str, metadata: dict[str, Any]) -> None:
        ...

    @abstractmethod
    async def set_run_status(self, correlation_id: str, status: RunStatus, reason: str = "") -> None:
        ...

    @abstractmethod
    async def get_run(self, correlation_id: str) -> RunRecord | None:
        ...

    @abstractmethod
    async def list_runs(self, status: RunStatus | None, limit: int, offset: int) -> list[RunRecord]:
        ...

    @abstractmethod
    async def record_dlq(self, entry: DLQEntry) -> None:
        ...

    @abstractmethod
    async def list_dlq(self, queue_name: str, limit: int, offset: int) -> list[DLQEntry]:
        ...

    @abstractmethod
    async def get_dlq_entry(self, dlq_entry_id: str) -> DLQEntry | None:
        ...

    @abstractmethod
    async def mark_redriven(self, dlq_entry_id: str) -> None:
        ...

    @abstractmethod
    async def clear_dlq_for_run(self, correlation_id: str) -> int:
        ...

    @abstractmethod
    async def record_runtime_event(self, event: RuntimeEvent) -> None:
        ...

    @abstractmethod
    async def list_runtime_events(self, correlation_id: str, limit: int, offset: int) -> list[RuntimeEvent]:
        ...
