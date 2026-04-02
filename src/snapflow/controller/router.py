from __future__ import annotations

from datetime import datetime, timezone
from uuid import uuid4

from ..core.context import StateContext
from ..core.records import DLQEntry, RunStatus
from ..core.result import ErrorCategory
from ..interfaces.queue import QueueAdapter
from ..interfaces.store import StoreAdapter


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Router:
    def __init__(
        self,
        queue: QueueAdapter,
        store: StoreAdapter,
        stage_order: dict[str, int],
        default_dlq: str,
        stage_dlqs: dict[str, str],
    ) -> None:
        self._queue = queue
        self._store = store
        self._stage_order = stage_order
        self._default_dlq = default_dlq
        self._stage_dlqs = stage_dlqs

    async def dispatch(self, next_stage: str | None, ctx: StateContext) -> None:
        if next_stage is None:
            await self._store.set_run_status(ctx.correlation_id, RunStatus.COMPLETED)
            return

        if next_stage not in self._stage_order:
            raise ValueError(f"Unknown next stage: {next_stage}")

        next_attempt = self._next_attempt(
            current_stage=ctx.current_stage,
            next_stage=next_stage,
            current_attempt=ctx.attempt,
        )

        next_ctx = ctx.model_copy(
            update={
                "current_stage": next_stage,
                "trace_id": str(uuid4()),
                "attempt": next_attempt,
                "updated_at": _utcnow(),
            }
        )
        await self._store.save_context(next_ctx)
        await self._queue.put(next_stage, next_ctx.correlation_id)
        await self._store.set_run_status(next_ctx.correlation_id, RunStatus.RUNNING)

    async def route_to_dlq(
        self,
        ctx: StateContext,
        stage_name: str,
        error_message: str,
        error_category: ErrorCategory,
    ) -> None:
        entry = DLQEntry(
            id=str(uuid4()),
            queue_name=self._stage_dlqs.get(stage_name, self._default_dlq),
            correlation_id=ctx.correlation_id,
            stage_name=stage_name,
            attempt=ctx.attempt,
            error_category=error_category,
            error_message=error_message,
            context_snapshot=ctx,
        )
        await self._store.record_dlq(entry)
        await self._store.set_run_status(ctx.correlation_id, RunStatus.BLOCKED, reason=error_message)

    def _next_attempt(self, current_stage: str, next_stage: str, current_attempt: int) -> int:
        current_index = self._stage_order[current_stage]
        next_index = self._stage_order[next_stage]
        if next_index <= current_index:
            return current_attempt + 1
        return 0
