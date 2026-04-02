from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any

from ..core.result import BlockedError, ErrorCategory, StageResult
from ..interfaces.executor import Executor
from ..interfaces.gate import Gate
from ..interfaces.store import StoreAdapter
from .poller import MessagePoller
from .router import Router


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class StageController:
    def __init__(
        self,
        stage_name: str,
        executor: Executor[Any],
        gate: Gate,
        store: StoreAdapter,
        poller: MessagePoller,
        router: Router,
        timeout_ms: int,
    ) -> None:
        self._stage_name = stage_name
        self._executor = executor
        self._gate = gate
        self._store = store
        self._poller = poller
        self._router = router
        self._timeout_seconds = timeout_ms / 1000.0

    async def run(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                correlation_id, claim_id = await asyncio.wait_for(self._poller.claim_next(), timeout=0.2)
            except TimeoutError:
                continue
            try:
                await self._process_one(correlation_id)
            except Exception:
                await self._poller.nack(claim_id)
                continue

            await self._poller.ack(claim_id)

    async def _process_one(self, correlation_id: str) -> None:
        ctx = await self._store.load_context(correlation_id)
        if ctx is None:
            raise RuntimeError(f"Missing context for correlation_id={correlation_id}")

        result = await self._run_executor(ctx)
        if not result.success:
            await self._router.route_to_dlq(
                ctx=ctx,
                stage_name=self._stage_name,
                error_message=result.error or "stage failed",
                error_category=_error_category(result.error_type),
            )
            return

        if result.data is None:
            await self._router.route_to_dlq(
                ctx=ctx,
                stage_name=self._stage_name,
                error_message="executor returned success without data",
                error_category=ErrorCategory.UNKNOWN,
            )
            return

        updated_ctx = ctx.model_copy(
            update={
                "current_stage": self._stage_name,
                "data": result.data,
                "updated_at": _utcnow(),
            }
        )
        await self._store.save_context(updated_ctx)

        try:
            next_stage = self._gate.evaluate(updated_ctx)
        except BlockedError as exc:
            await self._router.route_to_dlq(
                ctx=updated_ctx,
                stage_name=self._stage_name,
                error_message=exc.reason,
                error_category=exc.category,
            )
            return

        await self._router.dispatch(next_stage, updated_ctx)

    async def _run_executor(self, ctx: Any) -> StageResult[Any]:
        try:
            return await asyncio.wait_for(self._executor.execute(ctx), timeout=self._timeout_seconds)
        except TimeoutError:
            return StageResult.fail(
                error=f"stage '{self._stage_name}' timed out",
                error_type=ErrorCategory.TIMEOUT,
            )
        except Exception as exc:
            return StageResult.fail(
                error=f"stage '{self._stage_name}' exception: {exc}",
                error_type=ErrorCategory.UNKNOWN,
            )


def _error_category(error_type: str | None) -> ErrorCategory:
    if error_type is None:
        return ErrorCategory.UNKNOWN
    try:
        return ErrorCategory(error_type)
    except ValueError:
        return ErrorCategory.UNKNOWN
