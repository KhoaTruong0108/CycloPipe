from __future__ import annotations

from datetime import datetime, timezone
from typing import Iterable, Sequence
from uuid import uuid4

from .core.records import RunStatus, RuntimeEvent
from .interfaces.queue import QueueAdapter
from .interfaces.store import StoreAdapter


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class RuntimeController:
    def __init__(
        self,
        *,
        store: StoreAdapter,
        queue: QueueAdapter,
        stage_ids: Sequence[str] | Iterable[str] | None = None,
        actor: str = "operator",
    ) -> None:
        self._store = store
        self._queue = queue
        self._actor = actor
        self._stage_ids = set(stage_ids or [])

    async def restart_from_stage(
        self,
        correlation_id: str,
        stage_id: str,
        *,
        reset_attempt: bool = False,
        clear_pending_dlq: bool = False,
        reason: str = "",
    ) -> None:
        self._validate_stage(stage_id)
        ctx = await self._require_context(correlation_id)
        now = _utcnow()
        updated_ctx = ctx.model_copy(
            update={
                "current_stage": stage_id,
                "attempt": 0 if reset_attempt else ctx.attempt,
                "updated_at": now,
            }
        )
        await self._store.save_context(updated_ctx)
        await self._store.set_run_status(correlation_id, RunStatus.RUNNING, reason="")
        await self._queue.put(stage_id, correlation_id)

        cleared_count = 0
        if clear_pending_dlq:
            cleared_count = await self._store.clear_dlq_for_run(correlation_id)

        await self._record_event(
            correlation_id=correlation_id,
            event_type="restart_from_stage",
            stage_name=stage_id,
            reason=reason,
            payload={
                "previous_stage": ctx.current_stage,
                "previous_attempt": ctx.attempt,
                "reset_attempt": reset_attempt,
                "cleared_dlq_count": cleared_count,
            },
        )

    async def retry_current_stage(
        self,
        correlation_id: str,
        *,
        reason: str = "",
    ) -> None:
        ctx = await self._require_context(correlation_id)
        next_attempt = ctx.attempt + 1
        now = _utcnow()
        updated_ctx = ctx.model_copy(update={"attempt": next_attempt, "updated_at": now})
        await self._store.save_context(updated_ctx)
        await self._store.set_run_status(correlation_id, RunStatus.RUNNING, reason="")
        await self._queue.put(ctx.current_stage, correlation_id)
        await self._record_event(
            correlation_id=correlation_id,
            event_type="retry_current_stage",
            stage_name=ctx.current_stage,
            reason=reason,
            payload={
                "previous_attempt": ctx.attempt,
                "next_attempt": next_attempt,
            },
        )

    async def redrive_dlq_entry(
        self,
        dlq_entry_id: str,
        *,
        reason: str = "",
    ) -> None:
        entry = await self._store.get_dlq_entry(dlq_entry_id)
        if entry is None:
            raise ValueError(f"DLQ entry not found: {dlq_entry_id}")

        self._validate_stage(entry.stage_name)
        existing_ctx = await self._store.load_context(entry.correlation_id)
        base_ctx = existing_ctx or entry.context_snapshot
        now = _utcnow()
        updated_ctx = base_ctx.model_copy(
            update={
                "current_stage": entry.stage_name,
                "attempt": 0,
                "updated_at": now,
            }
        )
        await self._store.save_context(updated_ctx)
        await self._store.set_run_status(entry.correlation_id, RunStatus.RUNNING, reason="")
        await self._queue.put(entry.stage_name, entry.correlation_id)
        await self._store.mark_redriven(dlq_entry_id)
        await self._record_event(
            correlation_id=entry.correlation_id,
            event_type="redrive_dlq_entry",
            stage_name=entry.stage_name,
            reason=reason,
            payload={
                "dlq_entry_id": dlq_entry_id,
                "error_category": entry.error_category.value,
                "previous_attempt": entry.attempt,
            },
        )

    async def repair_run_state(
        self,
        correlation_id: str,
        *,
        policy: str = "safe",
        reason: str = "",
    ) -> dict[str, object]:
        if policy not in {"safe", "force"}:
            raise ValueError("policy must be 'safe' or 'force'")

        ctx = await self._store.load_context(correlation_id)
        run = await self._store.get_run(correlation_id)
        if ctx is None:
            result = {
                "correlation_id": correlation_id,
                "status": "missing_context",
                "actions": [],
            }
            await self._record_event(
                correlation_id=correlation_id,
                event_type="repair_run_state",
                stage_name=None,
                reason=reason,
                payload={"policy": policy, "result": result["status"], "actions": []},
            )
            return result

        actions: list[str] = []
        if run is None:
            await self._store.create_run(correlation_id, metadata=ctx.metadata)
            actions.append("created_run_record")
            run = await self._store.get_run(correlation_id)

        if run is not None and run.status == RunStatus.COMPLETED and policy == "safe":
            result = {
                "correlation_id": correlation_id,
                "status": "no_action",
                "actions": actions,
            }
            await self._record_event(
                correlation_id=correlation_id,
                event_type="repair_run_state",
                stage_name=ctx.current_stage,
                reason=reason,
                payload={"policy": policy, "result": result["status"], "actions": actions},
            )
            return result

        await self._store.set_run_status(correlation_id, RunStatus.RUNNING, reason="")
        await self._queue.put(ctx.current_stage, correlation_id)
        actions.append("requeued_current_stage")

        result = {
            "correlation_id": correlation_id,
            "status": "repaired",
            "actions": actions,
        }
        await self._record_event(
            correlation_id=correlation_id,
            event_type="repair_run_state",
            stage_name=ctx.current_stage,
            reason=reason,
            payload={"policy": policy, "result": result["status"], "actions": actions},
        )
        return result

    async def list_events(self, correlation_id: str, limit: int = 50, offset: int = 0) -> list[RuntimeEvent]:
        return await self._store.list_runtime_events(correlation_id, limit=limit, offset=offset)

    async def _record_event(
        self,
        *,
        correlation_id: str,
        event_type: str,
        stage_name: str | None,
        reason: str,
        payload: dict[str, object],
    ) -> None:
        await self._store.record_runtime_event(
            RuntimeEvent(
                id=str(uuid4()),
                correlation_id=correlation_id,
                event_type=event_type,
                stage_name=stage_name,
                actor=self._actor,
                reason=reason,
                payload=payload,
            )
        )

    async def _require_context(self, correlation_id: str):
        ctx = await self._store.load_context(correlation_id)
        if ctx is None:
            raise ValueError(f"Run context not found: {correlation_id}")
        return ctx

    def _validate_stage(self, stage_id: str) -> None:
        if self._stage_ids and stage_id not in self._stage_ids:
            raise ValueError(f"Unknown stage id: {stage_id}")