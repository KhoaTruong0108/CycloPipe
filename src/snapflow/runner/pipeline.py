from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any

from ..controller.poller import MessagePoller
from ..controller.router import Router
from ..controller.worker import StageController
from ..core.context import StateContext
from ..core.records import RunStatus
from ..core.topology import Topology


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class PipelineRunner:
    def __init__(
        self,
        topology: Topology,
        poll_interval_ms: int = 100,
        visibility_timeout_ms: int = 30_000,
        default_stage_timeout_ms: int = 60_000,
    ) -> None:
        self._topology = topology
        self._poll_interval_ms = poll_interval_ms
        self._visibility_timeout_ms = visibility_timeout_ms
        self._default_stage_timeout_ms = default_stage_timeout_ms
        self._stop_event = asyncio.Event()
        self._worker_tasks: list[asyncio.Task[None]] = []
        self._started = False

        self._stage_order = {stage.id: index for index, stage in enumerate(topology.stages)}
        self._stage_dlqs = {stage.id: stage.dlq for stage in topology.stages if stage.dlq is not None}
        self._router = Router(
            queue=topology.queue_backend,
            store=topology.store_backend,
            stage_order=self._stage_order,
            default_dlq=topology.default_dlq,
            stage_dlqs=self._stage_dlqs,
        )

    async def start(self, stage_ids: list[str] | None = None) -> None:
        if self._started:
            return

        self._stop_event.clear()
        selected = set(stage_ids) if stage_ids is not None else None
        known_ids = {stage.id for stage in self._topology.stages}
        if selected is not None:
            unknown = selected - known_ids
            if unknown:
                raise ValueError(f"Unknown stage ids: {', '.join(sorted(unknown))}")

        for stage in self._topology.stages:
            if selected is not None and stage.id not in selected:
                continue
            worker_count = stage.concurrency or 1
            for _ in range(worker_count):
                executor = stage.executor()
                poller = MessagePoller(
                    queue=self._topology.queue_backend,
                    queue_name=stage.id,
                    visibility_timeout_ms=self._visibility_timeout_ms,
                    poll_interval_ms=self._poll_interval_ms,
                )
                controller = StageController(
                    stage_name=stage.id,
                    executor=executor,
                    gate=stage.gate,
                    store=self._topology.store_backend,
                    poller=poller,
                    router=self._router,
                    timeout_ms=stage.timeout_ms or self._default_stage_timeout_ms,
                )
                self._worker_tasks.append(asyncio.create_task(controller.run(self._stop_event)))

        self._started = True

    async def run(self, data: Any, metadata: dict[str, Any] | None = None) -> str:
        if not self._started:
            await self.start()

        first_stage = self._topology.stages[0].id
        context = StateContext(
            current_stage=first_stage,
            data=data,
            metadata=metadata or {},
            created_at=_utcnow(),
            updated_at=_utcnow(),
        )

        await self._topology.store_backend.save_context(context)
        await self._topology.store_backend.create_run(context.correlation_id, metadata=context.metadata)
        await self._topology.store_backend.set_run_status(context.correlation_id, RunStatus.RUNNING)
        await self._topology.queue_backend.put(first_stage, context.correlation_id)
        return context.correlation_id

    async def run_until_complete(
        self,
        data: Any,
        metadata: dict[str, Any] | None = None,
        timeout: float = 10.0,
        poll_seconds: float = 0.05,
    ) -> str:
        correlation_id = await self.run(data=data, metadata=metadata)
        deadline = asyncio.get_running_loop().time() + timeout

        while asyncio.get_running_loop().time() < deadline:
            record = await self._topology.store_backend.get_run(correlation_id)
            if record is not None and record.status in {
                RunStatus.COMPLETED,
                RunStatus.BLOCKED,
                RunStatus.ERROR,
            }:
                return correlation_id
            await asyncio.sleep(poll_seconds)

        raise TimeoutError(f"run {correlation_id} did not finish within {timeout} seconds")

    async def shutdown(self, mode: str = "drain", timeout_seconds: float = 30.0) -> None:
        if not self._started:
            return

        self._stop_event.set()
        if mode not in {"drain", "hard"}:
            raise ValueError("mode must be 'drain' or 'hard'")

        if mode == "hard":
            for task in self._worker_tasks:
                task.cancel()

        try:
            await asyncio.wait_for(
                asyncio.gather(*self._worker_tasks, return_exceptions=True),
                timeout=timeout_seconds,
            )
        except TimeoutError:
            for task in self._worker_tasks:
                task.cancel()
            await asyncio.gather(*self._worker_tasks, return_exceptions=True)
        finally:
            self._worker_tasks.clear()
            self._started = False
            await self._topology.queue_backend.close()
