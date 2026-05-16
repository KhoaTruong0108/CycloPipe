from __future__ import annotations

from collections import Counter

from .core.records import RunStatus
from .runner import PipelineRunner


class RuntimeAdmin:
    def __init__(self, runner: PipelineRunner) -> None:
        self._runner = runner

    async def list_stages(self) -> list[dict[str, object]]:
        return [
            {
                "id": stage.id,
                "concurrency": stage.concurrency or 1,
                "timeout_ms": stage.timeout_ms,
                "dlq": stage.dlq or self._runner.topology.default_dlq,
                "active": stage.id in self._runner.active_stage_ids,
            }
            for stage in self._runner.topology.stages
        ]

    async def queue_depth(self, stage_id: str) -> int:
        self._validate_stage(stage_id)
        return await self._runner.topology.queue_backend.depth(stage_id)

    async def queue_depths(self) -> dict[str, int]:
        return {
            stage.id: await self._runner.topology.queue_backend.depth(stage.id)
            for stage in self._runner.topology.stages
        }

    async def count_runs_by_stage(self, statuses: list[str] | None = None) -> dict[str, int]:
        status_filter = {RunStatus(value) for value in statuses} if statuses is not None else None
        counts: Counter[str] = Counter()
        for run in await self._list_runs(status_filter=status_filter):
            ctx = await self._runner.topology.store_backend.load_context(run.correlation_id)
            if ctx is None:
                continue
            counts[ctx.current_stage] += 1

        return {stage.id: counts.get(stage.id, 0) for stage in self._runner.topology.stages}

    async def start_workers(self, stage_ids: list[str] | None = None) -> None:
        await self._runner.start(stage_ids=stage_ids)

    async def stop_workers(self, mode: str = "drain") -> None:
        await self._runner.shutdown(mode=mode)

    async def _list_runs(self, status_filter: set[RunStatus] | None) -> list[object]:
        store = self._runner.topology.store_backend
        page_size = 200
        if status_filter is None:
            return await self._paged_runs(None, page_size)

        records: list[object] = []
        for status in status_filter:
            records.extend(await self._paged_runs(status, page_size))
        return records

    async def _paged_runs(self, status: RunStatus | None, page_size: int) -> list[object]:
        store = self._runner.topology.store_backend
        offset = 0
        records: list[object] = []
        while True:
            batch = await store.list_runs(status=status, limit=page_size, offset=offset)
            records.extend(batch)
            if len(batch) < page_size:
                return records
            offset += page_size

    def _validate_stage(self, stage_id: str) -> None:
        known = {stage.id for stage in self._runner.topology.stages}
        if stage_id not in known:
            raise ValueError(f"Unknown stage id: {stage_id}")