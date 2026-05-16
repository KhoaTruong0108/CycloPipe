from __future__ import annotations

import pytest

from snapflow import InMemoryQueueAdapter, InMemoryStoreAdapter, RuntimeAdmin, StageNode, Topology
from snapflow.core.context import StateContext
from snapflow.core.records import RunStatus
from snapflow.core.result import StageResult
from snapflow.interfaces.executor import Executor
from snapflow.runner import PipelineRunner


class NoopExecutor(Executor[dict]):
    async def execute(self, ctx: StateContext[dict]) -> StageResult[dict]:
        return StageResult.ok(ctx.data)


@pytest.mark.asyncio
async def test_runtime_admin_reports_stages_and_queue_depths() -> None:
    queue = InMemoryQueueAdapter()
    store = InMemoryStoreAdapter()
    topology = Topology(
        stages=[StageNode(id="ingest", executor=NoopExecutor), StageNode(id="score", executor=NoopExecutor)],
        queue_backend=queue,
        store_backend=store,
    )
    runner = PipelineRunner(topology)
    admin = RuntimeAdmin(runner)

    await queue.put("score", "corr-1")
    stages = await admin.list_stages()
    depths = await admin.queue_depths()

    assert [stage["id"] for stage in stages] == ["ingest", "score"]
    assert depths == {"ingest": 0, "score": 1}


@pytest.mark.asyncio
async def test_runtime_admin_counts_runs_by_stage_and_status() -> None:
    queue = InMemoryQueueAdapter()
    store = InMemoryStoreAdapter()
    topology = Topology(
        stages=[StageNode(id="ingest", executor=NoopExecutor), StageNode(id="score", executor=NoopExecutor)],
        queue_backend=queue,
        store_backend=store,
    )
    runner = PipelineRunner(topology)
    admin = RuntimeAdmin(runner)

    ingest_ctx = StateContext(current_stage="ingest", data={"value": 1})
    score_ctx = StateContext(current_stage="score", data={"value": 2})
    await store.save_context(ingest_ctx)
    await store.create_run(ingest_ctx.correlation_id, metadata={})
    await store.set_run_status(ingest_ctx.correlation_id, RunStatus.RUNNING)
    await store.save_context(score_ctx)
    await store.create_run(score_ctx.correlation_id, metadata={})
    await store.set_run_status(score_ctx.correlation_id, RunStatus.BLOCKED, reason="blocked")

    all_counts = await admin.count_runs_by_stage()
    running_counts = await admin.count_runs_by_stage(statuses=[RunStatus.RUNNING.value])

    assert all_counts == {"ingest": 1, "score": 1}
    assert running_counts == {"ingest": 1, "score": 0}


@pytest.mark.asyncio
async def test_runtime_admin_starts_selected_workers_without_restarting_existing_ones() -> None:
    topology = Topology(
        stages=[StageNode(id="ingest", executor=NoopExecutor), StageNode(id="score", executor=NoopExecutor)],
        queue_backend=InMemoryQueueAdapter(),
        store_backend=InMemoryStoreAdapter(),
    )
    runner = PipelineRunner(topology)
    admin = RuntimeAdmin(runner)

    try:
        await admin.start_workers(stage_ids=["ingest"])
        assert runner.active_stage_ids == {"ingest"}

        await admin.start_workers(stage_ids=["score"])
        assert runner.active_stage_ids == {"ingest", "score"}
    finally:
        await admin.stop_workers(mode="hard")