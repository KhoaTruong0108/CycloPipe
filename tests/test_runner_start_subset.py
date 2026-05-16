from __future__ import annotations

import pytest

from snapflow import InMemoryQueueAdapter, InMemoryStoreAdapter, PipelineRunner, StageNode, Topology
from snapflow.interfaces.executor import Executor
from snapflow.core.context import StateContext
from snapflow.core.result import StageResult


class NoopExecutor(Executor[dict]):
    async def execute(self, ctx: StateContext[dict]) -> StageResult[dict]:
        return StageResult.ok(ctx.data)


@pytest.mark.asyncio
async def test_runner_start_with_unknown_stage_raises() -> None:
    topology = Topology(
        stages=[StageNode(id="a", executor=NoopExecutor), StageNode(id="b", executor=NoopExecutor)],
        queue_backend=InMemoryQueueAdapter(),
        store_backend=InMemoryStoreAdapter(),
    )
    runner = PipelineRunner(topology)

    with pytest.raises(ValueError, match="Unknown stage ids"):
        await runner.start(stage_ids=["missing"])


@pytest.mark.asyncio
async def test_runner_enqueue_context_targets_requested_stage() -> None:
    queue = InMemoryQueueAdapter()
    store = InMemoryStoreAdapter()
    topology = Topology(
        stages=[StageNode(id="a", executor=NoopExecutor), StageNode(id="b", executor=NoopExecutor)],
        queue_backend=queue,
        store_backend=store,
    )
    runner = PipelineRunner(topology)

    try:
        correlation_id = await runner.enqueue_context(
            correlation_id="seed-123",
            stage_id="b",
            data={"value": 1},
            metadata={"source": "seed"},
        )

        context = await store.load_context(correlation_id)
        run = await store.get_run(correlation_id)

        assert correlation_id == "seed-123"
        assert context is not None
        assert context.current_stage == "b"
        assert context.metadata == {"source": "seed"}
        assert run is not None
        assert run.status.value == "running"
        assert await queue.depth("a") == 0
        assert await queue.depth("b") == 1
    finally:
        await runner.shutdown(mode="hard")


@pytest.mark.asyncio
async def test_runner_can_incrementally_start_additional_stage_workers() -> None:
    topology = Topology(
        stages=[StageNode(id="a", executor=NoopExecutor), StageNode(id="b", executor=NoopExecutor)],
        queue_backend=InMemoryQueueAdapter(),
        store_backend=InMemoryStoreAdapter(),
    )
    runner = PipelineRunner(topology)

    try:
        await runner.start(stage_ids=["a"])
        assert runner.active_stage_ids == {"a"}

        await runner.start(stage_ids=["b"])
        assert runner.active_stage_ids == {"a", "b"}
    finally:
        await runner.shutdown(mode="hard")
