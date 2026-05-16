from __future__ import annotations

import pytest

from snapflow import (
    DuplicatePolicy,
    InMemoryQueueAdapter,
    InMemoryStoreAdapter,
    PipelineRunner,
    PipelineSeeder,
    SeedRequest,
    StageNode,
    Topology,
)
from snapflow.core.context import StateContext
from snapflow.core.result import StageResult
from snapflow.interfaces.executor import Executor


class NoopExecutor(Executor[dict]):
    async def execute(self, ctx: StateContext[dict]) -> StageResult[dict]:
        return StageResult.ok(ctx.data)


class DictSeeder(PipelineSeeder[dict]):
    def build_data(self, **kwargs: object) -> dict:
        return {"value": kwargs.get("value", 0)}


@pytest.mark.asyncio
async def test_seed_one_supports_initial_stage_and_explicit_correlation_id() -> None:
    store = InMemoryStoreAdapter()
    queue = InMemoryQueueAdapter()
    topology = Topology(
        stages=[StageNode(id="ingest", executor=NoopExecutor), StageNode(id="score", executor=NoopExecutor)],
        queue_backend=queue,
        store_backend=store,
    )
    runner = PipelineRunner(topology)
    seeder = DictSeeder(runner)

    try:
        result = await seeder.seed_one(
            SeedRequest(
                correlation_id="run-1",
                initial_stage="score",
                data={"value": 5},
                metadata={"source": "manual"},
            )
        )

        context = await store.load_context("run-1")

        assert result.correlation_id == "run-1"
        assert result.status == "seeded"
        assert context is not None
        assert context.current_stage == "score"
        assert context.metadata == {"source": "manual"}
        assert await queue.depth("ingest") == 0
        assert await queue.depth("score") == 1
    finally:
        await runner.shutdown(mode="hard")


@pytest.mark.asyncio
async def test_seed_many_returns_structured_duplicate_results() -> None:
    store = InMemoryStoreAdapter()
    queue = InMemoryQueueAdapter()
    topology = Topology(
        stages=[StageNode(id="ingest", executor=NoopExecutor)],
        queue_backend=queue,
        store_backend=store,
    )
    runner = PipelineRunner(topology)
    seeder = DictSeeder(runner)

    try:
        results = await seeder.seed_many(
            [
                SeedRequest(correlation_id="dup-1", data={"value": 1}),
                SeedRequest(correlation_id="dup-1", data={"value": 2}),
            ],
            duplicate_policy=DuplicatePolicy.SKIP,
        )

        context = await store.load_context("dup-1")

        assert [result.status for result in results] == ["seeded", "duplicate"]
        assert results[1].reason == "duplicate policy=skip"
        assert context is not None
        assert context.data == {"value": 1}
        assert await queue.depth("ingest") == 1
    finally:
        await runner.shutdown(mode="hard")