from __future__ import annotations

from typing import Any

import pytest

from snapflow.adapters import InMemoryQueueAdapter, InMemoryStoreAdapter
from snapflow.core.context import StateContext
from snapflow.core.result import BlockedError, ErrorCategory, StageResult
from snapflow.core.topology import StageNode, Topology
from snapflow.interfaces.executor import Executor
from snapflow.interfaces.gate import Gate
from snapflow.runner import PipelineRunner


class IncrementExecutor(Executor[dict[str, Any]]):
    async def execute(self, ctx: StateContext[dict[str, Any]]) -> StageResult[dict[str, Any]]:
        current = int(ctx.data.get("count", 0))
        return StageResult.ok({"count": current + 1})


class FinalizeExecutor(Executor[dict[str, Any]]):
    async def execute(self, ctx: StateContext[dict[str, Any]]) -> StageResult[dict[str, Any]]:
        return StageResult.ok({"done": True, "count": int(ctx.data.get("count", 0))})


class RouteToFinalizeGate(Gate):
    def evaluate(self, ctx: StateContext[Any]) -> str | None:
        _ = ctx
        return "finalize"


class LoopUntilThreeGate(Gate):
    def evaluate(self, ctx: StateContext[dict[str, Any]]) -> str | None:
        if int(ctx.data["count"]) >= 3:
            return None
        return "ingest"


class BlockEarlyGate(Gate):
    def evaluate(self, ctx: StateContext[dict[str, Any]]) -> str | None:
        if ctx.attempt >= 1:
            raise BlockedError("too many attempts", ErrorCategory.MAX_ATTEMPTS)
        return "ingest"


@pytest.mark.asyncio
async def test_pipeline_runner_completes_happy_path() -> None:
    topology = Topology(
        stages=[
            StageNode(id="ingest", executor=IncrementExecutor, gate=RouteToFinalizeGate()),
            StageNode(id="finalize", executor=FinalizeExecutor),
        ],
        queue_backend=InMemoryQueueAdapter(),
        store_backend=InMemoryStoreAdapter(),
    )
    runner = PipelineRunner(topology)

    try:
        correlation_id = await runner.run_until_complete(data={"count": 0}, timeout=2.0)
        run = await topology.store_backend.get_run(correlation_id)
        ctx = await topology.store_backend.load_context(correlation_id)

        assert run is not None
        assert run.status.value == "completed"
        assert ctx is not None
        assert ctx.data["done"] is True
    finally:
        await runner.shutdown(mode="hard")


@pytest.mark.asyncio
async def test_pipeline_runner_loop_updates_attempt() -> None:
    topology = Topology(
        stages=[StageNode(id="ingest", executor=IncrementExecutor, gate=LoopUntilThreeGate())],
        queue_backend=InMemoryQueueAdapter(),
        store_backend=InMemoryStoreAdapter(),
    )
    runner = PipelineRunner(topology)

    try:
        correlation_id = await runner.run_until_complete(data={"count": 0}, timeout=2.0)
        run = await topology.store_backend.get_run(correlation_id)
        ctx = await topology.store_backend.load_context(correlation_id)

        assert run is not None
        assert run.status.value == "completed"
        assert ctx is not None
        assert ctx.data["count"] == 3
        assert ctx.attempt >= 2
    finally:
        await runner.shutdown(mode="hard")


@pytest.mark.asyncio
async def test_pipeline_runner_gate_block_routes_to_dlq() -> None:
    topology = Topology(
        stages=[StageNode(id="ingest", executor=IncrementExecutor, gate=BlockEarlyGate())],
        queue_backend=InMemoryQueueAdapter(),
        store_backend=InMemoryStoreAdapter(),
    )
    runner = PipelineRunner(topology)

    try:
        correlation_id = await runner.run_until_complete(data={"count": 0}, timeout=2.0)
        run = await topology.store_backend.get_run(correlation_id)
        dlq = await topology.store_backend.list_dlq("global_dlq", limit=10, offset=0)

        assert run is not None
        assert run.status.value == "blocked"
        assert run.reason == "too many attempts"
        assert len(dlq) == 1
        assert dlq[0].correlation_id == correlation_id
        assert dlq[0].error_category == ErrorCategory.MAX_ATTEMPTS
    finally:
        await runner.shutdown(mode="hard")
