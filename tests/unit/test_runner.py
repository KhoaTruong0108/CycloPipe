from __future__ import annotations

import asyncio

import pytest

from pipeline.gates import ThresholdGate
from pipeline.interfaces import Stage
from pipeline.runner import AsyncPipelineRunner
from pipeline.store import InMemoryStore
from pipeline.types import Message, RunStatus, StageResult


class IncrementStage(Stage):
    name = "increment"

    async def execute(self, message: Message) -> StageResult:
        value = int(message.payload["value"])
        return StageResult.ok({"value": value + 1, "score": message.payload.get("score", 0.0) + 0.4})


class FinalStage(Stage):
    name = "final"

    async def execute(self, message: Message) -> StageResult:
        return StageResult.ok({"done": True, "value": message.payload["value"]})


class FailingStage(Stage):
    name = "fail"

    async def execute(self, message: Message) -> StageResult:
        return StageResult.fail("bad stage", error_type="RuntimeError")


class FlakyStore(InMemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.calls = 0

    async def save(self, run_id: str, stage_name: str, attempt: int, input_payload: object, result: StageResult) -> None:
        self.calls += 1
        if self.calls == 1:
            raise RuntimeError("transient write error")
        await super().save(run_id, stage_name, attempt, input_payload, result)


@pytest.mark.asyncio
async def test_runner_completes_linear_pipeline() -> None:
    store = InMemoryStore()
    runner = AsyncPipelineRunner([IncrementStage(), FinalStage()], store)

    try:
        record = await runner.run_until_complete({"value": 1, "score": 0.0}, timeout=2)
        assert record is not None
        assert record.status == RunStatus.COMPLETED
    finally:
        await runner.shutdown()


@pytest.mark.asyncio
async def test_runner_blocks_after_loop_limit() -> None:
    store = InMemoryStore()
    runner = AsyncPipelineRunner(
        [IncrementStage(), FinalStage()],
        store,
        gates={"increment": ThresholdGate(field="score", minimum=1.5, loop_target="increment", max_attempts=2)},
    )

    try:
        record = await runner.run_until_complete({"value": 1, "score": 0.0}, timeout=2)
        assert record is not None
        assert record.status == RunStatus.BLOCKED
    finally:
        await runner.shutdown()


@pytest.mark.asyncio
async def test_runner_marks_error_on_stage_failure() -> None:
    store = InMemoryStore()
    runner = AsyncPipelineRunner([FailingStage()], store)

    try:
        record = await runner.run_until_complete({"value": 1}, timeout=2)
        assert record is not None
        assert record.status == RunStatus.ERROR
        assert "bad stage" in record.reason
    finally:
        await runner.shutdown()


@pytest.mark.asyncio
async def test_runner_retries_infrastructure_errors() -> None:
    store = FlakyStore()
    runner = AsyncPipelineRunner([IncrementStage(), FinalStage()], store)

    try:
        record = await runner.run_until_complete({"value": 1, "score": 0.0}, timeout=2)
        assert record is not None
        assert record.status == RunStatus.COMPLETED
        assert store.calls >= 2
    finally:
        await runner.shutdown()