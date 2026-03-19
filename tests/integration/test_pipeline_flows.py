from __future__ import annotations

import pytest

from pipeline.gates import CompositeGate, PassthroughGate, ThresholdGate
from pipeline.interfaces import Stage
from pipeline.runner import AsyncPipelineRunner
from pipeline.store import InMemoryStore
from pipeline.types import Message, RunStatus, StageResult


class IngestStage(Stage):
    name = "ingest"

    async def execute(self, message: Message) -> StageResult:
        return StageResult.ok({"raw": message.payload, "confidence": 0.4})


class EnrichStage(Stage):
    name = "enrich"

    async def execute(self, message: Message) -> StageResult:
        confidence = float(message.payload["confidence"]) + 0.3
        return StageResult.ok({"raw": message.payload["raw"], "confidence": confidence, "enriched": True})


class ValidateStage(Stage):
    name = "validate"

    async def execute(self, message: Message) -> StageResult:
        return StageResult.ok({"validated": True, "confidence": message.payload["confidence"]})


@pytest.mark.asyncio
async def test_end_to_end_pipeline_flow_with_loop_then_complete() -> None:
    store = InMemoryStore()
    runner = AsyncPipelineRunner(
        [IngestStage(), EnrichStage(), ValidateStage()],
        store,
        gates={
            "enrich": CompositeGate(
                [
                    ThresholdGate(field="confidence", minimum=0.8, loop_target="enrich", max_attempts=3),
                    PassthroughGate(),
                ]
            )
        },
    )

    try:
        record = await runner.run_until_complete({"document": "hello"}, timeout=2)
        assert record is not None
        assert record.status == RunStatus.COMPLETED
    finally:
        await runner.shutdown()