from __future__ import annotations

import asyncio

from pipeline.gates import ThresholdGate
from pipeline.interfaces import Stage
from pipeline.runner import AsyncPipelineRunner
from pipeline.store import InMemoryStore
from pipeline.types import Message, StageResult


class IngestStage(Stage):
    name = "ingest"

    async def execute(self, message: Message) -> StageResult:
        raw = str(message.payload.get("text", "")).strip()
        return StageResult.ok({"text": raw, "confidence": 0.4})


class EnrichStage(Stage):
    name = "enrich"

    async def execute(self, message: Message) -> StageResult:
        text = message.payload["text"]
        confidence = min(1.0, float(message.payload.get("confidence", 0.0)) + 0.35)
        enriched = {
            "text": text,
            "confidence": confidence,
            "tokens": len(text.split()),
        }
        return StageResult.ok(enriched)


class FinalizeStage(Stage):
    name = "finalize"

    async def execute(self, message: Message) -> StageResult:
        return StageResult.ok(
            {
                "accepted": True,
                "confidence": message.payload["confidence"],
                "token_count": message.payload["tokens"],
            }
        )


async def main() -> None:
    store = InMemoryStore()
    runner = AsyncPipelineRunner(
        stages=[IngestStage(), EnrichStage(), FinalizeStage()],
        store=store,
        gates={
            "enrich": ThresholdGate(
                field="confidence",
                minimum=0.8,
                loop_target="enrich",
                max_attempts=3,
            )
        },
    )

    try:
        run_record = await runner.run_until_complete(
            payload={"text": "Pipeline demo payload"},
            timeout=5,
        )

        if run_record is None:
            raise RuntimeError("Run record was not found")

        print("Run status:", run_record.status.value)
        print("Run reason:", run_record.reason)
        print("Stage records:")

        for stage_name in ["ingest", "enrich", "finalize"]:
            result = await store.load(run_record.run_id, stage_name)
            if result is None:
                print(f"  - {stage_name}: no record")
                continue
            print(f"  - {stage_name}: success={result.success}, output={result.output}")
    finally:
        await runner.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
