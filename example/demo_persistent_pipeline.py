from __future__ import annotations

import asyncio
import os
from pathlib import Path

from pipeline.gates import ThresholdGate
from pipeline.interfaces import Stage
from pipeline.queues import RedisStreamQueue
from pipeline.runner import AsyncPipelineRunner
from pipeline.store import SqliteStore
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
        return StageResult.ok({"text": text, "confidence": confidence, "tokens": len(text.split())})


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


def _queue_factory(stage_name: str):
    use_redis = os.getenv("PIPELINE_DEMO_REDIS", "0") == "1"
    if not use_redis:
        return None

    redis_url = os.getenv("PIPELINE_DEMO_REDIS_URL", "redis://localhost:6379/0")
    stream_name = f"pipeline-demo:{stage_name}"
    return RedisStreamQueue(stream_name=stream_name, url=redis_url)


async def main() -> None:
    db_path = Path("pipeline_demo.sqlite3")
    store = SqliteStore(str(db_path))

    queue_factory = None
    if os.getenv("PIPELINE_DEMO_REDIS", "0") == "1":
        queue_factory = lambda stage_name: _queue_factory(stage_name)  # noqa: E731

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
        queue_factory=queue_factory,
    )

    try:
        run_record = await runner.run_until_complete(
            payload={"text": "Persistent demo payload"},
            timeout=5,
        )
        if run_record is None:
            raise RuntimeError("Run record was not found")

        print("Run status (during run):", run_record.status.value)
        print("SQLite file:", db_path.resolve())

        # Re-open through a fresh store instance to prove persistence is on disk.
        reloaded_store = SqliteStore(str(db_path))
        reloaded_run = await reloaded_store.get_status(run_record.run_id)
        if reloaded_run is None:
            raise RuntimeError("Persisted run was not found in SQLite")

        print("Run status (reloaded):", reloaded_run.status.value)
        print("Persisted stage records:")
        for stage_name in ["ingest", "enrich", "finalize"]:
            result = await reloaded_store.load(reloaded_run.run_id, stage_name)
            if result is None:
                print(f"  - {stage_name}: no record")
                continue
            print(f"  - {stage_name}: success={result.success}, output={result.output}")
    finally:
        await runner.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
