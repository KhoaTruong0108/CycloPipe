from __future__ import annotations

import asyncio
from pathlib import Path

from snapflow import (
    BlockedError,
    ErrorCategory,
    Executor,
    Gate,
    PipelineRunner,
    SQLiteQueueAdapter,
    SQLiteStoreAdapter,
    StageNode,
    StageResult,
    StateContext,
    Topology,
)


class IngestExecutor(Executor[dict]):
    async def execute(self, ctx: StateContext[dict]) -> StageResult[dict]:
        raw = str(ctx.data.get("text", "")).strip()
        return StageResult.ok({"text": raw, "confidence": 0.4})


class EnrichExecutor(Executor[dict]):
    async def execute(self, ctx: StateContext[dict]) -> StageResult[dict]:
        text = str(ctx.data["text"])
        confidence = min(1.0, float(ctx.data.get("confidence", 0.0)) + 0.35)
        return StageResult.ok(
            {
                "text": text,
                "confidence": confidence,
                "tokens": len(text.split()),
            }
        )


class FinalizeExecutor(Executor[dict]):
    async def execute(self, ctx: StateContext[dict]) -> StageResult[dict]:
        return StageResult.ok(
            {
                "accepted": True,
                "confidence": ctx.data["confidence"],
                "token_count": ctx.data["tokens"],
            }
        )


class ConfidenceGate(Gate):
    def evaluate(self, ctx: StateContext[dict]) -> str | None:
        if float(ctx.data.get("confidence", 0.0)) >= 0.8:
            return "finalize"
        if ctx.attempt >= 3:
            raise BlockedError("confidence never reached threshold", ErrorCategory.MAX_ATTEMPTS)
        return "enrich"


async def main() -> None:
    db_path = Path("pipeline_demo.sqlite3")

    topology = Topology(
        stages=[
            StageNode(id="ingest", executor=IngestExecutor),
            StageNode(id="enrich", executor=EnrichExecutor, gate=ConfidenceGate()),
            StageNode(id="finalize", executor=FinalizeExecutor),
        ],
        edges=[("ingest", "enrich"), ("enrich", "finalize")],
        queue_backend=SQLiteQueueAdapter(str(db_path)),
        store_backend=SQLiteStoreAdapter(str(db_path)),
    )

    runner = PipelineRunner(topology)

    try:
        correlation_id = await runner.run_until_complete(data={"text": "Persistent demo payload"}, timeout=5)
        print("SQLite file:", db_path.resolve())

        reloaded_store = SQLiteStoreAdapter(str(db_path))
        reloaded_run = await reloaded_store.get_run(correlation_id)
        reloaded_ctx = await reloaded_store.load_context(correlation_id)

        if reloaded_run is None or reloaded_ctx is None:
            raise RuntimeError("Persisted run was not found in SQLite")

        print("Run status (reloaded):", reloaded_run.status.value)
        print("Current stage:", reloaded_ctx.current_stage)
        print("Final data:", reloaded_ctx.data)
    finally:
        await runner.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
