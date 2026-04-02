from __future__ import annotations

import asyncio

from snapflow import (
    BlockedError,
    ErrorCategory,
    Executor,
    Gate,
    InMemoryQueueAdapter,
    InMemoryStoreAdapter,
    PipelineRunner,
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
    topology = Topology(
        stages=[
            StageNode(id="ingest", executor=IngestExecutor),
            StageNode(id="enrich", executor=EnrichExecutor, gate=ConfidenceGate()),
            StageNode(id="finalize", executor=FinalizeExecutor),
        ],
        edges=[("ingest", "enrich"), ("enrich", "finalize")],
        queue_backend=InMemoryQueueAdapter(),
        store_backend=InMemoryStoreAdapter(),
    )
    runner = PipelineRunner(topology)

    try:
        correlation_id = await runner.run_until_complete(data={"text": "Pipeline demo payload"}, timeout=5)
        run_record = await topology.store_backend.get_run(correlation_id)
        context = await topology.store_backend.load_context(correlation_id)

        if run_record is None or context is None:
            raise RuntimeError("Run context was not found")

        print("Run status:", run_record.status.value)
        print("Run reason:", run_record.reason)
        print("Current stage:", context.current_stage)
        print("Final data:", context.data)
    finally:
        await runner.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
