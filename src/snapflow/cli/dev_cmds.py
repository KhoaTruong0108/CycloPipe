from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import orjson
import typer

from ..core.context import StateContext
from ..core.result import BlockedError
from ..runner.pipeline import PipelineRunner
from ._common import load_topology

dev_app = typer.Typer(help="Developer workflows")


@dev_app.command("worker")
def worker(
    topology: str = typer.Option(..., "--topology", help="module.path:topology_object_or_factory"),
    stage: list[str] = typer.Option(
        None,
        "--stage",
        help="Stage id to run (repeat --stage for multiple). Omit to run all stages.",
    ),
) -> None:
    async def _run() -> None:
        resolved = load_topology(topology)
        runner = PipelineRunner(resolved)
        await runner.start(stage_ids=stage or None)
        try:
            while True:
                await asyncio.sleep(3600)
        finally:
            await runner.shutdown(mode="drain")

    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        typer.echo("Worker stopped")


@dev_app.command("inject")
def inject(
    stage_id: str,
    topology: str = typer.Option(..., "--topology", help="module.path:topology_object_or_factory"),
    input_path: Path = typer.Option(..., "--input", exists=True, file_okay=True, dir_okay=False),
    pretty: bool = typer.Option(False, "--pretty"),
    persist: bool = typer.Option(False, "--persist"),
) -> None:
    async def _run() -> dict[str, Any]:
        resolved = load_topology(topology)
        node = next((stage for stage in resolved.stages if stage.id == stage_id), None)
        if node is None:
            raise ValueError(f"Unknown stage id: {stage_id}")

        raw = input_path.read_bytes()
        payload = orjson.loads(raw)
        ctx = StateContext[Any].model_validate(payload)

        executor = node.executor()
        result = await executor.execute(ctx)

        response: dict[str, Any] = {
            "success": result.success,
            "error": result.error,
            "error_type": result.error_type,
            "duration_ms": result.duration_ms,
        }

        if result.success and result.data is not None:
            updated = ctx.model_copy(
                update={
                    "current_stage": stage_id,
                    "data": result.data,
                    "updated_at": datetime.now(timezone.utc),
                }
            )
            try:
                next_stage = node.gate.evaluate(updated)
                response["next_stage"] = next_stage
            except BlockedError as exc:
                response["blocked"] = {"reason": exc.reason, "category": exc.category.value}

            if persist:
                await resolved.store_backend.save_context(updated)

            response["context"] = updated.model_dump(mode="json")

        return response

    response = asyncio.run(_run())
    if pretty:
        typer.echo(orjson.dumps(response, option=orjson.OPT_INDENT_2).decode("utf-8"))
    else:
        typer.echo(orjson.dumps(response).decode("utf-8"))
