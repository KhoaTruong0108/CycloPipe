from __future__ import annotations

import asyncio

import orjson
import typer

from ..admin import RuntimeAdmin
from ..runner import PipelineRunner
from ._common import load_topology

runtime_app = typer.Typer(help="Runtime inspection commands")


@runtime_app.command("stages")
def list_stages(
    topology: str = typer.Option(..., "--topology", help="Topology spec module.submodule:object"),
    json_output: bool = typer.Option(False, "--json", help="Render results as JSON"),
) -> None:
    async def _run() -> list[dict[str, object]]:
        runner = PipelineRunner(load_topology(topology))
        return await RuntimeAdmin(runner).list_stages()

    rows = asyncio.run(_run())
    if json_output:
        typer.echo(orjson.dumps(rows).decode("utf-8"))
        return

    for row in rows:
        typer.echo(
            "id={id} concurrency={concurrency} timeout_ms={timeout_ms} dlq={dlq} active={active}".format(**row)
        )


@runtime_app.command("queue-depths")
def queue_depths(
    topology: str = typer.Option(..., "--topology", help="Topology spec module.submodule:object"),
    json_output: bool = typer.Option(False, "--json", help="Render results as JSON"),
) -> None:
    async def _run() -> dict[str, int]:
        runner = PipelineRunner(load_topology(topology))
        return await RuntimeAdmin(runner).queue_depths()

    depths = asyncio.run(_run())
    if json_output:
        typer.echo(orjson.dumps(depths).decode("utf-8"))
        return

    for stage_id, depth in depths.items():
        typer.echo(f"stage={stage_id} depth={depth}")


@runtime_app.command("run-counts")
def run_counts(
    topology: str = typer.Option(..., "--topology", help="Topology spec module.submodule:object"),
    status: list[str] | None = typer.Option(None, "--status", help="Optional run statuses to include"),
    json_output: bool = typer.Option(False, "--json", help="Render results as JSON"),
) -> None:
    async def _run() -> dict[str, int]:
        runner = PipelineRunner(load_topology(topology))
        return await RuntimeAdmin(runner).count_runs_by_stage(statuses=status)

    counts = asyncio.run(_run())
    if json_output:
        typer.echo(orjson.dumps(counts).decode("utf-8"))
        return

    for stage_id, count in counts.items():
        typer.echo(f"stage={stage_id} runs={count}")