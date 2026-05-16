from __future__ import annotations

import asyncio
import orjson

import typer

from ..core.records import RunStatus
from ..runtime import RuntimeController
from ._common import sqlite_store
from ._common import sqlite_queue

runs_app = typer.Typer(help="Run operations")


@runs_app.command("list")
def list_runs(
    status: RunStatus | None = typer.Option(None, "--status"),
    limit: int = typer.Option(50, "--limit", min=1),
    offset: int = typer.Option(0, "--offset", min=0),
    db: str = typer.Option("pipeline.db", "--db", help="SQLite database path"),
) -> None:
    async def _run() -> list:
        store = sqlite_store(db)
        return await store.list_runs(status=status, limit=limit, offset=offset)

    rows = asyncio.run(_run())
    if not rows:
        typer.echo("No runs found")
        return

    for run in rows:
        typer.echo(f"correlation_id={run.correlation_id} status={run.status.value} reason={run.reason}")


@runs_app.command("show")
def show_run(
    correlation_id: str,
    db: str = typer.Option("pipeline.db", "--db", help="SQLite database path"),
) -> None:
    async def _run() -> tuple:
        store = sqlite_store(db)
        run = await store.get_run(correlation_id)
        ctx = await store.load_context(correlation_id)
        return run, ctx

    run, ctx = asyncio.run(_run())
    if run is None:
        typer.echo("Run not found")
        return

    typer.echo(
        "correlation_id={corr}\nstatus={status}\nreason={reason}\nstarted_at={started}\nupdated_at={updated}".format(
            corr=run.correlation_id,
            status=run.status.value,
            reason=run.reason,
            started=run.started_at,
            updated=run.updated_at,
        )
    )
    if ctx is not None:
        typer.echo(f"current_stage={ctx.current_stage} attempt={ctx.attempt}")


@runs_app.command("cancel")
def cancel_run(
    correlation_id: str,
    reason: str = typer.Option("cancelled", "--reason"),
    db: str = typer.Option("pipeline.db", "--db", help="SQLite database path"),
) -> None:
    async def _run() -> None:
        store = sqlite_store(db)
        await store.set_run_status(correlation_id, RunStatus.ERROR, reason=reason)

    asyncio.run(_run())
    typer.echo(f"Marked run '{correlation_id}' as error")


@runs_app.command("restart")
def restart_run(
    correlation_id: str,
    from_stage: str = typer.Option(..., "--from-stage"),
    reset_attempt: bool = typer.Option(False, "--reset-attempt"),
    clear_pending_dlq: bool = typer.Option(False, "--clear-pending-dlq"),
    reason: str = typer.Option("", "--reason"),
    db: str = typer.Option("pipeline.db", "--db", help="SQLite database path"),
) -> None:
    async def _run() -> None:
        controller = RuntimeController(store=sqlite_store(db), queue=sqlite_queue(db))
        await controller.restart_from_stage(
            correlation_id,
            from_stage,
            reset_attempt=reset_attempt,
            clear_pending_dlq=clear_pending_dlq,
            reason=reason,
        )

    asyncio.run(_run())
    typer.echo(f"Restarted run '{correlation_id}' from stage '{from_stage}'")


@runs_app.command("retry-current")
def retry_current_run(
    correlation_id: str,
    reason: str = typer.Option("", "--reason"),
    db: str = typer.Option("pipeline.db", "--db", help="SQLite database path"),
) -> None:
    async def _run() -> None:
        controller = RuntimeController(store=sqlite_store(db), queue=sqlite_queue(db))
        await controller.retry_current_stage(correlation_id, reason=reason)

    asyncio.run(_run())
    typer.echo(f"Requeued current stage for run '{correlation_id}'")


@runs_app.command("repair")
def repair_run(
    correlation_id: str,
    policy: str = typer.Option("safe", "--policy"),
    reason: str = typer.Option("", "--reason"),
    db: str = typer.Option("pipeline.db", "--db", help="SQLite database path"),
) -> None:
    async def _run() -> dict[str, object]:
        controller = RuntimeController(store=sqlite_store(db), queue=sqlite_queue(db))
        return await controller.repair_run_state(correlation_id, policy=policy, reason=reason)

    result = asyncio.run(_run())
    typer.echo(orjson.dumps(result).decode("utf-8"))
