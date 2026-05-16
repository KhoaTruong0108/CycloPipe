from __future__ import annotations

import asyncio
from typing import Any

import typer

from ..core.records import RunStatus
from ..runtime import RuntimeController
from ._common import sqlite_queue, sqlite_store

dlq_app = typer.Typer(help="Dead-letter queue operations")


@dlq_app.command("list")
def list_dlq(
    queue_name: str,
    limit: int = typer.Option(20, "--limit", min=1),
    offset: int = typer.Option(0, "--offset", min=0),
    db: str = typer.Option("pipeline.db", "--db", help="SQLite database path"),
) -> None:
    async def _run() -> list[Any]:
        store = sqlite_store(db)
        return await store.list_dlq(queue_name, limit=limit, offset=offset)

    entries = asyncio.run(_run())
    if not entries:
        typer.echo("No DLQ entries")
        return

    for entry in entries:
        typer.echo(
            "id={id} corr={corr} stage={stage} category={cat} redriven={redriven}".format(
                id=entry.id,
                corr=entry.correlation_id,
                stage=entry.stage_name,
                cat=entry.error_category.value,
                redriven=bool(entry.redriven_at),
            )
        )


@dlq_app.command("show")
def show_dlq(
    dlq_entry_id: str,
    db: str = typer.Option("pipeline.db", "--db", help="SQLite database path"),
) -> None:
    async def _run() -> Any | None:
        store = sqlite_store(db)
        return await store.get_dlq_entry(dlq_entry_id)

    entry = asyncio.run(_run())
    if entry is None:
        typer.echo("DLQ entry not found")
        return

    typer.echo(
        "id={id}\nqueue={queue}\ncorrelation_id={corr}\nstage={stage}\nattempt={attempt}\ncategory={cat}\nerror={error}\ncreated_at={created}\nredriven_at={redriven}".format(
            id=entry.id,
            queue=entry.queue_name,
            corr=entry.correlation_id,
            stage=entry.stage_name,
            attempt=entry.attempt,
            cat=entry.error_category.value,
            error=entry.error_message,
            created=entry.created_at,
            redriven=entry.redriven_at,
        )
    )


@dlq_app.command("redrive")
def redrive(
    target: str,
    filter_correlation_id: str | None = typer.Option(None, "--filter-correlation-id"),
    limit: int = typer.Option(10, "--limit", min=1),
    db: str = typer.Option("pipeline.db", "--db", help="SQLite database path"),
) -> None:
    async def _run() -> int:
        store = sqlite_store(db)
        queue = sqlite_queue(db)
        controller = RuntimeController(store=store, queue=queue)
        if await store.get_dlq_entry(target) is not None:
            await controller.redrive_dlq_entry(target, reason="cli redrive")
            return 1

        entries = await store.list_dlq(target, limit=limit, offset=0)
        if filter_correlation_id is not None:
            entries = [entry for entry in entries if entry.correlation_id == filter_correlation_id]

        count = 0
        for entry in entries:
            await controller.redrive_dlq_entry(entry.id, reason="cli redrive")
            count += 1

        return count

    count = asyncio.run(_run())
    typer.echo(f"Redriven {count} DLQ entry(s)")


@dlq_app.command("purge")
def purge_dlq(
    queue_name: str,
    confirm: bool = typer.Option(False, "--confirm", help="Required to execute purge"),
    db: str = typer.Option("pipeline.db", "--db", help="SQLite database path"),
) -> None:
    if not confirm:
        raise typer.BadParameter("Use --confirm to purge DLQ entries")

    async def _run() -> int:
        try:
            import aiosqlite
        except ImportError as exc:
            raise RuntimeError("aiosqlite is required for dlq purge") from exc

        async with aiosqlite.connect(db) as conn:
            cursor = await conn.execute("DELETE FROM dlq_messages WHERE queue_name = ?", (queue_name,))
            await conn.commit()
            return int(cursor.rowcount or 0)

    deleted = asyncio.run(_run())
    typer.echo(f"Deleted {deleted} DLQ entry(s) from '{queue_name}'")


@dlq_app.command("redrive-entry")
def redrive_entry(
    dlq_entry_id: str,
    reason: str = typer.Option("", "--reason"),
    db: str = typer.Option("pipeline.db", "--db", help="SQLite database path"),
) -> None:
    async def _run() -> None:
        controller = RuntimeController(store=sqlite_store(db), queue=sqlite_queue(db))
        await controller.redrive_dlq_entry(dlq_entry_id, reason=reason)

    asyncio.run(_run())
    typer.echo(f"Redriven DLQ entry '{dlq_entry_id}'")
