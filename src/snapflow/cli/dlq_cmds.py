from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any

import typer

from ..core.records import RunStatus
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
    async def _run() -> tuple[Any, ...] | None:
        try:
            import aiosqlite
        except ImportError as exc:
            raise RuntimeError("aiosqlite is required for dlq show") from exc

        async with aiosqlite.connect(db) as conn:
            cursor = await conn.execute(
                """
                SELECT id, queue_name, correlation_id, stage_name, attempt,
                       error_category, error_message, created_at, redriven_at
                FROM dlq_messages
                WHERE id = ?
                """,
                (dlq_entry_id,),
            )
            return await cursor.fetchone()

    row = asyncio.run(_run())
    if row is None:
        typer.echo("DLQ entry not found")
        return

    typer.echo(
        "id={id}\nqueue={queue}\ncorrelation_id={corr}\nstage={stage}\nattempt={attempt}\ncategory={cat}\nerror={error}\ncreated_at={created}\nredriven_at={redriven}".format(
            id=row[0],
            queue=row[1],
            corr=row[2],
            stage=row[3],
            attempt=row[4],
            cat=row[5],
            error=row[6],
            created=row[7],
            redriven=row[8],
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
        entry_ids = await _resolve_entries(db, target=target, correlation_id=filter_correlation_id, limit=limit)

        count = 0
        now = datetime.now(timezone.utc)
        for entry_id in entry_ids:
            entry = await _load_entry(db, entry_id)
            if entry is None:
                continue

            ctx = await store.load_context(entry["correlation_id"])
            if ctx is None:
                continue

            ctx = ctx.model_copy(
                update={
                    "attempt": 0,
                    "current_stage": entry["stage_name"],
                    "updated_at": now,
                }
            )
            await store.save_context(ctx)
            await queue.put(entry["stage_name"], entry["correlation_id"])
            await store.mark_redriven(entry_id)
            await store.set_run_status(entry["correlation_id"], RunStatus.RUNNING, reason="")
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


async def _resolve_entries(db: str, target: str, correlation_id: str | None, limit: int) -> list[str]:
    try:
        import aiosqlite
    except ImportError as exc:
        raise RuntimeError("aiosqlite is required for dlq redrive") from exc

    async with aiosqlite.connect(db) as conn:
        cursor = await conn.execute("SELECT id FROM dlq_messages WHERE id = ?", (target,))
        row = await cursor.fetchone()
        if row is not None:
            return [str(row[0])]

        if correlation_id is None:
            cursor = await conn.execute(
                """
                SELECT id FROM dlq_messages
                WHERE queue_name = ? AND redriven_at IS NULL
                ORDER BY created_at ASC
                LIMIT ?
                """,
                (target, limit),
            )
        else:
            cursor = await conn.execute(
                """
                SELECT id FROM dlq_messages
                WHERE queue_name = ? AND correlation_id = ? AND redriven_at IS NULL
                ORDER BY created_at ASC
                LIMIT ?
                """,
                (target, correlation_id, limit),
            )

        rows = await cursor.fetchall()
        return [str(item[0]) for item in rows]


async def _load_entry(db: str, entry_id: str) -> dict[str, Any] | None:
    try:
        import aiosqlite
    except ImportError as exc:
        raise RuntimeError("aiosqlite is required for dlq redrive") from exc

    async with aiosqlite.connect(db) as conn:
        cursor = await conn.execute(
            "SELECT id, correlation_id, stage_name FROM dlq_messages WHERE id = ?",
            (entry_id,),
        )
        row = await cursor.fetchone()
        if row is None:
            return None
        return {
            "id": str(row[0]),
            "correlation_id": str(row[1]),
            "stage_name": str(row[2]),
        }
