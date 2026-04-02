from __future__ import annotations

import asyncio
from typing import Any

import typer

from ._common import sqlite_queue

queue_app = typer.Typer(help="Queue operations")


@queue_app.command("depth")
def depth(
    queue_name: str,
    db: str = typer.Option("pipeline.db", "--db", help="SQLite database path"),
) -> None:
    async def _run() -> int:
        queue = sqlite_queue(db)
        return await queue.depth(queue_name)

    typer.echo(asyncio.run(_run()))


@queue_app.command("inspect")
def inspect(
    queue_name: str,
    limit: int = typer.Option(20, "--limit", min=1),
    db: str = typer.Option("pipeline.db", "--db", help="SQLite database path"),
) -> None:
    async def _run() -> list[tuple[Any, ...]]:
        try:
            import aiosqlite
        except ImportError as exc:
            raise RuntimeError("aiosqlite is required for queue inspect") from exc

        async with aiosqlite.connect(db) as conn:
            cursor = await conn.execute(
                """
                SELECT id, correlation_id, visible_at, locked_until, delivery_count, created_at
                FROM queue_messages
                WHERE queue_name = ?
                ORDER BY created_at ASC
                LIMIT ?
                """,
                (queue_name, limit),
            )
            return await cursor.fetchall()

    rows = asyncio.run(_run())
    if not rows:
        typer.echo("No queue messages")
        return
    for row in rows:
        typer.echo(
            "id={id} correlation_id={cid} visible_at={visible} locked_until={locked} delivery_count={deliveries}".format(
                id=row[0],
                cid=row[1],
                visible=row[2],
                locked=row[3],
                deliveries=row[4],
            )
        )


@queue_app.command("purge")
def purge(
    queue_name: str,
    confirm: bool = typer.Option(False, "--confirm", help="Required to execute purge"),
    db: str = typer.Option("pipeline.db", "--db", help="SQLite database path"),
) -> None:
    if not confirm:
        raise typer.BadParameter("Use --confirm to purge queue messages")

    async def _run() -> int:
        try:
            import aiosqlite
        except ImportError as exc:
            raise RuntimeError("aiosqlite is required for queue purge") from exc

        async with aiosqlite.connect(db) as conn:
            cursor = await conn.execute("DELETE FROM queue_messages WHERE queue_name = ?", (queue_name,))
            await conn.commit()
            return int(cursor.rowcount or 0)

    deleted = asyncio.run(_run())
    typer.echo(f"Deleted {deleted} message(s) from queue '{queue_name}'")
