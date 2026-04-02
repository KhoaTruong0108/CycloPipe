from __future__ import annotations

import asyncio
from pathlib import Path
from time import time
from typing import Any
from uuid import uuid4

from ...interfaces.queue import QueueAdapter


class SQLiteQueueAdapter(QueueAdapter):
    def __init__(self, db_path: str) -> None:
        self._db_path = str(Path(db_path))
        self._initialized = False
        self._init_lock = asyncio.Lock()

    async def put(self, queue_name: str, correlation_id: str) -> None:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        now = time()
        async with aiosqlite.connect(self._db_path) as conn:
            await conn.execute(
                """
                INSERT INTO queue_messages (id, queue_name, correlation_id, visible_at, locked_until, delivery_count, created_at)
                VALUES (?, ?, ?, ?, NULL, 0, ?)
                """,
                (str(uuid4()), queue_name, correlation_id, now, now),
            )
            await conn.commit()

    async def claim(self, queue_name: str, visibility_timeout_ms: int = 30_000) -> tuple[str, str] | None:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        now = time()
        lock_until = now + (visibility_timeout_ms / 1000.0)

        async with aiosqlite.connect(self._db_path) as conn:
            await conn.execute("BEGIN IMMEDIATE")
            cursor = await conn.execute(
                """
                SELECT id, correlation_id
                FROM queue_messages
                WHERE queue_name = ?
                  AND visible_at <= ?
                  AND (locked_until IS NULL OR locked_until < ?)
                ORDER BY visible_at
                LIMIT 1
                """,
                (queue_name, now, now),
            )
            row = await cursor.fetchone()
            if row is None:
                await conn.commit()
                return None

            claim_id = str(row[0])
            correlation_id = str(row[1])
            await conn.execute(
                """
                UPDATE queue_messages
                SET locked_until = ?, delivery_count = delivery_count + 1
                WHERE id = ?
                """,
                (lock_until, claim_id),
            )
            await conn.commit()
            return (correlation_id, claim_id)

    async def ack(self, claim_id: str) -> None:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        async with aiosqlite.connect(self._db_path) as conn:
            await conn.execute("DELETE FROM queue_messages WHERE id = ?", (claim_id,))
            await conn.commit()

    async def nack(self, claim_id: str) -> None:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        async with aiosqlite.connect(self._db_path) as conn:
            await conn.execute(
                "UPDATE queue_messages SET locked_until = NULL, visible_at = ? WHERE id = ?",
                (time(), claim_id),
            )
            await conn.commit()

    async def depth(self, queue_name: str) -> int:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        async with aiosqlite.connect(self._db_path) as conn:
            cursor = await conn.execute("SELECT COUNT(*) FROM queue_messages WHERE queue_name = ?", (queue_name,))
            row = await cursor.fetchone()
            return int(row[0]) if row is not None else 0

    async def close(self) -> None:
        return None

    async def _ensure_initialized(self) -> None:
        if self._initialized:
            return

        async with self._init_lock:
            if self._initialized:
                return

            aiosqlite = self._import_aiosqlite()
            async with aiosqlite.connect(self._db_path) as conn:
                await conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS queue_messages (
                        id TEXT PRIMARY KEY,
                        queue_name TEXT NOT NULL,
                        correlation_id TEXT NOT NULL,
                        visible_at REAL NOT NULL,
                        locked_until REAL,
                        delivery_count INTEGER NOT NULL DEFAULT 0,
                        created_at REAL NOT NULL
                    )
                    """
                )
                await conn.execute(
                    """
                    CREATE INDEX IF NOT EXISTS idx_queue_claim
                    ON queue_messages (queue_name, visible_at, locked_until)
                    """
                )
                await conn.commit()

            self._initialized = True

    @staticmethod
    def _import_aiosqlite() -> Any:
        try:
            import aiosqlite
        except ImportError as exc:
            raise RuntimeError("aiosqlite is required for SQLiteQueueAdapter") from exc
        return aiosqlite
