from __future__ import annotations

import asyncio
from datetime import datetime, timezone

from snapflow.adapters.stores.sqlite import SQLiteStoreAdapter


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


class ProjectSQLiteStoreAdapter(SQLiteStoreAdapter):
    """Project-level store extension for domain-specific tables.

    This keeps framework tables in the package adapter while allowing app-specific
    persistence without changing package code.
    """

    def __init__(self, db_path: str) -> None:
        super().__init__(db_path)
        self._project_schema_ready = False
        self._project_lock = asyncio.Lock()

    async def _ensure_initialized(self) -> None:
        await super()._ensure_initialized()
        await self._ensure_project_schema()

    async def upsert_interaction_status(self, correlation_id: str, status: str, note: str = "") -> None:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        async with aiosqlite.connect(self._db_path) as conn:
            await conn.execute(
                """
                INSERT INTO project_user_interaction_status (
                    correlation_id, status, note, updated_at
                ) VALUES (?, ?, ?, ?)
                ON CONFLICT(correlation_id) DO UPDATE SET
                    status = excluded.status,
                    note = excluded.note,
                    updated_at = excluded.updated_at
                """,
                (correlation_id, status, note, _utcnow()),
            )
            await conn.commit()

    async def get_interaction_status(self, correlation_id: str) -> str | None:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        async with aiosqlite.connect(self._db_path) as conn:
            cursor = await conn.execute(
                "SELECT status FROM project_user_interaction_status WHERE correlation_id = ?",
                (correlation_id,),
            )
            row = await cursor.fetchone()
            if row is None:
                return None
            return str(row[0])

    async def _ensure_project_schema(self) -> None:
        if self._project_schema_ready:
            return

        async with self._project_lock:
            if self._project_schema_ready:
                return

            aiosqlite = self._import_aiosqlite()
            async with aiosqlite.connect(self._db_path) as conn:
                await conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS project_user_interaction_status (
                        correlation_id TEXT PRIMARY KEY,
                        status TEXT NOT NULL,
                        note TEXT NOT NULL DEFAULT '',
                        updated_at TEXT NOT NULL
                    )
                    """
                )
                await conn.execute(
                    """
                    CREATE INDEX IF NOT EXISTS idx_project_user_interaction_status_status
                    ON project_user_interaction_status (status, updated_at)
                    """
                )
                await conn.commit()

            self._project_schema_ready = True
