from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import orjson

from ...core.context import StateContext
from ...core.records import DLQEntry, RunRecord, RunStatus, RuntimeEvent
from ...interfaces.store import StoreAdapter


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class SQLiteStoreAdapter(StoreAdapter):
    def __init__(self, db_path: str) -> None:
        self._db_path = str(Path(db_path))
        self._initialized = False
        self._init_lock = asyncio.Lock()

    async def save_context(self, ctx: StateContext[Any]) -> None:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        payload = ctx.model_dump(mode="json")
        async with aiosqlite.connect(self._db_path) as conn:
            await conn.execute(
                """
                INSERT INTO pipeline_contexts (
                    correlation_id, trace_id, current_stage, attempt,
                    data, artifact_refs, metadata, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(correlation_id) DO UPDATE SET
                    trace_id = excluded.trace_id,
                    current_stage = excluded.current_stage,
                    attempt = excluded.attempt,
                    data = excluded.data,
                    artifact_refs = excluded.artifact_refs,
                    metadata = excluded.metadata,
                    updated_at = excluded.updated_at
                """,
                (
                    payload["correlation_id"],
                    payload["trace_id"],
                    payload["current_stage"],
                    payload["attempt"],
                    orjson.dumps(payload["data"]).decode("utf-8"),
                    orjson.dumps(payload["artifact_refs"]).decode("utf-8"),
                    orjson.dumps(payload["metadata"]).decode("utf-8"),
                    payload["created_at"],
                    payload["updated_at"],
                ),
            )
            await conn.commit()

    async def load_context(self, correlation_id: str) -> StateContext[Any] | None:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        async with aiosqlite.connect(self._db_path) as conn:
            cursor = await conn.execute(
                """
                SELECT correlation_id, trace_id, current_stage, attempt,
                       data, artifact_refs, metadata, created_at, updated_at
                FROM pipeline_contexts
                WHERE correlation_id = ?
                """,
                (correlation_id,),
            )
            row = await cursor.fetchone()
            if row is None:
                return None

        return StateContext[Any].model_validate(
            {
                "correlation_id": row[0],
                "trace_id": row[1],
                "current_stage": row[2],
                "attempt": row[3],
                "data": orjson.loads(row[4]),
                "artifact_refs": orjson.loads(row[5]),
                "metadata": orjson.loads(row[6]),
                "created_at": row[7],
                "updated_at": row[8],
            }
        )

    async def create_run(self, correlation_id: str, metadata: dict[str, Any]) -> None:
        _ = metadata
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        run_id_column = await self._get_runs_id_column()
        now = _utcnow().isoformat()
        async with aiosqlite.connect(self._db_path) as conn:
            await conn.execute(
                """
                INSERT OR REPLACE INTO pipeline_runs ({run_id_column}, status, reason, started_at, updated_at)
                VALUES (?, ?, ?, ?, ?)
                """.format(run_id_column=run_id_column),
                (correlation_id, RunStatus.RUNNING.value, "", now, now),
            )
            await conn.commit()

    async def set_run_status(self, correlation_id: str, status: RunStatus, reason: str = "") -> None:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        run_id_column = await self._get_runs_id_column()
        now = _utcnow().isoformat()
        async with aiosqlite.connect(self._db_path) as conn:
            await conn.execute(
                """
                INSERT INTO pipeline_runs ({run_id_column}, status, reason, started_at, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT({run_id_column}) DO UPDATE SET
                    status = excluded.status,
                    reason = excluded.reason,
                    updated_at = excluded.updated_at
                """.format(run_id_column=run_id_column),
                (correlation_id, status.value, reason, now, now),
            )
            await conn.commit()

    async def get_run(self, correlation_id: str) -> RunRecord | None:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        run_id_column = await self._get_runs_id_column()
        async with aiosqlite.connect(self._db_path) as conn:
            cursor = await conn.execute(
                """
                SELECT {run_id_column}, status, reason, started_at, updated_at
                FROM pipeline_runs
                WHERE {run_id_column} = ?
                """.format(run_id_column=run_id_column),
                (correlation_id,),
            )
            row = await cursor.fetchone()
            if row is None:
                return None
        return RunRecord(
            correlation_id=row[0],
            status=RunStatus(row[1]),
            reason=row[2],
            started_at=row[3],
            updated_at=row[4],
        )

    async def list_runs(self, status: RunStatus | None, limit: int, offset: int) -> list[RunRecord]:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        run_id_column = await self._get_runs_id_column()
        query = (
            "SELECT {run_id_column} AS correlation_id, status, reason, started_at, updated_at "
            "FROM pipeline_runs"
        ).format(run_id_column=run_id_column)
        args: list[Any] = []
        if status is not None:
            query += " WHERE status = ?"
            args.append(status.value)
        query += " ORDER BY updated_at DESC LIMIT ? OFFSET ?"
        args.extend([limit, offset])

        async with aiosqlite.connect(self._db_path) as conn:
            cursor = await conn.execute(query, tuple(args))
            rows = await cursor.fetchall()

        return [
            RunRecord(
                correlation_id=row[0],
                status=RunStatus(row[1]),
                reason=row[2],
                started_at=row[3],
                updated_at=row[4],
            )
            for row in rows
        ]

    async def record_dlq(self, entry: DLQEntry) -> None:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        payload = entry.model_dump(mode="json")
        async with aiosqlite.connect(self._db_path) as conn:
            await conn.execute(
                """
                INSERT INTO dlq_messages (
                    id, queue_name, correlation_id, stage_name,
                    attempt, error_category, error_message,
                    context_snapshot, created_at, redriven_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    payload["id"],
                    payload["queue_name"],
                    payload["correlation_id"],
                    payload["stage_name"],
                    payload["attempt"],
                    payload["error_category"],
                    payload["error_message"],
                    orjson.dumps(payload["context_snapshot"]).decode("utf-8"),
                    payload["created_at"],
                    payload["redriven_at"],
                ),
            )
            await conn.commit()

    async def list_dlq(self, queue_name: str, limit: int, offset: int) -> list[DLQEntry]:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        async with aiosqlite.connect(self._db_path) as conn:
            cursor = await conn.execute(
                """
                SELECT id, queue_name, correlation_id, stage_name, attempt,
                       error_category, error_message, context_snapshot,
                       created_at, redriven_at
                FROM dlq_messages
                WHERE queue_name = ?
                                    AND redriven_at IS NULL
                ORDER BY created_at DESC
                LIMIT ? OFFSET ?
                """,
                (queue_name, limit, offset),
            )
            rows = await cursor.fetchall()

        entries: list[DLQEntry] = []
        for row in rows:
            snapshot = orjson.loads(row[7])
            entries.append(
                DLQEntry(
                    id=row[0],
                    queue_name=row[1],
                    correlation_id=row[2],
                    stage_name=row[3],
                    attempt=row[4],
                    error_category=row[5],
                    error_message=row[6],
                    context_snapshot=StateContext[Any].model_validate(snapshot),
                    created_at=row[8],
                    redriven_at=row[9],
                )
            )
        return entries

    async def get_dlq_entry(self, dlq_entry_id: str) -> DLQEntry | None:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        async with aiosqlite.connect(self._db_path) as conn:
            cursor = await conn.execute(
                """
                SELECT id, queue_name, correlation_id, stage_name, attempt,
                       error_category, error_message, context_snapshot,
                       created_at, redriven_at
                FROM dlq_messages
                WHERE id = ?
                """,
                (dlq_entry_id,),
            )
            row = await cursor.fetchone()

        if row is None:
            return None

        return DLQEntry(
            id=row[0],
            queue_name=row[1],
            correlation_id=row[2],
            stage_name=row[3],
            attempt=row[4],
            error_category=row[5],
            error_message=row[6],
            context_snapshot=StateContext[Any].model_validate(orjson.loads(row[7])),
            created_at=row[8],
            redriven_at=row[9],
        )

    async def mark_redriven(self, dlq_entry_id: str) -> None:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        async with aiosqlite.connect(self._db_path) as conn:
            await conn.execute(
                "UPDATE dlq_messages SET redriven_at = ? WHERE id = ? AND redriven_at IS NULL",
                (_utcnow().isoformat(), dlq_entry_id),
            )
            await conn.commit()

    async def clear_dlq_for_run(self, correlation_id: str) -> int:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        async with aiosqlite.connect(self._db_path) as conn:
            cursor = await conn.execute(
                "DELETE FROM dlq_messages WHERE correlation_id = ? AND redriven_at IS NULL",
                (correlation_id,),
            )
            await conn.commit()
            return int(cursor.rowcount or 0)

    async def record_runtime_event(self, event: RuntimeEvent) -> None:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        payload = event.model_dump(mode="json")
        async with aiosqlite.connect(self._db_path) as conn:
            await conn.execute(
                """
                INSERT INTO runtime_events (
                    id, correlation_id, event_type, stage_name,
                    actor, reason, payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    payload["id"] or str(uuid4()),
                    payload["correlation_id"],
                    payload["event_type"],
                    payload["stage_name"],
                    payload["actor"],
                    payload["reason"],
                    orjson.dumps(payload["payload"]).decode("utf-8"),
                    payload["created_at"],
                ),
            )
            await conn.commit()

    async def list_runtime_events(self, correlation_id: str, limit: int, offset: int) -> list[RuntimeEvent]:
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()
        async with aiosqlite.connect(self._db_path) as conn:
            cursor = await conn.execute(
                """
                SELECT id, correlation_id, event_type, stage_name,
                       actor, reason, payload_json, created_at
                FROM runtime_events
                WHERE correlation_id = ?
                ORDER BY created_at DESC
                LIMIT ? OFFSET ?
                """,
                (correlation_id, limit, offset),
            )
            rows = await cursor.fetchall()

        return [
            RuntimeEvent(
                id=row[0],
                correlation_id=row[1],
                event_type=row[2],
                stage_name=row[3],
                actor=row[4],
                reason=row[5],
                payload=orjson.loads(row[6]),
                created_at=row[7],
            )
            for row in rows
        ]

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
                    CREATE TABLE IF NOT EXISTS pipeline_contexts (
                        correlation_id TEXT PRIMARY KEY,
                        trace_id TEXT NOT NULL,
                        current_stage TEXT NOT NULL,
                        attempt INTEGER NOT NULL DEFAULT 0,
                        data TEXT NOT NULL,
                        artifact_refs TEXT NOT NULL DEFAULT '[]',
                        metadata TEXT NOT NULL DEFAULT '{}',
                        created_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL
                    )
                    """
                )
                await conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS pipeline_runs (
                        correlation_id TEXT PRIMARY KEY,
                        status TEXT NOT NULL,
                        reason TEXT NOT NULL DEFAULT '',
                        started_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL
                    )
                    """
                )
                await conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS dlq_messages (
                        id TEXT PRIMARY KEY,
                        queue_name TEXT NOT NULL,
                        correlation_id TEXT NOT NULL,
                        stage_name TEXT NOT NULL,
                        attempt INTEGER NOT NULL,
                        error_category TEXT NOT NULL,
                        error_message TEXT NOT NULL,
                        context_snapshot TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        redriven_at TEXT
                    )
                    """
                )
                await conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_dlq_queue ON dlq_messages (queue_name, redriven_at)"
                )
                await conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_dlq_run ON dlq_messages (correlation_id)"
                )
                await conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_runs_status ON pipeline_runs (status, updated_at)"
                )
                await conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS runtime_events (
                        id TEXT PRIMARY KEY,
                        correlation_id TEXT NOT NULL,
                        event_type TEXT NOT NULL,
                        stage_name TEXT,
                        actor TEXT NOT NULL,
                        reason TEXT NOT NULL DEFAULT '',
                        payload_json TEXT NOT NULL,
                        created_at TEXT NOT NULL
                    )
                    """
                )
                await conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_runtime_events_corr ON runtime_events (correlation_id, created_at DESC)"
                )
                await conn.commit()

            self._initialized = True

    @staticmethod
    def _import_aiosqlite() -> Any:
        try:
            import aiosqlite
        except ImportError as exc:
            raise RuntimeError("aiosqlite is required for SQLiteStoreAdapter") from exc
        return aiosqlite

    async def _get_runs_id_column(self) -> str:
        """Support both legacy `run_id` and current `correlation_id` schemas."""
        await self._ensure_initialized()
        aiosqlite = self._import_aiosqlite()

        async with aiosqlite.connect(self._db_path) as conn:
            cursor = await conn.execute("PRAGMA table_info(pipeline_runs)")
            rows = await cursor.fetchall()

        columns = {str(row[1]) for row in rows}
        if "correlation_id" in columns:
            return "correlation_id"
        if "run_id" in columns:
            return "run_id"

        raise RuntimeError("pipeline_runs table is missing both correlation_id and run_id columns")
