from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import aiosqlite
import orjson

from pipeline.interfaces import StageStore
from pipeline.types import GateResult, RunRecord, RunStatus, StageResult


def _json_default(value: Any) -> Any:
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"Object of type {type(value)!r} is not JSON serializable")


class SqliteStore(StageStore):
    def __init__(self, path: str) -> None:
        self._path = path
        self._initialized = False

    async def _ensure_initialized(self) -> None:
        if self._initialized:
            return
        async with aiosqlite.connect(self._path) as db:
            await db.executescript(
                """
                CREATE TABLE IF NOT EXISTS pipeline_runs (
                    run_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    reason TEXT NOT NULL DEFAULT '',
                    started_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS pipeline_stage_records (
                    run_id TEXT NOT NULL,
                    stage_name TEXT NOT NULL,
                    attempt INTEGER NOT NULL,
                    input_payload TEXT NOT NULL,
                    result TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (run_id, stage_name, attempt)
                );
                CREATE TABLE IF NOT EXISTS pipeline_gate_records (
                    run_id TEXT NOT NULL,
                    stage_name TEXT NOT NULL,
                    attempt INTEGER NOT NULL,
                    gate_result TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (run_id, stage_name, attempt)
                );
                """
            )
            await db.commit()
        self._initialized = True

    def _now_iso(self) -> str:
        return datetime.now(timezone.utc).isoformat()

    def _dumps(self, value: Any) -> str:
        return orjson.dumps(value, default=_json_default).decode()

    async def save(
        self,
        run_id: str,
        stage_name: str,
        attempt: int,
        input_payload: Any,
        result: StageResult,
    ) -> None:
        await self._ensure_initialized()
        async with aiosqlite.connect(self._path) as db:
            await db.execute(
                """
                INSERT OR IGNORE INTO pipeline_stage_records
                (run_id, stage_name, attempt, input_payload, result, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    stage_name,
                    attempt,
                    self._dumps(input_payload),
                    self._dumps(result.model_dump(mode="json")),
                    self._now_iso(),
                ),
            )
            await db.commit()

    async def save_gate(
        self,
        run_id: str,
        stage_name: str,
        attempt: int,
        gate_result: GateResult,
    ) -> None:
        await self._ensure_initialized()
        async with aiosqlite.connect(self._path) as db:
            await db.execute(
                """
                INSERT OR IGNORE INTO pipeline_gate_records
                (run_id, stage_name, attempt, gate_result, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    stage_name,
                    attempt,
                    self._dumps(gate_result.model_dump(mode="json")),
                    self._now_iso(),
                ),
            )
            await db.commit()

    async def load(
        self,
        run_id: str,
        stage_name: str,
        attempt: int | None = None,
    ) -> StageResult | None:
        await self._ensure_initialized()
        query = (
            "SELECT result FROM pipeline_stage_records WHERE run_id = ? AND stage_name = ? AND attempt = ?"
            if attempt is not None
            else "SELECT result FROM pipeline_stage_records WHERE run_id = ? AND stage_name = ? ORDER BY attempt DESC LIMIT 1"
        )
        params = (run_id, stage_name, attempt) if attempt is not None else (run_id, stage_name)
        async with aiosqlite.connect(self._path) as db:
            async with db.execute(query, params) as cursor:
                row = await cursor.fetchone()
        if row is None:
            return None
        return StageResult.model_validate(orjson.loads(row[0]))

    async def set_status(
        self,
        run_id: str,
        status: RunStatus,
        reason: str = "",
    ) -> None:
        await self._ensure_initialized()
        now = self._now_iso()
        async with aiosqlite.connect(self._path) as db:
            await db.execute(
                """
                INSERT INTO pipeline_runs (run_id, status, reason, started_at, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(run_id) DO UPDATE SET
                    status = excluded.status,
                    reason = excluded.reason,
                    updated_at = excluded.updated_at
                """,
                (run_id, status.value, reason, now, now),
            )
            await db.commit()

    async def get_status(self, run_id: str) -> RunRecord | None:
        await self._ensure_initialized()
        async with aiosqlite.connect(self._path) as db:
            async with db.execute(
                """
                SELECT run_id, status, reason, started_at, updated_at,
                       (SELECT COUNT(*) FROM pipeline_stage_records WHERE run_id = pipeline_runs.run_id)
                FROM pipeline_runs
                WHERE run_id = ?
                """,
                (run_id,),
            ) as cursor:
                row = await cursor.fetchone()
        if row is None:
            return None
        return RunRecord(
            run_id=row[0],
            status=RunStatus(row[1]),
            reason=row[2],
            started_at=datetime.fromisoformat(row[3]),
            updated_at=datetime.fromisoformat(row[4]),
            stage_count=row[5],
        )

    async def list_runs(
        self,
        status: RunStatus | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[RunRecord]:
        await self._ensure_initialized()
        where_clause = "WHERE status = ?" if status is not None else ""
        params: tuple[Any, ...] = (status.value, limit, offset) if status is not None else (limit, offset)
        async with aiosqlite.connect(self._path) as db:
            async with db.execute(
                f"""
                SELECT run_id, status, reason, started_at, updated_at,
                       (SELECT COUNT(*) FROM pipeline_stage_records WHERE run_id = pipeline_runs.run_id)
                FROM pipeline_runs
                {where_clause}
                ORDER BY updated_at DESC
                LIMIT ? OFFSET ?
                """,
                params,
            ) as cursor:
                rows = await cursor.fetchall()
        return [
            RunRecord(
                run_id=row[0],
                status=RunStatus(row[1]),
                reason=row[2],
                started_at=datetime.fromisoformat(row[3]),
                updated_at=datetime.fromisoformat(row[4]),
                stage_count=row[5],
            )
            for row in rows
        ]