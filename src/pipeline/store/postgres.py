from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import asyncpg
import orjson

from pipeline.interfaces import StageStore
from pipeline.types import GateResult, RunRecord, RunStatus, StageResult


def _json_default(value: Any) -> Any:
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"Object of type {type(value)!r} is not JSON serializable")


class PostgresStore(StageStore):
    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._pool: asyncpg.Pool | None = None
        self._initialized = False

    async def _ensure_initialized(self) -> None:
        if self._pool is None:
            self._pool = await asyncpg.create_pool(self._dsn)
        if self._initialized:
            return
        migration_path = Path(__file__).with_name("migrations") / "001_initial.sql"
        sql = migration_path.read_text(encoding="utf-8")
        async with self._pool.acquire() as conn:
            await conn.execute(sql)
        self._initialized = True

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
        assert self._pool is not None
        async with self._pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO pipeline_stage_records
                (run_id, stage_name, attempt, input_payload, result, created_at)
                VALUES ($1, $2, $3, $4::jsonb, $5::jsonb, NOW())
                ON CONFLICT DO NOTHING
                """,
                run_id,
                stage_name,
                attempt,
                self._dumps(input_payload),
                self._dumps(result.model_dump(mode="json")),
            )

    async def save_gate(
        self,
        run_id: str,
        stage_name: str,
        attempt: int,
        gate_result: GateResult,
    ) -> None:
        await self._ensure_initialized()
        assert self._pool is not None
        async with self._pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO pipeline_gate_records
                (run_id, stage_name, attempt, gate_result, created_at)
                VALUES ($1, $2, $3, $4::jsonb, NOW())
                ON CONFLICT DO NOTHING
                """,
                run_id,
                stage_name,
                attempt,
                self._dumps(gate_result.model_dump(mode="json")),
            )

    async def load(
        self,
        run_id: str,
        stage_name: str,
        attempt: int | None = None,
    ) -> StageResult | None:
        await self._ensure_initialized()
        assert self._pool is not None
        query = (
            "SELECT result FROM pipeline_stage_records WHERE run_id = $1 AND stage_name = $2 AND attempt = $3"
            if attempt is not None
            else "SELECT result FROM pipeline_stage_records WHERE run_id = $1 AND stage_name = $2 ORDER BY attempt DESC LIMIT 1"
        )
        params = (run_id, stage_name, attempt) if attempt is not None else (run_id, stage_name)
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(query, *params)
        if row is None:
            return None
        return StageResult.model_validate(row["result"])

    async def set_status(
        self,
        run_id: str,
        status: RunStatus,
        reason: str = "",
    ) -> None:
        await self._ensure_initialized()
        assert self._pool is not None
        async with self._pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO pipeline_runs (run_id, status, reason, started_at, updated_at)
                VALUES ($1, $2, $3, NOW(), NOW())
                ON CONFLICT (run_id) DO UPDATE SET
                    status = EXCLUDED.status,
                    reason = EXCLUDED.reason,
                    updated_at = EXCLUDED.updated_at
                """,
                run_id,
                status.value,
                reason,
            )

    async def get_status(self, run_id: str) -> RunRecord | None:
        await self._ensure_initialized()
        assert self._pool is not None
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT run_id, status, reason, started_at, updated_at,
                       (SELECT COUNT(*) FROM pipeline_stage_records WHERE run_id = pipeline_runs.run_id) AS stage_count
                FROM pipeline_runs
                WHERE run_id = $1
                """,
                run_id,
            )
        if row is None:
            return None
        return RunRecord(
            run_id=row["run_id"],
            status=RunStatus(row["status"]),
            reason=row["reason"],
            started_at=row["started_at"],
            updated_at=row["updated_at"],
            stage_count=row["stage_count"],
        )

    async def list_runs(
        self,
        status: RunStatus | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[RunRecord]:
        await self._ensure_initialized()
        assert self._pool is not None
        where_clause = "WHERE status = $1" if status is not None else ""
        query = f"""
            SELECT run_id, status, reason, started_at, updated_at,
                   (SELECT COUNT(*) FROM pipeline_stage_records WHERE run_id = pipeline_runs.run_id) AS stage_count
            FROM pipeline_runs
            {where_clause}
            ORDER BY updated_at DESC
            LIMIT ${2 if status is not None else 1} OFFSET ${3 if status is not None else 2}
        """
        params: tuple[Any, ...] = (status.value, limit, offset) if status is not None else (limit, offset)
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(query, *params)
        return [
            RunRecord(
                run_id=row["run_id"],
                status=RunStatus(row["status"]),
                reason=row["reason"],
                started_at=row["started_at"],
                updated_at=row["updated_at"],
                stage_count=row["stage_count"],
            )
            for row in rows
        ]