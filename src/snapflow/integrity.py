from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel

from .adapters.queues.sqlite import SQLiteQueueAdapter
from .adapters.stores.sqlite import SQLiteStoreAdapter
from .interfaces.queue import QueueAdapter
from .interfaces.store import StoreAdapter


class IntegrityIssue(BaseModel):
    category: str
    severity: str
    message: str
    correlation_id: str | None = None
    recommended_action: str = ""


class IntegrityChecker:
    def __init__(
        self,
        *,
        store: StoreAdapter | None = None,
        queue: QueueAdapter | None = None,
        db_path: str | None = None,
    ) -> None:
        resolved = db_path or self._resolve_db_path(store=store, queue=queue)
        if resolved is None:
            raise ValueError("IntegrityChecker requires a SQLite db_path or SQLite-backed store/queue")
        self._db_path = str(Path(resolved))

    async def run_all(self, correlation_id: str | None = None) -> list[IntegrityIssue]:
        issues = await self.check_schema()
        if self._has_blocking_schema_issues(issues):
            return issues

        issues.extend(await self.check_run_consistency(correlation_id=correlation_id))
        issues.extend(await self.check_dlq_consistency(correlation_id=correlation_id))
        return issues

    async def check_schema(self) -> list[IntegrityIssue]:
        aiosqlite = SQLiteStoreAdapter._import_aiosqlite()
        required_tables = {
            "pipeline_contexts": {"correlation_id", "trace_id", "current_stage", "attempt", "data", "artifact_refs", "metadata", "created_at", "updated_at"},
            "pipeline_runs": {"correlation_id", "status", "reason", "started_at", "updated_at"},
            "dlq_messages": {"id", "queue_name", "correlation_id", "stage_name", "attempt", "error_category", "error_message", "context_snapshot", "created_at", "redriven_at"},
            "queue_messages": {"id", "queue_name", "correlation_id", "visible_at", "locked_until", "delivery_count", "created_at"},
            "runtime_events": {"id", "correlation_id", "event_type", "stage_name", "actor", "reason", "payload_json", "created_at"},
        }
        required_indexes = {
            "idx_dlq_queue",
            "idx_dlq_run",
            "idx_runs_status",
            "idx_queue_claim",
            "idx_runtime_events_corr",
        }
        issues: list[IntegrityIssue] = []

        async with aiosqlite.connect(self._db_path) as conn:
            for table_name, expected_columns in required_tables.items():
                cursor = await conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
                    (table_name,),
                )
                table_row = await cursor.fetchone()
                if table_row is None:
                    issues.append(
                        IntegrityIssue(
                            category="schema",
                            severity="error",
                            message=f"Missing required table: {table_name}",
                            recommended_action="Run the SQLite-backed runtime once or initialize the store schema.",
                        )
                    )
                    continue

                cursor = await conn.execute(f"PRAGMA table_info({table_name})")
                rows = await cursor.fetchall()
                actual_columns = {str(row[1]) for row in rows}
                missing_columns = sorted(expected_columns - actual_columns)
                if missing_columns:
                    issues.append(
                        IntegrityIssue(
                            category="schema",
                            severity="error",
                            message=f"Table {table_name} is missing columns: {', '.join(missing_columns)}",
                            recommended_action="Apply the latest SnapFlow schema migration or recreate the SQLite database.",
                        )
                    )

            cursor = await conn.execute("SELECT name FROM sqlite_master WHERE type = 'index'")
            indexes = {str(row[0]) for row in await cursor.fetchall()}
            for index_name in sorted(required_indexes - indexes):
                issues.append(
                    IntegrityIssue(
                        category="schema",
                        severity="warning",
                        message=f"Missing recommended index: {index_name}",
                        recommended_action="Reinitialize the SQLite store or create the missing index manually.",
                    )
                )

        return issues

    async def check_run_consistency(self, correlation_id: str | None = None) -> list[IntegrityIssue]:
        if not await self._has_required_tables({"pipeline_contexts", "pipeline_runs", "queue_messages", "dlq_messages"}):
            return []

        aiosqlite = SQLiteStoreAdapter._import_aiosqlite()
        issues: list[IntegrityIssue] = []
        where = "WHERE c.correlation_id = ?" if correlation_id is not None else ""
        run_where = "WHERE r.correlation_id = ?" if correlation_id is not None else ""
        queue_where = "WHERE q.correlation_id = ?" if correlation_id is not None else ""
        args = (correlation_id,) if correlation_id is not None else tuple()

        async with aiosqlite.connect(self._db_path) as conn:
            cursor = await conn.execute(
                f"""
                SELECT c.correlation_id
                FROM pipeline_contexts c
                LEFT JOIN pipeline_runs r ON r.correlation_id = c.correlation_id
                {where}
                AND r.correlation_id IS NULL
                """
                if correlation_id is not None
                else """
                SELECT c.correlation_id
                FROM pipeline_contexts c
                LEFT JOIN pipeline_runs r ON r.correlation_id = c.correlation_id
                WHERE r.correlation_id IS NULL
                """,
                args,
            )
            for row in await cursor.fetchall():
                issues.append(
                    IntegrityIssue(
                        category="run_consistency",
                        severity="error",
                        message="Context exists without a run record",
                        correlation_id=str(row[0]),
                        recommended_action="Run 'snapflow runs repair <correlation_id>' to recreate the run record.",
                    )
                )

            cursor = await conn.execute(
                f"""
                SELECT r.correlation_id, r.status
                FROM pipeline_runs r
                LEFT JOIN pipeline_contexts c ON c.correlation_id = r.correlation_id
                {run_where}
                AND c.correlation_id IS NULL
                """
                if correlation_id is not None
                else """
                SELECT r.correlation_id, r.status
                FROM pipeline_runs r
                LEFT JOIN pipeline_contexts c ON c.correlation_id = r.correlation_id
                WHERE c.correlation_id IS NULL
                """,
                args,
            )
            for row in await cursor.fetchall():
                issues.append(
                    IntegrityIssue(
                        category="run_consistency",
                        severity="error",
                        message=f"Run record exists without context (status={row[1]})",
                        correlation_id=str(row[0]),
                        recommended_action="Restore the missing context or mark the run failed if it is unrecoverable.",
                    )
                )

            cursor = await conn.execute(
                f"""
                SELECT r.correlation_id, c.current_stage
                FROM pipeline_runs r
                JOIN pipeline_contexts c ON c.correlation_id = r.correlation_id
                LEFT JOIN queue_messages q
                  ON q.correlation_id = r.correlation_id
                 AND q.queue_name = c.current_stage
                LEFT JOIN dlq_messages d
                  ON d.correlation_id = r.correlation_id
                 AND d.redriven_at IS NULL
                WHERE r.status = 'running'
                {"AND r.correlation_id = ?" if correlation_id is not None else ""}
                GROUP BY r.correlation_id, c.current_stage
                HAVING COUNT(q.id) = 0 AND COUNT(d.id) = 0
                """,
                args,
            )
            for row in await cursor.fetchall():
                issues.append(
                    IntegrityIssue(
                        category="run_consistency",
                        severity="warning",
                        message=f"Running run has no queued work for current stage '{row[1]}'",
                        correlation_id=str(row[0]),
                        recommended_action="Run 'snapflow runs repair <correlation_id>' to requeue the current stage.",
                    )
                )

            cursor = await conn.execute(
                f"""
                SELECT q.correlation_id, q.queue_name
                FROM queue_messages q
                LEFT JOIN pipeline_contexts c ON c.correlation_id = q.correlation_id
                {queue_where}
                AND c.correlation_id IS NULL
                """
                if correlation_id is not None
                else """
                SELECT q.correlation_id, q.queue_name
                FROM queue_messages q
                LEFT JOIN pipeline_contexts c ON c.correlation_id = q.correlation_id
                WHERE c.correlation_id IS NULL
                """,
                args,
            )
            for row in await cursor.fetchall():
                issues.append(
                    IntegrityIssue(
                        category="run_consistency",
                        severity="error",
                        message=f"Queue message in '{row[1]}' references missing context",
                        correlation_id=str(row[0]),
                        recommended_action="Purge the orphaned queue message or restore the missing context.",
                    )
                )

        return issues

    async def check_dlq_consistency(self, correlation_id: str | None = None) -> list[IntegrityIssue]:
        if not await self._has_required_tables({"pipeline_contexts", "pipeline_runs", "dlq_messages"}):
            return []

        aiosqlite = SQLiteStoreAdapter._import_aiosqlite()
        issues: list[IntegrityIssue] = []
        args = (correlation_id,) if correlation_id is not None else tuple()

        async with aiosqlite.connect(self._db_path) as conn:
            cursor = await conn.execute(
                """
                SELECT d.correlation_id, d.stage_name
                FROM dlq_messages d
                LEFT JOIN pipeline_contexts c ON c.correlation_id = d.correlation_id
                WHERE d.redriven_at IS NULL
                {extra}
                AND c.correlation_id IS NULL
                """.format(extra="AND d.correlation_id = ?" if correlation_id is not None else ""),
                args,
            )
            for row in await cursor.fetchall():
                issues.append(
                    IntegrityIssue(
                        category="dlq_consistency",
                        severity="error",
                        message=f"Pending DLQ entry for stage '{row[1]}' references missing context",
                        correlation_id=str(row[0]),
                        recommended_action="Restore the context or purge the DLQ entry if it is stale.",
                    )
                )

            cursor = await conn.execute(
                """
                SELECT d.correlation_id, d.stage_name
                FROM dlq_messages d
                LEFT JOIN pipeline_runs r ON r.correlation_id = d.correlation_id
                WHERE d.redriven_at IS NULL
                {extra}
                AND r.correlation_id IS NULL
                """.format(extra="AND d.correlation_id = ?" if correlation_id is not None else ""),
                args,
            )
            for row in await cursor.fetchall():
                issues.append(
                    IntegrityIssue(
                        category="dlq_consistency",
                        severity="warning",
                        message=f"Pending DLQ entry for stage '{row[1]}' has no run record",
                        correlation_id=str(row[0]),
                        recommended_action="Run 'snapflow runs repair <correlation_id>' before redriving the DLQ entry.",
                    )
                )

            cursor = await conn.execute(
                """
                SELECT r.correlation_id, c.current_stage
                FROM pipeline_runs r
                JOIN pipeline_contexts c ON c.correlation_id = r.correlation_id
                LEFT JOIN dlq_messages d
                  ON d.correlation_id = r.correlation_id
                 AND d.redriven_at IS NULL
                WHERE r.status = 'blocked'
                {extra}
                GROUP BY r.correlation_id, c.current_stage
                HAVING COUNT(d.id) = 0
                """.format(extra="AND r.correlation_id = ?" if correlation_id is not None else ""),
                args,
            )
            for row in await cursor.fetchall():
                issues.append(
                    IntegrityIssue(
                        category="dlq_consistency",
                        severity="warning",
                        message=f"Blocked run has no pending DLQ entry for current stage '{row[1]}'",
                        correlation_id=str(row[0]),
                        recommended_action="Inspect the run and either retry it or clear the blocked state.",
                    )
                )

        return issues

    @staticmethod
    def _resolve_db_path(store: StoreAdapter | None, queue: QueueAdapter | None) -> str | None:
        for candidate in (store, queue):
            db_path = getattr(candidate, "_db_path", None)
            if isinstance(db_path, str):
                return db_path
        return None

    @staticmethod
    def _has_blocking_schema_issues(issues: list[IntegrityIssue]) -> bool:
        return any(issue.category == "schema" and issue.severity == "error" for issue in issues)

    async def _has_required_tables(self, table_names: set[str]) -> bool:
        aiosqlite = SQLiteStoreAdapter._import_aiosqlite()
        async with aiosqlite.connect(self._db_path) as conn:
            cursor = await conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
            tables = {str(row[0]) for row in await cursor.fetchall()}
        return table_names.issubset(tables)