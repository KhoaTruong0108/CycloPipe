from __future__ import annotations

import sqlite3

import pytest

from snapflow.adapters.stores.sqlite import SQLiteStoreAdapter
from snapflow.tui.models.monitor_filter import MonitorFilter
from snapflow.tui.providers.sqlite_stage_monitor import SQLiteStageMonitorProvider


def _bootstrap_schema(db_path: str, id_column: str) -> None:
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            """
            CREATE TABLE pipeline_contexts (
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
        conn.execute(
            f"""
            CREATE TABLE pipeline_runs (
                {id_column} TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                reason TEXT NOT NULL DEFAULT '',
                started_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE dlq_messages (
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
        conn.commit()
    finally:
        conn.close()


def _seed_data(db_path: str, id_column: str) -> None:
    conn = sqlite3.connect(db_path)
    try:
        run_id = "run-1"
        conn.execute(
            f"INSERT INTO pipeline_runs ({id_column}, status, reason, started_at, updated_at) VALUES (?, ?, ?, ?, ?)",
            (run_id, "running", "", "2026-04-02T00:00:00+00:00", "2026-04-02T00:01:00+00:00"),
        )
        conn.execute(
            """
            INSERT INTO pipeline_contexts (
                correlation_id, trace_id, current_stage, attempt, data, artifact_refs, metadata, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                "trace-1",
                "scoring",
                2,
                '{"score": 6}',
                '[]',
                '{}',
                "2026-04-02T00:00:00+00:00",
                "2026-04-02T00:01:00+00:00",
            ),
        )

        conn.execute(
            f"UPDATE pipeline_runs SET status = 'blocked', reason = 'manual review' WHERE {id_column} = ?",
            (run_id,),
        )
        conn.execute(
            """
            INSERT INTO dlq_messages (
                id, queue_name, correlation_id, stage_name, attempt,
                error_category, error_message, context_snapshot, created_at, redriven_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "dlq-1",
                "global_dlq",
                run_id,
                "scoring",
                2,
                "business_rule",
                "needs review",
                '{"correlation_id":"run-1","trace_id":"trace-1","current_stage":"scoring","attempt":2,"data":{"score":6},"artifact_refs":[],"metadata":{},"created_at":"2026-04-02T00:00:00+00:00","updated_at":"2026-04-02T00:01:00+00:00"}',
                "2026-04-02T00:02:00+00:00",
                None,
            ),
        )
        conn.commit()
    finally:
        conn.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("id_column", ["correlation_id", "run_id"])
async def test_stage_monitor_provider_lists_rows_for_schema_variants(tmp_path, id_column: str) -> None:
    db_path = str(tmp_path / f"provider-{id_column}.sqlite3")
    _bootstrap_schema(db_path, id_column=id_column)
    _seed_data(db_path, id_column=id_column)

    store = SQLiteStoreAdapter(db_path)
    provider = SQLiteStageMonitorProvider(store)

    names = await provider.list_stage_names()
    assert "scoring" in names

    in_rows = await provider.list_rows(MonitorFilter(stage_name="scoring", state="in_process"))
    assert len(in_rows) == 0

    blocked_rows = await provider.list_rows(MonitorFilter(stage_name="scoring", state="blocked"))
    assert len(blocked_rows) == 1
    assert blocked_rows[0].id == "run-1"
    assert blocked_rows[0].status == "blocked"
    assert blocked_rows[0].attempt == 2
    assert blocked_rows[0].artifact == "-"

    details = await provider.get_details("run-1")
    assert details is not None
    assert details["run"]["status"] == "blocked"
    assert details["context"]["current_stage"] == "scoring"


@pytest.mark.asyncio
async def test_stage_monitor_provider_redrive_uses_runtime_controller(tmp_path) -> None:
    db_path = str(tmp_path / "provider-redrive.sqlite3")
    _bootstrap_schema(db_path, id_column="correlation_id")
    _seed_data(db_path, id_column="correlation_id")

    store = SQLiteStoreAdapter(db_path)
    provider = SQLiteStageMonitorProvider(store)

    await provider.invoke_action("run-1", "redrive")

    details = await provider.get_details("run-1")
    assert details is not None
    assert details["run"]["status"] == "running"
    assert details["context"]["attempt"] == 0
    assert details["dlq"] == []
