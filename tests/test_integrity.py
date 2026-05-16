from __future__ import annotations

from uuid import uuid4

import pytest

from snapflow.adapters.queues.sqlite import SQLiteQueueAdapter
from snapflow.adapters.stores.sqlite import SQLiteStoreAdapter
from snapflow.core.context import StateContext
from snapflow.core.records import DLQEntry, RunStatus
from snapflow.core.result import ErrorCategory
from snapflow.integrity import IntegrityChecker


@pytest.mark.asyncio
async def test_integrity_checker_reports_missing_schema_tables(tmp_path) -> None:
    db_path = tmp_path / "empty.sqlite3"
    checker = IntegrityChecker(db_path=str(db_path))

    issues = await checker.check_schema()

    messages = {issue.message for issue in issues}
    assert "Missing required table: pipeline_contexts" in messages
    assert "Missing required table: queue_messages" in messages
    assert any(issue.category == "schema" and issue.severity == "error" for issue in issues)


@pytest.mark.asyncio
async def test_integrity_checker_reports_orphaned_context_and_queue_message(tmp_path) -> None:
    db_path = tmp_path / "consistency.sqlite3"
    store = SQLiteStoreAdapter(str(db_path))
    queue = SQLiteQueueAdapter(str(db_path))

    ctx = StateContext(current_stage="ingest", data={"value": 1})
    await store.save_context(ctx)
    await queue.put("score", "ghost-run")

    checker = IntegrityChecker(store=store, queue=queue)
    issues = await checker.run_all()

    assert any(
        issue.correlation_id == ctx.correlation_id and issue.message == "Context exists without a run record"
        for issue in issues
    )
    assert any(
        issue.correlation_id == "ghost-run" and "references missing context" in issue.message
        for issue in issues
    )


@pytest.mark.asyncio
async def test_integrity_checker_reports_blocked_run_without_pending_dlq(tmp_path) -> None:
    db_path = tmp_path / "blocked.sqlite3"
    store = SQLiteStoreAdapter(str(db_path))
    queue = SQLiteQueueAdapter(str(db_path))

    ctx = StateContext(current_stage="review", data={"value": 2})
    await store.save_context(ctx)
    await store.create_run(ctx.correlation_id, metadata={})
    await store.set_run_status(ctx.correlation_id, RunStatus.BLOCKED, reason="blocked")

    checker = IntegrityChecker(store=store, queue=queue)
    issues = await checker.check_dlq_consistency()

    assert any(
        issue.correlation_id == ctx.correlation_id and "Blocked run has no pending DLQ entry" in issue.message
        for issue in issues
    )


@pytest.mark.asyncio
async def test_integrity_checker_reports_pending_dlq_without_run_record(tmp_path) -> None:
    db_path = tmp_path / "dlq.sqlite3"
    store = SQLiteStoreAdapter(str(db_path))
    queue = SQLiteQueueAdapter(str(db_path))
    ctx = StateContext(current_stage="publish", data={"value": 3})
    await store.save_context(ctx)
    entry = DLQEntry(
        id=str(uuid4()),
        queue_name="global_dlq",
        correlation_id=ctx.correlation_id,
        stage_name="publish",
        attempt=1,
        error_category=ErrorCategory.UNKNOWN,
        error_message="failed",
        context_snapshot=ctx,
    )
    await store.record_dlq(entry)

    checker = IntegrityChecker(store=store, queue=queue)
    issues = await checker.check_dlq_consistency()

    assert any(
        issue.correlation_id == ctx.correlation_id and "has no run record" in issue.message
        for issue in issues
    )