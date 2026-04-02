from __future__ import annotations

import asyncio
from uuid import uuid4

import pytest
from pydantic import BaseModel

from snapflow.adapters.queues.sqlite import SQLiteQueueAdapter
from snapflow.adapters.stores.sqlite import SQLiteStoreAdapter
from snapflow.core.context import StateContext
from snapflow.core.records import DLQEntry, RunStatus
from snapflow.core.result import ErrorCategory


class DemoData(BaseModel):
    value: int


@pytest.mark.asyncio
async def test_sqlite_queue_claim_ack_nack(tmp_path) -> None:
    db_path = tmp_path / "queue.sqlite3"
    queue = SQLiteQueueAdapter(str(db_path))

    await queue.put("ingest", "corr-1")
    await queue.put("ingest", "corr-2")

    claimed_one = await queue.claim("ingest", visibility_timeout_ms=1000)
    assert claimed_one is not None
    corr1, claim1 = claimed_one
    assert corr1 == "corr-1"

    await queue.nack(claim1)
    claimed_again = await queue.claim("ingest", visibility_timeout_ms=1000)
    assert claimed_again is not None
    await queue.ack(claimed_again[1])

    claimed_two = await queue.claim("ingest", visibility_timeout_ms=1000)
    assert claimed_two is not None
    await queue.ack(claimed_two[1])

    delivered = {claimed_again[0], claimed_two[0]}
    assert delivered == {"corr-1", "corr-2"}

    assert await queue.depth("ingest") == 0


@pytest.mark.asyncio
async def test_sqlite_queue_redelivery_after_visibility_timeout(tmp_path) -> None:
    db_path = tmp_path / "queue-timeout.sqlite3"
    queue = SQLiteQueueAdapter(str(db_path))
    await queue.put("ingest", "corr-timeout")

    first = await queue.claim("ingest", visibility_timeout_ms=50)
    assert first is not None

    second_immediate = await queue.claim("ingest", visibility_timeout_ms=50)
    assert second_immediate is None

    await asyncio.sleep(0.06)
    second = await queue.claim("ingest", visibility_timeout_ms=50)
    assert second is not None
    assert second[0] == "corr-timeout"


@pytest.mark.asyncio
async def test_sqlite_store_context_runs_and_dlq(tmp_path) -> None:
    db_path = tmp_path / "store.sqlite3"
    store = SQLiteStoreAdapter(str(db_path))

    ctx = StateContext[DemoData](current_stage="ingest", data=DemoData(value=1), metadata={"source": "test"})
    await store.save_context(ctx)
    loaded = await store.load_context(ctx.correlation_id)

    assert loaded is not None
    assert loaded.data["value"] == 1

    await store.create_run(ctx.correlation_id, metadata={})
    await store.set_run_status(ctx.correlation_id, RunStatus.COMPLETED, reason="done")
    run = await store.get_run(ctx.correlation_id)

    assert run is not None
    assert run.status == RunStatus.COMPLETED
    assert run.reason == "done"

    entry_id = str(uuid4())
    entry = DLQEntry(
        id=entry_id,
        queue_name="global_dlq",
        correlation_id=ctx.correlation_id,
        stage_name="ingest",
        attempt=1,
        error_category=ErrorCategory.BUSINESS_RULE,
        error_message="blocked",
        context_snapshot=loaded,
    )
    await store.record_dlq(entry)
    entries = await store.list_dlq("global_dlq", limit=10, offset=0)

    assert len(entries) == 1
    assert entries[0].id == entry_id
    assert entries[0].error_category == ErrorCategory.BUSINESS_RULE

    await store.mark_redriven(entry_id)
    redriven = await store.list_dlq("global_dlq", limit=10, offset=0)
    assert redriven[0].redriven_at is not None
