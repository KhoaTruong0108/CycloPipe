from __future__ import annotations

from uuid import uuid4

import pytest

from snapflow import InMemoryQueueAdapter, InMemoryStoreAdapter, RuntimeController
from snapflow.core.context import StateContext
from snapflow.core.records import DLQEntry, RunStatus
from snapflow.core.result import ErrorCategory


@pytest.mark.asyncio
async def test_restart_from_stage_updates_context_queue_and_event() -> None:
    store = InMemoryStoreAdapter()
    queue = InMemoryQueueAdapter()
    controller = RuntimeController(store=store, queue=queue, stage_ids=["ingest", "score"], actor="test")
    ctx = StateContext(current_stage="ingest", attempt=3, data={"value": 1}, metadata={"source": "test"})

    await store.save_context(ctx)
    await store.create_run(ctx.correlation_id, metadata=ctx.metadata)
    await store.set_run_status(ctx.correlation_id, RunStatus.BLOCKED, reason="blocked")
    await store.record_dlq(
        DLQEntry(
            id=str(uuid4()),
            queue_name="global_dlq",
            correlation_id=ctx.correlation_id,
            stage_name="ingest",
            attempt=ctx.attempt,
            error_category=ErrorCategory.BUSINESS_RULE,
            error_message="blocked",
            context_snapshot=ctx,
        )
    )

    await controller.restart_from_stage(
        ctx.correlation_id,
        "score",
        reset_attempt=True,
        clear_pending_dlq=True,
        reason="operator restart",
    )

    updated = await store.load_context(ctx.correlation_id)
    run = await store.get_run(ctx.correlation_id)
    events = await store.list_runtime_events(ctx.correlation_id, limit=10, offset=0)

    assert updated is not None
    assert updated.current_stage == "score"
    assert updated.attempt == 0
    assert run is not None
    assert run.status == RunStatus.RUNNING
    assert await queue.depth("score") == 1
    assert await store.list_dlq("global_dlq", limit=10, offset=0) == []
    assert events[0].event_type == "restart_from_stage"
    assert events[0].payload["cleared_dlq_count"] == 1


@pytest.mark.asyncio
async def test_redrive_dlq_entry_restores_context_from_snapshot() -> None:
    store = InMemoryStoreAdapter()
    queue = InMemoryQueueAdapter()
    controller = RuntimeController(store=store, queue=queue, stage_ids=["ingest"], actor="test")
    snapshot = StateContext(current_stage="ingest", attempt=2, data={"value": 2}, metadata={"seed": True})
    entry = DLQEntry(
        id=str(uuid4()),
        queue_name="global_dlq",
        correlation_id=snapshot.correlation_id,
        stage_name="ingest",
        attempt=2,
        error_category=ErrorCategory.UNKNOWN,
        error_message="boom",
        context_snapshot=snapshot,
    )

    await store.record_dlq(entry)
    await controller.redrive_dlq_entry(entry.id, reason="operator redrive")

    restored = await store.load_context(snapshot.correlation_id)
    run = await store.get_run(snapshot.correlation_id)
    events = await store.list_runtime_events(snapshot.correlation_id, limit=10, offset=0)

    assert restored is not None
    assert restored.current_stage == "ingest"
    assert restored.attempt == 0
    assert run is not None
    assert run.status == RunStatus.RUNNING
    assert await queue.depth("ingest") == 1
    assert await store.list_dlq("global_dlq", limit=10, offset=0) == []
    assert events[0].event_type == "redrive_dlq_entry"
    assert events[0].payload["dlq_entry_id"] == entry.id


@pytest.mark.asyncio
async def test_repair_run_state_creates_missing_run_and_requeues() -> None:
    store = InMemoryStoreAdapter()
    queue = InMemoryQueueAdapter()
    controller = RuntimeController(store=store, queue=queue, stage_ids=["packaging"], actor="test")
    ctx = StateContext(current_stage="packaging", data={"artifact": "x"}, metadata={"source": "repair"})

    await store.save_context(ctx)

    result = await controller.repair_run_state(ctx.correlation_id, reason="repair inconsistent state")
    run = await store.get_run(ctx.correlation_id)
    events = await store.list_runtime_events(ctx.correlation_id, limit=10, offset=0)

    assert result["status"] == "repaired"
    assert result["actions"] == ["created_run_record", "requeued_current_stage"]
    assert run is not None
    assert run.status == RunStatus.RUNNING
    assert await queue.depth("packaging") == 1
    assert events[0].event_type == "repair_run_state"