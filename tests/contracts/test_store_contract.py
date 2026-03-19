from __future__ import annotations

import pytest

from pipeline.store import InMemoryStore, SqliteStore
from pipeline.types import GateResult, RunStatus, StageResult


@pytest.mark.asyncio
@pytest.mark.parametrize("store_factory", [InMemoryStore])
async def test_store_save_is_idempotent(store_factory) -> None:
    store = store_factory()
    result = StageResult.ok({"value": 1})

    await store.save("run-1", "stage-a", 1, {"value": 0}, result)
    await store.save("run-1", "stage-a", 1, {"value": 0}, result)
    await store.set_status("run-1", RunStatus.RUNNING)

    record = await store.get_status("run-1")
    assert record is not None
    assert record.stage_count == 1


@pytest.mark.asyncio
async def test_sqlite_store_contract(temp_sqlite_path: str) -> None:
    store = SqliteStore(temp_sqlite_path)
    result = StageResult.ok({"value": 2})

    await store.save("run-2", "stage-a", 1, {"value": 1}, result)
    await store.save_gate("run-2", "stage-a", 1, GateResult.passing())
    await store.set_status("run-2", RunStatus.COMPLETED)

    loaded = await store.load("run-2", "stage-a")
    record = await store.get_status("run-2")

    assert loaded is not None
    assert loaded.output == {"value": 2}
    assert record is not None
    assert record.status == RunStatus.COMPLETED
    assert record.stage_count == 1