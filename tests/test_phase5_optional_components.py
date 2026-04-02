from __future__ import annotations

import importlib.util

import pytest

from snapflow.adapters.artifacts.local import LocalArtifactRegistry
from snapflow.adapters.queues.redis import RedisQueueAdapter
from snapflow.adapters.stores.postgres import PostgresStoreAdapter
from snapflow.tui import create_tui_app


@pytest.mark.asyncio
async def test_local_artifact_registry_roundtrip(tmp_path) -> None:
    registry = LocalArtifactRegistry(str(tmp_path / "artifacts"))
    ref = await registry.save(
        data=b"hello",
        name="greeting.txt",
        content_type="text/plain",
        correlation_id="corr-1",
        stage_name="tailoring",
    )

    loaded = await registry.load(ref.uri)
    assert loaded == b"hello"

    await registry.delete(ref.uri)


@pytest.mark.skipif(importlib.util.find_spec("redis") is not None, reason="redis is installed")
def test_redis_adapter_lazy_import_error_when_missing() -> None:
    with pytest.raises(RuntimeError, match="redis package is required"):
        RedisQueueAdapter(url="redis://localhost:6379/0")


@pytest.mark.skipif(importlib.util.find_spec("asyncpg") is not None, reason="asyncpg is installed")
def test_postgres_adapter_lazy_import_error_when_missing() -> None:
    with pytest.raises(RuntimeError, match="asyncpg package is required"):
        PostgresStoreAdapter(dsn="postgresql://localhost:5432/snapflow")


@pytest.mark.skipif(importlib.util.find_spec("textual") is not None, reason="textual is installed")
def test_tui_lazy_import_error_when_missing() -> None:
    with pytest.raises(RuntimeError, match="textual package is required"):
        create_tui_app()
