from __future__ import annotations

import asyncio
from pathlib import Path

import pytest


@pytest.fixture
def event_loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest.fixture
def temp_sqlite_path(tmp_path: Path) -> str:
    return str(tmp_path / "pipeline.db")