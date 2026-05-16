from __future__ import annotations

from typing import Any

import pytest

from snapflow.core.context import StateContext
from snapflow.core.records import DLQEntry, RunRecord, RunStatus, RuntimeEvent
from snapflow.core.result import StageResult
from snapflow.core.topology import StageNode, Topology
from snapflow.interfaces.executor import Executor
from snapflow.interfaces.queue import QueueAdapter
from snapflow.interfaces.store import StoreAdapter


class StubExecutor(Executor[dict[str, Any]]):
    async def execute(self, ctx: StateContext[dict[str, Any]]) -> StageResult[dict[str, Any]]:
        return StageResult.ok(ctx.data)


class StubQueue(QueueAdapter):
    async def put(self, queue_name: str, correlation_id: str) -> None:
        return None

    async def claim(self, queue_name: str, visibility_timeout_ms: int = 30_000) -> tuple[str, str] | None:
        return None

    async def ack(self, claim_id: str) -> None:
        return None

    async def nack(self, claim_id: str) -> None:
        return None

    async def depth(self, queue_name: str) -> int:
        return 0

    async def close(self) -> None:
        return None


class StubStore(StoreAdapter):
    async def save_context(self, ctx: StateContext[Any]) -> None:
        return None

    async def load_context(self, correlation_id: str) -> StateContext[Any] | None:
        return None

    async def create_run(self, correlation_id: str, metadata: dict[str, Any]) -> None:
        return None

    async def set_run_status(self, correlation_id: str, status: RunStatus, reason: str = "") -> None:
        return None

    async def get_run(self, correlation_id: str) -> RunRecord | None:
        return None

    async def list_runs(self, status: RunStatus | None, limit: int, offset: int) -> list[RunRecord]:
        return []

    async def record_dlq(self, entry: DLQEntry) -> None:
        return None

    async def list_dlq(self, queue_name: str, limit: int, offset: int) -> list[DLQEntry]:
        return []

    async def get_dlq_entry(self, dlq_entry_id: str) -> DLQEntry | None:
        return None

    async def mark_redriven(self, dlq_entry_id: str) -> None:
        return None

    async def clear_dlq_for_run(self, correlation_id: str) -> int:
        return 0

    async def record_runtime_event(self, event: RuntimeEvent) -> None:
        return None

    async def list_runtime_events(self, correlation_id: str, limit: int, offset: int) -> list[RuntimeEvent]:
        return []


def _topology(stage_ids: list[str], edges: list[tuple[str, str]] | None = None) -> Topology:
    nodes = [StageNode(id=stage_id, executor=StubExecutor) for stage_id in stage_ids]
    return Topology(
        stages=nodes,
        edges=edges or [],
        queue_backend=StubQueue(),
        store_backend=StubStore(),
    )


def test_topology_validates_unique_stage_ids() -> None:
    with pytest.raises(ValueError, match="unique"):
        _topology(["ingest", "ingest"])


def test_topology_validates_edge_endpoints() -> None:
    with pytest.raises(ValueError, match="Unknown edge target stage"):
        _topology(["ingest"], edges=[("ingest", "publish")])


def test_topology_accepts_valid_edge() -> None:
    topology = _topology(["ingest", "publish"], edges=[("ingest", "publish")])
    assert len(topology.stages) == 2
