from __future__ import annotations

from typing import TypeAlias

from pydantic import BaseModel, ConfigDict, Field, model_validator

from ..gates.passthrough import PassthroughGate
from ..interfaces.executor import Executor
from ..interfaces.gate import Gate
from ..interfaces.queue import QueueAdapter
from ..interfaces.store import StoreAdapter

Edge: TypeAlias = tuple[str, str]


class StageNode(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    id: str
    executor: type[Executor]
    gate: Gate = Field(default_factory=PassthroughGate)
    concurrency: int | None = None
    dlq: str | None = None
    timeout_ms: int | None = None


class Topology(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    stages: list[StageNode]
    edges: list[Edge] = Field(default_factory=list)
    default_dlq: str = "global_dlq"
    queue_backend: QueueAdapter
    store_backend: StoreAdapter

    @model_validator(mode="after")
    def validate_topology(self) -> "Topology":
        if not self.stages:
            raise ValueError("Topology must declare at least one stage")

        stage_ids = [stage.id for stage in self.stages]
        if len(set(stage_ids)) != len(stage_ids):
            raise ValueError("Stage ids must be unique")

        if not self.default_dlq:
            raise ValueError("default_dlq must be a non-empty string")

        known = set(stage_ids)
        for source, target in self.edges:
            if source not in known:
                raise ValueError(f"Unknown edge source stage: {source}")
            if target not in known:
                raise ValueError(f"Unknown edge target stage: {target}")

        return self
