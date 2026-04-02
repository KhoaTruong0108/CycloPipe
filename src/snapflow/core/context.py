from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Generic, TypeVar
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field

T = TypeVar("T")


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class ArtifactRef(BaseModel):
    model_config = ConfigDict(frozen=True)

    uri: str
    name: str
    content_type: str
    size_bytes: int
    stage_name: str


class StateContext(BaseModel, Generic[T]):
    model_config = ConfigDict(validate_assignment=True)

    correlation_id: str = Field(default_factory=lambda: str(uuid4()))
    trace_id: str = Field(default_factory=lambda: str(uuid4()))
    current_stage: str
    attempt: int = 0
    data: T
    artifact_refs: list[ArtifactRef] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=_utcnow)
    updated_at: datetime = Field(default_factory=_utcnow)
