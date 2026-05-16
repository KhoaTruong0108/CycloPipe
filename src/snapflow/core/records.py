from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field

from .context import StateContext
from .result import ErrorCategory


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class RunStatus(str, Enum):
    RUNNING = "running"
    COMPLETED = "completed"
    BLOCKED = "blocked"
    ERROR = "error"


class RunRecord(BaseModel):
    model_config = ConfigDict(frozen=True)

    correlation_id: str
    status: RunStatus
    reason: str = ""
    started_at: datetime = Field(default_factory=_utcnow)
    updated_at: datetime = Field(default_factory=_utcnow)


class DLQEntry(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: str
    queue_name: str
    correlation_id: str
    stage_name: str
    attempt: int
    error_category: ErrorCategory
    error_message: str
    context_snapshot: StateContext
    created_at: datetime = Field(default_factory=_utcnow)
    redriven_at: datetime | None = None


class RuntimeEvent(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: str
    correlation_id: str
    event_type: str
    stage_name: str | None = None
    actor: str = "system"
    reason: str = ""
    payload: dict[str, object] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=_utcnow)
