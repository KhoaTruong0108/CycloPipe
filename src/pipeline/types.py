from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any
from uuid import uuid4

import pydantic


class GateDecision(Enum):
    PASS = "pass"
    BLOCK = "block"
    LOOP = "loop"


class RunStatus(Enum):
    RUNNING = "running"
    COMPLETED = "completed"
    BLOCKED = "blocked"
    ERROR = "error"


class Message(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(frozen=True)

    run_id: str
    payload: Any
    metadata: dict[str, Any] = pydantic.Field(default_factory=dict)
    attempt: int = 1
    origin: str = ""
    created_at: datetime = pydantic.Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    trace_id: str = pydantic.Field(default_factory=lambda: str(uuid4()))

    def next(self, payload: Any, *, origin: str) -> Message:
        return self.model_copy(
            update={
                "payload": payload,
                "origin": origin,
                "attempt": 1,
                "created_at": datetime.now(timezone.utc),
            }
        )

    def looped(self, payload: Any, *, origin: str) -> Message:
        return self.model_copy(
            update={
                "payload": payload,
                "origin": origin,
                "attempt": self.attempt + 1,
                "created_at": datetime.now(timezone.utc),
            }
        )


class StageResult(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(frozen=True)

    success: bool
    output: Any
    error: str | None = None
    error_type: str | None = None
    duration_ms: float = 0.0

    @classmethod
    def ok(cls, output: Any, duration_ms: float = 0.0) -> StageResult:
        return cls(success=True, output=output, duration_ms=duration_ms)

    @classmethod
    def fail(
        cls,
        error: str,
        error_type: str = "",
        duration_ms: float = 0.0,
    ) -> StageResult:
        return cls(
            success=False,
            output=None,
            error=error,
            error_type=error_type or "",
            duration_ms=duration_ms,
        )


class GateResult(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(frozen=True)

    decision: GateDecision
    loop_target: str | None = None
    reason: str = ""

    @classmethod
    def passing(cls) -> GateResult:
        return cls(decision=GateDecision.PASS)

    @classmethod
    def blocking(cls, reason: str) -> GateResult:
        return cls(decision=GateDecision.BLOCK, reason=reason)

    @classmethod
    def looping(cls, target: str, reason: str = "") -> GateResult:
        return cls(decision=GateDecision.LOOP, loop_target=target, reason=reason)

    @pydantic.model_validator(mode="after")
    def _loop_requires_target(self) -> GateResult:
        if self.decision == GateDecision.LOOP and not self.loop_target:
            raise ValueError("loop_target is required when decision is LOOP")
        return self


class RunRecord(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(frozen=True)

    run_id: str
    status: RunStatus
    reason: str = ""
    started_at: datetime
    updated_at: datetime
    stage_count: int = 0


class PipelineContext(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(frozen=True)

    run_id: str
    started_at: datetime = pydantic.Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )