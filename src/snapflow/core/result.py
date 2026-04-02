from __future__ import annotations

from enum import Enum
from typing import Generic, TypeVar

from pydantic import BaseModel, ConfigDict

T = TypeVar("T")


class ErrorCategory(str, Enum):
    VALIDATION = "validation"
    BUSINESS_RULE = "business_rule"
    INFRASTRUCTURE = "infrastructure"
    TIMEOUT = "timeout"
    MAX_ATTEMPTS = "max_attempts"
    UNKNOWN = "unknown"


class BlockedError(Exception):
    def __init__(self, reason: str, category: ErrorCategory = ErrorCategory.BUSINESS_RULE) -> None:
        super().__init__(reason)
        self.reason = reason
        self.category = category


class StageResult(BaseModel, Generic[T]):
    model_config = ConfigDict(frozen=True)

    success: bool
    data: T | None = None
    error: str | None = None
    error_type: str | None = None
    duration_ms: float = 0.0

    @classmethod
    def ok(cls, data: T, duration_ms: float = 0.0) -> "StageResult[T]":
        return cls(success=True, data=data, duration_ms=duration_ms)

    @classmethod
    def fail(
        cls,
        error: str,
        error_type: str | ErrorCategory = ErrorCategory.UNKNOWN,
        duration_ms: float = 0.0,
    ) -> "StageResult[T]":
        resolved_error_type = error_type.value if isinstance(error_type, ErrorCategory) else error_type
        return cls(
            success=False,
            error=error,
            error_type=resolved_error_type,
            duration_ms=duration_ms,
        )
