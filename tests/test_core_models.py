from __future__ import annotations

from typing import Any

from pydantic import BaseModel

from snapflow.core.context import ArtifactRef, StateContext
from snapflow.core.result import ErrorCategory, StageResult


class DemoData(BaseModel):
    value: int = 0


def test_stage_result_ok_factory() -> None:
    payload = DemoData(value=42)
    result = StageResult.ok(payload, duration_ms=12.5)

    assert result.success is True
    assert result.data == payload
    assert result.error is None
    assert result.error_type is None
    assert result.duration_ms == 12.5


def test_stage_result_fail_factory_enum() -> None:
    result: StageResult[Any] = StageResult.fail(
        "bad input",
        error_type=ErrorCategory.VALIDATION,
        duration_ms=3.1,
    )

    assert result.success is False
    assert result.data is None
    assert result.error == "bad input"
    assert result.error_type == ErrorCategory.VALIDATION.value
    assert result.duration_ms == 3.1


def test_state_context_defaults_and_artifacts() -> None:
    artifact = ArtifactRef(
        uri="s3://bucket/item.json",
        name="item",
        content_type="application/json",
        size_bytes=10,
        stage_name="ingest",
    )

    ctx = StateContext[DemoData](
        current_stage="ingest",
        data=DemoData(value=1),
        artifact_refs=[artifact],
        metadata={"source": "test"},
    )

    assert ctx.correlation_id
    assert ctx.trace_id
    assert ctx.attempt == 0
    assert ctx.current_stage == "ingest"
    assert ctx.data.value == 1
    assert ctx.artifact_refs[0].stage_name == "ingest"
    assert ctx.metadata["source"] == "test"
    assert ctx.updated_at >= ctx.created_at
