from __future__ import annotations

from pipeline.types import StageResult


def test_stage_result_ok() -> None:
    result = StageResult.ok({"score": 0.9}, duration_ms=12.5)
    assert result.success is True
    assert result.output == {"score": 0.9}
    assert result.error is None
    assert result.duration_ms == 12.5


def test_stage_result_fail() -> None:
    result = StageResult.fail("boom", error_type="ValueError", duration_ms=7.0)
    assert result.success is False
    assert result.output is None
    assert result.error == "boom"
    assert result.error_type == "ValueError"