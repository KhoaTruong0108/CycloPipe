from __future__ import annotations

import importlib.util
from pathlib import Path
from typing import Any

import pytest


def _load_demo_module():
    module_path = Path(__file__).resolve().parents[1] / "example" / "demo_whole_flow.py"
    spec = importlib.util.spec_from_file_location("demo_whole_flow", module_path)
    if spec is None or spec.loader is None:
        raise RuntimeError("Failed to load demo_whole_flow module")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


demo_whole_flow = _load_demo_module()
DEFAULT_APPROVED_ID = demo_whole_flow.DEFAULT_APPROVED_ID
DEFAULT_REVIEW_ID = demo_whole_flow.DEFAULT_REVIEW_ID
DemoWholeFlowService = demo_whole_flow.DemoWholeFlowService
build_whole_flow_tui_app = demo_whole_flow.build_whole_flow_tui_app
whole_flow_tui_content = demo_whole_flow.whole_flow_tui_content


@pytest.mark.asyncio
async def test_demo_whole_flow_service_redrive_and_restart(tmp_path) -> None:
    service = DemoWholeFlowService(tmp_path / "whole-flow.sqlite3", reset_db=True)

    try:
        await service.start()
        await service.ensure_seeded_demo_runs()

        assert await service.wait_for_terminal_status(DEFAULT_APPROVED_ID) == "completed"
        assert await service.wait_for_terminal_status(DEFAULT_REVIEW_ID) == "blocked"

        await service.approve_run(DEFAULT_REVIEW_ID, note="approved in test")
        await service.redrive_run(DEFAULT_REVIEW_ID, reason="redrive in test")
        assert await service.wait_for_terminal_status(DEFAULT_REVIEW_ID) == "completed"

        await service.restart_from_review(DEFAULT_APPROVED_ID, reason="restart in test")
        assert await service.wait_for_terminal_status(DEFAULT_APPROVED_ID) == "completed"

        review_snapshot = await service.get_snapshot(DEFAULT_REVIEW_ID)
        approved_events = await service.list_events(DEFAULT_APPROVED_ID)
        review_events = await service.list_events(DEFAULT_REVIEW_ID)
        issues = await service.check_integrity()

        assert review_snapshot["data"]["approved"] is True
        assert any(event.event_type == "restart_from_stage" for event in approved_events)
        assert any(event.event_type == "redrive_dlq_entry" for event in review_events)
        assert issues == []
    finally:
        await service.stop()


def test_build_whole_flow_tui_app(tmp_path) -> None:
    service = DemoWholeFlowService(tmp_path / "whole-flow-tui.sqlite3", reset_db=True)
    app = build_whole_flow_tui_app(service)

    assert app.TITLE == "SnapFlow Whole Flow Demo"


class _FakeEvent:
    def __init__(self, event_type: str, payload: dict[str, Any] | None = None) -> None:
        self.event_type = event_type
        self.payload = payload or {}

    def model_dump(self, mode: str = "python") -> dict[str, Any]:
        _ = mode
        return {
            "event_type": self.event_type,
            "payload": self.payload,
        }


class _FakeWholeFlowService:
    def __init__(self) -> None:
        self.rows = [
            {
                "correlation_id": "run-1",
                "status": "blocked",
                "reason": "manual approval required",
                "current_stage": "review",
                "attempt": 1,
                "approved": False,
                "review_state": "needs_manual_approval",
                "updated_at": "2026-05-16T10:00:00Z",
            },
            {
                "correlation_id": "run-2",
                "status": "completed",
                "reason": "",
                "current_stage": "finalize",
                "attempt": 1,
                "approved": True,
                "review_state": "approved",
                "updated_at": "2026-05-16T10:00:01Z",
            },
        ]
        self.approved_calls: list[tuple[str, str]] = []

    async def list_rows(self) -> list[dict[str, Any]]:
        return list(self.rows)

    async def get_snapshot(self, correlation_id: str, *, label: str | None = None) -> dict[str, Any]:
        _ = label
        row = next(row for row in self.rows if row["correlation_id"] == correlation_id)
        return {
            "correlation_id": correlation_id,
            "status": row["status"],
            "current_stage": row["current_stage"],
            "data": {"approved": row["approved"]},
        }

    async def list_events(self, correlation_id: str) -> list[_FakeEvent]:
        return [_FakeEvent("demo_event", {"correlation_id": correlation_id})]

    async def approve_run(self, correlation_id: str, *, note: str = "") -> None:
        self.approved_calls.append((correlation_id, note))

    async def seed_text(self, *, text: str, approved: bool, labels: list[str] | None = None, correlation_id: str | None = None) -> Any:
        raise AssertionError("seed_text should not be called in this test")

    async def redrive_run(self, correlation_id: str, *, reason: str = "") -> None:
        raise AssertionError("redrive_run should not be called in this test")

    async def restart_from_review(self, correlation_id: str, *, reason: str = "") -> None:
        raise AssertionError("restart_from_review should not be called in this test")

    async def check_integrity(self) -> list[Any]:
        return []


@pytest.mark.asyncio
async def test_whole_flow_demo_preserves_selection_and_approve_uses_selected_row() -> None:
    try:
        from textual.app import App
        from textual.widgets import Button, DataTable
    except ImportError as exc:  # pragma: no cover - optional dependency guard
        pytest.skip(f"textual not installed: {exc}")

    service = _FakeWholeFlowService()
    widget = whole_flow_tui_content(service)

    class TestApp(App[None]):
        def compose(self):
            yield widget

    app = TestApp()

    async with app.run_test() as pilot:
        await pilot.pause()
        table = app.query_one("#demo-runs-table", DataTable)

        table.move_cursor(row=0, animate=False, scroll=False)
        await pilot.pause()

        service.rows = [
            {
                "correlation_id": "run-2",
                "status": "completed",
                "reason": "",
                "current_stage": "finalize",
                "attempt": 1,
                "approved": True,
                "review_state": "approved",
                "updated_at": "2026-05-16T10:00:02Z",
            },
            {
                "correlation_id": "run-1",
                "status": "blocked",
                "reason": "manual approval required",
                "current_stage": "review",
                "attempt": 2,
                "approved": False,
                "review_state": "needs_manual_approval",
                "updated_at": "2026-05-16T10:00:03Z",
            },
        ]

        await widget._refresh()
        await pilot.pause()

        assert table.cursor_row == table.get_row_index("run-1")

        await pilot.click("#demo-approve")
        await pilot.pause()

        assert service.approved_calls == [("run-1", "approved in TUI demo")]

        status_button = app.query_one("#demo-approve", Button)
        assert status_button.id == "demo-approve"