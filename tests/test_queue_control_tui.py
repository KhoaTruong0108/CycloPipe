from __future__ import annotations

import importlib.util
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from snapflow.tui.screens.queue_control import queue_control_content


def _load_demo_module(module_name: str):
    module_path = Path(__file__).resolve().parents[1] / "example" / f"{module_name}.py"
    spec = importlib.util.spec_from_file_location(module_name, module_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Failed to load {module_name} module")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


demo_queue_control = _load_demo_module("demo_queue_control")
DemoQueueControlService = demo_queue_control.DemoQueueControlService
build_queue_control_tui_app = demo_queue_control.build_queue_control_tui_app
DEFAULT_APPROVED_ID = demo_queue_control.DEFAULT_APPROVED_ID
DEFAULT_REVIEW_ID = demo_queue_control.DEFAULT_REVIEW_ID


@dataclass
class _SeedResult:
    correlation_id: str


class _FakeQueueControlProvider:
    def __init__(self) -> None:
        self.rows = [
            {
                "correlation_id": "run-1",
                "status": "blocked",
                "current_stage": "review",
                "approved": False,
                "review_state": "needs_manual_approval",
                "updated_at": "2026-05-16T10:00:00Z",
            },
            {
                "correlation_id": "run-2",
                "status": "completed",
                "current_stage": "finalize",
                "approved": True,
                "review_state": "approved",
                "updated_at": "2026-05-16T10:00:01Z",
            },
        ]
        self.approved_calls: list[str] = []
        self.restarted_calls: list[str] = []
        self.seed_calls = 0

    async def list_rows(self) -> list[dict[str, Any]]:
        return list(self.rows)

    async def seed_message(self) -> object:
        self.seed_calls += 1
        return _SeedResult(correlation_id=f"seed-{self.seed_calls}")

    async def approve_message(self, correlation_id: str) -> None:
        self.approved_calls.append(correlation_id)

    async def restart_message(self, correlation_id: str) -> None:
        self.restarted_calls.append(correlation_id)

    async def get_details(self, correlation_id: str) -> dict[str, Any] | None:
        return {
            "correlation_id": correlation_id,
            "payload": {
                "nested": {
                    "message": "x" * 200,
                }
            },
        }


def test_build_queue_control_tui_app(tmp_path) -> None:
    service = DemoQueueControlService(tmp_path / "queue-control-tui.sqlite3", reset_db=True)
    app = build_queue_control_tui_app(service)

    assert app.TITLE == "SnapFlow Queue Control Demo"


@pytest.mark.asyncio
async def test_queue_control_screen_preserves_selection_and_dispatches_actions() -> None:
    try:
        from textual.app import App
        from textual.widgets import DataTable, Select, Static
    except ImportError as exc:  # pragma: no cover - optional dependency guard
        pytest.skip(f"textual not installed: {exc}")

    provider = _FakeQueueControlProvider()
    widget = queue_control_content(provider)

    class TestApp(App[None]):
        def compose(self):
            yield widget

    app = TestApp()

    async with app.run_test() as pilot:
        await pilot.pause()
        table = app.query_one("#queue-control-table", DataTable)
        stage_filter = app.query_one("#queue-control-stage-filter", Select)

        table.move_cursor(row=0, animate=False, scroll=False)
        await pilot.pause()

        provider.rows = [
            {
                "correlation_id": "run-2",
                "status": "completed",
                "current_stage": "finalize",
                "approved": True,
                "review_state": "approved",
                "updated_at": "2026-05-16T10:00:02Z",
            },
            {
                "correlation_id": "run-1",
                "status": "blocked",
                "current_stage": "review",
                "approved": False,
                "review_state": "needs_manual_approval",
                "updated_at": "2026-05-16T10:00:03Z",
            },
        ]

        await widget._refresh()
        await pilot.pause()

        assert table.cursor_row == table.get_row_index("run-1")
        assert stage_filter.value == "__all_stages__"

        stage_filter.value = "review"
        await pilot.pause()
        await widget._refresh()
        await pilot.pause()

        assert table.row_count == 1
        details = app.query_one("#queue-control-details", Static)
        assert "payload" in str(details.render())

        await pilot.click("#queue-control-approve")
        await pilot.pause()
        await pilot.click("#queue-control-restart")
        await pilot.pause()

        assert provider.approved_calls == ["run-1"]
        assert provider.restarted_calls == ["run-1"]


@pytest.mark.asyncio
async def test_demo_queue_control_service_approve_and_restart(tmp_path) -> None:
    service = DemoQueueControlService(tmp_path / "queue-control.sqlite3", reset_db=True)

    try:
        await service.start()
        await service.ensure_seeded_demo_runs()

        assert await service.wait_for_terminal_status(DEFAULT_APPROVED_ID) == "completed"
        assert await service.wait_for_terminal_status(DEFAULT_REVIEW_ID) == "blocked"

        await service.approve_message(DEFAULT_REVIEW_ID)
        assert await service.wait_for_terminal_status(DEFAULT_REVIEW_ID) == "completed"

        await service.restart_message(DEFAULT_APPROVED_ID)
        assert await service.wait_for_terminal_status(DEFAULT_APPROVED_ID) == "completed"

        seeded = await service.seed_message()
        assert str(seeded.correlation_id).startswith("queue-control-")
    finally:
        await service.stop()