from __future__ import annotations

from dataclasses import replace

import pytest

from snapflow.tui.models.monitor_filter import MonitorFilter
from snapflow.tui.models.monitor_row import MonitorRow
from snapflow.tui.screens.stage_monitor import stage_monitor_content


class _FakeStageMonitorProvider:
    def __init__(self, rows: list[MonitorRow]) -> None:
        self.rows = rows

    async def list_stage_names(self) -> list[str]:
        return ["review"]

    async def list_rows(self, f: MonitorFilter) -> list[MonitorRow]:
        assert f.stage_name in {"review", "__all_stages__"}
        assert f.state == "in_process"
        return list(self.rows)

    async def get_details(self, row_id: str) -> dict[str, str] | None:
        return {"row_id": row_id}

    async def list_actions(self, row_id: str) -> list[str]:
        return []

    async def invoke_action(self, row_id: str, action: str, payload: dict[str, str] | None = None) -> None:
        return None


def _row(row_id: str, updated_at: str) -> MonitorRow:
    return MonitorRow(
        id=row_id,
        correlation_id=row_id,
        stage_name="review",
        status="running",
        attempt=1,
        artifact=f"artifact-{row_id}",
        artifact_uri=f"uri://{row_id}",
        reason="",
        updated_at=updated_at,
    )


@pytest.mark.asyncio
async def test_stage_monitor_preserves_cursor_for_selected_row() -> None:
    try:
        from textual.app import App
        from textual.widgets import DataTable
    except ImportError as exc:  # pragma: no cover - optional dependency guard
        pytest.skip(f"textual not installed: {exc}")

    provider = _FakeStageMonitorProvider(
        [
            _row("row-1", "2026-05-16T10:00:00Z"),
            _row("row-2", "2026-05-16T10:00:01Z"),
            _row("row-3", "2026-05-16T10:00:02Z"),
        ]
    )
    widget = stage_monitor_content(provider)

    class TestApp(App[None]):
        def compose(self):
            yield widget

    app = TestApp()

    async with app.run_test() as pilot:
        await pilot.pause()
        table = app.query_one("#in-process-table", DataTable)

        table.move_cursor(row=1, animate=False, scroll=False)
        await pilot.pause()

        provider.rows = [
            replace(_row("row-3", "2026-05-16T10:00:03Z"), attempt=2),
            replace(_row("row-1", "2026-05-16T10:00:04Z"), attempt=2),
            replace(_row("row-2", "2026-05-16T10:00:05Z"), attempt=2),
        ]

        await widget._refresh()
        await pilot.pause()

        assert table.cursor_row == table.get_row_index("in:row-2")