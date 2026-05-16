from __future__ import annotations

from pathlib import Path

import pytest


@pytest.mark.asyncio
async def test_dashboard_includes_queue_messages(monkeypatch) -> None:
    try:
        from textual.app import App
    except ImportError as exc:  # pragma: no cover - optional dependency guard
        pytest.skip(f"textual not installed: {exc}")

    from snapflow.tui.screens.dashboard import dashboard_content
    from snapflow.tui.screens import dashboard as dashboard_module
    from snapflow.core.records import RunStatus

    class _Run:
        def __init__(self, correlation_id: str, status: RunStatus) -> None:
            self.correlation_id = correlation_id
            self.status = status

    class _Cursor:
        async def fetchall(self):
            return [("review", "run-1", 1.234, 0, None)]

    class _Conn:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def execute(self, query: str):
            assert "FROM queue_messages" in query
            return _Cursor()

    class _AioSqlite:
        def connect(self, db_path: str):
            assert db_path == "fake.sqlite3"
            return _Conn()

    class _Store:
        _db_path = "fake.sqlite3"

        async def list_runs(self, status=None, limit=1000, offset=0):
            return [_Run("run-1", RunStatus.RUNNING), _Run("run-2", RunStatus.BLOCKED)]

        async def _ensure_initialized(self):
            return None

        def _import_aiosqlite(self):
            return _AioSqlite()

    monkeypatch.setattr(dashboard_module, "build_store_from_env", lambda: _Store())

    widget = dashboard_content()

    class TestApp(App[None]):
        def compose(self):
            yield widget

    app = TestApp()
    async with app.run_test() as pilot:
        await pilot.pause()
        await widget._refresh()
        await pilot.pause()
        rendered = str(widget.render())

    assert "Queue Messages (10 most recent)" in rendered
    assert "review | run-1 | 0 | 1.234 | no" in rendered


@pytest.mark.asyncio
async def test_dlq_browser_includes_run_inspector_columns(monkeypatch) -> None:
    try:
        from textual.app import App
        from textual.widgets import DataTable
    except ImportError as exc:  # pragma: no cover - optional dependency guard
        pytest.skip(f"textual not installed: {exc}")

    from snapflow.tui.screens.dlq_browser import dlq_browser_content
    from snapflow.tui.screens import dlq_browser as dlq_browser_module
    from snapflow.core.records import ErrorCategory, RunStatus
    from snapflow.core.context import StateContext
    from datetime import datetime, timezone

    class _Entry:
        def __init__(self) -> None:
            self.id = "entry-1"
            self.correlation_id = "run-1"
            self.stage_name = "review"
            self.error_category = ErrorCategory.BUSINESS_RULE
            self.redriven_at = None
            self.queue_name = "global_dlq"
            self.attempt = 1
            self.error_message = "blocked"
            self.created_at = datetime.now(timezone.utc)

    class _Run:
        def __init__(self) -> None:
            self.status = RunStatus.BLOCKED
            self.reason = "manual approval required"
            self.updated_at = datetime(2026, 5, 16, tzinfo=timezone.utc)

    class _Store:
        async def list_dlq(self, queue_name: str, limit: int, offset: int):
            return [_Entry()]

        async def get_run(self, correlation_id: str):
            return _Run()

        async def load_context(self, correlation_id: str):
            return StateContext(correlation_id=correlation_id, current_stage="review", attempt=1, data={}, metadata={}, trace_id="trace")

        async def save_context(self, ctx):
            return None

        async def mark_redriven(self, dlq_entry_id: str):
            return None

        async def set_run_status(self, correlation_id: str, status, reason: str = ""):
            return None

    class _Queue:
        async def put(self, stage_name: str, correlation_id: str):
            return None

    monkeypatch.setattr(dlq_browser_module, "build_store_from_env", lambda: _Store())
    monkeypatch.setattr(dlq_browser_module, "build_queue_from_env", lambda: _Queue())

    widget = dlq_browser_content()

    class TestApp(App[None]):
        def compose(self):
            yield widget

    app = TestApp()
    async with app.run_test() as pilot:
        await pilot.pause()
        await widget._refresh()
        await pilot.pause()
        table = app.query_one("#dlq-table", DataTable)

    assert len(table.columns) == 7
    assert table.get_cell_at((0, 4)) == "blocked"
    assert table.get_cell_at((0, 5)) == "manual approval required"