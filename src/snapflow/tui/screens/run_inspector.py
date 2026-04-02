from __future__ import annotations

from ..store_provider import build_store_from_env


def run_inspector_content():
    try:
        from textual.containers import Vertical
        from textual.widgets import DataTable, Input, Static
    except ImportError as exc:
        raise RuntimeError("textual package is required for the TUI") from exc

    class RunInspectorWidget(Vertical):
        def __init__(self) -> None:
            super().__init__()
            self._store = build_store_from_env()

        def compose(self):
            yield Input(placeholder="Filter by correlation_id, status, or reason", id="runs-filter")
            yield DataTable(id="runs-table")
            yield Static("Select a run to inspect details", id="run-details")

        async def on_mount(self) -> None:
            table = self.query_one("#runs-table", DataTable)
            table.add_columns("Correlation ID", "Status", "Reason", "Updated At")
            self.set_interval(2.0, self._schedule_refresh)
            self._schedule_refresh()

        def _schedule_refresh(self) -> None:
            self.run_worker(self._refresh(), exclusive=True)

        async def _refresh(self) -> None:
            table = self.query_one("#runs-table", DataTable)
            details = self.query_one("#run-details", Static)
            filter_value = self.query_one("#runs-filter", Input).value.strip().lower()

            try:
                runs = await self._store.list_runs(status=None, limit=1000, offset=0)
                table.clear(columns=False)

                for run in runs:
                    row_text = f"{run.correlation_id} {run.status.value} {run.reason}".lower()
                    if filter_value and filter_value not in row_text:
                        continue

                    table.add_row(
                        run.correlation_id,
                        run.status.value,
                        run.reason,
                        str(run.updated_at),
                        key=run.correlation_id,
                    )
            except Exception as exc:
                table.clear(columns=False)
                details.update(f"Run inspector error: {exc}")

        async def on_input_changed(self, _: Input.Changed) -> None:
            self._schedule_refresh()

        async def on_data_table_row_highlighted(self, event: DataTable.RowHighlighted) -> None:
            details = self.query_one("#run-details", Static)
            row_key = event.row_key
            if row_key is None:
                details.update("Select a run to inspect details")
                return

            correlation_id = str(row_key.value)
            run = await self._store.get_run(correlation_id)
            ctx = await self._store.load_context(correlation_id)

            if run is None:
                details.update("Run not found")
                return

            if ctx is None:
                details.update(
                    "\n".join(
                        [
                            f"correlation_id: {run.correlation_id}",
                            f"status: {run.status.value}",
                            f"reason: {run.reason}",
                            "context: missing",
                        ]
                    )
                )
                return

            details.update(
                "\n".join(
                    [
                        f"correlation_id: {run.correlation_id}",
                        f"status: {run.status.value}",
                        f"reason: {run.reason}",
                        f"current_stage: {ctx.current_stage}",
                        f"attempt: {ctx.attempt}",
                        f"trace_id: {ctx.trace_id}",
                    ]
                )
            )

    return RunInspectorWidget()
