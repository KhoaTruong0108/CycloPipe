from __future__ import annotations

from ..store_provider import build_store_from_env


def dlq_browser_content():
    try:
        from textual.containers import Vertical
        from textual.widgets import DataTable, Input, Static
    except ImportError as exc:
        raise RuntimeError("textual package is required for the TUI") from exc

    class DLQBrowserWidget(Vertical):
        def __init__(self) -> None:
            super().__init__()
            self._store = build_store_from_env()

        def compose(self):
            yield Input(value="global_dlq", placeholder="DLQ queue name", id="dlq-queue")
            yield DataTable(id="dlq-table")
            yield Static("Select a DLQ row to inspect", id="dlq-details")

        async def on_mount(self) -> None:
            table = self.query_one("#dlq-table", DataTable)
            table.add_columns("Entry ID", "Correlation ID", "Stage", "Category", "Redriven")
            self.set_interval(2.0, self._schedule_refresh)
            self._schedule_refresh()

        def _schedule_refresh(self) -> None:
            self.run_worker(self._refresh(), exclusive=True)

        async def _refresh(self) -> None:
            queue_name = self.query_one("#dlq-queue", Input).value.strip() or "global_dlq"
            table = self.query_one("#dlq-table", DataTable)
            details = self.query_one("#dlq-details", Static)

            try:
                entries = await self._store.list_dlq(queue_name, limit=500, offset=0)
                table.clear(columns=False)

                for entry in entries:
                    table.add_row(
                        entry.id,
                        entry.correlation_id,
                        entry.stage_name,
                        entry.error_category.value,
                        "yes" if entry.redriven_at is not None else "no",
                        key=entry.id,
                    )
            except Exception as exc:
                table.clear(columns=False)
                details.update(f"DLQ browser error: {exc}")

        async def on_input_changed(self, event: Input.Changed) -> None:
            if event.input.id == "dlq-queue":
                self._schedule_refresh()

        async def on_data_table_row_highlighted(self, event: DataTable.RowHighlighted) -> None:
            details = self.query_one("#dlq-details", Static)
            row_key = event.row_key
            if row_key is None:
                details.update("Select a DLQ row to inspect")
                return

            queue_name = self.query_one("#dlq-queue", Input).value.strip() or "global_dlq"
            entries = await self._store.list_dlq(queue_name, limit=1000, offset=0)
            selected = next((entry for entry in entries if entry.id == str(row_key.value)), None)

            if selected is None:
                details.update("DLQ entry not found")
                return

            details.update(
                "\n".join(
                    [
                        f"id: {selected.id}",
                        f"queue: {selected.queue_name}",
                        f"correlation_id: {selected.correlation_id}",
                        f"stage: {selected.stage_name}",
                        f"attempt: {selected.attempt}",
                        f"category: {selected.error_category.value}",
                        f"error: {selected.error_message}",
                        f"created_at: {selected.created_at}",
                        f"redriven_at: {selected.redriven_at}",
                    ]
                )
            )

    return DLQBrowserWidget()
