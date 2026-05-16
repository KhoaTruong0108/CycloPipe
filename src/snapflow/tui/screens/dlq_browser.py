from __future__ import annotations

from datetime import datetime, timezone

from ...core.records import RunStatus
from ..store_provider import build_queue_from_env, build_store_from_env


def dlq_browser_content():
    try:
        from textual.containers import Vertical
        from textual.widgets import Button, DataTable, Input, Static
    except ImportError as exc:
        raise RuntimeError("textual package is required for the TUI") from exc

    class DLQBrowserWidget(Vertical):
        def __init__(self) -> None:
            super().__init__()
            self._store = build_store_from_env()
            self._queue = build_queue_from_env()
            self._selected_entry_id: str | None = None

        def compose(self):
            yield Input(value="global_dlq", placeholder="DLQ queue name", id="dlq-queue")
            yield Button("Redrive Selected", id="dlq-redrive")
            yield DataTable(id="dlq-table")
            yield Static("Select a DLQ row to inspect", id="dlq-details")

        async def on_mount(self) -> None:
            table = self.query_one("#dlq-table", DataTable)
            table.cursor_type = "row"
            table.add_columns("Entry ID", "Correlation ID", "Stage", "Category", "Status", "Reason", "Updated At")
            self.set_interval(5.0, self._schedule_refresh)
            self._schedule_refresh()

        def _schedule_refresh(self) -> None:
            self.run_worker(self._refresh(), exclusive=True)

        async def _refresh(self) -> None:
            queue_name = self.query_one("#dlq-queue", Input).value.strip() or "global_dlq"
            table = self.query_one("#dlq-table", DataTable)
            details = self.query_one("#dlq-details", Static)
            current_entry_id = self._selected_entry_id

            if table.row_count and table.is_valid_row_index(table.cursor_row):
                current_cell = table.coordinate_to_cell_key(table.cursor_coordinate)
                if current_cell.row_key is not None:
                    current_entry_id = str(current_cell.row_key.value)

            try:
                entries = await self._store.list_dlq(queue_name, limit=500, offset=0)
                active_entries = [entry for entry in entries if entry.redriven_at is None]
                table.clear(columns=False)

                active_entry_ids = {entry.id for entry in active_entries}
                self._selected_entry_id = current_entry_id
                if self._selected_entry_id not in active_entry_ids:
                    self._selected_entry_id = None

                for entry in active_entries:
                    run = await self._store.get_run(entry.correlation_id)
                    table.add_row(
                        entry.id,
                        entry.correlation_id,
                        entry.stage_name,
                        entry.error_category.value,
                        run.status.value if run is not None else "missing",
                        run.reason if run is not None else "",
                        str(run.updated_at) if run is not None else "",
                        key=entry.id,
                    )

                if self._selected_entry_id is not None:
                    table.move_cursor(
                        row=table.get_row_index(self._selected_entry_id),
                        animate=False,
                        scroll=False,
                    )
            except Exception as exc:
                table.clear(columns=False)
                details.update(f"DLQ browser error: {exc}")

        async def on_button_pressed(self, event: Button.Pressed) -> None:
            if event.button.id != "dlq-redrive":
                return

            details = self.query_one("#dlq-details", Static)
            queue_name = self.query_one("#dlq-queue", Input).value.strip() or "global_dlq"
            if self._selected_entry_id is None:
                details.update("Select a DLQ row before redriving")
                return

            entries = await self._store.list_dlq(queue_name, limit=1000, offset=0)
            selected = next(
                (entry for entry in entries if entry.id == self._selected_entry_id and entry.redriven_at is None),
                None,
            )
            if selected is None:
                details.update("Selected DLQ entry not found (may already be redriven)")
                return

            ctx = await self._store.load_context(selected.correlation_id)
            if ctx is None:
                details.update("Context not found for selected DLQ entry")
                return

            now = datetime.now(timezone.utc)
            updated_ctx = ctx.model_copy(
                update={
                    "attempt": 0,
                    "current_stage": selected.stage_name,
                    "updated_at": now,
                }
            )
            await self._store.save_context(updated_ctx)
            await self._queue.put(selected.stage_name, selected.correlation_id)
            await self._store.mark_redriven(selected.id)
            await self._store.set_run_status(selected.correlation_id, RunStatus.RUNNING, reason="")
            details.update(
                f"Redriven entry {selected.id} to queue '{selected.stage_name}' for {selected.correlation_id}"
            )
            self._schedule_refresh()

        async def on_input_changed(self, event: Input.Changed) -> None:
            if event.input.id == "dlq-queue":
                self._schedule_refresh()

        async def on_data_table_row_highlighted(self, event: DataTable.RowHighlighted) -> None:
            await self._sync_selected_entry(event.row_key)

        async def on_data_table_row_selected(self, event: DataTable.RowSelected) -> None:
            await self._sync_selected_entry(event.row_key)

        async def on_data_table_cell_selected(self, event: DataTable.CellSelected) -> None:
            await self._sync_selected_entry(event.row_key)

        async def _sync_selected_entry(self, row_key: object | None) -> None:
            details = self.query_one("#dlq-details", Static)
            if row_key is None:
                self._selected_entry_id = None
                details.update("Select a DLQ row to inspect")
                return

            self._selected_entry_id = str(row_key.value)

            queue_name = self.query_one("#dlq-queue", Input).value.strip() or "global_dlq"
            entries = await self._store.list_dlq(queue_name, limit=1000, offset=0)
            selected = next(
                (entry for entry in entries if entry.id == self._selected_entry_id and entry.redriven_at is None),
                None,
            )

            if selected is None:
                details.update("DLQ entry not found (may already be redriven)")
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
                    ]
                )
            )

    return DLQBrowserWidget()
