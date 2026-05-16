from __future__ import annotations

from typing import Any, Protocol

import orjson


class QueueControlProvider(Protocol):
    async def list_rows(self) -> list[dict[str, Any]]: ...

    async def seed_message(self) -> object: ...

    async def approve_message(self, correlation_id: str) -> None: ...

    async def restart_message(self, correlation_id: str) -> None: ...

    async def get_details(self, correlation_id: str) -> dict[str, Any] | None: ...


def queue_control_content(provider: QueueControlProvider):
    try:
        from textual.containers import Horizontal, Vertical, VerticalScroll
        from textual.widgets import Button, DataTable, Select, Static
    except ImportError as exc:
        raise RuntimeError("textual package is required for the TUI") from exc

    class QueueControlWidget(Vertical):
        _ALL_STAGES_VALUE = "__all_stages__"
        _ALL_STAGES_LABEL = "All stages"

        def __init__(self) -> None:
            super().__init__()
            self._selected_correlation_id: str | None = None
            self._active_stage = self._ALL_STAGES_VALUE
            self._stage_option_values: tuple[str, ...] = ()

        def compose(self):
            yield Static(
                "Seed messages, approve blocked work, and restart any selected message from the first stage.",
                id="queue-control-instructions",
            )
            yield Select(options=[], prompt="Filter by stage", id="queue-control-stage-filter")
            with Horizontal():
                yield Button("Seed Message", id="queue-control-seed")
                yield Button("Approve Selected", id="queue-control-approve")
                yield Button("Restart Selected", id="queue-control-restart")
            yield DataTable(id="queue-control-table")
            with VerticalScroll(id="queue-control-details-pane"):
                yield Static("Select a run to inspect details and runtime events.", id="queue-control-details")
            yield Static("Ready", id="queue-control-status")

        async def on_mount(self) -> None:
            table = self.query_one("#queue-control-table", DataTable)
            table.cursor_type = "row"
            table.add_columns("Correlation ID", "Status", "Stage", "Approved", "Review", "Updated")
            self.set_interval(2.0, self._schedule_refresh)
            self._schedule_refresh()

        def _schedule_refresh(self) -> None:
            self.run_worker(self._refresh(), exclusive=True)

        async def _refresh(self) -> None:
            stage_select = self.query_one("#queue-control-stage-filter", Select)
            table = self.query_one("#queue-control-table", DataTable)
            status = self.query_one("#queue-control-status", Static)
            current_correlation_id = self._selected_correlation_id

            if table.row_count and table.is_valid_row_index(table.cursor_row):
                current_cell = table.coordinate_to_cell_key(table.cursor_coordinate)
                if current_cell.row_key is not None:
                    current_correlation_id = str(current_cell.row_key.value)

            rows = await provider.list_rows()
            stage_names = tuple(
                sorted({str(row.get("current_stage", "")).strip() for row in rows if str(row.get("current_stage", "")).strip()})
            )
            option_values = (self._ALL_STAGES_VALUE, *stage_names)
            if option_values != self._stage_option_values:
                stage_select.set_options(
                    [(self._ALL_STAGES_LABEL, self._ALL_STAGES_VALUE)] + [(stage_name, stage_name) for stage_name in stage_names]
                )
                self._stage_option_values = option_values

            selected_stage = self._active_stage if self._active_stage in option_values else self._ALL_STAGES_VALUE
            if stage_select.value != selected_stage:
                stage_select.value = selected_stage
            self._active_stage = selected_stage

            if self._active_stage != self._ALL_STAGES_VALUE:
                rows = [row for row in rows if str(row.get("current_stage", "")).strip() == self._active_stage]

            table.clear(columns=False)
            visible_correlation_ids: set[str] = set()

            for row in rows:
                correlation_id = str(row.get("correlation_id", ""))
                visible_correlation_ids.add(correlation_id)
                table.add_row(
                    correlation_id,
                    str(row.get("status", "")),
                    str(row.get("current_stage", "")),
                    str(row.get("approved", "")),
                    str(row.get("review_state", "")),
                    str(row.get("updated_at", "")),
                    key=correlation_id,
                )

            self._selected_correlation_id = current_correlation_id
            if self._selected_correlation_id not in visible_correlation_ids:
                self._selected_correlation_id = None
            elif self._selected_correlation_id is not None:
                table.move_cursor(
                    row=table.get_row_index(self._selected_correlation_id),
                    animate=False,
                    scroll=False,
                )

            if self._active_stage == self._ALL_STAGES_VALUE:
                status.update(f"Loaded {len(rows)} run(s)")
            else:
                status.update(f"Loaded {len(rows)} run(s) for stage {self._active_stage}")

        async def on_button_pressed(self, event: Button.Pressed) -> None:
            button_id = event.button.id
            status = self.query_one("#queue-control-status", Static)

            if button_id == "queue-control-seed":
                result = await provider.seed_message()
                correlation_id = str(getattr(result, "correlation_id", result))
                status.update(f"Seeded message {correlation_id}")
                self._schedule_refresh()
                return

            if self._selected_correlation_id is None:
                status.update("Select a run first")
                return

            if button_id == "queue-control-approve":
                await provider.approve_message(self._selected_correlation_id)
                status.update(f"Approved {self._selected_correlation_id}")
            elif button_id == "queue-control-restart":
                await provider.restart_message(self._selected_correlation_id)
                status.update(f"Restarted {self._selected_correlation_id}")

            self._schedule_refresh()
            if self._selected_correlation_id is not None:
                await self._update_details(self._selected_correlation_id)

        async def on_select_changed(self, event: Select.Changed) -> None:
            if event.select.id != "queue-control-stage-filter":
                return
            if event.value is None or event.value is Select.BLANK:
                return
            self._active_stage = str(event.value)
            self._schedule_refresh()

        async def on_data_table_row_highlighted(self, event: DataTable.RowHighlighted) -> None:
            await self._sync_selected_row(event.row_key)

        async def on_data_table_row_selected(self, event: DataTable.RowSelected) -> None:
            await self._sync_selected_row(event.row_key)

        async def on_data_table_cell_selected(self, event: DataTable.CellSelected) -> None:
            await self._sync_selected_row(event.row_key)

        async def _sync_selected_row(self, row_key: object | None) -> None:
            details = self.query_one("#queue-control-details", Static)
            if row_key is None:
                self._selected_correlation_id = None
                details.update("Select a run to inspect details and runtime events.")
                return

            self._selected_correlation_id = str(row_key.value)
            await self._update_details(self._selected_correlation_id)

        async def _update_details(self, correlation_id: str) -> None:
            details = self.query_one("#queue-control-details", Static)
            payload = await provider.get_details(correlation_id)
            if payload is None:
                details.update("No details found")
                return

            details.update(orjson.dumps(payload, option=orjson.OPT_INDENT_2).decode("utf-8"))

    return QueueControlWidget()