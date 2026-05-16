from __future__ import annotations

import orjson

from ..models.monitor_filter import MonitorFilter
from ..providers.base import StageMonitorProvider


def stage_monitor_content(provider: StageMonitorProvider):
    try:
        from textual.containers import Vertical
        from textual.widgets import DataTable, Input, Select, Static
    except ImportError as exc:
        raise RuntimeError("textual package is required for the TUI") from exc

    class StageMonitorWidget(Vertical):
        _ALL_STAGES_VALUE = "__all_stages__"
        _ALL_STAGES_LABEL = "All stages"

        def __init__(self) -> None:
            super().__init__()
            self._provider = provider
            self._active_stage = ""
            self._selected_row_id: str | None = None
            self._stage_option_values: tuple[str, ...] = ()

        def compose(self):
            yield Select(options=[], prompt="Select stage", id="stage-select")
            yield Input(placeholder="Search rows", id="stage-search")
            yield DataTable(id="in-process-table")
            yield Static("Select a row to inspect details", id="stage-details")

        async def on_mount(self) -> None:
            stage_select = self.query_one("#stage-select", Select)
            in_process = self.query_one("#in-process-table", DataTable)

            in_process.add_columns("Id", "Artifact", "Artifact URI", "Status", "Attempt", "Updated")

            self.set_interval(5.0, self._schedule_refresh)
            self._schedule_refresh()

        def _schedule_refresh(self) -> None:
            self.run_worker(self._refresh(), exclusive=True)

        async def _refresh(self) -> None:
            stage_select = self.query_one("#stage-select", Select)
            details = self.query_one("#stage-details", Static)
            search = self.query_one("#stage-search", Input).value
            in_table = self.query_one("#in-process-table", DataTable)
            current_row_id = self._selected_row_id

            if in_table.row_count and in_table.is_valid_row_index(in_table.cursor_row):
                current_cell = in_table.coordinate_to_cell_key(in_table.cursor_coordinate)
                if current_cell.row_key is not None:
                    current_row_id = str(current_cell.row_key.value)

            try:
                names = await self._provider.list_stage_names()
                if not names:
                    self._active_stage = ""
                    self._stage_option_values = ()
                    stage_select.set_options([])
                    in_table.clear(columns=False)
                    details.update("No stages found in store")
                    return

                option_values = (self._ALL_STAGES_VALUE, *names)
                if option_values != self._stage_option_values:
                    stage_select.set_options(
                        [(self._ALL_STAGES_LABEL, self._ALL_STAGES_VALUE)] + [(name, name) for name in names]
                    )
                    self._stage_option_values = option_values

                selected = (
                    self._active_stage
                    if self._active_stage in option_values
                    else self._ALL_STAGES_VALUE
                )
                if stage_select.value != selected:
                    stage_select.value = selected
                self._active_stage = selected

                if self._active_stage == self._ALL_STAGES_VALUE:
                    in_rows = []
                    for stage_name in names:
                        in_rows.extend(
                            await self._provider.list_rows(
                                MonitorFilter(stage_name=stage_name, state="in_process", search=search)
                            )
                        )
                else:
                    in_rows = await self._provider.list_rows(
                        MonitorFilter(stage_name=self._active_stage, state="in_process", search=search)
                    )

                in_table.clear(columns=False)
                visible_row_ids: set[str] = set()

                for row in in_rows:
                    row_key = f"in:{row.id}"
                    visible_row_ids.add(row_key)
                    in_table.add_row(
                        row.id,
                        row.artifact,
                        row.artifact_uri,
                        row.status,
                        str(row.attempt),
                        row.updated_at,
                        key=row_key,
                    )

                self._selected_row_id = current_row_id
                if self._selected_row_id not in visible_row_ids:
                    self._selected_row_id = None
                elif self._selected_row_id is not None:
                    in_table.move_cursor(
                        row=in_table.get_row_index(self._selected_row_id),
                        animate=False,
                        scroll=False,
                    )

                details.update(
                    "\n".join(
                        [
                            f"Stage: {self._ALL_STAGES_LABEL if self._active_stage == self._ALL_STAGES_VALUE else self._active_stage}",
                            f"In-process rows: {len(in_rows)}",
                        ]
                    )
                )
            except Exception as exc:
                in_table.clear(columns=False)
                details.update(f"Stage monitor error: {exc}")

        async def on_select_changed(self, event: Select.Changed) -> None:
            if event.select.id != "stage-select":
                return
            if event.value is None or event.value is Select.BLANK:
                return
            self._active_stage = str(event.value)
            self._schedule_refresh()

        async def on_input_changed(self, event: Input.Changed) -> None:
            if event.input.id == "stage-search":
                self._schedule_refresh()

        async def on_data_table_row_highlighted(self, event: DataTable.RowHighlighted) -> None:
            details = self.query_one("#stage-details", Static)
            row_key = event.row_key
            if row_key is None:
                self._selected_row_id = None
                return

            key = str(row_key.value)
            self._selected_row_id = key
            _, row_id = key.split(":", maxsplit=1)
            payload = await self._provider.get_details(row_id)
            if payload is None:
                details.update("No details found")
                return

            details.update(orjson.dumps(payload, option=orjson.OPT_INDENT_2).decode("utf-8"))

    return StageMonitorWidget()
