from __future__ import annotations

import argparse
import asyncio
import os
from pathlib import Path
from typing import Any

import orjson

from snapflow import (
    BlockedError,
    DuplicatePolicy,
    ErrorCategory,
    Executor,
    Gate,
    IntegrityChecker,
    PipelineRunner,
    PipelineSeeder,
    RuntimeAdmin,
    RuntimeController,
    SeedRequest,
    SQLiteQueueAdapter,
    SQLiteStoreAdapter,
    StageNode,
    StageResult,
    StateContext,
    Topology,
)


DEFAULT_DB_PATH = Path("example/demo_outputs/demo_whole_flow.sqlite3")
DEFAULT_APPROVED_ID = "demo-approved"
DEFAULT_REVIEW_ID = "demo-needs-review"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the full SnapFlow operations demo")
    parser.add_argument(
        "--db",
        type=Path,
        default=DEFAULT_DB_PATH,
        help="SQLite database file used for the demo",
    )
    parser.add_argument(
        "--keep-db",
        action="store_true",
        help="Keep the existing database instead of recreating it",
    )
    parser.add_argument(
        "--tui",
        action="store_true",
        help="Launch the interactive TUI demo instead of running the scripted flow",
    )
    return parser.parse_args()


class WholeFlowSeeder(PipelineSeeder[dict[str, Any]]):
    def build_data(self, **kwargs: Any) -> dict[str, Any]:
        text = str(kwargs.get("text", "")).strip()
        approved = bool(kwargs.get("approved", False))
        return {
            "text": text,
            "approved": approved,
        }

    def build_metadata(self, **kwargs: Any) -> dict[str, Any]:
        return {
            "trigger_type": "demo",
            "source_name": "demo_whole_flow",
            "labels": list(kwargs.get("labels", [])),
        }


class IngestExecutor(Executor[dict[str, Any]]):
    async def execute(self, ctx: StateContext[dict[str, Any]]) -> StageResult[dict[str, Any]]:
        text = str(ctx.data.get("text", "")).strip()
        score = max(1, len(text.split()))
        return StageResult.ok(
            {
                **ctx.data,
                "text": text,
                "normalized_text": text.lower(),
                "score": score,
            }
        )


class ReviewExecutor(Executor[dict[str, Any]]):
    async def execute(self, ctx: StateContext[dict[str, Any]]) -> StageResult[dict[str, Any]]:
        review_state = "approved" if bool(ctx.data.get("approved")) else "needs_manual_approval"
        return StageResult.ok(
            {
                **ctx.data,
                "review_state": review_state,
            }
        )


class ReviewGate(Gate):
    def evaluate(self, ctx: StateContext[dict[str, Any]]) -> str | None:
        if not bool(ctx.data.get("approved", False)):
            raise BlockedError("manual approval required before finalize", ErrorCategory.BUSINESS_RULE)
        return "finalize"


class NextStageGate(Gate):
    def __init__(self, next_stage: str | None) -> None:
        self._next_stage = next_stage

    def evaluate(self, ctx: StateContext[dict[str, Any]]) -> str | None:
        _ = ctx
        return self._next_stage


class FinalizeExecutor(Executor[dict[str, Any]]):
    async def execute(self, ctx: StateContext[dict[str, Any]]) -> StageResult[dict[str, Any]]:
        return StageResult.ok(
            {
                **ctx.data,
                "completed": True,
                "summary": f"{ctx.data['normalized_text']} (score={ctx.data['score']})",
            }
        )


def build_topology(db_path: Path) -> Topology:
    queue = SQLiteQueueAdapter(str(db_path))
    store = SQLiteStoreAdapter(str(db_path))
    return Topology(
        stages=[
            StageNode(id="ingest", executor=IngestExecutor, gate=NextStageGate("review")),
            StageNode(id="review", executor=ReviewExecutor, gate=ReviewGate()),
            StageNode(id="finalize", executor=FinalizeExecutor),
        ],
        edges=[("ingest", "review"), ("review", "finalize")],
        queue_backend=queue,
        store_backend=store,
    )


class DemoWholeFlowService:
    def __init__(self, db_path: Path, *, reset_db: bool) -> None:
        self.db_path = db_path.resolve()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        if reset_db and self.db_path.exists():
            self.db_path.unlink()

        self.topology = build_topology(self.db_path)
        self.runner = PipelineRunner(self.topology)
        self.admin = RuntimeAdmin(self.runner)
        self.controller = RuntimeController(
            store=self.topology.store_backend,
            queue=self.topology.queue_backend,
            stage_ids=[stage.id for stage in self.topology.stages],
            actor="demo",
        )
        self.checker = IntegrityChecker(store=self.topology.store_backend, queue=self.topology.queue_backend)
        self.seeder = WholeFlowSeeder(self.runner)

    async def start(self) -> None:
        await self.admin.start_workers()

    async def stop(self) -> None:
        await self.admin.stop_workers(mode="drain")

    async def seed_requests(
        self,
        requests: list[SeedRequest[dict[str, Any]]],
        *,
        duplicate_policy: DuplicatePolicy = DuplicatePolicy.SKIP,
    ) -> list[object]:
        return await self.seeder.seed_many(requests, duplicate_policy=duplicate_policy)

    async def ensure_seeded_demo_runs(self) -> list[object]:
        return await self.seed_requests(
            [
                SeedRequest(
                    correlation_id=DEFAULT_APPROVED_ID,
                    data={"text": "Approved customer document", "approved": True},
                    metadata={"labels": ["approved"]},
                ),
                SeedRequest(
                    correlation_id=DEFAULT_REVIEW_ID,
                    data={"text": "Needs operator approval", "approved": False},
                    metadata={"labels": ["manual-review"]},
                ),
            ],
            duplicate_policy=DuplicatePolicy.SKIP,
        )

    async def seed_text(
        self,
        *,
        text: str,
        approved: bool,
        labels: list[str] | None = None,
        correlation_id: str | None = None,
    ) -> object:
        return await self.seeder.seed_one(
            SeedRequest(
                correlation_id=correlation_id,
                data={"text": text, "approved": approved},
                metadata={"labels": list(labels or [])},
            ),
            duplicate_policy=DuplicatePolicy.SKIP,
        )

    async def wait_for_terminal_status(self, correlation_id: str, timeout: float = 5.0) -> str:
        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            run = await self.topology.store_backend.get_run(correlation_id)
            if run is not None and run.status.value in {"completed", "blocked", "error"}:
                return run.status.value
            await asyncio.sleep(0.05)
        raise TimeoutError(f"Run {correlation_id} did not reach terminal status in {timeout} seconds")

    async def get_snapshot(self, correlation_id: str, *, label: str | None = None) -> dict[str, Any]:
        run = await self.topology.store_backend.get_run(correlation_id)
        ctx = await self.topology.store_backend.load_context(correlation_id)
        if run is None or ctx is None:
            raise RuntimeError(f"Missing run snapshot for {correlation_id}")

        return {
            "label": label or correlation_id,
            "correlation_id": correlation_id,
            "status": run.status.value,
            "reason": run.reason,
            "current_stage": ctx.current_stage,
            "attempt": ctx.attempt,
            "data": ctx.data,
            "metadata": ctx.metadata,
        }

    async def print_snapshot(self, correlation_id: str, *, label: str | None = None) -> None:
        print(orjson.dumps(await self.get_snapshot(correlation_id, label=label), option=orjson.OPT_INDENT_2).decode("utf-8"))

    async def approve_run(self, correlation_id: str, *, note: str = "approved in whole-flow demo") -> None:
        ctx = await self.topology.store_backend.load_context(correlation_id)
        if ctx is None:
            raise RuntimeError(f"Run context not found: {correlation_id}")

        updated_ctx = ctx.model_copy(
            update={
                "data": {**ctx.data, "approved": True},
                "metadata": {**ctx.metadata, "operator_note": note},
            }
        )
        await self.topology.store_backend.save_context(updated_ctx)

    async def redrive_run(self, correlation_id: str, *, reason: str = "approved by demo operator") -> None:
        dlq_entries = await self.topology.store_backend.list_dlq("global_dlq", limit=100, offset=0)
        target_entry = next((entry for entry in dlq_entries if entry.correlation_id == correlation_id), None)
        if target_entry is None:
            raise RuntimeError(f"Expected a pending DLQ entry for {correlation_id}")
        await self.controller.redrive_dlq_entry(target_entry.id, reason=reason)

    async def restart_from_review(self, correlation_id: str, *, reason: str = "demo replay from review") -> None:
        await self.controller.restart_from_stage(
            correlation_id,
            "review",
            reset_attempt=True,
            reason=reason,
        )

    async def list_rows(self) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        runs = await self.topology.store_backend.list_runs(status=None, limit=1000, offset=0)
        for run in runs:
            ctx = await self.topology.store_backend.load_context(run.correlation_id)
            if ctx is None:
                continue
            rows.append(
                {
                    "correlation_id": run.correlation_id,
                    "status": run.status.value,
                    "reason": run.reason,
                    "current_stage": ctx.current_stage,
                    "attempt": ctx.attempt,
                    "approved": bool(ctx.data.get("approved", False)),
                    "review_state": str(ctx.data.get("review_state", "-")),
                    "updated_at": str(run.updated_at),
                }
            )
        rows.sort(key=lambda row: row["updated_at"], reverse=True)
        return rows

    async def list_events(self, correlation_id: str) -> list[object]:
        return await self.controller.list_events(correlation_id)

    async def check_integrity(self) -> list[object]:
        return await self.checker.run_all()


def whole_flow_tui_content(service: DemoWholeFlowService):
    try:
        from textual.containers import Horizontal, Vertical
        from textual.widgets import Button, DataTable, Static
    except ImportError as exc:
        raise RuntimeError("textual package is required for the TUI") from exc

    class WholeFlowDemoWidget(Vertical):
        def __init__(self) -> None:
            super().__init__()
            self._selected_correlation_id: str | None = None

        def compose(self):
            yield Static(
                "Seed runs, approve blocked work, redrive from DLQ, and replay from review. Use the core tabs for queue, run, and DLQ inspection.",
                id="demo-instructions",
            )
            with Horizontal():
                yield Button("Seed Approved", id="demo-seed-approved")
                yield Button("Seed Needs Review", id="demo-seed-review")
                yield Button("Approve Selected", id="demo-approve")
                yield Button("Redrive Selected", id="demo-redrive")
                yield Button("Restart From Review", id="demo-restart")
                yield Button("Check Integrity", id="demo-integrity")
                yield Button("Quit", id="demo-quit")
            yield DataTable(id="demo-runs-table")
            yield Static("Select a run to inspect details and runtime events.", id="demo-run-details")
            yield Static("Ready", id="demo-status")

        async def on_mount(self) -> None:
            table = self.query_one("#demo-runs-table", DataTable)
            table.cursor_type = "row"
            table.add_columns("Correlation ID", "Status", "Stage", "Approved", "Review", "Updated")
            self.set_interval(2.0, self._schedule_refresh)
            self._schedule_refresh()

        def _schedule_refresh(self) -> None:
            self.run_worker(self._refresh(), exclusive=True)

        async def _refresh(self) -> None:
            table = self.query_one("#demo-runs-table", DataTable)
            status = self.query_one("#demo-status", Static)
            current_correlation_id = self._selected_correlation_id

            if table.row_count and table.is_valid_row_index(table.cursor_row):
                current_cell = table.coordinate_to_cell_key(table.cursor_coordinate)
                if current_cell.row_key is not None:
                    current_correlation_id = str(current_cell.row_key.value)

            rows = await service.list_rows()
            table.clear(columns=False)
            visible_correlation_ids: set[str] = set()
            for row in rows:
                visible_correlation_ids.add(row["correlation_id"])
                table.add_row(
                    row["correlation_id"],
                    row["status"],
                    row["current_stage"],
                    str(row["approved"]),
                    row["review_state"],
                    row["updated_at"],
                    key=row["correlation_id"],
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
            status.update(f"Loaded {len(rows)} run(s)")

        async def on_button_pressed(self, event: Button.Pressed) -> None:
            button_id = event.button.id
            status = self.query_one("#demo-status", Static)

            if button_id == "demo-quit":
                self.app.exit()
                return

            if button_id == "demo-seed-approved":
                result = await service.seed_text(
                    text="TUI seeded approved payload",
                    approved=True,
                    labels=["approved", "tui"],
                )
                status.update(f"Seeded approved run {result.correlation_id}")
                self._schedule_refresh()
                return

            if button_id == "demo-seed-review":
                result = await service.seed_text(
                    text="TUI seeded manual approval payload",
                    approved=False,
                    labels=["manual-review", "tui"],
                )
                status.update(f"Seeded blocked-review run {result.correlation_id}")
                self._schedule_refresh()
                return

            if self._selected_correlation_id is None:
                status.update("Select a run first")
                return

            if button_id == "demo-approve":
                await service.approve_run(self._selected_correlation_id, note="approved in TUI demo")
                status.update(f"Approved {self._selected_correlation_id}")
            elif button_id == "demo-redrive":
                await service.redrive_run(self._selected_correlation_id, reason="redriven from TUI demo")
                status.update(f"Redriven {self._selected_correlation_id}")
            elif button_id == "demo-restart":
                await service.restart_from_review(self._selected_correlation_id, reason="restarted from TUI demo")
                status.update(f"Restarted {self._selected_correlation_id} from review")
            elif button_id == "demo-integrity":
                issues = await service.check_integrity()
                status.update(f"Integrity issues: {len(issues)}")

            self._schedule_refresh()
            if self._selected_correlation_id is not None:
                await self._update_details(self._selected_correlation_id)

        async def on_data_table_row_highlighted(self, event: DataTable.RowHighlighted) -> None:
            await self._sync_selected_row(event.row_key)

        async def on_data_table_row_selected(self, event: DataTable.RowSelected) -> None:
            await self._sync_selected_row(event.row_key)

        async def on_data_table_cell_selected(self, event: DataTable.CellSelected) -> None:
            await self._sync_selected_row(event.row_key)

        async def _sync_selected_row(self, row_key: object | None) -> None:
            details = self.query_one("#demo-run-details", Static)
            if row_key is None:
                self._selected_correlation_id = None
                details.update("Select a run to inspect details and runtime events.")
                return

            self._selected_correlation_id = str(row_key.value)
            await self._update_details(self._selected_correlation_id)

        async def _update_details(self, correlation_id: str) -> None:
            details = self.query_one("#demo-run-details", Static)
            snapshot = await service.get_snapshot(correlation_id)
            events = [event.model_dump(mode="json") for event in await service.list_events(correlation_id)]
            details.update(
                orjson.dumps(
                    {
                        "snapshot": snapshot,
                        "runtime_events": list(reversed(events[-10:])),
                    },
                    option=orjson.OPT_INDENT_2,
                ).decode("utf-8")
            )

    return WholeFlowDemoWidget()


def build_whole_flow_tui_app(service: DemoWholeFlowService):
    try:
        from textual.app import App
        from textual.containers import Container
        from textual.widgets import Footer, Header, TabbedContent, TabPane
    except ImportError as exc:
        raise RuntimeError("textual package is required for the TUI") from exc

    from snapflow.tui import TuiTabSpec, build_tui_tabs

    tabs = build_tui_tabs(extra_tabs=[TuiTabSpec(title="Whole Flow Demo", factory=lambda: whole_flow_tui_content(service))])

    class WholeFlowDemoApp(App):
        TITLE = "SnapFlow Whole Flow Demo"
        SUB_TITLE = f"SQLite runtime at {service.db_path.name}"
        DEFAULT_CSS = """
        TabbedContent {
            height: 1fr;
        }

        TabPane {
            height: 1fr;
        }

        #demo-runs-table,
        #runs-table,
        #dlq-table,
        #in-process-table,
        #blocked-table {
            height: 1fr;
        }

        #demo-run-details,
        #run-details,
        #dlq-details,
        #stage-details {
            height: 10;
            overflow: auto;
        }
        """

        def compose(self):
            yield Header()
            with Container():
                with TabbedContent():
                    for tab in tabs:
                        with TabPane(tab.title):
                            yield tab.factory()
            yield Footer()

        async def on_mount(self) -> None:
            await service.start()
            await service.ensure_seeded_demo_runs()

        async def on_unmount(self) -> None:
            await service.stop()

    return WholeFlowDemoApp()


async def run_scripted_demo(service: DemoWholeFlowService) -> None:
    try:
        await service.start()

        print("DB file:", service.db_path)
        print("Stages:")
        for stage in await service.admin.list_stages():
            print(" ", orjson.dumps(stage).decode("utf-8"))

        seed_results = await service.seed_requests(
            [
                SeedRequest(
                    correlation_id=DEFAULT_APPROVED_ID,
                    data={"text": "Approved customer document", "approved": True},
                    metadata={"labels": ["approved"]},
                ),
                SeedRequest(
                    correlation_id=DEFAULT_REVIEW_ID,
                    data={"text": "Needs operator approval", "approved": False},
                    metadata={"labels": ["manual-review"]},
                ),
                SeedRequest(
                    correlation_id=DEFAULT_APPROVED_ID,
                    data={"text": "Duplicate approved document", "approved": True},
                    metadata={"labels": ["duplicate"]},
                ),
            ],
            duplicate_policy=DuplicatePolicy.SKIP,
        )
        print("Seed results:")
        for result in seed_results:
            print(" ", orjson.dumps(result.model_dump()).decode("utf-8"))

        initial_statuses = {
            correlation_id: await service.wait_for_terminal_status(correlation_id)
            for correlation_id in [DEFAULT_APPROVED_ID, DEFAULT_REVIEW_ID]
        }
        print("Initial terminal statuses:", orjson.dumps(initial_statuses).decode("utf-8"))
        print("Queue depths after initial processing:", orjson.dumps(await service.admin.queue_depths()).decode("utf-8"))
        print("Run counts by stage:", orjson.dumps(await service.admin.count_runs_by_stage()).decode("utf-8"))

        issues_before = await service.check_integrity()
        print("Integrity issues before operator action:", len(issues_before))

        await service.print_snapshot(DEFAULT_APPROVED_ID, label="approved-before-restart")
        await service.print_snapshot(DEFAULT_REVIEW_ID, label="blocked-before-redrive")

        await service.approve_run(DEFAULT_REVIEW_ID, note="approved in whole-flow demo")
        await service.redrive_run(DEFAULT_REVIEW_ID, reason="approved by demo operator")
        await service.wait_for_terminal_status(DEFAULT_REVIEW_ID)

        await service.restart_from_review(DEFAULT_APPROVED_ID, reason="demo replay from review")
        await service.wait_for_terminal_status(DEFAULT_APPROVED_ID)

        issues_after = await service.check_integrity()
        print("Integrity issues after recovery:", len(issues_after))

        await service.print_snapshot(DEFAULT_APPROVED_ID, label="approved-after-restart")
        await service.print_snapshot(DEFAULT_REVIEW_ID, label="review-after-redrive")

        for correlation_id in [DEFAULT_APPROVED_ID, DEFAULT_REVIEW_ID]:
            events = await service.list_events(correlation_id)
            print(f"Runtime events for {correlation_id}:")
            for event in reversed(events):
                print(" ", orjson.dumps(event.model_dump(mode="json")).decode("utf-8"))
    finally:
        await service.stop()


def run_tui_demo(service: DemoWholeFlowService) -> None:
    os.environ["SNAPFLOW_TUI_DB"] = str(service.db_path)
    build_whole_flow_tui_app(service).run()


def main() -> None:
    args = parse_args()
    service = DemoWholeFlowService(args.db, reset_db=not args.keep_db)
    if args.tui:
        run_tui_demo(service)
        return
    asyncio.run(run_scripted_demo(service))


if __name__ == "__main__":
    main()