from __future__ import annotations

import argparse
import importlib.util
import os
from pathlib import Path
from typing import Any


def _load_whole_flow_module():
    module_path = Path(__file__).resolve().with_name("demo_whole_flow.py")
    spec = importlib.util.spec_from_file_location("demo_whole_flow", module_path)
    if spec is None or spec.loader is None:
        raise RuntimeError("Failed to load demo_whole_flow module")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_whole_flow = _load_whole_flow_module()
DEFAULT_DB_PATH = Path("example/demo_outputs/demo_queue_control.sqlite3")
DEFAULT_APPROVED_ID = _whole_flow.DEFAULT_APPROVED_ID
DEFAULT_REVIEW_ID = _whole_flow.DEFAULT_REVIEW_ID
DemoWholeFlowService = _whole_flow.DemoWholeFlowService


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the queue control TUI demo")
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
    return parser.parse_args()


class DemoQueueControlService(DemoWholeFlowService):
    def __init__(self, db_path: Path, *, reset_db: bool) -> None:
        super().__init__(db_path, reset_db=reset_db)
        self._first_stage_id = self.topology.stages[0].id
        self._seed_counter = 0

    async def seed_message(self) -> object:
        self._seed_counter += 1
        return await self.seed_text(
            text=f"Queue control seeded payload {self._seed_counter}",
            approved=False,
            labels=["queue-control", "manual-review"],
            correlation_id=f"queue-control-{self._seed_counter:03d}",
        )

    async def approve_message(self, correlation_id: str) -> None:
        await self.approve_run(correlation_id, note="approved in queue control demo")
        try:
            await self.redrive_run(correlation_id, reason="approved from queue control demo")
        except RuntimeError:
            await self.restart_from_review(correlation_id, reason="approved from queue control demo")

    async def restart_message(self, correlation_id: str) -> None:
        await self.controller.restart_from_stage(
            correlation_id,
            self._first_stage_id,
            reset_attempt=True,
            clear_pending_dlq=True,
            reason="restarted from queue control demo",
        )

    async def get_details(self, correlation_id: str) -> dict[str, Any] | None:
        snapshot = await self.get_snapshot(correlation_id)
        events = [event.model_dump(mode="json") for event in await self.list_events(correlation_id)]
        return {
            "snapshot": snapshot,
            "runtime_events": list(reversed(events[-10:])),
        }


def build_queue_control_tui_app(service: DemoQueueControlService):
    try:
        from textual.app import App
        from textual.containers import Container
        from textual.widgets import Footer, Header, TabbedContent, TabPane
    except ImportError as exc:
        raise RuntimeError("textual package is required for the TUI") from exc

    from snapflow.tui import TuiTabSpec, build_tui_tabs
    from snapflow.tui.screens.queue_control import queue_control_content

    tabs = build_tui_tabs(
        extra_tabs=[TuiTabSpec(title="Queue Control", factory=lambda: queue_control_content(service))]
    )

    class QueueControlDemoApp(App):
        TITLE = "SnapFlow Queue Control Demo"
        SUB_TITLE = f"SQLite runtime at {service.db_path.name}"
        DEFAULT_CSS = """
        TabbedContent {
            height: 1fr;
        }

        TabPane {
            height: 1fr;
        }

        #queue-control-table,
        #runs-table,
        #dlq-table,
        #in-process-table,
        #blocked-table {
            height: 1fr;
        }

        #queue-control-details,
        #run-details,
        #dlq-details,
        #stage-details {
            width: 1fr;
        }

        #queue-control-details-pane {
            height: 14;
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

    return QueueControlDemoApp()


def run_tui_demo(service: DemoQueueControlService) -> None:
    os.environ["SNAPFLOW_TUI_DB"] = str(service.db_path)
    build_queue_control_tui_app(service).run()


def main() -> None:
    args = parse_args()
    service = DemoQueueControlService(args.db, reset_db=not args.keep_db)
    run_tui_demo(service)


if __name__ == "__main__":
    main()