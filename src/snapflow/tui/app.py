from __future__ import annotations


def create_tui_app():
    """Create the Textual app lazily so textual is optional at runtime."""
    try:
        from textual.app import App
        from textual.containers import Container
        from textual.widgets import Footer, Header, TabbedContent, TabPane

        from .screens.dashboard import dashboard_content
        from .screens.dlq_browser import dlq_browser_content
        from .screens.queue_depths import queue_depths_content
        from .screens.run_inspector import run_inspector_content
        from .screens.stage_monitor import stage_monitor_content
        from .store_provider import build_stage_monitor_provider_from_env
    except ImportError as exc:
        raise RuntimeError("textual package is required for the TUI") from exc

    class SnapflowTUI(App):
        TITLE = "SnapFlow TUI"
        SUB_TITLE = "Dashboard, queues, runs, and DLQ"
        DEFAULT_CSS = """
        TabbedContent {
            height: 1fr;
        }

        TabPane {
            height: 1fr;
        }

        #runs-table,
        #dlq-table,
        #in-process-table,
        #blocked-table {
            height: 1fr;
        }

        #run-details,
        #dlq-details,
        #stage-details {
            height: 8;
            overflow: auto;
        }
        """

        def compose(self):
            yield Header()
            with Container():
                with TabbedContent():
                    with TabPane("Stage Monitor"):
                        yield stage_monitor_content(build_stage_monitor_provider_from_env())
                    with TabPane("Dashboard"):
                        yield dashboard_content()
                    with TabPane("Queue Depths"):
                        yield queue_depths_content()
                    with TabPane("Run Inspector"):
                        yield run_inspector_content()
                    with TabPane("DLQ Browser"):
                        yield dlq_browser_content()
            yield Footer()

    return SnapflowTUI()
