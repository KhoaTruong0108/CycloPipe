from __future__ import annotations

from typing import Callable, Any

from pydantic import BaseModel, ConfigDict


class TuiTabSpec(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    title: str
    factory: Callable[[], Any]


def build_tui_tabs(extra_tabs: list[TuiTabSpec] | None = None) -> list[TuiTabSpec]:
    from .screens.dashboard import dashboard_content
    from .screens.dlq_browser import dlq_browser_content

    tabs = [
        TuiTabSpec(title="Dashboard", factory=dashboard_content),
        TuiTabSpec(title="DLQ Browser", factory=dlq_browser_content),
    ]
    return tabs + list(extra_tabs or [])


def create_tui_app(extra_tabs: list[TuiTabSpec] | None = None):
    """Create the Textual app lazily so textual is optional at runtime."""
    try:
        from textual.app import App
        from textual.containers import Container
        from textual.widgets import Footer, Header, TabbedContent, TabPane
    except ImportError as exc:
        raise RuntimeError("textual package is required for the TUI") from exc

    tabs = build_tui_tabs(extra_tabs)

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
        #queue-control-table,
        #dlq-table,
        #blocked-table {
            height: 1fr;
        }

        #run-details,
        #dlq-details,
        #queue-control-details {
            width: 1fr;
        }

        #queue-control-details-pane {
            height: 8;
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

    return SnapflowTUI()
