from __future__ import annotations

from snapflow.tui import TuiTabSpec, build_tui_tabs


def test_build_tui_tabs_appends_extra_tabs() -> None:
    extra = TuiTabSpec(title="Custom", factory=lambda: object())

    tabs = build_tui_tabs(extra_tabs=[extra])

    assert [tab.title for tab in tabs][-1] == "Custom"
    assert any(tab.title == "Dashboard" for tab in tabs)
    assert any(tab.title == "DLQ Browser" for tab in tabs)
    assert all(tab.title != "Stage Monitor" for tab in tabs)
    assert all(tab.title != "Queue Depths" for tab in tabs)
    assert all(tab.title != "Run Inspector" for tab in tabs)