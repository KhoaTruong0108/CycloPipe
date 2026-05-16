from __future__ import annotations

import typer
from typer.testing import CliRunner

from snapflow.cli import build_cli


def test_build_cli_registers_plugin_commands() -> None:
    runner = CliRunner()

    def register_plugin(app: typer.Typer) -> None:
        plugin_app = typer.Typer()

        @plugin_app.command("ping")
        def ping() -> None:
            typer.echo("pong")

        app.add_typer(plugin_app, name="plugin")

    app = build_cli(plugins=[register_plugin])
    result = runner.invoke(app, ["plugin", "ping"])

    assert result.exit_code == 0
    assert "pong" in result.stdout