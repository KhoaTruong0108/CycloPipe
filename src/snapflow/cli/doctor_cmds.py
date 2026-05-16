from __future__ import annotations

import asyncio

import orjson
import typer

from ..integrity import IntegrityChecker, IntegrityIssue

doctor_app = typer.Typer(help="Runtime integrity diagnostics")


@doctor_app.callback(invoke_without_command=True)
def doctor(
    ctx: typer.Context,
    json_output: bool = typer.Option(False, "--json", help="Render issues as JSON"),
    db: str = typer.Option("pipeline.db", "--db", help="SQLite database path"),
) -> None:
    if ctx.invoked_subcommand is not None:
        return

    issues = asyncio.run(IntegrityChecker(db_path=db).run_all())
    _emit_issues(issues, json_output=json_output)


@doctor_app.command("run")
def doctor_run(
    correlation_id: str,
    json_output: bool = typer.Option(False, "--json", help="Render issues as JSON"),
    db: str = typer.Option("pipeline.db", "--db", help="SQLite database path"),
) -> None:
    issues = asyncio.run(IntegrityChecker(db_path=db).run_all(correlation_id=correlation_id))
    _emit_issues(issues, json_output=json_output)


def _emit_issues(issues: list[IntegrityIssue], *, json_output: bool) -> None:
    if json_output:
        typer.echo(orjson.dumps([issue.model_dump() for issue in issues]).decode("utf-8"))
        return

    if not issues:
        typer.echo("No integrity issues found")
        return

    for issue in issues:
        typer.echo(
            "severity={severity} category={category} correlation_id={correlation_id} message={message} action={action}".format(
                severity=issue.severity,
                category=issue.category,
                correlation_id=issue.correlation_id or "-",
                message=issue.message,
                action=issue.recommended_action,
            )
        )