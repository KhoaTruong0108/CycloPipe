from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from enum import Enum
from typing import Any, Callable, Generic, TypeVar

import orjson
from pydantic import BaseModel, Field

from .runner.pipeline import PipelineRunner

T = TypeVar("T")


class SeedRequest(BaseModel, Generic[T]):
    data: T
    metadata: dict[str, Any] = Field(default_factory=dict)
    correlation_id: str | None = None
    initial_stage: str | None = None


class SeedResult(BaseModel):
    correlation_id: str
    status: str
    reason: str = ""


class DuplicatePolicy(str, Enum):
    SKIP = "skip"
    ERROR = "error"
    REPLACE = "replace"
    MERGE_METADATA = "merge_metadata"


class PipelineSeeder(ABC, Generic[T]):
    def __init__(self, runner: PipelineRunner) -> None:
        self.runner = runner

    @abstractmethod
    def build_data(self, **kwargs: Any) -> T:
        ...

    def build_metadata(self, **kwargs: Any) -> dict[str, Any]:
        return {}

    def build_seed_request(self, **kwargs: Any) -> SeedRequest[T]:
        return SeedRequest(
            data=self.build_data(**kwargs),
            metadata=self.build_metadata(**kwargs),
        )

    async def seed(self, **kwargs: Any) -> str:
        result = await self.seed_one(self.build_seed_request(**kwargs))
        return result.correlation_id

    async def seed_one(
        self,
        request: SeedRequest[T],
        *,
        duplicate_policy: DuplicatePolicy = DuplicatePolicy.ERROR,
    ) -> SeedResult:
        if request.correlation_id is None:
            correlation_id = await self.runner.enqueue_context(
                correlation_id=None,
                stage_id=request.initial_stage,
                data=request.data,
                metadata=request.metadata,
            )
            return SeedResult(correlation_id=correlation_id, status="seeded")

        existing_run = await self.runner._topology.store_backend.get_run(request.correlation_id)
        existing_context = await self.runner._topology.store_backend.load_context(request.correlation_id)
        if existing_run is None and existing_context is None:
            correlation_id = await self.runner.enqueue_context(
                correlation_id=request.correlation_id,
                stage_id=request.initial_stage,
                data=request.data,
                metadata=request.metadata,
            )
            return SeedResult(correlation_id=correlation_id, status="seeded")

        if duplicate_policy is DuplicatePolicy.SKIP:
            return SeedResult(
                correlation_id=request.correlation_id,
                status="duplicate",
                reason="duplicate policy=skip",
            )

        if duplicate_policy is DuplicatePolicy.ERROR:
            raise ValueError(f"duplicate correlation_id: {request.correlation_id}")

        metadata = dict(request.metadata)
        if duplicate_policy is DuplicatePolicy.MERGE_METADATA and existing_context is not None:
            metadata = {**existing_context.metadata, **metadata}

        correlation_id = await self.runner.enqueue_context(
            correlation_id=request.correlation_id,
            stage_id=request.initial_stage or (existing_context.current_stage if existing_context is not None else None),
            data=request.data,
            metadata=metadata,
        )
        return SeedResult(correlation_id=correlation_id, status="seeded", reason=f"duplicate policy={duplicate_policy.value}")

    async def seed_many(
        self,
        requests: list[SeedRequest[T]],
        *,
        duplicate_policy: DuplicatePolicy = DuplicatePolicy.ERROR,
    ) -> list[SeedResult]:
        results: list[SeedResult] = []
        for request in requests:
            try:
                result = await self.seed_one(request, duplicate_policy=duplicate_policy)
            except ValueError as exc:
                if duplicate_policy is DuplicatePolicy.ERROR:
                    correlation_id = request.correlation_id or ""
                    results.append(SeedResult(correlation_id=correlation_id, status="error", reason=str(exc)))
                    continue
                raise
            results.append(result)
        return results

    @classmethod
    def as_cli(cls, runner: PipelineRunner) -> Any:
        try:
            import typer
        except ImportError as exc:
            raise RuntimeError("typer is required to use PipelineSeeder.as_cli") from exc

        app = typer.Typer(help="Pipeline seeding commands")

        @app.command("seed")
        def seed(payload: str = typer.Option("{}", "--payload", help="JSON object passed as kwargs")) -> None:
            kwargs = orjson.loads(payload)
            if not isinstance(kwargs, dict):
                raise typer.BadParameter("--payload must decode into a JSON object")

            seeder = cls(runner)
            correlation_id = asyncio.run(seeder.seed(**kwargs))
            typer.echo(correlation_id)

        @app.command("seed-many")
        def seed_many(
            payload: str = typer.Option("[]", "--payload", help="JSON array of seed request objects"),
            duplicate_policy: DuplicatePolicy = typer.Option(DuplicatePolicy.ERROR, "--duplicate-policy"),
        ) -> None:
            items = orjson.loads(payload)
            if not isinstance(items, list):
                raise typer.BadParameter("--payload must decode into a JSON array")

            seeder = cls(runner)
            requests = [SeedRequest[T].model_validate(item) for item in items]
            results = asyncio.run(seeder.seed_many(requests, duplicate_policy=duplicate_policy))
            typer.echo(orjson.dumps([result.model_dump() for result in results]).decode("utf-8"))

        return app

    @classmethod
    def as_fastapi_dependency(cls, runner: PipelineRunner) -> Callable[..., Any]:
        seeder = cls(runner)

        async def dependency(**kwargs: Any) -> str:
            return await seeder.seed(**kwargs)

        return dependency
