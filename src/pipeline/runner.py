from __future__ import annotations

import asyncio
from time import perf_counter
from uuid import uuid4

from pipeline.config import PipelineConfig
from pipeline.gates import PassthroughGate
from pipeline.interfaces import Gate, PipelineQueue, Stage, StageStore
from pipeline.observability import get_logger, stage_span
from pipeline.queues import MemoryQueue
from pipeline.types import GateDecision, Message, RunRecord, RunStatus, StageResult


class AsyncPipelineRunner:
    def __init__(
        self,
        stages: list[Stage],
        store: StageStore,
        gates: dict[str, Gate] | None = None,
        queue_factory: callable | None = None,
        config: PipelineConfig | None = None,
    ) -> None:
        if not stages:
            raise ValueError("AsyncPipelineRunner requires at least one stage")

        self._config = config or PipelineConfig()
        self._store = store
        self._stages = stages
        self._stage_by_name = {stage.name: stage for stage in stages}
        if len(self._stage_by_name) != len(stages):
            raise ValueError("Stage names must be unique")

        self._order = [stage.name for stage in stages]
        self._next_stage = {
            stage.name: (self._order[index + 1] if index + 1 < len(self._order) else None)
            for index, stage in enumerate(stages)
        }

        provided_gates = gates or {}
        unknown_gate_sources = set(provided_gates) - set(self._stage_by_name)
        if unknown_gate_sources:
            raise ValueError(f"Unknown gate sources: {sorted(unknown_gate_sources)}")

        self._gates: dict[str, Gate] = {
            stage.name: provided_gates.get(stage.name, PassthroughGate()) for stage in stages
        }
        self._validate_loop_targets()

        factory = queue_factory or self._default_queue_factory
        self._queues: dict[str, PipelineQueue] = {
            stage.name: factory(stage.name) for stage in stages
        }

        self._logger = get_logger("pipeline.runner")
        self._worker_tasks: list[asyncio.Task[None]] = []
        self._started = False
        self._start_lock = asyncio.Lock()
        self._run_futures: dict[str, asyncio.Future[RunRecord]] = {}
        self._run_completion_lock = asyncio.Lock()

    def _default_queue_factory(self, _: str) -> PipelineQueue:
        return MemoryQueue(maxsize=self._config.memory_queue_maxsize)

    def _validate_loop_targets(self) -> None:
        known_stage_names = set(self._stage_by_name)
        for source_stage, gate in self._gates.items():
            loop_target = getattr(gate, "loop_target", None)
            if loop_target is not None and loop_target not in known_stage_names:
                raise ValueError(
                    f"Gate for stage '{source_stage}' references unknown loop target '{loop_target}'"
                )

            composite = getattr(gate, "gates", None)
            if isinstance(composite, list):
                for child in composite:
                    child_target = getattr(child, "loop_target", None)
                    if child_target is not None and child_target not in known_stage_names:
                        raise ValueError(
                            f"Gate for stage '{source_stage}' references unknown loop target '{child_target}'"
                        )

    async def start(self) -> None:
        async with self._start_lock:
            if self._started:
                return
            for stage in self._stages:
                for worker_index in range(stage.concurrency):
                    task = asyncio.create_task(
                        self._worker_loop(stage, worker_index),
                        name=f"pipeline:{stage.name}:{worker_index}",
                    )
                    self._worker_tasks.append(task)
            self._started = True

    async def shutdown(self) -> None:
        for task in self._worker_tasks:
            task.cancel()
        if self._worker_tasks:
            await asyncio.gather(*self._worker_tasks, return_exceptions=True)
        self._worker_tasks.clear()
        for queue in self._queues.values():
            await queue.close()
        self._started = False

    async def run(
        self,
        payload: object,
        *,
        run_id: str | None = None,
        metadata: dict[str, object] | None = None,
    ) -> str:
        await self.start()
        run_id = run_id or str(uuid4())
        message = Message(
            run_id=run_id,
            payload=payload,
            metadata=dict(metadata or {}),
            origin="caller",
        )
        future = self._run_futures.get(run_id)
        if future is None or future.done():
            self._run_futures[run_id] = asyncio.get_running_loop().create_future()
        await self._with_retry(self._store.set_status, run_id, RunStatus.RUNNING)
        await self._with_retry(self._queues[self._order[0]].put, message)
        return run_id

    async def wait_for_completion(
        self,
        run_id: str,
        timeout: float | None = None,
    ) -> RunRecord | None:
        future = self._run_futures.get(run_id)
        if future is None:
            return await self._store.get_status(run_id)
        if timeout is None:
            return await future
        return await asyncio.wait_for(future, timeout=timeout)

    async def run_until_complete(
        self,
        payload: object,
        *,
        run_id: str | None = None,
        metadata: dict[str, object] | None = None,
        timeout: float | None = None,
    ) -> RunRecord | None:
        actual_run_id = await self.run(payload, run_id=run_id, metadata=metadata)
        return await self.wait_for_completion(actual_run_id, timeout=timeout)

    async def _worker_loop(self, stage: Stage, worker_index: int) -> None:
        queue = self._queues[stage.name]
        while True:
            try:
                message = await queue.get()
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(self._config.wait_poll_interval_seconds)
                continue

            try:
                with stage_span(
                    "pipeline.stage",
                    stage_name=stage.name,
                    worker_index=worker_index,
                    run_id=message.run_id,
                    attempt=message.attempt,
                ):
                    await self._process_message(stage, message)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._logger.exception(
                    "runner.worker_unhandled_exception",
                    stage=stage.name,
                    run_id=message.run_id,
                    error=str(exc),
                )
                await self._complete_run(message.run_id, RunStatus.ERROR, str(exc))

    async def _process_message(self, stage: Stage, message: Message) -> None:
        started_at = perf_counter()
        try:
            result = await stage.execute(message)
        except Exception as exc:
            result = StageResult.fail(
                error=str(exc),
                error_type=exc.__class__.__name__,
            )

        duration_ms = (perf_counter() - started_at) * 1000.0
        result = result.model_copy(update={"duration_ms": duration_ms})
        await self._with_retry(
            self._store.save,
            message.run_id,
            stage.name,
            message.attempt,
            message.payload,
            result,
        )

        if not result.success:
            reason = result.error or f"Stage '{stage.name}' failed"
            await self._complete_run(message.run_id, RunStatus.ERROR, reason)
            return

        gate = self._gates[stage.name]
        gate_result = gate.evaluate(result, message)
        await self._with_retry(
            self._store.save_gate,
            message.run_id,
            stage.name,
            message.attempt,
            gate_result,
        )

        if gate_result.decision == GateDecision.BLOCK:
            await self._complete_run(message.run_id, RunStatus.BLOCKED, gate_result.reason)
            return

        if gate_result.decision == GateDecision.LOOP:
            loop_message = message.looped(result.output, origin=stage.name)
            await self._with_retry(self._queues[gate_result.loop_target].put, loop_message)
            return

        next_stage = self._next_stage[stage.name]
        if next_stage is None:
            await self._complete_run(message.run_id, RunStatus.COMPLETED, gate_result.reason)
            return

        next_message = message.next(result.output, origin=stage.name)
        await self._with_retry(self._queues[next_stage].put, next_message)

    async def _complete_run(self, run_id: str, status: RunStatus, reason: str = "") -> None:
        async with self._run_completion_lock:
            existing = await self._store.get_status(run_id)
            if existing is not None and existing.status in {
                RunStatus.COMPLETED,
                RunStatus.BLOCKED,
                RunStatus.ERROR,
            }:
                record = existing
            else:
                await self._with_retry(self._store.set_status, run_id, status, reason)
                record = await self._store.get_status(run_id)

            future = self._run_futures.get(run_id)
            if future is not None and not future.done() and record is not None:
                future.set_result(record)

    async def _with_retry(self, func: callable, *args: object) -> object:
        max_attempts = self._config.infrastructure_max_retries + 1
        for attempt in range(1, max_attempts + 1):
            try:
                return await func(*args)
            except Exception as exc:
                if attempt >= max_attempts:
                    raise
                delay = min(
                    self._config.infrastructure_retry_base_seconds * (2 ** (attempt - 1)),
                    self._config.infrastructure_retry_max_seconds,
                )
                self._logger.warning(
                    "runner.infrastructure_retry",
                    function=getattr(func, "__name__", repr(func)),
                    attempt=attempt,
                    delay_seconds=delay,
                    error=str(exc),
                )
                await asyncio.sleep(delay)