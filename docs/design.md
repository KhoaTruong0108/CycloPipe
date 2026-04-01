# SnapFlow — High-Level Design

## Overview

SnapFlow is a generalized, reusable, event-driven pipeline framework. It separates the
**Framework Core** (the plumbing) from the **Project Implementation** (the business logic),
ensuring it is highly modular, observable, and easy to drop into new applications.

**Core principles:**
- **Event-driven & asynchronous** — stages communicate exclusively through queues; no stage directly calls another
- **Durable & recoverable** — a pipeline can crash and resume from the last successful stage via queue re-delivery
- **Payload-agnostic** — the framework routes, tracks, and persists a generic `StateContext[T]`; developers own the domain model schema
- **Declarative topology** — the flow of data is defined in a central configuration, not hardcoded inside workers

---

## 1. Core Data Model

### 1.1 StateContext (The Event Envelope)

The single object that flows through the entire pipeline, keyed by `correlation_id` in the
store. Each stage receives the full context and **updates only its designated fields** of
the domain model `T`, leaving every other field untouched. This is the core contract that
makes cross-stage routing safe.

```
StateContext[T]
├── correlation_id  str              — UUID, primary key; stable for the entire pipeline run
├── trace_id        str              — UUID, refreshed on every stage transition (distributed tracing)
├── current_stage   str              — name of the stage currently processing this context
├── attempt         int              — incremented each time a gate loops back; resets on PASS to next stage
├── data            T                — developer-owned domain model; each stage updates its section only
├── artifact_refs   list[ArtifactRef]— URIs to large binary outputs stored externally
├── metadata        dict[str, Any]   — arbitrary developer metadata (tags, source system, etc.)
├── created_at      datetime         — when the pipeline run was first seeded
└── updated_at      datetime         — when the context was last mutated by a stage
```

**Stage ownership of `data`:** By convention (enforced via code review / type hints), each
stage only writes to its designated fields. For example:

```
data: DocumentData
├── raw_text        str     ← owned by: ingest
├── word_count      int     ← owned by: ingest
├── confidence      float   ← owned by: enrich
├── sentiment       str     ← owned by: enrich
└── published_url   str     ← owned by: publish
```

If a gate loops back to `ingest`, the `ingest` executor runs again and overwrites `raw_text`
and `word_count`. `confidence` and `sentiment` (owned by `enrich`) are untouched until
`enrich` runs again in the next stage transition. There is no cross-contamination.

**ArtifactRef:**
```
ArtifactRef
├── uri          str  — storage location (file path, s3://bucket/key, etc.)
├── name         str  — human label (e.g. "output_pdf")
├── content_type str  — MIME type
├── size_bytes   int
└── stage_name   str  — the stage that produced this artifact
```

### 1.2 StageResult

Returned by every Executor. The framework inspects only `success`:
- `True` → pass the updated context to the gate for routing
- `False` → immediately route to the DLQ; gate is not consulted

```
StageResult[T]
├── success      bool
├── data         T | None  — updated domain model with this stage's fields filled in
├── error        str | None
├── error_type   str | None — maps to ErrorCategory for DLQ classification
└── duration_ms  float
```

### 1.3 Error Taxonomy

Used to classify why a context was dead-lettered. Raised as `BlockedError(reason, category)`
by gates or carried by `StageResult.error_type` when an executor fails.

```python
class ErrorCategory(Enum):
    VALIDATION       = "validation"       # data schema mismatch
    BUSINESS_RULE    = "business_rule"    # gate threshold not met
    INFRASTRUCTURE   = "infrastructure"  # queue / store / network failure
    TIMEOUT          = "timeout"          # stage exceeded time limit
    MAX_ATTEMPTS     = "max_attempts"     # loop counter exhausted
    UNKNOWN          = "unknown"
```

---

## 2. Executor Interface

The executor is the **developer-implemented compute unit** for a stage. It receives a
`StateContext[T]`, performs all domain logic, and returns a `StageResult[T]`. It has no
knowledge of queues, routing, or the framework lifecycle.

```python
class Executor(ABC, Generic[T]):
    @abstractmethod
    async def execute(self, ctx: StateContext[T]) -> StageResult[T]:
        """
        Execute business logic for this stage.

        Contract:
        - Read any field from ctx; mutate only this stage's designated fields in ctx.data.
        - Return StageResult.ok(updated_data) on success.
        - Return StageResult.fail(error, error_type) on a recoverable or expected failure.
        - Raise only on catastrophic errors; the framework will DLQ the context immediately.
        - Must be idempotent — the queue's visibility timeout means this may be called more
          than once for the same message if the process crashes mid-flight.
        """
        ...
```

`StageResult` factory helpers:

```python
# Success path — pass updated domain model to the gate
StageResult.ok(data: T, duration_ms: float = 0.0) -> StageResult[T]

# Failure path — skip the gate and route directly to the DLQ
StageResult.fail(error: str, error_type: str = ErrorCategory.UNKNOWN, duration_ms: float = 0.0) -> StageResult[T]
```

**Example:**

```python
class IngestExecutor(Executor[DocumentData]):
    async def execute(self, ctx: StateContext[DocumentData]) -> StageResult[DocumentData]:
        try:
            text = await fetch_document(ctx.metadata["source_id"])
        except DocumentNotFoundError as exc:
            return StageResult.fail(str(exc), ErrorCategory.VALIDATION)

        return StageResult.ok(ctx.data.model_copy(update={
            "raw_text":   text,
            "word_count": len(text.split()),
        }))
```

---

## 3. Gate Interface

The gate is a **sub-component of the StageController**, not a standalone service. It receives
the full `StateContext` after the executor runs and returns the name of the next stage to
route to. There is no `GateResult` model — the gate's decision is expressed through its
return value or by raising `BlockedError`.

**Separation of concerns — routing vs enrichment:**
The gate is a pure routing function. It reads the context but **never mutates it**. All
data enrichment — computing new field values, calling external APIs, transforming the domain
model — is the executor's job. This separation means gates are stateless, testable without
mocks, and reusable across different executors. A gate that modifies data blurs the line
between compute and control flow, making the pipeline harder to reason about and debug.

```python
class Gate(ABC):
    @abstractmethod
    def evaluate(self, ctx: StateContext) -> str | None:
        """
        Inspect the context and decide where to route next.

        Returns:
            str  — name of the stage to route to (any registered stage, including prior ones)
            None — pipeline is complete; mark run as COMPLETED

        Raises:
            BlockedError(reason, category) — send context to DLQ; mark run as BLOCKED
        """
        ...


class BlockedError(Exception):
    def __init__(self, reason: str, category: ErrorCategory = ErrorCategory.BUSINESS_RULE) -> None:
        self.reason = reason
        self.category = category
```

**Gate examples:**

```python
# Route to next stage if confidence is high enough; loop back to enrich if not
class ConfidenceGate(Gate):
    def evaluate(self, ctx: StateContext[DocumentData]) -> str | None:
        if ctx.data.confidence >= 0.8:
            return "publish"
        if ctx.attempt >= 3:
            raise BlockedError("confidence never reached threshold after 3 attempts",
                               ErrorCategory.MAX_ATTEMPTS)
        return "enrich"   # loop back to previous stage — safe because enrich owns its fields


# Loop back to ingest if the source document was updated since we first ingested it
class FreshnessGate(Gate):
    def evaluate(self, ctx: StateContext[DocumentData]) -> str | None:
        if document_was_updated(ctx.data.source_id, ctx.created_at):
            return "ingest"   # re-ingest with fresh data
        return "validate"
```

---

## 4. Pipeline Configuration

`PipelineConfig` is a first-class object instantiated once and passed to the `Topology`. It
holds all runtime settings that apply across the pipeline — infrastructure behaviour,
timeouts, and project-specific clients. Developers subclass it to attach domain-specific
dependencies (LLM clients, HTTP sessions, feature flags) so executors can access them
without global state or dependency injection frameworks.

```python
class PipelineConfig(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="SNAPFLOW_", extra="ignore")

    # Worker polling
    poll_interval_ms:           int   = 500     # how often idle workers check the queue
    visibility_timeout_ms:      int   = 30_000  # how long a claimed message stays invisible

    # Infrastructure retry (queue / store transient failures)
    infra_max_retries:          int   = 3
    infra_retry_base_ms:        int   = 100
    infra_retry_max_ms:         int   = 5_000

    # Stage execution
    default_stage_timeout_ms:   int   = 60_000  # overridden per-stage in StageNode
    default_concurrency:        int   = 1        # overridden per-stage in StageNode

    # Drain shutdown
    drain_timeout_seconds:      int   = 30
```

**Extending for project-specific dependencies:**

```python
class MyPipelineConfig(PipelineConfig):
    # LLM client — shared across all executor instances
    llm_client: OpenAIClient = Field(default_factory=OpenAIClient)

    # External API session
    http_session: aiohttp.ClientSession = Field(default_factory=aiohttp.ClientSession)

    class Config:
        arbitrary_types_allowed = True  # allow non-Pydantic types as fields
```

Executors receive the config via constructor injection when the runner instantiates them:

```python
class EnrichExecutor(Executor[DocumentData]):
    def __init__(self, config: MyPipelineConfig) -> None:
        self.llm = config.llm_client

    async def execute(self, ctx: StateContext[DocumentData]) -> StageResult[DocumentData]:
        score = await self.llm.score(ctx.data.raw_text)
        ...
```

The `PipelineRunner` reads `config.default_concurrency` and `config.default_stage_timeout_ms`
as fallbacks when a `StageNode` does not set them explicitly.

---

## 5. Pipeline Topology (Orchestrator)

The topology is the single source of truth for how stages are wired together. Developers
define it once; the `PipelineRunner` reads it to create workers, queues, and routing tables.

### 5.1 StageNode

```python
StageNode(
    id          = "enrich",
    executor    = EnrichExecutor,     # class, not instance — runner instantiates per worker
    gate        = ConfidenceGate(),   # optional; defaults to PassthroughGate (routes to next stage)
    concurrency = 2,                  # number of parallel workers for this stage
    dlq         = "enrich_dlq",      # overrides topology-level default_dlq
    timeout_ms  = 30_000,            # optional per-stage execution timeout
)
```

Note: `max_attempts` is **not** on the node — it is the gate's responsibility to count
`ctx.attempt` and raise `BlockedError` when the limit is reached. This keeps the framework
logic out of the topology config.

### 5.2 Topology

```python
Topology(
    stages = [
        StageNode(id="ingest",    executor=IngestExecutor),
        StageNode(id="enrich",    executor=EnrichExecutor, gate=ConfidenceGate()),
        StageNode(id="publish",   executor=PublishExecutor),
    ],
    edges = [                       # explicit DAG edges (V1: linear implied by stage order,
        ("ingest",  "enrich"),      # but declared explicitly for future DAG support)
        ("enrich",  "publish"),
    ],
    default_dlq   = "global_dlq",
    queue_backend = SQLiteQueueAdapter("./pipeline.db"),
    store_backend = SQLiteStoreAdapter("./pipeline.db"),
)
```

The runner validates all gate return values against the registered stage IDs at startup.
Returning an unknown stage name from a gate raises a configuration error immediately.

---

## 6. Stage Controller

The framework-provided wrapper that handles pull, execute, and route. One `StageController`
is instantiated per worker (i.e., `concurrency` controllers per stage).

```
StageController
│
├── 1. MessagePoller
│       Polls the stage's input queue for messages.
│       Claims each message atomically with a visibility timeout.
│       Holds the claim until the controller calls ack() or nack().
│
├── 2. Executor (developer logic)
│       Receives full StateContext[T].
│       Updates only its designated fields in ctx.data.
│       Returns StageResult[T] with the updated data.
│       Has no knowledge of queues, routing, or the framework lifecycle.
│
└── 3. Gate (routing sub-component)
        Receives the updated StateContext after executor completes.
        Returns next stage name → enqueue there
        Returns None            → mark run COMPLETED
        Raises BlockedError     → enqueue DLQ, mark run BLOCKED
```

### 6.1 MessagePoller

The `MessagePoller` wraps the `QueueAdapter` with a continuous polling loop and manages the
full claim lifecycle for a single stage worker.

```python
class MessagePoller:
    """
    Polls a single queue for messages and manages visibility-timeout based claiming.

    Each StageController owns one MessagePoller. The poller claims one message at a
    time, hands it to the controller's processing loop, then acks or nacks based on
    the outcome. For long-running executors it renews the visibility timeout in the
    background so the message never becomes visible to another worker mid-execution.
    """

    def __init__(
        self,
        queue:                 QueueAdapter,
        queue_name:            str,
        visibility_timeout_ms: int,
        poll_interval_ms:      int,
    ) -> None: ...

    async def claim_next(self) -> tuple[str, str] | None:
        """
        Atomically claim one message from the queue.

        Returns (correlation_id, claim_id), or None if the queue is empty.
        Sleeps poll_interval_ms between empty polls to avoid busy-waiting.
        """
        ...

    async def ack(self, claim_id: str) -> None:
        """Permanently delete the message (processing completed successfully)."""
        ...

    async def nack(self, claim_id: str) -> None:
        """Release the claim immediately so another worker can re-claim it."""
        ...
```

### 6.2 Processing Sequence (per message)

```
1. (correlation_id, claim_id) = poller.claim_next()         — blocks until a message arrives; sets visibility timeout
2. ctx = store.load_context(correlation_id)                 — fetch latest context from store
3. result = executor.execute(ctx)                           — developer logic; updates ctx.data
4. ctx = ctx.with_data(result.data)                         — produce updated context (immutable copy)
5. store.save_context(ctx)                                  — persist enriched context
6. next_stage = gate.evaluate(ctx)                          — routing decision (or BlockedError)
7. router.dispatch(next_stage, correlation_id, ctx)         — enqueue to next stage / DLQ
8. poller.ack(claim_id)                                     — delete from current queue
```

**Crash recovery via message re-delivery:**
If the process crashes at any point between steps 1 and 8, the visibility timeout expires
and the message is automatically re-delivered to another (or the same) worker. No explicit
write-ahead checkpoints are needed — the queue's visibility timeout is the recovery
primitive. Executors must be idempotent; this is the developer's responsibility.

**Crash between 7 and 8:** The message is re-delivered; the executor re-runs on the context
already saved in step 5 and produces the same result. `router.dispatch` is called again —
safe because `put` to an already-enqueued stage is idempotent within the same stage cycle
(or the downstream executor is idempotent — developer's responsibility).

---

## 7. Queue Adapter Interface

Queues carry only the `correlation_id` (and the target stage name). The full `StateContext`
lives in the store — queues are lightweight routing signals, not data buses.

```python
class QueueAdapter(ABC):
    async def put(self, queue_name: str, correlation_id: str) -> None: ...

    # Atomically claims one message. Returns (correlation_id, claim_id) or None if empty.
    # claim_id is backend-specific: SQLite row id, Redis entry id, SQS receipt handle.
    # The message stays invisible to other workers until ack() or timeout expires.
    async def claim(self, queue_name: str, visibility_timeout_ms: int = 30_000) -> tuple[str, str] | None: ...

    # Permanently delete the message (successful processing).
    async def ack(self, claim_id: str) -> None: ...

    # Release the message back immediately (explicit nack / processing failure).
    async def nack(self, claim_id: str) -> None: ...

    async def depth(self, queue_name: str) -> int: ...
    async def close(self) -> None: ...
```

---

## 8. DLQ

The Dead Letter Queue captures contexts that the pipeline cannot process — either because an
executor returned `StageResult.fail(...)`, or because a gate raised `BlockedError`. Rather
than a raw queue, each DLQ entry is a **structured record** persisted in the `StoreAdapter`,
queryable and redrivable.

### 8.1 DLQEntry Model

```python
class DLQEntry(BaseModel):
    id:               str            # UUID; primary key for redrive / inspect operations
    queue_name:       str            # the DLQ name declared in StageNode or topology default
    correlation_id:   str            # links back to the originating pipeline run
    stage_name:       str            # the stage that failed or blocked
    attempt:          int            # ctx.attempt value at time of failure
    error_category:   ErrorCategory  # VALIDATION | BUSINESS_RULE | INFRASTRUCTURE | ...
    error_message:    str            # human-readable reason from StageResult or BlockedError
    context_snapshot: StateContext   # full StateContext at the moment of DLQ-ing
    created_at:       datetime
    redriven_at:      datetime | None  # None until explicitly redriven
```

### 8.2 Routing to the DLQ

The `Router` sends a context to the DLQ under two conditions:

| Trigger | Source |
| :--- | :--- |
| `StageResult.success == False` | Executor returned a failure result; gate is skipped |
| `gate.evaluate()` raises `BlockedError` | Gate decided the context cannot proceed |

In both cases the `Router`:
1. Calls `store.record_dlq(entry)` to persist the structured record
2. Calls `store.set_run_status(correlation_id, RunStatus.BLOCKED, reason=...)`
3. Does **not** enqueue to any stage input queue — the context is at rest in the store

### 8.3 Redrive

Redriving re-enqueues the `correlation_id` to the failed stage's input queue and resets
`ctx.attempt` to `0`. The full context snapshot stored in the DLQ entry lets operators
inspect the exact state that caused the failure before deciding to redrive. The entry is
marked with `redriven_at` once redriven.

```bash
# Redrive a single DLQ entry
snapflow dlq redrive <dlq_entry_id>

# Redrive all entries for a specific pipeline run
snapflow dlq redrive <queue_name> --filter correlation_id=<id>

# Redrive up to N entries from a queue
snapflow dlq redrive <queue_name> --limit 10
```

---

## 9. Store Adapter Interface

The store is the authoritative source for `StateContext` and run status. Queues are ephemeral
routing signals; the store is the system of record.

```python
class StoreAdapter(ABC):
    # Context lifecycle
    async def save_context(self, ctx: StateContext) -> None: ...
    async def load_context(self, correlation_id: str) -> StateContext | None: ...

    # Run status
    async def create_run(self, correlation_id: str, metadata: dict) -> None: ...
    async def set_run_status(self, correlation_id: str, status: RunStatus, reason: str = "") -> None: ...
    async def get_run(self, correlation_id: str) -> RunRecord | None: ...
    async def list_runs(self, status: RunStatus | None, limit: int, offset: int) -> list[RunRecord]: ...

    # DLQ records (queryable, persistent)
    async def record_dlq(self, entry: DLQEntry) -> None: ...
    async def list_dlq(self, queue_name: str, limit: int, offset: int) -> list[DLQEntry]: ...
    async def mark_redriven(self, dlq_entry_id: str) -> None: ...
```

### 9.1 Persistence Schema

```sql
-- The enriched context — updated by each stage as it processes
CREATE TABLE pipeline_contexts (
    correlation_id  TEXT PRIMARY KEY,
    current_stage   TEXT NOT NULL,
    attempt         INTEGER NOT NULL DEFAULT 1,
    data            TEXT NOT NULL,            -- JSON-serialized domain model T
    artifact_refs   TEXT NOT NULL DEFAULT '[]',
    metadata        TEXT NOT NULL DEFAULT '{}',
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);

-- Run-level status tracking
CREATE TABLE pipeline_runs (
    correlation_id  TEXT PRIMARY KEY REFERENCES pipeline_contexts(correlation_id),
    status          TEXT NOT NULL,            -- running | completed | blocked | error
    reason          TEXT NOT NULL DEFAULT '',
    started_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);

-- DLQ records — queryable, not just a raw queue
CREATE TABLE dlq_messages (
    id              TEXT PRIMARY KEY,         -- UUID
    queue_name      TEXT NOT NULL,
    correlation_id  TEXT NOT NULL,
    stage_name      TEXT NOT NULL,
    attempt         INTEGER NOT NULL,
    error_category  TEXT NOT NULL,
    error_message   TEXT NOT NULL,
    context_snapshot TEXT NOT NULL,           -- full StateContext at time of blocking
    created_at      TEXT NOT NULL,
    redriven_at     TEXT                      -- NULL until redriven
);

CREATE INDEX idx_dlq_queue    ON dlq_messages (queue_name, redriven_at);
CREATE INDEX idx_dlq_run      ON dlq_messages (correlation_id);
CREATE INDEX idx_runs_status  ON pipeline_runs (status, updated_at);
```

---

## 10. Artifact Registry

An interface for managing large binary outputs so they are never embedded in the context.

```python
class ArtifactRegistry(ABC):
    # Save raw bytes; returns an ArtifactRef (with stage_name set) appended to ctx.artifact_refs
    async def save(self, data: bytes, name: str, content_type: str,
                   correlation_id: str, stage_name: str) -> ArtifactRef: ...

    # Load by URI
    async def load(self, uri: str) -> bytes: ...

    # Delete by URI (e.g. cleanup after pipeline completes)
    async def delete(self, uri: str) -> None: ...
```

Executors call the registry and append the returned `ArtifactRef` to `ctx.artifact_refs`
before returning their `StageResult`. The framework persists the updated context including
the ref.

---

## 11. Loop Policy

Cross-stage looping is **safe by design** because of the stage ownership contract: each stage
only writes to its designated fields of the domain model. When a gate routes back to a
previous stage, that stage rewrites its fields cleanly, and the stages that run after it
overwrite their own fields in turn.

**Example — looping back two stages:**

```
Pipeline: ingest → enrich → validate

validate's gate detects stale source data → returns "ingest"

ingest runs again:
  writes: raw_text, word_count          ← its fields, fresh values
  ignores: confidence, sentiment         ← untouched (stale until enrich runs)

enrich runs again:
  writes: confidence, sentiment          ← overwrites previous values
  ignores: raw_text, word_count          ← already fresh from ingest

validate runs again:
  evaluates updated confidence           ← correct; no corruption
```

There is no need for payload history or rollback because there is nothing to roll back —
each re-run simply overwrites the fields it owns with fresh values.

**Constraints the runner enforces:**
- The gate's returned stage name must be a registered stage in the topology (checked at startup)
- `ctx.attempt` is incremented each time the gate loops; gates are responsible for checking
  this and raising `BlockedError(category=ErrorCategory.MAX_ATTEMPTS)` when the limit is reached
- A loop to a *later* stage (skipping stages) is permitted but the developer must ensure
  the skipped stages' fields are pre-populated or optional in the domain model

---

## 12. Developer Experience Layer

### 12.1 Pipeline Seeder (base class)

```python
class PipelineSeeder(ABC, Generic[T]):
    def __init__(self, runner: PipelineRunner[T]) -> None: ...

    @abstractmethod
    def build_data(self, **kwargs) -> T: ...

    async def seed(self, **kwargs) -> str:
        data = self.build_data(**kwargs)
        return await self.runner.run(data)

    # Exposes self.seed() as a Typer CLI command automatically
    @classmethod
    def as_cli(cls, runner: PipelineRunner[T]) -> typer.Typer: ...

    # Returns a FastAPI dependency that calls self.seed()
    @classmethod
    def as_fastapi_dependency(cls, runner: PipelineRunner[T]) -> Callable: ...
```

### 12.2 Local Dev Runner

Two distinct modes for running a stage during development:

---

**Mode 1 — Live mode:** Starts the stage worker normally. It connects to the real queue
backend (or local SQLite) and begins polling for messages, exactly as it would in production.
Useful for end-to-end testing with a running pipeline or consuming real seeded events.

```bash
# Start the enrich worker, polling the local SQLite queue
snapflow dev worker enrich --store ./dev.db

# Start with a specific queue backend
snapflow dev worker enrich --store ./dev.db --queue redis://localhost:6379/0
```

The worker runs until interrupted (Ctrl+C), processes every message it claims from the
queue, and writes results to the store.

---

**Mode 2 — Inject mode:** Bypasses the queue entirely. Feeds a mock `StateContext` JSON
file directly into the executor. Useful for iterating on business logic in isolation without
needing a running pipeline or seeded events.

```bash
# Run a single stage with a mock JSON StateContext
snapflow dev inject enrich --input ./mocks/enrich_context.json

# Persist the result to a local store for TUI inspection
snapflow dev inject enrich --input ./mocks/enrich_context.json --store ./dev.db

# Pretty-print the StageResult
snapflow dev inject enrich --input ./mocks/enrich_context.json --pretty
```

The inject harness:
1. Loads the JSON file as a `StateContext`
2. Instantiates the Executor directly (no worker, no queue)
3. Calls `executor.execute(ctx)`, then runs the gate on the result
4. Prints the updated `StateContext` and routing decision
5. Optionally writes the updated context to the store for TUI inspection

### 12.3 CLI Operations

```bash
# Queue commands
snapflow queue depth   <queue_name>
snapflow queue inspect <queue_name> [--limit 20]
snapflow queue purge   <queue_name> [--confirm]

# DLQ commands
snapflow dlq list    <queue_name> [--limit 20]
snapflow dlq show    <dlq_entry_id>
snapflow dlq redrive <dlq_entry_id>
snapflow dlq redrive <queue_name> [--filter correlation_id=<id>] [--limit 10]
snapflow dlq purge   <queue_name> [--confirm]

# Run commands
snapflow runs list   [--status running|completed|blocked|error] [--limit 50]
snapflow runs show   <correlation_id>   # full timeline: stage transitions + context evolution
snapflow runs cancel <correlation_id>   # marks as error; no in-flight message recall
```

### 12.4 Observability TUI (Textual)

Four screens, navigable by tab:

| Screen | Content |
| :--- | :--- |
| **Dashboard** | Active run count, completion rate, error rate (last 5 min / 1 hr) |
| **Queue Depths** | Live bar chart per queue; updates every 2 s via store poll |
| **Run Inspector** | Searchable table of runs; click to expand stage-by-stage timeline with context diffs |
| **DLQ Browser** | List of dead-lettered contexts; redrive or inspect domain data inline |

The TUI reads exclusively from the `StoreAdapter` — it does not touch queues directly.

---

## 13. Module Layout

```
src/snapflow/
├── core/
│   ├── context.py        # StateContext[T], ArtifactRef
│   ├── result.py         # StageResult[T], ErrorCategory, BlockedError
│   └── topology.py       # Topology, StageNode, Edge
├── interfaces/
│   ├── executor.py       # Executor[T] ABC
│   ├── gate.py           # Gate ABC  (returns str | None, raises BlockedError)
│   ├── queue.py          # QueueAdapter ABC (claim / ack / nack)
│   ├── store.py          # StoreAdapter ABC
│   └── artifact.py       # ArtifactRegistry ABC
├── controller/
│   ├── poller.py         # MessagePoller (visibility timeout + claim lifecycle)
│   ├── router.py         # Router (dispatches correlation_id to target queue or DLQ)
│   └── worker.py         # StageController (ties poller + executor + gate + router)
├── runner/
│   └── pipeline.py       # PipelineRunner (reads Topology, spawns workers, validates gates)
├── adapters/
│   ├── queues/
│   │   ├── memory.py     # In-process (testing / single-process; no visibility timeout needed)
│   │   ├── sqlite.py     # Durable, visibility-timeout via locked_until column
│   │   ├── redis.py      # Redis Streams + XAUTOCLAIM for visibility timeout
│   │   ├── sqs.py        # AWS SQS (receipt handle = claim_id)
│   │   ├── rabbitmq.py   # AMQP via aio-pika
│   │   └── kafka.py      # Apache Kafka via aiokafka
│   ├── stores/
│   │   ├── sqlite.py     # aiosqlite
│   │   └── postgres.py   # asyncpg
│   └── artifacts/
│       ├── local.py      # pathlib; stores files under a configurable base dir
│       └── s3.py         # aiobotocore
├── gates/
│   ├── passthrough.py    # always routes to next stage (default)
│   ├── threshold.py      # loops if a numeric field is below minimum
│   ├── approval.py       # blocks until external signal (human-in-the-loop)
│   └── composite.py      # AND / OR composition of other gates
├── seeder.py             # PipelineSeeder[T] base class
├── cli/
│   ├── main.py           # Typer app root
│   ├── queue_cmds.py
│   ├── dlq_cmds.py
│   ├── run_cmds.py
│   └── dev_cmds.py
├── tui/
│   ├── app.py            # Textual App root
│   ├── screens/
│   │   ├── dashboard.py
│   │   ├── queue_depths.py
│   │   ├── run_inspector.py
│   │   └── dlq_browser.py
│   └── widgets/          # reusable Textual widgets
└── testing/
    ├── fixtures.py       # pytest fixtures: in-memory runner, fake store, fake queue
    ├── assertions.py     # assert_stage_passed(), assert_run_completed(), etc.
    └── mock_executor.py  # ConfigurableExecutor for unit tests
```

---

## 14. SQLite Queue Design

The SQLite queue uses a table as a durable queue with **visibility timeout** — the same
mechanism used by SQS. Queue messages contain only the `correlation_id`; the domain data
lives in `pipeline_contexts`.

```sql
CREATE TABLE queue_messages (
    id              TEXT PRIMARY KEY,     -- UUID
    queue_name      TEXT NOT NULL,
    correlation_id  TEXT NOT NULL,        -- pointer to pipeline_contexts
    visible_at      REAL NOT NULL,        -- epoch; worker skips rows where now() < visible_at
    locked_until    REAL,                 -- set when a worker claims the message
    delivery_count  INTEGER NOT NULL DEFAULT 0,
    created_at      REAL NOT NULL
);

CREATE INDEX idx_queue_claim ON queue_messages (queue_name, visible_at, locked_until);
```

**Claim operation (atomic):**
```sql
UPDATE queue_messages
SET locked_until   = unixepoch('now') + :timeout_seconds,
    delivery_count = delivery_count + 1
WHERE id = (
    SELECT id FROM queue_messages
    WHERE queue_name = :queue_name
      AND visible_at <= unixepoch('now')
      AND (locked_until IS NULL OR locked_until < unixepoch('now'))
    ORDER BY visible_at
    LIMIT 1
)
RETURNING id, correlation_id, delivery_count;
```

**Ack:** `DELETE FROM queue_messages WHERE id = :claim_id`

**Nack:** `UPDATE queue_messages SET locked_until = NULL WHERE id = :claim_id`

If a worker crashes mid-process, `locked_until` expires and another worker claims the message
on the next poll cycle. No external coordination required.

---

## 15. Tech Stack

| Component | Library | Notes |
| :--- | :--- | :--- |
| **Language** | Python 3.12+ | `TypeVar`, `Self`, `TypeAlias`, `type X = Y` generics |
| **Data models** | `pydantic` v2 | `StateContext[T]` via `Generic[T]`; strict validation |
| **Settings** | `pydantic-settings` | `SNAPFLOW_` env prefix |
| **Async runtime** | `asyncio` | Standard library; `anyio` considered but adds complexity |
| **JSON** | `orjson` | Fast serialization for context storage and queue payloads |
| **Structured logging** | `structlog` | Already in use; key=value log lines |
| **Tracing / metrics** | `opentelemetry-api` | Already in use; backend-agnostic |
| **SQLite queue+store** | `aiosqlite` | Zero external deps for local dev |
| **Postgres store** | `asyncpg` | Fastest async Postgres driver |
| **Redis queue** | `redis[asyncio]` ≥5.0 | Redis Streams + XAUTOCLAIM for visibility timeout |
| **SQS queue** | `aiobotocore` | Async AWS SDK |
| **RabbitMQ queue** | `aio-pika` | Mature async AMQP |
| **Kafka queue** | `aiokafka` | Consumer groups map naturally to per-stage workers |
| **S3 artifacts** | `aiobotocore` | Shared dep with SQS |
| **CLI** | `typer` | Type-annotated Click; auto-generates `--help` |
| **TUI** | `textual` | Reactive component model; CSS-styled terminal UI |
| **Testing** | `pytest` + `pytest-asyncio` | Already in use |

### 15.1 Optional Dependency Groups

```toml
[project.optional-dependencies]
sqlite   = ["aiosqlite>=0.20"]
redis    = ["redis[asyncio]>=5.0"]
sqs      = ["aiobotocore>=2.13"]
rabbitmq = ["aio-pika>=9.0"]
kafka    = ["aiokafka>=0.11"]
postgres = ["asyncpg>=0.29"]
s3       = ["aiobotocore>=2.13"]
cli      = ["typer>=0.12"]
tui      = ["textual>=0.60"]
all      = ["snapflow[sqlite,redis,postgres,cli,tui]"]
dev      = ["snapflow[all]", "pytest>=8.2", "pytest-asyncio>=0.24", "ruff", "mypy"]
```

---

## 16. Graceful Shutdown

The `PipelineRunner` supports two shutdown modes:

| Mode | Behaviour |
| :--- | :--- |
| **Drain** | Stop accepting new runs; allow in-flight messages to complete; then close queues |
| **Hard stop** | Cancel all worker tasks immediately; in-flight messages re-appear after visibility timeout expires |

```python
await runner.shutdown(mode="drain", timeout_seconds=30)
await runner.shutdown(mode="hard")
```

---

## 17. What Developers Write

When starting a new project with SnapFlow, a developer writes exactly three things:

**1. Domain model (Pydantic) — one model aggregating all stage outputs**
```python
class DocumentData(BaseModel):
    # owned by: ingest
    raw_text:    str = ""
    word_count:  int = 0

    # owned by: enrich
    confidence:  float = 0.0
    sentiment:   str = ""

    # owned by: publish
    published_url: str = ""
```

**2. Executor classes — each touches only its fields**
```python
class IngestExecutor(Executor[DocumentData]):
    async def execute(self, ctx: StateContext[DocumentData]) -> StageResult[DocumentData]:
        text = fetch_document(ctx.metadata["source_id"])
        return StageResult.ok(ctx.data.model_copy(update={
            "raw_text":   text,
            "word_count": len(text.split()),
        }))


class EnrichExecutor(Executor[DocumentData]):
    async def execute(self, ctx: StateContext[DocumentData]) -> StageResult[DocumentData]:
        score = run_model(ctx.data.raw_text)
        return StageResult.ok(ctx.data.model_copy(update={
            "confidence": score.confidence,
            "sentiment":  score.sentiment,
        }))


class ConfidenceGate(Gate):
    def evaluate(self, ctx: StateContext[DocumentData]) -> str | None:
        if ctx.data.confidence >= 0.8:
            return "publish"
        if ctx.attempt >= 3:
            raise BlockedError("confidence never reached threshold", ErrorCategory.MAX_ATTEMPTS)
        return "enrich"    # loop back — safe; enrich only overwrites its own fields
```

**3. Topology definition**
```python
topology = Topology(
    stages=[
        StageNode(id="ingest",  executor=IngestExecutor),
        StageNode(id="enrich",  executor=EnrichExecutor, gate=ConfidenceGate()),
        StageNode(id="publish", executor=PublishExecutor),
    ],
    default_dlq   = "global_dlq",
    queue_backend = SQLiteQueueAdapter("./pipeline.db"),
    store_backend = SQLiteStoreAdapter("./pipeline.db"),
)

runner = PipelineRunner(topology)
```

The framework handles everything else: worker lifecycle, queue polling, ack/nack,
context persistence, DLQ routing, and observability.

---

## 18. Open Questions

| Question | Decision |
| :--- | :--- |
| DAG branching (A → B and C simultaneously) | **V1: linear only.** `edges` field exists in schema; multi-output routing deferred. |
| Exactly-once vs at-least-once delivery | **At-least-once.** Idempotent executors are the developer's responsibility. |
| Distributed workers across machines | **V1: single process.** Redis/SQS backends enable multi-process naturally; no extra coordination needed. |
| Schema migration for domain model `T` | **Out of scope for V1.** Pydantic's `model_validate` with `extra='allow'` provides forward compatibility. |
| Skip-forward loops (routing to a later stage) | **Permitted.** Skipped stages' fields must be optional or pre-populated; developer's responsibility. |
