I’m switching from implementation to architecture and will outline practical options for adding manual approval to Snapflow, ordered from low-disruption to more native runtime support.A workable manual approval design for Snapflow should treat approval as a first-class runtime state, not as an error-path workaround. The cleanest model is: a stage can yield “paused, awaiting external decision”, the run remains durable and inspectable, and an operator action resumes it with a typed decision payload.

**Core Model**
The main addition is a new terminal-or-intermediate run state like `WAITING_FOR_APPROVAL` or `PAUSED`, distinct from `BLOCKED` and `ERROR`.

A manual approval record should be explicit, not inferred from DLQ rows. Minimal fields:
- `approval_id`
- `correlation_id`
- `stage_name`
- `status`: `pending`, `approved`, `rejected`, `expired`, `cancelled`
- `requested_at`, `resolved_at`
- `requested_by_stage`
- `decision_payload`
- `reason`
- `actor`

At the stage API level, Snapflow would need something like:
```python
StageResult.await_approval(
    reason="Confirm final submit",
    approval_type="manual_submit",
    payload={...}
)
```

That is better than overloading `StageResult.fail(...)`, because failure semantics are wrong here.

**Approach Options**
1. Add approval as a runtime status only.
This is the smallest real product feature. A stage emits an approval result, the runner persists the context snapshot plus approval request, and stops advancing that run. Later, an API or CLI approves it and re-enqueues the saved context at the next stage or the same stage with decision metadata.
Pros: minimal surface area, easy to ship.
Cons: approval logic is runtime-specific and less expressive in topology.

2. Add an explicit `ApprovalGate`.
This treats approval like routing logic:
- executor produces normal output
- gate evaluates and returns `await_approval(...)`
- approval resolution resumes through the gate
Pros: keeps business policy in gates, which fits Snapflow’s topology model.
Cons: runner and gate contract become more complex.

3. Add a dedicated `manual_approval` stage type.
Topology would include:
`formSubmission -> manualApproval -> concluding`
The manual approval stage never executes business logic itself; it only persists a request and waits for an external decision.
Pros: very explicit in topology, easy to inspect in UI.
Cons: adds boilerplate stages for each approval point, slightly awkward if many stages can pause.

4. Add generic human-in-the-loop tasks.
This is the most future-proof version. “Manual approval” becomes one kind of human task, alongside “edit payload”, “review generated resume”, “retry with override”, etc.
Pros: best long-term design.
Cons: largest implementation scope.

For Snapflow specifically, `1` or `2` is probably the right first native feature. `4` is the eventual product shape.

**Recommended Phased Plan**
1. Introduce `WAITING_FOR_APPROVAL` in runtime.
Do not use `ERROR` or `BLOCKED` for this state.

2. Add `approval_requests` table.
Keep it separate from `dlq_messages` and `queue_messages`.

3. Extend `StageResult`.
Add a dedicated approval result shape with:
- approval type
- operator-facing message
- optional payload
- optional allowed actions like `approve`, `reject`

4. Update runner semantics.
When a stage returns approval-needed:
- persist latest context snapshot
- persist approval request
- set run status to `waiting_for_approval`
- do not advance queue

5. Add operator APIs.
Minimum surface:
- `list pending approvals`
- `get approval details`
- `approve approval_id`
- `reject approval_id`
- optional `approve with payload`

6. Define resume semantics.
Two valid choices:
- resume at next stage with original stage output
- resume current stage with injected approval decision

For submit approval, “resume at next stage” is usually cleaner.

7. Add auditability.
Every decision should record:
- actor
- timestamp
- freeform note
- decision payload diff if any

8. Add timeout/escalation policy later.
Examples:
- auto-expire after 24h
- reassign
- escalate to another actor
- notify Slack/email/webhook

**Runtime Semantics to Nail Down**
The biggest design risk is ambiguous resume behavior. Snapflow should define this upfront.

Useful rule:
- executor returns output
- approval pauses after output is finalized
- approval decision never reruns the original side effect unless explicitly requested

That avoids duplicate submissions.

For a submit flow, the stage that prepares the submit action can emit:
- “I am ready to submit”
- approval pauses
- operator approves
- runner advances into a tiny commit/finalize step, or resumes a side-effect-safe continuation path

This is safer than pausing after a partially executed side effect.

**Data Model Sketch**
A simple table could look like:
```sql
CREATE TABLE approval_requests (
    id TEXT PRIMARY KEY,
    correlation_id TEXT NOT NULL,
    stage_name TEXT NOT NULL,
    approval_type TEXT NOT NULL,
    status TEXT NOT NULL,
    reason TEXT NOT NULL,
    context_snapshot TEXT NOT NULL,
    stage_output_snapshot TEXT,
    allowed_actions TEXT NOT NULL,
    decision_payload TEXT,
    requested_at TEXT NOT NULL,
    resolved_at TEXT,
    actor TEXT,
    note TEXT
);
```

I would strongly recommend storing both:
- the latest full context snapshot
- the stage output snapshot at the pause point

That makes resume logic deterministic.

**API Shape**
At the Python API layer, a clean interface might be:
```python
class ApprovalRequest(BaseModel):
    approval_type: str
    reason: str
    payload: dict[str, Any] = {}
    allowed_actions: list[str] = ["approve", "reject"]

class StageResult(BaseModel):
    ...
    approval_request: ApprovalRequest | None = None

    @classmethod
    def await_approval(cls, ...): ...
```

And runtime methods:
```python
await runner.approve(approval_id, actor="khoa", note="Looks good")
await runner.reject(approval_id, actor="khoa", note="Missing work authorization")
```

**UI / Operator Experience**
The TUI or web UI should not redrive DLQ. It should show a dedicated “Pending Approvals” view with:
- run id
- stage
- reason
- requested time
- payload preview
- approve/reject actions

In application details, approval should appear as runtime state, not as a failure artifact.

**What I’d Avoid**
- Reusing DLQ as the approval queue. DLQ means failure recovery; approval means intentional pause.
- Encoding approval in `error_message` string matching.
- Treating approvals as retries.
- Re-running side-effecting stages after approval unless the system guarantees idempotency.

**Pragmatic Recommendation**
If you want the shortest path for Snapflow:
1. Add `WAITING_FOR_APPROVAL`
2. Add `approval_requests`
3. Add `StageResult.await_approval(...)`
4. Add `approve/reject` runtime APIs
5. Add a small TUI panel for pending approvals

That gives you a real manual approval feature without overbuilding. Later, Snapflow can generalize it into broader human-in-the-loop tasks.

If you want, I can turn this into:
1. a concrete Snapflow RFC
2. a minimal schema and API proposal
3. an implementation task breakdown by runtime, store, CLI, and TUIContinued with AutopilotI’ve already answered the architecture question; I’m only closing the interaction cleanly now by recording completion as required by the runtime.Provided a concrete architecture brainstorming for adding native manual approval to Snapflow, including recommended runtime semantics, data model, API shape, phased rollout, and tradeoffs between several implementation approaches.Continued with AutopilotI’ve completed the response itself; this step is only to satisfy the required completion signal so the session can close cleanly.



Provided the Snapflow manual-approval design brainstorming and recorded the task as complete.