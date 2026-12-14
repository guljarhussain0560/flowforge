"""Unit and edge-case tests for InMemoryWorkflowEngine."""

import pytest

from flowforge.engine import (
    DuplicateWorkflowError,
    HandlerNotFoundError,
    InMemoryWorkflowEngine,
    WorkflowNotFoundError,
)
from flowforge.models import DAGSpec, TaskSpec, TaskStatus, WorkflowStatus


def _make_engine() -> InMemoryWorkflowEngine:
    engine = InMemoryWorkflowEngine()
    engine.register_handler("const", lambda payload, _deps: payload["val"])
    engine.register_handler("sum", lambda _payload, deps: sum(deps.values()))
    engine.register_handler("fail", lambda _payload, _deps: (_ for _ in ()).throw(RuntimeError("boom")))
    return engine


def test_diamond_workflow_executes_and_passes_results() -> None:
    engine = _make_engine()
    dag = DAGSpec(
        workflow_id="wf-1",
        tasks=(
            TaskSpec("a", "const", payload={"val": 3}),
            TaskSpec("b", "const", payload={"val": 4}),
            TaskSpec("c", "sum", depends_on=("a", "b")),
        ),
    )
    engine.submit(dag)
    run = engine.run_to_completion("wf-1")

    assert run.status == WorkflowStatus.SUCCEEDED
    assert run.tasks["c"].result == 7
    assert run.execution_order == ["a", "b", "c"]
    assert all(t.started_at is not None and t.finished_at is not None for t in run.tasks.values())


def test_upstream_failure_skips_downstream_but_runs_independent_branch() -> None:
    engine = _make_engine()
    dag = DAGSpec(
        workflow_id="wf-fail",
        tasks=(
            TaskSpec("bad", "fail"),
            TaskSpec("downstream", "sum", depends_on=("bad",)),
            TaskSpec("deep", "sum", depends_on=("downstream",)),
            TaskSpec("independent", "const", payload={"val": 42}),
        ),
    )
    engine.submit(dag)
    run = engine.run_to_completion("wf-fail")

    assert run.status == WorkflowStatus.FAILED
    assert run.tasks["bad"].status == TaskStatus.FAILED
    assert "RuntimeError: boom" in (run.tasks["bad"].error or "")
    assert run.tasks["downstream"].status == TaskStatus.SKIPPED
    assert run.tasks["deep"].status == TaskStatus.SKIPPED
    assert run.tasks["independent"].status == TaskStatus.SUCCEEDED
    assert run.tasks["independent"].result == 42


def test_duplicate_workflow_and_unknown_workflow_and_unregistered_handler() -> None:
    engine = _make_engine()
    dag = DAGSpec("wf-dup", (TaskSpec("a", "const", payload={"val": 1}),))
    engine.submit(dag)

    with pytest.raises(DuplicateWorkflowError):
        engine.submit(dag)

    with pytest.raises(WorkflowNotFoundError):
        engine.get_workflow("does-not-exist")

    with pytest.raises(HandlerNotFoundError):
        engine.submit(DAGSpec("wf-bad-handler", (TaskSpec("a", "missing"),)))


def test_cancel_pending_workflow_and_idempotent_rerun() -> None:
    engine = _make_engine()
    dag = DAGSpec(
        workflow_id="wf-cancel",
        tasks=(
            TaskSpec("a", "const", payload={"val": 1}),
            TaskSpec("b", "sum", depends_on=("a",)),
        ),
    )
    engine.submit(dag)
    cancelled = engine.cancel("wf-cancel")
    assert cancelled.status == WorkflowStatus.CANCELLED
    assert cancelled.tasks["a"].status == TaskStatus.CANCELLED
    assert cancelled.tasks["b"].status == TaskStatus.CANCELLED

    # Running a cancelled workflow is a no-op
    rerun = engine.run_to_completion("wf-cancel")
    assert rerun.status == WorkflowStatus.CANCELLED
    assert rerun.execution_order == []


def test_cancel_mid_execution_stops_remaining_tasks() -> None:
    engine = InMemoryWorkflowEngine()

    def cancel_self(_payload, _deps):
        engine.cancel("wf-mid")
        return "ok"

    engine.register_handler("cancel_self", cancel_self)
    engine.register_handler("const", lambda payload, _deps: payload["val"])

    dag = DAGSpec(
        workflow_id="wf-mid",
        tasks=(
            TaskSpec("a", "cancel_self"),
            TaskSpec("b", "const", depends_on=("a",), payload={"val": 99}),
        ),
    )
    engine.submit(dag)
    run = engine.run_to_completion("wf-mid")

    assert run.status == WorkflowStatus.CANCELLED
    assert run.tasks["a"].status == TaskStatus.SUCCEEDED
    assert run.tasks["b"].status == TaskStatus.CANCELLED
