"""Baseline synchronous in-memory workflow execution engine."""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any

from .dag import topological_order
from .models import DAGSpec, TaskRun, TaskStatus, WorkflowRun, WorkflowStatus

TaskHandler = Callable[[dict[str, Any], dict[str, Any]], Any]


class WorkflowNotFoundError(KeyError):
    """Raised when referencing a workflow ID that does not exist."""


class DuplicateWorkflowError(ValueError):
    """Raised when submitting a workflow ID that already exists."""


class HandlerNotFoundError(KeyError):
    """Raised when a task references an unregistered handler name."""


class InMemoryWorkflowEngine:
    """Synchronous in-memory static DAG workflow runner."""

    def __init__(self) -> None:
        self._handlers: dict[str, TaskHandler] = {}
        self._workflows: dict[str, WorkflowRun] = {}

    def register_handler(self, name: str, fn: TaskHandler) -> None:
        """Register a callable handler by name."""
        if not name or not name.strip():
            raise ValueError("Handler name must be non-empty.")
        self._handlers[name] = fn

    def submit(self, dag: DAGSpec) -> WorkflowRun:
        """Validate and register a workflow DAG in memory."""
        if dag.workflow_id in self._workflows:
            raise DuplicateWorkflowError(f"Workflow '{dag.workflow_id}' already exists.")

        topological_order(dag)

        for task in dag.tasks:
            if task.handler not in self._handlers:
                raise HandlerNotFoundError(
                    f"Task '{task.task_id}' references unregistered handler '{task.handler}'."
                )

        run = WorkflowRun(
            dag=dag,
            status=WorkflowStatus.PENDING,
            tasks={task.task_id: TaskRun(spec=task) for task in dag.tasks},
        )
        self._workflows[dag.workflow_id] = run
        return run

    def get_workflow(self, workflow_id: str) -> WorkflowRun:
        """Return a workflow run by ID."""
        if workflow_id not in self._workflows:
            raise WorkflowNotFoundError(f"Workflow '{workflow_id}' not found.")
        return self._workflows[workflow_id]

    def list_workflows(self) -> list[WorkflowRun]:
        """Return all registered workflow runs."""
        return list(self._workflows.values())

    def cancel(self, workflow_id: str) -> WorkflowRun:
        """Cancel a pending or running workflow, marking pending tasks CANCELLED."""
        run = self.get_workflow(workflow_id)
        if run.status in (WorkflowStatus.SUCCEEDED, WorkflowStatus.FAILED, WorkflowStatus.CANCELLED):
            return run

        run.status = WorkflowStatus.CANCELLED
        for task_run in run.tasks.values():
            if task_run.status == TaskStatus.PENDING:
                task_run.status = TaskStatus.CANCELLED
        return run

    def run_to_completion(self, workflow_id: str) -> WorkflowRun:
        """Execute all runnable tasks in topological order until completion."""
        run = self.get_workflow(workflow_id)
        if run.status in (WorkflowStatus.SUCCEEDED, WorkflowStatus.FAILED, WorkflowStatus.CANCELLED):
            return run

        run.status = WorkflowStatus.RUNNING
        order = topological_order(run.dag)

        for task_id in order:
            if run.status == WorkflowStatus.CANCELLED:
                break

            task_run = run.tasks[task_id]
            if task_run.status != TaskStatus.PENDING:
                continue

            dep_statuses = [run.tasks[dep].status for dep in task_run.spec.depends_on]
            if any(st in (TaskStatus.FAILED, TaskStatus.SKIPPED, TaskStatus.CANCELLED) for st in dep_statuses):
                task_run.status = TaskStatus.SKIPPED
                continue

            dep_results = {dep: run.tasks[dep].result for dep in task_run.spec.depends_on}
            handler = self._handlers[task_run.spec.handler]

            task_run.status = TaskStatus.RUNNING
            task_run.started_at = time.monotonic()
            try:
                task_run.result = handler(dict(task_run.spec.payload), dep_results)
                task_run.status = TaskStatus.SUCCEEDED
                run.execution_order.append(task_id)
            except Exception as exc:
                task_run.status = TaskStatus.FAILED
                task_run.error = f"{type(exc).__name__}: {exc}"
            finally:
                task_run.finished_at = time.monotonic()

        if run.status != WorkflowStatus.CANCELLED:
            has_failed = any(t.status == TaskStatus.FAILED for t in run.tasks.values())
            run.status = WorkflowStatus.FAILED if has_failed else WorkflowStatus.SUCCEEDED

        return run
