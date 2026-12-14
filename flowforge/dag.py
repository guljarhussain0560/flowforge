"""DAG validation and topological sorting utilities."""

from __future__ import annotations

from collections import deque

from .models import DAGSpec


class DAGValidationError(ValueError):
    """Raised when a workflow DAG definition is invalid."""


def topological_order(dag: DAGSpec) -> list[str]:
    """Validate a DAG and return a deterministic topological ordering of task IDs."""
    if not dag.workflow_id or not dag.workflow_id.strip():
        raise DAGValidationError("workflow_id must be a non-empty string.")
    if not dag.tasks:
        raise DAGValidationError(f"Workflow '{dag.workflow_id}' must contain at least one task.")

    task_ids: set[str] = set()
    for task in dag.tasks:
        if not task.task_id or not task.task_id.strip():
            raise DAGValidationError("Every task must have a non-empty task_id.")
        if task.task_id in task_ids:
            raise DAGValidationError(f"Duplicate task_id '{task.task_id}' in workflow '{dag.workflow_id}'.")
        task_ids.add(task.task_id)

    in_degree: dict[str, int] = {task.task_id: 0 for task in dag.tasks}
    dependents: dict[str, list[str]] = {task.task_id: [] for task in dag.tasks}

    for task in dag.tasks:
        seen_deps: set[str] = set()
        for dep in task.depends_on:
            if dep == task.task_id:
                raise DAGValidationError(f"Task '{task.task_id}' cannot depend on itself.")
            if dep not in task_ids:
                raise DAGValidationError(
                    f"Task '{task.task_id}' depends on unknown task '{dep}'."
                )
            if dep in seen_deps:
                continue
            seen_deps.add(dep)
            in_degree[task.task_id] += 1
            dependents[dep].append(task.task_id)

    queue = deque(sorted(tid for tid, deg in in_degree.items() if deg == 0))
    order: list[str] = []

    while queue:
        current = queue.popleft()
        order.append(current)
        for child in sorted(dependents[current]):
            in_degree[child] -= 1
            if in_degree[child] == 0:
                queue.append(child)

    if len(order) != len(dag.tasks):
        raise DAGValidationError(f"Workflow '{dag.workflow_id}' contains a dependency cycle.")

    return order


def validate_dag(dag: DAGSpec) -> None:
    """Validate a DAG, raising DAGValidationError if invalid."""
    topological_order(dag)
