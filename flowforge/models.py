"""Core data models for the baseline FlowForge workflow runner."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class TaskStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"
    CANCELLED = "CANCELLED"


class WorkflowStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


@dataclass(frozen=True)
class TaskSpec:
    """Static definition of a single task within a DAG."""

    task_id: str
    handler: str
    depends_on: tuple[str, ...] = ()
    payload: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class DAGSpec:
    """Static definition of a workflow DAG."""

    workflow_id: str
    tasks: tuple[TaskSpec, ...]


@dataclass
class TaskRun:
    """In-memory runtime state for a task."""

    spec: TaskSpec
    status: TaskStatus = TaskStatus.PENDING
    result: Any = None
    error: str | None = None
    started_at: float | None = None
    finished_at: float | None = None


@dataclass
class WorkflowRun:
    """In-memory runtime state for a submitted workflow."""

    dag: DAGSpec
    status: WorkflowStatus = WorkflowStatus.PENDING
    tasks: dict[str, TaskRun] = field(default_factory=dict)
    execution_order: list[str] = field(default_factory=list)
