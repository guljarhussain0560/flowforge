"""Unit and edge-case tests for DAG validation and topological ordering."""

import pytest

from flowforge.dag import DAGValidationError, topological_order, validate_dag
from flowforge.models import DAGSpec, TaskSpec


def test_linear_and_diamond_topological_order() -> None:
    dag = DAGSpec(
        workflow_id="diamond",
        tasks=(
            TaskSpec("d", "h", depends_on=("b", "c")),
            TaskSpec("b", "h", depends_on=("a",)),
            TaskSpec("c", "h", depends_on=("a",)),
            TaskSpec("a", "h"),
        ),
    )
    order = topological_order(dag)
    assert order == ["a", "b", "c", "d"]


def test_duplicate_dependency_entries_are_deduplicated() -> None:
    dag = DAGSpec(
        workflow_id="dup-dep",
        tasks=(
            TaskSpec("a", "h"),
            TaskSpec("b", "h", depends_on=("a", "a")),
        ),
    )
    assert topological_order(dag) == ["a", "b"]


def test_disconnected_components_deterministic_order() -> None:
    dag = DAGSpec(
        workflow_id="disconnected",
        tasks=(
            TaskSpec("z", "h"),
            TaskSpec("a", "h"),
            TaskSpec("m", "h", depends_on=("a",)),
        ),
    )
    assert topological_order(dag) == ["a", "z", "m"]


@pytest.mark.parametrize(
    "dag",
    [
        DAGSpec(workflow_id="", tasks=(TaskSpec("a", "h"),)),
        DAGSpec(workflow_id="   ", tasks=(TaskSpec("a", "h"),)),
        DAGSpec(workflow_id="empty", tasks=()),
        DAGSpec(workflow_id="blank-task", tasks=(TaskSpec("", "h"),)),
        DAGSpec(
            workflow_id="dup-task",
            tasks=(TaskSpec("a", "h"), TaskSpec("a", "h")),
        ),
        DAGSpec(
            workflow_id="self-loop",
            tasks=(TaskSpec("a", "h", depends_on=("a",)),),
        ),
        DAGSpec(
            workflow_id="missing-dep",
            tasks=(TaskSpec("a", "h", depends_on=("ghost",)),),
        ),
        DAGSpec(
            workflow_id="two-cycle",
            tasks=(
                TaskSpec("a", "h", depends_on=("b",)),
                TaskSpec("b", "h", depends_on=("a",)),
            ),
        ),
        DAGSpec(
            workflow_id="three-cycle",
            tasks=(
                TaskSpec("root", "h"),
                TaskSpec("a", "h", depends_on=("root", "c")),
                TaskSpec("b", "h", depends_on=("a",)),
                TaskSpec("c", "h", depends_on=("b",)),
            ),
        ),
    ],
)
def test_invalid_dags_raise_validation_error(dag: DAGSpec) -> None:
    with pytest.raises(DAGValidationError):
        validate_dag(dag)
