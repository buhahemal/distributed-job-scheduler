"""Unit: iterative 3-color DFS cycle detection."""

from __future__ import annotations

import pytest

from app.errors import AppError
from app.models import WorkflowJobSpec
from app.services.dag import detect_cycle


def _jobs(edges: dict[str, list[str]]) -> list[WorkflowJobSpec]:
    return [
        WorkflowJobSpec(key=k, type="echo", payload={}, depends_on=deps)
        for k, deps in edges.items()
    ]


def test_self_loop_detected() -> None:
    path = detect_cycle(_jobs({"x": ["x"]}))
    assert path == "x -> x"


def test_three_node_cycle_reports_path() -> None:
    path = detect_cycle(_jobs({"a": ["b"], "b": ["c"], "c": ["a"]}))
    assert path is not None
    assert "->" in path
    assert path.count("a") >= 2


def test_diamond_dag_has_no_cycle() -> None:
    path = detect_cycle(
        _jobs(
            {
                "root": [],
                "a": ["root"],
                "b": ["root"],
                "c": ["a", "b"],
            }
        )
    )
    assert path is None


def test_unknown_dependency_rejected() -> None:
    with pytest.raises(AppError) as exc:
        detect_cycle(_jobs({"a": ["missing"]}))
    assert exc.value.status_code == 422


def test_deep_500_node_chain_no_recursion_error() -> None:
    edges: dict[str, list[str]] = {f"n{i}": ([f"n{i - 1}"] if i else []) for i in range(500)}
    assert detect_cycle(_jobs(edges)) is None


def test_multi_component_graph() -> None:
    assert detect_cycle(_jobs({"a": [], "b": ["a"], "x": [], "y": ["x"]})) is None
    assert detect_cycle(_jobs({"a": [], "b": ["a"], "x": ["y"], "y": ["x"]})) is not None
