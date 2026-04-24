"""Tests for the DAG engine."""

import pytest
from app.services.pipeline.dag import DAG, DAGNode


class TestDAG:
    def test_simple_linear_dag(self):
        dag = DAG()
        dag.add_node(DAGNode(name="extract", task_type="ingest"))
        dag.add_node(DAGNode(name="transform", task_type="transform", dependencies=["extract"]))
        dag.add_node(DAGNode(name="load", task_type="export", dependencies=["transform"]))

        errors = dag.validate()
        assert errors == []

        layers = dag.topological_sort()
        assert layers == [["extract"], ["transform"], ["load"]]

    def test_parallel_dag(self):
        dag = DAG()
        dag.add_node(DAGNode(name="ingest_a", task_type="ingest"))
        dag.add_node(DAGNode(name="ingest_b", task_type="ingest"))
        dag.add_node(DAGNode(name="merge", task_type="transform", dependencies=["ingest_a", "ingest_b"]))

        errors = dag.validate()
        assert errors == []

        layers = dag.topological_sort()
        assert len(layers) == 2
        assert set(layers[0]) == {"ingest_a", "ingest_b"}
        assert layers[1] == ["merge"]

    def test_cycle_detection(self):
        dag = DAG()
        dag.add_node(DAGNode(name="a", task_type="ingest", dependencies=["c"]))
        dag.add_node(DAGNode(name="b", task_type="transform", dependencies=["a"]))
        dag.add_node(DAGNode(name="c", task_type="export", dependencies=["b"]))

        errors = dag.validate()
        assert len(errors) > 0
        assert any("Cycle" in e for e in errors)

    def test_missing_dependency(self):
        dag = DAG()
        dag.add_node(DAGNode(name="a", task_type="ingest", dependencies=["nonexistent"]))

        errors = dag.validate()
        assert len(errors) > 0
        assert any("nonexistent" in e for e in errors)

    def test_duplicate_node(self):
        dag = DAG()
        dag.add_node(DAGNode(name="a", task_type="ingest"))
        with pytest.raises(ValueError, match="Duplicate"):
            dag.add_node(DAGNode(name="a", task_type="ingest"))

    def test_json_roundtrip(self):
        dag = DAG()
        dag.add_node(DAGNode(name="extract", task_type="ingest", config={"table": "users"}))
        dag.add_node(DAGNode(name="load", task_type="export", dependencies=["extract"]))

        json_str = dag.to_json()
        dag2 = DAG.from_json(json_str)

        assert set(dag2.nodes.keys()) == {"extract", "load"}
        assert dag2.nodes["extract"].config == {"table": "users"}
        assert dag2.nodes["load"].dependencies == ["extract"]

    def test_execution_plan(self):
        dag = DAG()
        dag.add_node(DAGNode(name="a", task_type="ingest"))
        dag.add_node(DAGNode(name="b", task_type="ingest"))
        dag.add_node(DAGNode(name="c", task_type="transform", dependencies=["a", "b"]))
        dag.add_node(DAGNode(name="d", task_type="export", dependencies=["c"]))

        plan = dag.get_execution_plan()
        assert len(plan) == 4
        assert plan[-1]["task"] == "d"
        assert plan[-1]["step"] == 3

    def test_disabled_node_skipped(self):
        dag = DAG()
        dag.add_node(DAGNode(name="a", task_type="ingest"))
        dag.add_node(DAGNode(name="b", task_type="transform", dependencies=["a"], is_enabled=False))
        dag.add_node(DAGNode(name="c", task_type="export", dependencies=["a"]))

        layers = dag.topological_sort()
        all_tasks = [task for layer in layers for task in layer]
        assert "b" not in all_tasks
        assert "a" in all_tasks
        assert "c" in all_tasks
