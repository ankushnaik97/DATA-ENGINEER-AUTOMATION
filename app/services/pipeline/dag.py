"""DAG (Directed Acyclic Graph) engine for pipeline task execution."""

from __future__ import annotations

import json
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any


@dataclass
class DAGNode:
    """A single node (task) in the DAG."""
    name: str
    task_type: str
    config: dict[str, Any] = field(default_factory=dict)
    dependencies: list[str] = field(default_factory=list)
    is_enabled: bool = True
    source_connection_id: int | None = None
    target_connection_id: int | None = None


class DAG:
    """Directed Acyclic Graph for pipeline execution ordering."""

    def __init__(self):
        self.nodes: dict[str, DAGNode] = {}
        self._adjacency: dict[str, list[str]] = defaultdict(list)  # parent -> children
        self._reverse: dict[str, list[str]] = defaultdict(list)    # child -> parents

    def add_node(self, node: DAGNode):
        """Add a task node to the DAG."""
        if node.name in self.nodes:
            raise ValueError(f"Duplicate node name: {node.name}")
        self.nodes[node.name] = node
        for dep in node.dependencies:
            self._adjacency[dep].append(node.name)
            self._reverse[node.name].append(dep)

    def validate(self) -> list[str]:
        """Validate the DAG - check for cycles and missing dependencies."""
        errors = []

        # Check for missing dependencies
        for name, node in self.nodes.items():
            for dep in node.dependencies:
                if dep not in self.nodes:
                    errors.append(f"Task '{name}' depends on unknown task '{dep}'")

        # Check for cycles using DFS
        if not errors:
            visited = set()
            rec_stack = set()

            def _has_cycle(node_name: str) -> bool:
                visited.add(node_name)
                rec_stack.add(node_name)
                for neighbor in self._adjacency.get(node_name, []):
                    if neighbor not in visited:
                        if _has_cycle(neighbor):
                            return True
                    elif neighbor in rec_stack:
                        errors.append(f"Cycle detected involving task '{neighbor}'")
                        return True
                rec_stack.discard(node_name)
                return False

            for name in self.nodes:
                if name not in visited:
                    _has_cycle(name)

        return errors

    def topological_sort(self) -> list[list[str]]:
        """Return execution order as layers (tasks in same layer can run in parallel)."""
        in_degree = {name: 0 for name in self.nodes}
        for name, node in self.nodes.items():
            for dep in node.dependencies:
                if dep in self.nodes:
                    in_degree[name] += 1

        # BFS-based topological sort in layers
        layers = []
        queue = deque([name for name, deg in in_degree.items() if deg == 0])

        while queue:
            layer = []
            next_queue = deque()
            while queue:
                node_name = queue.popleft()
                if self.nodes[node_name].is_enabled:
                    layer.append(node_name)
                for child in self._adjacency.get(node_name, []):
                    in_degree[child] -= 1
                    if in_degree[child] == 0:
                        next_queue.append(child)
            if layer:
                layers.append(layer)
            queue = next_queue

        return layers

    def get_execution_plan(self) -> list[dict[str, Any]]:
        """Get a human-readable execution plan."""
        layers = self.topological_sort()
        plan = []
        for i, layer in enumerate(layers):
            for task_name in layer:
                node = self.nodes[task_name]
                plan.append({
                    "step": i + 1,
                    "task": task_name,
                    "type": node.task_type,
                    "dependencies": node.dependencies,
                    "parallel_with": [t for t in layer if t != task_name],
                })
        return plan

    @classmethod
    def from_json(cls, json_str: str) -> DAG:
        """Build a DAG from a JSON definition."""
        data = json.loads(json_str)
        dag = cls()
        for task_def in data.get("tasks", []):
            node = DAGNode(
                name=task_def["name"],
                task_type=task_def["task_type"],
                config=task_def.get("config", {}),
                dependencies=task_def.get("depends_on", []),
                is_enabled=task_def.get("is_enabled", True),
                source_connection_id=task_def.get("source_connection_id"),
                target_connection_id=task_def.get("target_connection_id"),
            )
            dag.add_node(node)
        return dag

    def to_json(self) -> str:
        """Serialize the DAG to JSON."""
        tasks = []
        for name, node in self.nodes.items():
            tasks.append({
                "name": name,
                "task_type": node.task_type,
                "config": node.config,
                "depends_on": node.dependencies,
                "is_enabled": node.is_enabled,
                "source_connection_id": node.source_connection_id,
                "target_connection_id": node.target_connection_id,
            })
        return json.dumps({"tasks": tasks}, indent=2)
