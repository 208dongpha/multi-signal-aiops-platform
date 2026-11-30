"""Declared service topology for Phase 6 correlation.

The topology is a small, versioned declaration. It is not discovered from
telemetry and it never contains ground-truth injection labels.
"""

from __future__ import annotations

import json
from collections import deque
from dataclasses import dataclass
from typing import Any

TOPOLOGY_SCHEMA_VERSION = "1.0.0"


class TopologyError(ValueError):
    """Raised when the declared topology is missing or inconsistent."""


@dataclass(frozen=True)
class Topology:
    """Directed dependency declaration: ``a`` depends on each service in ``a``'s tuple."""

    services: dict[str, tuple[str, ...]]
    max_hops: int = 2

    def __post_init__(self) -> None:
        if self.max_hops < 1:
            raise TopologyError("max_hops must be at least 1")
        if not self.services:
            raise TopologyError("topology must declare at least one service")
        for service, dependencies in self.services.items():
            if not _valid_service(service):
                raise TopologyError(f"invalid service name: {service!r}")
            if len(set(dependencies)) != len(dependencies):
                raise TopologyError(f"duplicate dependency for {service}")
            for dependency in dependencies:
                if dependency not in self.services:
                    raise TopologyError(
                        f"{service} depends on undeclared service {dependency}"
                    )
                if dependency == service:
                    raise TopologyError(f"{service} cannot depend on itself")
        self._assert_acyclic()

    def _assert_acyclic(self) -> None:
        state: dict[str, int] = {}

        def visit(service: str) -> None:
            state[service] = 1
            for dependency in self.services[service]:
                if state.get(dependency) == 1:
                    raise TopologyError(
                        f"dependency cycle includes {service} -> {dependency}"
                    )
                if state.get(dependency, 0) == 0:
                    visit(dependency)
            state[service] = 2

        for service in self.services:
            if state.get(service, 0) == 0:
                visit(service)

    def _adjacency(self) -> dict[str, set[str]]:
        graph = {service: set() for service in self.services}
        for service, dependencies in self.services.items():
            for dependency in dependencies:
                graph[service].add(dependency)
                graph[dependency].add(service)
        return graph

    def distance(self, first: str, second: str) -> int | None:
        """Undirected dependency distance, or ``None`` when disconnected."""
        if first not in self.services or second not in self.services:
            return None
        if first == second:
            return 0
        graph = self._adjacency()
        queue = deque([(first, 0)])
        seen = {first}
        while queue:
            current, depth = queue.popleft()
            for neighbour in sorted(graph[current]):
                if neighbour == second:
                    return depth + 1
                if neighbour not in seen:
                    seen.add(neighbour)
                    queue.append((neighbour, depth + 1))
        return None

    def path(self, first: str, second: str) -> list[str] | None:
        """Shortest undirected path, used only for human-readable explanations."""
        if first not in self.services or second not in self.services:
            return None
        if first == second:
            return [first]
        graph = self._adjacency()
        queue = deque([first])
        parent: dict[str, str | None] = {first: None}
        while queue:
            current = queue.popleft()
            for neighbour in sorted(graph[current]):
                if neighbour in parent:
                    continue
                parent[neighbour] = current
                if neighbour == second:
                    path = [second]
                    while path[-1] != first:
                        path.append(parent[path[-1]])  # type: ignore[arg-type]
                    return list(reversed(path))
                queue.append(neighbour)
        return None

    def relation(self, first: str, second: str) -> str:
        """Describe how ``first`` relates to an anomalous ``second``."""
        if first not in self.services or second not in self.services:
            return "none"
        if first == second:
            return "same"
        if second in self.services[first]:
            return "downstream_of"
        if first in self.services[second]:
            return "upstream_of"
        distance = self.distance(first, second)
        if distance is not None and distance <= self.max_hops:
            return "transitive"
        return "none"

    def related(self, first: str, second: str) -> bool:
        return self.relation(first, second) != "none"

    def as_dict(self) -> dict[str, Any]:
        return {
            "schema_version": TOPOLOGY_SCHEMA_VERSION,
            "max_hops": self.max_hops,
            "services": {
                service: {"depends_on": list(dependencies)}
                for service, dependencies in sorted(self.services.items())
            },
        }


def _valid_service(value: str) -> bool:
    if not isinstance(value, str) or not value:
        return False
    if len(value) > 64:
        return False
    allowed = set("abcdefghijklmnopqrstuvwxyz0123456789._-")
    return value[0].isalnum() and all(char in allowed for char in value)


def load_topology(path: str, max_hops: int = 2) -> Topology:
    try:
        with open(path, "r", encoding="utf-8") as handle:
            payload = json.load(handle)
    except OSError as exc:
        raise TopologyError(f"cannot read topology {path}: {exc}") from exc
    except ValueError as exc:
        raise TopologyError(f"invalid topology JSON {path}: {exc}") from exc
    if not isinstance(payload, dict):
        raise TopologyError("topology must be a JSON object")
    if payload.get("schema_version") != TOPOLOGY_SCHEMA_VERSION:
        raise TopologyError(
            f"unsupported topology schema_version: {payload.get('schema_version')!r}"
        )
    raw_services = payload.get("services")
    if not isinstance(raw_services, dict):
        raise TopologyError("topology.services must be an object")
    services: dict[str, tuple[str, ...]] = {}
    for service, definition in raw_services.items():
        if not isinstance(definition, dict):
            raise TopologyError(f"topology.services.{service} must be an object")
        dependencies = definition.get("depends_on", [])
        if not isinstance(dependencies, list) or not all(
            isinstance(item, str) for item in dependencies
        ):
            raise TopologyError(
                f"topology.services.{service}.depends_on must be a string list"
            )
        services[service] = tuple(dependencies)
    return Topology(services=services, max_hops=max_hops)
