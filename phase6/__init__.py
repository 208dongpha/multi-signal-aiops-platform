"""Phase 6: deterministic event correlation, service ranking, read-only API."""

from phase6.correlation import (
    DEFAULT_CLOSE_AFTER_SECONDS,
    DEFAULT_MAX_INCIDENT_SPAN_SECONDS,
    DEFAULT_MAX_TOPOLOGY_HOPS,
    DEFAULT_PROXIMITY_SECONDS,
    INCIDENT_SCHEMA_VERSION,
    CorrelationPolicy,
    correlate,
    load_detection_artifact,
    validate_snapshot,
)
from phase6.topology import Topology, TopologyError, load_topology

__all__ = [
    "DEFAULT_CLOSE_AFTER_SECONDS",
    "DEFAULT_MAX_INCIDENT_SPAN_SECONDS",
    "DEFAULT_MAX_TOPOLOGY_HOPS",
    "DEFAULT_PROXIMITY_SECONDS",
    "INCIDENT_SCHEMA_VERSION",
    "CorrelationPolicy",
    "Topology",
    "TopologyError",
    "correlate",
    "load_detection_artifact",
    "load_topology",
    "validate_snapshot",
]
