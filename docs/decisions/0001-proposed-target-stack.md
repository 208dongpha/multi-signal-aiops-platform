# ADR-0001: Proposed end-to-end AIOps stack

## Status

**Partially decided — Phase 2 Kafka transport and scoped Phase 3–6 implementation candidates.** The Phase 2 Kafka choice is accepted and implemented. The Project Owner authorized a Phase 3 implementation using the scoped Flink/PyFlink + Iceberg/Polaris candidate; a scoped local Phase 3 run writes and reads back raw/curated/quarantine Iceberg tables, restores from a checkpoint and replays bounded history in isolated namespaces, but source idleness is unsupported and exactly-once is unverified, so this is not an approved final stack. Phase 4–6 are scoped implementation candidates: Phase 4 signal backends, Phase 5 feature/anomaly evaluation, and Phase 6 deterministic correlation plus a read-only FastAPI incident/evidence API have local runtime evidence. The remaining proposals and all later phases stay pending.

## Date

2026-11-22

## Context

The project needs an end-to-end, reproducible path from synthetic microservice telemetry to stream processing, historical replay, signal search, anomaly evaluation, and incident investigation. The existing design names several alternatives but does not select one broker, a concrete metrics store, an Iceberg catalog, or an incident API framework.

Constraints from `README.md`, `description.md`, and `AGENTS.md`:

- Keep OpenTelemetry logs, metrics, and traces linked to evidence; do not present correlation or ranking as proof of causality.
- Choose one product per responsibility and keep the local profile runnable in slices rather than requiring the entire stack for every task.
- Preserve Phase 0 workload/output contracts and Phase 1 instrumentation. Do not implement a later phase until the Project Owner authorizes it.
- Prefer open protocols and components with documented interoperability. Pin exact versions only when their integration is implemented and tested.

## Proposed stack and current status

The table records the proposed architecture baseline. Only the Apache Kafka row is accepted and implemented, scoped to Phase 2; every other row remains a proposal subject to Project Owner decision and phase-specific verification.

| Responsibility | Proposed choice | Scope / rationale |
|---|---|---|
| Workload and application code | Python; retain the current standard-library demo | Implemented in Phase 0–1. Avoid rewriting the working workload. Use Python for the later API and analysis code. |
| Telemetry | OpenTelemetry Python SDK + OpenTelemetry Collector | Implemented in Phases 1–2. Keep OTLP as the signal interchange boundary. The Collector Contrib distribution is used for the Kafka exporter. |
| Event broker | **Apache Kafka**, one broker product only, KRaft mode for local development | **Accepted and implemented for Phase 2 only.** Single-node KRaft in the opt-in `streaming` Compose profile; prefer the native Kafka protocol and the future Flink Kafka connector path over an additional broker-compatibility variable. Not a production availability claim. |
| Stream processing | **Apache Flink 2.2.x with PyFlink DataStream API** and the matching Kafka connector artifact | Phase 3 implementation candidate; scoped local runtime verified for raw/curated/quarantine, checkpoint restore and bounded replay. Watermark follows Kafka record time while windows use OTLP event time; source idleness is unsupported. Reuse Python for transforms while retaining Flink event-time, state, and checkpoint capabilities. Current official docs expose the Kafka connector for Flink 2.2.1; use `5.1.0-2.2`; do not treat the stack as approved. |
| Historical data | **MinIO** for local S3-compatible object storage; **Apache Iceberg** for table format; **Apache Polaris** as the Iceberg REST catalog | Phase 3 implementation candidate; scoped local runtime verified. Upstream MinIO image availability is unresolved; see the scoped Phase 3 section. Keep local object data disposable and synthetic. |
| Logs and incident documents | **OpenSearch** | Phase 4 implementation candidate; scoped local runtime verified for log ingestion/search. Search raw log evidence and store/query derived incident documents; do not add a second log-search engine. |
| Metrics | **Prometheus** | Phase 4 implementation candidate; scoped local runtime verified with bounded labels and cumulative histograms. Use a single-node Prometheus server for the demo and PromQL. Keep labels bounded; use Iceberg for longer-term historical/replay data rather than treating Prometheus as the lakehouse. |
| Traces | **Grafana Tempo**, monolithic mode for local development | Phase 4 implementation candidate; scoped local runtime verified for OTLP receive and trace-by-ID. Receive/query OTLP traces without adding a separate trace store. Local filesystem storage is used; MinIO-backed blocks are a later option. |
| API | **FastAPI** for the incident/evidence REST API | Phase 6 implementation candidate; scoped local runtime verified for deterministic incident snapshots, timelines, service-ranking explanations, and read-only evidence queries. Fits the Python service stack and provides an OpenAPI-described interface. The API is GET-only and loopback-bound; a read-only MCP adapter over incident/timeline/evidence queries remains a future optional direction and is not implemented. |
| Detection and evaluation | Python + **scikit-learn**, starting with transparent statistical/rule baselines | Phase 5 implementation candidate; scoped local runtime verified for a transparent baseline and a seeded Isolation Forest on held-out runs. Establish a reproducible baseline before evaluating Isolation Forest or other models; labels are for evaluation, not model input leakage. |
| Experiment tracking | **MLflow**, introduced only with the model-evaluation phase | Phase 5 implementation candidate; local file-store tracking and readback verified. Start with local tracking; add a shared tracking server/storage only if team collaboration requires it. |
| Dashboards | **Grafana** | Phase 4 implementation candidate; provisioned Prometheus/Tempo/OpenSearch datasources and a minimal per-signal evidence dashboard. Alerts/incident dashboards remain later phases. |
| Local orchestration | **Docker Compose**, split into opt-in profiles | Implemented for Phase 0–1 demo, Phase 2 `streaming`, Phase 3 `phase3`, and Phase 4 `phase4` under root `compose.yaml` (`name: aiops`). A bare `docker compose up` starts no service; ordinary tests do not require the full stack. |
| Kubernetes packaging | Kubernetes + **Helm**, deferred to the deployment phase | Proposed, not implemented. Keep runtime manifests and deployment work out of early local integration phases. |
| LLM summaries | **Not in the baseline stack** | Not implemented. Reconsider only after evidence retrieval and deterministic incident output work; any later LLM may summarize retrieved evidence but must not detect incidents or invent telemetry. |

### Data flow: implemented versus proposed

Implemented in Phase 2 (opt-in `streaming` profile):

```text
Python services + OpenTelemetry SDK
  → OpenTelemetry Collector Contrib 0.143.0
      ├─ debug exporter (diagnostic only)
      └─ Kafka topics aiops.otlp.{logs,metrics,traces}.v1 (OTLP Protobuf)
```

Implemented in the scoped Phase 3/Phase 4 profiles:

```text
Kafka topics
  ├─ Apache Flink (validation, event-time processing)
  │    └─ Iceberg tables on MinIO (raw/curated/quarantine; Phase 3)
  └─ Collector phase4 fan-out
       ├─ OpenSearch logs (SS4O, traceId)
       ├─ Prometheus metrics endpoint (bounded labels, cumulative histograms)
       └─ Tempo traces (OTLP; local storage)
            └─ Grafana minimal evidence dashboard (Phase 4)
```

Implemented in the scoped Phase 5/Phase 6 path:

```text
Phase 3 Iceberg raw OTLP history
  → Phase 5 feature contract + baseline detector (per-window detections)
  → Phase 6 deterministic correlation + declared topology + service ranking
      → versioned incident snapshot (JSON)
          → read-only FastAPI incident/timeline/evidence API (loopback)
              → optional read-only MCP adapter (future, not implemented)
```

Proposed for later phases (not implemented):

```text
Incident snapshot / API
  └─ Grafana alerting and incident dashboards (Phase 7)
```

Phase 2 defined and tested the topic names, OTLP serialization, version suffix, partition keys, retention, malformed-request handling, retries, and backpressure configuration. Phase 3 implements the Flink/lake path; Phase 4 implements the serving backends and a minimal evidence dashboard; Phase 5 implements the feature/anomaly evaluation; Phase 6 implements deterministic incidents, ranking, versioned snapshots, and a read-only FastAPI API. Alerting, MCP, LLM summaries and later phases remain future work. The Collector fan-out has independent exporter queues; OpenSearch logs queued during a backend/DNS outage can be dropped, so Kafka/Iceberg remain the recovery source.

Local profiles are brought up by phase from the root `compose.yaml` (`name: aiops`): a bare `docker compose up` starts nothing; the `streaming` profile adds Kafka and Collector; the Phase 3 `phase3` profile adds Flink/MinIO/Polaris and runs the scoped slice locally; the Phase 4 `phase4` profile adds OpenSearch/Prometheus/Tempo/Grafana while keeping Kafka; the Phase 0–1 demo keeps its direct collector command. Kubernetes is a later deployment target, not a prerequisite for local development.

## Alternatives considered

### Redpanda instead of Apache Kafka

Redpanda documents compatibility with Kafka clients, making it a viable option. The proposal selects Apache Kafka to minimize broker-specific compatibility assumptions with Flink's Kafka connector and to keep the project on the protocol's reference implementation. Do not run both brokers. Revisit only if local resource use or operations prove to be a material blocker and connector interoperability is demonstrated in an integration test.

### Use only the signal backends and omit Kafka/Flink

This is lighter, but does not meet the project's stated goals for event-time processing, replay, late/duplicate handling, or checkpoint/recovery evaluation.

### Store all signals in one backend

This reduces service count but weakens the project's explicit cross-signal query and evidence-linking goals. Keep one serving store per signal responsibility, with Iceberg as the historical layer.

### Add a model or LLM in the initial pipeline

Rejected for the baseline: transparent deterministic behavior and traceable evidence must exist first. MLflow is delayed until model comparisons are meaningful; LLM summaries remain optional and require a separate approval.

## Consequences

- The selected architecture is intentionally multi-component and can consume substantial local resources. Compose profiles and phase boundaries are mandatory; no all-services default startup.
- Kafka plus Flink offers a direct connector pairing but requires compatible releases and separate connector artifacts. The Flink 2.2/2.3 Kafka connector status must be rechecked before Phase 3 implementation.
- The Collector Contrib distribution is now verified for Phase 2: version 0.143.0 includes the Kafka exporter, and the opt-in Collector-to-Kafka path is implemented. This does not verify later signal backends or Flink integration.
- MinIO, Polaris, Iceberg, and Flink require an explicit catalog, credentials, table layout, and object-store integration test. These details are not verified by this ADR.
- Prometheus is a bounded-retention serving store, not the durable historical source; retention and cardinality limits must be written into the deployment profile.
- Kafka image 4.1.2, Collector Contrib 0.143.0, and the Phase 2 topic/partition/retention contract are pinned by the implemented Phase 2 files. Flink, backend, Kubernetes, and CI versions remain unpinned until their phases implement and verify them.
- Phase 0 and Phase 1 remain unchanged. The scoped Kafka decision authorizes only the implemented Phase 2 transport slice; the scoped Phase 3, Phase 4, and Phase 5 candidates are authorized separately and are not final stack approvals. This ADR does not authorize Phase 5+, deployment, or acceptance of any phase.

## Official references reviewed

- OpenTelemetry Collector configuration and component/pipeline model: <https://opentelemetry.io/docs/collector/configuration/>
- Redpanda Kafka protocol/client compatibility (alternative considered): <https://docs.redpanda.com/current/develop/kafka-clients/>
- Apache Flink 2.2.1 Kafka connector docs: <https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/connectors/datastream/kafka/>
- Apache Flink current stable Kafka connector docs (connector availability caveat): <https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/datastream/kafka/>
- Apache Iceberg Flink integration and catalog options: <https://iceberg.apache.org/docs/latest/flink/>
- Apache Polaris catalog overview and supported engines: <https://polaris.apache.org/>
- Prometheus architecture and pull-based collection: <https://prometheus.io/docs/introduction/overview/>
- Grafana Tempo configuration and monolithic/local mode: <https://grafana.com/docs/tempo/latest/configuration/>
- OpenSearch documentation: <https://docs.opensearch.org/latest/>
- MLflow Tracking: <https://mlflow.org/docs/latest/ml/tracking/>

### Scoped Phase 4 implementation candidate

- **Scoped candidate, not a final stack approval:** OpenSearch `2.19.1` for logs, Prometheus `3.5.0` for metrics, Grafana Tempo `2.7.2` for traces, Grafana `11.6.1` for a minimal evidence dashboard, and Collector Contrib `0.143.0` fan-out. Kafka remains the accepted Phase 2 broker; no new broker/store is added.
- **Verified sources:** Collector `0.143.0` exposes `opensearch`, `prometheus`, `otlp`, and `kafka` exporters; OpenSearch SS4O log schema uses `traceId`/`spanId` and `resource`/`attributes`; Prometheus exporter documents `resource_to_telemetry_conversion` and histogram/label normalization; Tempo and Grafana images/configs were pulled and booted locally.
- **Runtime evidence:** `http_5xx` smoke produced Prometheus 3 requests/3 errors, an OpenSearch log with the trace ID, and the same Tempo trace with 6 spans across gateway/orders/inventory. Grafana datasources and dashboard loaded. A bounded Phase 3 job followed by `history_check.py` reproduced curated window counts from Iceberg raw for all three services.
- **Limitations:** OpenSearch exporter drops logs during a backend/DNS outage (Kafka raw remains for replay); Tempo TraceQL search is not available in this local monolithic configuration (trace-by-ID works); Prometheus is a bounded-retention serving store; Phase 4 and Phase 3 are run sequentially on small hosts.
- **Status:** scoped implementation and Architect review are complete; Project Owner acceptance is pending.

### Scoped Phase 5 implementation candidate

- **Scoped candidate, not a final stack approval:** scikit-learn `1.9.1` and MLflow `3.18.0` for a finite local evaluation. The feature extractor reads Phase 3 Iceberg raw OTLP history; Phase 0 run manifests provide evaluation-only labels. No server, API, LLM, or production detector is added.
- **Feature contract:** version `5.0.0`, per-service/10s event-time windows, with request rate, error rate, trace latency p50/p95/p99, error-log/template counts, failed spans, retry/timeout where present, provenance and sparse/missing flags. Labels, run IDs, trace IDs, and injected-service identifiers are excluded from model inputs.
- **Evaluation:** explainable baseline and seeded Isolation Forest (`random_state=42`, 200 trees) share the same held-out runs; baseline train/calibration/test are separate independent runs; thresholds are fitted only on baseline calibration. Isolation Forest uses a per-window calibration quantile (0.05), not a guaranteed run-level FPR. Train row order follows the split, not a set.
- **Runtime evidence:** fresh isolated capture of 16 runs (8 baseline; 2 each `http_5xx`, `latency`, `timeout_retry`, `dependency_failure`) with runs starting on 10-second boundaries and export drain produced 48 feature rows over 16 windows from 795 raw records; 0 sparse, 0 missing latency, 0 unmatched, 0 ambiguous. Baseline rule reached FPR 0.0 and P/R/F1 1.0 on each anomaly scenario; Isolation Forest reached FPR 1.0 (2/2 baseline test), P 0.5, R 1.0, F1 0.667. Event-time delay medians were 8.03/8.34/8.48/8.37s. MLflow local readback returned the run, parameters, and metrics.
- **Coverage/F1 semantics:** ambiguous windows are excluded, baseline runs with no rows are missing coverage (not TN), anomaly runs with no rows are unavailable (not a miss), and F1 is 0 when `2TP+FP+FN > 0` with `TP=0`; N/A only when the denominator is zero.
- **Limitations:** small denominators (2 anomaly runs per scenario, 2 baseline test runs), run-level evaluation, scenario labels not per-service, residual boundary/export risk requiring a fresh isolated capture, and no production/causal claim. `event_time_delay_s` is an offline proxy, not real alert latency.
- **Status:** implementation scoped complete; Architect review has not passed and Project Owner acceptance is pending. See `docs/PHASE_5_REPORT.md` (owner-only, not published).

## Approval

Overall Project Owner decision for this proposal: **Pending**. The scoped Phase 2 Kafka selection below is accepted independently; it does not accept the remaining proposals or authorize later phases.

### Scoped Phase 2 decision

- **Accepted choice for Phase 2 only:** Apache Kafka, single-node KRaft for the opt-in local streaming profile.
- **Not accepted by this scoped decision:** any other row in the proposed stack table or the end-to-end data flow.
- **Implemented:** the Collector Contrib Kafka exporter, three versioned topics, partition/retention contract, retry/queue settings, and smoke tests. Baseline produce/read-back, malformed OTLP rejection, and a small local ingest measurement have run; limitations are recorded in `docs/PHASE_2_REPORT.md`.
- **Status:** implementation complete for this scoped slice; Architect review has not passed and Project Owner acceptance is pending. Phase 3+ and the remaining proposals are not authorized.
- Verification sources for the concrete local image/exporter configuration are listed in `docs/PHASE_2_REPORT.md`.

### Scoped Phase 3 implementation candidate

- **Scoped candidate, not a final stack approval:** Apache Flink `2.2.1`/PyFlink `2.2.1`, Kafka SQL connector `5.1.0-2.2`, Iceberg `1.12.0` (`iceberg-flink-runtime-2.2`), Polaris `1.9.0`, and MinIO as the S3-compatible store. Kafka remains the accepted Phase 2 broker.
- **Verified compatibility sources:** Flink 2.2.1 Kafka connector documentation identifies `5.1.0-2.2`; Maven metadata publishes `iceberg-flink-runtime-2.2` 1.12.0 and PyPI publishes `apache-flink` 2.2.1 for Python 3.9–3.12.
- **MinIO packaging caveat:** the upstream `minio/minio` Docker repository and Quay/GHCR images were not pullable in the verification environment; the current Compose profile uses the archived Bitnami-packaged MinIO image `2025.5.24` by digest. Project Owner must decide whether this packaging is acceptable or supply a supported MinIO image/source.
- **Status:** the local profile has verified Iceberg write/read-back, bounded replay, and checkpoint restore. Project Owner acceptance is pending.
- **Not approved:** Flink/Iceberg/Polaris as the final end-to-end stack, later phases, production availability, or exactly-once delivery claims.
