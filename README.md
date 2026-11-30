# Multi-Signal AIOps Platform for Microservices

An end-to-end observability and AIOps platform that ingests logs, metrics, and distributed traces from a microservices system, detects abnormal behavior in streaming data, correlates related signals, and helps engineers investigate incidents with traceable evidence.

> **Project status:** Phase 2 Kafka transport is implemented for the scoped Collector-to-Kafka slice. Unit/config checks and local Kafka produce/read-back smoke have passed; Architect review and Project Owner acceptance are pending. Phase 3 runs the scoped Kafka → Flink/PyFlink → Iceberg slice in the local profile: raw, curated and quarantine tables are written and read back, and malformed records are quarantined. Each signal now has its own decode/dedup/window/late pipeline, so a silent signal topic no longer stalls the other signals' windows; a fully idle signal still needs a later same-topic event (or bounded completion) to close its own windows. Checkpoint restore and bounded replay are exercised in isolated namespaces, and late/duplicate fixtures are covered. Phase 4 adds an opt-in signal-backend profile (OpenSearch logs, Prometheus metrics, Tempo traces, Grafana evidence dashboard) with a real `http_5xx` smoke and a Phase 3 historical cross-check; Architect review passed and Project Owner acceptance is pending. Phase 5 adds a finite, reproducible feature/anomaly evaluation over actual Phase 3 OTLP history: a transparent baseline and a seeded Isolation Forest, evaluated on held-out runs with local MLflow tracking. Phase 6 adds deterministic incident correlation, explainable service ranking, versioned snapshots, and a read-only FastAPI incident/timeline/evidence API over the Phase 5 per-window detections and declared topology. Phase 7 and later are not implemented.

## Why this project?

Modern microservices generate large volumes of telemetry across many services. During an incident, engineers often need to move between dashboards, logs, and traces to understand what changed and where to investigate. This project explores a unified pipeline that turns telemetry into actionable, evidence-backed incident views.

The system is designed to support investigation—not to claim that a model can determine the true root cause without validation. Anomaly detection identifies unusual signals; correlation and service ranking provide explainable leads for an engineer.

## Goals

- Instrument a reproducible microservices workload with OpenTelemetry.
- Ingest and process telemetry as streaming events, including event time and late data.
- Preserve raw and curated history for replay, analysis, and model experiments.
- Detect abnormal service behavior from metrics, logs, and traces.
- Correlate signals into incidents and rank potentially affected services with reasons.
- Link every alert to queryable evidence: metrics, log records, traces, and time ranges.
- Measure detection quality and pipeline behavior using controlled, labeled failure scenarios.
- Provide a reproducible local or Kubernetes deployment and clear operational documentation.

## Target architecture

```text
Instrumented microservices on Kubernetes
  └── OpenTelemetry SDK: logs, metrics, traces
        ↓
OpenTelemetry Collector: receive, filter, normalize, enrich metadata
        ↓
Kafka-compatible event broker (select one: Kafka or Redpanda)
        ↓
Apache Flink: event-time processing, windows, enrichment, correlation
  ├── MinIO / S3 + Apache Iceberg: raw and curated history, replay, analysis
  ├── OpenSearch: searchable logs and incident events
  ├── Prometheus-compatible metrics store: metrics queries
  └── Tempo: distributed traces
        ↓
Feature pipeline → anomaly detection → event correlation → service ranking
        ↓
Incident API, alerting, incident timeline, evidence links
        ↓
Grafana dashboards and (optional) grounded incident summaries
```

![Proposed multi-signal AIOps architecture, distinguishing current and proposed components](docs/images/aiops-architecture.svg)

This is a target architecture; not every component is part of the local demo. Components can be brought up as needed. Use one product per responsibility—for example, do not run Kafka and Redpanda together or multiple competing trace stores without a demonstrated need. Exact versions and integrations should be validated together before deployment.

## Intended technology

| Concern | Intended technology | Purpose |
|---|---|---|
| Telemetry instrumentation | OpenTelemetry SDK | Emit correlated logs, metrics, and traces |
| Collection and transformation | OpenTelemetry Collector | Receive, filter, normalize, and enrich telemetry |
| Event transport | Apache Kafka 4.1.2 (Phase 2 local profile) | Buffer and distribute OTLP telemetry events |
| Stream processing | Apache Flink | Event-time windows, late events, enrichment, and correlation |
| Historical lake | MinIO/S3 + Apache Iceberg | Durable raw/curated data, replay, and analysis |
| Log and event search | OpenSearch | Search and investigate log/event records |
| Metrics | Prometheus-compatible store | Query service and pipeline metrics |
| Trace storage | Grafana Tempo | Inspect distributed traces |
| Detection experiments | Python and scikit-learn | Baselines and anomaly model comparison |
| Experiment/model tracking | MLflow | Track experiments and model versions |
| Incident API | FastAPI | Read-only incident, timeline, and evidence queries (Phase 6) |
| Visualization | Grafana | Service health and incident investigation |
| Runtime | Docker Compose initially; Kubernetes target | Reproducible local development and deployment |
| Delivery | CI pipeline; Helm/GitOps as an extension | Automated checks and repeatable rollout |

Exact versions, deployment profiles, and final backend selections will be recorded as implementation decisions when validated.

## Local demo

The demo provides a synthetic three-service HTTP request path (`gateway` → `orders` → `inventory`) and five labeled scenarios. Each run returns a `run_id`, scenario/fault metadata, and UTC scenario window; each JSONL event carries that same `run_id`. OpenTelemetry emits logs, metrics, and traces with W3C trace-context propagation over HTTP. An optional local Collector receives the signals and prints them through its debug exporter. The services listen on ephemeral localhost ports in one process; no broker, stream processor, or signal backend is included in the demo.

Install the pinned Python dependencies, start the Collector (host port published only on loopback), then run a scenario. The Collector's `debug` exporter prints logs, metrics, and traces; it is a diagnostic sink, not persistent storage. With `--events PATH`, the CLI writes JSONL events and a `PATH.run.json` manifest. The CLI refuses to write if either output already exists; pass `--force` to explicitly replace the event file and manifest:

```powershell
python -m pip install -r requirements.txt
docker compose -f collector/compose.yaml up -d
python -m demo.workload --scenario baseline --events output/baseline.jsonl
python -m demo.workload --scenario latency
python -m demo.workload --scenario http_5xx
python -m demo.workload --scenario timeout_retry
python -m demo.workload --scenario dependency_failure
python -m unittest discover -s tests -v
docker compose -f collector/compose.yaml logs --no-color otel-collector
docker compose -f collector/compose.yaml down
```

Use Python 3.10 or newer for the pinned OpenTelemetry dependencies. The direct SDK dependencies are pinned in `requirements.txt`. Scenario and local timing values are in `demo/workload.py` and `demo/config.json`; the event envelope is described in `demo/telemetry.schema.json`. Metric dimensions are bounded scenario/method/status values; run and trace IDs are not metric attributes. All payloads are synthetic.

### Optional Phase 2 Kafka transport

The opt-in `streaming` profile sends the Phase 1 OpenTelemetry logs, metrics, and traces from the Collector Contrib exporter to Apache Kafka. It does not change or publish the Phase 0 compatibility JSONL. Kafka and Collector host ports bind to loopback. The topics are `aiops.otlp.logs.v1`, `aiops.otlp.metrics.v1`, and `aiops.otlp.traces.v1`; payloads use OTLP Protobuf. Each topic uses one partition, replication factor one, and seven-day retention. See [`docs/PHASE_2_REPORT.md`](docs/PHASE_2_REPORT.md) for exact configuration, verification evidence, and limitations.

```powershell
uv venv .venv
uv pip install --python .venv\Scripts\python.exe -r requirements.txt
$compose = @("compose", "--profile", "streaming", "-f", "collector/streaming.compose.yaml")
docker @compose up -d kafka
docker @compose exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic aiops.otlp.logs.v1 --partitions 1 --replication-factor 1 --config retention.ms=604800000 --bootstrap-server broker:19092
docker @compose exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic aiops.otlp.metrics.v1 --partitions 1 --replication-factor 1 --config retention.ms=604800000 --bootstrap-server broker:19092
docker @compose exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic aiops.otlp.traces.v1 --partitions 1 --replication-factor 1 --config retention.ms=604800000 --bootstrap-server broker:19092
docker @compose up -d otel-collector
.\.venv\Scripts\python.exe -m demo.workload --scenario baseline
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
foreach ($signal in @("logs", "metrics", "traces")) {
    docker @compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:19092 --topic "aiops.otlp.$signal.v1" --from-beginning --max-messages 1 --timeout-ms 15000
}
docker @compose stop
```

Retries use bounded backoff and an in-memory queue; prolonged outages or a full queue can result in dropped data, and retries can create duplicates. This single-broker local profile is not highly available. Consumers must be idempotent. Kafka receives the OTel signals, not the compatibility JSONL.

A read-only MCP adapter remains a future optional direction now that Phase 6 incident/timeline/evidence queries exist. It is not implemented and must not expose mutations or operational actions.

### Phase 3 streaming/lakehouse slice

The opt-in Phase 3 profile adds Apache Flink 2.2.1/PyFlink, Iceberg 1.12.0 on MinIO (S3-compatible), and Apache Polaris 1.9.0, while reusing the Phase 2 Kafka topics. The job lands raw OTLP Protobuf bytes, decodes them into log/metric/trace records, routes malformed/too-late records to a quarantine table, and writes event-time window counts to curated Iceberg tables. Each signal has an independent decode/valid/dedup/late/window pipeline; outputs are unioned only after those time-sensitive operators, so a silent topic does not stall another signal's windows. An entirely idle signal still needs a later same-topic event (or bounded completion) to close its own windows because global idleness is not used. Checkpoints are configured for the `phase3-checkpoints` volume; restore from a checkpoint and bounded replay are verified in isolated namespaces in the Phase 3 report.

The repository root `compose.yaml` is the canonical entrypoint (`name: aiops`). A bare `docker compose up` selects no service; choose a profile. From the checkout root, no `-p`/`-f` is needed:

```powershell
docker compose --profile phase3 up -d --build
.\.venv\Scripts\python.exe -m demo.workload --scenario baseline
docker compose --profile phase3 run --rm --no-deps phase3-job python /job/phase3/readback.py
docker compose --profile phase3 down
```

`--profile phase3` starts Kafka, the Collector, topic init, MinIO, Polaris, bootstrap, and the Flink job. `--profile streaming` exposes only Kafka + Collector. Phase 0–1 keeps its direct compatibility command (`docker compose -f collector/compose.yaml up -d`); it uses a different Collector image/config on the same host port as the streaming/phase3 Collector, so it is not merged into the root profiles. The earlier direct Phase 3 command (`docker compose -p aiops-phase3 -f phase3/compose.yaml --profile phase3 ...`) remains compatible.

Docker Desktop groups containers by Compose project. `aiops` is the canonical group. The groups `aiops-phase3`, `aiops-p3-kafka`, `aiops-p3-probe`, and similar are previous isolated test runs; their containers and volumes are kept as-is and must not be removed without Project Owner confirmation. Use `down` (without `-v`) to stop a profile and keep its data; do not run `down -v` unless data removal is explicitly approved. Before switching to another mode that publishes the same host ports (9092, 4318, 9000, 8181), stop the current profile first.

The tables are `polaris.phase3.raw`, `polaris.phase3.quarantine`, and `polaris.phase3.curated`. Restore/replay isolation uses `ICEBERG_DB`, `CHECKPOINT_DIR`, and `KAFKA_GROUP_ID`. The local profile uses an archived MinIO image; checkpoint compatibility depends on the job topology.

### Phase 4 signal backends and evidence

The opt-in `phase4` profile adds OpenSearch 2.19.1 for logs, Prometheus 3.5.0 for metrics, Grafana Tempo 2.7.2 for traces, and Grafana 11.6.1 for a minimal evidence dashboard. It reuses Kafka and the OpenTelemetry Collector Contrib 0.143.0 fan-out; Flink/MinIO/Polaris are **not** started in this profile, and Kafka still receives the OTLP topics so the Phase 3 lake path remains available.

```powershell
docker compose --profile phase4 up -d --build
.\.venv\Scripts\python.exe -m phase4.evidence smoke --scenario http_5xx --timeout 60
.\.venv\Scripts\python.exe -m phase4.evidence query --service gateway --scenario http_5xx
docker compose --profile phase4 stop
```

The smoke runs the synthetic `http_5xx` scenario, finds the OpenSearch log and its trace ID, checks Prometheus metrics for the service/scenario/time range, and verifies Tempo returns the same trace with gateway/orders/inventory spans. The Grafana dashboard `phase4-evidence` (datasources `prometheus`, `tempo`, `opensearch-logs`) is provisioned automatically; open `http://127.0.0.1:3000` (anonymous Viewer; local admin credentials default to `admin` / `aiopslocalonly`).

Historical Iceberg verification runs sequentially with Phase 3: Phase 4 keeps the Kafka topics, then `--profile phase3` with a bounded job writes an isolated `ICEBERG_DB`, and `phase4/history_check.py` decodes raw bytes to reproduce the curated window counts:

```powershell
docker compose --profile phase4 stop
docker compose --profile phase3 up -d kafka minio polaris kafka-init phase3-bootstrap
docker compose --profile phase3 run --rm --no-deps -e BOUNDED=1 -e KAFKA_GROUP_ID=phase4hist -e ICEBERG_DB=phase4hist -e CHECKPOINT_DIR=file:///checkpoints/phase4hist phase3-job
docker compose --profile phase3 run --rm --no-deps -e ICEBERG_DB=phase4hist phase3-job python /job/phase4/history_check.py --db phase4hist --service gateway
```

Recorded results: the `http_5xx` smoke takes the actual trace ID and scenario start/end from `run_scenario`, requires the OpenSearch log to match that trace and time window, requires Tempo's returned span IDs to match, and rejects metrics whose OTLP sample timestamp is outside the scenario observation window. Two consecutive runs (traces `e4e8a403...` and `5b1bd8d1...`) passed all checks: 3 requests/3 errors, 6 spans across gateway/orders/inventory. The historical check matched 16/16, 17/17, and 17/17 windows for gateway/orders/inventory from 244 raw rows. These are aggregate serving metrics, not per-request attribution.

The profile binds only loopback (`4318`, `9200`, `9090`, `3200`, `3000`) and uses local-only credentials. OpenSearch uses `flat_object` for `resource`/`attributes`; Prometheus labels are bounded (`service_name`, `scenario_id`, `http_response_status_code`, `http_request_method`, `job`, `instance`, `exported_job`, `otel_scope_name`) with no trace/run/service-instance IDs. Limitations: OpenSearch drops logs queued during a backend outage (Kafka raw remains for replay), Tempo TraceQL search is not available in this monolithic/local setup (trace-by-ID works), and Prometheus is a bounded-retention serving store. Run Phase 4 and Phase 3 sequentially on small machines. See the [runbook](docs/PHASE_4_RUNBOOK.md) for commands and example queries.

## Phase 5 feature and anomaly evaluation

The opt-in Phase 5 evaluation derives versioned per-service/10-second event-time features from the actual Phase 3 Iceberg raw OTLP history. It does not use Phase 0 labels as inputs: run manifests provide evaluation-only scenario labels, and the split is by independent run IDs. Features cover request rate, error rate, trace latency p50/p95/p99, error-log counts/templates, failed spans, and retry/timeout signals where the actual OTLP records carry them. Rows include provenance (offsets/record counts/window) and sparse/missing flags.

Install the Phase 5-only dependencies into the existing virtualenv, keep the Phase 3 profile running, generate labeled workload runs, export a bounded Iceberg database, extract features, and evaluate:

```powershell
uv pip install --python .venv\Scripts\python.exe -r phase5/requirements.txt

docker compose --profile phase3 up -d kafka minio polaris kafka-init otel-collector phase3-bootstrap
# Write one manifest per independent run, spaced > one 10s window apart:
.\.venv\Scripts\python.exe -m demo.workload --scenario baseline --events C:\temp\phase5\labels\baseline-0.jsonl
# ... baseline-1..7, http_5xx-0..1, latency-0..1, timeout_retry-0..1, dependency_failure-0..1

docker compose --profile phase3 run --rm --no-deps -e BOUNDED=1 -e KAFKA_GROUP_ID=phase5 -e ICEBERG_DB=phase5 -e CHECKPOINT_DIR=file:///checkpoints/phase5 phase3-job
docker compose --profile phase3 run --rm --no-deps -v C:\temp\phase5\out:/out -e ICEBERG_DB=phase5 phase3-job python -m phase5.extract_features --db phase5 --out /out/features.jsonl
.\.venv\Scripts\python.exe -m phase5.run evaluate --features C:\temp\phase5\out\features.jsonl --labels C:\temp\phase5\labels --mlflow-dir C:\temp\phase5\mlruns --out C:\temp\phase5\out\evaluation.json --calibration-quantile 0.05
.\.venv\Scripts\python.exe -m phase5.run mlflow-readback --mlflow-dir C:\temp\phase5\mlruns
```

Recorded fresh local capture (16 runs: 8 baseline, 2 each of `http_5xx`, `latency`, `timeout_retry`, `dependency_failure`; each run starts at a 10-second boundary with a 2-second export drain, then a 5-second final drain; 4 baseline train, 2 baseline calibration, 10 held-out test runs):

| Model | Baseline FPR | http_5xx P/R/F1 | latency P/R/F1 | timeout_retry P/R/F1 | dependency_failure P/R/F1 | Median event-time delay proxy |
|---|---|---|---|---|---|---|
| Explainable baseline rule | 0.0 (0/2) | 1.0 / 1.0 / 1.0 | 1.0 / 1.0 / 1.0 | 1.0 / 1.0 / 1.0 | 1.0 / 1.0 / 1.0 | 8.03 / 8.34 / 8.48 / 8.37 s |
| Isolation Forest (seed 42) | 1.0 (2/2) | 0.5 / 1.0 / 0.667 | 0.5 / 1.0 / 0.667 | 0.5 / 1.0 / 0.667 | 0.5 / 1.0 / 0.667 | 8.03 / 8.34 / 8.48 / 8.37 s |

The fresh extraction produced 48 feature rows over 16 windows from 795 raw records (2,247 decoded records, no quarantine): 0 sparse rows, 0 rows without trace latency, 0 unmatched windows, and 0 ambiguous assignments. The earlier non-boundary-aligned capture (64 rows/23 windows; 22 sparse, 19 unmatched) was replaced for the reported evaluation; those diagnostics remain part of the code path and are reported, never silently counted as normal. Both models use the same held-out runs; baseline thresholds and the Isolation Forest per-window calibration quantile (0.05) are fitted on separate baseline calibration runs, never on test labels. The local MLflow file store recorded the feature file hash, split fingerprint, feature version, seed, calibration quantile, library versions, and per-scenario metrics; the readback returned the run and metrics.

These results are a small synthetic evaluation, not production performance or causal evidence. Per-scenario denominators are two anomaly runs and two baseline test runs; FPR is coarse, precision/recall/F1 are N/A only when the relevant denominator is zero, and F1 is 0 when `2TP+FP+FN > 0` but `TP=0`. Baseline-only precision/recall are N/A because there are no positive baseline runs. `event-time delay proxy` is the first alert window end minus scenario start; it is an offline event-time proxy, not real alert latency. The evaluation is run-level (a scenario run alerts if any service-window crosses its threshold); labels are not per-service and are never model inputs. A window overlapping multiple runs is excluded as ambiguous; a run with no assigned rows is reported as missing coverage, not counted as TN, and an anomaly with no assigned rows is reported as unavailable rather than a model miss. Metric histograms are not used for latency quantiles; quantiles come from trace server spans, while retries/timeouts use only attributes/messages present in actual logs/traces. Phase 4 evidence remains the request-level log/trace reference; Phase 5 does not claim per-request attribution from aggregate features.

Residual boundary risk: starting each run at a wall-clock 10-second boundary reduced but does not eliminate overlap risk from clock jitter, slow workload startup, or delayed export; a fresh isolated capture must be checked for `ambiguous_feature_rows`, `unmatched_feature_rows`, and runs without coverage before trusting the metrics. Do not reuse a mixed-window capture for baseline fit or calibration.

## Phase 6 incident correlation and read-only API

The Phase 6 slice consumes the Phase 5 per-window detection artifact (schema `1.1.0`), groups detections with an explicit time-proximity policy and the declared `gateway → orders → inventory` topology, and writes an immutable versioned incident snapshot. The artifact carries explicit `scored_windows` coverage from Phase 5; a held-out run without a scored window is reported as missing coverage and is never counted as a true negative. Grouping and ranking never read run IDs, scenario labels, injected services, or trace IDs. The ranking reports component scores (onset, magnitude, persistence, declared-topology propagation) and an explanation; it is an investigation lead, not a causal claim. Incidents open at the first detection, update as related service/window detections arrive, and close only when the explicit observation boundary is at least `close_after_seconds` past the last detection. `--observation-end-ms` earlier than the artifact end is rejected rather than silently producing later detections. Duplicate detections are deduplicated by ID; conflicting duplicates are rejected; out-of-order input is sorted deterministically; the snapshot ID is a content hash.

Install the Phase 6-only dependencies and use the Phase 5 detection output:

```powershell
uv pip install --python .venv\Scripts\python.exe -r phase6/requirements.txt

.\.venv\Scripts\python.exe -m phase5.run evaluate `
  --features C:\temp\phase6\out\features.jsonl --labels C:\temp\phase6\labels `
  --mlflow-dir C:\temp\phase6\mlruns --out C:\temp\phase6\out\evaluation.json `
  --detections-out C:\temp\phase6\out\detections.json `
  --baseline-train 4 --baseline-calibration 2 --calibration-quantile 0.05

.\.venv\Scripts\python.exe -m phase6.cli correlate `
  --detections C:\temp\phase6\out\detections.json --topology phase6\topology.json `
  --out C:\temp\phase6\out\snapshot.json --max-incident-span-seconds 15
.\.venv\Scripts\python.exe -m phase6.cli validate --snapshot C:\temp\phase6\out\snapshot.json
.\.venv\Scripts\python.exe -m phase6.cli evaluate `
  --snapshot C:\temp\phase6\out\snapshot.json --labels C:\temp\phase6\labels --k 1,3
.\.venv\Scripts\python.exe -m phase6.cli serve `
  --snapshot C:\temp\phase6\out\snapshot.json --host 127.0.0.1 --port 8080
```

The API is GET-only and loopback-bound. Example investigation:

```powershell
curl http://127.0.0.1:8080/health
curl "http://127.0.0.1:8080/incidents?limit=20"
curl http://127.0.0.1:8080/incidents/<INCIDENT_ID>
curl http://127.0.0.1:8080/incidents/<INCIDENT_ID>/timeline
curl "http://127.0.0.1:8080/incidents/<INCIDENT_ID>/evidence?service=inventory&limit=5"
curl "http://127.0.0.1:8080/incidents/<INCIDENT_ID>/evidence?service=inventory&live=true"
```

Stored evidence is a service/time scope with detector provenance. `live=true` reuses the Phase 4 query semantics: OpenSearch log hits supply actual trace IDs, Tempo supplies span detail, and Prometheus supplies aggregate serving metrics. Aggregate metrics are reported separately from request-level logs/traces; upstream failures are returned per source, and a live request without an evidence configuration returns `503`. Query parameters never accept an upstream URL or credential, and evidence windows/limits are bounded.

Recorded fresh local capture (16 runs, 8 baseline + 2 each of the four anomaly scenarios; 48 feature rows/16 windows; 24 per-window detections; 48 scored service/window coverage entries):

| Check | Result |
|---|---|
| Incidents with `--max-incident-span-seconds 15` | 8 incidents, 3 services each |
| Scored-window coverage | 48/48 scored entries; 0 test runs without scored windows |
| Anomaly denominators | 2/2 covered per scenario; 0 missing coverage, 0 missing incident, 0 run→incidents ambiguity, 0 reverse ambiguity |
| Baseline false-incidence rate | 0.0 (0/2 covered baseline test runs); 0 missing coverage, 0 multiple-incident runs, 0 reverse-ambiguous runs |
| Top-1 injected service, per anomaly scenario | 0/2 each (all three services breach the same detector thresholds; ranking is central-topology-led) |
| Top-3 injected service, per anomaly scenario | 2/2 each; denominator 2 per scenario |
| Evidence coverage | 8/8 incidents and 24/24 ranked services have stored evidence refs |
| Live Phase 4 evidence | Incident `inc-998c5b5cd54b28c2`, inventory window: OpenSearch trace `a350b54ab70045a1c54ebf1795fa1002`, Tempo 6 spans across gateway/orders/inventory, Prometheus aggregate counters available |
| Default policy (30 s proximity, 120 s max span) | Merges the contiguous synthetic runs into 2 incidents (1 closed, 1 open) to demonstrate merge/lifecycle behavior |

The top-1 result is intentionally not tuned to ground truth. The fresh capture's detector output is identical across the three services (the synthetic failure propagates through the chain), so the declared-topology component makes the central `orders` service the first lead; `inventory` is present at rank 3. This is a ranking limitation, not a causal conclusion. The `--max-incident-span-seconds 15` policy is used for the independent-run evaluation so back-to-back synthetic runs do not merge; the default policy is shown separately. Denominators are covered anomaly runs per scenario and covered baseline test runs; runs with missing coverage, multiple incidents, or an incident shared across independent held-out runs are excluded from ranking denominators and reported separately. Scored-window coverage is time-window based; a held-out run is covered if it overlaps any assigned Phase 5 window. The fresh capture has 0 ambiguous/unmatched windows and independent runs spaced 20 seconds apart; a capture with overlapping runs must be revalidated. These are synthetic results, not production performance. The API is read-only, serves one snapshot at a time, and does not persist incidents or evidence.

## Detection and incident investigation

The dashboard below is an illustrative mockup using synthetic values. It shows the intended investigation workflow; it is not a deployed dashboard or measured live telemetry.

![Illustrative AIOps dashboard with synthetic telemetry and linked incident evidence](docs/images/aiops-dashboard.svg)

The feature pipeline aggregates signals by service and time window, such as request rate, error rate, p50/p95/p99 latency, error-log counts, failed spans, retries, and timeouts. Phase 5 implements the transparent baseline and a seeded Isolation Forest; Phase 6 consumes the explainable baseline's per-window detections. More complex sequence models are optional and should only be added when data and evaluation justify them.

An incident groups related anomalies by time and service dependency. Phase 6 ranks services with explicit onset, magnitude, persistence, and declared-topology components, and returns the component values and a text explanation. The ranking is an investigation aid, not an unverified claim of causal root-cause identification. Every incident carries service/time evidence references; live logs, metrics, and traces remain in the Phase 4 backends.

An optional language model may summarize retrieved incident evidence and suggest investigation questions. It must not invent telemetry or replace deterministic detection. Summaries should link to the underlying evidence and disclose uncertainty.

## Evaluation

Controlled failure scenarios provide ground truth, for example:

- Increased latency in one service.
- Elevated HTTP 5xx responses in a dependency.
- Timeout and retry amplification.
- A dependency slowdown or partial outage.

Report both data-platform and detection outcomes:

- Detection precision, recall, F1, false-positive rate, and time to alert.
- Service-ranking top-k accuracy for labeled scenarios.
- Event throughput and end-to-end processing latency (including p95 where applicable).
- Behavior with late, duplicate, malformed, or replayed events.
- Recovery behavior after a consumer or processor restart.
- Resource consumption under a documented test workload.

All reported performance numbers must come from a reproducible run and include the workload and environment. Do not present targets or estimates as measured results.

## Disclaimer

This is an engineering and research project. Its alerts and service rankings are decision support for incident investigation; they are not proof of causality or a substitute for operator judgment.
