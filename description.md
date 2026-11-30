# Project Design and Implementation Phases

## 1. Mục đích tài liệu

Tài liệu này chia dự án **Multi-Signal AIOps Platform for Microservices** thành các phase có đầu ra, phụ thuộc và tiêu chí nghiệm thu rõ ràng. Kiến trúc đích được thiết kế đầy đủ, nhưng mỗi phase phải để lại một lát dọc có thể chạy, kiểm thử và review được. Không xem việc kết nối nhiều sản phẩm là bằng chứng dự án đã hoàn thành.

## 2. Phạm vi và nguyên tắc thiết kế

### Bài toán

Thu thập logs, metrics và distributed traces từ một hệ thống microservices; xử lý telemetry theo streaming; phát hiện tín hiệu bất thường; tương quan các tín hiệu thành incident; cung cấp timeline và bằng chứng để hỗ trợ kỹ sư điều tra.

### Ngoài phạm vi cam kết

- Không tuyên bố model tự xác định nguyên nhân gốc chính xác nếu chưa có đánh giá nhân quả phù hợp.
- Không dùng LLM làm bộ phát hiện hoặc nguồn dữ kiện telemetry.
- Không cam kết production-grade/high availability chỉ dựa vào demo local.
- Không thêm công nghệ tương đương chỉ để tăng số lượng thành phần.

### Nguyên tắc

1. Một công nghệ cho mỗi trách nhiệm; lựa chọn Kafka hoặc Redpanda, không mặc định triển khai cả hai.
2. Ưu tiên giao thức mở và schema rõ ràng; giữ liên kết giữa service, timestamp, trace ID và incident.
3. Xử lý event-time, dữ liệu trễ, duplicate, replay, checkpoint và khôi phục như các yêu cầu cần kiểm thử.
4. Lưu được dữ liệu cần thiết để tái lập phân tích; tách raw khỏi curated data.
5. Có baseline dễ giải thích trước khi thêm mô hình phức tạp.
6. Mọi kết luận hiển thị phải truy ngược được về log, metric, trace hoặc quy tắc đã áp dụng.
7. Mọi chỉ số hiệu năng phải đo được, có mô tả workload và môi trường.
8. Chỉ mở rộng phạm vi sau khi lát hiện tại có tiêu chí nghiệm thu và tài liệu review.

## 3. Kiến trúc đích

```text
Kubernetes microservices + OpenTelemetry SDK
  → OpenTelemetry Collector
  → Apache Kafka (selected for Phase 2/local streaming; OTLP Protobuf topics)
  → Apache Flink
      ├─ MinIO/S3 + Iceberg: raw/curated history, replay, training
      ├─ OpenSearch: log/event search
      ├─ Prometheus-compatible store: metrics
      └─ Tempo: distributed traces
  → feature pipeline + anomaly detection + event correlation
  → Incident API + alerting + timeline + evidence links
  → Grafana; optional grounded LLM summary
```

Phase 2 (Kafka/Collector), Phase 3 (Flink/Iceberg/Polaris scoped) và Phase 4 (OpenSearch/Prometheus/Tempo/Grafana scoped) đã triển khai trong profile local tương ứng. Alerting, LLM và MCP adapter vẫn là kiến trúc đề xuất, chưa triển khai; Phase 5 và Phase 6 đã triển khai scoped; Phase 7 trở đi chưa bắt đầu.

Môi trường phát triển có thể bắt đầu bằng Docker Compose. Kubernetes là môi trường đích để thể hiện triển khai workload và vận hành; không bắt buộc mọi backend phải chạy trong Kubernetes nếu điều đó làm demo cá nhân quá nặng. Cần ghi rõ profile local và profile Kubernetes khác nhau ở đâu.

Đề xuất lựa chọn stack tổng thể đang chờ Project Owner quyết định tại [`docs/decisions/0001-proposed-target-stack.md`](docs/decisions/0001-proposed-target-stack.md). Quyết định Kafka cho Phase 2 đã được chấp thuận có phạm vi; Phase 2, Phase 3 và Phase 4 đã triển khai scoped và đang chờ Architect review/Project Owner acceptance. Các lựa chọn còn lại trong ADR vẫn chưa phải quyết định cuối cùng; Phase 5 và Phase 6 đã triển khai scoped; Phase 7 trở đi chưa bắt đầu.

## 4. Các phase

### Phase 0 — Foundation, specification, and reproducible failure workload

**Mục tiêu:** Tạo hợp đồng dữ liệu ban đầu và workload có thể sinh lỗi đã biết trước; đây là nguồn ground truth cho pipeline và đánh giá. Phase này đã được Project Owner ủy quyền triển khai riêng, không bao gồm Phase 1.

**Thiết kế/công việc đã triển khai:**
- Workload HTTP ba service trong một tiến trình local: `gateway → orders → inventory`; mỗi service lắng nghe trên cổng localhost động.
- Scenario labels tường minh: `baseline`, `latency`, `http_5xx`, `timeout_retry`, `dependency_failure`; kết quả kỳ vọng và HTTP status được khai báo cùng fixture trong `demo/workload.py`.
- `orders` gọi `inventory` qua HTTP; timeout/retry có giới hạn hai lần gọi. Kịch bản dependency failure mô phỏng dependency không khả dụng bằng HTTP 503.
- Sinh `run_id` trước khi gọi gateway; gắn cùng `run_id` vào mọi event và dùng `event_id` duy nhất cho từng event để consumer nhóm event theo run và phân biệt bản ghi.
- Kết quả run có `ground_truth`: `scenario_id`, `injected_service` (null cho baseline), `fault_type` (null cho baseline), `expected_outcome`, `scenario_start_utc` và `scenario_end_utc`. Cửa sổ bắt đầu ngay trước request gateway và kết thúc sau khi nhận response cùng telemetry flush đã cấu hình; thời gian là UTC ISO 8601.
- Khi dùng `--events PATH`, ghi event JSONL và manifest `PATH.run.json` với metadata/ground truth của run; consumer nối manifest và events bằng `run_id`.
- Mỗi request phát sinh các event synthetic dạng log, metric và trace; dùng chung `trace_id`, có service name, timestamp UTC, scenario label và thông tin span cha/con.
- Cấu hình thời gian local tại `demo/config.json`; schema envelope ban đầu tại `demo/telemetry.schema.json`.
- Chỉ dùng Python standard library; chưa thêm CI hoặc backend telemetry.

**Đầu ra:** `demo/workload.py`, cấu hình local, schema telemetry, unit tests, lệnh chạy và tài liệu Phase 0 (`README.md`, báo cáo `docs/PHASE_0_REPORT.md`).

**Trạng thái:** Implementation hoàn tất. Architect review đã passed sau khi sửa các findings; Project Owner acceptance đang pending. Review pass không đồng nghĩa phase đã được owner nghiệm thu.

**Tiêu chí/bằng chứng triển khai:** Workload trả đúng kết quả cho các scenario; ghi ground truth fault/window; gắn `run_id` lên mọi event; nhãn độc lập với model; retry timeout bị giới hạn; signals liên kết bằng trace ID. Bằng chứng và trạng thái chi tiết nằm trong [`docs/PHASE_0_REPORT.md`](docs/PHASE_0_REPORT.md).

**Phụ thuộc:** Không.

### Phase 1 — OpenTelemetry instrumentation and collection

**Mục tiêu:** Thu thập ba loại tín hiệu và xác nhận chúng có thể liên kết với nhau.

**Thiết kế/công việc:**
- Instrument ba service bằng OpenTelemetry Python SDK 1.44.0; mỗi service có Resource riêng với `service.name`.
- Tạo server/client spans, propagate W3C Trace Context qua HTTP headers, gắn OTel log records với trace/span hiện hành.
- Phát request count/error counters và duration histogram; chỉ dùng các thuộc tính bounded (method, status, scenario), không dùng `run_id`/`trace_id` làm metric attributes.
- Collector config nhận OTLP/HTTP cho logs/metrics/traces, áp dụng memory limiter, resource (`deployment.environment.name=local`) và batch processors, xuất qua `debug` exporter.
- Với dependency pin 1.44.0, OTLP Logs exporter hiện được import từ module private `_log_exporter`; chưa thấy public import path được tài liệu Python chính thức hỗ trợ. Giữ pin và test import này khi nâng cấp vì Logs API/SDK còn đang phát triển.
- Collector chạy riêng qua Compose; host chỉ publish `127.0.0.1:4318`. Không thêm backend hoặc broker.
- Unit/integration tests dùng in-memory SDK exporters, không cần Collector chạy.

**Đầu ra:** `demo/telemetry.py`, instrumented workload, `requirements.txt`, Collector/Compose config và hướng dẫn kiểm tra; Phase 0 JSONL/manifest safety và ground-truth/run-ID contract được giữ nguyên.

**Nghiệm thu:** Mỗi scenario tạo OTel signals; resource service identity đúng cho từng service; trace parent/child đi qua W3C headers; logs gắn trace/span ID; request/error metrics và duration histogram tồn tại, không có ID cardinality cao. Collector smoke nhận cả ba signals nếu runtime khả dụng.

**Phụ thuộc:** Phase 0.

**Trạng thái:** Implementation complete sau khi test in-memory cho cả năm scenario và kiểm tra cấu hình/CLI hoàn tất. Collector receipt smoke được ghi riêng theo bằng chứng thực tế. Architect review đã passed sau khi ghi nhận private OTLP Logs exporter dependency và rủi ro tương thích; Project Owner acceptance đang pending.

### Phase 2 — Event transport and streaming data contract

**Mục tiêu:** Đưa telemetry vào broker qua các topic có hợp đồng ổn định.

**Thiết kế/công việc:**
- Quyết định riêng cho Phase 2: Apache Kafka 4.1.2, single-node KRaft local; không phê duyệt các đề xuất còn lại trong ADR-0001.
- Collector Contrib 0.143.0 xuất OTel logs/metrics/traces dạng OTLP Protobuf tới ba topic `aiops.otlp.{logs,metrics,traces}.v1`; giữ nguyên Phase 0 JSONL, không đưa JSONL vào đường OTel/Kafka.
- Topic có một partition, replication factor 1 và retention 7 ngày. Logs/traces key theo trace ID; metrics key theo resource attributes. Thay đổi phá vỡ wire contract dùng topic version mới.
- OTLP request sai định dạng bị Collector receiver từ chối trước khi Kafka; exporter retry có backoff tối đa năm phút, queue RAM tối đa 1.000 batches; hết thời gian retry hoặc đầy queue có thể làm mất dữ liệu. Retry có thể tạo duplicate; consumer cần idempotency.
- Đo khả năng ingest bằng workload mô tả được.

**Đầu ra:** Broker config, topic/schema contracts, producer path và smoke/integration tests.

**Nghiệm thu:** Telemetry vào đúng topic; payload hợp lệ được đọc lại; payload OTLP không hợp lệ bị receiver từ chối và không âm thầm đi vào topic.

**Phụ thuộc:** Phase 1.

**Trạng thái hiện tại:** Kafka/Collector config và hợp đồng topic đã được kiểm tra; baseline produce/read-back, malformed OTLP rejection và phép đo ingest local nhỏ đã chạy qua Docker. Implementation Phase 2 hoàn tất cho scoped slice; Architect review chưa passed và Project Owner acceptance đang pending. Trạng thái Phase 3 trở đi được ghi riêng trong bảng cuối tài liệu.

### Phase 3 — Flink event-time processing and lakehouse

**Mục tiêu:** Chuẩn hóa và tổng hợp stream, đồng thời lưu lịch sử có thể replay.

**Thiết kế/công việc:**
- Scoped Phase 3 decision: Apache Flink `2.2.1` + PyFlink `2.2.1`, Kafka SQL connector `5.1.0-2.2`, Iceberg `1.12.0` (`iceberg-flink-runtime-2.2`), Polaris `1.9.0`; Kafka `4.1.2` Phase 2 được tái sử dụng. Broker/exporter Phase 2 không đổi.
- Root `compose.yaml` là entrypoint chuẩn (`name: aiops`), include các định nghĩa hiện có và giữ chọn phase bằng profile; lệnh chuẩn từ checkout là `docker compose --profile phase3 up -d --build` (không `-p`/`-f`), tự build image (JDK/Python/jars có checksum), health-check Kafka/MinIO/Polaris, tạo topic bằng service init, tạo bucket/catalog, rồi chạy job. `docker compose up` không profile không chọn service nào. Phase 0–2 giữ lệnh trực tiếp cũ làm compatibility path; `--profile streaming` chỉ bật Kafka + Collector.
- Raw topic → Iceberg `raw` giữ nguyên wire bytes dưới dạng base64 (`payload_b64`) cùng topic/partition/offset/timestamp/hash/size; decode OTLP logs/metrics/traces; malformed/unsupported và quá muộn vào `quarantine` với source metadata, không chứa payload; valid record tạo aggregate event-time 10 giây theo service/signal vào `curated`.
- Dedup bounded theo `signal_id` (hash nội dung, không dùng Kafka offset) với state TTL 10 phút; Kafka offset vẫn là identity của raw. Watermark bounded out-of-orderness 5 giây khai báo trong DDL từng Kafka source (Kafka record timestamp); allowed lateness 5 giây. Không dùng idleness toàn cục/wall clock. Mỗi signal có pipeline decode/valid/dedup/late/window độc lập và chỉ union output sau các operator time-sensitive, nên một topic im lặng không chặn window của signal khác; signal hoàn toàn im lặng vẫn cần một event mới cùng topic hoặc bounded completion để đóng window của chính nó.
- Checkpoint bật 5 giây, lưu local volume; job hỗ trợ `RESTORE_FROM` (checkpoint/savepoint path) và đã xác minh restore từ checkpoint với source state + window/dedup state. Replay/bounded và restore dùng namespace Iceberg/checkpoint/consumer-group riêng (`ICEBERG_DB`, `CHECKPOINT_DIR`, `KAFKA_GROUP_ID`) để không làm bẩn bảng append của profile chính. Topology per-signal không restore được checkpoint cũ. Khi nâng cấp, để trống `RESTORE_FROM` và dùng checkpoint/group/namespace mới; `earliest-offset` đọc lại lịch sử còn trong Kafka, còn `latest-offset` bỏ qua backlog. Không tuyên bố exactly-once ngoài bằng chứng.
- MinIO upstream image/binary không pull được trong môi trường hiện tại; profile dùng image MinIO đóng gói bởi Bitnami (`2025.5.24`, digest pin) và cần Project Owner quyết định chấp nhận packaging này hoặc cung cấp nguồn MinIO chính thức.

**Đầu ra:** `phase3/` (job, contracts, bootstrap, readback, Compose, Dockerfile, requirements), `tests/test_phase3_contracts.py`, hướng dẫn README và báo cáo Phase 3.

**Nghiệm thu:** Kết quả tổng hợp đúng trên fixture; late/duplicate/malformed events có hành vi được định nghĩa; restore từ checkpoint và bounded replay đã chạy trong namespace tách biệt; regression logs-only xác nhận window log xuất hiện khi metric/trace rỗng; late/malformed được quarantine; topology per-signal đã restore được trên checkpoint mới, còn checkpoint topology cũ bị từ chối rõ ràng (không silently ignore state).

**Phụ thuộc:** Phase 2.

**Trạng thái hiện tại:** Implementation của slice Phase 3 chạy end-to-end trong profile local: raw/curated/quarantine ghi và đọc lại được, malformed/duplicate/late fixture có hành vi được kiểm chứng, restore từ checkpoint và bounded replay chạy trong namespace tách biệt. Mỗi signal có watermark/window độc lập nên topic im lặng không chặn signal khác; signal hoàn toàn im lặng vẫn cần event mới cùng topic hoặc bounded completion để đóng window của nó. Late event chỉ bị quarantine sau khi watermark của chính signal đó tiến. Topology per-signal không restore được checkpoint của bản union cũ (upgrade path đã ghi trong report). MinIO packaging archive chờ Project Owner quyết định. Chưa có nghiệm thu.

### Phase 4 — Signal backends and evidence retrieval

**Mục tiêu:** Cho phép truy vấn log, metric, trace và lịch sử đã chuẩn hóa.

**Thiết kế/công việc:**
- Profile `phase4` trên root `compose.yaml` (`name: aiops`) bật Kafka, Collector fan-out, OpenSearch `2.19.1`, Prometheus `3.5.0`, Tempo `2.7.2`, Grafana `11.6.1`; không bật Flink/MinIO/Polaris, không thêm broker/store.
- Collector Contrib `0.143.0` fan-out giữ Kafka topics Phase 2/3, đồng thời gửi log sang OpenSearch (SS4O), metrics sang Prometheus exporter để scrape, traces sang Tempo OTLP; queue/retry riêng từng exporter.
- OpenSearch index template `aiops-logs` dùng `flat_object` cho `resource`/`attributes`, keyword cho `traceId`/`spanId`, date cho `@timestamp`; log mang trace ID để nối sang Tempo.
- Prometheus label bounded (`service_name`, `scenario_id`, `http_response_status_code`, `http_request_method`, `job`, `instance`, `exported_job`, `otel_scope_name`); bỏ `service.instance.id`; histogram bucket cumulative được kiểm tra.
- Grafana datasource `prometheus`, `tempo`, `opensearch-logs`; dashboard tối giản `phase4-evidence` cho metric/log/trace, không phải alert/incident dashboard Phase 7.
- Helper `phase4/evidence.py` query/smoke bounded; `phase4/history_check.py` decode Iceberg raw để tái lập curated aggregate.

**Đầu ra:** `phase4/` (Compose, collector, OpenSearch template, Prometheus, Tempo, Grafana provisioning/dashboard, evidence/history helper), `tests/test_phase4_config.py`, runbook và báo cáo Phase 4.

**Nghiệm thu:** Một request synthetic `http_5xx` được điều tra xuyên metric → log → trace trong cùng khoảng thời gian; log OpenSearch mang trace ID; Tempo trả cùng trace với span gateway/orders/inventory; Prometheus histogram cumulative và label bounded; lịch sử Iceberg raw tái lập curated aggregate. Đã chạy thực tế.

**Phụ thuộc:** Phase 1–3.

**Trạng thái hiện tại:** Implementation scoped complete; runtime Phase 4 và historical cross-check đã chạy; Architect review đã pass, Project Owner acceptance pending. Giới hạn: OpenSearch drop log khi backend outage (Kafka raw còn để replay), Tempo TraceQL search không khả dụng trong monolithic/local, Prometheus chỉ serving retention ngắn; chạy Phase 4 và Phase 3 tuần tự trên máy nhỏ.

### Phase 5 — Feature pipeline and anomaly detection

**Mục tiêu:** Phát hiện bất thường đa tín hiệu và so sánh với baseline.

**Thiết kế/công việc:**
- Feature contract version `5.0.0` theo service/window 10 giây, lấy từ Iceberg `raw` của Phase 3 (decode OTLP bằng `phase3.contracts`), không chỉ fixture. Feature gồm request rate, error rate, trace latency p50/p95/p99, error-log/template counts, failed spans, retry/timeout khi tín hiệu thật có; mỗi row có provenance (offset/record count/window) và cờ sparse/missing.
- Label lấy từ Phase 0 run manifest (evaluation-only); feature extractor và model input không chứa `run_id`, `scenario_id`, `trace_id`, `injected_service` hay nhãn.
- Baseline rule giải thích được: error rate > calibration p99 (floor 0.05), latency p95 > 1.5x calibration p99 (floor 50 ms), hoặc failed span/retry/timeout > 0. Isolation Forest seed 42, `n_estimators=200`, threshold lấy **per-window calibration quantile 0.05** trên baseline calibration (không phải bảo đảm run-level FPR).
- Split theo run độc lập: 4 baseline train, 2 baseline calibration, 10 held-out test (2 baseline + 2 mỗi scenario `http_5xx`, `latency`, `timeout_retry`, `dependency_failure`). Manifest duplicate/invalid interval bị từ chối; window overlap nhiều run bị loại là ambiguous; run không có row báo missing coverage, không tính TN; anomaly không có row báo unavailable, không tính miss.
- MLflow local file store (`phase5/mlruns`, ignored): params, feature file hash, split fingerprint, versions, per-scenario metrics; readback bằng `python -m phase5.run mlflow-readback`.

**Đầu ra:** `phase5/` (feature contract/extractor, labels, evaluation, entrypoint, requirements), `tests/test_phase5_*.py`, README và báo cáo Phase 5.

**Nghiệm thu:** Fresh capture 16 run (8 baseline + 2 mỗi `http_5xx`, `latency`, `timeout_retry`, `dependency_failure`), mỗi run căn biên 10 giây, drain 2 giây; 48 feature row/16 window từ 795 raw/2.247 decoded; 0 sparse, 0 unmatched, 0 ambiguous. Baseline rule: FPR 0.0, P/R/F1 1.0 cho cả bốn scenario anomaly, event-time delay median 8.03/8.34/8.48/8.37 giây. Isolation Forest: FPR 1.0 (2/2 baseline test), P 0.5, R 1.0, F1 0.667 cho anomaly, cùng delay. Không có miss; kết quả chỉ là synthetic, denominator nhỏ, không phải production/causal claim.

**Phụ thuộc:** Phase 0, 3 và 4.

### Phase 6 — Event correlation, incident API, and service ranking

**Mục tiêu:** Gom anomalies liên quan thành incident có timeline và xếp hạng service phục vụ điều tra. Sau khi Incident API và evidence retrieval ổn định, có thể bổ sung tùy chọn một MCP adapter chỉ đọc để client MCP truy vấn incident, timeline và evidence.

**Thiết kế/công việc đã triển khai (scoped):**
- Phase 5 baseline detector được mở rộng để xuất **per-window detection artifact** schema `1.1.0` (`phase5.run evaluate --detections-out`): mỗi detection có service, event-time window, score dạng max threshold ratio, reasons (metric/observed/threshold/operator/ratio), signal flags, sparse và provenance (record count/offset). Artifact có `coverage.scored_windows` tường minh cho các window được assign đúng một run; ambiguous/unmatched window không được tính là coverage. Artifact không chứa run ID, scenario label, injected service, ground truth hay trace ID.
- Correlation deterministic: grouping theo explicit proximity (mặc định 30 giây), declared topology (`phase6/topology.json`, `gateway → orders → inventory`), max topology hops (mặc định 2) và max incident span (mặc định 120 giây). Detection trùng ID được dedupe; trùng window nhưng khác ID hoặc cùng ID khác nội dung bị từ chối; input out-of-order được sort ổn định. Artifact schema không hỗ trợ bị từ chối trước normalization. `--observation-end-ms` sớm hơn artifact end bị từ chối, không xuất detection muộn hơn boundary. Incident ID là hash của detection đầu tiên + window bắt đầu, nên ổn định khi detection mới join.
- Lifecycle: incident mở tại detection đầu tiên, cập nhật khi detection liên quan đến; chỉ đóng khi observation boundary tường minh đã vượt `last_seen + close_after_seconds` (mặc định 30 giây). Không dùng wall-clock. Timeline có `incident_opened`, `detection`, `incident_updated`, `incident_closed` theo thứ tự deterministic.
- Ranking: component scores `onset` (0.30), `magnitude` (0.35), `persistence` (0.15), `propagation` theo declared topology (0.20); explanation nêu first window, peak score, số window và quan hệ topology; uncertainty nêu rõ đây là investigation aid, không phải causal proof. Chỉ service có detection được rank; service vắng mặt không được coi là khỏe mạnh.
- Evidence references: service/time scope + detection provenance. API route `evidence` trả stored refs; `live=true` tái sử dụng Phase 4 query semantics (OpenSearch log → actual trace ID, Tempo span detail, Prometheus aggregate counters). Aggregate metrics được tách khỏi request-level log/trace; upstream failure được báo theo từng source; không nhận upstream URL/credential từ query, window/limit bị chặn.
- Read-only FastAPI (`phase6/api.py`): `GET /health`, `GET /incidents` (filter status/service, limit/offset), `GET /incidents/{id}`, `GET /incidents/{id}/timeline`, `GET /incidents/{id}/evidence` (stored hoặc live). API bind loopback, không có route mutation. Snapshot là file JSON versioned với `snapshot_id` là content hash; không thêm database.
- Held-out evaluation (`phase6/cli evaluate`) dùng Phase 0 manifest chỉ để chấm top-k. Evaluation dùng `scored_windows` từ snapshot để loại run không có telemetry khỏi claimed negative; baseline run không có coverage bị loại và báo riêng; baseline run có nhiều incident vẫn tính false incidence và được báo `multiple_incident_runs`; anomaly run không có coverage là missing coverage (không phải miss); run→incidents ambiguity và incident→runs (reverse) ambiguity bị loại khỏi ranking denominator và báo riêng. Không dùng ground truth để group/rank.
- Không triển khai MCP adapter, alerting, LLM, Kubernetes hay auto-remediation.

**Đầu ra:** `phase6/` (correlation, topology, evaluation, evidence, API, CLI, requirements, topology fixture), `tests/test_phase5_detection_artifact.py`, `tests/test_phase6_*.py`, README và báo cáo Phase 6.

**Nghiệm thu:** Với fresh synthetic capture 16 run (8 baseline + 2 mỗi `http_5xx`, `latency`, `timeout_retry`, `dependency_failure`), Phase 5 tạo 48 feature row/16 window, 24 per-window detection và 48 scored service/window coverage entry. Correlation với `--max-incident-span-seconds 15` tạo 8 incident, mỗi incident đủ 3 service. Evaluation: 2/2 covered mỗi anomaly scenario, 0 missing coverage, 0 missing incident, 0 run→incidents ambiguity, 0 reverse ambiguity; baseline false-incidence 0/2 với 0 missing coverage, 0 multiple-incident run, 0 reverse ambiguity. Top-1 injected service 0/2 mỗi anomaly scenario (do cả ba service breach cùng threshold; ranking nghiêng về service trung tâm theo topology), top-3 2/2 mỗi scenario. Evidence coverage 8/8 incident và 24/24 ranked service. Live evidence cho một incident lấy được trace ID thật từ OpenSearch và 6 span từ Tempo. Default policy (30 giây proximity, 120 giây span) merge các run liền kề thành 2 incident (1 closed, 1 open) để thể hiện merge/lifecycle. Đây là kết quả synthetic, denominator nhỏ, không phải production/causal claim.

**Phụ thuộc:** Phase 5 và backend evidence ở Phase 4.

**Trạng thái hiện tại:** Implementation scoped complete; unit/API/evidence/correlation/evaluation-validity tests và fresh end-to-end synthetic evidence đã chạy. Evaluation dùng explicit scored-window coverage, loại missing/reverse-ambiguous coverage khỏi claimed negative/ranking denominator, và từ chối observation boundary sớm hơn artifact end. Architect review đã pass; Project Owner acceptance đang pending. Giới hạn: top-1 chưa tách được injected service khi mọi service có cùng detector score; ranking chỉ dùng declared topology, không suy luận causal; live evidence phụ thuộc Phase 4 đang chạy; API chỉ phục vụ một snapshot file tại một thời điểm.

### Phase 7 — Grafana, alerting, and optional grounded summary

**Mục tiêu:** Cung cấp trải nghiệm vận hành và điều tra xuyên suốt.

**Thiết kế/công việc:**
- Tạo dashboard service health, latency/error trends, pipeline health và incidents.
- Tạo alert có severity, deduplication/grouping và link đến incident/evidence.
- (Tùy chọn) Tạo LLM summary chỉ dựa trên evidence đã truy xuất; gắn nguồn cho từng nhận định, thể hiện phần chưa biết và kiểm thử hallucination.
- Giữ deterministic alerts hoạt động độc lập nếu LLM không khả dụng.

**Đầu ra:** Grafana dashboards/provisioning, alert rules và (nếu có) summary endpoint.

**Nghiệm thu:** Từ cảnh báo có thể mở incident, timeline và nguồn evidence; tắt LLM không làm hỏng detection/alerting.

**Phụ thuộc:** Phase 6.

### Phase 8 — Kubernetes deployment, CI/CD, reliability, and benchmark

**Mục tiêu:** Kiểm chứng khả năng dựng lại, triển khai và chịu lỗi trong phạm vi dự án.

**Thiết kế/công việc:**
- Đóng gói ứng dụng và cấu hình Kubernetes/Helm; quản lý config/secrets an toàn.
- Tạo CI cho lint, tests, schema/config validation và build images.
- Kiểm thử tải, restart, broker/processor interruption, late/duplicate events và storage/query behavior.
- Theo dõi độ trễ xử lý, consumer lag, checkpoint/recovery, tài nguyên và chất lượng cảnh báo.
- Ghi cách cài, giới hạn đã biết, benchmark environment và quy trình cleanup.

**Đầu ra:** Deployment manifests/charts, CI workflows, test/benchmark report, runbook và demo end-to-end.

**Nghiệm thu:** Có thể dựng lại theo tài liệu; test failure/recovery có kết quả; mọi số liệu được ghi kèm workload/hardware/config; không tuyên bố production readiness ngoài bằng chứng.

**Phụ thuộc:** Các phase trước; có thể xây CI sớm nhưng nghiệm thu toàn hệ thống ở đây.

## 5. Ma trận đánh giá tổng thể

| Khía cạnh | Thước đo / bằng chứng |
|---|---|
| Detection | Precision, recall, F1, false-positive rate, event-time delay proxy (offline) |
| Correlation | Incident grouping quality và service ranking top-k trên scenario có nhãn |
| Streaming | Throughput, end-to-end latency, late/duplicate handling, recovery behavior |
| Data quality | Tỷ lệ record hợp lệ, quarantine/DLQ counts, schema compatibility checks |
| Reliability | Restart/replay/checkpoint outcomes và consumer lag recovery |
| Resource use | CPU, memory, storage/query footprint trên workload công bố |
| Evidence usability | Khả năng truy ngược cảnh báo tới metric, log, trace cụ thể |

Không đặt trước số liệu thành tích. Xác định workload, môi trường, seed/scenario và quy trình đo; lưu kết quả để có thể chạy lại.

## 6. Quy trình tài liệu và review

- Trước phase: cập nhật `description.md` nếu scope, phụ thuộc, lựa chọn hoặc acceptance criteria đổi; ghi rõ quyết định và lý do.
- Sau mỗi phase: cập nhật README nếu trạng thái kiến trúc/khởi chạy thay đổi; bổ sung tài liệu vận hành, benchmark hoặc phase report phù hợp.
- Báo cáo phải phân biệt đã chạy, thất bại, bị chặn và chưa xác minh; không ghi kết quả dự kiến như kết quả đo được.
- Dừng sau khi hoàn tất phase được giao để Project Owner review; không tự động mở rộng sang phase kế tiếp.

## 7. Trạng thái hiện tại

| Phase | Trạng thái |
|---|---|
| Phase 0 — Foundation and failure workload | Implementation complete; Architect review passed after fixes; Project Owner acceptance pending |
| Phase 1 — Telemetry and collection | Implementation complete; Architect review passed after documenting private OTLP Logs exporter compatibility risk; Project Owner acceptance pending |
| Phase 2 — Event transport | Implementation complete; baseline Kafka smoke and local ingest measurement passed; Architect review and Project Owner acceptance pending |
| Phase 3 — Flink and lakehouse | Scoped implementation complete; raw/curated/quarantine, per-signal watermark, restore/replay và bounded history đã chạy; exactly-once chưa kiểm chứng; Architect review và Project Owner acceptance pending |
| Phase 4 — Signal backends | Scoped implementation complete; Phase 4 runtime, `http_5xx` evidence smoke, Grafana dashboard và historical Iceberg cross-check đã chạy; Architect review passed, Project Owner acceptance pending |
| Phase 5 — Detection and MLOps | Scoped implementation complete; feature extraction từ Iceberg OTLP history, baseline vs Isolation Forest, MLflow local smoke đã chạy; Architect review passed, Project Owner acceptance pending |
| Phase 6 — Correlation and incident API | Scoped implementation complete; per-window detections, deterministic incidents/ranking, read-only API và fresh end-to-end evidence đã chạy; Architect review passed, Project Owner acceptance pending |
| Phase 7 — Dashboard and summaries | Chưa bắt đầu |
| Phase 8 — Deployment and benchmark | Chưa bắt đầu |

Chỉ cập nhật trạng thái thành “đang làm”, “hoàn thành” hoặc “được duyệt” khi có căn cứ tương ứng; hoàn thành triển khai không đồng nghĩa với Project Owner đã duyệt phase.
