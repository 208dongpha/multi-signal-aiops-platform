# Báo cáo Phase 4 — Signal backends and evidence retrieval

## 1. Phạm vi và trạng thái

Phase 4 được Project Owner ủy quyền theo `description.md`: triển khai scoped candidate OpenSearch cho logs, Prometheus cho metrics, Grafana Tempo cho traces và Grafana cho dashboard kiểm tra bằng chứng từng signal. Không triển khai Phase 5+, MCP/LLM, production API, Kubernetes, alerting/incident dashboard Phase 7, hay backend/broker mới.

**Trạng thái:** implementation scoped đã chạy thực tế trong profile `phase4`; smoke `http_5xx`, dashboard provisioning, kiểm tra metric/log/trace và kiểm tra lịch sử Iceberg đều có bằng chứng. Architect review và Project Owner acceptance **chưa có**. Đây không phải phê duyệt stack cuối cùng.

## 2. Quyết định, phiên bản và nguồn xác minh

| Thành phần | Phiên bản/pin | Vai trò | Xác minh |
|---|---|---|---|
| Collector | `otel/opentelemetry-collector-contrib:0.143.0` | Fan-out OTLP/HTTP sang Kafka, OpenSearch, Prometheus endpoint, Tempo | `components` xác nhận `opensearch`, `prometheus`, `otlp`, `kafka` exporter; config collector khởi động `Everything is ready` |
| OpenSearch | `opensearchproject/opensearch:2.19.1` | Log/evidence search | Image pull/manifest OK; cluster health green; index template được chấp nhận |
| Prometheus | `prom/prometheus:v3.5.0` | Metrics serving/scrape | Target collector `up`; PromQL trả dữ liệu thật |
| Tempo | `grafana/tempo:2.7.2` | Trace store, OTLP receiver | Nhận trace qua Collector; `/api/traces/<id>` trả 6 span |
| Grafana | `grafana/grafana:11.6.1` | Datasource + dashboard | 3 datasource provisioned; dashboard load; query API trả dữ liệu |

Nguồn chính thức đã đọc/đối chiếu:

- OpenSearch exporter v0.143.0: SS4O là mapping mặc định; `mapping.mode: ss4o`; log document có `traceId`, `spanId`, `resource`, `attributes`, `severity`, `@timestamp` — <https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/v0.143.0/exporter/opensearchexporter>
- OpenSearch SS4O logs schema/mapping: <https://github.com/opensearch-project/opensearch-catalog/tree/main/schema/observability/logs/1.0.0>
- Prometheus exporter v0.143.0: `resource_to_telemetry_conversion`, metric/label normalization, histogram translation — <https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/v0.143.0/exporter/prometheusexporter>
- Prometheus pull model: <https://prometheus.io/docs/introduction/overview/>
- Tempo monolithic/local configuration: <https://grafana.com/docs/tempo/latest/configuration/>
- Grafana provisioning/datasources: <https://grafana.com/docs/grafana/latest/administration/provisioning/>
- OpenSearch documentation: <https://docs.opensearch.org/latest/>

**Quyết định kỹ thuật:**

- Root `compose.yaml` (`name: aiops`) include `phase4/compose.yaml`; file này include `phase3/compose.yaml` (và Phase 3 include collector streaming). Không lặp định nghĩa.
- `phase4` profile chỉ bật Kafka, Collector fan-out, OpenSearch, OpenSearch init, Prometheus, Tempo, Grafana. Flink/MinIO/Polaris **không** chạy trong profile này.
- Collector fan-out có queue/retry riêng cho từng exporter; Kafka path Phase 2/3 được giữ nguyên.
- OpenSearch dùng `flat_object` cho `resource`/`attributes` (OpenSearch không hỗ trợ `flattened` của Elasticsearch), `traceId`/`spanId` là keyword, `@timestamp` là date.
- Prometheus exporter tắt `resource_to_telemetry_conversion`; transform processor chỉ copy `service.name` vào label `service_name` và xoá `service.instance.id`. Không có trace/run/service-instance ID trong label. Bật `send_timestamps: true` để giữ timestamp OTLP của sample, cho phép evidence từ chối counter cũ dù giá trị vẫn dương.
- Grafana dùng datasource core `prometheus`, `tempo`, `elasticsearch` trỏ OpenSearch; dashboard tối giản `phase4-evidence` gồm metric, log và trace panel.
- Không thêm broker/store. Tempo dùng local storage trong volume riêng, không dùng MinIO của Phase 3.

## 3. Topology và profile switching

```text
Demo workload (OTLP/HTTP :4318)
  → otel-collector-phase4
      ├── Kafka aiops.otlp.{logs,metrics,traces}.v1   (Phase 3 lake path)
      ├── OpenSearch aiops-logs                        (logs)
      ├── Prometheus exporter :8889 → Prometheus       (metrics, scrape)
      └── Tempo OTLP gRPC :4317                        (traces)

Grafana (Prometheus, Tempo, OpenSearch/Elasticsearch datasources)
  → dashboard phase4-evidence
```

- `docker compose --profile phase4 up -d --build`: Kafka + Collector + OpenSearch + Prometheus + Tempo + Grafana; không chạy Flink.
- `docker compose --profile phase3 up -d --build`: Kafka + Collector (Kafka-only) + Flink/MinIO/Polaris; không chạy backend Phase 4.
- `docker compose --profile streaming up -d --build`: Kafka + Collector.
- Phase 0–1 giữ lệnh trực tiếp `docker compose -f collector/compose.yaml up -d`.
- Chỉ chạy một profile tại một thời điểm nếu dùng chung cổng; stop profile hiện tại trước khi chuyển. `stop`/`down` **không** dùng `-v` để giữ volume.
- Test runtime dùng project tách biệt `aiops-p4`; root canonical vẫn là `aiops`. Các group cũ (`aiops-phase3`, `aiops-p3-kafka`, `aiops-p3-probe`, ...) là test trước đây, không bị xoá.

## 4. Files

- `phase4/compose.yaml`
- `phase4/collector/otel-collector-phase4.yaml`
- `phase4/opensearch/index-template.json`
- `phase4/prometheus/prometheus.yml`
- `phase4/tempo/tempo.yaml`
- `phase4/grafana/provisioning/datasources/datasources.yaml`
- `phase4/grafana/provisioning/dashboards/dashboards.yaml`
- `phase4/grafana/dashboards/phase4-evidence.json`
- `phase4/evidence.py` (query/smoke helper, stdlib)
- `phase4/history_check.py` (Iceberg raw → curated cross-check)
- `phase4/__init__.py`
- `tests/test_phase4_config.py`
- `tests/test_phase4_evidence.py`
- `compose.yaml` (root include chuyển sang phase4)
- `README.md`, `description.md`, `docs/decisions/0001-proposed-target-stack.md`, báo cáo này.

## 5. Ma trận nghiệm thu

| Tiêu chí | Bằng chứng | Trạng thái |
|---|---|---|
| Profile Phase 4 khởi động bằng một lệnh, project `aiops` | `docker compose --profile phase4 config --format json` → `name=aiops`; boot `aiops-p4` với 8 service; `docker compose up` không profile không chọn service | PASS |
| Phase 0–3 vẫn hoạt động | `--profile phase3 config --services` trả đủ Kafka/init/MinIO/Polaris/Flink; `--profile streaming` trả Kafka+Collector; file Phase 0–1 không đổi | PASS |
| OpenSearch nhận log thật | 21 document trong `aiops-logs`; document có `traceId`, `resource.service.name`, `attributes.scenario.id`, `severity.text`, `@timestamp`, `body` | PASS |
| Mapping đúng field thật | Template `aiops-logs` áp dụng: `traceId`/`spanId` keyword, `@timestamp` date, `resource`/`attributes` `flat_object`, `severity.text` keyword | PASS |
| Prometheus nhận metric, label bounded | `http_server_request_count_total`, `http_server_request_errors_total`, `http_server_request_duration_seconds_bucket`; label active: `service_name`, `scenario_id`, `http_response_status_code`, `http_request_method`, `job`, `instance`, `exported_job`, `otel_scope_name`; không có `service_instance_id`/trace/run | PASS |
| Histogram cumulative đúng | Bucket `le` tăng dần, `buckets_cumulative=true`, `count_equals_inf_bucket=true` | PASS |
| Tempo nhận OTLP và trả trace | Trace `e4e8a403f9c73e56c6872a6e00c6080c` (từ workload run `2a96a0ac...`): 6 span, service gateway/inventory/orders, error span > 0; `returned_trace_ids` chứa đúng trace yêu cầu | PASS |
| Log và trace cùng trace ID | Log `traceId=e4e8...`, `@timestamp` trong `[scenario_start, scenario_end + timeout]`; Tempo `returned_trace_ids=[e4e8...]`; dashboard trace-by-ID trả cùng trace | PASS |
| Grafana datasource/dashboard | 3 datasource provisioned; dashboard `phase4-evidence` load; Prometheus/Tempo/OpenSearch query API trả 200 | PASS |
| Smoke `http_5xx` | Workload trả actual trace ID và scenario start/end; log phải đúng trace + time; metrics timestamp hiện tại; Tempo returned IDs khớp; checks đều true | PASS |
| Stale/mismatch regression | Unit tests: log cũ sai trace/time fail; Tempo trả trace khác fail; metric timestamp cũ fail; normalize hex/base64 | PASS |
| Repeat smoke | Hai lần liên tiếp với trace ID khác nhau, checks đều true | PASS |
| Negative runtime | Stop Collector, `smoke --timeout 8` → exit 1; không pass bằng log/counter cũ | PASS |
| Historical Iceberg raw → curated | Bounded Phase 3 job vào `phase4hist`; `history_check` cho gateway 16/16, orders 17/17, inventory 17/17 window khớp; raw 244 row, 687 record decode | PASS |
| Failure independence | Stop OpenSearch: metrics `latency` = 3 và Tempo có trace mới; log bị drop; restart OpenSearch và gửi workload mới → log `latency` = 3 | PASS (có giới hạn drop log) |
| Evidence timeout bounded | `smoke --timeout 8` khi Collector down kết thúc sau 8s, exit 1, không pass bằng dữ liệu cũ | PASS |
| Public bind/credential | Tất cả port map `127.0.0.1`; không credential thật; mật khẩu local mặc định | PASS |
| Phase 5+ / MCP / API / K8s | Không có file/dịch vụ nào | PASS (không triển khai) |

## 6. Lệnh và kết quả thực tế

Môi trường: Windows, Docker Desktop 29.9.3, giới hạn ~7.5 GiB; Python 3.12 trong `.venv`; uv 0.12.17.

| Lệnh | Kết quả |
|---|---|
| `docker compose --profile phase4 up -d` (project test `aiops-p4`) | PASS — OpenSearch healthy, Prometheus/Tempo/Grafana/Collector up; `opensearch-init` exit 0 sau khi template được sửa sang `flat_object` |
| `docker compose --profile phase4 up -d` (canonical `aiops`) | PASS — group `aiops` chạy Grafana 11.6.1; smoke canonical trace `e4e8a403...` với 3 request/3 error, 6 span, checks all true |
| `docker compose --profile phase4 config --format json` | `name=aiops`; 8 service phase4 |
| `docker compose --profile phase3 config --services` | `kafka,kafka-init,minio,otel-collector,polaris,phase3-bootstrap,phase3-job` |
| `docker compose up` (không profile) | exit 1, `no service selected`; không tạo container |
| `python -m phase4.evidence smoke --scenario http_5xx --timeout 60` | PASS — run `2a96a0ac...`, trace `e4e8a403...`; metrics 3/3, `metrics_current=true`; log đúng trace/time; Tempo returned ID khớp; 6 span; checks all true |
| `python -m phase4.evidence query --service gateway --scenario baseline` | PASS — histogram cumulative, count = inf bucket, không label unbounded |
| Grafana `GET /api/datasources` + `/api/ds/query` (Prometheus, Tempo, OpenSearch) | PASS — Prometheus/Tempo/OpenSearch panel query trả frames |
| Tempo `GET /api/search?tags=service.name=gateway` | PASS — trace list; proxy qua Grafana cũng trả cùng trace |
| Bounded Phase 3 job `-e BOUNDED=1 -e ICEBERG_DB=phase4hist` | PASS — `phase3 job finished` |
| `history_check.py --db phase4hist --service gateway` | PASS — 16 window khớp; `raw_windows=16`, `mismatches=[]` |
| `history_check.py --db phase4hist --service orders` | PASS — 17/17 |
| `history_check.py --db phase4hist --service inventory` | PASS — 17/17 |
| Stop OpenSearch + workload `latency` | Metrics `scenario_id=latency` = 3; Tempo có trace mới; Collector log `Dropping data` `dropped_items=3` cho OpenSearch; log latency = 0 |
| Restart OpenSearch + workload `latency` | Log `scenario_id=latency` = 3; Collector phục hồi |
| `python -m phase4.evidence smoke --timeout 8` khi Collector/OpenSearch down | exit 1 sau 8s; log của trace mới không có nên không pass bằng dữ liệu cũ |
| `uv run --no-project --python .venv\Scripts\python.exe python -m unittest discover -s tests -v` | PASS — 26 tests |

### 6a. Smoke output chính

```json
{
  "run_id": "2a96a0acd422414890b64acfdcf0d6c6",
  "trace_id": "e4e8a403f9c73e56c6872a6e00c6080c",
  "scenario_start_utc": "2026-11-30T03:30:32.350804+00:00",
  "scenario_end_utc": "2026-11-30T03:30:32.922367+00:00",
  "log_trace_ids": ["e4e8a403f9c73e56c6872a6e00c6080c"],
  "trace_returned_ids": ["e4e8a403f9c73e56c6872a6e00c6080c"],
  "metrics": {
    "count_metric": "http_server_request_count_total",
    "error_metric": "http_server_request_errors_total",
    "requests_total": 3.0,
    "errors_total": 3.0,
    "metrics_current": true,
    "sample_timestamps_ms": [1796009435526.0, 1796009437619.0, 1796009439420.0]
  },
  "trace_services": ["gateway", "inventory", "orders"],
  "trace_span_count": 6,
  "checks": {
    "metrics_present": true,
    "metrics_current": true,
    "log_has_trace_id": true,
    "log_in_window": true,
    "tempo_same_trace": true,
    "tempo_all_spans_match": true,
    "tempo_all_services": true,
    "tempo_has_error_spans": true,
    "histogram_cumulative": true,
    "bounded_labels": true
  }
}
```

Log sample: `@timestamp=2026-11-30T03:30:32.4707072Z`, `service=gateway`, `scenario=http_5xx`, `severity=ERROR`, `traceId=e4e8...`, `body=forwarded request to orders`. Timestamp nằm trong scenario window; trace ID lấy từ `run_scenario` return, không phải echo giá trị yêu cầu.

**Không claim attribution per-request từ metric tổng hợp.** Metric chỉ constrain service/scenario/khoảng thời gian; log và trace cung cấp bằng chứng request-level. Metric `http.server.request.count` là counter theo service/status/scenario, không phải số request chính xác của một trace.

### 6b. Historical Iceberg

Bounded Phase 3 job đọc lại các Kafka message do Phase 4 tạo, ghi vào `phase4hist`; `history_check.py` decode `raw.payload_b64` bằng `phase3.contracts.decode_message`, tính lại 10 giây window theo service/signal và so sánh với `curated`:

```text
gateway:   raw_rows=244 decoded_records=687 windows=16 status=PASS mismatches=[]
orders:    raw_rows=244 decoded_records=687 windows=17 status=PASS
inventory: raw_rows=244 decoded_records=687 windows=17 status=PASS
```

## 7. Hạn chế và rủi ro

- **OpenSearch outage làm mất log đang queue:** Collector OpenSearch exporter coi lỗi DNS/connection là permanent và drop (`dropped_items=3` khi OpenSearch dừng). Kafka path vẫn giữ raw OTLP nên có thể replay sang Phase 3/lake; serving log bị mất cho đến khi backend trở lại. Không có persistent queue.
- **Tempo TraceQL search không khả dụng trong cấu hình monolithic/local này:** Grafana Tempo datasource trả lỗi “backend TraceQL search queries are not supported”; trace-by-ID hoạt động và được dùng trong dashboard. Search theo tag trực tiếp `/api/search` hoạt động nhưng Grafana search query type không được dùng.
- **Prometheus là serving store bounded:** retention 6h, counter reset theo process; label `service_instance_id` đã bị xoá nên counter của process mới có cùng label set và reset. Evidence dùng timestamp OTLP (`send_timestamps`) để loại counter cũ, nhưng metric vẫn chỉ là aggregate theo service/scenario/time, không phải request correlation. Dùng `rate`/`increase` cẩn thận; không dùng Prometheus làm historical source (Iceberg mới là historical).
- **Grafana Tempo health endpoint 404:** datasource vẫn provision và query trace-by-ID được; health check của datasource không đại diện cho khả năng query.
- **Resource:** phase4-only quan sát ~2.4 GiB (OpenSearch ~1.0 GiB, Kafka ~0.35, MinIO/Polaris ~0.7 do phase3 deps cùng chạy, Grafana ~0.2, Tempo/Prometheus/Collector ~0.15). Flink job Phase 3 thêm heap; không chạy phase3 job đồng thời với phase4 trên máy 7.5 GiB. Khuyến nghị chạy tuần tự.
- **MinIO archive packaging** vẫn là candidate chờ Owner quyết định (độc lập với Phase 4).
- Không claim exactly-once, production availability, alerting/incident, hay root-cause.

## 8. Trạng thái implementation, review và owner acceptance

| Trạng thái | Kết luận |
|---|---|
| Implementation | **Scoped implementation complete** — profile phase4, backends, dashboard, evidence helper, smoke và historical check chạy thực tế. |
| Architect review | **PASS** — đã đối chiếu diff và handoff, chạy lại 33 unit tests qua uv, kiểm tra Compose và chạy độc lập smoke http_5xx: 10/10 checks PASS, 6 span, cùng trace ID trong log và Tempo. |
| Project Owner acceptance | **Pending** — chưa có nghiệm thu; MinIO packaging và các giới hạn serving-store cần Owner quyết định. |

Phase 5+ không được bắt đầu.

## 9. Ghi chú vận hành

- Test runtime dùng `aiops-p4`; sau kiểm tra đã stop container, giữ volume. Canonical `aiops` được boot lại và smoke lần cuối; test không xoá volume hay group cũ.
- Canonical command: `docker compose --profile phase4 up -d --build`.
- Dashboard: `http://127.0.0.1:3000` (anonymous Viewer; admin local `admin` / `aiopslocalonly`, không phải credential thật).
- Smoke và query dùng `phase4/evidence.py`; historical dùng `phase4/history_check.py`.
