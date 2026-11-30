# Runbook Phase 4 — Signal backends và evidence

## 1. Điều kiện

- Docker Desktop đang chạy; repo tại checkout root.
- Python virtualenv `.venv` đã cài `requirements.txt` bằng `uv`:
  ```powershell
  uv venv .venv
  uv pip install --python .venv\Scripts\python.exe -r requirements.txt
  ```
- Không cần cài backend lên host. Tất cả chạy trong container, port chỉ bind loopback.

## 2. Khởi động profile Phase 4

```powershell
docker compose --profile phase4 up -d --build
docker compose --profile phase4 ps
```

Profile này bật Kafka, Collector fan-out, OpenSearch, Prometheus, Tempo, Grafana. Không bật Flink/MinIO/Polaris. Collector vẫn ghi Kafka topics để giữ đường Phase 3.

Chờ OpenSearch healthy (khoảng 30–60 giây). `opensearch-init` tạo index template `aiops-logs`.

## 3. Smoke bằng chứng

```powershell
.\.venv\Scripts\python.exe -m phase4.evidence smoke --scenario http_5xx --timeout 60
```

Script gọi `run_scenario` và lấy trace ID thật cùng scenario start/end từ workload; sau đó yêu cầu log khớp đúng trace + thời gian, Tempo trả về đúng trace ID trong span (`returned_trace_ids`), và metric có timestamp OTLP nằm trong cửa sổ scenario (`send_timestamps=true`). Exit 0 chỉ khi tất cả check đạt; log/counter cũ không làm pass.

Query thủ công:

```powershell
.\.venv\Scripts\python.exe -m phase4.evidence query --service gateway --scenario http_5xx --trace-id <TRACE_ID>
```

## 4. Grafana

- URL: `http://127.0.0.1:3000`
- Anonymous Viewer; admin local: `admin` / `aiopslocalonly` (không phải credential thật).
- Dashboard: **AIOps → Phase 4 — per-signal evidence** (`uid=phase4-evidence`).
- Panel log: đặt biến `trace_id` bằng trace ID từ log, hoặc để trống và xem theo `service`.
- Panel trace dùng Tempo trace-by-ID; TraceQL search không khả dụng với cấu hình monolithic/local này.
- Grafana 11.6.1 Tempo frontend chỉ dispatch trace ID khi target có `queryType: traceql` và query chỉ chứa hex ID (ví dụ `$trace_id`); target top-level `queryType: traceId` bị bỏ qua và panel trắng. Dashboard đã được sửa; đã xác minh bằng Playwright frontend: trace `b86643426a562ee638b6cdd5e8cde13d` render 6 span. Không đổi target về `traceId`.

## 5. Kiểm tra lịch sử Iceberg (tuần tự, sau Phase 4)

Phase 4 và Phase 3 không chạy đồng thời. Sau khi smoke, dữ liệu đã nằm trong Kafka; stop Phase 4, bật profile Phase 3 với cùng project để job đọc Kafka vào Iceberg.

```powershell
docker compose --profile phase4 stop
docker compose --profile phase3 up -d kafka minio polaris kafka-init phase3-bootstrap
docker compose --profile phase3 run --rm --no-deps `
  -e BOUNDED=1 -e KAFKA_GROUP_ID=phase4hist -e ICEBERG_DB=phase4hist `
  -e PIPELINE_RUN_ID=phase4hist -e CHECKPOINT_DIR=file:///checkpoints/phase4hist `
  phase3-job
docker compose --profile phase3 run --rm --no-deps -e ICEBERG_DB=phase4hist `
  phase3-job python /job/phase4/history_check.py --db phase4hist --service gateway
```

Lặp `--service orders` và `--service inventory` nếu cần. Script decode raw payload và so sánh 10 giây window counts với curated; exit 0 khi khớp.

## 6. Dừng và chuyển profile

```powershell
docker compose --profile phase4 stop
# hoặc
docker compose --profile phase3 stop
```

- Không dùng `down -v` trừ khi Owner cho phép xoá dữ liệu.
- Chỉ chạy một profile tại một thời điểm nếu dùng chung cổng 4318/9092/9000/8181/9200/9090/3200/3000.
- Kafka trong profile hiện tại chưa có named volume; `stop` giữ container và dữ liệu, tránh `down`/`rm` nếu còn cần lịch sử. Phase 3 volume nằm trong project tương ứng.

## 7. Sự cố thường gặp

| Hiện tượng | Kiểm tra |
|---|---|
| `opensearch-init` exit 400 | Mapping dùng `flat_object` (OpenSearch không có `flattened`); xem log `docker logs aiops-opensearch-init-1` |
| Grafana Tempo health 404 | Bình thường với Tempo local; kiểm tra trace-by-ID panel hoặc `/api/datasources/proxy/uid/tempo/api/search` |
| OpenSearch down | Collector drop log đang queue (`Dropping data`); metric/trace vẫn chạy nếu backend tương ứng còn; dữ liệu raw vẫn nằm trong Kafka |
| Prometheus counter reset | Counter reset theo process; `service_instance_id` đã bị xoá để giữ label bounded; dùng `rate`/`increase` cẩn thận |
| Hết RAM | Chạy tuần tự phase4/phase3; OpenSearch giới hạn 512 MB heap; không bật Flink job đồng thời |
