# Báo cáo triển khai Phase 3 — Flink event-time processing and lakehouse

## 1. Phạm vi và trạng thái

Phase 3 được triển khai theo candidate Flink/PyFlink + Iceberg/Polaris mà Project Owner đã cho phép xác minh. Kafka Phase 2 được tái sử dụng; không thay đổi broker, exporter hay topic Phase 2. Không triển khai Phase 4.

Đã có trong working tree:

- `phase3/contracts.py`: decode OTLP logs/metrics/traces, giữ trace/span ID, tạo `signal_id` theo nội dung (không dùng Kafka offset), kiểm tra event time, mô hình tham chiếu window/late.
- `phase3/job.py`: PyFlink job đọc ba topic, ghi raw bytes + Kafka provenance, decode + quarantine, event-time tumbling 10 giây, dedup bounded TTL, ghi ba bảng Iceberg qua Flink Iceberg connector và Polaris REST catalog.
- `phase3/bootstrap.py`: tạo bucket và catalog idempotent.
- `phase3/readback.py`: đọc lại raw/quarantine/curated bằng Flink batch và in JSON.
- `phase3/compose.yaml`: project/profile riêng, health-check, topic init tự động, MinIO/Polaris/Flink/job.
- `phase3/flink/Dockerfile`: image Flink 2.2.1 (Java 17), Python 3.12 + PyFlink, tải và checksum connector/runtime jars tại build time.
- `tests/test_phase3_contracts.py`: 8 unit tests + 2 source-contract tests.
- `requirements.txt`: thêm `opentelemetry-proto==1.44.0` cho decode/test.
- `README.md`, `description.md`, ADR-0001: ghi nhận scoped Phase 3 và trạng thái.

**Trạng thái tổng hợp:** profile local `phase3` chạy trong Compose project `aiops`. Raw, curated và quarantine đã được ghi vào Iceberg và đọc lại. Mỗi signal có pipeline watermark/window độc lập; regression logs-only xác nhận window log đóng khi metric/trace rỗng. Fixture runtime đã xác minh dữ liệu đến muộn và trùng; checkpoint restore và bounded replay đã chạy trong các bài kiểm tra riêng, restore trên topology mới cũng đã chạy. Chưa có Architect review pass và chưa có Project Owner acceptance.

## 2. Quyết định và phiên bản

- Flink `2.2.1` (Scala 2.12, Java 17 image), PyFlink `2.2.1`.
- Kafka SQL connector `5.1.0-2.2` (Flink 2.2.1 docs).
- Iceberg `1.12.0`, `iceberg-flink-runtime-2.2` và `iceberg-aws-bundle`.
- Polaris `1.9.0`; Kafka `4.1.2` Phase 2; MinIO đóng gói bởi Bitnami `2025.5.24` (digest pin) do upstream image không pull được.
- `flink-shaded-hadoop-2-uber:2.8.3-10.0` chỉ để cung cấp `org.apache.hadoop.conf.Configuration` cho Iceberg catalog factory.
- Watermark: khai báo trong DDL của từng Kafka decode source, `WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND`, tức bounded out-of-orderness 5 giây trên Kafka record timestamp; window 10 giây, allowed lateness 5 giây.
- **Chính sách thời gian:** window dùng OTLP event time (`timeUnixNano`/`start_time_unix_nano`), watermark dùng Kafka record timestamp. Với collector chạy gần real-time, hai giá trị lệch vài trăm ms đến vài giây; có thể chấp nhận. Với backlog/replay, Kafka timestamp là thời điểm append/ingest (giữ nguyên khi replay nếu topic dùng `CreateTime`), nên event lịch sử có thể bị coi là quá muộn nếu watermark đã vượt qua window của nó. Đã kiểm chứng: event có event time cũ 10 phút nhưng Kafka timestamp hiện tại bị quarantine `too_late` khi watermark của chính signal đó đã tiến.
- **Pipeline độc lập theo signal:** mỗi signal (log/metric/trace) có decode → valid → dedup → window aggregate → late detector riêng; raw vẫn là SQL `UNION ALL`, và chỉ **output** (aggregate + quarantine) được union sau các operator time-sensitive. Vì vậy watermark của một topic im lặng không chặn window của hai topic còn lại. Giới hạn còn lại: một signal hoàn toàn im lặng vẫn cần một event mới cùng topic (hoặc bounded completion) để đóng window của chính nó, vì không dùng global idleness/wall clock.
- Idleness: **không dùng**; `WatermarkStrategy.with_idleness`/`table.exec.source.idle-timeout` không có tác dụng trên đường Table→DataStream của Flink 2.2.1/PyFlink trong môi trường này. Không còn control `IDLENESS_SECONDS` trong Compose/job và không tuyên bố idleness tạo `MAX_WATERMARK`.
- Dedup theo `signal_id` (SHA-256 nội dung signal) với state TTL 10 phút; giới hạn: state TTL không đảm bảo dedup vô hạn, restart có thể làm mất cửa sổ dedup.
- Checkpoint 5 giây, `state.checkpoints.dir=file:///checkpoints`, externalized RETAIN_ON_CANCELLATION; bằng chứng restore/replay và giới hạn được ghi ở phần kiểm tra runtime.
- Raw được chiếu bằng Kafka Table/SQL: literal signal/topic, metadata, `TO_BASE64(payload)` lưu ở cột `payload_b64` (Iceberg STRING), `SHA256(payload_b64)` và độ dài bytes tính từ base64; không dùng Python/Beam cho raw. Bytes khôi phục được bằng base64 decode; hash là hash của base64 encoding.
- Timestamp đi qua ranh giới Python dưới dạng epoch millis (`BIGINT`) và được đổi bằng `TO_TIMESTAMP_LTZ(ms, 3)` trong SQL trước khi ghi Iceberg.

## 3. Files tạo/sửa

- `phase3/contracts.py`, `phase3/job.py`, `phase3/bootstrap.py`, `phase3/readback.py`, `phase3/compose.yaml`, `phase3/requirements.txt`, `phase3/flink/Dockerfile`.
- `compose.yaml` (root canonical entrypoint, `name: aiops`).
- `tests/test_phase3_contracts.py`.
- `requirements.txt`.
- `README.md`, `description.md`, `docs/decisions/0001-proposed-target-stack.md`.
- `docs/PHASE_3_REPORT.md` (báo cáo này).

Không sửa `demo/`, `collector/` hay hành vi Kafka Phase 2.

## 4. Tiêu chí và bằng chứng

| Tiêu chí | Bằng chứng | Trạng thái |
|---|---|---|
| Flink/Kafka/Iceberg/Polaris có giao nhau theo tài liệu | Flink 2.2.1 docs ghi Kafka `5.1.0-2.2`; Maven có `iceberg-flink-runtime-2.2:1.12.0`; PyPI có `apache-flink 2.2.1` | PASS (tài liệu/artifact) |
| Decode OTLP logs/metrics/traces, giữ trace/span/service/time | 10 unit/source-contract tests | PASS |
| Malformed/missing service/missing time được quarantine, không crash parser | unit tests `protobuf_decode_error`, `missing_service_name`, `missing_event_time` | PASS (unit) |
| Malformed message thật vào Iceberg quarantine | Gửi `this-is-not-protobuf` vào `aiops.otlp.logs.v1`; bounded job hoàn tất; read-back `quarantine_by_reason = [{"reason": "protobuf_decode_error", "records": 1}]` | PASS (runtime) |
| Dedup producer retry khác Kafka offset nhưng cùng signal | unit test signal_id bằng nhau, source_id khác nhau | PASS (unit) |
| Window/late reference model | unit test tumbling window và too-late | PASS (unit) |
| Unit regression Phase 0–3 | `python -m unittest discover -s tests -v` — 21 tests | PASS |
| Compile | `python -m compileall -q demo phase3 tests` | PASS |
| Compose cấu hình hợp lệ, một lệnh khởi động | `docker compose ... config`; `docker compose ... up -d` khởi động Kafka/MinIO/Polaris healthy; `kafka-init` exit 0; `phase3-bootstrap` exit 0 | PASS (startup) |
| Kafka topic tự tạo, không cần lệnh host | `kafka-init` log tạo 3 topic | PASS |
| Raw bytes + Kafka provenance ghi và đọc lại từ Iceberg | Read-back: log 167, metric 2130, trace 165; `payload_b64` present 2462; `raw_offsets` min 0 / max khớp topic | PASS |
| Curated event-time aggregate ghi và đọc lại từ Iceberg | Bounded run: `curated_by_service` có gateway/inventory/orders cho log/metric/trace; unbounded run sau hai burst cũng tăng record | PASS |
| Job chạy unbounded (one-command profile) | Container `phase3-job` running, restarts 0; hai workload burst được xử lý; Iceberg commit theo checkpoint | PASS |
| Restore từ checkpoint | Job A (`phase3_restore`, job id `6e91d3...`) dừng sau checkpoint 18; job B restore `file:///checkpoints/restore/6e91.../chk-18`; log: `Starting job 07e0cb... from savepoint`, `Restoring job ... from Savepoint 18`, cả 6 Kafka source split enumerator restore; job B chạy tiếp và curated tăng 0 → 9 sau workload mới | PASS |
| Bounded replay namespace tách biệt | `ICEBERG_DB=phase3_replay`, `BOUNDED=1`, group `replay`; read-back raw 51 log / 561 metric / 42 trace, curated 16 dòng, quarantine 1 | PASS |
| Duplicate fixture (cùng payload, khác Kafka offset) | Hai OTLP log giống nhau gửi cách 2 giây; raw nhận 2 record, curated `svc-dedup-fixture` chỉ 1 record | PASS |
| Late fixture | Event `svc-late3-fixture` có event time cũ 10 phút, gửi sau khi watermark đã tiến → quarantine `too_late` 1 record; trên topology per-signal, late event chỉ bị quarantine khi watermark của chính signal đó đã tiến | PASS (có điều kiện) |
| Namespace/checkpoint isolation | `ICEBERG_DB` + `CHECKPOINT_DIR` + `KAFKA_GROUP_ID` tách biệt cho fixture/replay/restore; không xoá bảng/volume, không ghi vào `phase3` | PASS |
| Canonical root Compose | Root `compose.yaml` (`name: aiops`) include định nghĩa hiện có; `docker compose config --format json` trả `name=aiops`; `--profile streaming config --services` chỉ `kafka,otel-collector`; `docker compose up -d` không profile trả "no service selected" và không tạo container; `docker compose --profile phase3 up -d --build` boot `aiops-kafka-1`, `aiops-otel-collector-1`, `aiops-minio-1`, `aiops-polaris-1`, `aiops-kafka-init-1`, `aiops-phase3-bootstrap-1`, `aiops-phase3-job-1` | PASS |
| Checkpoint/restart/replay tổng quát | Restore đã chạy từ checkpoint; chưa kiểm chứng exactly-once hay replay sau crash giữa chừng | PASS (restore) / NOT VERIFIED (exactly-once) |
| Per-signal watermark regression (logs-only) | Isolated project `aiops-p3-wm2`; raw log 2 / metric 0 / trace 0; gửi log thứ hai để tiến watermark log; curated `svc-wm-fixture` log 1 xuất hiện khi metric/trace vẫn rỗng | PASS |
| Malformed + too-late trên topology mới | Cùng project: raw log 4; quarantine `protobuf_decode_error` 1, `too_late` 1; curated `svc-wm-fixture` log 2; không có metric/trace | PASS |
| Restore trên topology per-signal | Job `d78be976...` checkpoint 34 → restore job `761e9d46...`: log `Restoring job ... from Savepoint 34`; gửi log mới, curated tăng lên 3 | PASS |
| Checkpoint topology cũ | Restore `chk-119` của topology union cũ vào topology mới bị từ chối: `Cannot map checkpoint/savepoint state ... operator is not available in the new program`; default `RESTORE_IGNORE_UNCLAIMED_STATE=false` | PASS (fail rõ ràng, không silent skip) |
| Idleness window closure | Không dùng global idleness; một signal hoàn toàn im lặng cần event mới cùng topic hoặc bounded completion để đóng window của nó | FAIL/giới hạn đã ghi (không ảnh hưởng signal khác) |
| MinIO chính thức pullable | `minio/minio` Docker Hub denied/not found; Quay 401; GHCR denied; binary `dl.min.io` HTTP 410 | **BLOCKED** |

Ghi chú: raw là append log của từng lần chạy pipeline. Các lần chạy bounded/unbounded lặp lại đọc lại offset cũ nên số record raw lớn hơn số offset duy nhất; không có tuyên bố exactly-once.

## 5. Lệnh và kết quả thực tế

Môi trường: Windows, Docker Desktop 29.9.3, 8 GB; Python 3.12.14 trong `.venv` (uv).

| Lệnh | Kết quả |
|---|---|
| `python -m unittest discover -s tests -v` | PASS — 21 tests |
| `python -m compileall -q demo phase3 tests` | PASS |
| `docker compose -p aiops-phase3 -f phase3/compose.yaml --profile phase3 config` | PASS |
| `docker compose -p aiops-phase3 -f phase3/compose.yaml --profile phase3 up -d` | PASS — Kafka/MinIO/Polaris healthy, `kafka-init` exit 0, `phase3-bootstrap` exit 0, job submitted |
| `python -m demo.workload --scenario baseline` (hai lần, cách 20 giây) | PASS — 9 synthetic events mỗi lần; job unbounded xử lý và ghi Iceberg |
| `docker compose ... run --rm --no-deps -e BOUNDED=1 -e KAFKA_GROUP_ID=bnd4 phase3-job` | PASS — job bounded đọc hết topic và `phase3 job finished` |
| `docker compose ... run --rm --no-deps phase3-job python /job/phase3/readback.py` | PASS — JSON raw/curated/quarantine; curated có record; quarantine `protobuf_decode_error: 1` |
| `printf "this-is-not-protobuf" \| kafka-console-producer.sh --topic aiops.otlp.logs.v1` | PASS — tạo record malformed; bounded job sau đó quarantine đúng reason |
| `docker logs aiops-phase3-phase3-job-1` | PASS — không có exception; checkpoint hoàn tất |

### 5a. Lỗi runtime đã tìm ra và sửa

1. **`Types.BIG_INT()` là `java.math.BigInteger`, không phải `long`** — PyFlink `Types.BIG_INT()` map sang `BasicTypeInfo.BIG_INT_TYPE_INFO` (BigInteger, serializer độ dài biến thiên), trong khi giá trị Python là `int` 64-bit. Hậu quả: `java.io.EOFException` tại `BigIntSerializer.deserialize` trong `emitResult` và `ClassCastException: Long cannot be cast to BigInteger`. Sửa: dùng `Types.LONG()` cho mọi trường 64-bit; thêm source-contract test chặn `Types.BIG_INT()` quay lại.
2. **Python timestamp assigner không phát watermark** — `assign_timestamps_and_watermarks(WatermarkStrategy...with_timestamp_assigner(RecordTimestampAssigner()))` tạo operator `Timestamps/Watermarks` nhưng `current_watermark()` luôn `Long.MIN_VALUE` trong chế độ unbounded (bounded chỉ đóng window nhờ `MAX_WATERMARK` cuối source). Sửa: khai báo `WATERMARK FOR event_ts` trong DDL Kafka source để Java source operator sinh watermark; bỏ Python assigner.
3. **DataStream→Table không convert được timestamp** — `Types.SQL_TIMESTAMP()` tạo `java.sql.Timestamp`, còn schema `TIMESTAMP`/`TIMESTAMP_LTZ` mong `LocalDateTime`/`Instant`, gây `ClassCastException` trong `InputConversionOperator` (curated sink fail mọi checkpoint). Sửa: đưa epoch millis (`BIGINT`) qua DataStream, đăng ký temp view, rồi `TO_TIMESTAMP_LTZ(ms, 3)` trong SQL; Iceberg giữ `TIMESTAMP_LTZ(3)`.
4. **Readback zstd/classloader** — Iceberg parquet zstd codec đọc Hadoop config sau khi mini-cluster job đầu tiên đóng classloader, trip leak guard. Sửa trong `readback.py`: `classloader.check-leaked-classloader = false` (chỉ readback, không ảnh hưởng job).

### 5b. Bằng chứng read-back (lần chạy unbounded cuối)

```json
{
  "raw_by_signal": [
    {"signal_type": "log", "records": 167},
    {"signal_type": "metric", "records": 2130},
    {"signal_type": "trace", "records": 165}
  ],
  "raw_payload_present": [{"records": 2462}],
  "quarantine_by_reason": [{"reason": "protobuf_decode_error", "records": 2}],
  "curated_by_service": [
    {"service_name": "gateway", "signal_type": "metric", "records": 585, "errors": 0},
    {"service_name": "inventory", "signal_type": "metric", "records": 1773, "errors": 0},
    {"service_name": "orders", "signal_type": "log", "records": 31, "errors": 0}
  ]
}
```

### 5c. Restore và bounded replay (namespace tách biệt)

Thiết kế isolation: job nhận `ICEBERG_DB` (mặc định `phase3`), `CHECKPOINT_DIR`, `KAFKA_GROUP_ID`, `PIPELINE_RUN_ID`; replay/restore dùng namespace và checkpoint subdir riêng, không xoá bảng/volume và không ghi vào bảng append `phase3` hiện có.

| Bước | Lệnh/evidence | Kết quả |
|---|---|---|
| Bounded replay | `docker run ... -e BOUNDED=1 -e ICEBERG_DB=phase3_replay -e KAFKA_GROUP_ID=replay -e CHECKPOINT_DIR=file:///checkpoints/replay phase3-job` | PASS — `phase3 job finished`; read-back raw 51/561/42, curated 16 dòng, quarantine 1 |
| Restore — job A | `phase3-restore-a`, `ICEBERG_DB=phase3_restore`, checkpoint `file:///checkpoints/restore`, job id `6e91d3077a622147a8a88ff3a09c4c50`, checkpoint 18 hoàn tất | PASS — job chạy, workload sinh dữ liệu, checkpoint commit |
| Restore — job B | `RESTORE_FROM=file:///checkpoints/restore/6e91.../chk-18`, job id `07e0cb3bf19b2cb1eb1e8e28744f4abb` | PASS — log: `Starting job 07e0... from savepoint`, `Restoring job 07e0... from Savepoint 18`, cả 6 Kafka source split enumerator restore; job tiếp tục checkpoint từ 19+ |
| Restore — tiếp tục xử lý | Workload mới sau restore | PASS — curated `phase3_restore` từ 0 lên 9 dòng, raw tăng; không exception |

Ghi chú: `execution.savepoint.path` được dùng làm cơ chế restore (Flink 2.2.1 không có public setter `SavepointRestoreSettings` trên `StreamExecutionEnvironment`); đường dẫn nhận cả checkpoint directory. Restore đã kiểm chứng source state và window/dedup state; chưa kiểm chứng exactly-once hoặc crash giữa checkpoint.

### 5d. Fixture late/duplicate và chính sách watermark

Fixture gửi OTLP/HTTP JSON trực tiếp tới collector (4318):

- **Duplicate:** hai payload log giống hệt (cùng `timeUnixNano`, trace/span, body, attributes) gửi cách 2 giây. Raw nhận 2 Kafka record (offset khác nhau); `curated` cho `svc-dedup-fixture` chỉ có `records = 1` → dedup theo `signal_id` hoạt động.
- **Late:** log `svc-late3-fixture` có `timeUnixNano` cũ 10 phút, gửi sau khi watermark đã tiến; `quarantine_by_reason = too_late: 1`, không có curated row cho service này.
- Các fixture duplicate/late ban đầu chạy trên topology union cũ; regression cho topology per-signal mới nằm ở §5f.

**Chính sách đã xác nhận:** window dùng OTLP event time; watermark dùng Kafka record timestamp. Với traffic gần real-time, chênh lệch nhỏ và chấp nhận được. Với backlog/replay:
- Nếu Kafka giữ `CreateTime` (mặc định), replay tái hiện timestamp gốc → watermark tiến theo lịch sử, hành vi gần với lần chạy đầu.
- Nếu topic dùng `LogAppendTime` hoặc event được phát lại với timestamp mới, event lịch sử có thể bị coi là quá muộn và vào `too_late`.
- Event có event time cũ nhưng Kafka timestamp mới (ví dụ backfill qua collector) bị quarantine nếu watermark đã vượt `window_end + lateness`.
- Watermark được tính riêng cho từng signal; một topic im lặng không ảnh hưởng window của signal khác. Late event chỉ bị quarantine khi watermark của chính signal đó đã tiến; nếu signal im lặng, late event có thể được nhận vào window cũ cho đến khi có event mới cùng topic.

### 5e. Canonical root Compose và boot thực tế

Thiết kế: root `compose.yaml` đặt `name: aiops` và `include: phase3/compose.yaml` (file này đã include `collector/streaming.compose.yaml`), nên không lặp định nghĩa. Mọi service trong cây include đều có profile, nên default không chọn service.

| Bước | Lệnh | Kết quả |
|---|---|---|
| Project name | `docker compose --profile phase3 config --format json` | `name = aiops` |
| Default không chạy gì | `docker compose up -d` | exit 1, `no service selected`; không container mới |
| Streaming profile | `docker compose --profile streaming config --services` | `kafka,otel-collector` |
| Phase 3 boot | `docker compose --profile phase3 up -d --build` | PASS — containers `aiops-kafka-1`, `aiops-otel-collector-1`, `aiops-minio-1`, `aiops-polaris-1`, `aiops-kafka-init-1`, `aiops-phase3-bootstrap-1`, `aiops-phase3-job-1` |
| Smoke sau boot | 2 workload burst + `docker compose --profile phase3 run --rm --no-deps phase3-job python /job/phase3/readback.py` | PASS — raw 6 log / 84 metric / 6 trace, curated 9 dòng, quarantine rỗng |

Trước khi boot root, chỉ dừng project test đang hoạt động `aiops-phase3` (containers) để giải phóng cổng; volumes `aiops-phase3_*` được giữ nguyên. Root boot dùng project `aiops` và volume mới `aiops_*`; không xoá dữ liệu của bất kỳ group cũ nào.

### 5f. Regression watermark per-signal (topology mới)

Project tách biệt `aiops-p3-wm2` (root compose, `-p aiops-p3-wm2`, volume mới), canonical `aiops` chỉ bị stop containers trước đó; không xoá volume.

| Fixture/bước | Kết quả |
|---|---|
| Hai OTLP log `svc-wm-fixture` ở T và T+25s; metric/trace topic rỗng | Raw `log=2, metric=0, trace=0`; curated `svc-wm-fixture` log = 1 sau log thứ hai (window log đóng mà không cần metric/trace) |
| Malformed `not-protobuf` vào topic log | Quarantine `protobuf_decode_error = 1` |
| Late log event time now-600s sau khi watermark log đã tiến | Quarantine `too_late = 1` |
| Tổng sau malformed + late | Raw log = 4; curated log = 2; không có metric/trace; quarantine đúng 2 reason |
| Restore topology mới | Job `d78be97608d56b92a73bfa5b3b95f26a`, checkpoint `chk-34`; restore job `761e9d462fa0ae5d2e48c0ec3c8a4887`: `Restoring job ... from Savepoint 34`; gửi log mới: raw 5, curated 2 (window chưa đóng), gửi thêm log: raw 6, curated 3 |
| Checkpoint topology cũ | Restore `chk-119` của topology union cũ bị từ chối: `Cannot map checkpoint/savepoint state ... operator is not available in the new program` |

Ghi chú: sau restore, log đầu tiên chưa làm curated tăng vì window của chính signal log cần một event mới cùng topic để tiến watermark; đây là giới hạn đã công bố, không phải cross-topic stall. Test runtime đã stop; volume `aiops-p3-wm2_*` giữ nguyên; canonical `aiops` được start lại với code mới.

## 6. Hạn chế và blocker còn lại

**Canonical root Compose:** `compose.yaml` ở checkout root dùng `name: aiops` và `include` các file hiện có; không lặp định nghĩa. Lệnh chuẩn: `docker compose --profile phase3 up -d --build` (không `-p`/`-f`). `docker compose up` không profile không chọn service. `--profile streaming` chỉ bật Kafka + Collector. Phase 0–1 giữ lệnh trực tiếp `docker compose -f collector/compose.yaml up -d` vì dùng Collector image/config khác trên cùng cổng 4318, không thể gộp an toàn vào profile root. Các project cũ `aiops-phase3`, `aiops-p3-kafka`, `aiops-p3-probe` là test tách biệt trước đây; containers đã dừng, volumes/giữ nguyên, không xoá nếu chưa có xác nhận của Project Owner. Khi chuyển mode dùng chung cổng (9092, 4318, 9000, 8181), stop profile hiện tại trước; dùng `down` không `-v`.

**Watermark per-signal:** mỗi signal có watermark/window riêng, nên một topic im lặng không chặn window của signal khác. Giới hạn còn lại: một signal hoàn toàn im lặng vẫn cần event mới cùng topic (hoặc bounded completion) để đóng window của chính nó; không dùng global idleness/wall clock. Đã bỏ control `IDLENESS_SECONDS`; không tuyên bố idleness tạo `MAX_WATERMARK`.

**Checkpoint compatibility:** topology per-signal đổi DAG so với bản union cũ. Với mặc định `RESTORE_IGNORE_UNCLAIMED_STATE=false`, Flink từ chối checkpoint cũ (`Cannot map checkpoint/savepoint state ... operator is not available in the new program`). Khởi chạy với `RESTORE_FROM` để trống và dùng `CHECKPOINT_DIR`, `KAFKA_GROUP_ID`, `ICEBERG_DB` mới để giữ các bảng append cũ nguyên vẹn. `earliest-offset` đọc lại dữ liệu còn giữ trong Kafka; `latest-offset` bắt đầu với dữ liệu mới và bỏ qua backlog, không khôi phục các cửa sổ còn mở. Checkpoint mới đã được restore trên cùng topology.

**MinIO:** upstream `minio/minio` image, Quay, GHCR và binary đều không khả dụng trong môi trường này. Compose hiện dùng image MinIO do Bitnami đóng gói (archive) `2025.5.24`; đây không phải image upstream được hỗ trợ và cần Project Owner quyết định. Các lựa chọn:

1. Cung cấp quyền pull/credential cho một image MinIO chính thức đã pin.
2. Chấp thuận packaging MinIO archive (Bitnami) cho profile local.
3. Chấp thuận một S3-compatible store khác (ví dụ RustFS) như scoped local substitute.
4. Dùng Polaris FILE storage thay cho S3 (mất kiểm chứng S3 path).

**Checkpoint/recovery:** restore từ checkpoint đã chạy trên topology mới trong namespace tách biệt; checkpoint topology cũ bị từ chối rõ ràng. Chưa kiểm chứng exactly-once hoặc replay sau crash giữa chừng. Không tuyên bố exactly-once.

**Too-late:** quarantine `too_late` đã kiểm chứng khi watermark tiến; hành vi khi watermark đứng yên (accept vào window cũ) đã ghi rõ ở §5d.

## 7. Trạng thái implementation, review và owner acceptance

| Trạng thái | Kết luận |
|---|---|
| Implementation | **Scoped slice implemented** — raw/curated/quarantine chạy và đọc lại được; pipeline per-signal loại bỏ cross-topic watermark stall (regression logs-only PASS); restore từ checkpoint và bounded replay đã chạy trong namespace tách biệt; duplicate/late fixture đã kiểm chứng; checkpoint topology cũ bị từ chối rõ ràng. Giới hạn signal hoàn toàn im lặng và exactly-once còn mở. |
| Architect review | **PASS cho bản sửa watermark** — đã đối chiếu diff và bằng chứng runtime, chạy lại 22 unit tests qua `uv` và kiểm tra Compose. Trạng thái này chỉ áp dụng cho bản sửa watermark. |
| Project Owner acceptance | **Pending** — chưa có quyết định nghiệm thu Phase 3; cần quyết định về MinIO packaging và chấp nhận giới hạn signal hoàn toàn im lặng (cần event mới cùng topic/bounded completion). |

Không có phase sau nào được bắt đầu.

## 8. Nguồn tham khảo chính thức

- Flink 2.2.1 Kafka connector: <https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/connectors/datastream/kafka/>
- Flink 2.2.1 Table API DataStream integration: <https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/table/data_stream_api/>
- Iceberg Flink integration: <https://iceberg.apache.org/docs/latest/flink/>
- Iceberg Maven runtime 2.2 metadata: <https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-flink-runtime-2.2/maven-metadata.xml>
- PyFlink package 2.2.1: <https://pypi.org/project/apache-flink/2.2.1/>
- Apache Polaris: <https://polaris.apache.org/>
