# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Cao Thanh Tùng
- MSSV: 2A202603982
- Lớp: L3L4 Track 2
- Repo bài nộp: https://github.com/TungCTT/K5-L3L4-Track2-DAY18-CaoThanhTung-2A202603982-Data-Pipelines
- Commit được nộp: 0d2901a
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.14.2, OS Windows-11-10.0.26200-SP0, pytest 9.0.3

## 2. Tóm tắt cách làm

Nguồn OLTP & WAL (SourceDatabase):
Mọi thao tác ghi (INSERT, UPDATE, DELETE) trên bảng nghiệp vụ `cod_shipments` và bảng `outbox_events` được thực hiện trong SQLite transaction và đồng thời ghi bản ghi thay đổi kèm `lsn` tăng dần vào `wal_log` (đánh dấu `in_publication=1` nếu thuộc `PUBLICATION_TABLES`, ngược lại bảng như `audit_noise` có `in_publication=0`).
Transactional Outbox (M2): thay vì ghi DB rồi gửi broker riêng lẻ (dễ gây lỗi Dual Write nếu chết giữa chừng), cả `cod_shipments` và `outbox_events` nằm trong một ACID transaction duy nhất (`with db.transaction():`) — hoặc cùng commit, hoặc cùng rollback.
Đọc WAL & Định tuyến sang Kafka (`read_cdc_events` / `route_outbox_event` → `LocalKafkaBroker`):
Connector đọc các bản ghi có `lsn > confirmed_flush_lsn` và `in_publication = 1` theo thứ tự LSN, đóng gói thành Debezium envelope (`op`, `lsn`, `before`, `after`, `source`); với lệnh xóa (`op="d"`) phát thêm bản ghi tombstone (`value=None`).
Outbox Event Router SMT định tuyến sự kiện sang topic `{prefix}.outbox.event.{aggregatetype}`, đặt Kafka key = `aggregateid` (mã vận đơn) để băm MD5 cố định vào đúng 1 partition, giữ đúng thứ tự FIFO cho từng vận đơn.
Consumer & Analytical Sink (`consume_batch_with_sink` → `CodSinkTable`):
Consumer kéo thông điệp chưa commit theo thứ tự LSN (`poll_ordered_by_lsn`), xử lý at-least-once: ghi xuống sink trước, chỉ gọi `commit_offset(partition, highest_offset + 1)` sau khi toàn bộ batch hoàn tất không lỗi.
Bỏ qua tombstone (`msg.value is None`) an toàn mà vẫn cập nhật offset.
Tại sink merge: dùng `ON CONFLICT(shipment_id) DO UPDATE ... WHERE excluded.last_lsn >= cod_settlement.last_lsn` kết hợp `_delete_lsn` watermark để đảm bảo idempotent (không ghi đè trạng thái mới hơn bằng LSN cũ và không làm "sống lại" bản ghi đã xóa khi replay).
Song song đó, `LocalSchemaRegistry` kiểm duyệt tiến hóa schema theo luật `BACKWARD` trước khi đăng ký version mới.

Bốn lượt đối chứng Crash & Replay (M3) và phạm vi hoàn thành:
Hoàn thành đầy đủ 5 checkpoint (M1–M5) và tách ảnh hưởng giữa kiểu sink và việc replay thông qua 4 lượt đối chứng trên `logix_cod_events.jsonl`: (1) `merge` không crash (Golden Run), (2) `merge` có crash/replay sau 4 thông điệp, (3) `append` không crash (baseline), và (4) `append` có crash/replay sau 4 thông điệp.

Giới hạn mô phỏng cục bộ:
`SourceDatabase` dùng SQLite in-memory mô phỏng WAL, publication và replication slot; `LocalKafkaBroker` mô phỏng topic/partition MD5 và consumer group offset trong RAM; `CodSinkTable` và `LocalSchemaRegistry` mô phỏng merge/append sink cùng tập quy tắc `BACKWARD` giản lược. Engine này phục vụ kiểm chứng logic pipeline tại máy cá nhân, không thay thế cụm PostgreSQL, Debezium Connect và Apache Kafka thực tế.

## 3. Kết quả và bằng chứng

Code bài làm: [`../../lab/src/template.py`](../../lab/src/template.py) (commit `d49d0bc`).  
Log kiểm thử đã lưu: [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) (`10 passed in 0.03s`) và [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) (`18 passed in 2.22s`).

### M1 — Delete Visibility

- **Hàm thực hiện:** [`run_delete_visibility_drill`](../../lab/src/template.py#L35-L102)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` (kết quả gộp trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt))
- **Kết quả quan sát được:**
  - Nạp 10 vận đơn từ [`../../lab/raw-data/logix_shipments_seed.json`](../../lab/raw-data/logix_shipments_seed.json) sau khi tạo slot `logix_m1_slot` (`start_lsn=0`), cập nhật `LX-HOP-001` qua `IN_TRANSIT` → `DELIVERY_FAILED` → `COD_COLLECTED`, và xóa cứng `LX-DEL-001`.
  - **Nightly batch (`extract_nightly_batch`):** `batch_shipment_ids` chỉ còn 9 mã (`LX-1001`..`LX-1008`, `LX-HOP-001`). `batch_saw_delete = False` (không thấy `LX-DEL-001`) và `batch_saw_intermediate_failed = False` (chỉ thấy trạng thái cuối `COD_COLLECTED` của `LX-HOP-001`).
  - **Log-based CDC (`read_cdc_events`):** thu được 1 sự kiện xóa (`op="d"`, `lsn=14`, `before.shipment_id="LX-DEL-001"`, `after=None`), 1 bản ghi tombstone (`key="LX-DEL-001"`, `value=None`), và đầy đủ chuỗi trạng thái trung gian của `LX-HOP-001`: `["CREATED", "IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"]`.

### M2 — Transactional Outbox

- **Hàm thực hiện:** [`write_order_and_outbox_atomic`](../../lab/src/template.py#L108-L136) và [`route_outbox_event`](../../lab/src/template.py#L139-L160)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q` (kết quả gộp trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt))
- **Kết quả quan sát được:**
  - **Trường hợp ghi thành công (`fail_after_order=False`):** Hàm trả về `True`; `cod_shipments` có 1 dòng (`LX-OBX-01`) và `outbox_events` có 1 dòng (`aggregateid="LX-OBX-01"`).
  - **Trường hợp lỗi giữa transaction (`fail_after_order=True`):** Hàm ném `RuntimeError("Simulated mid-transaction failure after order insert")` sau khi insert `cod_shipments` và trước khi insert `outbox_events`. Nhờ `with db.transaction():`, SQLite tự động `ROLLBACK` nên cả hai bảng đều rỗng (`0` dòng trong `cod_shipments`, `0` dòng trong `outbox_events`), ngăn ngừa lỗi Dual Write.
  - **Định tuyến Kafka (`route_outbox_event`):** 3 sự kiện liên tiếp của `aggregateid="LX-KEY-99"` đều được gửi vào topic `logix.outbox.event.Shipment`, key `"LX-KEY-99"`, headers `{"event_id": ..., "event_type": ...}`, cùng rơi vào `partition=4` (offset `0, 1, 2`) nên giữ đúng thứ tự `["CREATED", "IN_TRANSIT", "COD_COLLECTED"]`.

### M3 — Crash-and-Replay Proof

- **Hàm thực hiện:** [`consume_batch_with_sink`](../../lab/src/template.py#L166-L236) và [`run_crash_and_replay_proof`](../../lab/src/template.py#L239-L349)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q` và `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q` (log tại [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) và [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt))
- **Kết quả 4 lượt đối chứng** trên [`../../lab/raw-data/logix_cod_events.jsonl`](../../lab/raw-data/logix_cod_events.jsonl) (14 dòng: 13 sự kiện `c`/`u`/`d` + 1 tombstone của `LX-2003`, kịch bản `crash_after_n=4`):

| Lượt đối chứng | Số dòng | Tổng COD (VND) | SHA-256 | Ghi chú |
|---|---:|---:|---|---|
| 1. Merge không crash (Golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | 6 đơn tạo mới trừ 1 đơn xóa cứng `LX-2003` |
| 2. Merge có crash & replay (`n=4`) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | `merge_matches_golden = True`; replay không làm sai số liệu |
| 3. Append không crash (Baseline) | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` | Lưu cả các bản ghi cập nhật trước đó (sai số do kiểu sink append) |
| 4. Append có crash & replay (`n=4`) | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` | `append_corrupted = True`; dư thêm `replay_extra_rows = 4` dòng (+3.050.000đ so với append baseline) |

- **Giải thích:** Khi consumer crash sau 4 thông điệp trước lúc gọi `commit_offset`, lần chạy lại đọc lại 4 thông điệp chưa commit đó. `merge` sink bỏ qua tombstone, dùng `ON CONFLICT` + điều kiện `excluded.last_lsn >= cod_settlement.last_lsn` + `_delete_lsn` watermark nên khớp tuyệt đối Golden Run. Ngược lại, `append` sink dùng `INSERT` thuần nên ngoài sai số vốn có do không gộp theo `shipment_id` (12 dòng ở lượt baseline), khi replay 4 thông điệp bị ghi trùng thêm đúng 4 dòng thành 16 dòng.

### M4 — Replication Slot Hygiene

- **Hàm thực hiện:** [`run_slot_hygiene_drill`](../../lab/src/template.py#L355-L391)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q` (kết quả gộp trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt))
- **Kết quả quan sát được** (với `wal_alert_threshold_bytes=32768`, `noise_writes=12`, `bytes_each=4096`):
  - Sau khi `pause_connector("logix_cod_slot")` và ghi 12 bản ghi vào bảng ngoài publication `audit_noise`: `lag_while_paused_bytes = 50918` byte (> `32768` byte) → `alert_triggered = True`.
  - **Phục hồi A (Heartbeat):** gọi `resume_connector` và `emit_heartbeat` giúp đẩy `confirmed_flush_lsn` qua các LSN của `audit_noise`, đưa `lag_after_heartbeat_bytes = 0`.
  - **Phục hồi B (Drop slot & reclaim):** gọi `drop_replication_slot` và `reclaim_wal` giải phóng toàn bộ WAL không còn bị slot ghim, đưa `retained_wal_after_drop_bytes = 0`.

### M5 — Schema Evolution BACKWARD

- **Hàm thực hiện:** [`check_schema_evolution_backward`](../../lab/src/template.py#L397-L462)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q` (kết quả gộp trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt))
- **Kết quả quan sát được** trên [`../../lab/raw-data/schema_versions.json`](../../lab/raw-data/schema_versions.json) (subject `logix.public.cod_shipments-value`):
  - `v1_baseline`: `compatible = True`, `registered_version = 1`, `breaking_fields = []`.
  - `v2_additive_with_default`: thêm trường `cod_fee_vnd` (`type="int"`, `required=false`, `default=0`) → `compatible = True`, `registered_version = 2`, `breaking_fields = []`.
  - `v3_breaking_required_no_default`: bị từ chối (`compatible = False`, `registered_version = None`), `breaking_fields = ["customs_clearance_code"]`, lý do: *"New required field 'customs_clearance_code' added without a default value (breaks BACKWARD compatibility)"*.
  - `v4_breaking_type_change`: bị từ chối (`compatible = False`, `registered_version = None`), `breaking_fields = ["cod_amount_vnd"]`, lý do: *"Field 'cod_amount_vnd' changed type from 'int' to 'string' (breaks BACKWARD compatibility)"*.
  - Chỉ `v1` và `v2` được lưu trong registry (`2` version); `v3` và `v4` không làm tăng version.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

- Không nộp log `pytest` stretch theo đúng quy định của bài.
- Đối chiếu cấu hình tham khảo trong `docs/references/docker/` (ở commit `HEAD`) với engine Lab 18:
  - **Publication & Replication Slot:** Trong `docker-compose.yml` và `debezium-postgres-connector.json`, PostgreSQL 18 bật `wal_level=logical`, `max_slot_wal_keep_size=2GB`, dùng `plugin.name: "pgoutput"`, `publication.name: "logix_pub"`, `slot.name: "logix_cod_slot"`, `table.include.list` gồm `public.cod_shipments,public.outbox_events,public.debezium_heartbeat` và `heartbeat.action.query` để đẩy `confirmed_flush_lsn` khi có tải ghi ngoài publication — tương ứng với `PUBLICATION_TABLES`, `wal_log`, `replication_slots` và `emit_heartbeat()` trong `SourceDatabase`.
  - **Outbox Event Router:** Debezium dùng SMT `io.debezium.transforms.outbox.EventRouter` với predicate `TopicNameMatches` cho `logix.public.outbox_events`, map `id`, `aggregateid`, `aggregatetype` sang `logix.outbox.event.${routedByValue}` — tương ứng với `route_outbox_event()` và băm MD5 theo `key` trong `LocalKafkaBroker`.
  - **dbt incremental merge (`dbt_fct_cod_settlement.sql`):** Cấu hình `materialized='incremental'`, `incremental_strategy='merge'`, `unique_key='shipment_id'`, `on_schema_change='append_new_columns'`, lọc `where op is not null` để bỏ qua tombstone và dùng `row_number() over (partition by shipment_id order by lsn desc, ts_ms desc)` trước khi merge — tương ứng với xử lý tombstone trong `consume_batch_with_sink` và gộp theo `shipment_id` kèm kiểm tra LSN ở `CodSinkTable(mode="merge")` (khác ở chi tiết model dbt giữ bản ghi xóa với `status='DELETED'` và `is_deleted=true`, còn `CodSinkTable` xóa dòng khỏi `cod_settlement` và lưu `_delete_lsn`).

## 4. Quyết định kỹ thuật

- **Quyết định:** Trong [`consume_batch_with_sink`](../../lab/src/template.py#L166-L236), xử lý ghi toàn bộ batch vào `CodSinkTable` ở chế độ `merge` trước, bỏ qua tombstone (`msg.value is None`) nhưng vẫn ghi nhận offset của message đó, và chỉ gọi `broker.commit_offset(topic, group_id, partition, highest_offset + 1)` sau khi vòng lặp kết thúc không có ngoại lệ; đồng thời ở tầng sink dựa vào `ON CONFLICT(shipment_id) DO UPDATE ... WHERE excluded.last_lsn >= cod_settlement.last_lsn` và `_delete_lsn` watermark.
- **Đầu vào / Đầu ra:** Đầu vào là danh sách `KafkaMessage` chưa commit từ `poll_ordered_by_lsn(topic, group_id)` có thể bị cắt ngang bởi `SimulatedCrashError` và phát lại khi consumer khởi động lại. Đầu ra là trạng thái bảng `cod_settlement` trùng khớp Golden Run (5 dòng, 2.650.000 đồng, SHA-256 `f5f29671...`) và offset chỉ tiến lên khi batch đã ghi xuống sink thành công.
- **Đánh đổi:**
  - Nếu commit offset trước khi ghi sink (at-most-once), crash giữa batch sẽ làm mất vĩnh viễn các sự kiện chưa kịp ghi; chọn commit sau giúp đạt at-least-once không mất dữ liệu.
  - Đổi lại, replay sẽ xảy ra khi crash trước lúc commit. Dùng `merge` sink có kiểm tra LSN tránh được việc ghi trùng 4 dòng (+3.050.000đ) như `append` sink, nhưng phải chịu chi phí duy trì khóa chính `shipment_id`, cột `last_lsn` và trạng thái xóa thay vì chỉ `INSERT` nối đuôi.
- **Phân biệt production và engine mô phỏng:**
  - Trong engine mô phỏng, `poll_ordered_by_lsn` sắp xếp toàn cục theo `lsn` qua các partition và `_delete_lsn` nằm trong RAM của đối tượng `CodSinkTable` (sẽ mất nếu tiến trình tạo mới đối tượng sink hoàn toàn).
  - Trong production (Kafka + Debezium + Warehouse/dbt), Kafka chỉ đảm bảo thứ tự trong từng partition dựa trên message key (`shipment_id`/`aggregateid`), còn trạng thái xóa (soft delete như `is_deleted`/`op='d'`) và `last_lsn` phải được lưu bền vững trong bảng đích hoặc tầng staging/compaction thay vì biến trong bộ nhớ.

## 5. Khó khăn và cách xử lý

1. **Xử lý bản ghi tombstone (`value=None`) khi đọc CDC và khi consume:**
   - **Vấn đề:** Ở M1 và M3, sự kiện xóa (`op="d"`) đi kèm một bản ghi tombstone có `value=None`. Nếu truy cập trực tiếp `e["value"]["op"]` hay `msg.value["op"]` sẽ ném `TypeError` (được kiểm tra ở `test_tombstone_only_batch_does_not_crash_consumer`).
   - **Cách xử lý:** Kiểm tra `isinstance(e["value"], dict)` trong `run_delete_visibility_drill` và `if msg.value is not None:` trong `consume_batch_with_sink`, đồng thời vẫn cập nhật `max_offset_by_partition` cho tombstone để `commit_offset` không bị kẹt ở partition chỉ chứa tombstone. Kiểm tra lại qua `pytest-edge.txt` (`18 passed`).
2. **Quản lý commit offset theo từng partition khi giả lập crash:**
   - **Vấn đề:** Topic có 6 partition nên một batch từ `poll_ordered_by_lsn` chứa message rải trên nhiều partition; nếu commit ngay từng message sẽ mất tác dụng chứng minh crash trước commit, còn nếu chỉ lưu một offset chung sẽ sai lệch giữa các partition.
   - **Cách xử lý:** Dùng `max_offset_by_partition: Dict[int, int]` để ghi nhận offset lớn nhất mỗi partition trong batch, đặt kiểm tra `crash_after_n` ngay sau bước xử lý từng message và chỉ chạy vòng lặp `broker.commit_offset(..., highest_offset + 1)` ở cuối hàm khi không crash.
3. **Trạng thái file khóa trong working tree trước khi hoàn tất nộp bài:**
   - **Hiện trạng phát hiện được:** Khi kiểm tra lại repo bằng `python lab/tools/check_frozen.py`, thư mục `docs/` hiện đang bị xóa ở working tree (unstaged trong git) nên checker báo `MISSING` 3 file khóa `docs/guide/app.js`, `docs/guide/index.html`, `docs/guide/styles.css`, khiến `test_lab.py` dừng trước bước collect test dù code và log ở commit `d49d0bc` trước đó đã chạy qua (`10 passed` và `18 passed`).
   - **Hướng xử lý:** Khôi phục thư mục `docs/` từ git (`git restore docs/`) trước khi commit/push bản báo cáo cuối cùng, sau đó chạy lại `python lab/tools/check_frozen.py` và 2 lệnh `pytest` để đảm bảo log và commit nộp đều xanh.

## 6. Tự đánh giá và sử dụng AI

- **Đối chiếu từng CP với `docs/RUBRIC.md`:**
  - **CP1 / M1 — Delete Visibility (15/15):** Đã hoàn thành `run_delete_visibility_drill`, đạt 2/2 test autograder M1; chứng minh được batch bỏ sót `LX-DEL-001` và `DELIVERY_FAILED`, trong khi CDC thu đủ.
  - **CP2 / M2 — Transactional Outbox (20/20):** Đã hoàn thành `write_order_and_outbox_atomic` và `route_outbox_event`, đạt 3/3 test autograder M2; kiểm chứng rollback cả 2 bảng khi lỗi và routing đúng topic, key, headers, cùng partition.
  - **CP3 / M3 — Crash-and-Replay Proof (35/35):** Đã hoàn thành `consume_batch_with_sink` và `run_crash_and_replay_proof`, đạt 2/2 test autograder M3 và 5/5 test biên (`test_edge_cases.py`); đủ 4 lượt đối chứng (`merge` khớp Golden 5 dòng / 2.650.000đ / cùng SHA-256; `append` từ 12 lên 16 dòng khi replay 4 thông điệp).
  - **CP4 / M4 — Replication Slot Hygiene (15/15):** Đã hoàn thành `run_slot_hygiene_drill`, đạt 1/1 test autograder M4; lag vượt 32.768 byte (`50918` byte), heartbeat đưa lag về `0`, drop slot + reclaim đưa retained WAL về `0`.
  - **CP5 / M5 — Schema Evolution BACKWARD (15/15):** Đã hoàn thành `check_schema_evolution_backward`, đạt 2/2 test autograder M5; chấp nhận `v1`, `v2` và từ chối `v3` (`customs_clearance_code`), `v4` (`cod_amount_vnd`) kèm lý do cụ thể.
  - **Mục cần hoàn thiện trước khi nộp:** Khôi phục thư mục `docs/` đang bị xóa cục bộ (`git restore docs/`), chạy lại `python lab/tools/check_frozen.py` và cập nhật lại log `pytest-core.txt`, `pytest-edge.txt` gắn với commit cuối trước khi push.
- **Sử dụng AI và tự kiểm chứng:**
  - Dùng trợ lý AI (Antigravity) để kiểm tra lại code đã hoàn thành trong `lab/src/template.py`, chạy truy xuất các giá trị thực tế của M1–M5 và hỗ trợ điền, chuẩn hóa nội dung báo cáo `report/individual/2A202603982_CaoThanhTung.md`.
  - Đã tự kiểm chứng toàn bộ số liệu trong báo cáo (số dòng, tổng COD, mã băm SHA-256, lag byte, danh sách trường lỗi schema, kết quả `pytest-core.txt` và `pytest-edge.txt`) bằng cách chạy trực tiếp `lab/src/template.py` và đối chiếu với các test trong `lab/tests/`.

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn và tham khảo trong repo Lab 18: `README.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `docs/student_guide.md`, `docs/exercises.md`, `docs/references/README.md`, `docs/references/docker/*`.
- PostgreSQL Logical Decoding: https://www.postgresql.org/docs/current/logicaldecoding-explanation.html
- Debezium Outbox Event Router: https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html
