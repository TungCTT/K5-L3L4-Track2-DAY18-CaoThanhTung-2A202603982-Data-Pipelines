# Báo cáo cá nhân — Lab 18

Đổi tên thành MSSV_HoTen.md. Thay hướng dẫn bằng phần trình bày của bạn; không dùng AI viết thay báo cáo hoặc tạo kết quả.

## 1. Thông tin

- Họ và tên: Cao Thanh Tùng
- MSSV: 2A202603982
- Lớp: L3L4 Track 2
- Repo bài nộp: https://github.com/TungCTT/K5-L3L4-Track2-DAY18-CaoThanhTung-2A202603982-Data-Pipelines
- Commit được nộp: 
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.14.2, OS Windows-11-10.0.26200-SP0, pytest 9.0.3

## 2. Tóm tắt cách làm

Nguồn OLTP & WAL (SourceDatabase):
Mọi thao tác ghi (INSERT, UPDATE, DELETE) trên bảng nghiệp vụ cod_shipments và bảng outbox_events được thực hiện trong SQLite transaction và đồng thời ghi bản ghi thay đổi kèm lsn tăng dần vào wal_log (đánh dấu in_publication=1 nếu thuộc PUBLICATION_TABLES, ngược lại bảng như audit_noise có in_publication=0).
Transactional Outbox (M2): thay vì ghi DB rồi gửi broker riêng lẻ (dễ gây lỗi Dual Write nếu chết giữa chừng), cả cod_shipments và outbox_events nằm trong một ACID transaction duy nhất (with db.transaction():) — hoặc cùng commit, hoặc cùng rollback.
Đọc WAL & Định tuyến sang Kafka (read_cdc_events / route_outbox_event → LocalKafkaBroker):
Connector đọc các bản ghi có lsn > confirmed_flush_lsn và in_publication = 1 theo thứ tự LSN, đóng gói thành Debezium envelope (op, lsn, before, after, source); với lệnh xóa (op="d") phát thêm bản ghi tombstone (value=None).
Outbox Event Router SMT định tuyến sự kiện sang topic {prefix}.outbox.event.{aggregatetype}, đặt Kafka key = aggregateid (mã vận đơn) để băm MD5 cố định vào đúng 1 partition, giữ đúng thứ tự FIFO cho từng vận đơn.
Consumer & Analytical Sink (consume_batch_with_sink → CodSinkTable):
Consumer kéo thông điệp chưa commit theo thứ tự LSN (poll_ordered_by_lsn), xử lý at-least-once: ghi xuống sink trước, chỉ gọi commit_offset(partition, highest_offset + 1) sau khi toàn bộ batch hoàn tất không lỗi.
Bỏ qua tombstone (msg.value is None) an toàn mà vẫn cập nhật offset.
Tại sink merge: dùng ON CONFLICT(shipment_id) DO UPDATE ... WHERE excluded.last_lsn >= cod_settlement.last_lsn kết hợp _delete_lsn watermark để đảm bảo idempotent (không ghi đè trạng thái mới hơn bằng LSN cũ và không làm "sống lại" bản ghi đã xóa khi replay).
Song song đó, LocalSchemaRegistry kiểm duyệt tiến hóa schema theo luật BACKWARD trước khi đăng ký version mới.

## 3. Kết quả và bằng chứng

Dẫn đến code `../../lab/src/template.py` và log đã tạo trong `../../lab/results`. Không thay hướng dẫn bằng số mẫu của đề nếu chưa chạy ra kết quả đó.

### M1 — Delete Visibility

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: Batch không thấy LX-DEL-001 và DELIVERY_FAILED; CDC có delete, tombstone và đủ trạng thái trung gian.

### M2 — Transactional Outbox

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: Ghi thành công có cả hai bảng; khi lỗi cả hai bảng rỗng; routing đúng topic, key và headers.

### M3 — Crash-and-Replay Proof

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: Merge sau replay khớp golden: 5 dòng, 2.650.000 đồng và cùng SHA-256. Append từ 12 lên 16 dòng khi replay 4 thông điệp.

### M4 — Replication Slot Hygiene

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: Lag vượt 32.768 byte; heartbeat đưa lag về 0; drop slot và reclaim đưa retained WAL về 0.

### M5 — Schema Evolution BACKWARD

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: v1 và v2 được chấp nhận; v3 và v4 bị từ chối với lý do và tên trường cụ thể.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Nếu đọc phần tham khảo, giải thích publication, replication slot, Outbox Event Router và dbt đối chiếu với engine của Lab 18. Không cần nộp log pytest stretch; nếu bỏ qua, ghi rõ.

## 4. Quyết định kỹ thuật

Chọn một quyết định ảnh hưởng kết quả, giải thích đầu vào/đầu ra và đánh đổi. Phân biệt khái niệm production với phần engine mô phỏng.

## 5. Khó khăn và cách xử lý

Ghi lỗi thực tế, cách tái hiện, sửa đổi và kiểm tra lại.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu từng CP với docs/RUBRIC.md, nêu phần chưa đạt. Ghi công cụ AI, mục đích sử dụng và việc bạn đã tự kiểm chứng.

## 7. Tài liệu tham khảo

Liệt kê nguồn và phần tham khảo, hoặc ghi không dùng nguồn ngoài.
