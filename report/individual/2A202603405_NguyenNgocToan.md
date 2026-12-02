# Báo cáo cá nhân — Lab 18

> ⚠️ Các đoạn đánh dấu **[TỰ VIẾT]** phải do học viên tự viết bằng lời của mình (docs/RULES.md cấm dùng AI viết thay báo cáo). Phần số liệu/bằng chứng bên dưới lấy từ lần chạy thật.

## 1. Thông tin

- Họ và tên: Nguyễn Ngọc Toàn
- MSSV: 2A202603405
- Lớp: [TỰ VIẾT]
- Repo bài nộp: https://github.com/jpack1/K5-L3L4-Track2-DAY18-NguyenNgocToan-2A202603405-Data-Pipelines
- Commit được nộp: commit cuối trên nhánh `main` (xem `git log -1`)
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.14.10, Windows 11 Home 10.0.26200, pytest 9.2.0

## 2. Tóm tắt cách làm

[TỰ VIẾT] Mô tả luồng CDC → outbox → sink, bốn lượt đối chứng crash/replay và giới hạn mô phỏng SQLite/Kafka/WAL cục bộ.

## 3. Kết quả và bằng chứng

Code: [`../../lab/src/template.py`](../../lab/src/template.py). Log: [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) (10 passed), [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) (18 passed). `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17`.

### M1 — Delete Visibility

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` → 2 passed.

| Quan sát | Kết quả |
|---|---|
| `batch_saw_delete` (LX-DEL-001 trong batch) | False |
| `batch_saw_intermediate_failed` | False |
| Số sự kiện CDC `op='d'` cho LX-DEL-001 | 1 |
| Số tombstone (`value=None`) | 1 |
| `cdc_hop_statuses` của LX-HOP-001 | CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED |

[TỰ VIẾT] Giải thích vì sao batch mù với delete/trạng thái trung gian còn CDC thì không.

### M2 — Transactional Outbox

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q` → 3 passed.

- Commit thành công: `cod_shipments` = 1 dòng, `outbox_events` = 1 dòng, `aggregateid = LX-OBX-01`.
- `fail_after_order=True`: ném `RuntimeError`, cả hai bảng = 0 dòng (rollback).
- Routing: topic `logix.outbox.event.Shipment`, key `LX-KEY-99`, cả 3 sự kiện cùng 1 partition, đúng thứ tự CREATED → IN_TRANSIT → COD_COLLECTED; headers `event_id`, `event_type`.

[TỰ VIẾT] Giải thích dual write và vì sao key = aggregateid.

### M3 — Crash-and-Replay Proof

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q` → 2 passed. `crash_after_n=4`.

| Lượt | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | `f5f29671…98fa56` |
| Merge có crash + replay | 5 | 2.650.000 | `f5f29671…98fa56` (khớp) |
| Append không crash (baseline) | 12 | 7.850.000 | `36500a95…9b17a9` |
| Append có crash + replay | 16 | 10.900.000 | `dee53df5…94b65b` |

- `merge_matches_golden = True`, `append_corrupted = True`, `replay_extra_rows = 16 − 12 = 4`.
- Sai lệch do **kiểu sink append** (lưu mọi phiên bản, không xóa): 12 − 5 = 7 dòng ngay cả khi không crash.
- Sai lệch **tăng thêm do replay**: +4 dòng, +3.050.000 VND (4 thông điệp đã ghi sink nhưng chưa commit offset bị giao lại).
- Edge test: crash sau 2 và sau 8 thông điệp, merge vẫn khớp golden.

[TỰ VIẾT] Giải thích at-least-once, vì sao upsert có LSN guard thì idempotent còn append thì không.

### M4 — Replication Slot Hygiene

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q` → 1 passed.

| Bước | Giá trị |
|---|---:|
| Lag khi connector tạm dừng (12 noise writes × 4096 B) | 50.918 byte (> 32.768 → alert) |
| Lag sau resume + heartbeat | 0 |
| Retained WAL sau drop slot + reclaim | 0 |

[TỰ VIẾT] Giải thích khi nào dùng heartbeat và khi nào drop slot.

### M5 — Schema Evolution BACKWARD

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q` → 2 passed.

| Schema | Compatible | Version | Breaking fields | Lý do |
|---|---|---|---|---|
| v1_baseline | True | 1 | – | schema đầu tiên |
| v2_additive_with_default | True | 2 | – | thêm trường có default |
| v3_breaking_required_no_default | False | None | `customs_clearance_code` | trường bắt buộc mới không có default |
| v4_breaking_type_change | False | None | `cod_amount_vnd` | đổi type `int` → `string` |

[TỰ VIẾT] Giải thích quy tắc BACKWARD và giới hạn của bộ kiểm giản lược.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

[TỰ VIẾT] hoặc ghi "Bỏ qua phần tham khảo".

## 4. Quyết định kỹ thuật

[TỰ VIẾT] Gợi ý chủ đề: commit offset chỉ sau khi cả batch ghi sink xong (không commit trong `finally`), đánh đổi giữa trùng lặp và mất dữ liệu.

## 5. Khó khăn và cách xử lý

[TỰ VIẾT]

## 6. Tự đánh giá và sử dụng AI

| CP | Điểm tối đa | Trạng thái |
|---|---:|---|
| M1 | 15 | test đạt |
| M2 | 20 | test đạt |
| M3 | 35 | test đạt, đủ 2 tiêu chí |
| M4 | 15 | test đạt |
| M5 | 15 | test đạt |

[TỰ VIẾT] Công cụ AI đã dùng (Claude Code: hỗ trợ viết code template.py, chạy test, tổng hợp số liệu bằng chứng), mục đích và cách bạn tự kiểm chứng.

## 7. Tài liệu tham khảo

[TỰ VIẾT]
