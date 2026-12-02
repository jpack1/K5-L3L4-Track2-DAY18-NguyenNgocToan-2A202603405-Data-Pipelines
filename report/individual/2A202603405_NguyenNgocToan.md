# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Nguyễn Ngọc Toàn
- MSSV: 2A202603405
- Lớp: L3 - Track 2
- Repo bài nộp: https://github.com/jpack1/K5-L3L4-Track2-DAY18-NguyenNgocToan-2A202603405-Data-Pipelines
- Commit được nộp: commit cuối trên nhánh `main` (xem `git log -1`)
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.14.10, Windows 11 Home 10.0.26200, pytest 9.2.0

## 2. Tóm tắt cách làm

Lab minh họa CDC bằng cách đọc lịch sử thay đổi vận đơn từ WAL mô phỏng. Với transactional outbox, vận đơn và sự kiện nghiệp vụ được ghi trong cùng một transaction SQLite. Sau khi commit, bản ghi outbox có thể được router đưa lên topic theo loại đối tượng, dùng mã vận đơn làm key.

Để kiểm tra sink, M3 nạp cùng bộ sự kiện CDC LogiX-VN vào Kafka cục bộ trong bốn lượt độc lập. Hai lượt merge (không crash và crash rồi replay) kiểm tra tính đúng đắn của trạng thái cuối. Hai lượt append (không crash và crash rồi replay) đo phần dữ liệu tăng thêm do replay. Mỗi lượt được so sánh theo số dòng, tổng COD và SHA-256 của dữ liệu trong sink.

Nguồn và sink dùng SQLite trong bộ nhớ. WAL, replication slot, Kafka và Schema Registry đều được mô phỏng cục bộ. Crash được tạo bằng ngoại lệ để kiểm tra replay với cùng broker và sink đang giữ dữ liệu trong bộ nhớ.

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

Batch đọc bảng `cod_shipments` sau khi các thay đổi đã diễn ra. Lúc đó, dòng `LX-DEL-001` đã bị xóa vật lý và trạng thái `DELIVERY_FAILED` của `LX-HOP-001` đã được cập nhật thành `COD_COLLECTED`. CDC đọc theo thứ tự LSN từ slot tạo trước khi nạp dữ liệu, nên thấy từng lần cập nhật và sự kiện xóa `op='d'`. Tombstone là một thông điệp riêng cùng key có `value=None`, nên cần kiểm tra giá trị này trước khi đọc payload.

### M2 — Transactional Outbox

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q` → 3 passed.

- Commit thành công: `cod_shipments` = 1 dòng, `outbox_events` = 1 dòng, `aggregateid = LX-OBX-01`.
- `fail_after_order=True`: ném `RuntimeError`, cả hai bảng = 0 dòng (rollback).
- Routing: topic `logix.outbox.event.Shipment`, key `LX-KEY-99`, cả 3 sự kiện cùng 1 partition, đúng thứ tự CREATED → IN_TRANSIT → COD_COLLECTED; headers `event_id`, `event_type`.

Nếu ghi vận đơn và phát sự kiện bằng hai thao tác độc lập, lỗi sau khi commit vận đơn có thể khiến vận đơn tồn tại mà hệ thống downstream chưa nhận được sự kiện. Transactional outbox ghi `cod_shipments` và `outbox_events` trong cùng transaction, nên lỗi được tiêm giữa hai lệnh ghi làm rollback cả lần ghi vận đơn. Router dùng `aggregateid` làm key vì đó là mã vận đơn. Kafka cục bộ đưa các sự kiện cùng key vào một partition và giữ thứ tự ghi của chúng trong partition đó.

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

Với at-least-once, khi consumer ghi sink rồi crash trước khi commit offset, broker giao lại các thông điệp từ offset đã commit gần nhất. Merge upsert theo `shipment_id`, nên replay cùng sự kiện giữ nguyên dữ liệu. LSN guard chặn bản cập nhật cũ ghi đè trạng thái mới hơn. Sink còn lưu LSN của lần xóa để sự kiện có LSN nhỏ hơn hoặc bằng mốc xóa không làm xuất hiện lại dòng. Append chèn một dòng mới cho mỗi sự kiện tạo hoặc cập nhật, kể cả sự kiện đã xử lý trước crash, nên số dòng và tổng COD tăng khi replay.

### M4 — Replication Slot Hygiene

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q` → 1 passed.

| Bước | Giá trị |
|---|---:|
| Lag khi connector tạm dừng (12 noise writes × 4096 B) | 50.918 byte (> 32.768 → alert) |
| Lag sau resume + heartbeat | 0 |
| Retained WAL sau drop slot + reclaim | 0 |

Dùng heartbeat sau khi connector hoạt động lại và vẫn cần duy trì luồng CDC. Trong bài, các ghi ngoài publication làm WAL tăng, còn heartbeat cập nhật `confirmed_flush_lsn` để slot xác nhận tiến độ qua phần WAL đó. Drop slot khi luồng CDC đã ngừng lâu dài và không còn cần vị trí đọc cũ. Sau khi drop, `reclaim_wal()` dọn phần WAL mà không slot nào còn giữ. Nếu bật lại CDC sau khi đoạn WAL cũ đã được thu hồi, cần thiết lập lại điểm bắt đầu, chẳng hạn bằng một snapshot mới.

### M5 — Schema Evolution BACKWARD

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q` → 2 passed.

| Schema | Compatible | Version | Breaking fields | Lý do |
|---|---|---|---|---|
| v1_baseline | True | 1 | – | schema đầu tiên |
| v2_additive_with_default | True | 2 | – | thêm trường có default |
| v3_breaking_required_no_default | False | None | `customs_clearance_code` | trường bắt buộc mới không có default |
| v4_breaking_type_change | False | None | `cod_amount_vnd` | đổi type `int` → `string` |

BACKWARD yêu cầu consumer dùng schema mới đọc được dữ liệu do producer dùng schema cũ ghi. Bản ghi v1 thiếu `cod_fee_vnd` vẫn có thể được đọc theo v2 nhờ giá trị mặc định `0`. V3 thiếu default cho trường bắt buộc mới, còn v4 đổi kiểu của trường đã có. Cả hai bị từ chối nên v2 vẫn là bản đăng ký mới nhất. Bộ kiểm của lab chỉ đối chiếu với phiên bản đã đăng ký gần nhất, kiểm tên trường, cờ `required`, sự hiện diện của `default` và sự trùng khớp kiểu. Phạm vi này chỉ bao phủ các quy tắc của bài, còn việc đọc dữ liệu Avro thực tế cần bộ kiểm theo định dạng và quy tắc của registry tương ứng.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Bỏ qua phần tham khảo.

## 4. Quyết định kỹ thuật

Consumer theo dõi offset lớn nhất đã xử lý trong từng partition và chỉ commit `offset + 1` sau khi xử lý xong cả batch. Lệnh commit nằm sau vòng lặp, nên ngoại lệ khi ghi sink hoặc mô phỏng crash sẽ thoát hàm trước bước này. Nếu commit sớm hoặc commit trong `finally` khi batch lỗi, một thông điệp chưa ghi thành công có thể bị bỏ qua khi chạy lại. Ghi sink trước khi commit offset chấp nhận khả năng nhận lại thông điệp để có thể thử lại các ghi bị gián đoạn. Merge theo khóa vận đơn và LSN giữ cho trạng thái cuối ổn định khi nhận lại các sự kiện đó.

## 5. Khó khăn và cách xử lý

Điểm dễ nhầm ở M3 là quy mọi dòng dư trong append cho replay. Append đã lưu nhiều phiên bản vận đơn ngay cả trong lượt chạy bình thường, nên lấy append không crash làm mốc để đo riêng số dòng và số tiền phát sinh do replay. Hai lượt merge được đối chiếu thêm bằng SHA-256, vì cùng số dòng và tổng COD vẫn có thể che khuất khác biệt về trạng thái từng vận đơn.

Tombstone cũng cần xử lý riêng vì không có payload. Consumer bỏ qua thao tác ghi sink đối với thông điệp này và vẫn tính offset của nó. Edge test kiểm tra batch chỉ có tombstone và kiểm tra sự kiện cũ hoặc có LSN bằng mốc xóa không làm sống lại dòng đã xóa.

## 6. Tự đánh giá và sử dụng AI

| CP | Điểm tối đa | Trạng thái |
|---|---:|---|
| M1 | 15 | test đạt |
| M2 | 20 | test đạt |
| M3 | 35 | test đạt, đủ 2 tiêu chí |
| M4 | 15 | test đạt |
| M5 | 15 | test đạt |

Claude Code hỗ trợ triển khai `template.py`, chạy kiểm thử và tổng hợp số liệu.  Việc kiểm chứng dựa trên log pytest ở mục 3 và phép kiểm FROZEN. Riêng M3, chạy lại `run_crash_and_replay_proof()` để đối chiếu số dòng, tổng COD và SHA-256 của cả bốn lượt, đồng thời kiểm tra phần tăng thêm từ append không crash đến append có replay.

## 7. Tài liệu tham khảo

- Yêu cầu, các bước triển khai và tiêu chí chấm M1–M5. [Đề bài](../../docs/exercises.md) · [Hướng dẫn Lab 18](../../docs/student_guide.md) · [Rubric](../../docs/RUBRIC.md).
- Hành vi của engine cục bộ và phạm vi mô phỏng. [Mã nguồn engine](../../lab/src/pipeline_engine.py) · [Ghi chú và tài liệu tham khảo của LAB](../../docs/references/README.md).
- Dữ liệu dùng để chạy đối chứng crash/replay và kiểm tra tương thích schema. [Sự kiện CDC LogiX-VN](../../lab/raw-data/logix_cod_events.jsonl) · [Các phiên bản schema](../../lab/raw-data/schema_versions.json).
