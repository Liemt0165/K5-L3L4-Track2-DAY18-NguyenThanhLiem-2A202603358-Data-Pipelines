# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- **Họ và tên:** Nguyễn Thanh Liêm
- **MSSV:** `2A202603358`
- **Lớp:** L3L4 - Track2
- **Repo bài nộp:** https://github.com/NguyenThanhLiem2A/K5-L3L4-Track2-DAY18-NguyenThanhLiem-2A202603358-Data-Pipelines
- **Commit được nộp:** *(điền mã commit sau khi `git commit`)*
- **Môi trường thực tế:** Windows 11, Python `3.14.9`, `pytest 8.4.2`

## 2. Tóm tắt cách làm

- **Luồng kiến trúc:** Từ OLTP (`SourceDatabase` có WAL & replication slot) phát sự kiện qua CDC / Transactional Outbox $\to$ định tuyến theo key vào `LocalKafkaBroker` $\to$ consumer đọc theo cơ chế *at-least-once* ghi xuống `CodSinkTable` (`merge` vs. `append`), đi kèm kiểm tra schema `BACKWARD` trên `LocalSchemaRegistry`.
- **Tiến độ:** Đã hoàn thành đủ 5 checkpoint chính (`CP1–CP5`, tương ứng `TODO 1–7` trong [template.py](../../lab/src/template.py)), thực hiện đủ 4 lượt đối chứng crash/replay ở M3.
- **Giới hạn mô phỏng:** Engine dùng SQLite trong RAM và cấu trúc dữ liệu Python một tiến trình để mô phỏng WAL, replication slot, Kafka partition/offset và Schema Registry; không có độ trễ mạng, cân bằng tải consumer group đa luồng hay cơ chế quản lý phân đoạn file WAL vật lý như Postgres/Kafka/Debezium thật.

## 3. Kết quả và bằng chứng

### M1 — Delete Visibility

- **Code & log bằng chứng:** [template.py](../../lab/src/template.py) (`run_delete_visibility_drill`), [pytest-core.txt](../../lab/results/pytest-core.txt) (`10 passed in 0.08s`)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m1" -v` (`2 passed`)
- **Số liệu quan sát được:**
  - Nightly batch (`extract_nightly_batch(0)`): trả về `9` dòng; `batch_saw_delete = False` (`LX-DEL-001` không có mặt); `batch_saw_intermediate_failed = False`.
  - Log-based CDC (`read_cdc_events("logix_m1_slot", include_tombstones=True)`):
    - `cdc_delete_events`: `1` sự kiện (`key = "LX-DEL-001"`, `op = "d"`, `lsn = 14`, `after = None`)
    - `tombstone_events`: `1` sự kiện (`key = "LX-DEL-001"`, `value = None`)
    - `cdc_hop_statuses` cho `LX-HOP-001`: `["CREATED", "IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"]`
- **Giải thích:**
  - Nightly Batch chỉ truy vấn trạng thái hiện tại của bảng tại thời điểm trích xuất. Khi một bản ghi bị hard delete, bản ghi đó không còn tồn tại trong bảng nên Batch không thể phát hiện thao tác xóa.
  - Các trạng thái trung gian của đơn hàng bị ghi đè bởi những lần cập nhật tiếp theo. Vì vậy, Batch chỉ ghi nhận trạng thái cuối cùng là `COD_COLLECTED` mà bỏ qua trạng thái `DELIVERY_FAILED`.
  - Log-based CDC đọc lịch sử thay đổi từ WAL nên có thể ghi nhận thao tác DELETE và đầy đủ các trạng thái trung gian của đơn hàng.
  - Delete event với `op = "d"` thông báo cho hệ thống downstream rằng bản ghi đã bị xóa, trong khi tombstone với `value = None` hỗ trợ cơ chế log compaction của Kafka.
  - Kết quả cho thấy CDC phù hợp hơn Nightly Batch khi cần theo dõi đầy đủ lịch sử thay đổi của dữ liệu.

### M2 — Transactional Outbox

- **Code & log bằng chứng:** [template.py](../../lab/src/template.py) (`write_order_and_outbox_atomic`, `route_outbox_event`), [pytest-core.txt](../../lab/results/pytest-core.txt)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m2" -v` (`3 passed`)
- **Số liệu quan sát được:**
  - Ghi hợp lệ (`fail_after_order=False`): trả về `True`; `cod_shipments` có `1` dòng, `outbox_events` có `1` dòng.
  - Tiêm lỗi giữa transaction (`fail_after_order=True`): ném `RuntimeError("Simulated mid-tx failure")`; sau rollback `cod_shipments` có `0` dòng, `outbox_events` có `0` dòng.
  - Outbox routing (`route_outbox_event` cho `LX-KEY-99`, 3 sự kiện `CREATED`, `IN_TRANSIT`, `COD_COLLECTED`): cùng topic `logix.outbox.event.Shipment`, cùng `key = "LX-KEY-99"`, cùng vào `partition = 4` (offsets `0, 1, 2`), headers gồm `event_id` và `event_type`.
- **Giải thích:**
  - Dual Write xảy ra khi việc ghi dữ liệu nghiệp vụ và phát sự kiện được thực hiện bằng hai thao tác độc lập. Nếu một thao tác thành công nhưng thao tác còn lại thất bại, dữ liệu giữa các hệ thống sẽ không nhất quán.
  - Transactional Outbox giải quyết vấn đề này bằng cách ghi đơn hàng và sự kiện outbox trong cùng một transaction, đảm bảo tính Atomicity trong ACID.
  - Khi xảy ra lỗi giữa transaction, toàn bộ thao tác được rollback. Kết quả cả hai bảng đều có 0 dòng cho thấy không tồn tại đơn hàng thiếu sự kiện outbox trong trường hợp kiểm thử.
  - Việc sử dụng `aggregateid` làm Kafka key giúp các sự kiện thuộc cùng một đơn hàng được định tuyến vào cùng partition.
  - Ba sự kiện của `LX-KEY-99` đều được định tuyến vào partition 4 với offset lần lượt là 0, 1 và 2, giúp duy trì thứ tự sự kiện trong cùng partition. Kafka không đảm bảo thứ tự trên toàn bộ topic.

### M3 — Crash-and-Replay Proof

- **Code & log bằng chứng:** [template.py](../../lab/src/template.py) (`consume_batch_with_sink`, `run_crash_and_replay_proof`), [pytest-core.txt](../../lab/results/pytest-core.txt), [pytest-edge.txt](../../lab/results/pytest-edge.txt) (`18 passed in 2.71s`)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m3" -v` (`2 passed`) và `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q` (`18 passed`)
- **Số liệu 4 lượt đối chứng (`crash_after_n=4` trên 14 bản ghi CDC):**

| Lượt đối chứng | Chế độ Sink | Crash / Replay | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---|---|---:|---:|---|
| 1. Golden Run | `merge` | Không crash | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge Crash & Replay | `merge` | Crash sau 4 msg, replay | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append Baseline | `append` | Không crash | `12` | `7,850,000` | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append Crash & Replay | `append` | Crash sau 4 msg, replay | `16` | `10,900,000` | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- **Chỉ số so sánh:** `merge_matches_golden = True`, `append_corrupted = True`, `replay_extra_rows = 4` (`16 - 12`).
- **Giải thích:**
  - Consumer hoạt động theo cơ chế at-least-once delivery. Khi xảy ra crash sau khi ghi 4 message vào Sink nhưng chưa commit offset, các message này sẽ được đọc và xử lý lại sau khi consumer khởi động lại.
  - Append Baseline đã có sai lệch ngay cả khi không xảy ra crash do lưu nhiều phiên bản của cùng một đơn hàng và không loại bỏ các bản ghi cũ khi có sự kiện DELETE.
  - So với Golden Run, Append Baseline tăng từ 5 lên 12 dòng, tương ứng tăng 7 dòng (140%). Tổng COD tăng thêm 5,200,000 VND (196.23%).
  - Khi xảy ra crash và replay, Append Sink tăng từ 12 lên 16 dòng, tương ứng tăng thêm 4 dòng (33.33%). Tổng COD tăng thêm 3,050,000 VND (38.85%) so với Append Baseline.
  - Như vậy, cần phân biệt sai lệch vốn có của Append Sink với sai lệch phát sinh do replay. Không thể quy toàn bộ chênh lệch giữa 16 dòng và 5 dòng cho sự cố consumer.
  - Merge Sink thực hiện thêm, cập nhật hoặc xóa bản ghi dựa trên định danh đơn hàng và loại sự kiện CDC thay vì luôn thêm bản ghi mới. Nhờ đó, việc xử lý lại các sự kiện không làm phát sinh bản ghi trùng lặp trong kết quả cuối cùng của thí nghiệm.
  - Golden Run và Merge Crash & Replay đều có 5 dòng, tổng COD bằng 2,650,000 VND và cùng giá trị SHA-256. Kết quả `merge_matches_golden = True` cho thấy trạng thái cuối cùng của dữ liệu được duy trì nhất quán trong kịch bản kiểm thử.
  - Kết quả chứng minh hiệu quả của Idempotent Merge Sink trong phạm vi mô phỏng crash-and-replay, nhưng không đồng nghĩa toàn bộ pipeline đảm bảo exactly-once delivery.

### M4 — Replication Slot Hygiene

- **Code & log bằng chứng:** [template.py](../../lab/src/template.py) (`run_slot_hygiene_drill`), [pytest-core.txt](../../lab/results/pytest-core.txt)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m4" -v` (`1 passed`)
- **Số liệu quan sát được (`wal_alert_threshold_bytes=32768`, `noise_writes=12`):**
  - `lag_while_paused_bytes = 50,918` bytes (`> 32,768` → `alert_triggered = True`)
  - `lag_after_heartbeat_bytes = 0` bytes
  - `retained_wal_after_drop_bytes = 0` bytes
- **Giải thích:**
  - WAL ghi nhận các thay đổi ở cấp cơ sở dữ liệu, trong khi publication chỉ xác định những bảng có thay đổi được phát đi thông qua logical replication.
  - Mặc dù bảng `audit_noise` không thuộc publication, các thao tác ghi trên bảng này vẫn tạo ra WAL.
  - Khi replication slot bị pause và vị trí đọc không được cập nhật, WAL cần thiết cho slot vẫn phải được giữ lại, dẫn đến tình trạng tích tụ WAL.
  - Sau 12 lần ghi dữ liệu, WAL lag đạt 50,918 bytes, vượt ngưỡng cảnh báo 32,768 bytes khoảng 55.39%.
  - Phương pháp Resume + Heartbeat giúp replication slot tiếp tục hoạt động và cập nhật vị trí đọc, đưa WAL lag về 0 bytes trong thí nghiệm. Phương pháp này phù hợp với trường hợp connector bị gián đoạn tạm thời.
  - Phương pháp Drop Slot + Reclaim loại bỏ yêu cầu giữ WAL của replication slot, đưa retained WAL về 0 bytes trong thí nghiệm. Phương pháp này phù hợp khi replication slot không còn cần thiết.
  - Trong môi trường production, việc drop replication slot có thể làm mất khả năng tiếp tục đọc CDC từ vị trí cũ và có thể yêu cầu thực hiện snapshot lại.

### M5 — Schema Evolution BACKWARD

- **Code & log bằng chứng:** [template.py](../../lab/src/template.py) (`check_schema_evolution_backward`), [pytest-core.txt](../../lab/results/pytest-core.txt)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m5" -v` (`2 passed`)
- **Số liệu quan sát được trên subject `logix.public.cod_shipments-value`:**
  - `v1_baseline`: `compatible = True`, `registered_version = 1`, `breaking_fields = []`
  - `v2_additive_with_default`: `compatible = True`, `registered_version = 2`, `breaking_fields = []`
  - `v3_breaking_required_no_default`: `compatible = False`, `registered_version = None`, `breaking_fields = ["customs_clearance_code"]` (`New required field 'customs_clearance_code' has no default value`)
  - `v4_breaking_type_change`: `compatible = False`, `registered_version = None`, `breaking_fields = ["cod_amount_vnd"]` (`Field 'cod_amount_vnd' changed type from 'int' to 'string'`)
- **Giải thích:**
  - BACKWARD compatibility đảm bảo schema mới có khả năng đọc dữ liệu được tạo bằng schema cũ.
  - Phiên bản v1 được đăng ký thành công vì đây là schema ban đầu.
  - Phiên bản v2 được chấp nhận vì trường mới có giá trị mặc định. Khi đọc dữ liệu cũ không chứa trường này, schema mới có thể sử dụng giá trị mặc định để bổ sung.
  - Phiên bản v3 bị từ chối vì bổ sung trường bắt buộc `customs_clearance_code` nhưng không cung cấp giá trị mặc định, khiến schema mới không thể đọc đầy đủ dữ liệu cũ.
  - Phiên bản v4 bị từ chối vì thay đổi kiểu dữ liệu của trường `cod_amount_vnd` từ `int` sang `string`, không tương thích theo quy tắc kiểm tra của engine.
  - Cơ chế kiểm tra BACKWARD compatibility giúp ngăn chặn những thay đổi schema không tương thích trước khi ảnh hưởng đến consumer.
  - Kết quả được giới hạn trong phạm vi LocalSchemaRegistry của Lab. Schema Registry trong môi trường production có thể áp dụng thêm các quy tắc tương thích phức tạp hơn.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Bỏ qua phần tham khảo tùy chọn S1 (không tính điểm).

## 4. Quyết định kỹ thuật

- **Quyết định:** Sử dụng Idempotent Merge Sink kết hợp commit offset sau khi ghi dữ liệu thành công.
- **Lý do:** Consumer hoạt động theo cơ chế *at-least-once delivery* nên có thể xử lý lại các sự kiện khi xảy ra crash. Nếu sử dụng Append Sink, các sự kiện được replay có thể làm phát sinh bản ghi trùng lặp và sai lệch tổng COD.
- **Đầu vào:** Các sự kiện CDC chứa định danh đơn hàng, loại thao tác và thông tin dữ liệu thay đổi.
- **Cách xử lý:** Merge Sink thực hiện thêm, cập nhật hoặc xóa bản ghi tương ứng với định danh đơn hàng và loại thao tác CDC. Offset chỉ được commit sau khi quá trình ghi dữ liệu hoàn thành.
- **Đầu ra:** Bảng dữ liệu phản ánh trạng thái hiện tại của các đơn hàng, phục vụ việc thống kê và đối soát COD.
- **Bằng chứng:** Kết quả M3 cho thấy Merge Crash & Replay và Golden Run đều có `5` dòng, tổng COD bằng `2,650,000` VND và cùng giá trị SHA-256. Trong khi đó, Append Crash & Replay phát sinh thêm `4` dòng và `3,050,000` VND so với Append Baseline.
- **Đánh đổi:** Merge Sink giúp duy trì trạng thái hiện tại và hạn chế trùng lặp khi replay, nhưng không lưu đầy đủ lịch sử thay đổi như Append Sink. Append Sink vẫn phù hợp với mục đích lưu trữ lịch sử sự kiện và kiểm toán.
- **Giới hạn:** Quyết định này được kiểm chứng trên engine mô phỏng một tiến trình. Trong môi trường production, cần xem xét thêm cơ chế đồng bộ giữa Sink và Kafka offset, xử lý sự kiện đến sai thứ tự, quản lý transaction và khả năng phục hồi của hệ thống phân tán.

## 5. Khó khăn và cách xử lý

- **Khó khăn 1: Phân biệt Delete event và Tombstone.**
  - *Vấn đề:* Hai loại sự kiện đều liên quan đến việc xóa dữ liệu nhưng có mục đích và cấu trúc khác nhau.
  - *Cách tái hiện:* Chạy checkpoint M1 và kiểm tra các sự kiện CDC của đơn hàng `LX-DEL-001`.
  - *Hướng xử lý:* Phân biệt Delete event dựa trên `op = "d"` và Tombstone dựa trên `value = None`.
  - *Kết quả kiểm thử:* M1 đạt `2 passed`.

- **Khó khăn 2: Xử lý dữ liệu trùng lặp khi crash và replay.**
  - *Vấn đề:* Consumer có thể gặp sự cố sau khi ghi dữ liệu vào Sink nhưng chưa commit offset, khiến các sự kiện được xử lý lại.
  - *Cách tái hiện:* Thiết lập `crash_after_n=4` và thực hiện 4 lượt đối chứng giữa Merge Sink và Append Sink.
  - *Hướng xử lý:* Sử dụng Merge Sink để cập nhật dữ liệu theo định danh đơn hàng, đồng thời chỉ commit offset sau khi hoàn thành quá trình ghi dữ liệu.
  - *Kết quả kiểm thử:* M3 đạt `2 passed`, Merge Crash & Replay khớp với Golden Run về số dòng, tổng COD và SHA-256.

- **Khó khăn 3: Phân tích tình trạng tích tụ WAL.**
  - *Vấn đề:* Các thao tác ghi trên bảng không thuộc publication vẫn có thể làm tăng WAL lag khi replication slot bị pause.
  - *Cách tái hiện:* Pause replication slot và thực hiện `12` lần ghi dữ liệu vào bảng `audit_noise`.
  - *Hướng xử lý:* Sử dụng Resume + Heartbeat để cập nhật vị trí đọc hoặc Drop Slot + Reclaim để loại bỏ yêu cầu giữ WAL của slot.
  - *Kết quả kiểm thử:* M4 đạt `1 passed`, WAL lag sau heartbeat và retained WAL sau drop đều bằng `0` bytes trong thí nghiệm.

## 6. Tự đánh giá và sử dụng AI

### Tự đánh giá

- Hoàn thành đầy đủ 5 checkpoint chính (`CP1–CP5`) theo yêu cầu của [RUBRIC.md](../../docs/RUBRIC.md).
- Toàn bộ `10` core test ([pytest-core.txt](../../lab/results/pytest-core.txt)) và `18` edge/frozen test ([pytest-edge.txt](../../lab/results/pytest-edge.txt)) đều đạt; `check_frozen.py` báo `FROZEN OK: 17/17`.
- Thực hiện đầy đủ 4 lượt đối chứng trong M3, chứng minh được sự khác biệt giữa Merge Sink và Append Sink trong tình huống crash-and-replay.
- Nắm được vai trò của CDC, Transactional Outbox, Replication Slot và Schema Evolution.
- **Phần chưa thực hiện:** Chưa đánh giá hiệu năng, độ trễ mạng, khả năng mở rộng và khả năng phục hồi trên hệ thống phân tán thực tế (ngoài phạm vi mô phỏng của lab).

### Sử dụng AI

- **Công cụ:** Antigravity (Gemini).
- **Mục đích sử dụng:**
  - Tóm tắt tài liệu hướng dẫn và giải thích các thuật ngữ (`Log-based CDC`, `WAL`, `LSN`, `Tombstone`, `Transactional Outbox`, `At-least-once`, `LSN guard`, `Delete watermark`, `Replication Slot`, `Heartbeat`, `BACKWARD compatibility`).
  - Hỗ trợ thiết lập môi trường `.venv` và gợi ý/triển khai các hàm `TODO 1–7` trong [template.py](../../lab/src/template.py).
  - Hỗ trợ trích xuất số liệu chạy thực tế từ các milestone để đối chiếu.
- **Cách tự kiểm chứng:** Tự đọc hiểu và đối chiếu code với [pipeline_engine.py](../../lab/src/pipeline_engine.py), tự chạy `check_frozen.py` và `pytest` cho toàn bộ bài làm, đồng thời tự trình bày lại phần giải thích và quyết định kỹ thuật theo hiểu biết cá nhân.

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn và rubric của Lab 18 ([student_guide.md](../../docs/student_guide.md), [exercises.md](../../docs/exercises.md), [RUBRIC.md](../../docs/RUBRIC.md)).
- Mã nguồn [template.py](../../lab/src/template.py) và engine mô phỏng [pipeline_engine.py](../../lab/src/pipeline_engine.py).
- Kết quả kiểm thử trong thư mục [lab/results](../../lab/results/README.md).
