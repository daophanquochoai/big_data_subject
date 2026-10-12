# Kế hoạch triển khai mã nguồn

Tài liệu này nói **viết mã gì, theo thứ tự nào, kiểm thử ở đâu**. Nó bổ sung cho hai tài liệu đã có:

- [`architecture.md`](architecture.md): hệ thống trông thế nào và vì sao.
- [`plan.md`](plan.md): lịch theo ngày, phân vai, thứ tự cắt giảm.

Cách làm: thiết kế trước một số ít **module sâu** có interface nhỏ, rồi xây hệ thống theo **lát dọc** (mỗi lát chạy được từ đầu đến cuối), mỗi hành vi bắt đầu bằng một kiểm thử đỏ. Thuật ngữ *module, interface, seam, adapter, sâu/nông* dùng theo nghĩa của skill `codebase-design`; thuật ngữ nghiệp vụ theo [`CONTEXT.md`](../CONTEXT.md).

Trạng thái: **chưa viết dòng mã nào của hệ thống.** Danh sách seam ở Mục 3 đã được xác nhận ngày 10/10/2026.

## 1. Ràng buộc chung

- Phiên bản: Spark 4.1.3 (PySpark), Kafka 4.2.x, Airflow 3.3.2, Postgres 17, Grafana 13.2.x. Giai đoạn 0 có thể đổi; khi đổi thì sửa dòng này.
- Mọi lệnh Python và Spark chạy **trong container** (image `pdm-spark-airflow`); máy thật không có Java.
- Kiểm thử chạy bằng `docker compose run --rm spark pytest`.
- Tên trong mã dùng tiếng Anh, ánh xạ cố định với `CONTEXT.md`:

| CONTEXT.md | Trong mã |
|---|---|
| Máy, Máy ảo | `machine`, `machine_id` |
| Bản tin | `reading` |
| Chu kỳ | `cycle` |
| Điều kiện vận hành | `condition` |
| Lỗi chèn | `fault` |
| RUL | `rul` |
| Sắp hỏng | `failing` |
| Lệnh bảo trì | `maintenance_order` |
| Khoảng an toàn | `safety_margin` |
| Mô hình đang dùng | `current` |
| Cổng kiểm định | `validate` |

- Hằng số nghiệp vụ, mỗi cái định nghĩa đúng một chỗ: cửa sổ 30 giây, bước 5 giây, tối thiểu 20 Bản tin mỗi cửa sổ, watermark 10 giây, chặn RUL ở 125, ngưỡng Sắp hỏng 30 Chu kỳ, ngưỡng xác suất 0,5, Khoảng an toàn 10 Chu kỳ.

## 2. Thiết kế module

Bảy module sâu chứa toàn bộ logic. Phần còn lại là adapter mỏng nối chúng với Kafka, Postgres, đĩa và Airflow.

```
src/
  pdm/
    schema.py       hằng số: lược đồ, danh sách 16 cảm biến, tên cột đặc trưng
    cmapss.py       module 1: đọc file C-MAPSS
    cleaning.py     module 2: làm sạch
    features.py     module 3: đặc trưng
    labels.py       module 4: nhãn
    models.py       module 5: huấn luyện, chấm điểm, kho mô hình
    orders.py       module 6: lệnh bảo trì
  simulator/
    fleet.py        module 7: đội máy ảo
    replay.py       adapter: vòng lặp thời gian thực, gửi Kafka
  jobs/             adapter: các lệnh spark-submit
    prepare_data.py
    train.py
    validate.py
    stream.py
  sinks.py          adapter: ghi Postgres
dags/retrain_rul.py adapter: DAG Airflow
tests/              một file kiểm thử cho mỗi module ở trên
```

### Module 1 — `pdm.cmapss`

```python
def load_cmapss(spark, root: str, subset: str, split: str) -> DataFrame
```

- `subset` là `"FD001"`…`"FD004"`, `split` là `"train"` hoặc `"test"`.
- Trả về Bản tin theo `READING_SCHEMA`: `machine_id` dạng `"FD002-17"`, `cycle`, `event_time`, `setting1..3`, `s1..s21`.
- `event_time` giả = mốc cố định + `cycle` giây, để dữ liệu tĩnh đi qua cùng hàm đặc trưng với dữ liệu luồng.
- Che giấu: file không có tiêu đề, phân cách bằng dấu cách, có dấu cách thừa cuối dòng, số máy trùng nhau giữa các tập.

### Module 2 — `pdm.cleaning`

```python
def clean_readings(readings: DataFrame, valid_ranges: dict[str, tuple[float, float]],
                   watermark: str = "10 seconds") -> DataFrame
```

- Số đo ngoài miền hợp lệ thành rỗng; dòng không bị xóa.
- Bản tin trùng (`machine_id`, `cycle`) chỉ giữ một.
- Nhận cả DataFrame tĩnh lẫn luồng. Trên luồng, hàm tự đặt watermark; caller không cần biết.

### Module 3 — `pdm.features` (module sâu nhất)

```python
def condition_stats(readings: DataFrame) -> DataFrame
def build_features(readings: DataFrame, stats: DataFrame, window: str = "30 seconds",
                   slide: str = "5 seconds", min_readings: int = 20) -> DataFrame
```

- `condition_stats` tính bảng thống kê chuẩn hóa (6 Điều kiện vận hành × 16 cảm biến) từ nhóm huấn luyện gốc.
- `build_features` trả về mỗi dòng một (Máy, cửa sổ): `machine_id`, `window_end`, `cycle` (Chu kỳ lớn nhất trong cửa sổ), `n_readings`, và 32 cột `<cảm biến>_mean`, `<cảm biến>_std`.
- Che giấu: suy ra Điều kiện vận hành từ ba thiết lập, chuẩn hóa, cửa sổ trượt, bỏ cửa sổ thiếu Bản tin.
- Bất biến quan trọng nhất của cả dự án: **cùng một đầu vào cho cùng kết quả dù chạy tĩnh hay chạy luồng.** Huấn luyện và chấm điểm đều gọi đúng hàm này.

### Module 4 — `pdm.labels`

```python
def add_labels(features: DataFrame, last_cycles: DataFrame,
               rul_cap: int = 125, horizon: int = 30) -> DataFrame
def completed_lifecycles(readings: DataFrame, failures: DataFrame) -> tuple[DataFrame, DataFrame]
```

- `add_labels` thêm `rul` (đã chặn) và `failing` (1 khi RUL thật ≤ `horizon`). `last_cycles` có hai cột `machine_id`, `last_cycle`.
- `completed_lifecycles` lọc kho Parquet: chỉ giữ Bản tin của Máy đã có sự kiện hỏng, trả về (Bản tin, `last_cycles`).

### Module 5 — `pdm.models`

```python
class Models(NamedTuple):
    rul: PipelineModel
    failing: PipelineModel

def train(labelled: DataFrame) -> Models
def score(features: DataFrame, models: Models) -> DataFrame      # thêm rul_pred, failing_prob
def evaluate(models: Models, labelled: DataFrame) -> dict        # rmse, precision, recall

class ModelStore:
    def __init__(self, root: str)
    def save(self, models: Models, metrics: dict) -> str         # trả về tên phiên bản
    def promote(self, version: str) -> None
    def current_version(self) -> str | None
    def load_current(self) -> tuple[str, Models]

def validate(store: ModelStore, candidate: str, test: DataFrame) -> ValidationResult
```

- `ModelStore` che giấu cách bố trí thư mục, file con trỏ, việc ghi con trỏ bằng đổi tên file, và bộ nhớ đệm: `load_current` chỉ đọc đĩa khi phiên bản đổi.
- `validate` là Cổng kiểm định: đo ứng viên và Mô hình đang dùng trên cùng `test`, gọi `promote` khi RMSE của ứng viên thấp hơn hẳn, trả về `ValidationResult(candidate, candidate_rmse, current_rmse, accepted)`.

### Module 6 — `pdm.orders`

```python
def maintenance_orders(scored: DataFrame, threshold: float = 0.5,
                       safety_margin: int = 10) -> DataFrame
```

- Hàm thuần. Đầu ra: `machine_id`, `created_at`, `cycle`, `rul_pred`, `proposed_at`.
- Mỗi Máy tối đa một dòng trong một lần gọi. Việc "mỗi Máy chỉ một lệnh suốt vòng đời" do khóa chính ở Postgres bảo đảm, không phải việc của module này.

### Module 7 — `simulator.fleet`

```python
@dataclass
class FaultConfig:
    bad_value_rate: float = 0.0
    drop_rate: float = 0.0
    late_rate: float = 0.0
    late_seconds: int = 5
    duplicate_rate: float = 0.0

class Fleet:
    def __init__(self, trajectories: dict[str, list[dict]], size: int,
                 faults: FaultConfig = FaultConfig(), seed: int = 0)
    def tick(self, now: datetime) -> Tick      # Tick(readings, failures, faults)
```

- Không biết gì về Kafka hay đồng hồ thật: caller đưa `now` vào, nhận về ba danh sách.
- Cùng `seed` cho cùng kết quả, nên kiểm thử được và nhật ký Lỗi chèn tái lập được.
- `replay.py` là adapter thật (ngủ một giây, gọi `tick`, gửi Kafka, ghi nhật ký). Kiểm thử là adapter thứ hai: gọi `tick` trực tiếp.

### Adapter (không viết kiểm thử đơn vị)

| File | Việc | Kiểm bằng |
|---|---|---|
| `jobs/stream.py` | Đọc Kafka, gọi module 2, 3, 5, 6, ghi Parquet và Postgres | Kiểm thử đầu-cuối của từng lát |
| `jobs/prepare_data.py`, `train.py`, `validate.py` | Đọc đĩa, gọi module, ghi đĩa | Chạy tay, xem kết quả |
| `sinks.py` | Ghi `predictions` qua JDBC; ghi `maintenance_orders` kèm `ON CONFLICT DO NOTHING` | Kiểm thử đầu-cuối lát 4 |
| `dags/retrain_rul.py` | Nối các lệnh `spark-submit` | Chạy DAG ở lát 6 |

Adapter phải mỏng: nếu một adapter có nhánh `if` mang nghĩa nghiệp vụ, nhánh đó thuộc về một module.

## 3. Seam để kiểm thử (đã xác nhận)

Kiểm thử chỉ viết ở bảy seam sau, đúng bằng interface của bảy module.

| Seam | Vì sao đáng kiểm thử |
|---|---|
| `load_cmapss` | Mọi thứ phía sau sai theo nếu đọc lệch cột |
| `clean_readings` | Là phần đề chấm ("làm sạch"); có đáp án rõ ràng |
| `build_features` | Logic phức tạp nhất; lệch giữa tĩnh và luồng là lỗi nguy hiểm nhất và khó thấy nhất |
| `add_labels`, `completed_lifecycles` | Sai một Chu kỳ là mô hình học sai mà không báo lỗi |
| `ModelStore`, `validate` | Quyết định mô hình nào đang chạy |
| `maintenance_orders` | Đầu ra người dùng nhìn thấy; có phép tính thời gian |
| `Fleet.tick` | Sinh ra toàn bộ dữ liệu; Lỗi chèn phải đúng tỷ lệ |

Cố ý không kiểm thử đơn vị: `train` và `score` (chỉ bọc MLlib; chất lượng đo bằng RMSE ở `validate.py`), các adapter, bảng Grafana.

## 4. Các lát dọc

Mỗi lát kết thúc bằng một thứ chạy được và nhìn thấy được. Trong mỗi lát, làm từng hành vi một: viết kiểm thử, thấy nó đỏ, viết vừa đủ mã cho xanh, rồi sang hành vi kế. Không viết sẵn kiểm thử cho hành vi sau.

Giá trị mong đợi trong kiểm thử lấy từ ví dụ tính tay hoặc số đã đo trên dữ liệu, không tính lại bằng chính công thức của mã.

### Lát 0 — Bộ khung (cả nhóm)

Chạy được khi: `docker compose up -d` dựng năm dịch vụ, và `docker compose run --rm spark pytest` chạy một kiểm thử Spark tối thiểu màu xanh.

- Khởi tạo git; `.gitignore` cho `data/`, `models/`.
- Thêm `pytest` vào `docker/Dockerfile`; thêm `tests/conftest.py` có fixture `spark` (một `SparkSession` cục bộ dùng chung cả phiên).
- Chạy `src/spike_foreachbatch.py` và ba phép thử rủi ro của giai đoạn 0 trong `plan.md`. Ghi kết quả vào `docs/phase0-findings.md`.
- Phép thử quyết định thiết kế module 2: khử trùng rồi gom cửa sổ trên luồng có chạy ở chế độ append không. Nếu không, `clean_readings` bỏ phần khử trùng trên luồng và `jobs/stream.py` khử trùng trong `foreachBatch`.
- Xóa `src/spike_foreachbatch.py` khi xong.

### Lát 1 — Một Bản tin đi từ bộ phát tới Postgres (nhánh A)

Chạy được khi: bật `replay.py` với 5 Máy ảo, một bảng trong Postgres đếm được Bản tin theo từng Máy, số đếm tăng mỗi giây.

Hành vi của `load_cmapss`, theo thứ tự:

1. FD001 train có đúng 20.631 Bản tin và 100 Máy.
2. `machine_id` có dạng `FD001-1`; Bản tin đầu của `FD001-1` có `s2 = 641.82`.
3. Hai Bản tin liên tiếp của một Máy cách nhau đúng 1 giây ở `event_time`.

Hành vi của `Fleet.tick`, theo thứ tự:

1. Với `size=3`, một lần `tick` trả về đúng 3 Bản tin của 3 `machine_id` khác nhau, `event_time` bằng `now`.
2. Gọi `tick` hai lần, `cycle` của mỗi Máy tăng 1.
3. Máy đi hết vòng đời (vòng đời nguồn dài 2 Chu kỳ) phát một sự kiện hỏng có `last_cycle = 2`, và lần `tick` sau có một `machine_id` mới thay thế; tổng số Máy sống vẫn là `size`.
4. `machine_id` không bao giờ lặp lại trong 100 lần `tick`.
5. Hai `Fleet` cùng `seed` cho ra cùng dãy Bản tin.

Adapter: `replay.py` (gửi `sensor.raw`, `machine.failed`), `jobs/stream.py` bản tối thiểu (đọc Kafka, đếm theo Máy trong `foreachBatch`, ghi Postgres).

### Lát 2 — Đặc trưng đúng (nhánh B, song song với lát 1)

Chạy được khi: `prepare_data.py` chạy trên cả bốn tập, in ra bảng thống kê 6 × 16 và số Máy của hai nhóm; `build_features` chạy trên nhóm huấn luyện gốc.

Hành vi của `condition_stats` và `build_features`, theo thứ tự:

1. Hai Bản tin có thiết lập `(42.0007, 0.8400, 100)` và `(41.9980, 0.8401, 100)` thuộc cùng một Điều kiện vận hành; `(0.0019, -0.0003, 100)` thuộc điều kiện khác.
2. Trong một điều kiện, ba số đo `10, 12, 14` cho thống kê trung bình 12, độ lệch chuẩn 2.
3. Một Máy có 3 Bản tin liên tiếp với số đo đã chuẩn hóa `-1, 0, 1` (cửa sổ 3 giây, bước 1 giây, `min_readings=3`): cửa sổ chứa đủ ba Bản tin có `mean = 0`, `std = 1`, `cycle` bằng Chu kỳ lớn nhất, `n_readings = 3`.
4. Cửa sổ có ít hơn `min_readings` Bản tin không xuất hiện ở đầu ra.
5. Số đo rỗng bị bỏ qua khi tính: `-1, rỗng, 1` cho `mean = 0`.
6. Hai Máy không lẫn vào cửa sổ của nhau.
7. **Tĩnh bằng luồng:** cùng 200 Bản tin, một lần đưa vào dưới dạng DataFrame tĩnh, một lần dưới dạng luồng đọc từ file (`availableNow`), cho hai tập kết quả giống hệt nhau.

Adapter: `jobs/prepare_data.py` (chia 80/20 theo Máy với hạt giống cố định, lưu `models/norm_stats`, lưu danh sách nhóm phát lại cho nhánh A, tính `valid_ranges`).

### Lát 3 — RUL trên luồng (A và B)

Chạy được khi: bảng `predictions` có một dòng mỗi Máy mỗi 5 giây, Grafana vẽ được RUL dự đoán của vài Máy giảm dần, và `validate.py` in RMSE trên tập test chính thức.

Hành vi của `add_labels`, với một Máy có `last_cycle = 200`:

1. Dòng `cycle = 200` có `rul = 0`, `failing = 1`.
2. Dòng `cycle = 170` có `rul = 30`, `failing = 1`; dòng `cycle = 169` có `rul = 31`, `failing = 0`.
3. Dòng `cycle = 50` có `rul = 125` (bị chặn), `failing = 0`.

Hành vi của `ModelStore`:

1. Kho mới: `current_version()` trả về `None`.
2. Sau `save`, `current_version()` vẫn là `None`; sau `promote(v)`, là `v`.
3. `load_current()` trả về mô hình vừa lưu: chấm điểm cùng một dòng cho cùng kết quả như trước khi lưu.
4. `promote` một phiên bản không tồn tại thì báo lỗi và con trỏ không đổi.
5. `save` hai lần cho hai tên phiên bản khác nhau.

Adapter: `jobs/train.py` (huấn luyện trên nhóm gốc, `save`, `promote` cho phiên bản đầu tiên), `jobs/validate.py` (in RMSE gộp và riêng từng tập con, precision, recall), `jobs/stream.py` (thêm truy vấn lưu kho và truy vấn chấm điểm), `sinks.py` (ghi `predictions`), ô Grafana thứ nhất.

### Lát 4 — Lệnh bảo trì (A, kể cả Grafana)

Chạy được khi: một Máy ảo chạy tới gần hỏng thì có đúng một dòng trong `maintenance_orders`, xuất hiện trên Grafana trước sự kiện hỏng của Máy đó.

Hành vi của `maintenance_orders`, với cửa sổ kết thúc lúc `T`:

1. `failing_prob = 0.6`, `rul_pred = 40`: một lệnh, `proposed_at = T + 30 giây`.
2. `failing_prob = 0.49`: không có lệnh. `failing_prob = 0.5`: có lệnh.
3. `rul_pred = 4` (nhỏ hơn Khoảng an toàn): `proposed_at = T`, không sớm hơn.
4. Một Máy có hai dòng vượt ngưỡng trong cùng lần gọi: một lệnh, lấy dòng có `window_end` sớm nhất.
5. Hai Máy khác nhau cùng vượt ngưỡng: hai lệnh.

Adapter: `sinks.py` (ghi lệnh kèm `ON CONFLICT DO NOTHING`), truy vấn sự kiện hỏng trong `jobs/stream.py`, ô Grafana thứ hai, câu SQL tính tỷ lệ Máy hỏng đã có lệnh trước đó.

Kiểm thử đầu-cuối: khởi động lại job luồng giữa chừng; số dòng trong `maintenance_orders` của mỗi Máy vẫn không quá 1.

### Lát 5 — Dữ liệu bẩn (A)

Chạy được khi: bật cả bốn loại Lỗi chèn, hệ thống vẫn chạy, và số Bản tin bị xử lý ở từng bước khớp với nhật ký của bộ phát lại.

Hành vi của `Fleet.tick` khi có `FaultConfig`:

1. `drop_rate = 1.0`: không có Bản tin nào, nhưng sự kiện hỏng vẫn phát đúng lúc.
2. `duplicate_rate = 1.0`: mỗi Bản tin xuất hiện hai lần.
3. `bad_value_rate = 1.0`: mỗi Bản tin có ít nhất một số đo ngoài miền hợp lệ, và danh sách `faults` ghi đúng `machine_id`, `cycle`, loại lỗi.
4. `late_rate = 1.0`, `late_seconds = 5`: Bản tin của lần `tick` tại `now` được trả về ở lần `tick` tại `now + 5 giây`, với `event_time` vẫn là `now`.
5. Mọi tỷ lệ bằng 0: `faults` rỗng.

Hành vi của `clean_readings`:

1. Số đo ngoài miền thành rỗng; các cột khác của dòng giữ nguyên; số dòng không đổi.
2. Hai Bản tin cùng (`machine_id`, `cycle`): còn một.
3. Dữ liệu sạch đi qua không đổi.

Adapter: nối `clean_readings` vào `jobs/stream.py`; `replay.py` ghi nhật ký Lỗi chèn ra file.

Kiểm thử đầu-cuối: chạy 5 phút với `late_rate = 0.1`; số Bản tin trong kho Parquet bằng số đã phát trừ số bị bỏ theo nhật ký.

### Lát 6 — Huấn luyện lại có cổng (B)

Chạy được khi: bấm chạy DAG hai lần, bảng `model_validation` có một dòng được nhận và một dòng bị từ chối, và cột phiên bản trong `predictions` đổi sau lần được nhận mà không ai khởi động lại job luồng.

Hành vi của `completed_lifecycles`:

1. Máy có Bản tin nhưng chưa có sự kiện hỏng bị loại.
2. Máy có sự kiện hỏng: `last_cycle` lấy từ sự kiện, không lấy từ Chu kỳ lớn nhất trong kho.

Hành vi của `validate` (dùng mô hình giả có RMSE biết trước):

1. Ứng viên có RMSE thấp hơn: `accepted = True`, `current_version()` thành ứng viên.
2. Ứng viên có RMSE cao hơn: `accepted = False`, con trỏ không đổi.
3. RMSE bằng nhau: không nhận.
4. Chưa có Mô hình đang dùng: ứng viên được nhận.

Hành vi bổ sung của `ModelStore`:

1. Sau `promote(v2)`, lần `load_current()` kế tiếp trả về `v2`.
2. Gọi `load_current()` hai lần liên tiếp không có `promote` ở giữa trả về cùng đối tượng mô hình (không nạp lại từ đĩa).

Adapter: `dags/retrain_rul.py` (ba bước `spark-submit` và nhánh rẽ), ghi `model_validation` trong `jobs/validate.py`. Lần chạy bị từ chối tạo bằng tham số huấn luyện trên một mẫu rất nhỏ.

### Lát 7 — Đo và đóng gói (cả nhóm)

Chạy được khi: tám điều kiện hoàn thành trong Mục 1 của `plan.md` đều đúng.

- Chạy 10 phút ở 500 Máy ảo; ghi thông lượng của bộ phát, tốc độ xử lý của Spark, trung vị và phân vị 95 của độ trễ đầu-cuối.
- Ba chỉ số của Lệnh bảo trì từ SQL.
- `README.md`: lệnh dựng, lệnh chạy từng bước, kết quả mong đợi.
- Kịch bản demo và video dự phòng.

Lát này không có kiểm thử mới.

## 5. Phụ thuộc giữa các lát

```
Lát 0 ──┬── Lát 1 (A) ──┐
        └── Lát 2 (B) ──┴── Lát 3 ── Lát 4 ── Lát 5
                                 └──────────── Lát 6 ── Lát 7
```

- Lát 1 và 2 độc lập: chỉ dùng chung `schema.py` và `cmapss.py`. Ai xong `load_cmapss` trước thì đẩy lên ngay.
- Lát 6 chỉ cần lát 3; B có thể bắt đầu lát 6 trong lúc A làm lát 4 và 5.
- Nếu lát 5 trễ, hệ thống vẫn demo được với dữ liệu sạch.

## 6. Quy ước làm việc

- Một hành vi, một commit: kiểm thử và mã đi cùng nhau, thông điệp commit nêu hành vi.
- Không gộp nhánh khi `pytest` đỏ.
- Dọn mã (đổi tên, tách hàm) làm khi xét duyệt cuối mỗi lát, không làm giữa vòng đỏ-xanh.
- Khi một quyết định trong tài liệu này đổi (ví dụ lát 0 cho thấy phải khử trùng trong `foreachBatch`), sửa tài liệu trong cùng commit với mã.
