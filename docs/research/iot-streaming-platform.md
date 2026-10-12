# Nghiên cứu nền tảng: IoT Streaming Platform (Đề tài 4 – Smart City / Đề tài 9 – Predictive Maintenance)

- Ngày khảo sát: 2026-10-10. Mọi số phiên bản bên dưới là trạng thái tại ngày này, lấy trực tiếp từ trang chủ/registry của dự án.
- Phạm vi: luồng cảm biến IoT được **giả lập** (không có phần cứng). Hai đề tài dùng chung khoảng 80% kiến trúc; chỗ nào khác nhau được ghi rõ **[ĐT4]** / **[ĐT9]**.
- Quy ước độ tin cậy:
  - Câu có link = đã mở trang đó trong phiên khảo sát này.
  - **(suy luận)** = kết luận của người viết rút ra từ các nguồn đã dẫn, không phải câu chữ của nguồn.
  - **(ước lượng)** = con số kinh nghiệm, chưa đo, chưa có nguồn chính thức.
  - **(chưa xác minh)** = không mở được nguồn gốc; xem thêm Mục 5.

---

## 1. Kiến trúc hệ thống

### 1.1 Sơ đồ tham chiếu

```mermaid
flowchart LR
  subgraph SIM["Giả lập IoT"]
    DS[(Dataset công khai<br/>CSV/Parquet)] --> P[Producer Python<br/>replay tăng tốc + nhiễu<br/>+ thiếu + trễ + bất thường]
  end
  P -->|key = station_id / device_id<br/>>= 500 events/s| K[[Kafka topic<br/>sensor.raw]]
  K --> SS[Spark Structured Streaming<br/>parse, làm sạch, watermark<br/>tumbling / sliding window]
  SS -->|file sink, exactly-once| L[(Data lake Parquet<br/>raw + cleaned)]
  SS -->|foreachBatch + JDBC| T[(Time-series DB<br/>TimescaleDB)]
  SS -->|PipelineModel.transform<br/>+ rolling Z-score| A[[Kafka topic<br/>sensor.alerts]]
  A --> T
  L --> AF{{Airflow DAG<br/>hằng ngày}}
  AF -->|SparkSubmitOperator| B[Spark batch<br/>tổng hợp cuối ngày<br/>+ feature + nhãn]
  B --> TR[Spark MLlib<br/>huấn luyện + đánh giá]
  TR -->|PipelineModel.save| M[(Model store<br/>thư mục có version)]
  M -.->|nạp lại khi restart| SS
  B --> T
  T --> G[Grafana<br/>dashboard, heatmap, alert]
```

Luồng dữ liệu: producer đọc dataset thật và phát lại vào Kafka; một job Structured Streaming làm ba việc (ghi lake, ghi time-series DB, chấm điểm + cảnh báo); Airflow chạy batch cuối ngày và huấn luyện lại; Grafana chỉ đọc từ time-series DB.

### 1.2 Giả lập luồng IoT

**Phát lại dataset thật hay sinh tổng hợp?** Nên kết hợp: lấy dataset thật làm "hình dạng" tín hiệu, rồi nhân bản và tăng tốc để đủ tải. Lý do **(suy luận, dựa trên kích thước dataset ở Mục 2)**:

- Dataset thật quá nhỏ so với yêu cầu 500 events/s. Beijing Multi-Site có 420.768 dòng ([UCI](https://archive.ics.uci.edu/dataset/501/beijing+multi+site+air+quality+data)); nếu mỗi dòng là một event thì phát hết trong khoảng 14 phút.
- Hai cách kéo dài hợp lệ: (a) tách mỗi dòng thành một event cho mỗi đại lượng đo (PM2.5, PM10, SO2, NO2, CO, O3, TEMP, PRES, DEWP, RAIN, WSPM là 11 đại lượng, tức khoảng 4,6 triệu event); (b) nhân bản thành N trạm/thiết bị ảo, mỗi trạm cộng thêm độ lệch và nhiễu riêng, và nội suy dữ liệu theo giờ xuống tần số giây.
- Sinh tổng hợp hoàn toàn (sin + nhiễu) dễ đạt tải nhưng mô hình dự báo học được ít điều có ý nghĩa; chỉ nên dùng để load test.

**Các lỗi cần tiêm vào luồng** (để các bước xử lý có việc để làm, đúng yêu cầu đề bài):

| Lỗi tiêm | Cách tiêm ở producer | Bước xử lý tương ứng |
|---|---|---|
| Nhiễu | cộng nhiễu Gauss; thỉnh thoảng giá trị ngoài miền vật lý (âm, 9999) | lọc theo ngưỡng trong streaming |
| Thiếu điểm | bỏ ngẫu nhiên p% event; bỏ cả đoạn liên tục (trạm mất kết nối) | nội suy (xem 1.3) |
| Trễ / sai thứ tự | giữ lại một phần event rồi gửi muộn, `event_time` giữ nguyên | watermark |
| Trùng lặp | gửi lại một phần event | khử trùng theo (id, event_time) |
| Bất thường | chèn đột biến (spike), trôi dần (drift), kẹt giá trị; **ghi nhãn ra file riêng** | rolling Z-score; nhãn dùng để tính precision/recall |

`event_time` phải nằm **trong payload** (không dùng timestamp của Kafka), vì Structured Streaming tính window theo cột thời gian trong dữ liệu ([Spark – Handling Event-time and Late Data](https://spark.apache.org/docs/latest/streaming/getting-started.html)).

**Đạt >= 500 events/s.** Mức này thấp so với khả năng của Kafka; nghẽn thường nằm ở vòng lặp Python của producer **(suy luận)**. Producer mặc định đã gom lô: `linger.ms=5`, `batch.size=16384`, `acks=all`, `enable.idempotence=true` ([Kafka 4.3 producer configs](https://kafka.apache.org/43/configuration/producer-configs/)). Cần tự đo thông lượng thực tế ở producer và ở Spark (xem Giai đoạn 9).

**Thiết kế topic và partition key.**

- Key = `station_id` **[ĐT4]** hoặc `device_id` / `unit_id` **[ĐT9]**. Khi có key, producer chọn partition theo hash của key, nên mọi event của một thiết bị vào cùng một partition ([producer configs – `partitioner.class`](https://kafka.apache.org/43/configuration/producer-configs/); [Kafka design](https://kafka.apache.org/43/design/design/)). Thứ tự chỉ được đảm bảo trong một partition, nên đây là điều kiện để giữ thứ tự theo từng thiết bị.
- Không có key thì producer dùng sticky partition, đổi partition sau mỗi `batch.size` byte (cùng nguồn trên), tức mất thứ tự theo thiết bị.
- Topic tối thiểu: `sensor.raw` (đầu vào), `sensor.alerts` (đầu ra cảnh báo). 3–6 partition là đủ cho một broker **(ước lượng)**.
- Kafka chỉ đảm bảo at-least-once mặc định; idempotent producer chống trùng do gửi lại ([Kafka design – delivery semantics](https://kafka.apache.org/43/design/design/)).

### 1.3 Spark Structured Streaming: những điểm quyết định thiết kế

**Mô hình.** Luồng được coi là một bảng được nối thêm liên tục; truy vấn viết như batch và Spark chạy tăng dần ([Programming Model](https://spark.apache.org/docs/latest/streaming/getting-started.html)).

**Nguồn Kafka** ([Kafka Integration Guide](https://spark.apache.org/docs/latest/streaming/structured-streaming-kafka-integration.html)):

- Artifact: `org.apache.spark:spark-sql-kafka-0-10_2.13:<đúng phiên bản Spark>`; nạp bằng `spark-submit --packages ...`. Yêu cầu broker >= 0.10.0.
- Schema cố định: `key`, `value` (binary), `topic`, `partition`, `offset`, `timestamp`, `timestampType`. Payload phải tự parse (`from_json`).
- Tuỳ chọn hay dùng: `subscribe`, `startingOffsets` (chỉ có tác dụng khi query mới bắt đầu; khi khởi động lại luôn tiếp tục từ checkpoint), `maxOffsetsPerTrigger` (giới hạn tốc độ, cần khi replay), `failOnDataLoss`, `minPartitions`.
- Spark tự quản lý offset; nguồn Kafka **không commit offset** về Kafka. Vì vậy không theo dõi lag bằng consumer group như ứng dụng Kafka thông thường.

**Window theo event-time** ([APIs on DataFrames – Window Operations](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)):

- Tumbling: cửa sổ cố định, không chồng lấn. Sliding: `window(ts, "10 minutes", "5 minutes")`, một event thuộc nhiều cửa sổ. Session window có thêm ràng buộc (không hỗ trợ Update mode).
- Watermark: với cửa sổ kết thúc tại `T`, engine giữ state cho đến khi `max event time đã thấy − ngưỡng trễ > T`. Dữ liệu trễ ít hơn ngưỡng được đảm bảo không bị bỏ; trễ nhiều hơn thì có thể bị bỏ hoặc không.
- Điều kiện để watermark dọn được state: output mode là Append hoặc Update; `withWatermark` gọi trên đúng cột thời gian dùng trong aggregation và gọi **trước** aggregation.
- Append mode chỉ phát kết quả của một cửa sổ sau khi watermark vượt qua cuối cửa sổ, nên độ trễ đầu ra ≈ độ dài cửa sổ + ngưỡng watermark **(suy luận từ định nghĩa trên)**. Đây là đánh đổi cần nêu trong báo cáo.

**Những gì KHÔNG làm được trên streaming DataFrame** ([Unsupported Operations](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)):

- `limit`/`take`, `distinct`; sắp xếp chỉ được sau aggregation ở Complete mode.
- Nối chuỗi nhiều phép stateful không hỗ trợ ở Update và Complete mode (Append thì được). Cách vòng chính thức: tách thành nhiều query, mỗi query một phép stateful.
- **Window function kiểu SQL (`lag`, `lead`, `row_number`, `avg(...) over (partition by ... order by ...)`) không chạy trên streaming DataFrame.** Bộ kiểm tra của Spark ném `nonTimeWindowNotSupportedInStreamingError` cho mọi toán tử `Window` có đầu vào streaming ([mã nguồn `UnsupportedOperationChecker.scala`](https://github.com/apache/spark/blob/master/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/UnsupportedOperationChecker.scala)). Hướng dẫn chính thức không liệt kê mục này trong danh sách, nên dẫn mã nguồn.

Hệ quả trực tiếp cho đề bài:

| Yêu cầu đề bài | Vì sao không làm thẳng được | Cách làm khả thi |
|---|---|---|
| Nội suy điểm thiếu | Nội suy cần `lag`/`lead` theo thứ tự thời gian, không có trên stream | (1) Trong `foreachBatch` (DataFrame tĩnh), chỉ lấp được khoảng trống nằm gọn trong một micro-batch. (2) Giữ giá trị cuối theo thiết bị bằng `transformWithState` để forward-fill. (3) Nội suy ở tầng batch (job cuối ngày) hoặc lúc truy vấn bằng `time_bucket_gapfill` + `locf`/`interpolate` của TimescaleDB ([docs](https://www.tigerdata.com/docs/api/latest/hyperfunctions/gapfilling/time_bucket_gapfill)). (4) Thiếu ở mức cột thì dùng MLlib `Imputer` (mean/median/mode) đã fit sẵn ([ML features](https://spark.apache.org/docs/latest/ml-features.html)). |
| Lag feature cho hồi quy chuỗi thời gian | Cùng lý do | Thay lag theo dòng bằng **thống kê theo cửa sổ** (mean/std/min/max của 10 phút, 1 giờ, 3 giờ gần nhất), tính được giống hệt ở batch và stream. |

**`foreachBatch` là lối thoát chính** ([Using Foreach and ForeachBatch](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)): hàm nhận DataFrame của từng micro-batch và `batchId`; dùng được mọi nguồn ghi batch, ghi nhiều đích (nên `persist()` trước, `unpersist()` sau). Mặc định chỉ at-least-once; muốn exactly-once phải tự khử trùng dựa trên `batchId`. Không dùng được ở continuous mode.

**Stateful tuỳ ý.** Từ Spark 4.0, `transformWithState` thay cho `mapGroupsWithState` / `applyInPandasWithState`; có ở Scala, Java, Python (`transformWithStateInPandas` và `transformWithState` dạng Row); có ValueState, ListState, MapState, timer và TTL ([transformWithState guide](https://spark.apache.org/docs/latest/streaming/structured-streaming-transform-with-state.html)).

**Áp dụng PipelineModel đã huấn luyện lên stream.**

- `PipelineModel` là một `Transformer`: `transform()` nhận một DataFrame và trả về DataFrame có thêm cột; lưu/nạp bằng `save` / `PipelineModel.load`; tương thích ngược giữa các bản minor/patch ([ML Pipelines](https://spark.apache.org/docs/latest/ml-pipeline.html)).
- Trang ML Pipelines **không nói gì về streaming**. Việc gọi `model.transform(streamingDF)` trực tiếp không được tài liệu chính thức bảo đảm cho mọi stage **(chưa xác minh)**.
- Khuyến nghị: gọi `model.transform(batchDF)` **bên trong `foreachBatch`**, vì ở đó DataFrame là tĩnh nên chắc chắn được hỗ trợ **(suy luận)**. Thử gọi trực tiếp ở Giai đoạn 8 nếu còn thời gian.
- Nạp lại model sau khi retrain: cách đơn giản nhất là khởi động lại query (checkpoint giữ offset). Thay đổi phép chiếu/lọc giữa các lần restart được phép; thay đổi phép stateful thì không ([Recovery Semantics after Changes](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)).

**Checkpoint và exactly-once.**

- Engine ghi dải offset của từng trigger vào checkpoint + write-ahead log; với nguồn phát lại được và sink idempotent thì đạt exactly-once đầu-cuối ([Fault Tolerance Semantics](https://spark.apache.org/docs/latest/streaming/getting-started.html)).
- Bảng sink: File sink exactly-once; Kafka sink và Foreach at-least-once; ForeachBatch "tuỳ cách cài đặt" ([Output Sinks](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)).
- `checkpointLocation` phải là đường dẫn trên hệ file tương thích HDFS. Mỗi query một thư mục checkpoint riêng.
- Trigger: mặc định chạy micro-batch liên tiếp; `processingTime='N seconds'`; `availableNow=True` (xử lý hết dữ liệu hiện có rồi dừng, hợp cho backfill và test). Micro-batch đạt độ trễ tốt nhất khoảng 100 ms với exactly-once; continuous mode vẫn là thử nghiệm, at-least-once, không hỗ trợ aggregation ([Performance Tips](https://spark.apache.org/docs/latest/streaming/performance-tips.html)), nên **không dùng** cho đề tài này.

### 1.4 Tính rolling mean/std và rolling Z-score

Z-score của điểm `x`: `z = (x − mean) / std`, với mean/std lấy trên cửa sổ trượt gần nhất của cùng thiết bị. Ba cách, xếp theo độ đơn giản:

| Cách | Làm thế nào | Ưu | Nhược |
|---|---|---|---|
| **A. Sliding-window aggregation** | `withWatermark` → `groupBy(device, window(ts, W, slide)).agg(avg, stddev, count)` | Đúng nguyên văn yêu cầu "tumbling/sliding window" và "rolling mean, rolling std"; state do Spark quản lý | Ra thống kê theo cửa sổ, chưa có Z-score từng điểm. Append mode phát muộn (xem 1.3) |
| **B. Z-score trong `foreachBatch`** | Trong mỗi micro-batch: lấy thống kê cửa sổ gần nhất của từng thiết bị (đọc từ time-series DB hoặc từ kết quả cách A), join với điểm thô, tính `z` | Dùng được toàn bộ API batch; dễ debug | Thống kê trễ một nhịp; thêm một lần đọc DB mỗi batch |
| **C. `transformWithState`** | Mỗi thiết bị giữ state (bộ đệm vòng hoặc count/sum/sum-of-squares), mỗi event phát ra `z` ngay | Z-score đúng nghĩa "rolling", độ trễ thấp nhất | Nhiều code nhất; cần Spark >= 4.0; phải tự xử lý event trễ |

Khuyến nghị: **A cho feature (bắt buộc), B cho Z-score**; nâng lên C nếu còn thời gian và muốn có điểm nhấn kỹ thuật. Tránh join stream–stream giữa điểm thô và kết quả aggregation: nối chuỗi phép stateful chỉ chạy ở Append mode và cộng dồn độ trễ ([Unsupported Operations](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)).

**[ĐT9]** các feature rolling mean/std theo từng cảm biến chính là đầu vào của mô hình RUL, nên cách A là bắt buộc; **[ĐT4]** Z-score dùng để phát cảnh báo phát thải, còn feature cửa sổ dùng cho dự báo 1–3 giờ.

### 1.5 Sink: InfluxDB vs TimescaleDB vs Cassandra

Không có sink streaming dựng sẵn cho cả ba; danh sách sink chính thức chỉ gồm File, Kafka, Foreach, ForeachBatch, Console, Memory ([Output Sinks](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)). Cả ba đều phải đi qua `foreachBatch` (hoặc connector bên thứ ba).

| Tiêu chí | TimescaleDB | InfluxDB | Cassandra |
|---|---|---|---|
| Bản chất | Extension của PostgreSQL ([README](https://github.com/timescale/timescaledb)) | Time-series DB chuyên dụng; bản 3 Core viết bằng Rust/Arrow/DataFusion, lưu Parquet ([repo](https://github.com/influxdata/influxdb)) | Wide-column NoSQL phân tán |
| Bản ổn định | 2.30.2 (2026-09-29) ([release](https://github.com/timescale/timescaledb/releases/latest)) | 3.12 Core; nhánh v2 là 2.9.0 ([docs v3](https://docs.influxdata.com/influxdb3/core/), [docs v2](https://docs.influxdata.com/influxdb/v2/)) | 5.0.9 (2026-08-07) ([download](https://cassandra.apache.org/_/download.html)) |
| Ngôn ngữ truy vấn | SQL đầy đủ (join, window function) + `time_bucket`, continuous aggregate | v3: SQL và InfluxQL; v2: Flux và InfluxQL ([repo](https://github.com/influxdata/influxdb)) | CQL; phải thiết kế bảng theo truy vấn, không có join |
| Spark ghi vào | **JDBC có sẵn trong Spark**: `df.write.format("jdbc")` + jar driver PostgreSQL, tuỳ chọn `batchsize`, `numPartitions` ([JDBC data source](https://spark.apache.org/docs/latest/sql-data-sources-jdbc.html)) | Tài liệu ghi dữ liệu của InfluxDB 3 chỉ liệt kê line protocol qua HTTP (`/api/v3/write_lp`), client library (Python, Java, Go, ...), Telegraf, CLI; **không nhắc tới Spark** ([write data](https://docs.influxdata.com/influxdb3/core/write-data/)). Phải tự gọi client trong `foreachBatch` | Connector chính thức `spark-cassandra-connector` 3.5.1 chỉ ghi "tương thích Spark 1.0 đến 3.5", Scala 2.12/2.13; **không có dòng cho Spark 4.x** ([repo](https://github.com/apache/cassandra-spark-connector)). Tài liệu streaming của connector chỉ mô tả DStreams và khuyên chuyển sang Structured Streaming ([8_streaming.md](https://github.com/apache/cassandra-spark-connector/blob/trunk/doc/8_streaming.md)) |
| Grafana | Dùng datasource **PostgreSQL có sẵn**, bật công tắc TimescaleDB để có `time_bucket`; alert chỉ với kết quả dạng time series ([docs](https://grafana.com/docs/grafana/latest/datasources/postgres/)) | Datasource InfluxDB là core, hỗ trợ OSS 1.x/2.x/3.x với SQL, InfluxQL, Flux; từ Grafana 13.2 tách thành plugin độc lập ([docs](https://grafana.com/docs/grafana/latest/datasources/influxdb/)) | **Không có trong danh sách core** ([datasources](https://grafana.com/docs/grafana/latest/datasources/)); chỉ có plugin cộng đồng `hadesarchitect-cassandra-datasource` 3.3.0, có thể phải bật `ALLOW FILTERING`, alert bị hạn chế ([plugin](https://grafana.com/grafana/plugins/hadesarchitect-cassandra-datasource/)) |
| Giấy phép | Bản Apache-2 và bản Community theo Timescale License; Community miễn phí nếu không bán dạng DBaaS ([licenses](https://www.tigerdata.com/legal/licenses)) | 3 Core: MIT hoặc Apache-2 ([repo](https://github.com/influxdata/influxdb)) | Apache-2 |
| Rủi ro riêng | Một node, không phân tán (đủ cho đồ án) | Core "dành cho dữ liệu gần đây", phân tích lịch sử thuộc bản Enterprise ([get started](https://docs.influxdata.com/influxdb3/core/get-started/)); v2 và v3 khác nhau cả ngôn ngữ truy vấn lẫn API; tag Docker `latest` chuyển sang 3 Core từ 2026-09-15, phải ghim tag ([docs v2](https://docs.influxdata.com/influxdb/v2/)) | Buộc hạ xuống Spark 3.5.x; mô hình dữ liệu khó nhất; nặng RAM nhất **(ước lượng)** |

**Khuyến nghị: TimescaleDB.** Lý do: đường ghi từ Spark dùng thành phần có sẵn (JDBC), Grafana dùng datasource có sẵn, SQL đầy đủ giúp tính gap-fill/Z-score ngay trong DB khi cần, và không ép hạ phiên bản Spark. InfluxDB là lựa chọn thứ hai (phải tự viết phần ghi). Cassandra chỉ nên chọn nếu giảng viên yêu cầu thể hiện lưu trữ phân tán; khi đó phải dùng Spark 3.5.9 + Scala 2.12.

Lưu ý khi ghi JDBC trong `foreachBatch`: ghi append thuần là at-least-once, khi restart có thể trùng dòng. Cách xử lý tối thiểu: ghi vào bảng tạm rồi `INSERT ... ON CONFLICT DO NOTHING` theo khoá `(device_id, event_time)` **(suy luận)**.

**Data lake Parquet** ghi bằng file sink (exactly-once, hỗ trợ bảng phân vùng), phân vùng theo ngày. Đây là nguồn huấn luyện; time-series DB chỉ phục vụ dashboard.

**Grafana heatmap** nhận dữ liệu time series và có thể tự chia bucket ("Calculate from data") hoặc nhận dữ liệu đã chia sẵn ([heatmap](https://grafana.com/docs/grafana/latest/panels-visualizations/visualizations/heatmap/)). **[ĐT4]** heatmap trạm × thời gian cho nồng độ; **[ĐT9]** heatmap thiết bị × thời gian cho RUL hoặc mức rung.

### 1.6 Airflow

- Airflow hiện tại là **3.3.2**, yêu cầu Python >= 3.10 ([PyPI](https://pypi.org/pypi/apache-airflow/json), [Docker Compose guide](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html)).
- Provider `apache-airflow-providers-apache-spark` **6.3.2** yêu cầu `apache-airflow>=2.11.0`, `pyspark-client>=4.0.0` ([provider index](https://airflow.apache.org/docs/apache-airflow-providers-apache-spark/stable/index.html)). Có các operator `SparkSubmitOperator` (gọi script `spark-submit`, cần một Spark connection), `SparkSqlOperator`, `SparkJDBCOperator`, `PySparkOperator`, `SparkPipelinesOperator` ([operators](https://airflow.apache.org/docs/apache-airflow-providers-apache-spark/stable/operators.html)).
- Vì `SparkSubmitOperator` gọi `spark-submit`, image Airflow phải có sẵn Spark client và Java **(suy luận)**. Cách mở rộng image chính thức: Dockerfile `FROM apache/airflow:3.3.2` + `requirements.txt`; biến `_PIP_ADDITIONAL_REQUIREMENTS` chỉ để thử nhanh ([Docker Compose guide](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html)).
- Dag khai báo `schedule` bằng cron hoặc preset như `@daily`; phụ thuộc giữa task viết bằng `>>`; rẽ nhánh bằng `@task.branch` ([Dags](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html)).

**Hình dạng DAG retrain (đề xuất):**

```
daily_aggregate  >>  build_features_and_labels  >>  train_model  >>  evaluate
evaluate  >>  branch( tốt hơn model hiện tại ? )  >>  promote_model  >>  restart_scoring_query
                                                  └>  keep_current_model
```

- `daily_aggregate`: Spark batch đọc Parquet của ngày hôm trước, tổng hợp, ghi bảng tổng hợp vào time-series DB.
- `build_features_and_labels`: dùng **cùng một hàm tính feature** với job streaming để tránh lệch train/serve **(suy luận)**. Ở batch, `lag`/`lead` dùng được bình thường nên nhãn "giá trị sau h giờ" hoặc RUL tạo ở đây.
- `train_model`: chia tập theo **thời gian** (ĐT4) hoặc theo **thiết bị/unit** (ĐT9), không chia ngẫu nhiên.
- `promote_model`: ghi `PipelineModel` vào thư mục có version, cập nhật con trỏ "current".

Airflow chỉ điều phối job batch; query streaming chạy liên tục, không nằm trong DAG.

### 1.7 Định vị Lambda và Kappa

- Lambda (Marz, 2011): batch layer tính lại trên toàn bộ dữ liệu bất biến, realtime layer bù phần gần nhất, và "batch layer liên tục ghi đè realtime layer" ([How to beat the CAP theorem](http://nathanmarz.com/blog/how-to-beat-the-cap-theorem.html)).
- Kappa (Kreps, 2014): bỏ batch layer, xử lý lại bằng cách phát lại log qua cùng một engine streaming. Bài gốc trên O'Reilly trả về HTTP 403 nên **(chưa xác minh trực tiếp)**; có thể dẫn qua Lin (2017), bài [P11] ở Mục 3.
- Thiết kế của đề bài **nghiêng về Lambda**: có tầng tốc độ (Structured Streaming → time-series DB) và tầng batch (Parquet → Airflow → tổng hợp cuối ngày + retrain).
- Điểm khác Lambda cổ điển: cả hai tầng cùng dùng DataFrame API của Spark, nên logic biến đổi viết một lần và dùng lại, giảm đúng nhược điểm "hai codebase" mà phe Kappa phê phán **(suy luận; ý tưởng API thống nhất là chủ đề của bài Structured Streaming, [P4])**.
- Cách viết gọn trong báo cáo: "Lambda về mặt triển khai (hai đường dữ liệu), Kappa về mặt mã nguồn (một bộ biến đổi), batch chỉ còn lại cho việc huấn luyện mô hình".

### 1.8 Triển khai một máy (Docker Compose, Windows 11)

Kiểm tra trên máy của sinh viên trong phiên này: Docker 29.6.1 có sẵn, RAM khoảng 16 GB, **không có Java** và lệnh `python` chưa trỏ tới bản cài thật. Vì vậy chạy toàn bộ trong container, không cài Spark trực tiếp lên Windows.

| Thành phần | Image | Phiên bản đề xuất | RAM |
|---|---|---|---|
| Kafka | `apache/kafka` (KRaft combined mode, không cần ZooKeeper) ([Docker Hub](https://hub.docker.com/r/apache/kafka)) | 4.2.2 hoặc 4.3.1 ([downloads](https://kafka.apache.org/community/downloads/)) | khoảng 1 GB **(ước lượng)** |
| Spark | `apache/spark`, tag dạng `4.1.3-scala2.13-java17-python3-ubuntu` ([tags](https://hub.docker.com/r/apache/spark/tags)) | 4.1.3 (bản vá mới nhất của nhánh 4.1) hoặc 4.2.0 (mới nhất, 2026-07-14) ([downloads](https://spark.apache.org/downloads.html)) | 3–4 GB **(ước lượng)** |
| TimescaleDB | `timescale/timescaledb-ha:pg18` ([README](https://github.com/timescale/timescaledb)) | 2.30.x | khoảng 1 GB **(ước lượng)** |
| Grafana | `grafana/grafana` (OSS) hoặc `grafana/grafana-enterprise` (mặc định, miễn phí), cổng 3000 ([docs](https://grafana.com/docs/grafana/latest/setup-grafana/installation/docker/)) | 13.2.3 (2026-09-29) ([release](https://github.com/grafana/grafana/releases/latest)) | khoảng 0,3 GB **(ước lượng)** |
| Airflow | `apache/airflow:3.3.2`; compose chính thức gồm scheduler, dag-processor, api-server, worker, triggerer, PostgreSQL, Redis với CeleryExecutor | 3.3.2 | **tối thiểu 4 GB** theo tài liệu ([Docker Compose guide](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html)) |

Tổng khoảng 10 GB trên máy 16 GB **(ước lượng)**: chạy được nhưng sát. Airflow là phần nặng nhất; nếu thiếu RAM thì chỉ bật Airflow khi cần chạy DAG, hoặc bỏ worker/Redis bằng executor cục bộ (chưa kiểm tra cấu hình này trong tài liệu Airflow 3). Compose chính thức của Airflow không dành cho production (cùng nguồn), chấp nhận được cho đồ án.

**Ràng buộc tương thích phiên bản (đã kiểm tra):**

| Ràng buộc | Nguồn |
|---|---|
| Spark 4.x build sẵn với **Scala 2.13**; Scala 2.12 đã bị bỏ. Spark 3.x mặc định Scala 2.12 | [downloads](https://spark.apache.org/downloads.html) |
| Spark 4.2.0 chạy trên **Java 17/21/25**, **Python 3.10+** | [docs 4.2.0](https://spark.apache.org/docs/latest/) |
| Tag Docker của Spark 4.1.3 và 4.0.4 có bản java17 và java21; Spark 3.5.9 có java11 và java17 | [tags](https://hub.docker.com/r/apache/spark/tags) |
| Connector Kafka: `spark-sql-kafka-0-10_2.13`, **version phải trùng version Spark**; hậu tố Scala phải trùng | [Kafka Integration Guide](https://spark.apache.org/docs/latest/streaming/structured-streaming-kafka-integration.html) |
| Broker Kafka >= 0.10.0 là đủ cho connector; Kafka 4.x server cần Java 17+, client Java 11+ (bảng của bản 4.0.0); Kafka 4.x chỉ còn bản Scala 2.13 | [compatibility](https://kafka.apache.org/43/getting-started/compatibility/), [downloads](https://kafka.apache.org/community/downloads/) |
| `pyspark` trên PyPI: 4.2.0, Python >= 3.10. Phiên bản `pyspark` ở phía client (Airflow) nên trùng với cluster **(suy luận)** | [PyPI](https://pypi.org/project/pyspark/) |
| Airflow Spark provider 6.3.2 cần `pyspark-client>=4.0.0`, tức ăn khớp với Spark 4.x | [provider index](https://airflow.apache.org/docs/apache-airflow-providers-apache-spark/stable/index.html) |
| Nếu chọn Cassandra: connector 3.5.1 chỉ tới Spark 3.5, kéo theo Spark 3.5.9 + Scala 2.12 | [repo](https://github.com/apache/cassandra-spark-connector) |
| Model MLlib lưu ở bản này nạp được ở bản minor/patch sau; khác major thì chỉ "best-effort" | [ML Pipelines](https://spark.apache.org/docs/latest/ml-pipeline.html) |

**Bộ phiên bản đề xuất:** Spark 4.1.3 (Scala 2.13, Java 17, Python 3) + `spark-sql-kafka-0-10_2.13:4.1.3` + Kafka 4.2.x + TimescaleDB 2.30 (PG18) + Grafana 13.2 + Airflow 3.3.2. Chọn 4.1.3 thay vì 4.2.0 vì là bản vá của một nhánh đã ra lâu hơn; 4.2.0 cũng hợp lệ. Ghim tag cụ thể, không dùng `latest`.

**Thuật toán MLlib theo đề bài** ([Classification and regression](https://spark.apache.org/docs/latest/ml-classification-regression.html)): `LinearRegression`, `RandomForestRegressor`, `GBTRegressor` đều dùng cột `features` (Vector), `label`, sinh cột `prediction`. Ngoài yêu cầu đề bài, MLlib còn có `AFTSurvivalRegression` (hồi quy sống sót cho dữ liệu bị kiểm duyệt), có thể dùng làm phần mở rộng cho **[ĐT9]**.

---

## 2. Bộ dữ liệu công khai dùng để giả lập

### 2.1 Đề tài 4

| Dataset | Chủ sở hữu / link gốc | Kích thước | Trường | Giấy phép | Đánh giá |
|---|---|---|---|---|---|
| **Beijing Multi-Site Air Quality** | UCI, DOI [10.24432/C5RK5G](https://archive.ics.uci.edu/dataset/501/beijing+multi+site+air+quality+data); tác giả Song Chen | 420.768 dòng; 12 trạm; theo giờ; 2013-03-01 đến 2017-02-28 | PM2.5, PM10, SO2, NO2, CO, O3, TEMP, PRES, DEWP, RAIN, wd, WSPM, station; thiếu ghi `NA` | CC BY 4.0 | **Phù hợp nhất.** Nhiều trạm (làm key Kafka), có sẵn giá trị thiếu, đủ biến khí tượng. Không có CO2 và độ ẩm trực tiếp (có điểm sương DEWP) |
| Beijing PM2.5 | UCI, DOI [10.24432/C5JS49](https://archive.ics.uci.edu/dataset/381/beijing+pm2+5+data) | 43.824 dòng; 1 điểm đo; theo giờ; 2010–2014 | pm2.5, DEWP, TEMP, PRES, cbwd và một số biến khác (trang chỉ hiển thị 10/13 biến) | CC BY 4.0 | Quá nhỏ, một trạm. Chỉ hợp làm thử nghiệm nhanh |
| OpenAQ | [docs.openaq.org](https://docs.openaq.org/); kho S3 `openaq-data-archive` ([mô tả](https://docs.openaq.org/aws/about)) | Toàn cầu; file `csv.gz` phân vùng `locationid=/year=/month=` | Đo theo vị trí và thông số | Trang tài liệu không ghi giấy phép dữ liệu, cần đọc Terms of use | Tốt nếu muốn dữ liệu Việt Nam/nhiều thành phố. API v3 cần API key ([api-key](https://docs.openaq.org/using-the-api/api-key)); dùng kho S3 thì không phụ thuộc rate limit |
| EPA AQS (AirData) | US EPA, [file dựng sẵn](https://aqs.epa.gov/aqsweb/airdata/download_files.html) | File theo năm 1980–2026; ví dụ PM2.5 FRM/FEM daily 2025: 758.834 dòng (8,4 MB nén); cập nhật 2 lần/năm | CSV có header; khí tiêu chuẩn, bụi, khí tượng | Trang không ghi giấy phép | Rất lớn, sạch. Có bảng theo giờ nhưng phần đó của trang chưa đọc được trong phiên này |
| METR-LA / PEMS-BAY | Repo [liyaguang/DCRNN](https://github.com/liyaguang/DCRNN) (MIT cho mã nguồn); file `metr-la.h5`, `pems-bay.h5` trên Google Drive/Baidu | Bước 5 phút; số cảm biến và khoảng thời gian không ghi trong README | Tốc độ theo cảm biến, dạng bảng rộng trong HDF5 | Giấy phép **dữ liệu** không nêu | Chuẩn so sánh phổ biến cho dự báo giao thông. Phải chuyển từ bảng rộng sang dạng dài trước khi phát lại |
| Caltrans PeMS | Caltrans, `pems.dot.ca.gov` | Không xác minh được | Lưu lượng, tốc độ, độ chiếm dụng | Không xác minh được | **Trang không truy cập được trong phiên này** (từ chối kết nối). Mô tả hệ thống có trong bài [P23] |

### 2.2 Đề tài 9

| Dataset | Chủ sở hữu / link gốc | Kích thước | Trường | Giấy phép | Đánh giá |
|---|---|---|---|---|---|
| **NASA C-MAPSS Turbofan** | NASA PCoE, [Prognostics Data Repository](https://www.nasa.gov/intelligent-systems-division/discovery-and-systems-health/pcoe/pcoe-data-set-repository/), mục 6; [zip](https://phm-datasets.s3.amazonaws.com/NASA/6.+Turbofan+Engine+Degradation+Simulation+Data+Set.zip) | "Bốn tập mô phỏng với các tổ hợp điều kiện vận hành và kiểu hỏng khác nhau"; số dòng/số cảm biến chưa kiểm tra (nằm trong README của file zip) | Chuỗi run-to-failure theo từng động cơ | Không có giấy phép chính thức; "người dùng tự chịu rủi ro"; yêu cầu ghi nguồn | **Phù hợp nhất cho RUL**: có sẵn nhãn tuổi thọ, là chuẩn so sánh của hầu hết bài RUL. Dữ liệu theo "chu kỳ bay", phải tự gán timestamp khi phát lại |
| NASA Turbofan-2 (N-CMAPSS) | Cùng trang, mục 17 | Chưa kiểm tra | – | Như trên | Lớn hơn, sát thực tế hơn; dùng nếu cần thêm khối lượng |
| IMS Bearing | IMS, University of Cincinnati, qua NASA PCoE mục 4; [zip](https://phm-datasets.s3.amazonaws.com/NASA/4.+Bearings.zip) | Chưa kiểm tra | Tín hiệu rung của ổ bi chạy đến hỏng | Như trên | Rung tần số cao, hợp với rolling std/RMS. Phải tự định nghĩa nhãn RUL |
| FEMTO / PRONOSTIA Bearing | FEMTO-ST, qua NASA PCoE mục 10 | Chưa kiểm tra | Thử nghiệm lão hoá gia tốc ổ bi | Như trên | Phương án thay thế IMS |
| **MetroPT-3** | UCI, DOI [10.24432/C5VW3R](https://archive.ics.uci.edu/dataset/791/metropt+3+dataset) | 1.516.948 dòng; 15 feature (7 analog, 8 digital); 2020-02 đến 2020-08 | Áp suất (TP2, TP3, H1, DV, Reservoirs), dòng motor, nhiệt độ dầu, tín hiệu số | CC BY 4.0 | **Sát đề bài nhất về loại cảm biến** (áp suất, nhiệt, dòng motor), dữ liệu thật, đủ lớn. Không có nhãn theo dòng; chỉ có 4 sự cố rò khí trong báo cáo hỏng hóc. Trang UCI tự mâu thuẫn về tần số (1 Hz và 0,1 Hz) |
| AI4I 2020 | UCI, DOI [10.24432/C5HS5C](https://archive.ics.uci.edu/dataset/601/ai4i+2020+predictive+maintenance+dataset) | 10.000 dòng | Nhiệt độ khí/quy trình, tốc độ quay, mô-men, độ mòn dao, cờ hỏng | CC BY 4.0 | Tổng hợp, quá nhỏ, không phải chuỗi run-to-failure. **Không hợp cho RUL**; chỉ dùng cho phân loại hỏng/không hỏng |
| Microsoft Azure Predictive Maintenance | Repo [microsoft/AMLWorkshop – Data](https://github.com/microsoft/AMLWorkshop/tree/master/Data) (đã lưu trữ, chỉ đọc từ 2023-11-16) | Chưa kiểm tra | `telemetry.csv`, `errors.csv`, `failures.csv`, `machines.csv` và các file feature | Trang không ghi giấy phép | Có telemetry + lịch sử lỗi + hỏng hóc theo máy, hợp để tạo nhãn "hỏng trong N giờ tới". File `maint` hay được nhắc trên Kaggle không thấy trong thư mục này; bản Kaggle không đọc được nội dung |

**Gợi ý chọn:** **[ĐT4]** Beijing Multi-Site (12 trạm thật, nhân bản thành trạm ảo). **[ĐT9]** C-MAPSS cho mô hình RUL (có nhãn chuẩn, so sánh được với tài liệu), kèm MetroPT-3 nếu muốn luồng cảm biến thật để trình diễn phát hiện bất thường.

---

## 3. Các bài nghiên cứu liên quan

Mức độ xác minh của từng bài:

- **[N]** đã đọc tóm tắt hoặc nội dung trên trang của bài; phần tóm tắt dựa trên đó.
- **[M]** chỉ xác minh **thông tin thư mục** (tên bài, tác giả, năm, nơi đăng, DOI) qua bản ghi Crossref của DOI. Phần tóm tắt là hiểu biết chung của người viết, **cần đọc lại bài trước khi trích dẫn**.

### (e) Bài nền tảng về hệ thống

| # | Trích dẫn | Tóm tắt | Liên hệ với đề tài |
|---|---|---|---|
| P1 [N] | Kreps, J., Narkhede, N., Rao, J. (2011). *Kafka: a Distributed Messaging System for Log Processing*. NetDB'11, Athens. [PDF](https://www.microsoft.com/en-us/research/wp-content/uploads/2017/09/Kafka.pdf) (không có DOI) | Giới thiệu Kafka: hệ nhắn tin phân tán cho log khối lượng lớn, độ trễ thấp, phục vụ cả tiêu thụ online và offline | Lý do chọn Kafka làm tầng ingest và cơ sở cho thiết kế partition |
| P2 [N] | Zaharia, M. et al. (2012). *Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing*. NSDI '12, tr. 15–28. [USENIX](https://www.usenix.org/conference/nsdi12/technical-sessions/presentation/zaharia) | RDD: trừu tượng bộ nhớ chịu lỗi cho tính toán lặp và tương tác; hiện thực trong Spark | Nền của Spark; giải thích vì sao huấn luyện lặp trên MLlib hiệu quả |
| P3 [M] | Zaharia, M., Das, T., Li, H., Hunter, T., Shenker, S., Stoica, I. (2013). *Discretized Streams: Fault-Tolerant Streaming Computation at Scale*. SOSP '13, tr. 423–438. DOI [10.1145/2517349.2522737](https://doi.org/10.1145/2517349.2522737) | Mô hình micro-batch (DStream) cho xử lý luồng chịu lỗi | Nguồn gốc mô hình micro-batch mà đề tài dùng; đề tài dùng Structured Streaming chứ không dùng DStream |
| P4 [M] | Armbrust, M. et al. (2018). *Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark*. SIGMOD '18, tr. 601–613. DOI [10.1145/3183713.3190664](https://doi.org/10.1145/3183713.3190664) | API khai báo, truy vấn tăng dần, event-time, watermark, exactly-once | Bài phải trích cho tầng xử lý luồng và cho lập luận "một API cho batch và stream" ở 1.7 |
| P5 [N] | Meng, X. et al. (2016). *MLlib: Machine Learning in Apache Spark*. JMLR 17(34), 1–7. [JMLR](https://jmlr.org/papers/v17/15-237.html) | Thư viện học máy phân tán của Spark, API pipeline | Cơ sở cho tầng huấn luyện phân tán |
| P6 [M] | Akidau, T. et al. (2015). *The Dataflow Model: A Practical Approach to Balancing Correctness, Latency, and Cost in Massive-Scale, Unbounded, Out-of-Order Data Processing*. PVLDB 8(12), 1792–1803. DOI [10.14778/2824032.2824076](https://doi.org/10.14778/2824032.2824076) | Khung khái niệm event-time, window, watermark, trigger cho dữ liệu vô hạn và sai thứ tự | Từ vựng chuẩn để giải thích watermark và dữ liệu trễ |
| P7 [N] | Marz, N. (2011). *How to beat the CAP theorem*. [Blog](http://nathanmarz.com/blog/how-to-beat-the-cap-theorem.html) (bài blog, không phải bài báo) | Nguồn gốc ý tưởng batch layer + realtime layer (về sau gọi là Lambda) | Trích làm nguồn gốc Lambda ở 1.7 |

### (a) Kiến trúc big data / streaming cho IoT và smart city

| # | Trích dẫn | Tóm tắt | Liên hệ với đề tài |
|---|---|---|---|
| P8 [M] | Kiran, M., Murphy, P., Monga, I., Dugan, J., Baveja, S. S. (2015). *Lambda architecture for cost-effective batch and speed big data processing*. IEEE Big Data 2015, tr. 2785–2792. DOI [10.1109/BigData.2015.7364082](https://doi.org/10.1109/BigData.2015.7364082) | Hiện thực Lambda trên hạ tầng đám mây cho dữ liệu đo lường mạng | Ví dụ Lambda có số liệu; đề tài khác ở chỗ dùng một engine cho cả hai tầng |
| P9 [M] | Cheng, B., Longo, S., Cirillo, F., Bauer, M., Kovacs, E. (2015). *Building a Big Data Platform for Smart Cities: Experience and Lessons from Santander*. IEEE BigData Congress 2015, tr. 592–599. DOI [10.1109/BigDataCongress.2015.91](https://doi.org/10.1109/BigDataCongress.2015.91) | Kinh nghiệm dựng nền tảng dữ liệu lớn cho thành phố Santander | Tham chiếu kiến trúc smart city thực tế cho **[ĐT4]** |
| P10 [M] | Puiu, D. et al. (2016). *CityPulse: Large Scale Data Analytics Framework for Smart Cities*. IEEE Access 4, 1086–1108. DOI [10.1109/ACCESS.2016.2541999](https://doi.org/10.1109/ACCESS.2016.2541999) | Khung phân tích luồng dữ liệu IoT đô thị quy mô lớn | So sánh phạm vi: CityPulse thiên về ngữ nghĩa và tích hợp, đề tài thiên về pipeline dự báo |
| P11 [M] | Lin, J. (2017). *The Lambda and the Kappa*. IEEE Internet Computing 21(5), 60–66. DOI [10.1109/MIC.2017.3481351](https://doi.org/10.1109/MIC.2017.3481351) | So sánh hai kiến trúc Lambda và Kappa | Nguồn học thuật để dẫn cho phần Lambda/Kappa, thay cho bài blog của Kreps |
| P12 [M] | Chintapalli, S. et al. (2016). *Benchmarking Streaming Computation Engines: Storm, Flink and Spark Streaming*. IPDPSW 2016, tr. 1789–1792. DOI [10.1109/IPDPSW.2016.138](https://doi.org/10.1109/IPDPSW.2016.138) | Benchmark của Yahoo so sánh ba engine | Mượn cách đo thông lượng và độ trễ |
| P13 [N] | Karimov, J. et al. (2018). *Benchmarking Distributed Stream Data Processing Systems*. ICDE 2018, tr. 1507–1518. DOI [10.1109/ICDE.2018.00169](https://doi.org/10.1109/ICDE.2018.00169); [arXiv:1802.08496](https://arxiv.org/abs/1802.08496) | Định nghĩa độ trễ và thông lượng cho toán tử stateful; tách bộ sinh tải khỏi hệ thống được đo; khái niệm "thông lượng bền vững" | Dùng trực tiếp cho thiết kế load test >= 500 events/s (Giai đoạn 9) |

### (b) Dự báo chất lượng không khí / giao thông

| # | Trích dẫn | Tóm tắt | Liên hệ với đề tài |
|---|---|---|---|
| P14 [M] | Zhang, S., Guo, B., Dong, A., He, J., Xu, Z., Chen, S. X. (2017). *Cautionary tales on air-quality improvement in Beijing*. Proc. R. Soc. A 473(2205), 20170457. DOI [10.1098/rspa.2017.0457](https://doi.org/10.1098/rspa.2017.0457) | Bài giới thiệu dataset Beijing Multi-Site | Phải trích khi dùng dataset này |
| P15 [M] | Liang, X. et al. (2015). *Assessing Beijing's PM2.5 pollution: severity, weather impact, APEC and winter heating*. Proc. R. Soc. A 471(2182), 20150257. DOI [10.1098/rspa.2015.0257](https://doi.org/10.1098/rspa.2015.0257) | Bài giới thiệu dataset Beijing PM2.5; phân tích ảnh hưởng thời tiết | Gợi ý chọn biến khí tượng làm feature |
| P16 [M] | Zheng, Y. et al. (2015). *Forecasting Fine-Grained Air Quality Based on Big Data*. KDD '15, tr. 2267–2276. DOI [10.1145/2783258.2788573](https://doi.org/10.1145/2783258.2788573) | Dự báo chất lượng không khí theo trạm từ dữ liệu khí tượng và trạm lân cận | Gợi ý feature không gian (trạm lân cận); đề tài chỉ cần mô hình đơn giản hơn |
| P17 [N] | Shih, D.-H., To, T. H., Nguyen, L. S. P., Wu, T.-W., You, W.-T. (2021). *Design of a Spark Big Data Framework for PM2.5 Air Pollution Forecasting*. IJERPH 18(13), 7087. DOI [10.3390/ijerph18137087](https://doi.org/10.3390/ijerph18137087) | Khung Spark + MLlib, ensemble Linear Regression / Random Forest / GBDT, dự báo PM2.5 trước 30–180 phút từ cảm biến LASS (5 phút/lần) | **Gần đề tài 4 nhất** (cùng thuật toán, cùng tầm dự báo). Bài chạy Spark local mode, thu dữ liệu bằng timer, **không có Kafka và không dùng Spark Streaming**. Lưu ý: tóm tắt ghi R² tới 0,96 nhưng bảng kết quả tập test cho R² 0,75 ở tầm 30 phút |
| P18 [M] | Asgari, M., Farnaghi, M., Ghaemi, Z. (2017). *Predictive mapping of urban air pollution using Apache Spark on a Hadoop cluster*. ICCBDC 2017, tr. 89–93. DOI [10.1145/3141128.3141131](https://doi.org/10.1145/3141128.3141131) | Dự báo ô nhiễm đô thị bằng Spark trên cụm Hadoop | Ví dụ huấn luyện phân tán cho ô nhiễm không khí; xử lý batch |
| P19 [M] | Ayyalasomayajula, H., Gabriel, E., Lindner, P., Price, D. (2016). *Air Quality Simulations Using Big Data Programming Models*. IEEE BigDataService 2016, tr. 182–184. DOI [10.1109/BigDataService.2016.26](https://doi.org/10.1109/BigDataService.2016.26) | So sánh các mô hình lập trình dữ liệu lớn cho bài toán chất lượng không khí | Tham khảo về lựa chọn framework |
| P20 [M] | Lv, Y., Duan, Y., Kang, W., Li, Z., Wang, F.-Y. *Traffic Flow Prediction With Big Data: A Deep Learning Approach*. IEEE Trans. Intelligent Transportation Systems. DOI [10.1109/TITS.2014.2345663](https://doi.org/10.1109/TITS.2014.2345663) (Crossref ghi 2014; số tập/số kỳ không có trong bản ghi) | Stacked autoencoder dự báo lưu lượng giao thông | Mốc so sánh deep learning nếu chọn hướng giao thông |
| P21 [N] | Li, Y., Yu, R., Shahabi, C., Liu, Y. (2018). *Diffusion Convolutional Recurrent Neural Network: Data-Driven Traffic Forecasting*. ICLR 2018. [arXiv:1707.01926](https://arxiv.org/abs/1707.01926) | Mô hình hoá giao thông như quá trình khuếch tán trên đồ thị có hướng; nguồn của METR-LA và PEMS-BAY | Trích khi dùng METR-LA; kết quả của bài là mốc trên, không phải mục tiêu của đề tài |
| P22 [N] | Yu, B., Yin, H., Zhu, Z. (2018). *Spatio-Temporal Graph Convolutional Networks: A Deep Learning Framework for Traffic Forecasting*. IJCAI 2018. [arXiv:1709.04875](https://arxiv.org/abs/1709.04875) | Mạng tích chập đồ thị không-thời gian, huấn luyện nhanh hơn mô hình hồi quy | Như trên |
| P23 [M] | Chen, C., Petty, K., Skabardonis, A., Varaiya, P., Jia, Z. (2001). *Freeway Performance Measurement System: Mining Loop Detector Data*. Transportation Research Record 1748(1), 96–102. DOI [10.3141/1748-12](https://doi.org/10.3141/1748-12) | Mô tả hệ thống PeMS | Trích khi dùng dữ liệu PeMS |

### (c) Predictive maintenance / ước lượng RUL

| # | Trích dẫn | Tóm tắt | Liên hệ với đề tài |
|---|---|---|---|
| P24 [M] | Saxena, A., Goebel, K., Simon, D., Eklund, N. (2008). *Damage propagation modeling for aircraft engine run-to-failure simulation*. PHM 2008, tr. 1–9. DOI [10.1109/PHM.2008.4711414](https://doi.org/10.1109/PHM.2008.4711414) | Bài gốc của C-MAPSS: cách mô phỏng suy giảm động cơ và cách chấm điểm | Phải trích khi dùng C-MAPSS |
| P25 [M] | Zheng, S., Ristovski, K., Farahat, A., Gupta, C. (2017). *Long Short-Term Memory Network for Remaining Useful Life estimation*. ICPHM 2017, tr. 88–95. DOI [10.1109/ICPHM.2017.7998311](https://doi.org/10.1109/ICPHM.2017.7998311) | LSTM ước lượng RUL | Mốc so sánh deep learning; đề tài dùng GBT/RF theo yêu cầu |
| P26 [M] | Li, X., Ding, Q., Sun, J.-Q. (2018). *Remaining useful life estimation in prognostics using deep convolution neural networks*. Reliability Engineering & System Safety 172, 1–11. DOI [10.1016/j.ress.2017.11.021](https://doi.org/10.1016/j.ress.2017.11.021) | CNN sâu ước lượng RUL | Mốc so sánh; tham khảo cách tiền xử lý và cửa sổ thời gian |
| P27 [M] | Carvalho, T. P. et al. (2019). *A systematic literature review of machine learning methods applied to predictive maintenance*. Computers & Industrial Engineering 137, 106024. DOI [10.1016/j.cie.2019.106024](https://doi.org/10.1016/j.cie.2019.106024) | Tổng quan có hệ thống về học máy cho bảo trì dự đoán | Nguồn cho phần tổng quan và lý do chọn Random Forest |
| P28 [N] | Canizo, M., Onieva, E., Conde, A., Charramendieta, S., Trujillo, S. (2017). *Real-time predictive maintenance for wind turbines using Big Data frameworks*. ICPHM 2017. DOI [10.1109/ICPHM.2017.7998308](https://doi.org/10.1109/ICPHM.2017.7998308); [arXiv:1709.07250](https://arxiv.org/abs/1709.07250) | Ba mô-đun (sinh mô hình, giám sát, dashboard) trên Spark + Kafka + Mesos + HDFS; Random Forest cho từng tua-bin; dự đoán mỗi 10 phút cho 1 giờ tới | **Gần đề tài 9 nhất về kiến trúc.** Khác: bài dự đoán hỏng (phân loại), không ước lượng RUL; không có Airflow |
| P29 [N] | Teixeira, M. et al. (2024). *Framework for real-time predictive maintenance supported by big data technologies*. WorldCIST 2024, LNNS vol. 985, tr. 13–22, Springer. DOI [10.1007/978-3-031-60215-3_2](https://doi.org/10.1007/978-3-031-60215-3_2) | Kafka + Spark + Cassandra, thử trên dataset turbofan của NASA | Cùng stack và cùng dataset với **[ĐT9]**; đề tài thêm Airflow retrain và đo tải |
| P30 [N] | Khattach, O., Moussaoui, O., Hassine, M. (2025). *End-to-End Architecture for Real-Time IoT Analytics and Predictive Maintenance Using Stream Processing and ML Pipelines*. Sensors 25(9), 2945. DOI [10.3390/s25092945](https://doi.org/10.3390/s25092945) | Kiến trúc đầu-cuối: Kafka ingest, Spark ETL batch + stream, pipeline ML mô-đun, giám sát, API | Bài gần đây nhất cùng hướng. Tóm tắt không nêu dataset hay số đo; chưa đọc được toàn văn |
| P31 [M] | Matzka, S. (2020). *Explainable Artificial Intelligence for Predictive Maintenance Applications*. AI4I 2020, tr. 69–74. DOI [10.1109/AI4I49448.2020.00023](https://doi.org/10.1109/AI4I49448.2020.00023) | Bài giới thiệu dataset AI4I 2020 | Trích nếu dùng AI4I |
| P32 [M] | Davari, N., Veloso, B., Ribeiro, R. P., Pereira, P. M., Gama, J. (2021). *Predictive maintenance based on anomaly detection using deep learning for air production unit in the railway industry*. DSAA 2021, tr. 1–10. DOI [10.1109/DSAA53316.2021.9564181](https://doi.org/10.1109/DSAA53316.2021.9564181) | Phát hiện bất thường trên dữ liệu máy nén khí tàu metro | Trích khi dùng MetroPT; mốc so sánh cho phát hiện bất thường |
| P33 [M] | Veloso, B., Ribeiro, R. P., Gama, J., Pereira, P. M. (2022). *The MetroPT dataset for predictive maintenance*. Scientific Data 9, 764. DOI [10.1038/s41597-022-01877-3](https://doi.org/10.1038/s41597-022-01877-3) | Bài mô tả dữ liệu MetroPT | Trích khi dùng MetroPT |

### (d) Phát hiện bất thường trên luồng cảm biến

| # | Trích dẫn | Tóm tắt | Liên hệ với đề tài |
|---|---|---|---|
| P34 [M] | Chandola, V., Banerjee, A., Kumar, V. (2009). *Anomaly detection: A survey*. ACM Computing Surveys 41(3), 1–58. DOI [10.1145/1541880.1541882](https://doi.org/10.1145/1541880.1541882) | Tổng quan kinh điển; phân loại bất thường điểm, ngữ cảnh, tập thể | Khung phân loại để đặt rolling Z-score vào đúng chỗ (phương pháp thống kê cho bất thường điểm) |
| P35 [M] | Liu, F. T., Ting, K. M., Zhou, Z.-H. (2008). *Isolation Forest*. ICDM 2008, tr. 413–422. DOI [10.1109/ICDM.2008.17](https://doi.org/10.1109/ICDM.2008.17) | Phát hiện bất thường bằng cách cô lập điểm trong cây ngẫu nhiên | Baseline đa biến để so với Z-score đơn biến (tuỳ chọn) |
| P36 [N] | Lavin, A., Ahmad, S. (2015). *Evaluating Real-time Anomaly Detection Algorithms – the Numenta Anomaly Benchmark*. IEEE ICMLA 2015. DOI [10.1109/ICMLA.2015.141](https://doi.org/10.1109/ICMLA.2015.141); [arXiv:1510.03336](https://arxiv.org/abs/1510.03336) | Benchmark và cách chấm điểm cho phát hiện bất thường trên luồng: thưởng phát hiện sớm, phạt báo động giả | Mượn cách đánh giá: đo cả độ trễ phát hiện, không chỉ precision/recall |
| P37 [M] | Ahmad, S., Lavin, A., Purdy, S., Agha, Z. (2017). *Unsupervised real-time anomaly detection for streaming data*. Neurocomputing 262, 134–147. DOI [10.1016/j.neucom.2017.04.070](https://doi.org/10.1016/j.neucom.2017.04.070) | Phát hiện bất thường không giám sát, học liên tục trên luồng | Nêu yêu cầu của một bộ phát hiện "thời gian thực" để đối chiếu |
| P38 [N] | Guha, S., Mishra, N., Roy, G., Schrijvers, O. (2016). *Robust Random Cut Forest Based Anomaly Detection on Streams*. ICML 2016, PMLR 48, tr. 2712–2721. [PMLR](https://proceedings.mlr.press/v48/guha16.html) | Random cut forest làm bản tóm lược luồng, cập nhật được khi luồng thay đổi | Hướng nâng cấp sau Z-score; không bắt buộc |

**Tổng: 37 bài báo học thuật (P1–P6, P8–P38) + 1 bài blog gốc (P7)**. Trong đó 13 mục ở mức [N] (P1, P2, P5, P7, P13, P17, P21, P22, P28, P29, P30, P36, P38), còn lại ở mức [M].

### Khoảng trống / điểm đề tài có thể đóng góp

Trong các bài đã đọc nội dung, những bài gần đề tài nhất đều thiếu ít nhất một mảnh của pipeline. Shih et al. [P17] dùng đúng bộ thuật toán và tầm dự báo của đề tài 4 nhưng chạy Spark local mode, không có Kafka hay xử lý luồng. Canizo et al. [P28] và Teixeira et al. [P29] có Kafka + Spark nhưng phần tóm tắt không nhắc tới điều phối huấn luyện lại định kỳ. Từ đó, đề tài có thể đóng góp ở bốn điểm, đều ở mức kỹ thuật hệ thống chứ không phải mô hình mới:

1. Một pipeline **khép kín và tái lập được** trên một máy: phát lại dữ liệu → Kafka → Structured Streaming → time-series DB → Airflow retrain → chấm điểm trực tuyến, kèm Docker Compose.
2. **Số đo hệ thống** theo phương pháp của [P13]: thông lượng bền vững, độ trễ đầu-cuối, ảnh hưởng của độ dài cửa sổ và watermark.
3. Ghi nhận rõ **giới hạn của Structured Streaming** với nội suy và rolling Z-score (Mục 1.3, 1.4) và so sánh thực nghiệm các cách vòng.
4. Đánh giá phát hiện bất thường bằng **bất thường tiêm có nhãn**, có đo độ trễ phát hiện theo tinh thần [P36].

Nhận định "các bài trước thiếu X" chỉ dựa trên tóm tắt (riêng [P17] là toàn văn). Cần đọc toàn văn [P28]–[P30] trước khi viết câu này vào báo cáo.

---

## 4. Đề xuất các giai đoạn phát triển (bản nháp)

Thứ tự được chọn để luôn có một pipeline chạy được từ đầu đến cuối sớm nhất, sau đó mới làm dày từng tầng.

| # | Giai đoạn | Mục tiêu | Việc cụ thể | Sản phẩm | Kiểm tra nghiệm thu | Rủi ro chính |
|---|---|---|---|---|---|---|
| 0 | Chốt đề tài và dữ liệu | Quyết định ĐT4 hay ĐT9, chọn dataset | Tải dataset, xem phân bố, tỉ lệ thiếu; xác định biến mục tiêu và tầm dự báo | 1 trang phạm vi + notebook khảo sát dữ liệu | Trả lời được: dự báo cái gì, trước bao lâu, đo bằng metric nào | Chọn dataset không có nhãn phù hợp (MetroPT, AI4I cho RUL) |
| 1 | Môi trường | Compose chạy được trên laptop | `docker-compose.yml` với Kafka, Spark, TimescaleDB, Grafana; ghim tag; Airflow để sau | Repo + compose + README chạy 1 lệnh | Gửi 1 message vào Kafka, đọc ra bằng `spark-submit --packages ...kafka...` | Sai lệch Scala/phiên bản connector; thiếu RAM |
| 2 | Bộ giả lập | Producer phát lại dataset có điều khiển | Tham số: tốc độ, số thiết bị ảo, tỉ lệ nhiễu/thiếu/trễ/trùng, lịch tiêm bất thường; ghi nhãn bất thường ra file; key = id thiết bị | `producer.py` + file nhãn | In ra thông lượng đo được; cùng seed cho ra cùng luồng | Vòng lặp Python không đạt 500 events/s |
| 3 | Ingest + lake | Dữ liệu thô vào Parquet bền vững | Đọc Kafka, parse JSON theo schema, ghi file sink phân vùng theo ngày, có checkpoint | Job `ingest` | Tắt job giữa chừng rồi bật lại: số dòng Parquet = số message, không trùng | Schema thay đổi; quá nhiều file nhỏ |
| 4 | Xử lý luồng | Làm sạch + cửa sổ | Lọc ngoài miền, khử trùng, watermark, tumbling + sliding window (mean/std/min/max/count); xử lý thiếu theo một cách ở 1.3 | Job `stream_features` | Event trễ trong ngưỡng được tính, ngoài ngưỡng bị loại (test bằng dữ liệu tự tạo, `availableNow`) | Hiểu sai Append/Update; state phình to do thiếu watermark |
| 5 | Lưu trữ + dashboard | Thấy dữ liệu trên Grafana | Tạo hypertable; ghi bằng `foreachBatch` + JDBC; dashboard time series + heatmap | Schema SQL + dashboard JSON | Dashboard cập nhật trong vài giây khi producer chạy; restart job không tạo dòng trùng | Ghi trùng khi restart |
| 6 | Huấn luyện ML (batch) | Mô hình baseline có số đo | Hàm feature dùng chung với giai đoạn 4; tạo nhãn; chia tập theo thời gian/thiết bị; huấn luyện; lưu `PipelineModel` | Job `train` + bảng metric | Tốt hơn baseline ngây thơ (ĐT4: giữ nguyên giá trị hiện tại; ĐT9: RUL trung bình) | Rò rỉ dữ liệu do chia ngẫu nhiên; feature batch khác feature stream |
| 7 | Airflow | Tự động hoá batch và retrain | Mở rộng image Airflow có Spark client; DAG theo 1.6; rẽ nhánh promote | Thư mục `dags/` | Trigger tay chạy xanh toàn bộ; model mới chỉ được promote khi metric tốt hơn | Airflow ngốn RAM; lệch phiên bản Spark giữa Airflow và cluster |
| 8 | Chấm điểm + cảnh báo trực tuyến | Dự báo và cảnh báo theo thời gian thực | Nạp model trong job streaming (trong `foreachBatch`); rolling Z-score theo 1.4; ghi `sensor.alerts` và bảng alert; alert trên Grafana | Job `score_alert` + panel cảnh báo | Bất thường tiêm ở giai đoạn 2 hiện thành cảnh báo; có precision/recall và độ trễ phát hiện | Model không transform được trên stream; cảnh báo giả quá nhiều |
| 9 | Load test + đánh giá | Chứng minh >= 500 events/s và chất lượng mô hình | Chạy 250/500/1000/2000 events/s; đo thông lượng, thời gian xử lý mỗi batch, độ trễ đầu-cuối; thử độ dài cửa sổ/watermark khác nhau | Bảng + biểu đồ kết quả | Ở 500 events/s thời gian xử lý batch ổn định, không tăng dần qua 15–30 phút | Bộ sinh tải nghẽn trước hệ thống; đo trên một máy nên kết luận về "phân tán" bị giới hạn |
| 10 | Báo cáo + slide | Đóng gói | Sơ đồ kiến trúc, quyết định thiết kế và lý do, kết quả, hạn chế, video demo | Báo cáo, slide, video | Người khác clone repo và chạy lại được theo README | Dồn việc viết về cuối |

**Chỗ hai đề tài khác nhau:**

| Giai đoạn | [ĐT4] Smart City | [ĐT9] Predictive Maintenance |
|---|---|---|
| 0 – dữ liệu | Beijing Multi-Site; key `station_id` | C-MAPSS (thêm MetroPT-3 nếu cần); key `unit_id` / `device_id` |
| 2 – giả lập | Nội suy dữ liệu giờ xuống tần số cao hơn; bất thường = đợt phát thải đột biến | Phát lại từng động cơ đến lúc hỏng; C-MAPSS theo chu kỳ nên phải tự gán timestamp; bất thường = spike/drift của cảm biến |
| 4 – feature | Thống kê cửa sổ + giờ trong ngày, ngày trong tuần + khí tượng | Rolling mean/std theo từng cảm biến (đúng yêu cầu đề bài) + số chu kỳ đã chạy |
| 6 – nhãn và mô hình | Nhãn = giá trị sau 1, 2, 3 giờ (mỗi tầm một mô hình); Linear Regression và Random Forest Regressor; RMSE/MAE/R² | Nhãn RUL = chu kỳ cuối − chu kỳ hiện tại; GBTRegressor và RandomForestRegressor; RMSE (và hàm điểm của [P24] nếu muốn so với tài liệu) |
| 6 – chia tập | Theo thời gian | Theo động cơ; không để một động cơ nằm ở cả train và test |
| 8 – cảnh báo | Z-score vượt ngưỡng hoặc dự báo vượt ngưỡng ô nhiễm | RUL dự đoán dưới ngưỡng → đề xuất lịch bảo trì; Z-score cho cảm biến bất thường |
| 5 – heatmap | Trạm × thời gian | Thiết bị × thời gian |

---

## 5. Câu hỏi còn mở / điều chưa xác minh được

**Không mở được nguồn gốc:**

1. Bài của Jay Kreps, *Questioning the Lambda Architecture* (O'Reilly, 2014), nguồn gốc của Kappa: trang trả về HTTP 403, bản lưu trữ cũng không truy cập được. Chỉ biết qua nguồn thứ cấp. Trong báo cáo nên dẫn Lin (2017) [P11] hoặc tự mở link bằng trình duyệt: `https://www.oreilly.com/radar/questioning-the-lambda-architecture/`.
2. Trang Caltrans PeMS (`pems.dot.ca.gov`) từ chối kết nối; chưa xác minh điều kiện tải dữ liệu, số cảm biến, giấy phép.
3. Trang Kaggle của bộ Microsoft Azure Predictive Maintenance không đọc được nội dung; kích thước, khoảng thời gian và giấy phép của bộ này chưa xác minh.
4. Toàn văn của Khattach et al. (2025) [P30] bị chặn; chỉ đọc được tóm tắt qua Crossref.
5. Trang tài liệu "real-time mode" của Spark trả 404; chỉ biết tính năng này tồn tại qua trang mã lỗi. Không dùng trong thiết kế.

**Chưa kiểm tra đủ:**

6. 25 bài ở mức [M] trong Mục 3 mới xác minh thông tin thư mục; phần tóm tắt cần đối chiếu lại với bài gốc.
7. Số dòng, số cảm biến của C-MAPSS, IMS, FEMTO (nằm trong README của file zip, chưa tải). Bảng dữ liệu theo giờ của EPA AQS chưa đọc tới.
8. Giấy phép dữ liệu của OpenAQ, EPA AQS, METR-LA/PEMS-BAY không nêu trên các trang đã mở.
9. Giới hạn cụ thể của InfluxDB 3 Core so với Enterprise (ví dụ giới hạn khoảng thời gian truy vấn) không tìm thấy trong các trang đã mở; chỉ có câu "Core dành cho dữ liệu gần đây".
10. Tính năng nào của TimescaleDB thuộc bản Community (TSL) và bản Apache-2: trang giấy phép không liệt kê. Image `timescaledb-ha` thuộc bản nào cũng chưa kiểm tra.
11. Tài liệu chính thức của Spark không khẳng định `PipelineModel.transform()` chạy trực tiếp trên streaming DataFrame cho mọi stage. Cần thử sớm (Giai đoạn 8); phương án an toàn là `foreachBatch`.
12. Mọi con số RAM ngoài mức 4 GB của Airflow đều là ước lượng, chưa đo. Chưa kiểm tra Airflow 3 chạy với executor cục bộ trong compose.
13. Bảng tương thích Java của Kafka chỉ có dòng cho bản 4.0.0; giả định 4.2/4.3 giữ nguyên. Kafka 4.2.2 có ngày phát hành (2026-09-29) muộn hơn 4.3.1 (2026-06-25) trên trang tải; đây là bản vá của nhánh cũ.
14. Hành vi của Spark trên Windows gốc (không qua container) không được kiểm tra vì khuyến nghị là chạy trong Docker.

**Câu hỏi cần hỏi giảng viên / tự quyết định:**

15. ">= 500 events/s" tính ở đâu: tốc độ producer gửi, hay thông lượng bền vững qua toàn pipeline? Một event là một dòng nhiều đại lượng hay một đại lượng?
16. "Distributed" có bắt buộc nhiều worker không, hay Spark standalone 1 master + 1–2 worker trên một máy là đủ?
17. Có bắt buộc dùng đúng một trong ba DB (InfluxDB / Cassandra / TimescaleDB) hay được tự chọn? Nếu bắt buộc Cassandra thì phải hạ xuống Spark 3.5.9.
18. Nội suy điểm thiếu có bắt buộc làm **trong** Spark Streaming không, hay được làm ở tầng batch / lúc truy vấn?
19. **[ĐT4]** dataset Beijing không có CO2 và độ ẩm như mô tả đề bài: dùng biến thay thế có được chấp nhận không?
20. **[ĐT9]** "dự đoán thời điểm hỏng" hiểu là hồi quy RUL (C-MAPSS) hay phân loại "hỏng trong N giờ tới" (Azure PdM, MetroPT)?
