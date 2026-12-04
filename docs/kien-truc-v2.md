# Kiến trúc v2 của hệ thống bảo trì dự đoán IoT

Tài liệu này giải thích các công nghệ và cách dữ liệu đi qua hệ thống, bắt đầu từ web sinh dữ liệu cảm biến, qua xử lý luồng, đến dự đoán và huấn luyện mô hình. Nội dung mô tả mã nguồn và cấu hình trong thư mục `v2/`.

Hệ thống mô phỏng một đội động cơ công nghiệp dựa trên dữ liệu NASA C-MAPSS. Mục tiêu là dự đoán **RUL — số chu kỳ hoạt động còn lại**, cùng **xác suất hỏng trong 60 chu kỳ tiếp theo**, để hỗ trợ đề xuất bảo trì.

Luồng chính là:

**Web điều khiển bộ giả lập → backend sinh bản tin → Kafka → Spark xử lý và dự đoán → PostgreSQL → Grafana.**

## 1. Bắt đầu từ web sinh dữ liệu

Giao diện Sensor mở ở `http://localhost:8000/`. Người dùng chọn số máy, tốc độ phát, phương pháp sinh dữ liệu, mức nhiễu và lỗi cần chèn, rồi bấm **Chạy**.

Phần nhìn thấy trong trình duyệt được xây bằng **React 18, TypeScript 5 và Vite 6**. Biểu đồ dùng **Recharts**. Phần xử lý phía sau dùng **Python, FastAPI, NumPy** và thư viện **confluent-kafka**.

Tên gọi “web sinh dữ liệu” chỉ toàn bộ chức năng giả lập. Việc tính toán và phát bản tin thực tế diễn ra trong backend Python. Trình duyệt gửi lệnh điều khiển và nhận thông tin để hiển thị.

```mermaid
flowchart LR
    U[Người dùng chọn cấu hình] --> W[Web React]
    W -->|REST API| A[FastAPI]
    A --> R[Runner chạy nền]
    D[NASA C-MAPSS] --> G[Bộ sinh dữ liệu NumPy]
    R --> G
    G --> K[Kafka]
    R -->|WebSocket trạng thái và bản tin theo dõi| W
```

### Web gửi lệnh gì

| Thao tác | API | Backend thực hiện |
|---|---|---|
| Đổi cấu hình | `PATCH /api/config` | Kiểm tra tham số và cập nhật bộ giả lập |
| Bắt đầu | `POST /api/start` | Bật trạng thái phát dữ liệu |
| Dừng | `POST /api/stop` | Dừng phát dữ liệu |
| Tạo lại đội máy | `POST /api/reset` | Dừng và dựng lại đội máy |
| Sinh thử | `POST /api/preview` | Sinh một vòng đời để xem trước, độc lập với đội máy đang chạy |
| Xem số liệu vận hành | WebSocket `/ws/stats` | Đẩy trạng thái và các bộ đếm định kỳ |
| Theo dõi một máy | WebSocket `/ws/machines/{machine_id}` | Đẩy bản tin của máy đang theo dõi |

Runner là vòng lặp nền trong tiến trình backend, được khởi động cùng ứng dụng FastAPI. Nó có nhịp mục tiêu 100 ms. Số chu kỳ phát của mỗi máy phụ thuộc tốc độ cấu hình; 100 ms không đồng nghĩa mọi máy luôn phát một bản tin ở mọi nhịp.

Sau khi đã bấm Chạy, đóng tab trình duyệt không gửi lệnh dừng. Backend tiếp tục phát nếu tiến trình vẫn hoạt động và chưa nhận lệnh dừng.

### Dữ liệu cảm biến được tạo như thế nào

Backend đọc các chuỗi vòng đời từ C-MAPSS, sau đó tạo máy ảo theo các phương pháp:

| Phương pháp | Cách hiểu |
|---|---|
| `gauss` | Dùng chuỗi nguồn; nhiễu Gaussian được thêm ở bước phát theo cấu hình |
| `warp` | Co hoặc giãn vòng đời của một máy nguồn |
| `blend` | Trộn đặc tính từ hai máy nguồn cùng tập con |
| `parametric` | Sinh đường suy giảm từ mô hình tham số được khớp trên dữ liệu nguồn |

Mỗi máy có mã riêng như `vm-000001`, có tuổi tính bằng chu kỳ và một vòng đời hữu hạn. Khi phát hết vòng đời, bộ giả lập tạo sự kiện hỏng và thay bằng máy mới để duy trì quy mô đội máy.

Ngoài nhiễu thông thường, bộ giả lập hỗ trợ chèn lỗi: giá trị bất thường, mất bản tin, bản tin đến trễ và bản tin trùng. Những lỗi này giúp kiểm tra phần làm sạch và xử lý luồng.

Một bản tin cảm biến gồm các nhóm trường sau:

| Nhóm | Trường và ý nghĩa |
|---|---|
| Định danh | `machine_id`: mã máy ảo |
| Chu kỳ và thời gian | `cycle`: tuổi máy; `event_time`: thời điểm sự kiện |
| Điều kiện vận hành | `setting1`, `setting2`, `setting3` |
| Số đo | `s1` đến `s21`: 21 cảm biến |
| Đáp án mô phỏng | `truth`: RUL thật trong mô phỏng, phương pháp sinh và thông tin lỗi |

Trường `truth` phục vụ quan sát và kiểm tra bộ giả lập. Lược đồ đọc bản tin của Spark bỏ trường này ngay từ đầu, nên mô hình dự đoán không được dùng đáp án đó làm đầu vào.

## 2. Kafka tiếp nhận luồng dữ liệu

Kafka là nơi tiếp nhận bản tin từ bộ giả lập, lưu theo luồng và cung cấp cho Spark đọc. Nó giúp bộ sinh dữ liệu và bộ xử lý chạy độc lập: bộ giả lập gửi bản tin mà không phải đợi Spark dự đoán xong từng bản tin.

Backend phát vào hai topic, tức hai luồng bản tin có tên riêng:

| Topic | Nội dung | Số partition cấu hình khi tạo mới |
|---|---|---|
| `sensor.raw` | Số đo cảm biến của các máy | 3 |
| `machine.failed` | Sự kiện máy kết thúc vòng đời | 1 |

Partition là phần chia của một topic để phân phối dữ liệu cho xử lý. Producer dùng `machine_id` làm khóa bản tin.

Giao diện Sensor phân biệt số bản tin đã đưa vào hàng đợi gửi và số đã được Kafka xác nhận. Nếu hàng đợi producer đầy, phần còn lại của nhịp có thể bị bỏ và được đếm trong `backpressure_dropped`; vì vậy không nên coi mọi bản tin đã sinh là đã vào Kafka thành công.

## 3. Spark xử lý dữ liệu và dự đoán

**Spark Structured Streaming** đọc hai topic Kafka. Với số đo cảm biến, nó phân tích JSON, làm sạch, chuẩn hóa, tạo đặc trưng theo cửa sổ rồi đưa qua mô hình.

```mermaid
flowchart LR
    K[Kafka sensor.raw] --> P[Đọc và kiểm tra bản tin]
    P --> C[Làm sạch giá trị]
    C --> N[Chuẩn hóa]
    N --> W[Cửa sổ theo chu kỳ]
    W --> F[Tạo đặc trưng]
    F --> M[Mô hình Spark GBT]
    M --> DB[(PostgreSQL)]
    C --> L[Kho Parquet]
```

### Tại sao cần cửa sổ

Một số đo đơn lẻ khó thể hiện xu hướng suy giảm. Hệ thống xem một đoạn gần nhất của từng máy để tính trung bình và độ lệch chuẩn của cảm biến.

Trong mã hiện tại:

- Cửa sổ bao phủ **30 chu kỳ gần nhất**, dịch **5 chu kỳ** mỗi lần.
- Cần ít nhất **20 bản tin** trong cửa sổ để tạo đặc trưng.
- Luồng chờ thêm **5 chu kỳ** trước khi phát kết quả cửa sổ, tạo khoảng đợi cho dữ liệu đến trễ hoặc đảo thứ tự.
- Dùng **16 cảm biến có thông tin** để tính trung bình và độ lệch chuẩn, cộng tuổi máy: tổng cộng **33 đặc trưng**.

Ví dụ, cửa sổ kết thúc ở chu kỳ 100 xét các chu kỳ 71–100. Cửa sổ tiếp theo xét 76–105. Các mốc này tính bằng chu kỳ của máy, không phải giây trên đồng hồ.

Job chấm điểm đặt trigger 5 giây để Spark kiểm tra và xử lý các lô dữ liệu. Đây là nhịp xử lý cấu hình, không phải cam kết rằng mỗi máy luôn có dự đoán mới sau đúng 5 giây.

### Mô hình trả về gì

Pipeline phục vụ hiện dùng **Spark MLlib Gradient-Boosted Trees — GBT**, với mô hình cho RUL và mô hình cho nguy cơ sắp hỏng.

Kết quả gồm mã máy, chu kỳ cuối cửa sổ, RUL dự đoán, xác suất hỏng và phiên bản mô hình. Khi xác suất hỏng đạt ít nhất **0,5**, hệ thống có thể tạo lệnh bảo trì. Chu kỳ đề xuất được tính từ tuổi máy cộng RUL dự đoán, trừ khoảng an toàn **20 chu kỳ**, và không sớm hơn tuổi hiện tại.

## 4. Kết quả được lưu và hiển thị ở đâu

### PostgreSQL giữ dữ liệu để truy vấn

Spark ghi kết quả vào PostgreSQL qua JDBC. Các bảng nghiệp vụ chính gồm:

| Bảng | Nội dung |
|---|---|
| `predictions` | Các lần dự đoán theo máy và cửa sổ |
| `maintenance_orders` | Lệnh bảo trì, tối đa một lệnh cho mỗi mã máy |
| `failures` | Sự kiện máy đã hỏng |
| `model_validation` | Kết quả so sánh mô hình ứng viên với mô hình hiện tại |

Đường ghi `predictions` có thể ghi lại một lô khi khởi động lại giữa chừng, nên bảng này có thể có dòng trùng. Không nên mô tả toàn bộ pipeline là bảo đảm mỗi dữ liệu chỉ được xử lý và ghi đúng một lần.

### Grafana trình bày kết quả

Grafana truy vấn PostgreSQL để dựng dashboard theo dõi đội máy, dự đoán và bảo trì. Địa chỉ dashboard là `http://localhost:3000/d/pdm` khi dịch vụ được khởi động.

Web Sensor và Grafana có hai mục đích khác nhau: Sensor giúp điều khiển và quan sát dữ liệu đang sinh; Grafana giúp xem kết quả sau khi Spark xử lý.

### Kho Parquet giữ dữ liệu cho huấn luyện lại

Song song với dự đoán, Spark ghi bản tin đã làm sạch và sự kiện hỏng vào kho dạng **Parquet**, dưới `v2/data/lake/` theo cấu hình mặc định.

Đây là nguồn lịch sử cho việc dựng tập huấn luyện lại. Nó được lưu trên thư mục dữ liệu gắn vào container; cấu hình hiện tại không yêu cầu một hệ HDFS hoặc S3 riêng.

## 5. Airflow điều phối huấn luyện lại mô hình đang phục vụ

**Airflow** tổ chức các bước phụ thuộc nhau thành DAG, tức một quy trình có thứ tự thực hiện. DAG `retrain_rul` hiện đặt lịch hằng ngày và có thể chạy thủ công.

```mermaid
flowchart LR
    L[Kho lịch sử và dữ liệu nguồn] --> B[Dựng tập huấn luyện]
    B --> T[Huấn luyện GBT ứng viên]
    T --> V[Đánh giá]
    V --> G{Qua cổng kiểm định?}
    G -->|Có| P[Cập nhật models/current.json]
    G -->|Không| K[Giữ mô hình hiện tại]
    P --> S[Spark nạp phiên bản mới ở lô tiếp theo]
```

Airflow điều phối công việc; các bước tính toán nặng được gửi lên cụm Spark. Một mô hình train xong chỉ được đưa vào phục vụ nếu qua cổng kiểm định.

Job streaming đọc con trỏ `models/current.json` ở mỗi lô và nạp lại mô hình khi phiên bản thay đổi. Vì vậy, đổi mô hình phục vụ không cần khởi động lại job streaming.

## 6. Training Control và PyTorch DDP

Ngoài đường GBT, dự án có một web riêng tại `http://localhost:8001/` để cấu hình và theo dõi huấn luyện **PyTorch DistributedDataParallel — DDP**.

Người dùng chọn CPU hoặc GPU, số rank, epoch, batch size và learning rate. Training Control gửi yêu cầu qua Airflow để khởi chạy workload Docker, rồi hiển thị metric, log và checkpoint.

```mermaid
flowchart LR
    UI[Web Training Control] --> API[API Training Control]
    API --> A[Airflow]
    A --> E[Spark xuất dataset]
    E --> D[Docker chạy torchrun và DDP]
    D --> O[Metric và checkpoint]
    O --> UI
```

Hiện mỗi lượt DDP chạy trong **một container trên một máy**, có nhiều process gọi là rank. Mỗi rank giữ một bản sao mô hình, học trên phần dữ liệu được sampler phân chia và đồng bộ gradient với các rank khác. CPU dùng Gloo; chế độ CUDA dùng NCCL.

Hai đường huấn luyện có phạm vi khác nhau:

| Nội dung | Spark GBT | PyTorch DDP |
|---|---|---|
| Vai trò hiện tại | Mô hình phục vụ dự đoán trên luồng | Nhánh huấn luyện ứng viên độc lập |
| Điều phối | DAG `retrain_rul` | Training Control và DAG `single_node_rul_training` |
| Đầu ra | Spark PipelineModel | Checkpoint PyTorch và metric |
| Nguồn dữ liệu | Đường retrain dựng tập từ dữ liệu nguồn và lịch sử theo cơ chế của pipeline | Raw C-MAPSS với nhóm train/validation cố định |
| Đưa vào streaming | Qua kiểm định và thay con trỏ mô hình | Chưa tự thay mô hình GBT |

Training Control lưu cấu hình và lịch sử trong SQLite trên volume riêng. Checkpoint và kết quả DDP nằm trên volume artifact. Chúng tách khỏi các bảng dự đoán nghiệp vụ trong PostgreSQL.

## 7. Sơ đồ toàn hệ thống

```mermaid
flowchart TD
    U[Web Sensor] -->|Điều khiển| S[Backend giả lập]
    RAW[NASA C-MAPSS] --> S
    S --> K[Kafka]
    K --> SP[Spark Structured Streaming]
    M[Mô hình GBT hiện tại] --> SP
    SP --> DB[(PostgreSQL)]
    DB --> G[Grafana]
    SP --> L[Kho Parquet]
    L --> A[Airflow retrain GBT]
    RAW --> A
    A --> V[Huấn luyện và kiểm định]
    V -->|Ứng viên được chấp nhận| M
    TC[Web Training Control] --> AT[Airflow DDP]
    RAW --> E[Spark xuất dataset DDP]
    AT --> E
    E --> DDP[PyTorch DDP]
    DDP --> ART[Checkpoint và metric]
    ART --> TC
```

Docker Compose đóng gói và kết nối các dịch vụ. Cụm Spark cấu hình một master và hai worker; đây là các container cùng chạy trên môi trường Docker local. Cấu hình đó cho phép chạy xử lý phân tán giữa các tiến trình, nhưng không có nghĩa dự án đã triển khai trên nhiều máy vật lý.

## 8. Bảng công nghệ sử dụng

Các phiên bản dưới đây lấy từ khai báo dependency và cấu hình image của dự án.

| Nhóm | Công nghệ | Mục đích |
|---|---|---|
| Hai web điều khiển | React 18.3.1, TypeScript 5.7.2, Vite 6.0.7, Recharts 2.15.0 | Giao diện và biểu đồ |
| API Python | FastAPI 0.115.6, Uvicorn 0.34.0 | Điều khiển simulator và Training Control |
| Sinh dữ liệu | NumPy, dữ liệu NASA C-MAPSS | Mô phỏng vòng đời và số đo cảm biến |
| Kết nối và tuần tự hóa | REST, WebSocket, orjson, confluent-kafka | Gửi lệnh, cập nhật giao diện và phát bản tin |
| Truyền dữ liệu | Apache Kafka | Lưu và phân phối luồng bản tin |
| Xử lý phân tán | PySpark 4.1.3, Structured Streaming, pandas, PyArrow | Làm sạch, cửa sổ và tạo đặc trưng |
| ML phục vụ | Spark MLlib GBT | Dự đoán RUL và nguy cơ hỏng |
| Kho dữ liệu lịch sử | Parquet | Lưu bản tin và sự kiện cho xử lý tiếp |
| Cơ sở dữ liệu | PostgreSQL 17, JDBC | Lưu kết quả dự đoán, bảo trì và kiểm định |
| Dashboard | Grafana | Quan sát kết quả nghiệp vụ |
| Điều phối | Apache Airflow 3.3.2 | Lịch và quy trình huấn luyện |
| Huấn luyện ứng viên | PyTorch, torchrun, DDP, Gloo/NCCL | Huấn luyện nhiều rank trên CPU/GPU |
| Trạng thái Training Control | SQLite | Cấu hình và lịch sử các lượt train |
| Triển khai | Docker, Docker Compose | Đóng gói dịch vụ và quản lý mạng, volume |

## 9. Đọc mã nguồn theo thứ tự nào

Để hiểu từ web sinh dữ liệu trở đi, có thể đọc theo các điểm sau:

1. [API Sensor](../v2/sensor/backend/app/api.py): web gửi lệnh cấu hình, chạy và dừng như thế nào.
2. [Runner](../v2/sensor/backend/app/runner.py): vòng phát nền và các bộ đếm.
3. [Fleet](../v2/sensor/backend/engine/fleet.py) và [generators](../v2/sensor/backend/engine/generators.py): vòng đời máy và cách sinh bản tin.
4. [Kafka sink](../v2/sensor/backend/app/kafka_sink.py): topic, gửi bản tin và xác nhận.
5. [Job streaming](../v2/spark/src/jobs/stream.py) và [cửa sổ](../v2/spark/src/pdm/windows.py): đọc Kafka, tạo đặc trưng, dự đoán và ghi kết quả.
6. [Lược đồ PostgreSQL](../v2/spark/docker/postgres/01-schema.sql): dữ liệu đầu ra được lưu thế nào.
7. [DAG retrain GBT](../v2/spark/dags/retrain_rul.py): huấn luyện, kiểm định và đổi mô hình.
8. [Training Control](../v2/training/README.md) và [hướng dẫn DDP](huong-dan-train-ddp.md): đường train PyTorch riêng.
9. [Docker Compose](../v2/docker-compose.yml): toàn bộ dịch vụ, mạng, cổng và volume.
