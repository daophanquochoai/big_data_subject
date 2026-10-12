# Kế hoạch triển khai

Kế hoạch xây hệ thống mô tả trong [`architecture.md`](architecture.md). Nhóm 2 người. Kế hoạch xếp theo thứ tự việc, không theo ngày: một giai đoạn bắt đầu khi giai đoạn nó phụ thuộc đã đạt tiêu chí nghiệm thu.

Trạng thái: **chưa triển khai.** Kế hoạch chờ nhóm duyệt.

## 1. Mục tiêu và điều kiện hoàn thành

Sản phẩm nộp: demo chạy trực tiếp, báo cáo viết, slide, mã nguồn.

Tiêu chí chấm lấy từ `15. Capstone-Project.pdf`: báo cáo 30%, demo live 30%, thuyết trình 20%, hỏi đáp 20%.

Dự án coi là xong khi cả tám điều sau đúng:

1. Từ một máy sạch, một lệnh dựng lên toàn bộ hệ thống.
2. Bộ phát lại giữ được ≥ 500 events/giây trong 10 phút, có số đo ghi lại.
3. Một Máy ảo chạy tới gần hỏng thì Lệnh bảo trì tự xuất hiện trên Grafana trước khi Máy hỏng.
4. DAG huấn luyện lại chạy được hai lần: một lần mô hình mới được nhận, một lần bị từ chối, và job luồng tự dùng mô hình mới mà không khởi động lại.
5. Báo cáo có RMSE trên tập test chính thức của C-MAPSS (riêng từng tập con), precision/recall của mô hình phân lớp, thông lượng và độ trễ đầu-cuối.
6. Demo chạy trọn hai lần liên tiếp không sửa tay, gồm cả bước tắt container `spark` rồi bật lại mà job luồng tự chạy tiếp; có video dự phòng 3–5 phút.
7. Mọi số đo trong báo cáo đo ít nhất 3 lần, lấy trung vị, kèm cỡ dữ liệu và cấu hình (số core, RAM); có một cặp số trước/sau khi đổi `spark.sql.shuffle.partitions`.
8. Báo cáo đủ khung 7 chương của rubric, trích 6 tài liệu chuẩn của môn có chương/trang, có phụ lục khai báo phạm vi dùng công cụ AI và bảng phân công có chữ ký; repo có tag `final`.

## 2. Phân vai

| Nhánh | Phụ trách | Phần việc |
|---|---|---|
| A | Luồng dữ liệu và hiển thị | Bộ phát lại, Kafka, job Spark luồng, Postgres, Grafana |
| B | Mô hình, điều phối và tài liệu | Chuẩn hóa, đặc trưng, huấn luyện, DAG Airflow, báo cáo |

Slide chia đôi. Khi bảo vệ, ai cũng có thể bị hỏi bất kỳ phần nào, nên cuối mỗi giai đoạn người làm giảng lại phần mình cho người kia.

Phần dùng chung giữa A và B là mô-đun làm sạch, chuẩn hóa và tính đặc trưng. B viết, A dùng. Mô-đun này chỉ có một bản, dùng cho cả huấn luyện lẫn job luồng.

## 3. Cấu trúc mã nguồn dự kiến

```
docker-compose.yml
docker/                 Dockerfile, cấu hình Postgres và Grafana
src/
  pdm/                  mô-đun dùng chung
    schema.py           lược đồ Bản tin, tên cột, danh sách 16 cảm biến
    cleaning.py         lọc miền hợp lệ, khử trùng
    features.py         suy ra Điều kiện vận hành, chuẩn hóa, cửa sổ trượt
    labels.py           tính RUL và nhãn Sắp hỏng
    orders.py           quy tắc sinh Lệnh bảo trì
  simulator/replay.py   Bộ phát lại
  jobs/
    prepare_data.py     chia nhóm, tính bảng thống kê chuẩn hóa
    train.py            huấn luyện hai mô hình
    validate.py         Cổng kiểm định
    stream.py           job luồng (ba truy vấn)
dags/retrain_rul.py     DAG huấn luyện lại
tests/                  kiểm thử cho src/pdm
data/                   raw/, lake/, checkpoints/ (không đưa lên git)
models/                 (không đưa lên git)
docs/
```

## 4. Thứ tự tổng quát

| Thứ tự | Giai đoạn | A | B | Cần xong trước |
|---|---|---|---|---|
| 1 | 0. Khung và kiểm chứng rủi ro | Dựng compose, thử Kafka → Spark → Postgres, bảng Postgres | Thử lưu/nạp mô hình, thử Airflow gọi `spark-submit` | — |
| 2 | 1. Giả lập ‖ 2. Mô hình ngoại tuyến | Bộ phát lại | Chuẩn hóa, đặc trưng, huấn luyện; khung báo cáo | Giai đoạn 0 |
| 3 | 3. Job luồng và Lệnh bảo trì | Job luồng, hai ô Grafana bắt buộc | Ghép mô hình vào job luồng cùng A | Giai đoạn 1 và 2 |
| 4 | 4. Airflow ‖ 5. Đo tải | Đo thông lượng, độ trễ; các ô Grafana còn lại | DAG huấn luyện lại; phần kiến trúc trong báo cáo | Giai đoạn 3 |
| 5 | 6. Hoàn thiện | Tập demo, video dự phòng | Số liệu thực nghiệm, báo cáo | Giai đoạn 4 và 5 |

## 5. Chi tiết từng giai đoạn

### Giai đoạn 0 — Khung và kiểm chứng rủi ro (cả nhóm)

Mục đích: lộ ra mọi vấn đề về phiên bản và ghép nối trước khi viết mã thật. Mã viết ở giai đoạn này là mã thử, sẽ bỏ đi.

| Việc | Ai | Xong khi |
|---|---|---|
| Khởi tạo git, thêm `.gitignore` cho `data/` và `models/` | A | Cả nhóm clone và đẩy mã được |
| Viết `docker-compose.yml` và `docker/Dockerfile`, build image, dựng năm dịch vụ | A | `docker compose up -d` xong, cả năm dịch vụ sống sau 5 phút |
| Viết một mã thử: gửi 10 Bản tin vào Kafka, chấm điểm bằng mô hình giả trong `foreachBatch`, ghi Postgres | A | Bảng trong Postgres có đúng 10 dòng |
| Thử khử trùng rồi gom cửa sổ trượt trên luồng ở chế độ append | A | Truy vấn chạy và phát kết quả, hoặc biết chắc là không được |
| Thử một DAG một bước gọi `spark-submit` | B | DAG chạy xanh trên giao diện Airflow |
| Ghi lại lượng RAM thực dùng khi cả năm dịch vụ chạy | B | Có con số; quyết định Airflow bật thường trực hay chỉ bật khi cần |
| Viết câu lệnh tạo bốn bảng Postgres | A | Bảng được tạo tự động khi dựng hệ thống |
| Chốt lược đồ Bản tin và tên topic theo Mục 5 của tài liệu kiến trúc | Cả nhóm | `src/pdm/schema.py` được cả nhóm đồng ý |

Rủi ro và phương án lùi:

- Một tag image không tồn tại hoặc hai phiên bản không hợp nhau: hạ thành phần đó xuống bản vá trước. Nếu Airflow 3 trục trặc quá nửa ngày, dùng Airflow 2.11.
- Checkpoint không ghi được lên thư mục gắn từ Windows: chuyển checkpoint sang volume của Docker.
- Khử trùng nối với gom cửa sổ không chạy: khử trùng trong `foreachBatch`.

Kết quả giai đoạn: một ghi chú ngắn trong `docs/` nêu phiên bản đã chốt và kết quả từng phép thử. Mọi quyết định ở các giai đoạn sau dựa trên ghi chú này.

### Giai đoạn 1 — Bộ phát lại (nhánh A)

| Việc | Xong khi |
|---|---|
| Đọc C-MAPSS, lấy các Máy thuộc nhóm phát lại (danh sách do nhánh B xuất ra ở giai đoạn 2) | Nạp đủ số vòng đời mong đợi |
| Vòng lặp chính: giữ N Máy ảo sống, mỗi giây mỗi máy phát một Bản tin; Máy hết vòng đời thì phát sự kiện hỏng và sinh máy thay thế | Với N = 500, Kafka nhận ≥ 500 Bản tin/giây |
| Bốn loại Lỗi chèn, mỗi loại bật/tắt và chỉnh tỷ lệ bằng tham số | Chạy với từng loại riêng lẻ, đếm trong Kafka khớp tỷ lệ đặt |
| Nhật ký: ánh xạ Máy ảo → vòng đời nguồn, và từng Lỗi chèn | File nhật ký đọc được bằng Spark |
| In thông lượng thực tế mỗi 10 giây | Có số đo cho báo cáo |

Tiêu chí nghiệm thu: chạy 10 phút ở N = 500, thông lượng không tụt dưới 500 events/giây, và số sự kiện hỏng xấp xỉ 2 mỗi giây.

Rủi ro: vòng lặp Python không đạt 500 events/giây. Phương án lùi: gửi theo lô mỗi giây thay vì từng Bản tin; nếu vẫn thiếu, chạy hai tiến trình phát.

Trong giai đoạn này A cần lược đồ Bản tin (đã chốt ở giai đoạn 0) nhưng không cần mô hình, nên chạy song song với giai đoạn 2.

### Giai đoạn 2 — Mô hình ngoại tuyến (nhánh B)

| Việc | Xong khi |
|---|---|
| `prepare_data.py`: chia Máy train thành nhóm huấn luyện gốc (70%), nhóm kiểm định (10%) và nhóm phát lại (20%), cố định hạt giống ngẫu nhiên; xuất danh sách nhóm phát lại cho nhánh A | Ba nhóm không có Máy chung; chạy lại cho cùng kết quả |
| Suy ra Điều kiện vận hành; tính và lưu bảng thống kê chuẩn hóa | Bảng có đúng 6 × 16 ô; sau chuẩn hóa, trung bình mỗi cảm biến trong mỗi điều kiện xấp xỉ 0 |
| `features.py`: cửa sổ trượt 30 giây bước 5 giây, trung bình và độ lệch chuẩn, tuổi Máy, số Bản tin | Kiểm thử trên một Máy nhỏ dựng tay cho đúng giá trị tính tay |
| `labels.py`: RUL chặn ở 125, nhãn Sắp hỏng với N = 60 | Kiểm thử: Bản tin cuối có RUL = 0 |
| `train.py`: huấn luyện `GBTRegressor` và `GBTClassifier`, lưu thành phiên bản đầu tiên, tạo `current.json` | Thư mục mô hình đúng cấu trúc ở Mục 9 của tài liệu kiến trúc |
| `validate.py`: Cổng kiểm định, đo trên nhóm kiểm định | In RMSE và F1 của ứng viên và của Mô hình đang dùng, cùng quyết định nhận hay không |
| Đo để báo cáo trên tập test chính thức (bỏ ngưỡng 20 Bản tin mỗi cửa sổ, vì hai Máy của FD004 chỉ dài 19 Chu kỳ) | Cả 707 Máy có dự đoán; có RMSE gộp và riêng từng tập con, có precision/recall |
| Dịch vụ `init` trong compose: chạy `prepare_data.py` và `train.py` nếu chưa có `current.json`; `spark` và `simulator` chờ nó xong | Xóa `models/` rồi `docker compose up`: hệ thống tự có phiên bản đầu tiên |

Tiêu chí nghiệm thu: RMSE trên FD001 nằm trong khoảng hợp lý so với các bài nghiên cứu dùng mô hình cây; nếu lệch xa, kiểm tra bước chuẩn hóa trước tiên.

Rủi ro: đặc trưng lúc huấn luyện và lúc chạy luồng lệch nhau. Cách phòng: chỉ có một hàm trong `features.py`, nhận DataFrame tĩnh hoặc luồng; kiểm thử chạy hàm đó trên cùng dữ liệu ở hai chế độ và so kết quả.

Nếu trễ, cắt theo thứ tự: bỏ tinh chỉnh tham số GBT; bỏ đo riêng từng tập con.

### Giai đoạn 3 — Job luồng và Lệnh bảo trì (A và B)

Đây là giai đoạn khó nhất và không được cắt. Làm theo thứ tự bảng dưới.

| Bước | Việc | Xong khi |
|---|---|---|
| 1 | Truy vấn lưu kho: đọc Kafka, làm sạch, ghi Parquet mỗi phút một lô | Số Bản tin trong kho khớp số đã phát trừ số bị lọc theo nhật ký |
| 2 | Truy vấn sự kiện hỏng: ghi kho và Postgres | Bảng `failures` tăng đều khi bộ phát lại chạy |
| 3 | Truy vấn chấm điểm: chuẩn hóa, cửa sổ trượt, nạp mô hình, ghi `predictions` | Mỗi Máy ảo có một dự đoán mỗi 5 giây |
| 4 | Lệnh bảo trì theo quy tắc ở Mục 8 của tài liệu kiến trúc; nạp lại mô hình khi `current.json` đổi | Một Máy ảo gần hỏng thì có đúng một Lệnh bảo trì; đổi `current.json` bằng tay thì cột phiên bản trong `predictions` đổi theo |
| 5 | Chạy với đủ bốn loại Lỗi chèn; A dựng hai ô Grafana bắt buộc | Kết quả làm sạch khớp nhật ký; hai ô hiển thị dữ liệu sống |

Tiêu chí nghiệm thu: chạy liên tục 30 phút ở 500 events/giây không lỗi, độ trễ đầu-cuối ổn định, không tăng dần.

Điểm dừng để quyết định: nếu bước 3 không đạt tiêu chí "xong khi" vì cửa sổ trượt trên luồng chưa chạy ổn, chuyển sang tính toàn bộ đặc trưng trong `foreachBatch` (giữ 30 giây Bản tin gần nhất của mỗi Máy trong một bảng tạm). Cách này kém "thuần luồng" hơn nhưng chắc chắn chạy được.

### Giai đoạn 4 — Airflow (nhánh B)

| Việc | Xong khi |
|---|---|
| Bước `build_training_set`: ghép `readings` với `failures` trong kho, lấy tối đa 500 Máy hỏng gần nhất, gán nhãn, gộp với nhóm huấn luyện gốc | Số Máy trong tập huấn luyện = nhóm gốc + min(500, số Máy ảo đã hỏng); không có Máy nào của nhóm kiểm định |
| Bước `train`, `validate` gọi lại mã của giai đoạn 2 | Ghi một dòng vào `model_validation` |
| Bước `branch`, `promote`, `keep_current` | `current.json` chỉ đổi khi ứng viên có RMSE thấp hơn và F1 không thấp hơn trên nhóm kiểm định |
| Tạo một lần chạy được nhận: thử xem ứng viên có thắng không; nếu không, huấn luyện phiên bản đầu tiên trên một phần nhỏ nhóm gốc | Có một dòng "được nhận" trong `model_validation`, lặp lại được |
| Tạo một lần chạy bị từ chối có chủ ý (ví dụ huấn luyện trên rất ít dữ liệu) | Có một dòng "không nhận" trong `model_validation` |

Tiêu chí nghiệm thu: điều kiện hoàn thành số 4 ở Mục 1.

Nếu trễ: gộp `build_training_set`, `train`, `validate` thành một lệnh `spark-submit`, DAG còn hai bước.

### Giai đoạn 5 — Đo tải (nhánh A, song song với giai đoạn 4)

| Việc | Xong khi |
|---|---|
| Chạy 10 phút ở 500 events/giây; ghi thông lượng tại bộ phát và tốc độ xử lý của Spark | Có bảng số liệu |
| Tính độ trễ đầu-cuối từ `predictions` (thời điểm ghi − cuối cửa sổ) | Có trung vị và phân vị 95 |
| Tính ba chỉ số của Lệnh bảo trì (Mục 8 của tài liệu kiến trúc) | Có số liệu cho báo cáo |
| Cặp trước/sau: chạy job luồng với `spark.sql.shuffle.partitions` = 200 (mặc định) rồi = số core | Hai cột số (thời gian xử lý mỗi lô, độ trễ đầu-cuối) và một câu giải thích |
| Chạy `train.py` một lần trên cụm 1 master + 2 worker (profile compose riêng) và một lần ở `local[*]` | Có thời gian huấn luyện của hai cấu hình, kèm số executor, core, RAM |
| Tính dung lượng dữ liệu: GB/ngày vào Kafka và vào kho Parquet ở 500 events/giây | Có con số trả lời câu "dữ liệu có lớn không" |

Mỗi phép đo chạy 3 lần, báo trung vị, ghi kèm cỡ dữ liệu và cấu hình. Chỉ đo một mức tải; mức cao hơn làm nếu còn thời gian. Job luồng và demo vẫn chạy `local[*]`; cụm chỉ dùng cho phép đo huấn luyện.

### Giai đoạn 6 — Hoàn thiện (cả nhóm)

| Việc | Ai | Xong khi |
|---|---|---|
| Kịch bản demo từng bước, kèm lệnh | A | Người khác trong nhóm làm theo được |
| Demo từ máy sạch | A | Chạy trọn hai lần liên tiếp không sửa tay |
| Quay video demo dự phòng | A | Có file video |
| Bước phục hồi trong kịch bản demo: `docker compose stop spark`, chờ, bật lại (thêm `restart: unless-stopped`) | A | Job đọc tiếp từ checkpoint, không Máy nào có hai Lệnh bảo trì; tập thành công ít nhất 3 lần, nếu không ổn thì bỏ khỏi demo live và chỉ để trong video |
| Báo cáo theo khung 7 chương: bài toán, dữ liệu, kiến trúc, hiện thực, thực nghiệm, an toàn và vận hành, kết luận đối chiếu tiêu chí ở chương 1 | B | Bản PDF 20–30 trang; chương 2 khai báo dữ liệu là mô phỏng; chương 6 có ít nhất 10 dòng (credential trong file env, lịch DAG, phục hồi từ checkpoint) |
| Trích 6 tài liệu chuẩn của môn, có chương/trang, cạnh các bài nghiên cứu về bảo trì dự đoán | B | Mỗi khối trong sơ đồ kiến trúc có một câu lý do và một tham chiếu |
| Phụ lục: khai báo phạm vi dùng công cụ AI; bảng phân công đóng góp có chữ ký | A, B | Có trong báo cáo |
| Slide 10–12 trang, trang cuối là "3 kết quả chính" | A, B | Tập trình bày bấm giờ 2 lần, không quá 12 phút |
| Giảng chéo: mỗi người trình bày lại phần của người kia | A, B | Mỗi người trả lời được câu hỏi về mọi khối trong sơ đồ |
| Gắn tag `final` cho repo | A | Tag có trên remote |
| README hướng dẫn dựng lại | B | Một thành viên làm theo README trên máy khác được |

Lưu ý cho báo cáo: mọi bài nghiên cứu phải được đọc toàn văn trước khi trích; số liệu thực nghiệm chỉ lấy từ lần chạy thật của nhóm.

## 6. Thứ tự cắt giảm khi trễ

Cắt từ trên xuống. Mục cuối không được cắt vì là phần đề yêu cầu trực tiếp.

1. Ba ô Grafana không bắt buộc.
2. Đo riêng từng tập con của C-MAPSS.
3. Lỗi chèn loại "Bản tin trùng" và bước khử trùng.
4. Chỉ số đánh giá Lệnh bảo trì (giữ việc sinh lệnh).
5. Dùng lại FD001 và FD003 (một Điều kiện vận hành), bỏ FD002 và FD004.
6. **Không cắt:** Kafka ≥ 500 events/giây; làm sạch và đặc trưng cửa sổ trượt trên luồng; cả hai mô hình GBT (đề ghi "mô hình phân lớp", còn mô hình hồi quy cho thời điểm đề xuất bảo trì); huấn luyện lại có Cổng kiểm định bằng Airflow.

## 7. Câu hỏi cần hỏi giảng viên trước khi xong Giai đoạn 0

- 500 events/giây đo ở đâu?
- Spark chạy trên một máy có được chấp nhận không, hay phải có nhiều worker?
- Tiêu chí chấm: phần nào nặng điểm nhất?
- "Mô hình phân lớp ước lượng RUL" hiểu là phân lớp, hồi quy, hay cả hai?
- Dùng dữ liệu C-MAPSS (không có cảm biến độ rung) có được không?

Câu trả lời có thể thay đổi kế hoạch: nếu phải có nhiều worker cho cả job luồng, profile cụm ở giai đoạn 5 phải dựng từ giai đoạn 0 và chạy thường trực.
