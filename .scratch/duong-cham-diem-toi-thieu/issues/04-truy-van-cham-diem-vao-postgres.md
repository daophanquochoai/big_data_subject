# 04: Truy vấn chấm điểm ghi dự đoán vào Postgres

**What to build:** Lệnh dựng hệ thống có thêm Postgres và job luồng. Job luồng là một ứng dụng Spark chạy trên cụm, dùng tối đa 2 core (mỗi executor 1 core), khởi động sau khi bước khởi tạo thoát thành công. Nó có một truy vấn: đọc `sensor.raw` từ offset mới nhất, phân tích JSON theo lược đồ cố định và bỏ Bản tin không phân tích được, đặt watermark 10 giây trên `event_time`, chuẩn hóa và tính đặc trưng cửa sổ trượt bằng đúng hàm mà job huấn luyện dùng, bỏ cửa sổ dưới 20 Bản tin, rồi ở chế độ append đưa từng lô vào `foreachBatch`. Trong đó job đọc con trỏ Mô hình đang dùng, nạp hai mô hình nếu phiên bản khác lần trước, áp mô hình hồi quy và mô hình phân lớp, và ghi thêm vào bảng dự đoán: mã máy, cuối cửa sổ, Chu kỳ lớn nhất trong cửa sổ, RUL dự đoán, xác suất Sắp hỏng, phiên bản mô hình, thời điểm ghi. Bảng được tạo tự động khi Postgres khởi động lần đầu, với cột và chỉ mục như bảng trong spec. Mật khẩu Postgres lấy từ biến môi trường có giá trị mặc định.

Image có sẵn thư viện Kafka cho Structured Streaming đúng bản Spark và driver JDBC của Postgres; job không tải gì từ mạng lúc chạy. Checkpoint nằm trên một volume của Docker gắn vào driver và hai worker. Số partition khi shuffle của job luồng đặt bằng số core của nó. Job không dùng UDF Python.

Ticket này kiểm chứng ba rủi ro: hàm đặc trưng chạy được trên luồng ở chế độ append; áp `PipelineModel` trong `foreachBatch` trên cụm với mô hình đọc từ thư mục gắn chung; executor ghi được trạng thái lên volume checkpoint. Nếu cửa sổ trượt ở chế độ append không cho dự đoán đều mỗi 5 giây, ghi lại hiện tượng và dừng để quyết định; không tự chuyển sang tính đặc trưng trong `foreachBatch`.

Spec: `../spec.md`.

**Blocked by:** 03

**Status:** ready-for-agent

- [ ] Kiểm thử: cùng một tập Bản tin dựng tay đi qua hàm đặc trưng ở chế độ tĩnh và ở chế độ luồng (append, có watermark) cho cùng các dòng đặc trưng, xét trên các cửa sổ đã đóng
- [ ] Lược đồ Bản tin trên luồng khai báo cạnh lược đồ đọc file C-MAPSS, tên cột chỉ có một nguồn
- [ ] Bảng dự đoán tồn tại ngay sau khi dựng, không có bước tạo tay
- [ ] Giao diện master hiện ứng dụng job luồng đang chạy với 2 core, mỗi worker một executor
- [ ] Với 500 Máy ảo, sau vài phút: trong một phút bất kỳ số Máy ảo có dự đoán xấp xỉ 500 và mỗi máy có khoảng 12 dự đoán
- [ ] Xác suất Sắp hỏng nằm trong khoảng 0–1; cột phiên bản bằng phiên bản trong con trỏ Mô hình đang dùng. RUL dự đoán ghi giá trị thô của GBT, không kẹp (quyết định 14/10/2026); đo được từ −16 đến 153
- [ ] Theo dõi một Máy ảo tới cuối vòng đời: RUL dự đoán giảm dần và xác suất Sắp hỏng tăng dần
- [ ] `written_at − window_end` ổn định trong 10 phút, không tăng dần; ghi lại giá trị điển hình
- [ ] Gửi tay một Bản tin sai định dạng vào `sensor.raw`: truy vấn không dừng
- [ ] Job luồng không tải gói nào từ mạng khi khởi động
- [ ] Dừng rồi dựng lại hệ thống: job luồng chạy tiếp từ checkpoint, không lỗi
