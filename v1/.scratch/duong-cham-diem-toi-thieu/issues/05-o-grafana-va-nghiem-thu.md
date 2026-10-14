# 05: Ô Grafana và nghiệm thu lát 1

**What to build:** Lệnh dựng hệ thống có thêm Grafana với nguồn dữ liệu Postgres và một bảng điều khiển khai báo bằng file trong repo. Mở trình duyệt là thấy một ô vẽ RUL dự đoán theo thời gian của một số ít Máy ảo đang có dự đoán gần nhất, trong 15 phút gần đây, không phải bấm cấu hình gì. Mật khẩu Grafana lấy từ biến môi trường có giá trị mặc định.

Sau đó nghiệm thu cả lát 1 trên hệ thống dựng từ máy sạch với 500 Máy ảo, chạy 10 phút, theo danh sách nghiệm thu của spec. Đo RAM thật của từng container bằng `docker stats`. Ghi kết quả vào tài liệu: Mục 13 của tài liệu kiến trúc được cập nhật cho từng rủi ro đã kiểm chứng (cụm khởi động từ image của dự án, chấm điểm trong `foreachBatch` trên cụm, checkpoint trên volume, thông lượng của Bộ phát lại, RAM) và bảng RAM đo được thay cho con số ước tính; `docs/plan.md` đánh dấu lát 1 đã xong. README có lệnh dựng, địa chỉ các giao diện (master của Spark, Grafana) và các câu truy vấn kiểm tra.

Phiên bản học đủ còn lại trong Thư mục mô hình của máy phát triển phải được người làm xóa tay một lần trước khi nghiệm thu, để phiên bản đầu tiên là bản học 20%. Không có mã nào tự xóa Thư mục mô hình.

Spec: `../spec.md`.

**Blocked by:** 04

**Status:** ready-for-agent

- [ ] Sau khi dựng, mở Grafana thấy bảng điều khiển có sẵn; ô RUL có dữ liệu sống và tự làm mới
- [ ] Đường RUL của một Máy ảo gần cuối vòng đời đi xuống thấy được trên ô
- [ ] Xóa volume của Grafana rồi dựng lại: nguồn dữ liệu và bảng điều khiển vẫn có
- [ ] Nghiệm thu từ máy sạch (không Thư mục mô hình, không volume): một lệnh dựng, không sửa tay; mọi dịch vụ sống sau 10 phút
- [ ] Trong 10 phút đó: Bộ phát lại ≥ 500 events/giây không cảnh báo trễ nhịp; mỗi Máy ảo có khoảng 12 dự đoán mỗi phút; `written_at − window_end` không tăng dần
- [ ] Dừng rồi dựng lại: bước khởi tạo thoát ngay, job luồng chạy tiếp, ô Grafana có dữ liệu trở lại
- [ ] Có bảng RAM của từng container và tổng, kèm kết luận Airflow ở lát 3 bật thường trực được hay chỉ bật khi chạy DAG
- [ ] Mục 13 của tài liệu kiến trúc ghi kết quả từng rủi ro đã kiểm chứng; các con số ước tính về RAM trong tài liệu được thay bằng số đo
- [ ] README có lệnh dựng, địa chỉ giao diện và các câu truy vấn kiểm tra; `docs/plan.md` đánh dấu lát 1 đã xong
- [ ] Bộ kiểm thử xanh
