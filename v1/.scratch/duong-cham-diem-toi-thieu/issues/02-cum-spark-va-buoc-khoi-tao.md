# 02: Cụm Spark và bước khởi tạo tự động

**What to build:** Một lệnh `docker compose up` dựng một cụm Spark standalone gồm một master và hai worker (mỗi worker 2 core, 2 GB), cùng một bước khởi tạo chạy một lần rồi thoát. Khi con trỏ Mô hình đang dùng chưa tồn tại, bước khởi tạo chia nhóm Máy, tính bảng thống kê chuẩn hóa và huấn luyện phiên bản đầu tiên trên 20% nhóm huấn luyện gốc; khi con trỏ đã có, nó thoát ngay với mã thành công. Bước khởi tạo chạy ở chế độ một tiến trình, không gửi lên cụm. Master, worker và bước khởi tạo dùng chung image của dự án; mã, dữ liệu gốc và Thư mục mô hình được gắn từ máy vào cùng một đường dẫn ở mọi container. Hàm tạo phiên Spark dùng chung lấy địa chỉ master từ biến môi trường, mặc định là chế độ một tiến trình như hiện nay, để cùng một job chạy được trên cụm lẫn một tiến trình.

Ticket này kiểm chứng rủi ro: master và worker khởi động được từ PySpark cài bằng pip. Nếu không được, dùng image Spark chính thức cùng bản cho master và worker, giữ image của dự án cho driver, bảo đảm phiên bản Python của hai image khớp nhau, và ghi lại lựa chọn.

Spec: `../spec.md`.

**Blocked by:** 01

**Status:** ready-for-agent

- [ ] Từ máy chưa có Thư mục mô hình, một lệnh dựng xong; bước khởi tạo thoát với mã thành công; Thư mục mô hình có ba nhóm Máy, bảng thống kê chuẩn hóa, một phiên bản và con trỏ trỏ tới nó
- [ ] File số đo của phiên bản đó ghi tỷ lệ 0,2
- [ ] Dừng rồi dựng lại: bước khởi tạo thoát trong vài giây, không tạo phiên bản mới, con trỏ không đổi
- [ ] Bước khởi tạo lỗi (ví dụ thiếu dữ liệu gốc) thì thoát với mã lỗi và thông báo đọc được
- [ ] Giao diện master mở được từ trình duyệt trên máy và hiện 2 worker còn sống, mỗi worker 2 core và 2 GB
- [ ] Một job có sẵn (đọc thử C-MAPSS) chạy trên cụm khi đặt biến môi trường master: giao diện master ghi nhận ứng dụng đã hoàn thành, và job cho đúng 160.359 Bản tin, 709 Máy
- [ ] Không đặt biến môi trường master: các lệnh trong README cũ và bộ kiểm thử chạy như trước
- [ ] Worker đọc được dữ liệu gốc và Thư mục mô hình qua thư mục gắn chung (job trên cụm ở tiêu chí trên chứng minh điều này cho dữ liệu gốc)
- [ ] Ghi lại lựa chọn image cho master và worker, và nếu phải dùng phương án lùi thì ghi lý do
