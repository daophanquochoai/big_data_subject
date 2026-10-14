# 01: Image Docker đọc được C-MAPSS bằng Spark

**What to build:** Từ một máy chỉ có Docker, thành viên nhóm build được image của dự án (Python, Java, PySpark 4.1.3) và chạy được hai lệnh trong container: một lệnh đọc tập train FD001 theo lược đồ 26 cột của Bản tin và in số Bản tin, một lệnh chạy bộ kiểm thử. Mã, dữ liệu gốc và Thư mục mô hình được gắn từ máy vào container. Lược đồ (tên 26 cột, danh sách 16 cảm biến mang thông tin, mã máy ghép từ tên tập và số máy) nằm trong mô-đun dùng chung để các phiếu sau dùng lại.

Spec: `../spec.md`.

**Blocked by:** None (can start immediately)

**Status:** done

- [x] Build image thành công; phiên bản PySpark thực dùng được ghi lại (nếu 4.1.3 không cài được thì hạ xuống bản vá gần nhất và ghi rõ)
- [x] Lệnh đọc tập train FD001 in đúng 20.631 Bản tin và 100 Máy
- [x] Đọc cả bốn tập train cho tổng 160.359 Bản tin và 709 Máy, mã máy không trùng giữa các tập
- [x] Danh sách cảm biến mang thông tin có đúng 16 phần tử, không chứa cảm biến 1, 5, 16, 18, 19
- [x] Một lệnh chạy bộ kiểm thử trong container và kết thúc xanh
- [x] File ghi từ trong container ra Thư mục mô hình còn lại trên máy sau khi container thoát
- [x] Có hướng dẫn ngắn nêu ba lệnh: build, chạy job, chạy kiểm thử
