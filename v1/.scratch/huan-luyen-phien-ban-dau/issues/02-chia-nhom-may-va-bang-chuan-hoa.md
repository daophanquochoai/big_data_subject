# 02: Chia nhóm Máy và bảng thống kê chuẩn hóa

**What to build:** Chạy job chuẩn bị dữ liệu một lần thì Thư mục mô hình có ba danh sách Máy (nhóm huấn luyện gốc 70%, nhóm kiểm định 10%, nhóm phát lại 20%) và bảng thống kê chuẩn hóa. Phép chia thực hiện theo Máy trên cả bốn tập con, với hạt giống cố định. Điều kiện vận hành suy ra bằng cách làm tròn ba cột thiết lập. Bảng thống kê (trung bình và độ lệch chuẩn của 16 cảm biến trong 6 điều kiện) chỉ tính từ nhóm huấn luyện gốc và nằm ngoài mọi phiên bản mô hình. Job tự dừng với lỗi khi kết quả sai.

Spec: `../spec.md`.

**Blocked by:** 01

**Status:** done

- [x] Ba nhóm không có Máy chung và cộng lại đủ 709 Máy; job dừng với lỗi nếu không thỏa
- [x] Cỡ ba nhóm xấp xỉ 496 / 71 / 142 Máy
- [x] Chạy lại job cho đúng ba danh sách cũ
- [x] Làm tròn ba cột thiết lập cho ra đúng 6 Điều kiện vận hành trên toàn bộ tập train
- [x] Bảng thống kê có đúng 6 × 16 ô, không ô nào có độ lệch chuẩn bằng 0; job dừng với lỗi nếu không thỏa
- [x] Sau khi chuẩn hóa nhóm huấn luyện gốc bằng bảng này, trung bình mỗi cảm biến trong mỗi điều kiện xấp xỉ 0
- [x] Danh sách nhóm phát lại đọc được mà không cần Spark, để Bộ phát lại dùng
