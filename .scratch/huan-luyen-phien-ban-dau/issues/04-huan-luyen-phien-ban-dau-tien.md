# 04: Huấn luyện phiên bản mô hình đầu tiên

**What to build:** Chạy job huấn luyện một lần thì Thư mục mô hình có một phiên bản mới đặt tên theo thời điểm, gồm mô hình hồi quy RUL và mô hình phân lớp Sắp hỏng, một file số đo, và con trỏ Mô hình đang dùng. Job tính đặc trưng và nhãn cho nhóm huấn luyện gốc và nhóm kiểm định bằng mô-đun dùng chung, bỏ cửa sổ dưới 20 Bản tin, gán cho mỗi cửa sổ nhãn tại Chu kỳ lớn nhất của nó, rồi huấn luyện hai mô hình GBT của Spark MLlib trên cùng 33 đặc trưng, chung cho cả bốn tập con. Mỗi mô hình là một `PipelineModel` gồm bước ghép vectơ và bước GBT. Tham số cố định và có tên: 50 vòng, độ sâu 5, bước 0,1, một hạt giống. Số đo lấy trên nhóm kiểm định. Con trỏ chỉ được tạo khi chưa tồn tại, bằng cách ghi file tạm rồi đổi tên; job không bao giờ ghi đè con trỏ đã có.

Spec: `../spec.md`.

**Blocked by:** 02, 03

**Status:** done

- [x] Thư mục mô hình đúng cấu trúc ở Mục 9 của tài liệu kiến trúc: thư mục phiên bản chứa mô hình hồi quy, mô hình phân lớp và file số đo
- [x] Job nạp lại cả hai mô hình vừa lưu và dừng với lỗi nếu không nạp được
- [x] File số đo có RMSE của mô hình hồi quy; precision, recall, F1 của mô hình phân lớp; số Máy và số cửa sổ của tập huấn luyện và nhóm kiểm định; tham số huấn luyện
- [x] File số đo có RMSE của dự đoán hằng số (trung bình RUL của tập huấn luyện) trên nhóm kiểm định, và RMSE của mô hình thấp hơn rõ rệt; nếu không, kiểm tra bước chuẩn hóa trước tiên
- [x] Không Máy nào của nhóm kiểm định hay nhóm phát lại nằm trong tập huấn luyện
- [x] Lần chạy đầu tạo con trỏ trỏ tới phiên bản vừa huấn luyện
- [x] Lần chạy thứ hai tạo thêm một thư mục phiên bản mới và giữ nguyên con trỏ
- [x] Hai lần chạy liên tiếp cho cùng số đo
