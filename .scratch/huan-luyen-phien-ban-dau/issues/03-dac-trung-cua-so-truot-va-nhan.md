# 03: Đặc trưng cửa sổ trượt và nhãn, có kiểm thử

**What to build:** Mô-đun dùng chung có các hàm công khai biến Bản tin thành đặc trưng và nhãn. Hàm đặc trưng nhận một DataFrame Bản tin và bảng thống kê chuẩn hóa, suy ra Điều kiện vận hành, chuẩn hóa 16 cảm biến, rồi gom theo Máy và cửa sổ trượt 30 giây bước 5 giây trên `event_time`; mỗi dòng kết quả gồm Máy, cuối cửa sổ, tuổi Máy (Chu kỳ lớn nhất), số Bản tin, và trung bình cùng độ lệch chuẩn của 16 cảm biến (33 đặc trưng tính cả tuổi Máy). Hàm chỉ dùng gom theo cửa sổ thời gian, không dùng hàm cửa sổ theo hàng, để job luồng gọi lại nguyên vẹn. Hàm nhãn nhận Bản tin của các Máy đã chạy tới lúc hỏng và trả về RUL chặn trên ở 125 cùng nhãn Sắp hỏng (RUL thật ≤ 60) theo Máy và Chu kỳ. Dữ liệu ngoại tuyến được gán `event_time` giả bằng Chu kỳ × 1 giây. Các ngưỡng là hằng số có tên.

Kiểm thử tự dựng một Máy vài chục Bản tin và một bảng thống kê nhỏ, nên phiếu này không cần kết quả của phiếu 02.

Spec: `../spec.md`.

**Blocked by:** 01

**Status:** done

- [x] Kiểm thử: trung bình và độ lệch chuẩn của một cửa sổ đúng với giá trị tính tay
- [x] Kiểm thử: hai Bản tin cùng số đo thô nhưng khác Điều kiện vận hành cho giá trị chuẩn hóa khác nhau
- [x] Kiểm thử: Bản tin cuối của Máy có RUL bằng 0
- [x] Kiểm thử: RUL thật lớn hơn 125 bị chặn về 125
- [x] Kiểm thử: nhãn Sắp hỏng bằng 1 tại RUL thật 60 và bằng 0 tại RUL thật 61
- [x] Kết quả có cột số Bản tin trong cửa sổ; việc bỏ cửa sổ dưới 20 Bản tin do bên gọi quyết định, không nằm trong hàm đặc trưng
- [x] Hàm đặc trưng không dùng `lag`, `lead` hay hàm cửa sổ theo hàng
- [x] Bộ kiểm thử chạy xanh trong image của dự án
