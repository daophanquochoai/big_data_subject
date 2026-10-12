# Nền tảng bảo trì dự đoán cho IoT công nghiệp

Hệ thống theo dõi luồng số đo cảm biến của các máy, dự đoán thời điểm hỏng và đề xuất lịch bảo trì. Luồng cảm biến là giả lập, không có thiết bị thật.

## Language

### Máy và số đo

**Máy**:
Một động cơ được theo dõi riêng, có vòng đời từ lúc bắt đầu chạy đến lúc hỏng.
_Avoid_: thiết bị, unit, engine, device

**Máy ảo**:
Một Máy được tạo ra bằng cách nhân bản vòng đời của một máy trong bộ dữ liệu gốc để tăng lưu lượng giả lập.
_Avoid_: máy giả, bản sao

**Chu kỳ**:
Đơn vị thời gian vận hành của một Máy; mỗi Chu kỳ sinh ra đúng một Bản tin.
_Avoid_: bước, tick, giờ

**Bản tin**:
Tập số đo của tất cả cảm biến trên một Máy tại một Chu kỳ.
_Avoid_: event, message, gói tin, record

**Điều kiện vận hành**:
Một trong sáu chế độ hoạt động mà Máy đang ở khi phát một Bản tin; số đo cảm biến chỉ so sánh được với nhau trong cùng một Điều kiện vận hành.
_Avoid_: chế độ, operating setting, regime

**Lỗi chèn**:
Sai lệch được cố ý đưa vào luồng giả lập: nhiễu, Bản tin bị mất, hoặc Bản tin đến trễ.
_Avoid_: lỗi giả, noise

### Dự đoán

**RUL**:
Số Chu kỳ còn lại trước khi một Máy hỏng.
_Avoid_: tuổi thọ còn lại, thời gian còn lại

**Sắp hỏng**:
Trạng thái của một Máy khi được dự đoán sẽ hỏng trong N Chu kỳ tới.
_Avoid_: nguy hiểm, bất thường, lỗi

**Mô hình đang dùng**:
Mô hình hiện được dùng để dự đoán trên luồng; chỉ bị thay khi mô hình mới vượt qua Cổng kiểm định.
_Avoid_: mô hình production, mô hình hiện tại, champion

**Cổng kiểm định**:
Phép so sánh mô hình vừa huấn luyện lại với Mô hình đang dùng trên cùng tập kiểm định, quyết định có thay hay không.
_Avoid_: validation, bước đánh giá

### Bảo trì

**Lệnh bảo trì**:
Đề xuất bảo trì cho một Máy Sắp hỏng, gồm RUL dự đoán và ngày đề xuất bảo trì.
_Avoid_: lịch bảo trì, ticket, cảnh báo

**Khoảng an toàn**:
Số Chu kỳ trừ bớt khỏi RUL dự đoán khi tính ngày đề xuất của Lệnh bảo trì.
_Avoid_: buffer, margin
