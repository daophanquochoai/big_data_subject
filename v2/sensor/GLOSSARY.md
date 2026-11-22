# Bộ giả lập cảm biến

Sinh luồng Bản tin của một đội Máy ảo từ vòng đời C-MAPSS, có Lỗi chèn và đáp án, để thử phần xử lý Spark phía sau.

## Máy và vòng đời

**Máy**:
Một động cơ được theo dõi riêng, có vòng đời từ lúc bắt đầu chạy đến lúc hỏng.
_Avoid_: động cơ, unit, engine

**Máy nguồn**:
Một Máy có thật trong tập train của C-MAPSS, dùng làm nguyên liệu để sinh Máy ảo.
_Avoid_: máy gốc, source, base

**Máy ảo**:
Một Máy do bộ giả lập sinh ra từ một hoặc hai Máy nguồn theo một Phương pháp sinh; mã không bao giờ lặp lại.
_Avoid_: máy giả, virtual machine, VM

**Vòng đời**:
Toàn bộ chuỗi Chu kỳ của một Máy, từ Chu kỳ 1 đến Chu kỳ hỏng; Máy ảo có trọn Vòng đời ngay lúc ra đời.
_Avoid_: lifecycle, life, chuỗi

**Phương pháp sinh**:
Cách tạo Vòng đời của Máy ảo từ Máy nguồn: `gauss`, `warp`, `blend` hoặc `parametric`.
_Avoid_: generator, method, kiểu sinh

**Đội máy**:
Tập N Máy ảo đang sống; Máy ảo hỏng được thay ngay bằng Máy ảo mới.
_Avoid_: fleet, cụm máy

**Tập con**:
Một trong bốn phần FD001–FD004 của C-MAPSS, khác nhau ở số Điều kiện vận hành và số kiểu hỏng.
_Avoid_: subset, bộ dữ liệu

**Nhóm phát lại**:
Phần Máy nguồn mà phần Spark để riêng cho luồng, để mô hình không thấy trước dữ liệu bộ giả lập phát.
_Avoid_: replay group, nhóm test

## Đo và phát

**Chu kỳ**:
Đơn vị thời gian vận hành của một Máy; mỗi Chu kỳ sinh đúng một Bản tin.
_Avoid_: cycle, bước

**Bản tin**:
Tập số đo của mọi cảm biến trên một Máy tại một Chu kỳ, kèm đáp án.
_Avoid_: message, reading, event, record

**Đáp án**:
Phần của Bản tin chỉ dành cho đánh giá: RUL thật, Phương pháp sinh và loại Lỗi chèn; phần xử lý không được đọc.
_Avoid_: truth, nhãn

**Điều kiện vận hành**:
Một trong sáu chế độ hoạt động của Máy khi phát một Bản tin; số đo chỉ so sánh được trong cùng một điều kiện.
_Avoid_: operating condition, chế độ

**Cảm biến mang thông tin**:
Một trong 16 cảm biến có số đo thay đổi theo mức xuống cấp; năm cảm biến còn lại gần như hằng số.
_Avoid_: informative sensor, cảm biến hữu ích

**RUL**:
Số Chu kỳ còn lại trước khi một Máy hỏng; bằng 0 ở Chu kỳ cuối.
_Avoid_: tuổi thọ còn lại, remaining life

**Nhịp**:
Một lượt phát của Đội máy, mỗi 100 ms; mọi Bản tin của một Nhịp mang cùng thời điểm.
_Avoid_: tick, frame

**Sự kiện hỏng**:
Thông báo một Máy ảo vừa phát xong Chu kỳ cuối, kèm Phương pháp sinh và Máy nguồn của nó.
_Avoid_: failure, machine.failed

**Lỗi chèn**:
Sai lệch cố ý đưa vào luồng: giá trị sai, Bản tin mất, đến trễ hoặc trùng.
_Avoid_: fault, lỗi giả, nhiễu

## Điều khiển

**Cấu hình**:
Bộ tham số hiện hành của bộ giả lập: số máy, tốc độ, nhiễu, tỷ lệ Phương pháp sinh, Lỗi chèn và hạt giống.
_Avoid_: config, settings

**Kịch bản**:
Một Cấu hình được lưu với tên, nạp lại để chạy lại đúng một tình huống.
_Avoid_: scenario, preset, profile

**Tạo lại**:
Dựng lại Đội máy từ đầu theo Cấu hình và hạt giống hiện hành; cùng hạt giống cho cùng chuỗi Bản tin.
_Avoid_: reset, khởi động lại

**Xem trước**:
Sinh thử một Máy ảo bằng nguồn ngẫu nhiên riêng, không ảnh hưởng Đội máy đang chạy.
_Avoid_: preview, chạy thử
