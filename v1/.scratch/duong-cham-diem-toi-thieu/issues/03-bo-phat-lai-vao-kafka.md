# 03: Bộ phát lại đưa 500 Máy ảo vào Kafka

**What to build:** Lệnh dựng hệ thống có thêm một broker Kafka chế độ KRaft và Bộ phát lại. Bộ phát lại là một tiến trình Python không dùng Spark, khởi động sau khi bước khởi tạo thoát thành công và Kafka sẵn sàng. Nó luôn giữ N Máy ảo đang sống (N là tham số, mặc định 500), mỗi giây mỗi máy phát một Bản tin JSON vào topic `sensor.raw` với mã máy làm khóa. Mỗi Máy ảo có mã mới dạng số tăng dần, chạy theo vòng đời của một Máy ngẫu nhiên trong nhóm phát lại, bắt đầu ở Chu kỳ ngẫu nhiên lúc hệ thống khởi động, và khi hết vòng đời được thay bằng một Máy ảo mới bắt đầu từ Chu kỳ 1. Số đo của 16 cảm biến mang thông tin được cộng nhiễu Gauss ở từng Bản tin, độ lệch bằng một hệ số (tham số, mặc định 0,1) nhân độ lệch chuẩn của cảm biến đó trong Điều kiện vận hành của Bản tin; ba cột thiết lập và năm cảm biến còn lại giữ nguyên. `event_time` là thời điểm phát. Bộ phát lại in thông lượng thực tế mỗi 10 giây và cảnh báo khi một nhịp kéo dài quá một giây.

Phần quyết định nội dung (trạng thái đội Máy ảo và phép "tiến một nhịp" trả về các Bản tin của nhịp đó) tách khỏi phần gửi Kafka và phần chờ đồng hồ, nhận nguồn ngẫu nhiên và thời điểm từ bên ngoài, để kiểm thử được mà không cần broker.

Topic `sensor.raw` có 3 partition, tạo tự động nhờ số partition mặc định của broker đặt bằng 3. Chưa có sự kiện hỏng, Lỗi chèn hay nhật ký.

Ticket này kiểm chứng rủi ro: vòng lặp Python đạt 500 events/giây. Nếu không đạt dù đã gửi theo lô, chạy hai tiến trình phát.

Spec: `../spec.md`.

**Blocked by:** 02

**Status:** ready-for-agent

- [ ] Kiểm thử phép "tiến một nhịp" với nguồn ngẫu nhiên cố định và vài vòng đời ngắn dựng tay: mỗi nhịp cho đúng một Bản tin cho mỗi Máy ảo sống, và số Máy ảo sống không đổi qua nhiều nhịp
- [ ] Kiểm thử: Chu kỳ của một Máy ảo tăng 1 mỗi nhịp; Máy ảo hết vòng đời được thay bằng mã chưa từng dùng, bắt đầu từ Chu kỳ 1
- [ ] Kiểm thử: ba cột thiết lập bằng đúng giá trị nguồn; số đo của cảm biến mang thông tin lệch khỏi nguồn; Bản tin có đủ các trường của lược đồ ở Mục 5 của tài liệu kiến trúc
- [ ] Chỉ vòng đời của nhóm phát lại được dùng làm nguồn
- [ ] Sau khi dựng, topic `sensor.raw` có 3 partition; đọc thử vài Bản tin thấy JSON đúng lược đồ, khóa là mã máy, và mọi Bản tin của một Máy ảo nằm trong một partition
- [ ] Với N = 500, Bộ phát lại in thông lượng ≥ 500 events/giây liên tục trong 10 phút, không có cảnh báo trễ nhịp; số Bản tin Kafka nhận trong 10 phút khớp con số đó
- [ ] Đổi N bằng tham số (ví dụ 20) thì thông lượng đổi theo
- [ ] Dừng rồi dựng lại hệ thống: Bộ phát lại chạy lại được mà không cần dọn tay
