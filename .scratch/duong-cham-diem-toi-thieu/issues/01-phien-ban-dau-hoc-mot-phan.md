# 01: Phiên bản đầu tiên học một phần nhóm huấn luyện gốc

**What to build:** Job huấn luyện nhận một tham số tỷ lệ cho biết đem học bao nhiêu phần của nhóm huấn luyện gốc. Mặc định 1,0 giữ nguyên hành vi hiện tại. Với tỷ lệ nhỏ hơn 1, các Máy được chọn bằng cách xáo danh sách nhóm huấn luyện gốc với hạt giống cố định rồi lấy phần đầu; không cắt danh sách đã sắp xếp, vì như thế chỉ lấy được Máy của FD001 và mô hình không thấy đủ sáu Điều kiện vận hành. Bảng thống kê chuẩn hóa và nhóm kiểm định không đổi. File số đo của phiên bản ghi tỷ lệ đã dùng. Mục đích: phiên bản đầu tiên của hệ thống học 20% để lần huấn luyện lại ở lát 3 thắng Cổng kiểm định một cách chắc chắn, còn lát 5 vẫn huấn luyện được một phiên bản học đủ bằng cùng lệnh.

Spec: `../spec.md`.

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] Chạy với tỷ lệ 0,2: file số đo ghi tỷ lệ 0,2 và khoảng 99 Máy trong tập huấn luyện
- [ ] Các Máy được chọn ở tỷ lệ 0,2 thuộc cả bốn tập con và phủ đủ sáu Điều kiện vận hành
- [ ] Hai lần chạy liên tiếp với cùng tỷ lệ chọn cùng các Máy và cho cùng số đo
- [ ] Chạy không truyền tỷ lệ: 496 Máy trong tập huấn luyện, số đo trùng với phiên bản học đủ hiện có (RMSE khoảng 18,7 trên nhóm kiểm định)
- [ ] Phiên bản học 20% vẫn có RMSE thấp hơn dự đoán hằng số trên nhóm kiểm định, và cao hơn phiên bản học đủ; ghi lại hai con số, vì khoảng cách này quyết định lần huấn luyện lại ở lát 3 có thắng rõ hay không
- [ ] Nhóm kiểm định dùng để đo không đổi theo tỷ lệ
- [ ] Kiểm thử hiện có vẫn xanh
