# Spec: Huấn luyện phiên bản mô hình đầu tiên

Status: ready-for-agent

Thuật ngữ in hoa (Máy, Bản tin, Chu kỳ, RUL, Sắp hỏng, Điều kiện vận hành, Thư mục mô hình, Mô hình đang dùng) theo Mục 15 của `docs/architecture.md`.

## Problem Statement

Hệ thống bảo trì dự đoán mới chỉ có bản thiết kế. Chưa có mô hình nào, nên nhóm chưa biết thiết kế đặc trưng (chuẩn hóa theo Điều kiện vận hành, cửa sổ trượt 30 Chu kỳ) có cho ra dự đoán RUL dùng được hay không. Job luồng, Lệnh bảo trì và vòng huấn luyện lại đều cần một Mô hình đang dùng mới bắt đầu làm được, và nhánh A cần danh sách nhóm phát lại để viết Bộ phát lại.

## Solution

Từ dữ liệu C-MAPSS đã tải về, hai lệnh chạy trong Docker cho ra một Thư mục mô hình hoàn chỉnh: bảng thống kê chuẩn hóa, một phiên bản gồm mô hình hồi quy RUL và mô hình phân lớp Sắp hỏng, con trỏ tới phiên bản đó, và một file số đo trên nhóm kiểm định. Phần chuẩn hóa, tính đặc trưng và tính nhãn nằm trong một mô-đun dùng chung mà job luồng sẽ gọi lại nguyên vẹn.

## User Stories

1. Là thành viên nhánh B, tôi muốn chia các Máy train của cả bốn tập con thành nhóm huấn luyện gốc (70%), nhóm kiểm định (10%) và nhóm phát lại (20%), để mỗi nhóm phục vụ đúng một mục đích.
2. Là thành viên nhánh B, tôi muốn phép chia thực hiện theo Máy chứ không theo Bản tin, để không có Máy nào nằm ở hai nhóm.
3. Là thành viên nhánh B, tôi muốn phép chia dùng hạt giống cố định, để chạy lại cho đúng ba nhóm cũ.
4. Là thành viên nhánh B, tôi muốn mỗi vòng đời nguồn được định danh bằng cặp (tập, số máy), để Máy số 1 của FD001 không lẫn với Máy số 1 của FD002.
5. Là thành viên nhánh A, tôi muốn danh sách nhóm phát lại được xuất ra file, để Bộ phát lại biết lấy vòng đời nào.
6. Là thành viên nhánh B, tôi muốn danh sách nhóm kiểm định được lưu lại, để Cổng kiểm định sau này đo trên đúng nhóm đó.
7. Là thành viên nhánh B, tôi muốn Điều kiện vận hành được suy ra bằng cách làm tròn ba cột thiết lập, để mỗi Bản tin thuộc đúng một trong sáu điều kiện.
8. Là thành viên nhánh B, tôi muốn bảng thống kê chuẩn hóa (trung bình và độ lệch chuẩn của 16 cảm biến trong 6 điều kiện) được tính chỉ từ nhóm huấn luyện gốc, để nhóm kiểm định không rò rỉ vào mô hình.
9. Là thành viên nhánh B, tôi muốn bảng thống kê chuẩn hóa được lưu riêng, ngoài mọi phiên bản mô hình, để nó không đổi khi mô hình thay.
10. Là thành viên nhánh B, tôi muốn lệnh chuẩn bị dữ liệu dừng với lỗi nếu bảng không đủ 6 × 16 ô hoặc ba nhóm có Máy chung, để lỗi dữ liệu không âm thầm đi vào mô hình.
11. Là thành viên nhánh B, tôi muốn năm cảm biến hằng số (1, 5, 16, 18, 19) bị loại ở một chỗ duy nhất, để danh sách 16 cảm biến không bị chép ra nhiều nơi.
12. Là thành viên nhánh B, tôi muốn số đo được chuẩn hóa theo Điều kiện vận hành trước khi tính đặc trưng, để chênh lệch giữa các điều kiện không lấn át tín hiệu xuống cấp.
13. Là thành viên nhánh B, tôi muốn đặc trưng là trung bình và độ lệch chuẩn của 16 cảm biến đã chuẩn hóa trong cửa sổ trượt 30 giây bước 5 giây theo từng Máy, cộng tuổi Máy, để có đúng 33 cột như thiết kế.
14. Là thành viên nhánh B, tôi muốn mỗi cửa sổ kèm số Bản tin của nó và cửa sổ dưới 20 Bản tin bị bỏ, để Máy mới khởi động không cho ra đặc trưng nhiễu.
15. Là thành viên nhánh A, tôi muốn hàm tính đặc trưng nhận cả DataFrame tĩnh lẫn DataFrame luồng, để job luồng dùng lại mà không viết bản thứ hai.
16. Là thành viên nhánh B, tôi muốn Bản tin trong file được gán `event_time` giả bằng Chu kỳ × 1 giây, để cửa sổ theo thời gian áp được lên dữ liệu ngoại tuyến.
17. Là thành viên nhánh B, tôi muốn RUL của một Bản tin train bằng Chu kỳ cuối của Máy trừ Chu kỳ hiện tại, để Bản tin cuối có RUL bằng 0.
18. Là thành viên nhánh B, tôi muốn nhãn RUL bị chặn trên ở 125, để mô hình không phải phân biệt các Máy còn khỏe với nhau.
19. Là thành viên nhánh B, tôi muốn nhãn Sắp hỏng bằng 1 khi RUL thật ≤ 60 và bằng 0 khi ngược lại, để mô hình phân lớp học đúng ngưỡng của Lệnh bảo trì.
20. Là thành viên nhánh B, tôi muốn nhãn của một cửa sổ lấy theo Chu kỳ lớn nhất trong cửa sổ, để nhãn khớp với thời điểm dự đoán được phát ra.
21. Là thành viên nhánh B, tôi muốn các ngưỡng 125, 60, 30 giây, 5 giây và 20 Bản tin là hằng số có tên, để chỉnh được sau khi đo.
22. Là thành viên nhánh B, tôi muốn huấn luyện một mô hình hồi quy GBT và một mô hình phân lớp GBT trên cùng bộ đặc trưng của nhóm huấn luyện gốc, để hai mô hình thuộc cùng một phiên bản.
23. Là thành viên nhánh B, tôi muốn một mô hình chung cho cả bốn tập con, vì lúc chạy luồng không biết Máy thuộc tập nào.
24. Là thành viên nhánh B, tôi muốn tham số GBT cố định (50 vòng, độ sâu 5, bước 0,1, hạt giống cố định), để chạy lại cho cùng mô hình.
25. Là thành viên nhánh A, tôi muốn mỗi mô hình được lưu dưới dạng `PipelineModel` gồm bước ghép vectơ và bước GBT, để job luồng nạp và áp thẳng lên bảng đặc trưng.
26. Là thành viên nhánh B, tôi muốn mỗi lần huấn luyện tạo một thư mục phiên bản mới đặt tên theo thời điểm, để không ghi đè phiên bản cũ.
27. Là thành viên nhánh B, tôi muốn phiên bản mới kèm một file số đo trên nhóm kiểm định (RMSE của mô hình hồi quy; precision, recall, F1 của mô hình phân lớp; số Máy và số cửa sổ đã dùng), để biết mô hình có học được gì không.
28. Là thành viên nhánh B, tôi muốn con trỏ Mô hình đang dùng được tạo khi nó chưa tồn tại, để hệ thống có phiên bản đầu tiên.
29. Là thành viên nhánh B, tôi muốn lệnh huấn luyện không đụng tới con trỏ khi nó đã tồn tại, để việc thay Mô hình đang dùng chỉ đi qua Cổng kiểm định.
30. Là thành viên nhánh A, tôi muốn con trỏ được ghi bằng cách ghi file tạm rồi đổi tên, để job luồng không bao giờ đọc phải file dở dang.
31. Là thành viên nhánh B, tôi muốn lệnh huấn luyện nạp lại mô hình vừa lưu và dừng với lỗi nếu không nạp được, để biết ngay PySpark lưu và nạp mô hình hoạt động trong image này.
32. Là thành viên của nhóm, tôi muốn mọi thứ chạy trong một image Docker gồm Python, Java và PySpark, vì máy phát triển không có Java.
33. Là thành viên của nhóm, tôi muốn mã, dữ liệu gốc và Thư mục mô hình được gắn từ máy vào container, để kết quả còn lại sau khi container thoát.
34. Là thành viên của nhóm, tôi muốn kiểm thử chạy được bằng một lệnh trong cùng image, để không phải cài gì trên host.
35. Là người viết báo cáo, tôi muốn file số đo ghi cả tham số huấn luyện và cỡ dữ liệu, để số liệu trong báo cáo truy được về lần chạy.

## Implementation Decisions

- **Bố cục theo `docs/plan.md` Mục 3.** Mã dùng chung và các job nằm dưới thư mục mã nguồn; Thư mục mô hình chỉ chứa kết quả và không đưa lên git. Không tạo thư mục nào ngoài kế hoạch.
- **Mô-đun dùng chung gồm ba phần.**
  - Lược đồ: tên 26 cột của file C-MAPSS, danh sách 16 cảm biến mang thông tin, các hằng số ngưỡng.
  - Đặc trưng: suy ra Điều kiện vận hành, chuẩn hóa bằng bảng thống kê, gom cửa sổ trượt. Giao diện là hàm nhận một DataFrame Bản tin và bảng thống kê, trả về một DataFrame mỗi dòng là (Máy, cuối cửa sổ, tuổi Máy, số Bản tin, 32 cột thống kê).
  - Nhãn: từ DataFrame Bản tin của các Máy đã chạy tới lúc hỏng, trả về RUL (đã chặn) và nhãn Sắp hỏng theo (Máy, Chu kỳ).
- **Cửa sổ theo thời gian, không theo số dòng.** Gom theo cửa sổ thời gian trên `event_time` để cùng một hàm chạy được trên dữ liệu luồng. Không dùng `lag`, `lead` hay hàm cửa sổ theo hàng.
- **Lọc cửa sổ dưới 20 Bản tin nằm ngoài hàm tính đặc trưng**, vì phép đo trên tập test chính thức về sau phải bỏ ngưỡng này.
- **Mã máy trong dữ liệu ngoại tuyến** ghép từ tên tập và số máy, cùng kiểu chuỗi với mã Máy ảo trên luồng.
- **Job chuẩn bị dữ liệu.** Đọc bốn file train, chia nhóm theo Máy bằng hạt giống cố định, lưu ba danh sách nhóm, tính và lưu bảng thống kê chuẩn hóa từ nhóm huấn luyện gốc. Tự kiểm bằng `assert`: ba nhóm rời nhau, tổng đủ 709 Máy, bảng đủ 96 ô, không có độ lệch chuẩn bằng 0.
- **Job huấn luyện.** Tính đặc trưng và nhãn cho nhóm huấn luyện gốc và nhóm kiểm định, huấn luyện hai `PipelineModel`, lưu vào thư mục phiên bản mới, đo trên nhóm kiểm định, ghi file số đo, tạo con trỏ nếu chưa có. Tự kiểm bằng `assert`: nạp lại được cả hai mô hình.
- **Tham số GBT** là hằng số có tên ở đầu job huấn luyện: 50 vòng, độ sâu 5, bước 0,1, một hạt giống. Không dò tham số.
- **Cấu trúc Thư mục mô hình** theo `docs/architecture.md` Mục 9. Danh sách ba nhóm Máy lưu cạnh bảng thống kê chuẩn hóa, vì chúng cũng cố định qua mọi phiên bản.
- **Image Docker** dựng từ image Python chính thức, thêm Java và PySpark 4.1.3. Airflow chưa đưa vào ở bước này. Spark chạy `local[*]`. Nếu bản 4.1.3 không cài được, hạ xuống bản vá gần nhất và ghi lại phiên bản đã dùng.

## Testing Decisions

- Kiểm thử tốt chỉ kiểm hành vi thấy được từ bên ngoài: đưa Bản tin vào, so đặc trưng và nhãn đi ra với giá trị tính tay. Không kiểm cách gom cửa sổ bên trong.
- **Một điểm đặt kiểm thử: các hàm công khai của mô-đun dùng chung.** Đầu vào là một Máy dựng tay vài chục Bản tin trong một phiên Spark cục bộ. Các trường hợp cần có:
  - trung bình và độ lệch chuẩn của một cửa sổ đúng với giá trị tính tay;
  - hai Bản tin cùng số đo thô nhưng khác Điều kiện vận hành cho giá trị chuẩn hóa khác nhau;
  - Bản tin cuối của Máy có RUL bằng 0;
  - RUL lớn hơn 125 bị chặn về 125;
  - nhãn Sắp hỏng đổi đúng tại RUL bằng 60.
- **Hai job không có kiểm thử riêng.** Chạy thật trên toàn bộ dữ liệu chỉ mất vài phút, nên các `assert` trong job đóng vai kiểm thử đầu-cuối.
- Kiểm thử chạy trong image Docker của dự án. Repo chưa có kiểm thử nào để làm mẫu.

## Out of Scope

- Cổng kiểm định và việc so sánh ứng viên với Mô hình đang dùng.
- Phép đo trên 707 Máy của tập test chính thức.
- Dịch vụ `init`, `docker-compose.yml`, và mọi dịch vụ khác (Kafka, Postgres, Airflow, Grafana).
- Làm sạch (lọc miền hợp lệ, khử trùng) và quy tắc sinh Lệnh bảo trì.
- Kiểm thử so kết quả của hàm đặc trưng ở chế độ tĩnh với chế độ luồng; làm khi có job luồng.
- Random Forest, dò tham số, và huấn luyện phiên bản đầu tiên trên một phần nhỏ nhóm huấn luyện gốc.
- Các phép thử còn lại của Giai đoạn 0.

## Further Notes

- Bước này đi trước Giai đoạn 0 của `docs/plan.md` theo yêu cầu của nhóm. Nó kiểm chứng luôn một rủi ro của Giai đoạn 0: lưu và nạp `PipelineModel` bằng PySpark trong container, với thư mục gắn từ Windows.
- Tiêu chí nghiệm thu của Giai đoạn 2 (RMSE trên FD001 so với các bài nghiên cứu) cần phép đo trên tập test chính thức, nằm ngoài spec này. Ở đây chỉ cần RMSE trên nhóm kiểm định thấp hơn rõ rệt so với dự đoán hằng số (trung bình RUL của tập huấn luyện); nếu không, kiểm tra bước chuẩn hóa trước tiên.
- Tập huấn luyện nhỏ: khoảng 496 Máy, chừng 22.000 cửa sổ.
