# Spec: Đường chấm điểm tối thiểu (lát 1)

Status: ready-for-agent

Lát 1 trong `docs/plan.md` Mục 4. Thuật ngữ in hoa (Máy, Máy ảo, Bản tin, Chu kỳ, RUL, Sắp hỏng, Điều kiện vận hành, Bộ phát lại, Mô hình đang dùng, Thư mục mô hình) theo Mục 15 của `docs/architecture.md`.

## Problem Statement

Dự án đã có mô hình dự đoán RUL chạy ngoại tuyến, nhưng chưa có gì chạy trên luồng: không có luồng Bản tin, không có cụm Spark, không có nơi xem dự đoán. Nhóm chưa biết các thành phần đã chọn (Kafka, Spark trên cụm, Postgres, Grafana) có ghép được với nhau trên một laptop hay không, hàm đặc trưng viết cho dữ liệu tĩnh có chạy được trên luồng hay không, và laptop có đủ RAM hay không. Mọi phần còn lại của hệ thống (Lệnh bảo trì, kho, huấn luyện lại) đều cần một đường chạy thông để dựa vào.

## Solution

Từ một máy sạch có Docker và dữ liệu C-MAPSS, một lệnh dựng lên toàn bộ: hệ thống tự chia nhóm Máy và huấn luyện phiên bản mô hình đầu tiên, Bộ phát lại phát Bản tin của 500 Máy ảo vào Kafka, một job luồng chạy trên cụm Spark gồm một master và hai worker chấm điểm từng Máy ảo mỗi 5 giây, và Grafana hiện RUL dự đoán theo thời gian. Không có Lỗi chèn, sự kiện hỏng, Lệnh bảo trì, kho hay Airflow; chúng thuộc các lát sau.

## User Stories

1. Là thành viên của nhóm, tôi muốn một lệnh dựng lên toàn bộ hệ thống từ máy sạch, để demo không phụ thuộc vào các bước làm tay.
2. Là thành viên của nhóm, tôi muốn dừng hệ thống rồi dựng lại mà không phải huấn luyện lại mô hình, để mỗi lần thử chỉ mất vài chục giây.
3. Là thành viên của nhóm, tôi muốn hệ thống tự chia nhóm Máy và tính bảng thống kê chuẩn hóa khi chúng chưa có, để không phải nhớ chạy bước chuẩn bị.
4. Là thành viên của nhóm, tôi muốn hệ thống tự huấn luyện phiên bản đầu tiên khi chưa có Mô hình đang dùng, để job luồng không bao giờ chạy khi chưa có mô hình.
5. Là thành viên của nhóm, tôi muốn bước khởi tạo không làm gì khi đã có Mô hình đang dùng, để dựng lại không ghi đè phiên bản đang chạy.
6. Là thành viên của nhóm, tôi muốn job luồng và Bộ phát lại chỉ khởi động sau khi bước khởi tạo thoát thành công, để lỗi khởi tạo lộ ra ngay thay vì thành lỗi khó hiểu ở job luồng.
7. Là người chuẩn bị demo, tôi muốn phiên bản đầu tiên chỉ học 20% nhóm huấn luyện gốc, để lần huấn luyện lại ở lát 3 thắng Cổng kiểm định một cách chắc chắn.
8. Là người chuẩn bị demo, tôi muốn 20% đó được lấy ngẫu nhiên với hạt giống cố định trên cả bốn tập con, để phiên bản đầu tiên vẫn thấy đủ sáu Điều kiện vận hành và chạy lại cho cùng kết quả.
9. Là người viết báo cáo, tôi muốn tỷ lệ đem học là tham số và được ghi vào file số đo của phiên bản, để truy được mỗi phiên bản đã học bao nhiêu Máy.
10. Là người viết báo cáo, tôi muốn vẫn huấn luyện được một phiên bản học cả nhóm gốc bằng cùng lệnh, để lát 5 đo trên tập test chính thức.
11. Là thành viên của nhóm, tôi muốn Spark chạy trên một cụm gồm một master và hai worker, để hệ thống thật sự phân tán phép tính qua nhiều tiến trình.
12. Là thành viên của nhóm, tôi muốn xem được giao diện của master với hai worker đang sống, để chứng minh cụm tồn tại khi demo.
13. Là thành viên của nhóm, tôi muốn job luồng chỉ dùng 2 trong 4 core của cụm, để job huấn luyện lại ở lát 3 có chỗ chạy.
14. Là thành viên của nhóm, tôi muốn các job ngoại tuyến đã có vẫn chạy được ở chế độ một tiến trình như hiện nay, để README và kiểm thử cũ không hỏng.
15. Là thành viên của nhóm, tôi muốn master của Spark được chọn bằng cấu hình bên ngoài mã, để cùng một job chạy được trên cụm lẫn một tiến trình.
16. Là thành viên của nhóm, tôi muốn mọi container Spark thấy mã, dữ liệu gốc và Thư mục mô hình ở cùng một đường dẫn, để executor trên worker đọc được mô hình mà driver chỉ định.
17. Là thành viên của nhóm, tôi muốn checkpoint của job luồng nằm trên một volume của Docker, để tránh rủi ro ghi trạng thái lên thư mục gắn từ Windows.
18. Là thành viên của nhóm, tôi muốn image có sẵn mọi thư viện mà job cần, để job không tải gì từ mạng lúc chạy và demo không phụ thuộc mạng.
19. Là thành viên của nhóm, tôi muốn Bộ phát lại luôn giữ 500 Máy ảo đang sống, mỗi máy phát một Bản tin mỗi giây, để Kafka nhận ít nhất 500 events/giây như đề yêu cầu.
20. Là thành viên của nhóm, tôi muốn số Máy ảo là tham số, để thử nhanh với vài chục máy khi phát triển.
21. Là thành viên của nhóm, tôi muốn mỗi Máy ảo chạy theo vòng đời của một Máy ngẫu nhiên trong nhóm phát lại, để không Máy nào của nhóm huấn luyện gốc hay nhóm kiểm định xuất hiện trên luồng.
22. Là thành viên của nhóm, tôi muốn mỗi Máy ảo có một mã mới không lộ nguồn gốc, để job luồng không thể dựa vào tên tập con.
23. Là thành viên của nhóm, tôi muốn số đo của 16 cảm biến mang thông tin được cộng nhiễu Gauss nhỏ ở từng Bản tin, để hai Máy ảo cùng nguồn không trùng nhau.
24. Là thành viên của nhóm, tôi muốn ba cột thiết lập không bị cộng nhiễu, để Điều kiện vận hành suy ra từ chúng vẫn đúng.
25. Là thành viên của nhóm, tôi muốn độ lớn nhiễu là tham số tính theo độ lệch chuẩn của cảm biến trong Điều kiện vận hành đó, để nhiễu không lấn át tín hiệu xuống cấp ở bất kỳ cảm biến nào.
26. Là thành viên của nhóm, tôi muốn lúc khởi động mỗi Máy ảo bắt đầu ở một Chu kỳ ngẫu nhiên trong vòng đời, để chúng không hết vòng đời đồng loạt.
27. Là thành viên của nhóm, tôi muốn Máy ảo hết vòng đời được thay ngay bằng một Máy ảo mới bắt đầu từ Chu kỳ 1, để số Máy ảo sống không đổi.
28. Là thành viên của nhóm, tôi muốn Bản tin là JSON đúng lược đồ ở Mục 5 của tài liệu kiến trúc, với mã máy làm khóa, để mọi Bản tin của một Máy vào cùng một partition.
29. Là thành viên của nhóm, tôi muốn `event_time` của Bản tin là thời điểm phát, để cửa sổ 30 giây trên luồng chính là 30 Chu kỳ gần nhất.
30. Là người viết báo cáo, tôi muốn Bộ phát lại in thông lượng thực tế mỗi 10 giây, để có số đo events/giây tại nguồn.
31. Là thành viên của nhóm, tôi muốn Bộ phát lại báo khi một nhịp phát kéo dài quá một giây, để biết nó không theo kịp thay vì âm thầm phát chậm.
32. Là thành viên của nhóm, tôi muốn job luồng loại Bản tin không phân tích được theo lược đồ, để một Bản tin hỏng không làm dừng truy vấn.
33. Là thành viên của nhóm, tôi muốn job luồng chuẩn hóa và tính đặc trưng bằng đúng hàm mà job huấn luyện dùng, để đặc trưng lúc chấm điểm không lệch với lúc huấn luyện.
34. Là thành viên của nhóm, tôi muốn job luồng đặt watermark 10 giây trên `event_time`, để lát 4 thêm Bản tin đến trễ mà không phải đổi cấu trúc truy vấn.
35. Là thành viên của nhóm, tôi muốn cửa sổ có ít hơn 20 Bản tin bị bỏ, để Máy ảo vừa sinh không cho ra dự đoán nhiễu.
36. Là thành viên của nhóm, tôi muốn mỗi Máy ảo đã chạy đủ lâu có một dự đoán mỗi 5 giây, gồm RUL dự đoán và xác suất Sắp hỏng, để thấy mô hình theo dõi từng Máy.
37. Là thành viên của nhóm, tôi muốn mỗi dự đoán ghi kèm phiên bản mô hình đã dùng, để sau này thấy được thời điểm mô hình đổi.
38. Là người viết báo cáo, tôi muốn mỗi dự đoán ghi kèm thời điểm cuối cửa sổ và thời điểm ghi, để tính độ trễ đầu-cuối mà không cần công cụ đo riêng.
39. Là thành viên của nhóm, tôi muốn job luồng đọc con trỏ Mô hình đang dùng ở mỗi lô và chỉ nạp mô hình khi phiên bản đổi, để không nạp lại mô hình mỗi vài giây.
40. Là thành viên của nhóm, tôi muốn bảng dự đoán được tạo tự động khi Postgres khởi động lần đầu, để không có bước tạo bảng bằng tay.
41. Là thành viên của nhóm, tôi muốn Grafana có sẵn nguồn dữ liệu Postgres và một bảng điều khiển khai báo trong repo, để mở trình duyệt là thấy dữ liệu, không phải bấm cấu hình.
42. Là người xem demo, tôi muốn thấy RUL dự đoán theo thời gian của vài Máy ảo giảm dần khi chúng xuống cấp, để tin rằng mô hình thấy được sự xuống cấp.
43. Là thành viên của nhóm, tôi muốn mật khẩu Postgres và Grafana nằm trong biến môi trường có giá trị mặc định cho máy phát triển, để chương "an toàn và vận hành" của báo cáo có thứ để nêu.
44. Là thành viên của nhóm, tôi muốn có số đo RAM thật của từng container khi hệ thống chạy ở 500 Máy ảo, để biết còn bao nhiêu cho Airflow ở lát 3.
45. Là thành viên của nhóm, tôi muốn kết quả kiểm chứng các rủi ro ghép nối (cụm khởi động từ image của dự án, chấm điểm trong `foreachBatch` trên cụm, checkpoint trên volume, thông lượng của Bộ phát lại, RAM) được ghi vào Mục 13 của tài liệu kiến trúc, để các lát sau dựa trên sự thật thay vì giả định.
46. Là thành viên của nhóm, tôi muốn README nêu lệnh dựng, các địa chỉ giao diện và câu truy vấn kiểm tra, để người kia trong nhóm tự chạy lại được.

## Implementation Decisions

- **Phạm vi là một truy vấn luồng.** Job luồng ở lát này chỉ có truy vấn chấm điểm. Truy vấn lưu kho và truy vấn sự kiện hỏng thêm ở lát 2 vào cùng ứng dụng.
- **Image dùng chung.** Image hiện có được thêm: thư viện Kafka cho Structured Streaming đúng bản Spark 4.1.3 cùng các phụ thuộc của nó, driver JDBC của Postgres, và một client Kafka cho Python. Tất cả nằm sẵn trong image; không dùng cơ chế tải gói lúc `spark-submit`. Airflow chưa thêm.
- **Master và worker chạy từ PySpark cài bằng pip trong image của dự án.** Nếu không khởi động được: dùng image Spark chính thức cùng bản cho master và worker, giữ image của dự án cho các driver, và bảo đảm phiên bản Python của hai image khớp nhau.
- **Cỡ cụm.** Hai worker, mỗi worker 2 core và 2 GB. Job luồng: tối đa 2 core, mỗi executor 1 core, nên mỗi worker chạy một executor của nó.
- **Master là cấu hình.** Hàm tạo phiên Spark dùng chung lấy địa chỉ master từ biến môi trường, mặc định là chế độ một tiến trình như hiện nay. Kiểm thử và các lệnh trong README cũ không đổi hành vi.
- **Không dùng UDF Python trong job luồng.** Làm sạch, chuẩn hóa, đặc trưng và chấm điểm đều bằng API DataFrame và MLlib, nên executor không chạy mã Python của dự án.
- **Số partition khi shuffle của job luồng đặt nhỏ (bằng số core của nó) ngay từ đầu.** Mặc định 200 tạo ra 200 kho trạng thái cho phép gom cửa sổ và có thể làm truy vấn không theo kịp nhịp 5 giây. Lát 5 đo lại với 200 để có cặp số trước/sau. Đổi giá trị này buộc phải xóa checkpoint.
- **Bước khởi tạo chạy ở chế độ một tiến trình**, không gửi lên cụm, trong container riêng chạy một lần rồi thoát. Nó chạy job chuẩn bị dữ liệu rồi job huấn luyện khi con trỏ Mô hình đang dùng chưa tồn tại; ngược lại thoát ngay với mã thành công.
- **Tỷ lệ đem học.** Job huấn luyện nhận một tham số tỷ lệ (mặc định 1,0; bước khởi tạo truyền 0,2). Các Máy được chọn bằng cách xáo danh sách nhóm huấn luyện gốc với hạt giống cố định rồi lấy phần đầu; không cắt danh sách đã sắp xếp, vì như thế chỉ lấy được Máy của FD001. Bảng thống kê chuẩn hóa vẫn tính từ cả nhóm. Tỷ lệ được ghi vào file số đo.
- **Kafka.** Một broker KRaft. Topic `sensor.raw` có 3 partition, khóa là mã máy. Topic được tạo tự động với số partition mặc định của broker đặt bằng 3; không thêm dịch vụ tạo topic. Lát 2 phải tạo `machine.failed` tường minh vì nó chỉ có 1 partition.
- **Bản tin.** JSON đúng Mục 5 của tài liệu kiến trúc: mã máy, Chu kỳ, `event_time` dạng ISO-8601 UTC, ba cột thiết lập, đủ 21 cảm biến. Job luồng phân tích theo lược đồ cố định khai báo cạnh lược đồ đọc file C-MAPSS, để tên cột chỉ có một nguồn.
- **Bộ phát lại** là một tiến trình Python không dùng Spark.
  - Nạp vào bộ nhớ vòng đời của các Máy thuộc nhóm phát lại, từ file C-MAPSS gốc và danh sách nhóm do bước khởi tạo ghi.
  - Phần quyết định nội dung (trạng thái đội Máy ảo, và phép "tiến một nhịp" trả về danh sách Bản tin của nhịp đó rồi thay các Máy ảo hết vòng đời) tách khỏi phần gửi Kafka và phần chờ đồng hồ. Phép này nhận nguồn ngẫu nhiên và thời điểm từ bên ngoài.
  - Mỗi giây một nhịp, căn theo đồng hồ; cả nhịp gửi theo lô. Nhịp nào kéo dài quá một giây thì ghi cảnh báo.
  - Mã Máy ảo là số tăng dần, đệm sáu chữ số.
  - Nhiễu: Gauss, trung bình 0, độ lệch = hệ số × độ lệch chuẩn của cảm biến đó trong Điều kiện vận hành của Bản tin, lấy từ bảng thống kê chuẩn hóa. Hệ số là tham số, mặc định 0,1. Chỉ áp cho 16 cảm biến mang thông tin.
  - Chưa phát sự kiện hỏng, chưa có Lỗi chèn, chưa ghi nhật ký.
- **Truy vấn chấm điểm.** Đọc `sensor.raw` từ offset mới nhất → phân tích JSON, bỏ dòng không phân tích được → watermark 10 giây → hàm đặc trưng dùng chung (bảng thống kê nạp từ file, ghép kiểu broadcast) → bỏ cửa sổ dưới 20 Bản tin → chế độ append → `foreachBatch`.
- **Trong `foreachBatch`.** Đọc con trỏ Mô hình đang dùng; nạp hai mô hình nếu phiên bản khác lần trước và giữ trong driver; áp mô hình hồi quy rồi mô hình phân lớp; lấy xác suất của lớp Sắp hỏng từ vectơ xác suất; ghi thêm vào bảng dự đoán qua JDBC. Mức bảo đảm là ít nhất một lần, như Mục 6.6 của tài liệu kiến trúc.
- **Bảng dự đoán**, theo Mục 9 của tài liệu kiến trúc:

  | Cột | Kiểu | Nghĩa |
  |---|---|---|
  | `machine_id` | text | Mã Máy ảo |
  | `window_end` | timestamptz | Cuối cửa sổ |
  | `cycle` | integer | Chu kỳ lớn nhất trong cửa sổ |
  | `rul_pred` | double precision | RUL dự đoán |
  | `failing_prob` | double precision | Xác suất Sắp hỏng |
  | `model_version` | text | Phiên bản mô hình đã dùng |
  | `written_at` | timestamptz | Thời điểm ghi, mặc định là lúc chèn |

  Không có khóa chính (dòng trùng được phép). Có chỉ mục theo `window_end` và theo (`machine_id`, `window_end`). Bảng tạo bằng script khởi tạo của Postgres. Ba bảng còn lại tạo ở lát cần chúng.
- **Grafana.** Nguồn dữ liệu và bảng điều khiển khai báo bằng file trong repo. Một ô: RUL dự đoán theo thời gian của một số ít Máy ảo đang có dự đoán gần nhất, trong 15 phút gần đây.
- **Compose.** Thứ tự khởi động dùng điều kiện "đã thoát thành công" cho bước khởi tạo và kiểm tra sức khỏe cho Kafka, Postgres. Thư mục mã, dữ liệu và Thư mục mô hình gắn từ máy vào cùng đường dẫn ở master, worker, driver, bước khởi tạo và Bộ phát lại. Checkpoint trên volume có tên, gắn vào driver và hai worker.
- **Mật khẩu** lấy từ biến môi trường với giá trị mặc định ghi trong compose.
- **Dọn Thư mục mô hình.** Phiên bản hiện có học cả nhóm gốc. Sau khi bước khởi tạo chạy được, xóa Thư mục mô hình trên máy phát triển để phiên bản đầu tiên là bản học 20%. Việc này do người làm thực hiện bằng tay một lần; không có mã nào tự xóa.
- **Tài liệu.** README thêm lệnh dựng, địa chỉ các giao diện và các câu truy vấn kiểm tra. Mục 13 của tài liệu kiến trúc được cập nhật với kết quả từng rủi ro đã kiểm chứng và bảng RAM đo được.

## Testing Decisions

Kiểm thử tốt chỉ kiểm hành vi thấy được từ bên ngoài: đưa Bản tin vào, so thứ đi ra. Không kiểm cách gom cửa sổ hay cách Bộ phát lại giữ trạng thái bên trong.

Ba điểm đặt kiểm thử, hai cái đầu tự động:

1. **Hàm đặc trưng của mô-đun dùng chung (điểm đã có).** Thêm một kiểm thử: cùng một tập Bản tin dựng tay đi qua hàm đặc trưng ở chế độ tĩnh và ở chế độ luồng (đọc từ thư mục file tạm, ghi vào bảng trong bộ nhớ, chế độ append có watermark) cho cùng các dòng đặc trưng. Ở chế độ append, cửa sổ chỉ được phát khi watermark đi qua, nên dữ liệu thử cần một Bản tin muộn hẳn về sau để đẩy watermark, và phép so chỉ xét các cửa sổ đã đóng. Mẫu sẵn có: các kiểm thử cửa sổ trong bộ kiểm thử hiện tại, cùng cách dựng Bản tin và bảng thống kê.
2. **Phép "tiến một nhịp" của Bộ phát lại (điểm mới).** Với nguồn ngẫu nhiên cố định và vài vòng đời ngắn dựng tay, kiểm:
   - mỗi nhịp cho đúng một Bản tin cho mỗi Máy ảo sống, và số Máy ảo sống không đổi qua nhiều nhịp;
   - Chu kỳ của một Máy ảo tăng 1 mỗi nhịp;
   - Máy ảo hết vòng đời được thay bằng mã mới chưa từng dùng, bắt đầu từ Chu kỳ 1;
   - ba cột thiết lập bằng đúng giá trị nguồn, còn số đo của cảm biến mang thông tin lệch khỏi nguồn;
   - Bản tin có đủ các trường của lược đồ.
3. **Hệ thống đang chạy (nghiệm thu, làm tay).** Sau khi dựng với 500 Máy ảo và chờ 10 phút:
   - giao diện master thấy 2 worker và một ứng dụng dùng 2 core;
   - Bộ phát lại in thông lượng ≥ 500 events/giây suốt 10 phút, không có cảnh báo trễ nhịp;
   - trong một phút bất kỳ, số Máy ảo có dự đoán xấp xỉ 500 và mỗi máy có khoảng 12 dự đoán;
   - `written_at − window_end` ổn định, không tăng dần;
   - ô Grafana có dữ liệu sống;
   - dừng rồi dựng lại: bước khởi tạo thoát ngay, job luồng chạy tiếp.

   Các câu truy vấn cho ba ý giữa nằm trong README.

Job huấn luyện giữ cách tự kiểm bằng `assert` như hiện nay; tham số tỷ lệ không có kiểm thử riêng vì file số đo đã ghi số Máy đem học. Job luồng không có kiểm thử tự động riêng: phần logic của nó là hàm đặc trưng (điểm 1), phần còn lại là ghép nối và chỉ có nghĩa khi chạy thật (điểm 3).

## Out of Scope

- Sự kiện hỏng, topic `machine.failed`, bảng `failures` (lát 2).
- Kho Parquet và truy vấn lưu kho (lát 2).
- Lệnh bảo trì và ô Grafana thứ hai (lát 2).
- Kiểm chứng việc job luồng đổi mô hình khi con trỏ đổi (lát 2). Cơ chế đọc con trỏ mỗi lô có sẵn từ lát này.
- Airflow, DAG, bảng `model_validation` (lát 3).
- Lỗi chèn, nhật ký của Bộ phát lại, lọc miền hợp lệ, khử trùng (lát 4).
- Đo 3 lần lấy trung vị, cặp số `shuffle.partitions`, phép thử tắt rồi bật lại container `spark` (lát 5).
- Đo trên tập test chính thức (lát 5).
- Chạy bước khởi tạo hay kiểm thử trên cụm.

## Further Notes

- Lát này kiểm chứng năm rủi ro ở Mục 13 của tài liệu kiến trúc. Phương án lùi của từng cái nằm trong `docs/plan.md`, lát 1.
- Nếu cửa sổ trượt ở chế độ append không cho dự đoán đều mỗi 5 giây trên cụm, ghi lại hiện tượng và dừng để quyết định; phương án tính đặc trưng trong `foreachBatch` thuộc điểm dừng của lát 2, không tự chuyển sang ở lát này.
- Bảng dự đoán tăng khoảng 100 dòng mỗi giây (500 Máy ảo, mỗi máy một dòng mỗi 5 giây), tức khoảng 360.000 dòng mỗi giờ. Chưa cần dọn ở lát này.
- Các con số RAM trong tài liệu (tổng 9–10 GB) là ước tính; số đo của lát này thay thế chúng.
