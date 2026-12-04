# Spark: xử lý luồng và huấn luyện lại RUL

Phần Spark của nền tảng bảo trì dự đoán IoT. Nó đọc số đo cảm biến từ Kafka, tính đặc trưng cửa sổ trượt, dự đoán **RUL** (tuổi thọ còn lại) và xác suất **Sắp hỏng** của từng máy, rồi ghi kết quả vào PostgreSQL. Airflow huấn luyện lại mô hình định kỳ, và mô hình mới chỉ được dùng khi qua Cổng kiểm định.

Dữ liệu nguồn là NASA C-MAPSS. Luồng dữ liệu do [bộ giả lập cảm biến](../sensor) phát ra.

## Luồng dữ liệu

```
Kafka sensor.raw ─► parse ─► làm sạch ─► chuẩn hóa ─► cửa sổ 30 chu kỳ, bước 5 ─► GBT ─► PostgreSQL ─► Grafana
Kafka machine.failed ───────────────────────────────────────────────────────────────────► failures
                                   └─► Kho Parquet (data/lake) ─► huấn luyện lại (Airflow)
```

- Cửa sổ tính theo **chu kỳ** của máy, không theo giây, vì bộ giả lập đổi được số chu kỳ mỗi giây.
- Cần ít nhất 20 bản tin trong cửa sổ. Mỗi cửa sổ cho 33 đặc trưng.
- Xác suất Sắp hỏng từ 0,5 trở lên thì sinh Lệnh bảo trì, trừ khoảng an toàn 20 chu kỳ.
- Một hàm lõi pandas dùng chung cho huấn luyện và chấm điểm, nên đặc trưng hai nơi không lệch nhau.

## Cấu trúc

| Đường dẫn | Nội dung |
|---|---|
| `src/pdm/` | Thư viện dùng chung: `schema`, `cleaning`, `features`, `windows`, `labels`, `training`, `orders`, `gate`, `db` |
| `src/jobs/stream.py` | Job luồng chạy liên tục (Spark UI cổng 4040) |
| `src/jobs/prepare_data.py` | Chia máy thành ba nhóm và tính bảng chuẩn hóa (chạy một lần) |
| `src/jobs/train.py` | Huấn luyện một phiên bản: GBT hồi quy RUL và GBT phân lớp Sắp hỏng |
| `src/jobs/validate.py` | Cổng kiểm định: so ứng viên với mô hình đang dùng |
| `src/jobs/build_training_set.py` | Dựng tập huấn luyện lại từ kho Parquet |
| `src/jobs/evaluate_*.py`, `export_torch_data.py` | Đánh giá cho báo cáo và xuất dữ liệu cho PyTorch |
| `dags/` | DAG Airflow: `retrain_rul`, `single_node_rul_training` |
| `docker/` | Dockerfile, schema Postgres, cấu hình Grafana |
| `measure/` | Script đo thông lượng và thời gian huấn luyện |
| `tests/` | Kiểm thử pytest |

## Chạy

Cần Docker (cấp ít nhất 10 GB RAM) và dữ liệu C-MAPSS trong `v2/data/raw/cmapss/`. Chạy trong thư mục `v2/`:

```powershell
docker compose up -d --build
```

Lần đầu, `init` chia máy, tính bảng chuẩn hóa và huấn luyện phiên bản đầu (khoảng 2 phút). Job luồng chờ bước này xong. Các cổng giao diện nằm trong [README của v2](../README.md).

Huấn luyện thủ công một phiên bản:

```powershell
docker compose run --rm --no-deps init spark-submit src/jobs/train.py 1.0 --version thu-nghiem
```

## Cổng kiểm định

Ứng viên thay mô hình đang dùng khi RMSE hồi quy thấp hơn hẳn **và** F1 phân lớp không thấp hơn, đo trên cùng nhóm kiểm định (`src/pdm/gate.py`). Nếu không đạt, hệ thống giữ mô hình cũ.

DAG `retrain_rul` chạy hằng ngày: `build_training_set → train → validate → gate → promote | keep_current`. Chạy tay với `fraction` nhỏ hơn 1 để thử một lần bị từ chối.

## Kiểm thử

```powershell
docker run --rm -v "${PWD}/spark:/app" pdm-v2 pytest -q tests
```

## Đo đạc

```bash
bash spark/measure/throughput.sh [số_lần] [máy] [k]   # thông lượng và độ trễ
bash spark/measure/train_time.sh <nhãn> [số_lần]       # thời gian huấn luyện trên cụm
```

## Giới hạn đã biết

- Ghi `predictions` có thể lặp một lô khi khởi động lại giữa chừng, nên bảng có thể có dòng trùng. Pipeline không bảo đảm đúng-một-lần.
- Cụm Spark gồm các container trên một máy, không phải nhiều máy vật lý.

## Giấy phép

Phát hành theo giấy phép MIT, xem [LICENSE](LICENSE).
