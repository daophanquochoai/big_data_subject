# Nền tảng bảo trì dự đoán cho IoT công nghiệp

Thiết kế: [`docs/architecture.md`](docs/architecture.md). Kế hoạch: [`docs/plan.md`](docs/plan.md).

## Huấn luyện phiên bản mô hình đầu tiên

Cần Docker và dữ liệu C-MAPSS trong `data/raw/cmapss/`. Chạy từ thư mục gốc của repo, bằng PowerShell.

```powershell
# Build image (Python 3.12, Java 17, PySpark 4.1.3)
docker build -t pdm -f docker/Dockerfile docker

# Đọc thử dữ liệu, chia nhóm Máy + bảng thống kê chuẩn hóa, huấn luyện một phiên bản mới
docker run --rm -v "${PWD}:/app" pdm python -m pdm.schema
docker run --rm -v "${PWD}:/app" pdm python src/jobs/prepare_data.py
docker run --rm -v "${PWD}:/app" pdm python src/jobs/train.py

# Cổng kiểm định: so phiên bản mới nhất (hoặc phiên bản nêu tên) với Mô hình đang dùng
docker run --rm -v "${PWD}:/app" pdm python src/jobs/validate.py

# Chạy kiểm thử
docker run --rm -v "${PWD}:/app" pdm pytest tests
```

Kết quả nằm trong `models/`: `norm_stats/` (ba nhóm Máy và bảng thống kê chuẩn hóa), một thư mục cho mỗi phiên bản (`rul/`, `failing/`, `metrics.json`, và `validation.json` nếu đã qua Cổng kiểm định), và `current.json` trỏ tới Mô hình đang dùng.
