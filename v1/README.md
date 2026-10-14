# Nền tảng bảo trì dự đoán cho IoT công nghiệp

Thiết kế: [`docs/architecture.md`](docs/architecture.md). Kế hoạch: [`docs/plan.md`](docs/plan.md).

## Dựng toàn bộ hệ thống

Cần Docker (cấp cho Docker ít nhất 8 GB RAM) và dữ liệu C-MAPSS trong `data/raw/cmapss/`.

```powershell
docker compose up -d --build
```

Lần đầu, container `init` chia nhóm Máy, tính bảng thống kê chuẩn hóa và huấn luyện phiên bản đầu tiên trên 20% nhóm huấn luyện gốc (khoảng 2 phút); job luồng và Bộ phát lại chờ nó xong. Các lần sau `init` thấy `models/current.json` và thoát ngay. Muốn huấn luyện lại phiên bản đầu tiên: xóa `models/` rồi `up` lại.

| Giao diện | Địa chỉ |
|---|---|
| Spark master (2 worker, ứng dụng `stream` dùng 2 core) | http://localhost:8080 |
| Grafana (tài khoản `admin`, mật khẩu `$GRAFANA_PASSWORD`, mặc định `admin`) | http://localhost:3000/d/pdm |

Biến môi trường: `POSTGRES_PASSWORD` (mặc định `pdm`), `GRAFANA_PASSWORD` (mặc định `admin`), `MACHINES` (số Máy ảo, mặc định 500).

Kiểm tra:

```powershell
# Thông lượng của Bộ phát lại, in mỗi 10 giây
docker compose logs -f simulator

# Số Máy ảo có dự đoán và số dự đoán mỗi máy trong phút vừa qua (kỳ vọng ~500 và ~12)
docker compose exec postgres psql -U pdm -c "select count(distinct machine_id) as machines, round(count(*)::numeric / count(distinct machine_id), 1) as per_machine from predictions where window_end > now() - interval '1 minute'"

# Độ trễ đầu-cuối (written_at - window_end) theo từng phút; không được tăng dần
docker compose exec postgres psql -U pdm -c "select date_trunc('minute', window_end) as minute, round(avg(extract(epoch from written_at - window_end))::numeric, 1) as avg_s, round(max(extract(epoch from written_at - window_end))::numeric, 1) as max_s from predictions group by 1 order by 1 desc limit 10"

# Phiên bản mô hình và miền giá trị của dự đoán
docker compose exec postgres psql -U pdm -c "select model_version, min(rul_pred), max(rul_pred), min(failing_prob), max(failing_prob) from predictions group by 1"

# RAM của từng container
docker stats --no-stream
```

Dừng: `docker compose stop` (giữ trạng thái) hoặc `docker compose down` (giữ volume Kafka, Postgres, checkpoint). `docker compose down -v` xóa cả ba, job luồng bắt đầu lại từ đầu.

## Huấn luyện phiên bản mô hình đầu tiên bằng tay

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
