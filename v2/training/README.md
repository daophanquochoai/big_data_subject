# Huấn luyện qua Airflow — DDP trên một máy

Tài liệu giải thích cơ chế, so sánh train tập trung, batch size và quy trình benchmark: [Hướng dẫn train DDP](../../docs/huong-dan-train-ddp.md).

Mọi thao tác huấn luyện làm trong Airflow: <http://localhost:8088> (không đăng nhập, chỉ mở trên localhost). Spark master: <http://localhost:8080>. Có hai DAG, tag `pdm`:

| DAG | Model | Các bước | Lịch |
|---|---|---|---|
| `single_node_rul_training` | PyTorch MLP, DDP N rank trong một container | `prepare_dataset >> train >> collect` | 02:00 giờ Việt Nam |
| `retrain_rul` | Spark GBT đang phục vụ | `build_training_set >> train >> validate >> gate >> promote \| keep_current` | 07:00 giờ Việt Nam (`@daily`) |

## Khởi chạy

Cả nền tảng (sensor, Kafka, luồng Spark, Airflow), từ `v2` trên Windows có Docker Desktop:

```powershell
powershell -ExecutionPolicy Bypass -File .\training\Start-Training.ps1
```

Chỉ phần huấn luyện, kéo image từ Docker Hub (`quochoai/pdm-airflow`, `quochoai/pdm-training`):

```powershell
docker compose -f training/docker-compose.yml up -d
```

Stack này dùng `data/lake` của máy cho `retrain_rul` (kho do luồng sensor ghi). Không chạy cùng stack gốc: trùng cổng 8088/8080. Lần đầu dựng, Airflow tự chạy một lượt theo lịch cho mỗi DAG.

## Sử dụng

1. Mở Airflow → **Dags**, lọc tag `pdm`.
2. **Trigger** (▶) một DAG, sửa tham số trong form:
   - `single_node_rul_training`: `device` (cpu/cuda), `world_size` (số rank), `epochs`, `batch_size`, `learning_rate`, `fraction` (tỷ lệ máy của nhóm train).
   - `retrain_rul`: `max_failed` (số Máy ảo đã hỏng tối đa lấy từ kho), `fraction` (< 1 để cố ý học ít, thấy cổng kiểm định từ chối).
3. Theo dõi ở tab **Grid** (mỗi cột một lượt, mỗi hàng một task), sơ đồ ở **Graph**. Bấm một ô → **Logs**: log spark-submit; log task `train` của PyTorch có loss, RUL RMSE, F1 từng epoch (`TRAINING_EVENT`).
4. Bước lỗi: bấm ô đỏ → **Clear** để chạy lại từ bước đó. Dừng: **Mark as failed**; `docker start -a` chuyển tín hiệu nên torchrun cũng dừng.
5. Spark UI của job đang chạy: <http://localhost:4041>.

## Cơ chế `single_node_rul_training`

- `prepare_dataset`: spark-submit `export_torch_data.py` lên cụm, ghi `/data/training/torch-<thời điểm>/dataset.npz`.
- `train`: `docker create` image `TRAINING_IMAGE` (giới hạn 2 CPU/3 GB, `--gpus all` khi `cuda`), chép dataset vào, `docker start -a` chạy `torchrun --nproc-per-node=world_size train.py`. Lỗi thì container được giữ lại để `docker logs`.
- `collect`: chép `checkpoint.pt`, `result.json` ra `/models/torch/torch-<thời điểm>/`, xóa container.

Checkpoint PyTorch là ứng viên riêng. Model Spark GBT đang phục vụ và `models/current.json` chỉ đổi qua cổng kiểm định của `retrain_rul`.

Máy hiện tại có 12 CPU logic và **một GTX 1650 Max-Q 4 GB**: kiểm chứng CPU/Gloo hai rank và CUDA một rank; không coi hai rank CPU là hai GPU.

## Dữ liệu

- C-MAPSS thực, tái sử dụng nhóm train/validation và logic cửa sổ Spark; loại nhóm replay khỏi train/validation.
- 33 đặc trưng: tuổi máy, mean/std của 16 sensor. MLP dự đoán RUL cap 125 và hỏng trong 60 chu kỳ. Chuẩn hóa bằng thống kê train, lưu cùng checkpoint. Tối đa 50.000 cửa sổ mỗi split.
- File raw gốc không bị sửa. `.local/cmapss` (và `/data/raw/cmapss` trong image `pdm-airflow`) là bản làm việc do `prepare_runtime_data.py` kiểm tra đủ 26 cột số; chỉ bỏ backtick định dạng khi token sau đó là số hợp lệ, ghi trong manifest.

## Kiểm chứng

Ngày 04/12/2026, trên stack `training/docker-compose.yml`, chạy tuần tự qua API Airflow:
- `single_node_rul_training` (cpu, 2 rank, 12 epoch): thành công, prepare 38 s, train 9 s; RUL RMSE 20.78, F1 0.835.
- `retrain_rul` (mặc định): thành công trong 3 phút 47 giây; cổng kiểm định giữ model cũ (ứng viên RMSE 19.15 so với 18.69, F1 0.837 so với 0.842).

Thiết kế tham khảo ba hướng: [một máy, Kubernetes, Slurm](../../docs/airflow-distributed-training-deployment.md).
