"""Huấn luyện ứng viên PyTorch RUL bằng DDP trên một máy (một container, N rank):
prepare_dataset >> train >> collect >> gate >> promote | keep_current.

prepare_dataset là spark-submit lên cụm; train chạy torchrun trong image TRAINING_IMAGE qua Docker của máy chủ.
Ứng viên lưu ở /models/torch/<version>. Cổng dùng cùng quy tắc với retrain_rul (pdm/gate.py), so với bản PyTorch
đang dùng trong /models/torch/current.json. Job luồng chỉ phục vụ Mô hình Spark, nên con trỏ này không ảnh hưởng nó.
Chạy tay với tham số: device (cpu/cuda), world_size (số rank), epochs, batch_size, learning_rate, fraction.
"""
import importlib.util
import json
import os
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Param, dag, task

SUBMIT = ("cd /app && spark-submit --master spark://spark-master:7077 --driver-memory 1g "
          "--conf spark.cores.max=2 --conf spark.executor.cores=1 --conf spark.ui.port=4041 ")
VERSION = "torch-{{ dag_run.run_after.strftime('%Y%m%dT%H%M%S') }}"
DATASET = "/data/training/" + VERSION
CONTAINER = "pdm-training-" + VERSION
TORCH = "/models/torch"


@dag(schedule="0 19 * * *",  # 02:00 giờ Việt Nam
     start_date=datetime(2026, 10, 1), catchup=False, max_active_runs=1, tags=["pdm"],
     params={"device": Param("cpu", enum=["cpu", "cuda"]),
             "world_size": Param(2, type="integer", minimum=1, maximum=8),
             "epochs": Param(12, type="integer", minimum=1, maximum=100),
             "batch_size": Param(64, type="integer", minimum=8, maximum=4096),
             "learning_rate": Param(0.003, type="number", exclusiveMinimum=0, maximum=1),
             "fraction": Param(0.2, type="number", exclusiveMinimum=0, maximum=1)})
def single_node_rul_training():
    prepare = BashOperator(task_id="prepare_dataset", bash_command=(
        SUBMIT + "src/jobs/export_torch_data.py --output " + DATASET
        + " --fraction {{ params.fraction }} --fingerprint " + VERSION))

    # docker start -a chuyển tiếp tín hiệu: dừng task trong Airflow thì torchrun cũng dừng.
    # Lỗi thì container được giữ lại để xem bằng docker logs.
    train = BashOperator(task_id="train", bash_command=f"""
set -euo pipefail
docker rm -f {CONTAINER} >/dev/null 2>&1 || true
GPU=""; if [ "{{{{ params.device }}}}" = cuda ]; then GPU="--gpus all"; fi
docker create --name {CONTAINER} --pull=never --shm-size=1g --memory=3g --cpus=2 $GPU "$TRAINING_IMAGE" \\
  --standalone --nnodes=1 --nproc-per-node={{{{ params.world_size }}}} --max-restarts=0 /app/train.py \\
  --device {{{{ params.device }}}} --epochs {{{{ params.epochs }}}} --batch-size {{{{ params.batch_size }}}} \\
  --learning-rate {{{{ params.learning_rate }}}} --output /out --fingerprint {VERSION}
docker cp {DATASET}/dataset.npz {CONTAINER}:/data/training.npz
docker start -a {CONTAINER}
""")

    collect = BashOperator(task_id="collect", bash_command=f"""
set -euo pipefail
mkdir -p /models/torch/{VERSION}
docker cp {CONTAINER}:/out/. /models/torch/{VERSION}/
docker rm {CONTAINER}
cat /models/torch/{VERSION}/result.json
""")

    @task.branch
    def gate(version):
        # Nạp theo đường dẫn: pdm/__init__ import pyspark, venv Airflow không có.
        spec = importlib.util.spec_from_file_location("gate", "/app/src/pdm/gate.py")
        rule = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(rule)
        with open(f"{TORCH}/{version}/result.json") as f:
            candidate = json.load(f)
        if not os.path.exists(f"{TORCH}/current.json"):
            return "promote"  # chưa có bản nào đang dùng
        with open(f"{TORCH}/current.json") as f:
            current = json.load(f)["version"]
        with open(f"{TORCH}/{current}/result.json") as f:
            champion = json.load(f)
        print({"candidate": candidate, "current": {"version": current, **champion}})
        return "promote" if rule.accepts(candidate, champion) else "keep_current"

    @task
    def promote(version):
        tmp = f"{TORCH}/current.json.tmp"
        with open(tmp, "w") as f:
            json.dump({"version": version}, f)
        os.replace(tmp, f"{TORCH}/current.json")

    keep = EmptyOperator(task_id="keep_current")  # ứng viên vẫn nằm trên đĩa để tra cứu
    prepare >> train >> collect >> gate(VERSION) >> [promote(VERSION), keep]


single_node_rul_training()
