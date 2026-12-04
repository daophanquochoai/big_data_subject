# Airflow + Spark tự chứa cho training/docker-compose.yml: mã Spark, DAG, C-MAPSS và models/ hiện tại.
# Build từ thư mục v2. Cần image nền pdm-v2 có sẵn (docker build -t pdm-v2 spark/docker).
ARG BASE=pdm-v2
FROM ${BASE}
COPY spark/src /app/src
COPY spark/dags /app/dags
COPY training/prepare_runtime_data.py /tmp/
COPY data/raw/cmapss /tmp/cmapss/data/raw/cmapss
# Bản làm việc đã làm sạch giống Start-Training.ps1; dữ liệu gốc không đổi.
RUN python /tmp/prepare_runtime_data.py /tmp/cmapss \
 && mkdir -p /data/raw && mv /tmp/cmapss/.local/cmapss /data/raw/cmapss && rm -rf /tmp/cmapss /tmp/prepare_runtime_data.py
COPY models /models
