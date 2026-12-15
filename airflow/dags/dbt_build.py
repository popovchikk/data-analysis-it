from __future__ import annotations

import os

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from pendulum import datetime


# Параметры проекта.
DATASET_SLUG = os.getenv("DATASET_SLUG", "bike-sharing")
SOURCE_FILENAME = os.getenv("SOURCE_FILENAME", "hour.csv")
S3_CONN_ID = os.getenv("S3_CONN_ID", "s3_conn")
RAW_BUCKET = os.getenv("RAW_BUCKET", "raw")

# Ключ исходного объекта.
# Дата {{ ds }} будет подставлена Airflow при запуске DAG.
RAW_OBJECT_KEY = (
    f"{DATASET_SLUG}/ingested_on="
    + "{{ ds }}"
    + f"/{SOURCE_FILENAME}"
)

# Путь к dbt-проекту внутри контейнера Airflow.
DBT_PROJECT_DIR = "/opt/airflow/project/dbt"

# Каталоги для временных файлов dbt.
# Папка dbt смонтирована в контейнер read-only.
DBT_TARGET_PATH = "/tmp/dbt/target"
DBT_LOG_PATH = "/tmp/dbt/logs"


with DAG(
    dag_id="dbt_build",
    description="Сборка аналитических моделей dbt после загрузки RAW.",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["lab8", "bike-sharing", "dbt"],
) as dag:

    wait_for_raw_upload = S3KeySensor(
        task_id="wait_for_raw_upload",
        bucket_name=RAW_BUCKET,
        bucket_key=RAW_OBJECT_KEY,
        aws_conn_id=S3_CONN_ID,
        poke_interval=30,
        timeout=1800,
        mode="reschedule",
    )

    run_dbt_build = BashOperator(
        task_id="run_dbt_build",
        bash_command=(
            "set -euo pipefail\n"
            f"mkdir -p {DBT_TARGET_PATH} {DBT_LOG_PATH}\n"
            "cd /opt/airflow/project\n"
            "dbt build "
            f"--project-dir {DBT_PROJECT_DIR} "
            f"--profiles-dir {DBT_PROJECT_DIR} "
            f"--target-path {DBT_TARGET_PATH} "
            f"--log-path {DBT_LOG_PATH} "
            "--vars '{"
            '"source_ingested_on": "{{ ds }}", '
            f'"dataset_slug": "{DATASET_SLUG}"'
            "}'"
        ),
    )

    wait_for_raw_upload >> run_dbt_build