from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_SUBMIT = (
    "docker exec spark-master /opt/spark/bin/spark-submit "
    "--master spark://spark-master:7077 "
    "--executor-memory 1g --total-executor-cores 1 "
)

with DAG(
    "datapulse_daily",
    description="Pipeline batch quotidien DataPulse : Olist, historique, silver et contrôles qualité",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=3),
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "depends_on_past": False,
    },
    params={"replicas": 8, "max_quarantine_ratio": 0.10},
    tags=["datapulse", "batch", "qualite"],
) as dag:
    download_olist = BashOperator(
        task_id="download_olist",
        bash_command=(
            "set -euo pipefail\n"
            "python /opt/airflow/ingestion/olist/download_olist.py --date {{ ds }}\n"
        ),
    )

    bronze_olist = BashOperator(
        task_id="bronze_olist",
        bash_command=(
            "set -euo pipefail\n"
            + SPARK_SUBMIT
            + "/opt/spark-apps/batch/olist_to_bronze.py --date {{ ds }} --source olist\n"
        ),
    )

    synth_history = BashOperator(
        task_id="synth_history",
        bash_command=(
            "set -euo pipefail\n"
            + SPARK_SUBMIT
            + "/opt/spark-apps/batch/generate_synth_history.py "
            '--date {{ ds }} --replicas "$REPLICAS"\n'
        ),
        env={"REPLICAS": "{{ params.replicas }}"},
        append_env=True,
    )

    bronze_synth = BashOperator(
        task_id="bronze_synth",
        bash_command=(
            "set -euo pipefail\n"
            + SPARK_SUBMIT
            + "/opt/spark-apps/batch/olist_to_bronze.py --date {{ ds }} --source synth\n"
        ),
    )

    silver = BashOperator(
        task_id="silver",
        bash_command=(
            "set -euo pipefail\n"
            + SPARK_SUBMIT
            + "/opt/spark-apps/batch/bronze_to_silver.py --date {{ ds }}\n"
        ),
    )

    quality_controls = BashOperator(
        task_id="quality_controls",
        bash_command=(
            "set -euo pipefail\n"
            + SPARK_SUBMIT
            + "/opt/spark-apps/batch/quality_controls.py "
            '--date {{ ds }} --max-quarantine-ratio "$MAX_QUARANTINE_RATIO"\n'
        ),
        env={"MAX_QUARANTINE_RATIO": "{{ params.max_quarantine_ratio }}"},
        append_env=True,
    )

    download_olist >> bronze_olist >> synth_history >> bronze_synth >> silver >> quality_controls
