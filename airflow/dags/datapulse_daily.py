from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_SUBMIT = (
    "docker exec spark-master /opt/spark/bin/spark-submit "
    "--master spark://spark-master:7077 "
    "--driver-memory 512m "
    "--executor-memory 1g --total-executor-cores 1 "
)
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1"
MONGO_PACKAGE = "org.mongodb.spark:mongo-spark-connector_2.12:10.4.0"
# --packages remplace spark.jars.packages de spark-defaults.conf : il faut
# donc réinclure le runtime Iceberg, sinon le catalogue lakehouse est introuvable.
SERVING_PACKAGES = ICEBERG_PACKAGE + "," + MONGO_PACKAGE

with DAG(
    "datapulse_daily",
    description=(
        "Pipeline batch quotidien DataPulse : Olist, historique, silver, gold, "
        "contrôles, serving et supervision du streaming"
    ),
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=3),
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "depends_on_past": False,
    },
    params={
        "replicas": 8,
        "max_quarantine_ratio": 0.10,
        "max_quarantine_rate": 0.01,
        "max_age_hours": 24,
        "streaming_freshness_seconds": 300,
    },
    tags=["datapulse", "batch", "gold", "qualite", "serving", "streaming"],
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

    gold = BashOperator(
        task_id="gold",
        bash_command=(
            "set -euo pipefail\n"
            + SPARK_SUBMIT
            + "/opt/spark-apps/batch/silver_to_gold.py --date {{ ds }}\n"
        ),
    )

    quality_checks = BashOperator(
        task_id="quality_checks",
        bash_command=(
            "set -euo pipefail\n"
            + SPARK_SUBMIT
            + "/opt/spark-apps/batch/quality_checks.py "
            '--date {{ ds }} --max-age-hours "$MAX_AGE_HOURS" '
            '--max-quarantine-rate "$MAX_QUARANTINE_RATE"\n'
        ),
        env={
            "MAX_AGE_HOURS": "{{ params.max_age_hours }}",
            "MAX_QUARANTINE_RATE": "{{ params.max_quarantine_rate }}",
        },
        append_env=True,
    )

    load_serving_batch = BashOperator(
        task_id="load_serving_batch",
        bash_command=(
            "set -euo pipefail\n"
            "docker exec spark-master /opt/spark/bin/spark-submit "
            "--master spark://spark-master:7077 "
            "--packages " + SERVING_PACKAGES + " "
            "--driver-memory 512m --executor-memory 768m --total-executor-cores 1 "
            "/opt/spark-serving/load_serving_batch.py --date {{ ds }}\n"
        ),
    )

    streaming_health = BashOperator(
        task_id="streaming_health",
        bash_command=(
            "set -euo pipefail\n"
            "bash /opt/airflow/serving/check_serving_health.sh\n"
        ),
        env={"FRESHNESS_MAX_SECONDS": "{{ params.streaming_freshness_seconds }}"},
        append_env=True,
    )

    (
        download_olist
        >> bronze_olist
        >> synth_history
        >> bronze_synth
        >> silver
        >> quality_controls
        >> gold
        >> quality_checks
        >> load_serving_batch
        >> streaming_health
    )
