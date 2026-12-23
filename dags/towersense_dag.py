"""TowerSense daily pipeline: generate -> clean -> tag -> detect -> check -> upload -> load."""
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

DATE = "--batch-date {{ ds }}"
SPARK = ("spark-submit --master 'local[8]' --driver-memory 4g "
         "--conf spark.sql.shuffle.partitions=8")

STEPS = {
    "generate": f"python src/generate_data.py {DATE}",
    "clean": f"{SPARK} src/clean_batch.py {DATE}",
    "tag_complaints": f"python src/tag_complaints.py {DATE}",
    "detect_anomalies": f"{SPARK} src/detect_anomalies.py {DATE}",
    "quality_check": f"{SPARK} src/quality_check.py {DATE}",
    "upload": "bash scripts/upload_batch.sh {{ ds }}",
    "load_postgres": f"python src/load_postgres.py {DATE}",
}

with DAG(
    dag_id="towersense_daily",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,       # do not backfill every day since start_date
    max_active_runs=1,   # one batch at a time, to protect memory
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:
    previous = None
    for name, command in STEPS.items():
        task = BashOperator(
            task_id=name,
            bash_command=f'export PATH="/opt/pipeline/bin:$PATH"; {command}',
            cwd="/opt/airflow/project",
        )
        if previous:
            previous >> task
        previous = task