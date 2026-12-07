import os
import sys
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# Ensure the module path is registered both inside the Docker container and locally/CI
AIRFLOW_HOME = os.environ.get("AIRFLOW_HOME", "/opt/airflow")
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
for path in [AIRFLOW_HOME, PROJECT_ROOT]:
    if path not in sys.path:
        sys.path.append(path)

import src.common.config  # noqa: F401
from src.ingestion.extract import run_extraction
from src.ingestion.load_staging import (
    load_station_information_to_staging,
    load_station_status_to_staging,
)

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
}

with DAG(
    dag_id="urban_mobility_elt",
    description="GBFS snapshot ingestion -> raw storage -> warehouse -> dbt marts",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["gbfs", "mobility", "elt"],
) as dag:

    def extract_station_information(**context):
        return run_extraction(
            feed_name="station_information",
            provider_id=os.environ.get("GBFS_PROVIDER_ID", "citibike_nyc"),
            source_url=os.environ.get(
                "GBFS_FEED_STATION_INFORMATION",
                "https://gbfs.citibikenyc.com/gbfs/en/station_information.json",
            ),
            pipeline_run_id=context["run_id"],
        )

    def extract_station_status(**context):
        return run_extraction(
            feed_name="station_status",
            provider_id=os.environ.get("GBFS_PROVIDER_ID", "citibike_nyc"),
            source_url=os.environ.get(
                "GBFS_FEED_STATION_STATUS",
                "https://gbfs.citibikenyc.com/gbfs/en/station_status.json",
            ),
            pipeline_run_id=context["run_id"],
        )

    def load_station_information(**context):
        extracted = context["ti"].xcom_pull(task_ids="extract_station_information")
        if isinstance(extracted, dict):
            object_key = extracted["object_key"]
            ingestion_id = extracted.get("ingestion_id", context["run_id"])
        else:
            object_key = extracted
            ingestion_id = context["run_id"]

        load_station_information_to_staging(
            provider_id=os.environ.get("GBFS_PROVIDER_ID", "citibike_nyc"),
            object_key=object_key,
            ingestion_id=ingestion_id,
        )

    def load_station_status(**context):
        extracted = context["ti"].xcom_pull(task_ids="extract_station_status")
        if isinstance(extracted, dict):
            object_key = extracted["object_key"]
            ingestion_id = extracted.get("ingestion_id", context["run_id"])
        else:
            object_key = extracted
            ingestion_id = context["run_id"]

        load_station_status_to_staging(
            provider_id=os.environ.get("GBFS_PROVIDER_ID", "citibike_nyc"),
            object_key=object_key,
            ingestion_id=ingestion_id,
        )

    t_extract_info = PythonOperator(
        task_id="extract_station_information",
        python_callable=extract_station_information,
    )
    t_extract_status = PythonOperator(
        task_id="extract_station_status",
        python_callable=extract_station_status,
    )
    t_load_info = PythonOperator(
        task_id="load_station_information",
        python_callable=load_station_information,
    )
    t_load_status = PythonOperator(
        task_id="load_station_status",
        python_callable=load_station_status,
    )

    dbt_dir = os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt")
    t_dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=f"cd {dbt_dir} && dbt snapshot --profiles-dir .",
    )
    t_dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {dbt_dir} && dbt run --profiles-dir .",
    )
    t_dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {dbt_dir} && dbt test --profiles-dir .",
    )

    t_extract_info >> t_load_info >> t_dbt_snapshot
    t_extract_status >> t_load_status >> t_dbt_snapshot
    t_dbt_snapshot >> t_dbt_run >> t_dbt_test
