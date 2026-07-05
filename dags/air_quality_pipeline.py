import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config import LOGS_DIR
from src.ingestion.fetch_data import fetch_raw_data, save_raw_data
from src.processing.clean_data import clean_data
from src.storage.save_data import save_data
from src.utils.logger import setup_logger

logger = setup_logger("air_quality_pipeline", LOGS_DIR / "pipeline.log")

default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def _fetch_data(**context) -> str:
    logger.info("Task fetch_data — started")
    start = time.perf_counter()

    raw = fetch_raw_data()
    filepath = save_raw_data(raw)

    context["ti"].xcom_push(key="raw_filepath", value=filepath)

    elapsed = time.perf_counter() - start
    logger.info("Task fetch_data — finished in %.2fs", elapsed)
    return filepath


def _clean_data(**context) -> int:
    logger.info("Task clean_data — started")
    start = time.perf_counter()

    raw_filepath = context["ti"].xcom_pull(
        key="raw_filepath", task_ids="fetch_data"
    )
    if not raw_filepath:
        raise ValueError("No raw filepath found in XCom")

    import json
    with open(raw_filepath, "r", encoding="utf-8") as f:
        raw_data = json.load(f)

    df = clean_data(raw_data)
    record_count = len(df)

    context["ti"].xcom_push(key="clean_record_count", value=record_count)

    df_parquet_path = str(
        Path(raw_filepath).parent.parent / "processed" / "_clean_temp.parquet"
    )
    df.to_parquet(df_parquet_path, index=False)
    context["ti"].xcom_push(key="clean_temp_path", value=df_parquet_path)

    elapsed = time.perf_counter() - start
    logger.info("Task clean_data — finished in %.2fs — %d records", elapsed, record_count)
    return record_count


def _save_data(**context) -> dict:
    logger.info("Task save_data — started")
    start = time.perf_counter()

    temp_path = context["ti"].xcom_pull(
        key="clean_temp_path", task_ids="clean_data"
    )
    if not temp_path:
        raise ValueError("No clean temp path found in XCom")

    import pandas as pd
    df = pd.read_parquet(temp_path)

    paths = save_data(df)

    Path(temp_path).unlink(missing_ok=True)

    elapsed = time.perf_counter() - start
    logger.info(
        "Task save_data — finished in %.2fs — CSV: %s — Parquet: %s",
        elapsed,
        paths["csv"],
        paths["parquet"],
    )
    return paths


with DAG(
    dag_id="air_quality_pipeline",
    default_args=default_args,
    description="Automated ETL pipeline for air quality data from OpenAQ",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["air-quality", "etl"],
) as dag:

    fetch_data = PythonOperator(
        task_id="fetch_data",
        python_callable=_fetch_data,
    )

    clean_data = PythonOperator(
        task_id="clean_data",
        python_callable=_clean_data,
    )

    save_data = PythonOperator(
        task_id="save_data",
        python_callable=_save_data,
    )

    fetch_data >> clean_data >> save_data
