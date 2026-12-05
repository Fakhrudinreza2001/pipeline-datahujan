"""
DAG Backfill Historis (Manual Trigger): Menarik data hujan tahun 2000 s/d 2019
secara bertahap per blok 5 tahun untuk seluruh 38 Ibu Kota Provinsi, lalu
memproses ulang Silver & Gold Star Schema (melengkapi 2000-2026).
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "fakhrudin_reza",
    "depends_on_past": False,
    "retries": 4,
    "retry_delay": timedelta(minutes=15),
}

BACKFILL_BLOCKS = [
    ("2000_2004", "2000-01-01", "2004-12-31"),
    ("2005_2009", "2005-01-01", "2009-12-31"),
    ("2010_2014", "2010-01-01", "2014-12-31"),
    ("2015_2019", "2015-01-01", "2019-12-31"),
]


def task_backfill_block(start_date: str, end_date: str) -> int:
    from scripts.extract_weather import extract_openmeteo_to_bronze

    return extract_openmeteo_to_bronze(
        start_date=start_date,
        end_date=end_date,
        batch_size=4,
        chunk_years=5,
        sleep_sec=3.0,
        skip_existing=True,
    )


def task_transform_silver() -> int:
    from scripts.transform_wrangling import transform_bronze_to_silver

    return transform_bronze_to_silver()


def task_load_gold() -> dict:
    from scripts.load_gold_star_schema import load_silver_to_gold

    return load_silver_to_gold()


def task_sync_bigquery() -> dict:
    from scripts.sync_postgres_to_bigquery import sync_gold_postgres_to_bigquery

    return sync_gold_postgres_to_bigquery(skip_if_unconfigured=True)


with DAG(
    dag_id="hujan_historical_backfill_2000",
    description="Backfill Historis 2000-2019 (per 5 tahun) -> Bronze -> Silver -> Gold",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Jakarta"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["hujan", "backfill", "2000-2019"],
) as dag:

    prev_task = None
    for label, s_dt, e_dt in BACKFILL_BLOCKS:
        t_block = PythonOperator(
            task_id=f"backfill_{label}",
            python_callable=task_backfill_block,
            op_kwargs={"start_date": s_dt, "end_date": e_dt},
        )
        if prev_task is not None:
            prev_task >> t_block
        prev_task = t_block

    t_transform_silver = PythonOperator(
        task_id="transform_bronze_to_silver",
        python_callable=task_transform_silver,
    )

    t_load_gold = PythonOperator(
        task_id="load_silver_to_gold",
        python_callable=task_load_gold,
    )

    t_sync_bq = PythonOperator(
        task_id="sync_gold_to_bigquery",
        python_callable=task_sync_bigquery,
    )

    prev_task >> t_transform_silver >> t_load_gold >> t_sync_bq
