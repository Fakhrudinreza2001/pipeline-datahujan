"""
DAG Harian (Incremental): Pipeline Data Hujan 38 Provinsi Indonesia.
Jadwal: Setiap hari pukul 07:00 WIB (Asia/Jakarta).
Alur: [Extract Open-Meteo + Extract BMKG] -> Transform Silver -> Load Gold -> DQ Check.
"""
from __future__ import annotations

from datetime import date, timedelta

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "fakhrudin_reza",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


def task_extract_openmeteo_incremental() -> int:
    from scripts.extract_weather import extract_openmeteo_to_bronze

    # Tarik jendela 14 hari terakhir (sampai H-5 ERA5) agar update terbaru selalu ter-upsert
    start_str = (date.today() - timedelta(days=14)).isoformat()
    end_str = (date.today() - timedelta(days=5)).isoformat()
    return extract_openmeteo_to_bronze(
        start_date=start_str,
        end_date=end_str,
        batch_size=4,
        chunk_years=1,
        sleep_sec=1.5,
    )


def task_extract_bmkg_forecast() -> int:
    from scripts.extract_weather import extract_bmkg_to_bronze

    return extract_bmkg_to_bronze()


def task_transform_silver() -> int:
    from scripts.transform_wrangling import transform_bronze_to_silver

    return transform_bronze_to_silver()


def task_load_gold() -> dict:
    from scripts.load_gold_star_schema import load_silver_to_gold

    return load_silver_to_gold()


def task_data_quality_check() -> None:
    from scripts.db_utils import get_pg_conn

    with get_pg_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    COUNT(*) AS total_rows,
                    COUNT(DISTINCT location_id) AS n_prov,
                    COUNT(*) FILTER (WHERE precipitation_mm IS NULL) AS null_precip
                FROM gold.fact_daily_rainfall;
                """
            )
            total_rows, n_prov, null_precip = cur.fetchone()

    print(f"[DQ Check] fact_daily_rainfall: rows={total_rows:,}, n_prov={n_prov}/38, null={null_precip}")
    if n_prov != 38:
        raise ValueError(f"Data Quality GAGAL: jumlah provinsi di Gold = {n_prov}, seharusnya 38!")
    if null_precip > 0:
        raise ValueError(f"Data Quality GAGAL: ditemukan {null_precip} nilai precipitation_mm NULL!")


def task_sync_bigquery() -> dict:
    from scripts.sync_postgres_to_bigquery import sync_gold_postgres_to_bigquery

    return sync_gold_postgres_to_bigquery(skip_if_unconfigured=True)


with DAG(
    dag_id="hujan_daily_etl_pipeline",
    description="ETL Harian Incremental: Open-Meteo & BMKG -> Bronze -> Silver -> Gold Star Schema",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Jakarta"),
    schedule="0 7 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["hujan", "medallion", "daily", "postgresql"],
) as dag:

    t_extract_om = PythonOperator(
        task_id="extract_openmeteo_incremental",
        python_callable=task_extract_openmeteo_incremental,
    )

    t_extract_bmkg = PythonOperator(
        task_id="extract_bmkg_forecast",
        python_callable=task_extract_bmkg_forecast,
    )

    t_transform_silver = PythonOperator(
        task_id="transform_bronze_to_silver",
        python_callable=task_transform_silver,
    )

    t_load_gold = PythonOperator(
        task_id="load_silver_to_gold",
        python_callable=task_load_gold,
    )

    t_dq_check = PythonOperator(
        task_id="data_quality_check_gold",
        python_callable=task_data_quality_check,
    )

    t_sync_bq = PythonOperator(
        task_id="sync_gold_to_bigquery",
        python_callable=task_sync_bigquery,
    )

    [t_extract_om, t_extract_bmkg] >> t_transform_silver >> t_load_gold >> t_dq_check >> t_sync_bq
