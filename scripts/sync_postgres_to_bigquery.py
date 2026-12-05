"""
Modul Sync Data Warehouse: PostgreSQL (gold.*) -> Google BigQuery (Star Schema).
Menggunakan Batch Load (load_table_from_dataframe + WRITE_TRUNCATE) yang 100% gratis
bahkan di BigQuery Sandbox (tanpa kartu kredit), lengkap dengan Partitioning & Clustering.
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Dict, List, Optional

import pandas as pd
from google.cloud import bigquery
from google.oauth2 import service_account

from scripts.db_utils import get_pg_conn, get_project_root


def _resolve_credentials_path() -> Path:
    env_path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS", "")
    if env_path and Path(env_path).is_file():
        return Path(env_path)
    default_path = get_project_root() / "config" / "gcp-service-account.json"
    return default_path


def _prepare_dataframe(df: pd.DataFrame, date_cols: List[str], float_cols: List[str], int_cols: List[str]) -> pd.DataFrame:
    """Normalisasi tipe data PostgreSQL (Decimal/Date) agar rapi di BigQuery & Looker Studio."""
    out = df.copy()
    for col in date_cols:
        if col in out.columns:
            out[col] = pd.to_datetime(out[col]).dt.date
    for col in float_cols:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").astype("float64")
    for col in int_cols:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").astype("Int64")
    return out


def sync_gold_postgres_to_bigquery(
    project_id: Optional[str] = None,
    dataset_id: Optional[str] = None,
    location: str = "asia-southeast2",
    skip_if_unconfigured: bool = False,
) -> Dict[str, int]:
    """Menyalin 5 tabel Star Schema (gold.*) dari PostgreSQL ke Google BigQuery."""
    cred_path = _resolve_credentials_path()
    target_project = project_id or os.getenv("GCP_PROJECT_ID", "").strip()
    target_dataset = dataset_id or os.getenv("BQ_DATASET_GOLD", "dwh_hujan").strip()
    target_location = os.getenv("BQ_LOCATION", location)

    if not cred_path.is_file():
        msg = (
            f"[BigQuery] File key belum ditemukan di {cred_path}. "
            "Letakkan gcp-service-account.json di folder config/."
        )
        if skip_if_unconfigured:
            print(msg + " -> Dilewati sementara.")
            return {}
        raise FileNotFoundError(msg)

    credentials = service_account.Credentials.from_service_account_file(str(cred_path))
    if not target_project or target_project == "your-gcp-project-id":
        target_project = (credentials.project_id or "").strip()

    if not target_project:
        msg = "[BigQuery] GCP_PROJECT_ID kosong dan tidak terbaca dari file JSON."
        if skip_if_unconfigured:
            print(msg + " -> Dilewati sementara.")
            return {}
        raise ValueError(msg)

    client = bigquery.Client(project=target_project, credentials=credentials, location=target_location)

    # 1. Pastikan Dataset BigQuery tersedia (region Jakarta: asia-southeast2)
    full_dataset_id = f"{target_project}.{target_dataset}"
    dataset = bigquery.Dataset(full_dataset_id)
    dataset.location = target_location
    client.create_dataset(dataset, exists_ok=True)
    print(f"[BigQuery] Dataset siap: {full_dataset_id} (region: {target_location})")

    # 2. Definisi 5 tabel Star Schema yang akan disinkronkan
    tables_spec = [
        {
            "pg_table": "gold.dim_location",
            "bq_table": "dim_location",
            "date_cols": [],
            "float_cols": ["latitude", "longitude"],
            "int_cols": [],
            "partition_field": None,
            "clustering_fields": None,
            "schema": None,
        },
        {
            "pg_table": "gold.dim_date",
            "bq_table": "dim_date",
            "date_cols": ["full_date"],
            "float_cols": [],
            "int_cols": ["date_key", "year", "quarter", "month", "day_of_month", "day_of_week"],
            "partition_field": None,
            "clustering_fields": None,
            "schema": [bigquery.SchemaField("full_date", "DATE")],
        },
        {
            "pg_table": "gold.dim_rain_intensity",
            "bq_table": "dim_rain_intensity",
            "date_cols": [],
            "float_cols": ["min_mm", "max_mm"],
            "int_cols": ["intensity_id"],
            "partition_field": None,
            "clustering_fields": None,
            "schema": None,
        },
        {
            "pg_table": "gold.fact_daily_rainfall",
            "bq_table": "fact_daily_rainfall",
            "date_cols": ["observation_date"],
            "float_cols": [
                "precipitation_mm", "rain_mm", "precipitation_hours",
                "temp_max_c", "temp_min_c", "temp_mean_c", "temp_range_c",
                "wind_speed_max_kmh", "rolling_7d_precip_mm",
            ],
            "int_cols": ["date_key", "intensity_id", "wmo_weather_code", "consecutive_dry_days"],
            "partition_field": None,
            "clustering_fields": ["observation_date", "location_id", "intensity_id"],
            "schema": [bigquery.SchemaField("observation_date", "DATE")],
        },
        {
            "pg_table": "gold.fact_bmkg_forecast",
            "bq_table": "fact_bmkg_forecast",
            "date_cols": ["forecast_date"],
            "float_cols": [
                "total_precip_mm", "temp_min_c", "temp_max_c",
                "avg_humidity_pct", "max_wind_kmh",
            ],
            "int_cols": ["forecast_date_key", "intensity_id"],
            "partition_field": None,
            "clustering_fields": ["forecast_date", "location_id"],
            "schema": [bigquery.SchemaField("forecast_date", "DATE")],
        },
    ]

    loaded_counts: Dict[str, int] = {}

    with get_pg_conn() as conn:
        for spec in tables_spec:
            df = pd.read_sql(f"SELECT * FROM {spec['pg_table']}", con=conn)
            df = _prepare_dataframe(df, spec["date_cols"], spec["float_cols"], spec["int_cols"])

            job_config = bigquery.LoadJobConfig(
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            )
            if spec["schema"]:
                job_config.schema = spec["schema"]
            if spec["partition_field"]:
                job_config.time_partitioning = bigquery.TimePartitioning(
                    type_=bigquery.TimePartitioningType.MONTH,
                    field=spec["partition_field"],
                )
            if spec["clustering_fields"]:
                job_config.clustering_fields = spec["clustering_fields"]

            table_ref = f"{full_dataset_id}.{spec['bq_table']}"
            job = client.load_table_from_dataframe(df, table_ref, job_config=job_config)
            job.result()

            loaded_counts[spec["bq_table"]] = len(df)
            print(f"  -> Synced {spec['pg_table']} -> {table_ref} ({len(df):,} baris)")

    # 3. Buat 2 View siap-pakai untuk Looker Studio (pre-JOIN Star Schema + kolom peta lat_lon)
    view_daily_sql = f"""
    CREATE OR REPLACE VIEW `{full_dataset_id}.vw_looker_daily_rainfall` AS
    SELECT
        f.observation_date,
        d.year,
        d.quarter,
        d.month,
        d.month_name,
        d.indonesian_season,
        d.is_weekend,
        l.location_id,
        l.province_name,
        l.capital_city,
        l.island_group,
        l.latitude,
        l.longitude,
        CONCAT(CAST(l.latitude AS STRING), ',', CAST(l.longitude AS STRING)) AS lat_lon,
        f.precipitation_mm,
        f.rain_mm,
        f.precipitation_hours,
        f.rolling_7d_precip_mm,
        f.temp_max_c,
        f.temp_min_c,
        f.temp_mean_c,
        f.temp_range_c,
        f.wind_speed_max_kmh,
        f.is_rainy_day,
        f.consecutive_dry_days,
        r.intensity_id,
        r.category_name AS bmkg_category,
        r.bmkg_alert_level
    FROM `{full_dataset_id}.fact_daily_rainfall` f
    JOIN `{full_dataset_id}.dim_location` l       ON f.location_id = l.location_id
    JOIN `{full_dataset_id}.dim_date` d           ON f.date_key = d.date_key
    JOIN `{full_dataset_id}.dim_rain_intensity` r ON f.intensity_id = r.intensity_id
    """

    view_forecast_sql = f"""
    CREATE OR REPLACE VIEW `{full_dataset_id}.vw_looker_bmkg_forecast` AS
    SELECT
        fc.forecast_date,
        l.location_id,
        l.province_name,
        l.capital_city,
        l.island_group,
        CONCAT(CAST(l.latitude AS STRING), ',', CAST(l.longitude AS STRING)) AS lat_lon,
        fc.total_precip_mm,
        fc.temp_min_c,
        fc.temp_max_c,
        fc.avg_humidity_pct,
        fc.max_wind_kmh,
        fc.dominant_weather_desc,
        r.category_name AS bmkg_category,
        r.bmkg_alert_level
    FROM `{full_dataset_id}.fact_bmkg_forecast` fc
    JOIN `{full_dataset_id}.dim_location` l       ON fc.location_id = l.location_id
    JOIN `{full_dataset_id}.dim_rain_intensity` r ON fc.intensity_id = r.intensity_id
    """

    client.query(view_daily_sql).result()
    client.query(view_forecast_sql).result()
    print(f"  -> Created Looker Views: {full_dataset_id}.vw_looker_daily_rainfall & vw_looker_bmkg_forecast")

    print(f"[BigQuery] Sinkronisasi Star Schema SELESAI! Ringkasan: {loaded_counts}")
    return loaded_counts


if __name__ == "__main__":
    sync_gold_postgres_to_bigquery(skip_if_unconfigured=False)
