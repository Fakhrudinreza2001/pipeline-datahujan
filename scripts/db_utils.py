"""
Utilitas koneksi PostgreSQL & helper umum untuk seluruh modul ETL Pipeline Hujan.
Kompatibel penuh dengan Python 3.8 (Airflow 2.8) maupun Python 3.11 (JupyterLab).
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import List, Sequence, Tuple

import pandas as pd
import psycopg2


def get_project_root() -> Path:
    """Deteksi otomatis root folder proyek di Docker Airflow, Jupyter, atau lokal."""
    for candidate in (Path("/opt/airflow"), Path("/home/jovyan")):
        if (candidate / "sql").exists() and (candidate / "scripts").exists():
            return candidate
    return Path(__file__).resolve().parent.parent


def get_pg_conn():
    """Membuka koneksi psycopg2 ke database PostgreSQL hujan_dwh."""
    return psycopg2.connect(
        host=os.getenv("DWH_DB_HOST", "localhost"),
        port=int(os.getenv("DWH_DB_PORT", "5434")),
        dbname=os.getenv("DWH_DB_NAME", "hujan_dwh"),
        user=os.getenv("DWH_DB_USER", "hujan_user"),
        password=os.getenv("DWH_DB_PASSWORD", "hujan_pass123"),
    )


def init_schema_ddl() -> None:
    """Menjalankan file DDL idempotent untuk memastikan tabel Bronze, Silver, dan Gold siap."""
    ddl_path = get_project_root() / "sql" / "ddl_medallion_star_schema.sql"
    ddl_sql = ddl_path.read_text(encoding="utf-8")
    with get_pg_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(ddl_sql)
        conn.commit()


def to_pg_tuples(df: pd.DataFrame, columns: Sequence[str]) -> List[Tuple]:
    """Konversi DataFrame ke tuple Python murni (NaN/NaT -> None untuk SQL NULL)."""
    return [
        tuple(
            None if pd.isna(val) else (val.item() if hasattr(val, "item") else val)
            for val in row
        )
        for row in df[list(columns)].to_numpy()
    ]


def classify_bmkg_rain(mm: float) -> Tuple[int, str]:
    """Klasifikasi 6 tingkat intensitas curah hujan harian sesuai standar resmi BMKG."""
    if pd.isna(mm) or mm < 0.5:
        return (0, "Berawan / Tidak Hujan")
    if mm <= 20.0:
        return (1, "Hujan Ringan")
    if mm <= 50.0:
        return (2, "Hujan Sedang")
    if mm <= 100.0:
        return (3, "Hujan Lebat")
    if mm <= 150.0:
        return (4, "Hujan Sangat Lebat")
    return (5, "Hujan Ekstrem")
