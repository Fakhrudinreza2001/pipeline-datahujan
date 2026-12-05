"""
Modul Transform & Data Wrangling (PostgreSQL Layer BRONZE -> Layer SILVER).
Membaca data mentah dari bronze.raw_openmeteo_daily, membersihkan, menghitung
klasifikasi BMKG, Hari Tanpa Hujan (HTH), serta rolling 7 hari, lalu upsert ke silver.
"""
from __future__ import annotations

import pandas as pd
from psycopg2.extras import execute_values

from scripts.db_utils import classify_bmkg_rain, get_pg_conn, init_schema_ddl, to_pg_tuples
from scripts.locations_38_provinsi import LOCATIONS_38_PROVINSI

SQL_UPSERT_SILVER = """
INSERT INTO silver.clean_daily_weather (
    location_id, province_name, capital_city, island_group,
    observation_date, precipitation_mm, rain_mm, precipitation_hours,
    temp_max_c, temp_min_c, temp_mean_c, temp_range_c,
    wind_speed_max_kmh, wmo_weather_code, intensity_id,
    bmkg_rain_category, is_rainy_day, consecutive_dry_days, rolling_7d_precip_mm
) VALUES %s
ON CONFLICT (location_id, observation_date) DO UPDATE SET
    precipitation_mm     = EXCLUDED.precipitation_mm,
    rain_mm              = EXCLUDED.rain_mm,
    precipitation_hours  = EXCLUDED.precipitation_hours,
    temp_max_c           = EXCLUDED.temp_max_c,
    temp_min_c           = EXCLUDED.temp_min_c,
    temp_mean_c          = EXCLUDED.temp_mean_c,
    temp_range_c         = EXCLUDED.temp_range_c,
    wind_speed_max_kmh   = EXCLUDED.wind_speed_max_kmh,
    wmo_weather_code     = EXCLUDED.wmo_weather_code,
    intensity_id         = EXCLUDED.intensity_id,
    bmkg_rain_category   = EXCLUDED.bmkg_rain_category,
    is_rainy_day         = EXCLUDED.is_rainy_day,
    consecutive_dry_days = EXCLUDED.consecutive_dry_days,
    rolling_7d_precip_mm = EXCLUDED.rolling_7d_precip_mm,
    processed_at         = NOW();
"""


def transform_bronze_to_silver() -> int:
    """Membaca seluruh data Bronze, lakukan wrangling & enrichment BMKG, lalu simpan ke Silver."""
    init_schema_ddl()
    df_locations = pd.DataFrame(LOCATIONS_38_PROVINSI)

    with get_pg_conn() as conn:
        df_bronze = pd.read_sql(
            """
            SELECT
                location_id, observation_date, precipitation_sum, rain_sum,
                precipitation_hours, weather_code, temperature_2m_max,
                temperature_2m_min, temperature_2m_mean, wind_speed_10m_max
            FROM bronze.raw_openmeteo_daily
            """,
            con=conn,
        )

    if df_bronze.empty:
        raise ValueError("bronze.raw_openmeteo_daily kosong! Jalankan tahap Extract terlebih dahulu.")

    df = df_bronze.drop_duplicates(subset=["location_id", "observation_date"], keep="last").copy()
    df["observation_date"] = pd.to_datetime(df["observation_date"]).dt.date

    # 1. Hapus baris ujung tanggal tanpa nilai presipitasi (jeda rilis ERA5)
    df = df.dropna(subset=["precipitation_sum"]).copy()

    # 2. Standarisasi nilai fisik & imputasi median per lokasi jika ada celah kecil
    df["precipitation_mm"] = pd.to_numeric(df["precipitation_sum"], errors="coerce").clip(lower=0.0).round(2)
    df["rain_mm"] = (
        pd.to_numeric(df["rain_sum"], errors="coerce")
        .fillna(df["precipitation_mm"])
        .clip(lower=0.0)
        .round(2)
    )
    df["precipitation_hours"] = (
        pd.to_numeric(df["precipitation_hours"], errors="coerce")
        .fillna(0.0)
        .clip(lower=0.0, upper=24.0)
        .round(2)
    )

    for src_col, dst_col in (
        ("temperature_2m_max", "temp_max_c"),
        ("temperature_2m_min", "temp_min_c"),
        ("temperature_2m_mean", "temp_mean_c"),
        ("wind_speed_10m_max", "wind_speed_max_kmh"),
    ):
        df[src_col] = pd.to_numeric(df[src_col], errors="coerce")
        df[dst_col] = (
            df.groupby("location_id")[src_col]
            .transform(lambda s: s.fillna(s.median()))
            .round(2)
        )

    df["temp_range_c"] = (df["temp_max_c"] - df["temp_min_c"]).round(2)
    df["wmo_weather_code"] = pd.to_numeric(df["weather_code"], errors="coerce").fillna(0).astype(int)

    # 3. Gabungkan atribut referensi lokasi
    df = df.merge(
        df_locations[["location_id", "province_name", "capital_city", "island_group"]],
        on="location_id",
        how="left",
    )

    # 4. Klasifikasi 6 tingkat curah hujan BMKG
    classified = df["precipitation_mm"].map(classify_bmkg_rain)
    df["intensity_id"] = [c[0] for c in classified]
    df["bmkg_rain_category"] = [c[1] for c in classified]
    df["is_rainy_day"] = df["precipitation_mm"] >= 0.5

    # 5. Feature Engineering Time-Series: HTH & Akumulasi Hujan 7 Hari
    df = df.sort_values(["location_id", "observation_date"]).reset_index(drop=True)
    is_dry = (~df["is_rainy_day"]).astype(int)
    rain_block = df.groupby("location_id")["is_rainy_day"].cumsum()
    df["consecutive_dry_days"] = is_dry.groupby([df["location_id"], rain_block]).cumsum()

    df["rolling_7d_precip_mm"] = (
        df.groupby("location_id")["precipitation_mm"]
        .transform(lambda s: s.rolling(window=7, min_periods=1).sum())
        .round(2)
    )

    # 6. Validasi kualitas data sebelum simpan ke Silver
    assert df["precipitation_mm"].isna().sum() == 0, "Masih ada precipitation_mm NULL!"
    assert df["bmkg_rain_category"].isna().sum() == 0, "Masih ada kategori BMKG NULL!"
    assert df.duplicated(subset=["location_id", "observation_date"]).sum() == 0, "Ada duplikat!"

    silver_cols = [
        "location_id", "province_name", "capital_city", "island_group",
        "observation_date", "precipitation_mm", "rain_mm", "precipitation_hours",
        "temp_max_c", "temp_min_c", "temp_mean_c", "temp_range_c",
        "wind_speed_max_kmh", "wmo_weather_code", "intensity_id",
        "bmkg_rain_category", "is_rainy_day", "consecutive_dry_days", "rolling_7d_precip_mm",
    ]

    with get_pg_conn() as conn:
        with conn.cursor() as cur:
            execute_values(cur, SQL_UPSERT_SILVER, to_pg_tuples(df, silver_cols), page_size=2500)
        conn.commit()

    n_prov = df["location_id"].nunique()
    print(f"[Silver] Transformasi selesai! {len(df):,} baris ({n_prov}/38 provinsi) di-upsert ke silver.clean_daily_weather.")
    return len(df)
