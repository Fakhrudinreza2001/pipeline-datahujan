"""
Modul Load Star Schema (PostgreSQL Layer SILVER -> Layer GOLD).
Mengisi dimensi (dim_location, dim_date) serta tabel fakta (fact_daily_rainfall,
fact_bmkg_forecast) secara idempotent di PostgreSQL.
"""
from __future__ import annotations

import pandas as pd
from psycopg2.extras import execute_values

from scripts.db_utils import classify_bmkg_rain, get_pg_conn, init_schema_ddl, to_pg_tuples
from scripts.locations_38_provinsi import LOCATIONS_38_PROVINSI

NAMA_BULAN = {
    1: "Januari", 2: "Februari", 3: "Maret", 4: "April",
    5: "Mei", 6: "Juni", 7: "Juli", 8: "Agustus",
    9: "September", 10: "Oktober", 11: "November", 12: "Desember",
}
NAMA_HARI = {
    0: "Senin", 1: "Selasa", 2: "Rabu", 3: "Kamis",
    4: "Jumat", 5: "Sabtu", 6: "Minggu",
}


def load_silver_to_gold() -> dict:
    """Memuat seluruh dimensi & tabel fakta Star Schema ke schema gold PostgreSQL."""
    init_schema_ddl()
    df_locations = pd.DataFrame(LOCATIONS_38_PROVINSI)

    # 1. Bangun kalender dim_date (2000-01-01 s/d 2030-12-31)
    cal_dates = pd.date_range("2000-01-01", "2030-12-31", freq="D")
    df_dim_date = pd.DataFrame({
        "date_key": cal_dates.strftime("%Y%m%d").astype(int),
        "full_date": cal_dates.date,
        "year": cal_dates.year,
        "quarter": cal_dates.quarter,
        "month": cal_dates.month,
        "month_name": [NAMA_BULAN[m] for m in cal_dates.month],
        "day_of_month": cal_dates.day,
        "day_of_week": cal_dates.dayofweek + 1,
        "day_name": [NAMA_HARI[d] for d in cal_dates.dayofweek],
        "is_weekend": cal_dates.dayofweek >= 5,
        "indonesian_season": [
            "Musim Hujan (Okt-Mar)" if m in (10, 11, 12, 1, 2, 3) else "Musim Kemarau (Apr-Sep)"
            for m in cal_dates.month
        ],
    })

    # 2. Baca data Silver historis & Bronze prakiraan BMKG
    with get_pg_conn() as conn:
        df_silver = pd.read_sql("SELECT * FROM silver.clean_daily_weather", con=conn)
        df_bmkg_raw = pd.read_sql("SELECT * FROM bronze.raw_bmkg_forecast", con=conn)

    df_fact_rain = df_silver.copy()
    df_fact_rain["date_key"] = pd.to_datetime(df_fact_rain["observation_date"]).dt.strftime("%Y%m%d").astype(int)

    # Agregasi prakiraan BMKG per 3 jam -> ringkasan harian
    if not df_bmkg_raw.empty:
        df_bmkg_raw["forecast_date"] = pd.to_datetime(df_bmkg_raw["local_datetime"]).dt.date
        for num_col in ("precipitation_mm", "temperature_c", "humidity_pct", "wind_speed_kmh"):
            df_bmkg_raw[num_col] = pd.to_numeric(df_bmkg_raw[num_col], errors="coerce")

        df_bmkg_fact = (
            df_bmkg_raw.groupby(["location_id", "forecast_date"], as_index=False)
            .agg(
                total_precip_mm=("precipitation_mm", lambda s: round(s.fillna(0.0).sum(), 2)),
                temp_min_c=("temperature_c", "min"),
                temp_max_c=("temperature_c", "max"),
                avg_humidity_pct=("humidity_pct", lambda s: round(s.mean(), 2)),
                max_wind_kmh=("wind_speed_kmh", "max"),
                dominant_weather_desc=("weather_desc", lambda s: s.mode().iloc[0] if not s.mode().empty else "Berawan"),
            )
        )
        df_bmkg_fact["intensity_id"] = df_bmkg_fact["total_precip_mm"].map(lambda x: classify_bmkg_rain(x)[0])
        df_bmkg_fact["forecast_date_key"] = (
            pd.to_datetime(df_bmkg_fact["forecast_date"]).dt.strftime("%Y%m%d").astype(int)
        )
    else:
        df_bmkg_fact = pd.DataFrame()

    # 3. Upsert berurutan mengikuti Foreign Key (dim_location -> dim_date -> facts)
    dim_loc_cols = [
        "location_id", "province_code", "province_name", "capital_city",
        "island_group", "latitude", "longitude", "timezone_name", "bmkg_adm4_code",
    ]
    dim_date_cols = [
        "date_key", "full_date", "year", "quarter", "month", "month_name",
        "day_of_month", "day_of_week", "day_name", "is_weekend", "indonesian_season",
    ]
    fact_rain_cols = [
        "date_key", "location_id", "intensity_id", "observation_date",
        "precipitation_mm", "rain_mm", "precipitation_hours",
        "temp_max_c", "temp_min_c", "temp_mean_c", "temp_range_c",
        "wind_speed_max_kmh", "wmo_weather_code", "is_rainy_day",
        "consecutive_dry_days", "rolling_7d_precip_mm",
    ]

    with get_pg_conn() as conn:
        with conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO gold.dim_location (
                    location_id, province_code, province_name, capital_city,
                    island_group, latitude, longitude, timezone_name, bmkg_adm4_code
                ) VALUES %s
                ON CONFLICT (location_id) DO UPDATE SET
                    province_name  = EXCLUDED.province_name,
                    capital_city   = EXCLUDED.capital_city,
                    island_group   = EXCLUDED.island_group,
                    latitude       = EXCLUDED.latitude,
                    longitude      = EXCLUDED.longitude,
                    bmkg_adm4_code = EXCLUDED.bmkg_adm4_code;
                """,
                to_pg_tuples(df_locations, dim_loc_cols),
                page_size=500,
            )

            execute_values(
                cur,
                """
                INSERT INTO gold.dim_date (
                    date_key, full_date, year, quarter, month, month_name,
                    day_of_month, day_of_week, day_name, is_weekend, indonesian_season
                ) VALUES %s
                ON CONFLICT (date_key) DO NOTHING;
                """,
                to_pg_tuples(df_dim_date, dim_date_cols),
                page_size=3000,
            )

            execute_values(
                cur,
                """
                INSERT INTO gold.fact_daily_rainfall (
                    date_key, location_id, intensity_id, observation_date,
                    precipitation_mm, rain_mm, precipitation_hours,
                    temp_max_c, temp_min_c, temp_mean_c, temp_range_c,
                    wind_speed_max_kmh, wmo_weather_code, is_rainy_day,
                    consecutive_dry_days, rolling_7d_precip_mm
                ) VALUES %s
                ON CONFLICT (location_id, date_key) DO UPDATE SET
                    intensity_id         = EXCLUDED.intensity_id,
                    precipitation_mm     = EXCLUDED.precipitation_mm,
                    rain_mm              = EXCLUDED.rain_mm,
                    precipitation_hours  = EXCLUDED.precipitation_hours,
                    temp_max_c           = EXCLUDED.temp_max_c,
                    temp_min_c           = EXCLUDED.temp_min_c,
                    temp_mean_c          = EXCLUDED.temp_mean_c,
                    temp_range_c         = EXCLUDED.temp_range_c,
                    wind_speed_max_kmh   = EXCLUDED.wind_speed_max_kmh,
                    wmo_weather_code     = EXCLUDED.wmo_weather_code,
                    is_rainy_day         = EXCLUDED.is_rainy_day,
                    consecutive_dry_days = EXCLUDED.consecutive_dry_days,
                    rolling_7d_precip_mm = EXCLUDED.rolling_7d_precip_mm,
                    loaded_at            = NOW();
                """,
                to_pg_tuples(df_fact_rain, fact_rain_cols),
                page_size=2500,
            )

            if not df_bmkg_fact.empty:
                fact_bmkg_cols = [
                    "forecast_date_key", "location_id", "intensity_id", "forecast_date",
                    "total_precip_mm", "temp_min_c", "temp_max_c",
                    "avg_humidity_pct", "max_wind_kmh", "dominant_weather_desc",
                ]
                execute_values(
                    cur,
                    """
                    INSERT INTO gold.fact_bmkg_forecast (
                        forecast_date_key, location_id, intensity_id, forecast_date,
                        total_precip_mm, temp_min_c, temp_max_c,
                        avg_humidity_pct, max_wind_kmh, dominant_weather_desc
                    ) VALUES %s
                    ON CONFLICT (location_id, forecast_date_key) DO UPDATE SET
                        intensity_id          = EXCLUDED.intensity_id,
                        total_precip_mm       = EXCLUDED.total_precip_mm,
                        temp_min_c            = EXCLUDED.temp_min_c,
                        temp_max_c            = EXCLUDED.temp_max_c,
                        avg_humidity_pct      = EXCLUDED.avg_humidity_pct,
                        max_wind_kmh          = EXCLUDED.max_wind_kmh,
                        dominant_weather_desc = EXCLUDED.dominant_weather_desc,
                        fetched_at            = NOW();
                    """,
                    to_pg_tuples(df_bmkg_fact, fact_bmkg_cols),
                    page_size=500,
                )
        conn.commit()

    summary = {
        "fact_daily_rainfall_rows": len(df_fact_rain),
        "fact_daily_rainfall_provinces": int(df_fact_rain["location_id"].nunique()),
        "fact_bmkg_forecast_rows": len(df_bmkg_fact),
    }
    print(f"[Gold] Star Schema selesai di-load: {summary}")
    return summary
