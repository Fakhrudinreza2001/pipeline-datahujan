"""
Modul Extract (API -> PostgreSQL Layer BRONZE).
- Open-Meteo Archive API: multi-location batching + chunking per tahun + retry anti-429.
- BMKG Public Forecast API: prakiraan 3 hari ke depan untuk 38 Ibu Kota Provinsi.
"""
from __future__ import annotations

import re
import time
from datetime import date, datetime, timedelta
from typing import List, Optional

import pandas as pd
import requests
from psycopg2.extras import execute_values

from scripts.db_utils import get_pg_conn, init_schema_ddl, to_pg_tuples
from scripts.locations_38_provinsi import LOCATIONS_38_PROVINSI

OPENMETEO_URL = "https://archive-api.open-meteo.com/v1/archive"
BMKG_URL = "https://api.bmkg.go.id/publik/prakiraan-cuaca"

DAILY_VARS = ",".join([
    "precipitation_sum",
    "rain_sum",
    "precipitation_hours",
    "weather_code",
    "temperature_2m_max",
    "temperature_2m_min",
    "temperature_2m_mean",
    "wind_speed_10m_max",
])

SQL_UPSERT_BRONZE_OM = """
INSERT INTO bronze.raw_openmeteo_daily (
    location_id, observation_date, precipitation_sum, rain_sum,
    precipitation_hours, weather_code, temperature_2m_max,
    temperature_2m_min, temperature_2m_mean, wind_speed_10m_max,
    batch_id, source_api
) VALUES %s
ON CONFLICT (location_id, observation_date) DO UPDATE SET
    precipitation_sum   = EXCLUDED.precipitation_sum,
    rain_sum            = EXCLUDED.rain_sum,
    precipitation_hours = EXCLUDED.precipitation_hours,
    weather_code        = EXCLUDED.weather_code,
    temperature_2m_max  = EXCLUDED.temperature_2m_max,
    temperature_2m_min  = EXCLUDED.temperature_2m_min,
    temperature_2m_mean = EXCLUDED.temperature_2m_mean,
    wind_speed_10m_max  = EXCLUDED.wind_speed_10m_max,
    batch_id            = EXCLUDED.batch_id,
    ingested_at         = NOW();
"""

SQL_UPSERT_BRONZE_BMKG = """
INSERT INTO bronze.raw_bmkg_forecast (
    location_id, adm4_code, local_datetime, utc_datetime,
    temperature_c, humidity_pct, precipitation_mm,
    wind_speed_kmh, wind_direction, cloud_cover_pct,
    weather_code, weather_desc
) VALUES %s
ON CONFLICT (location_id, local_datetime) DO UPDATE SET
    temperature_c    = EXCLUDED.temperature_c,
    humidity_pct     = EXCLUDED.humidity_pct,
    precipitation_mm = EXCLUDED.precipitation_mm,
    wind_speed_kmh   = EXCLUDED.wind_speed_kmh,
    wind_direction   = EXCLUDED.wind_direction,
    cloud_cover_pct  = EXCLUDED.cloud_cover_pct,
    weather_code     = EXCLUDED.weather_code,
    weather_desc     = EXCLUDED.weather_desc,
    ingested_at      = NOW();
"""


def _build_session() -> requests.Session:
    session = requests.Session()
    session.headers.update({"User-Agent": "PipelineHujanDEPortfolio/1.0"})
    return session


def _resolve_end_date(session: requests.Session, start_date: str, end_date: str) -> str:
    """Sesuaikan otomatis end_date jika melebihi batas ketersediaan arsip Open-Meteo."""
    try:
        resp = session.get(
            OPENMETEO_URL,
            params={
                "latitude": LOCATIONS_38_PROVINSI[0]["latitude"],
                "longitude": LOCATIONS_38_PROVINSI[0]["longitude"],
                "start_date": start_date,
                "end_date": end_date,
                "daily": "precipitation_sum",
                "timezone": "auto",
            },
            timeout=30,
        )
        if resp.status_code == 400 and "out of allowed range" in resp.text:
            match = re.search(r"to (\d{4}-\d{2}-\d{2})", resp.text)
            if match:
                return match.group(1)
    except requests.RequestException:
        pass
    return end_date


def _date_chunks(start_str: str, end_str: str, chunk_years: int = 5):
    """Memecah rentang tanggal panjang menjadi potongan beberapa tahun untuk checkpointing."""
    cur_start = date.fromisoformat(start_str)
    final_end = date.fromisoformat(end_str)
    while cur_start <= final_end:
        chunk_end = date(min(cur_start.year + chunk_years - 1, final_end.year), 12, 31)
        if chunk_end > final_end:
            chunk_end = final_end
        yield cur_start.isoformat(), chunk_end.isoformat()
        cur_start = chunk_end + timedelta(days=1)


def _get_complete_locations_in_bronze(start_str: str, end_str: str) -> set:
    """Mengembalikan location_id yang sudah memiliki >=98% hari lengkap di Bronze pada rentang tanggal."""
    expected_days = (date.fromisoformat(end_str) - date.fromisoformat(start_str)).days + 1
    min_required = int(expected_days * 0.98)
    with get_pg_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT location_id
                FROM bronze.raw_openmeteo_daily
                WHERE observation_date BETWEEN %s AND %s
                GROUP BY location_id
                HAVING COUNT(*) >= %s;
                """,
                (start_str, end_str, min_required),
            )
            return {row[0] for row in cur.fetchall()}


def extract_openmeteo_to_bronze(
    start_date: str,
    end_date: Optional[str] = None,
    location_ids: Optional[List[str]] = None,
    batch_size: int = 4,
    chunk_years: int = 5,
    sleep_sec: float = 2.0,
    skip_existing: bool = False,
) -> int:
    """Menarik data historis Open-Meteo secara batching & langsung checkpoint per batch ke bronze."""
    init_schema_ddl()
    session = _build_session()

    target_end = end_date or (date.today() - timedelta(days=5)).isoformat()
    target_end = _resolve_end_date(session, start_date, target_end)

    locations = (
        [loc for loc in LOCATIONS_38_PROVINSI if loc["location_id"] in set(location_ids)]
        if location_ids
        else LOCATIONS_38_PROVINSI
    )

    batch_id = f"etl_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    bronze_cols = [
        "location_id", "observation_date", "precipitation_sum", "rain_sum",
        "precipitation_hours", "weather_code", "temperature_2m_max",
        "temperature_2m_min", "temperature_2m_mean", "wind_speed_10m_max",
        "batch_id", "source_api",
    ]
    total_upserted = 0

    for c_start, c_end in _date_chunks(start_date, target_end, chunk_years=chunk_years):
        pending_locs = locations
        if skip_existing:
            already_done = _get_complete_locations_in_bronze(c_start, c_end)
            pending_locs = [loc for loc in locations if loc["location_id"] not in already_done]
            if not pending_locs:
                print(f"[Open-Meteo] Chunk {c_start} s/d {c_end} sudah lengkap di Bronze — skip!")
                continue
            if already_done:
                print(f"[Open-Meteo] Chunk {c_start}..{c_end}: {len(already_done)} lokasi sudah ada, lanjut {len(pending_locs)} sisa...")

        print(f"[Open-Meteo] Chunk {c_start} s/d {c_end} ({len(pending_locs)} lokasi)...")

        for idx in range(0, len(pending_locs), batch_size):
            batch_locs = pending_locs[idx : idx + batch_size]
            params = {
                "latitude": ",".join(str(loc["latitude"]) for loc in batch_locs),
                "longitude": ",".join(str(loc["longitude"]) for loc in batch_locs),
                "start_date": c_start,
                "end_date": c_end,
                "daily": DAILY_VARS,
                "timezone": "auto",
            }

            batch_frames = []
            success = False
            last_reason = ""
            for attempt, wait in enumerate([15, 35, 65], start=1):
                try:
                    resp = session.get(OPENMETEO_URL, params=params, timeout=60)
                    if resp.status_code == 200:
                        payload = resp.json()
                        results = payload if isinstance(payload, list) else [payload]
                        for loc, item in zip(batch_locs, results):
                            df_city = pd.DataFrame(item.get("daily", {}))
                            df_city.rename(columns={"time": "observation_date"}, inplace=True)
                            df_city.insert(0, "location_id", loc["location_id"])
                            df_city["batch_id"] = batch_id
                            df_city["source_api"] = "open-meteo-archive"
                            batch_frames.append(df_city)
                        success = True
                        break
                    elif resp.status_code == 429:
                        last_reason = resp.text[:200]
                        print(f"  [HTTP 429] {last_reason} -> tidur {wait}s ({attempt}/3)...")
                        # Jika batas per-jam/per-hari tercapai, langsung lempar agar Airflow retry sesuai jadwal
                        if "Hourly" in last_reason or "Daily" in last_reason:
                            raise RuntimeError(f"Kuota Open-Meteo tercapai: {last_reason}")
                        time.sleep(wait)
                    else:
                        resp.raise_for_status()
                except requests.RequestException as err:
                    last_reason = str(err)
                    print(f"  [Network/Timeout] {err} — ulang dalam {wait}s ({attempt}/3)...")
                    time.sleep(wait)

            if not success:
                raise RuntimeError(
                    f"Gagal tarik Open-Meteo chunk {c_start}..{c_end} batch {idx}: {last_reason}"
                )

            # Checkpoint langsung per batch (4 kota) ke Bronze agar progres tidak pernah hilang
            df_batch = (
                pd.concat(batch_frames, ignore_index=True)
                .drop_duplicates(subset=["location_id", "observation_date"], keep="last")
            )
            with get_pg_conn() as conn:
                with conn.cursor() as cur:
                    execute_values(
                        cur,
                        SQL_UPSERT_BRONZE_OM,
                        to_pg_tuples(df_batch, bronze_cols),
                        page_size=2000,
                    )
                conn.commit()

            total_upserted += len(df_batch)
            done_cnt = min(idx + batch_size, len(pending_locs))
            print(f"  -> Checkpoint batch ({done_cnt}/{len(pending_locs)} lokasi): +{len(df_batch):,} baris")
            time.sleep(sleep_sec)

    print(f"[Open-Meteo] Selesai! Total upsert Bronze: {total_upserted:,} baris.")
    return total_upserted


def extract_bmkg_to_bronze(location_ids: Optional[List[str]] = None) -> int:
    """Menarik prakiraan 3 hari API Publik BMKG untuk 38 provinsi & upsert ke bronze."""
    init_schema_ddl()
    session = _build_session()

    locations = (
        [loc for loc in LOCATIONS_38_PROVINSI if loc["location_id"] in set(location_ids)]
        if location_ids
        else LOCATIONS_38_PROVINSI
    )

    bmkg_rows = []
    failed = []

    for loc in locations:
        primary = loc["bmkg_adm4_code"]
        alt_desa = primary[:-4] + ("2001" if primary.endswith("1001") else "1001")
        fetched = False

        for adm4 in (primary, loc["bmkg_adm4_fallback"], alt_desa):
            try:
                resp = session.get(BMKG_URL, params={"adm4": adm4}, timeout=20)
                if resp.status_code == 200:
                    data_list = resp.json().get("data", [])
                    if data_list and data_list[0].get("cuaca"):
                        cuaca_nested = data_list[0]["cuaca"]
                        slots = [
                            s
                            for day_group in cuaca_nested
                            for s in (day_group if isinstance(day_group, list) else [day_group])
                        ]
                        for s in slots:
                            bmkg_rows.append({
                                "location_id": loc["location_id"],
                                "adm4_code": adm4,
                                "local_datetime": s.get("local_datetime"),
                                "utc_datetime": s.get("utc_datetime"),
                                "temperature_c": s.get("t"),
                                "humidity_pct": s.get("hu"),
                                "precipitation_mm": s.get("tp"),
                                "wind_speed_kmh": s.get("ws"),
                                "wind_direction": s.get("wd"),
                                "cloud_cover_pct": s.get("tcc"),
                                "weather_code": s.get("weather"),
                                "weather_desc": s.get("weather_desc"),
                            })
                        fetched = True
                        break
            except requests.RequestException:
                continue

        if not fetched:
            failed.append(loc["province_name"])
        time.sleep(0.35)

    if not bmkg_rows:
        print("[BMKG] Tidak ada baris yang berhasil diambil.")
        return 0

    df_bmkg = (
        pd.DataFrame(bmkg_rows)
        .drop_duplicates(subset=["location_id", "local_datetime"], keep="last")
    )
    cols = [
        "location_id", "adm4_code", "local_datetime", "utc_datetime",
        "temperature_c", "humidity_pct", "precipitation_mm",
        "wind_speed_kmh", "wind_direction", "cloud_cover_pct",
        "weather_code", "weather_desc",
    ]
    with get_pg_conn() as conn:
        with conn.cursor() as cur:
            execute_values(cur, SQL_UPSERT_BRONZE_BMKG, to_pg_tuples(df_bmkg, cols), page_size=1000)
        conn.commit()

    print(f"[BMKG] Selesai! Upsert {len(df_bmkg):,} slot ke bronze.raw_bmkg_forecast (gagal: {len(failed)})")
    return len(df_bmkg)
