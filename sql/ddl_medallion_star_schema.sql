-- ============================================================================
-- DDL Medallion Architecture & Star Schema - Database: hujan_dwh
-- Bersifat IDEMPOTENT (aman dijalankan berulang kali).
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- ============================================================================
-- 1. BRONZE LAYER (Raw Data + Audit Columns)
-- ============================================================================

CREATE TABLE IF NOT EXISTS bronze.raw_openmeteo_daily (
    location_id         VARCHAR(10)  NOT NULL,
    observation_date    DATE         NOT NULL,
    precipitation_sum   NUMERIC(8,2),
    rain_sum            NUMERIC(8,2),
    precipitation_hours NUMERIC(5,2),
    weather_code        INTEGER,
    temperature_2m_max  NUMERIC(5,2),
    temperature_2m_min  NUMERIC(5,2),
    temperature_2m_mean NUMERIC(5,2),
    wind_speed_10m_max  NUMERIC(6,2),
    batch_id            VARCHAR(64),
    source_api          VARCHAR(50)  DEFAULT 'open-meteo-archive',
    ingested_at         TIMESTAMPTZ  DEFAULT NOW(),
    PRIMARY KEY (location_id, observation_date)
);

CREATE TABLE IF NOT EXISTS bronze.raw_bmkg_forecast (
    location_id         VARCHAR(10)  NOT NULL,
    adm4_code           VARCHAR(20)  NOT NULL,
    local_datetime      TIMESTAMP    NOT NULL,
    utc_datetime        TIMESTAMP,
    temperature_c       NUMERIC(5,2),
    humidity_pct        NUMERIC(5,2),
    precipitation_mm    NUMERIC(8,2),
    wind_speed_kmh      NUMERIC(6,2),
    wind_direction      VARCHAR(10),
    cloud_cover_pct     NUMERIC(5,2),
    weather_code        INTEGER,
    weather_desc        VARCHAR(100),
    ingested_at         TIMESTAMPTZ  DEFAULT NOW(),
    PRIMARY KEY (location_id, local_datetime)
);

-- ============================================================================
-- 2. SILVER LAYER (Cleaned, Validated & BMKG Enriched)
-- ============================================================================

CREATE TABLE IF NOT EXISTS silver.clean_daily_weather (
    location_id          VARCHAR(10)  NOT NULL,
    province_name        VARCHAR(100) NOT NULL,
    capital_city         VARCHAR(100) NOT NULL,
    island_group         VARCHAR(50)  NOT NULL,
    observation_date     DATE         NOT NULL,
    precipitation_mm     NUMERIC(8,2) NOT NULL,
    rain_mm              NUMERIC(8,2) NOT NULL,
    precipitation_hours  NUMERIC(5,2) NOT NULL,
    temp_max_c           NUMERIC(5,2),
    temp_min_c           NUMERIC(5,2),
    temp_mean_c          NUMERIC(5,2),
    temp_range_c         NUMERIC(5,2),
    wind_speed_max_kmh   NUMERIC(6,2),
    wmo_weather_code     INTEGER,
    intensity_id         INTEGER      NOT NULL,
    bmkg_rain_category   VARCHAR(50)  NOT NULL,
    is_rainy_day         BOOLEAN      NOT NULL,
    consecutive_dry_days INTEGER      NOT NULL,
    rolling_7d_precip_mm NUMERIC(8,2) DEFAULT 0.00,
    processed_at         TIMESTAMPTZ  DEFAULT NOW(),
    PRIMARY KEY (location_id, observation_date)
);

ALTER TABLE silver.clean_daily_weather
    ADD COLUMN IF NOT EXISTS rolling_7d_precip_mm NUMERIC(8,2) DEFAULT 0.00;

-- ============================================================================
-- 3. GOLD LAYER (Analytics Star Schema - Siap Sync ke BigQuery)
-- ============================================================================

CREATE TABLE IF NOT EXISTS gold.dim_location (
    location_id     VARCHAR(10)  PRIMARY KEY,
    province_code   VARCHAR(5)   NOT NULL,
    province_name   VARCHAR(100) NOT NULL,
    capital_city    VARCHAR(100) NOT NULL,
    island_group    VARCHAR(50)  NOT NULL,
    latitude        NUMERIC(9,6) NOT NULL,
    longitude       NUMERIC(9,6) NOT NULL,
    timezone_name   VARCHAR(50)  NOT NULL,
    bmkg_adm4_code  VARCHAR(20)  NOT NULL
);

CREATE TABLE IF NOT EXISTS gold.dim_date (
    date_key          INTEGER     PRIMARY KEY, -- Format: YYYYMMDD
    full_date         DATE        UNIQUE NOT NULL,
    year              INTEGER     NOT NULL,
    quarter           INTEGER     NOT NULL,
    month             INTEGER     NOT NULL,
    month_name        VARCHAR(20) NOT NULL,
    day_of_month      INTEGER     NOT NULL,
    day_of_week       INTEGER     NOT NULL,
    day_name          VARCHAR(20) NOT NULL,
    is_weekend        BOOLEAN     NOT NULL,
    indonesian_season VARCHAR(30) NOT NULL
);

CREATE TABLE IF NOT EXISTS gold.dim_rain_intensity (
    intensity_id     INTEGER      PRIMARY KEY,
    category_name    VARCHAR(50)  NOT NULL,
    min_mm           NUMERIC(6,2) NOT NULL,
    max_mm           NUMERIC(8,2) NOT NULL,
    bmkg_alert_level VARCHAR(30)  NOT NULL,
    description      VARCHAR(150) NOT NULL
);

-- Seed 6 Kategori Intensitas Hujan Harian Standar BMKG
INSERT INTO gold.dim_rain_intensity (intensity_id, category_name, min_mm, max_mm, bmkg_alert_level, description)
VALUES
    (0, 'Berawan / Tidak Hujan', 0.00,   0.49,  'Normal', 'Tidak ada hujan atau gerimis sangat tipis (< 0.5 mm/hari)'),
    (1, 'Hujan Ringan',          0.50,   20.00, 'Normal', 'Curah hujan ringan (0.5 - 20 mm/hari)'),
    (2, 'Hujan Sedang',          20.01,  50.00, 'Waspada', 'Curah hujan sedang (20 - 50 mm/hari)'),
    (3, 'Hujan Lebat',           50.01,  100.00,'Siaga',   'Curah hujan lebat (50 - 100 mm/hari), potensi genangan'),
    (4, 'Hujan Sangat Lebat',    100.01, 150.00,'Siaga',   'Curah hujan sangat lebat (100 - 150 mm/hari), potensi banjir'),
    (5, 'Hujan Ekstrem',         150.01, 9999.0,'Awas',    'Curah hujan ekstrem (> 150 mm/hari), risiko bencana hidrometeorologi')
ON CONFLICT (intensity_id) DO UPDATE SET
    category_name    = EXCLUDED.category_name,
    min_mm           = EXCLUDED.min_mm,
    max_mm           = EXCLUDED.max_mm,
    bmkg_alert_level = EXCLUDED.bmkg_alert_level,
    description      = EXCLUDED.description;

CREATE TABLE IF NOT EXISTS gold.fact_daily_rainfall (
    date_key             INTEGER      NOT NULL REFERENCES gold.dim_date(date_key),
    location_id          VARCHAR(10)  NOT NULL REFERENCES gold.dim_location(location_id),
    intensity_id         INTEGER      NOT NULL REFERENCES gold.dim_rain_intensity(intensity_id),
    observation_date     DATE         NOT NULL,
    precipitation_mm     NUMERIC(8,2) NOT NULL,
    rain_mm              NUMERIC(8,2) NOT NULL,
    precipitation_hours  NUMERIC(5,2) NOT NULL,
    temp_max_c           NUMERIC(5,2),
    temp_min_c           NUMERIC(5,2),
    temp_mean_c          NUMERIC(5,2),
    temp_range_c         NUMERIC(5,2),
    wind_speed_max_kmh   NUMERIC(6,2),
    wmo_weather_code     INTEGER,
    is_rainy_day         BOOLEAN      NOT NULL,
    consecutive_dry_days INTEGER      NOT NULL,
    rolling_7d_precip_mm NUMERIC(8,2) DEFAULT 0.00,
    loaded_at            TIMESTAMPTZ  DEFAULT NOW(),
    PRIMARY KEY (location_id, date_key)
);

ALTER TABLE gold.fact_daily_rainfall
    ADD COLUMN IF NOT EXISTS rolling_7d_precip_mm NUMERIC(8,2) DEFAULT 0.00;

CREATE TABLE IF NOT EXISTS gold.fact_bmkg_forecast (
    forecast_date_key     INTEGER      NOT NULL REFERENCES gold.dim_date(date_key),
    location_id           VARCHAR(10)  NOT NULL REFERENCES gold.dim_location(location_id),
    intensity_id          INTEGER      NOT NULL REFERENCES gold.dim_rain_intensity(intensity_id),
    forecast_date         DATE         NOT NULL,
    total_precip_mm       NUMERIC(8,2) NOT NULL,
    temp_min_c            NUMERIC(5,2),
    temp_max_c            NUMERIC(5,2),
    avg_humidity_pct      NUMERIC(5,2),
    max_wind_kmh          NUMERIC(6,2),
    dominant_weather_desc VARCHAR(100),
    fetched_at            TIMESTAMPTZ  DEFAULT NOW(),
    PRIMARY KEY (location_id, forecast_date_key)
);

CREATE INDEX IF NOT EXISTS idx_fact_rain_date ON gold.fact_daily_rainfall(observation_date);
CREATE INDEX IF NOT EXISTS idx_fact_rain_intensity ON gold.fact_daily_rainfall(intensity_id);
