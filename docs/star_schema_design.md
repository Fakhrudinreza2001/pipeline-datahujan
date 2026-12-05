# Desain Data Modeling: Star Schema vs Snowflake Schema

## 1. Keputusan Desain: Mengapa Memilih **Star Schema**?

| Aspek Pembanding | **Star Schema (Dipilih)** | Snowflake Schema |
| :--- | :--- | :--- |
| **Struktur Dimensi** | *Denormalized* (1 lapis): `dim_location` langsung memuat kota, provinsi, pulau, dan zona waktu. | *Normalized* (bercabang): `dim_city -> dim_province -> dim_island -> dim_timezone`. |
| **Performa Query BI (Looker Studio)** | **Sangat Cepat** — cukup 1 lapis `JOIN` dari tabel fakta ke dimensi. | Lebih lambat karena membutuhkan 3–4 lapis `JOIN` berantai setiap kali memfilter pulau/provinsi. |
| **Efisiensi di Google BigQuery** | **Sangat Optimal** — BigQuery berbasis *columnar storage*; redundansi teks pada 38 baris dimensi hanya berukuran beberapa KB, namun menghemat komputasi `JOIN` pada ratusan ribu baris fakta. | Kurang cocok untuk *modern cloud DWH* karena kompleksitas `JOIN` lebih mahal daripada ruang simpan dimensi kecil. |
| **Kemudahan Analitik** | Mudah dipahami oleh Data Analyst & pengguna bisnis. | Lebih rumit dinavigasi di *dashboard tool*. |

---

## 2. Entity Relationship Diagram (ERD) — Gold Layer Star Schema

```mermaid
erDiagram
    dim_location ||--o{ fact_daily_rainfall : "location_id"
    dim_date ||--o{ fact_daily_rainfall : "date_key"
    dim_rain_intensity ||--o{ fact_daily_rainfall : "intensity_id"

    dim_location ||--o{ fact_bmkg_forecast : "location_id"
    dim_date ||--o{ fact_bmkg_forecast : "forecast_date_key"
    dim_rain_intensity ||--o{ fact_bmkg_forecast : "intensity_id"

    dim_location {
        varchar location_id PK
        varchar province_code
        varchar province_name
        varchar capital_city
        varchar island_group
        numeric latitude
        numeric longitude
        varchar timezone_name
        varchar bmkg_adm4_code
    }

    dim_date {
        int date_key PK
        date full_date
        int year
        int quarter
        int month
        varchar month_name
        int day_of_week
        varchar day_name
        boolean is_weekend
        varchar indonesian_season
    }

    dim_rain_intensity {
        int intensity_id PK
        varchar category_name
        numeric min_mm
        numeric max_mm
        varchar bmkg_alert_level
    }

    fact_daily_rainfall {
        varchar location_id PK, FK
        int date_key PK, FK
        int intensity_id FK
        date observation_date
        numeric precipitation_mm
        numeric rain_mm
        numeric precipitation_hours
        numeric temp_max_c
        numeric temp_min_c
        numeric temp_mean_c
        numeric temp_range_c
        numeric wind_speed_max_kmh
        int wmo_weather_code
        boolean is_rainy_day
        int consecutive_dry_days
    }

    fact_bmkg_forecast {
        varchar location_id PK, FK
        int forecast_date_key PK, FK
        int intensity_id FK
        date forecast_date
        numeric total_precip_mm
        numeric temp_min_c
        numeric temp_max_c
        numeric avg_humidity_pct
        numeric max_wind_kmh
        varchar dominant_weather_desc
    }
```
