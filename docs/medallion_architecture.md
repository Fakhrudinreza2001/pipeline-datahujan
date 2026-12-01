# Rancangan Arsitektur Medallion: Pipeline Data Hujan Indonesia (2000–Sekarang)

Dokumen ini merangkum desain data, sumber API, aturan transformasi, dan skema **Medallion Architecture (Bronze – Silver – Gold)** untuk memantau pola curah hujan historis dan prakiraan cuaca di **38 Ibu Kota Provinsi Indonesia**.

---

## 1. Sumber Data & Strategi Batching

| Komponen | Sumber Data | Endpoint / Tipe | Cakupan Waktu & Wilayah |
| :--- | :--- | :--- | :--- |
| **Data Historis & Aktual** | **Open-Meteo Historical Weather API** | `https://archive-api.open-meteo.com/v1/archive` (REST JSON, Gratis tanpa API Key) | Harian, **1 Januari 2000 s/d H-1** untuk koordinat (`lat`, `lon`) 38 Ibu Kota Provinsi (~375.000 baris) |
| **Data Prakiraan Cuaca** | **API Publik Resmi BMKG** | `https://api.bmkg.go.id/publik/prakiraan-cuaca?adm4={kode}` (REST JSON) | Prakiraan per 3 jam selama **3 hari ke depan** menggunakan kode wilayah `adm4` pusat 38 Ibu Kota Provinsi |
| **Standar Domain** | **Kriteria Klimatologi BMKG** | Aturan bisnis pada tahap *Data Wrangling* | Klasifikasi intensitas hujan harian & indikator Hari Tanpa Hujan (HTH) |

### Strategi Pengambilan Data (Anti Rate-Limit)
- **Backfill Historis (2000–Sekarang):** Dilakukan secara *batching* per lokasi dan per rentang tahun (misal per 5 tahun atau per tahun dengan jeda *sleep* & *retry backoff*) agar pemakaian kuota API Open-Meteo tetap ringan dan *idempotent* (aman diulang jika gagal di tengah jalan).
- **Incremental Harian (Apache Airflow):** Setiap hari Airflow hanya menarik jendela waktu pendek (misal `H-5` s/d `H-1` untuk menangkap pembaruan data ERA5 terbaru + prakiraan 3 hari BMKG), bukan menarik ulang dari tahun 2000.

---

## 2. Variabel Cuaca yang Diambil

Dari Open-Meteo (`daily`), variabel yang diekstrak meliputi:
1. `time` — Tanggal pengamatan harian (`YYYY-MM-DD`)
2. `precipitation_sum` — Total presipitasi harian (`mm`)
3. `rain_sum` — Total hujan cair harian (`mm`)
4. `precipitation_hours` — Durasi jam turun hujan dalam sehari (`jam`)
5. `weather_code` — Kode kondisi cuaca standar WMO
6. `temperature_2m_max`, `temperature_2m_min`, `temperature_2m_mean` — Suhu udara harian (`°C`)
7. `wind_speed_10m_max` — Kecepatan angin maksimum harian (`km/jam`)

Dari API Publik BMKG (`prakiraan-cuaca`), variabel pelengkap:
1. `local_datetime` — Waktu prakiraan lokal
2. `t` — Suhu udara (`°C`), `hu` — Kelembapan udara (`%`), `tp` — Prakiraan curah hujan (`mm`), `weather_desc` — Deskripsi cuaca BMKG.

---

## 3. Alur Medallion Architecture

```mermaid
flowchart LR
    subgraph Sources["1. Data Sources"]
        OM["Open-Meteo Archive API<br/>(2000 - Sekarang)"]
        BMKG["BMKG Public API<br/>(Forecast 3 Hari)"]
    end

    subgraph PG["2. PostgreSQL (Docker: hujan_dwh)"]
        B["BRONZE Schema<br/>Raw Tables + Audit Columns"]
        S["SILVER Schema<br/>Cleaned, Deduplicated & BMKG Enriched"]
    end

    subgraph BQ["3. Google BigQuery (Cloud DWH)"]
        G["GOLD Dataset (Star Schema)<br/>fact_daily_rainfall + Dimensions"]
    end

    subgraph BI["4. Visualization"]
        LS["Looker Studio<br/>Interactive Dashboard"]
    end

    OM --> B
    BMKG --> B
    B --> S
    S --> G
    G --> LS
```

### A. Bronze Layer — Raw Ingestion (`PostgreSQL: schema bronze`)
Menyimpan data mentah sedekat mungkin dengan bentuk aslinya dari API tanpa mengubah nilai pengukuran, ditambah metadata audit:
- **`bronze.ref_locations`**: Master referensi 38 Ibu Kota Provinsi (`location_id`, `province_name`, `capital_city`, `island_group`, `latitude`, `longitude`, `bmkg_adm4_code`).
- **`bronze.raw_openmeteo_daily`**: Data harian mentah + `ingested_at`, `batch_start_date`, `batch_end_date`, `source_api`.
- **`bronze.raw_bmkg_forecast`**: Snapshot hasil tarikan API prakiraan BMKG + `ingested_at`.

### B. Silver Layer — Cleaned & Enriched (`PostgreSQL: schema silver`)
Tahap pembersihan (*wrangling*) menggunakan Python (`pandas`):
1. **Type Casting & Renaming:** Konversi tanggal ke `DATE`, angka ke `NUMERIC(8,2)`, dan penamaan kolom yang konsisten (`snake_case`).
2. **Data Quality & Deduplikasi:**
   - Hapus duplikat berdasarkan kunci komposit `(location_id, observation_date)`.
   - Validasi nilai mustahil (misal curah hujan `< 0` atau kode hilang seperti `8888`/`9999` jika ada sumber stasiun).
3. **Enrichment Standar BMKG:**
   - **`rain_intensity_category`** (berdasarkan ambang batas curah hujan harian BMKG):
     - `< 0.5 mm` (`0.0 – 0.4 mm`): **Berawan / Tidak Hujan** *(menjembatani nilai trace < 0.5 mm agar tidak menjadi NULL)*
     - `0.5 – 20.0 mm`: **Hujan Ringan**
     - `20.1 – 50.0 mm`: **Hujan Sedang**
     - `50.1 – 100.0 mm`: **Hujan Lebat**
     - `100.1 – 150.0 mm`: **Hujan Sangat Lebat**
     - `> 150.0 mm`: **Hujan Ekstrem**
   - **`is_rainy_day`**: `TRUE` jika `precipitation_mm >= 0.5` (standar hari hujan BMKG).
   - **`consecutive_dry_days` (HTH)**: Jumlah hari berturut-turut tanpa hujan (`< 0.5 mm`) per lokasi untuk deteksi dini kekeringan meteorologis.

### C. Gold Layer — Analytics Star Schema (`Google BigQuery: dwh_hujan`)
Dirancang dengan **Star Schema** agar query dari **Looker Studio** cepat dan hemat biaya *scan* BigQuery:
- **`fact_daily_rainfall`** *(Partitioned by `observation_date` per bulan/tahun, Clustered by `location_id`)*:
  - Foreign Keys: `date_key`, `location_id`, `intensity_id`
  - Measures: `precipitation_mm`, `rain_mm`, `precipitation_hours`, `temp_max_c`, `temp_min_c`, `temp_mean_c`, `wind_speed_max_kmh`, `consecutive_dry_days`, `is_rainy_day`
- **`dim_location`**: `location_id`, `province_code`, `province_name`, `capital_city`, `island_group` (Sumatera, Jawa, Kalimantan, Sulawesi, Bali-Nusa Tenggara, Maluku, Papua), `latitude`, `longitude`, `elevation_m`, `bmkg_adm4_code`
- **`dim_date`**: `date_key`, `full_date`, `year`, `quarter`, `month`, `month_name`, `day_of_week`, `is_wet_season_general` (Okt–Mar vs Apr–Sep)
- **`dim_rain_intensity`**: `intensity_id`, `category_name`, `min_mm`, `max_mm`, `bmkg_alert_level`
- **`fact_bmkg_forecast`**: Tabel ringkas prakiraan 3 hari ke depan untuk masing-masing ibu kota provinsi.
