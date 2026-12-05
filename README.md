# End-to-End Indonesia Rainfall Data Pipeline (2000–2026)

Pipeline **Data Engineering** *end-to-end* untuk mengekstrak, membersihkan, memodelkan (**Medallion Architecture & Star Schema**), mengotomasi, serta memvisualisasikan data curah hujan harian sejak tahun **2000 hingga sekarang** yang dipadukan dengan prakiraan cuaca 3 hari **BMKG** di seluruh **38 Ibu Kota Provinsi Indonesia**.

![Arsitektur Pipeline Data Hujan Indonesia](docs/poster_arsitektur_pipeline_hujan.jpg)

---

## Highlight Proyek

- **Hybrid Multi-API Ingestion:** Menggabungkan deret waktu historis harian **Open-Meteo Historical Weather API (`2000–2026`)** dengan prakiraan cuaca per 3 jam dari **API Publik Resmi BMKG (`api.bmkg.go.id`)** untuk 38 Ibu Kota Provinsi.
- **Medallion Architecture (`Bronze` → `Silver` → `Gold`):**
  - **Bronze:** Penyimpanan mentah *idempotent* (`ON CONFLICT DO UPDATE`) lengkap dengan *per-batch checkpointing* dan *retry backoff* untuk menghadapi *API rate-limit* (`HTTP 429`).
  - **Silver:** *Data wrangling* terstandarisasi, penanganan nilai kosong/anomali, klasifikasi **6 tingkat intensitas hujan resmi BMKG**, perhitungan **Hari Tanpa Hujan (HTH)** beruntun, serta akumulasi hujan 7 hari (`rolling_7d_precip_mm`).
  - **Gold (Star Schema):** Pemodelan dimensional (`fact_daily_rainfall`, `fact_bmkg_forecast`, `dim_location`, `dim_date`, `dim_rain_intensity`) yang disinkronkan otomatis ke **Google BigQuery** (region Jakarta `asia-southeast2`).
- **Workflow Orchestration:** Dua DAG **Apache Airflow** terpisah untuk *historical backfill* per blok 5 tahun (`hujan_historical_backfill_2000`) dan *daily incremental run* setiap pukul `07:00 WIB` (`hujan_daily_etl_pipeline`) disertai *automated Data Quality Check*.

---

## Tech Stack

| Layer | Teknologi |
| :--- | :--- |
| **Containerization** | Docker & Docker Compose (port & jaringan terisolasi) |
| **Operational & Staging DB** | PostgreSQL 15 + CloudBeaver (Web Database GUI) |
| **Exploration & Transformation** | Python (`pandas`, `psycopg2`, `requests`), JupyterLab |
| **Orchestration** | Apache Airflow 2.8 (`LocalExecutor`) |
| **Cloud Data Warehouse** | Google BigQuery (Star Schema + *Multi-Column Clustering* + BI Views) |
| **Data Visualization** | Google Looker Studio |

---

## Desain Star Schema (Gold Layer)

Detail lengkap perbandingan *Star vs Snowflake Schema* dapat dibaca di [docs/star_schema_design.md](docs/star_schema_design.md).

- **`fact_daily_rainfall`** (`340.700+` baris): Metrik hujan harian, suhu, angin, HTH, dan hujan 7 hari.
- **`fact_bmkg_forecast`** (`209` baris bergulir): Agregasi prakiraan cuaca harian 3 hari ke depan dari BMKG.
- **`dim_location`** (`38` baris): Master ibu kota provinsi, pulau, zona waktu (`WIB/WITA/WIT`), koordinat, dan kode wilayah `adm4` BMKG.
- **`dim_date`** (`11.323` baris): Dimensi kalender `2000–2030` beserta klasifikasi musim Indonesia.
- **`dim_rain_intensity`** (`6` baris): Standar ambang batas curah hujan harian resmi BMKG (`Berawan/Tidak Hujan` s/d `Hujan Ekstrem > 150 mm`).

---

## Temuan Utama Data (2000–2026)

1. **Ibu Kota Provinsi Terbasah:** **Padang** (`~4.156 mm/tahun`), **Sofifi** (`~3.937 mm/tahun`), dan **Manokwari** (`~3.735 mm/tahun`).
2. **Rekor Hari Tanpa Hujan (HTH) Terpanjang:** **Mataram, NTB** (`154 hari` berturut-turut) dan **Kupang, NTT** (`132 hari`), mencerminkan kuatnya iklim monsunal kering di Nusa Tenggara.
3. **Deteksi Kejadian Hidrometeorologi Ekstrem:** Pipeline menangkap kejadian nyata **Siklon Tropis Seroja di Kupang (`2021-04-04`: `301,90 mm/hari`)** serta hujan ekstrem di **Tanjungpinang (`2025-01-11`: `330,60 mm/hari`)**.

---

## Struktur Direktori

```text
pipeline-hujan/
├── config/          # Tempat meletakkan gcp-service-account.json (di-ignore Git)
├── dags/            # DAG Apache Airflow (daily incremental & historical backfill)
├── data/            # Direktori staging lokal (di-ignore Git)
├── docs/            # Dokumentasi arsitektur, ERD Star Schema, poster, & panduan BI/PPT
├── logs/            # Log eksekusi Airflow (di-ignore Git)
├── notebooks/       # Jupyter Notebook untuk EDA & prototyping wrangling
├── scripts/         # Modul Python ETL produksi (extract, transform, load_gold, sync_bq)
├── sql/             # Script inisialisasi database & DDL Medallion + Star Schema
├── Dockerfile.airflow
├── Dockerfile.jupyter
├── docker-compose.yaml
├── requirements.txt
└── .env.example
```

---

## Cara Menjalankan Proyek

1. **Salin konfigurasi environment:**
   ```bash
   cp .env.example .env
   ```
   *(Opsional untuk sinkronisasi BigQuery: letakkan Service Account key di `config/gcp-service-account.json` dan isi `GCP_PROJECT_ID` pada `.env`).*

2. **Jalankan seluruh container Docker:**
   ```bash
   docker compose up -d --build
   ```

3. **Akses layanan lokal:**
   - **Apache Airflow:** `http://localhost:8081`
   - **JupyterLab:** `http://localhost:8890`
   - **CloudBeaver:** `http://localhost:8979`
   - **PostgreSQL:** `localhost:5434` (`hujan_dwh`)

4. **Dokumentasi Pendukung:**
   - [Rancangan Medallion Architecture](docs/medallion_architecture.md)
   - [Desain Star Schema & ERD](docs/star_schema_design.md)
   - [Panduan Dashboard Looker Studio & Slide PPT](docs/looker_and_ppt_guide.md)
