# Panduan Desain Dashboard Looker Studio & Outline PPT Presentasi

---

## Bagian 1: Blueprint Dashboard Looker Studio (1 Halaman Eksekutif)

**Sumber Data di Looker Studio:**
1. `etl-bmkg.dwh_hujan.vw_looker_daily_rainfall` *(Utama — Historis 2000–2026)*
2. `etl-bmkg.dwh_hujan.vw_looker_bmkg_forecast` *(Pelengkap — Prakiraan 3 Hari BMKG)*

> **Setting Wajib Pertama:** Pada data source `vw_looker_daily_rainfall` dan `vw_looker_bmkg_forecast`, ubah tipe kolom **`lat_lon`** menjadi **Geo -> Latitude, Longitude**.

### Susunan Komponen Visual (Atas ke Bawah)

1. **Header & Filter Kontrol (Paling Atas)**
   - **Date Range Control:** Default `2000-01-01` s/d `2026-11-30`
   - **Drop-down List 1:** `island_group` *(Pulau)*
   - **Drop-down List 2:** `province_name` *(Provinsi)*
   - **Drop-down List 3:** `bmkg_alert_level` *(Normal / Waspada / Siaga / Awas)*

2. **4 Scorecard KPI Utama (Baris Kedua)**
   - **KPI 1 — Rata-Rata Hujan Harian:** Metric `precipitation_mm` (*AVG*)
   - **KPI 2 — Rekor Hujan Ekstrem Tertinggi:** Metric `precipitation_mm` (*MAX*) -> *330,6 mm*
   - **KPI 3 — Rekor Hari Tanpa Hujan (HTH):** Metric `consecutive_dry_days` (*MAX*) -> *154 hari*
   - **KPI 4 — Kejadian Hujan Lebat–Ekstrem (>50 mm):** Metric `Record Count` dengan filter `intensity_id >= 3`

3. **Peta Interaktif & Tren Musiman (Baris Tengah — 2 Kolom)**
   - **Kiri (Bubble Map Google Maps):**
     - *Location:* `lat_lon` | *Tooltip:* `capital_city`
     - *Size:* `precipitation_mm` (*AVG*) | *Color:* `consecutive_dry_days` (*MAX*)
   - **Kanan (Time Series / Line Chart):**
     - *Dimension:* `observation_date` (ubah granularitas ke **Year Month** atau **Month**)
     - *Breakdown Dimension:* `island_group`
     - *Metric:* `precipitation_mm` (*SUM* atau *AVG*)

4. **Ranking Kota & Prakiraan 3 Hari BMKG (Baris Bawah — 2 Kolom)**
   - **Kiri (Bar Chart — Top 10 Kota Paling Basah / Paling Kering):**
     - *Dimension:* `capital_city` | *Metric:* `precipitation_mm` (*AVG*) & `consecutive_dry_days` (*MAX*)
   - **Kanan (Table with Heatmap — Prakiraan 3 Hari ke Depan BMKG):**
     - *Data Source:* `vw_looker_bmkg_forecast`
     - *Columns:* `forecast_date`, `capital_city`, `dominant_weather_desc`, `total_precip_mm`, `bmkg_alert_level`

---

## Bagian 2: Outline Slide PPT Presentasi (8 Slide Storytelling)

| Slide | Judul Slide | Poin Utama yang Disampaikan | Visual Pendukung |
| :---: | :--- | :--- | :--- |
| **1** | **Judul Proyek** | *End-to-End Indonesia Rainfall Data Pipeline (2000–2026)* — Otomasi Monitoring Iklim Historis & Prakiraan BMKG 38 Provinsi. | Cover bersih + ikon tech stack |
| **2** | **Latar Belakang & Masalah** | Indonesia rawan banjir hidrometeorologi & kekeringan ekstrem, namun API publik BMKG hanya memuat prakiraan 3 hari (tanpa histori panjang). Solusi: menggabungkan **Open-Meteo Archive (2000–2026)** + **API Prakiraan & Standar BMKG**. | Poin masalah -> solusi |
| **3** | **Arsitektur Pipeline & Medallion** | Alur otomatis dari 2 REST API -> Docker PostgreSQL (`Bronze` & `Silver`) -> Star Schema (`Gold`) -> Google BigQuery -> Looker Studio. | Tempel gambar `docs/poster_arsitektur_pipeline_hujan.jpg` |
| **4** | **Data Modeling: Star Schema** | Alasan memilih **Star Schema** dibanding Snowflake: minim `JOIN` untuk Looker Studio, hemat komputasi BigQuery, dan relasi bersih antara 2 tabel Fakta & 3 tabel Dimensi (`38` lokasi, kalender `2000–2030`, `6` level hujan BMKG). | Screenshot ERD dari CloudBeaver / `docs/star_schema_design.md` |
| **5** | **Data Wrangling & Tantangan Teknis** | 1) Penanganan *HTTP 429 Rate Limit* dengan *multi-location batching* & *checkpointing*.<br/>2) *Idempotent Upsert* (`ON CONFLICT DO UPDATE`).<br/>3) Mengatasi batas partisi 60-hari BigQuery Sandbox dengan *Multi-Column Clustering*. | Potongan alur DAG hijau di Apache Airflow (`localhost:8081`) |
| **6** | **Key Insights Data (2000–2026)** | - **Kota Terbasah:** Padang (`~4.156 mm/tahun`), Sofifi (`~3.937 mm/tahun`), Manokwari (`~3.735 mm/tahun`).<br/>- **Kekeringan Terpanjang (HTH):** Mataram NTB (`154 hari` tanpa hujan) & Kupang NTT (`132 hari`).<br/>- **Validasi Kejadian Nyata:** Data menangkap **Siklon Tropis Seroja di Kupang (4 April 2021)** sebesar **`301,9 mm/hari`** dan hujan ekstrem Tanjungpinang (`330,6 mm/hari`). | Grafik dari Notebook / Dashboard |
| **7** | **Live / Demo Dashboard Looker Studio** | Tampilan peta sebaran curah hujan 38 provinsi, filter kepulauan, serta tabel peringatan dini 3 hari ke depan dari BMKG. | Screenshot penuh Dashboard Looker Studio + Link publik |
| **8** | **Kesimpulan & Pengembangan Lanjut** | Pipeline berjalan otomatis setiap pukul `07:00 WIB` via Airflow. Pengembangan ke depan: integrasi notifikasi Telegram/Email otomatis saat prakiraan BMKG menyentuh status **Siaga/Awas (`> 50 mm/hari`)**. | Penutup & Link GitHub Repo |
