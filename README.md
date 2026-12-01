# End-to-End Indonesia Rainfall Data Pipeline (2000–Present)

Proyek Data Engineering *end-to-end* untuk mengolah, mengotomasi, dan memvisualisasikan data deret waktu curah hujan harian sejak tahun **2000 hingga sekarang** beserta prakiraan cuaca **BMKG** di **38 Ibu Kota Provinsi Indonesia**.

## Tech Stack
- **Data Sources:** Open-Meteo Historical Weather API & BMKG Public Forecast API
- **Containerization:** Docker & Docker Compose
- **Staging & Operational DB:** PostgreSQL 15 + CloudBeaver (Database GUI)
- **Data Exploration & Wrangling:** Python (`pandas`, `SQLAlchemy`) & JupyterLab
- **Workflow Orchestration:** Apache Airflow (`LocalExecutor`)
- **Cloud Data Warehouse:** Google BigQuery (Star Schema)
- **Business Intelligence:** Looker Studio

## Struktur Direktori
```text
pipeline-hujan/
├── config/          # Konfigurasi & kredensial lokal (di-ignore Git)
├── dags/            # Definisi DAG Apache Airflow
├── data/            # Penyimpanan staging lokal sementara (di-ignore Git)
├── docs/            # Dokumentasi arsitektur & skema data
├── logs/            # Log eksekusi Airflow (di-ignore Git)
├── notebooks/       # Jupyter Notebook untuk eksplorasi & prototyping
├── scripts/         # Modul Python ETL (extract, transform, load)
├── sql/             # Script inisialisasi database & DDL PostgreSQL
├── Dockerfile.airflow
├── Dockerfile.jupyter
├── docker-compose.yaml
├── requirements.txt
└── .env.example
```

## Akses Layanan Lokal (Docker)
| Layanan | URL / Host | Port Host | Keterangan |
| :--- | :--- | :---: | :--- |
| **Apache Airflow** | `http://localhost:8081` | `8081` | Orkestrasi pipeline |
| **JupyterLab** | `http://localhost:8890` | `8890` | Eksplorasi & wrangling data |
| **CloudBeaver** | `http://localhost:8979` | `8979` | Web GUI manajemen PostgreSQL |
| **PostgreSQL** | `localhost` (atau `postgres` di dalam Docker) | `5434` | Database `airflow_meta` & `hujan_dwh` |

Lihat detail rancangan arsitektur data pada [docs/medallion_architecture.md](docs/medallion_architecture.md).
