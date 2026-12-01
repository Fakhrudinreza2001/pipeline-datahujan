-- ============================================================================
-- Script ini otomatis dijalankan PostgreSQL saat container pertama kali dibuat.
-- Database default (airflow_meta) dibuat oleh env POSTGRES_DB untuk Airflow,
-- sedangkan hujan_dwh dibuat khusus untuk menyimpan tabel Medallion kita.
-- ============================================================================

CREATE DATABASE hujan_dwh;

\connect hujan_dwh;

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
