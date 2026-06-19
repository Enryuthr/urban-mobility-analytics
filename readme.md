# HALO BOBON

# Urban Mobility Analytics: End-to-End Modern Data Stack

Proyek ini membangun arsitektur data warehouse modern (*Modern Data Stack*) secara *end-to-end* untuk memproses, menyaring, mentransformasi, dan memvisualisasikan data perjalanan taksi New York City (**NYC Yellow Tripdata**) yang mencakup lebih dari **2,8 juta baris data**.

Sistem ini dirancang untuk mensimulasikan lingkungan produksi nyata menggunakan pemrosesan data besar (*Big Data processing*), pemodelan dimensi (*Dimensional Modeling*), dan otomatisasi alur kerja (*Data Pipeline Orchestration*).

---

## Arsitektur Sistem & Alur Data

Data mengalir melalui beberapa tahapan arsitektur medali (*Medallion Architecture*) sebelum dikonsumsi oleh lapisan bisnis:

1. **Bronze Layer (Raw Data):** Data mentah dalam format Parquet diunduh dan disimpan secara lokal.
2. **Silver Layer (Cleaned Data):** Menggunakan **PySpark** untuk melakukan pembersihan data (menghapus anomali koordinat, nilai negatif pada biaya, dan format timestamp yang keliru) lalu disimpan ke dalam format **Delta Lake** untuk efisiensi penyimpanan dan fitur *ACID transactions*.
3. **Gold Layer (Data Warehouse Staging):** Data yang telah bersih ditransfer dari Delta Lake ke **PostgreSQL Data Warehouse** di dalam Docker menggunakan konektor JDBC Spark.
4. **Analytics Engineering Layer:** **dbt Core** mengambil data dari skema `staging`, melakukan pemodelan data *Star Schema*, dan membangun tabel Fakta dan Dimensi secara fisik di skema `core`.
5. **Consumption Layer (BI):** **Metabase** terhubung ke PostgreSQL skema `core` untuk menyajikan dashboard analitik interaktif bagi pemangku kepentingan.
6. **Orchestration:** Seluruh pipa data dijadwalkan dan dijalankan secara otomatis menggunakan robot penjadwal Python.

---

## Tech Stack yang Digunakan

* **Penyimpanan & Komputasi Data Besar:** Python 3.11, PySpark (Spark SQL), Delta Lake Core
* **Database / Data Warehouse:** PostgreSQL 15 dengan Ekstensi PostGIS (Containerized via Docker)
* **Analytics Engineering:** dbt Core v1.7.9 (Postgres Adapter)
* **Business Intelligence (BI):** Metabase v0.49.22 (Containerized via Docker)
* **Otomatisasi / Orkestrasi:** Local Python runner / Desain Apache Airflow DAG

---

## Desain Model Data (Star Schema)

Untuk mengoptimalkan performa *query* pada dashboard visualisasi, data ditransformasikan menjadi bentuk *Star Schema* murni yang terdiri dari 1 Tabel Fakta dan 3 Tabel Dimensi di dalam skema `core`:

* **`core.fact_trips`**: Menyimpan metrik kuantitatif utama (jumlah penumpang, jarak perjalanan, komponen biaya fare, tip, total amount) serta kolom analitis baru yang diturunkan: `trip_duration_minutes`. Memiliki *Surrogate Key* murni (`trip_id`) berbasis enkripsi MD5 Hashing.
* **`core.dim_time`**: Membedah komponen waktu penjemputan menjadi jam (*hour*), hari (*day*), hari dalam seminggu (*day_of_week*), nama hari (*day_name*), bulan, dan tahun untuk mendukung analisis waktu sibuk.
* **`core.dim_payment`**: Mengonversi kode angka transaksional menjadi deskripsi teks deskriptif (Credit Card, Cash, No Charge, Dispute, dll).
* **`core.dim_location`**: Tabel master penyimpan ID unik lokasi penjemputan (*pickup*) dan penurunan (*dropoff*).

---

## 📁 Struktur Direktori Proyek

```text
urban-mobility-analytics/
├── .venv/                      # Python Virtual Environment
├── dags/
│   └── urban_mobility_dag.py   # Skrip Orkestrasi DAG untuk Apache Airflow
├── dbt_nyc_taxi/               # Proyek Utama dbt (Transformasi SQL)
│   ├── models/
│   │   ├── staging/            # Layer Staging dbt (Source mapping & renaming)
│   │   │   ├── src_nyc_taxi.yml
│   │   │   └── stg_nyc_taxi__trips.sql
│   │   └── core/               # Layer Core dbt (Fact & Dimensions Tables)
│   │       ├── dim_location.sql
│   │       ├── dim_payment.sql
│   │       ├── dim_time.sql
│   │       └── fact_trips.sql
│   └── dbt_project.yml
├── docker/
│   └── docker-compose.yml      # Konfigurasi container PostgreSQL & Metabase
├── scripts/
│   └── warehouse/
│       └── load_to_postgres.py # Skrip PySpark untuk ETL ke PostgreSQL
├── run_pipeline.py             # Skrip orchestrator lokal untuk backfill bulanan
├── .env                        # Kredensial Environment Variables
└── README.md
```

Cara Menjalankan Proyek secara Lokal

1. Prasyarat Sistem

- Docker Desktop terinstal dan berjalan.
- ython 3.11+ terinstal.
- Java JRE/JDK 11 atau 17 (Dibutuhkan oleh PySpark lokal).

2. Menyalakan Infrastruktur (Docker)
   Masuk ke direktori docker dan jalankan container database serta alat BI:

```text
cd docker
docker-compose up -d
```

3. Instalasi Dependensi Python
   Kembali ke direktori utama, aktifkan virtual environment, dan instal pustaka yang diperlukan:

```text
cd ..
.\.venv\Scripts\Activate.ps1   # Untuk Windows PowerShell
pip install -r requirements.txt # Menginstal PySpark, Delta Lake, dbt Postgres, dan utilitas pendukung
```

4. Eksekusi Transformasi dbt
   Masuk ke folder dbt dan jalankan kompilasi pipa data untuk membentuk tabel fakta dan dimensi:

```text
cd dbt_nyc_taxi
dbt debug  # Verifikasi koneksi ke database warehouse
dbt run    # Eksekusi pembuatan model Star Schema
cd ..
```

5. Mengaktifkan Otomatisasi Pipa Data (Orchestrator)
   Jalankan skrip penjadwal otomatis agar sistem berjalan di latar belakang secara mandiri setiap hari pukul 02:00 pagi:

```text
cd scripts
python run_pipeline.py
```

## Dashboard Analitik & Business Insights (Metabase)

Dashboard Urban Mobility Analytics dapat diakses secara lokal melalui browser di alamat http://localhost:3000 dengan menghubungkannya ke container dwh_postgres pada port internal 5432.
Dashboard dirancang menggunakan prinsip Piramida Terbalik (Executive Summary -> Time Trends -> Operational Breakdown):

1. Executive KPI Cards (Top Row): Menampilkan metrik agregat utama secara instan seperti Total Trips (2,8 Juta+), Average Fare, Average Total Amount, dan Average Trip Distance.
2. Peak Hour & Revenue Trends (Middle Row): Analisis grafik batang tren perjalanan per jam untuk mengidentifikasi jam sibuk komuter (puncak di jam 17:00 - 19:00) berdampingan dengan grafik garis tren pendapatan harian.
3. Operational Insights (Bottom Row): Visualisasi Donut Chart untuk distribusi jenis pembayaran (didominasi oleh Kartu Kredit sebesar ~80%), performa omzet antar vendor armada, serta peringkat 10 lokasi penjemputan teratas (Hotspots Analysis).
4. Interaktivitas: Dilengkapi dengan fitur Global Date Filter dinamis tanpa perlu menulis query SQL tambahan berkat pemanfaatan tag Field Filter Metabase pada skema inti PostgreSQL.
