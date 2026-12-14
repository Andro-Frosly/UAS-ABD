# Global E-Commerce Big Data Analytics (+1M Records)

Pipeline analitik *big data end-to-end* berbasis **Docker Compose**, **Apache Hadoop (HDFS, YARN, MapReduce)**, dan **Apache Spark (Batch DataFrame API & Spark SQL)**, dilengkapi jalur opsional (**Apache Kafka KRaft**, **Spark Structured Streaming**, **Apache Cassandra**), **Jupyter Notebook**, serta **Streamlit Dashboard**.

---

## 1. Project Overview

Proyek ini mengimplementasikan arsitektur pemrosesan terdistribusi dari ingesti data mentah hingga visualisasi interaktif pada lebih dari **1 juta baris** transaksi e-commerce global:

- **Jalur Wajib (Batch):** Ingesti CSV mentah ke HDFS, validasi terdistribusi dengan Hadoop Streaming MapReduce (Python) melalui YARN, pembersihan data (termasuk penghapusan PII) dan 8 analitik bisnis di Apache Spark Standalone dengan output Parquet di HDFS serta ekspor CSV teragregasi.
- **Jalur Opsional / Bonus (Streaming & NoSQL):** Penyimpanan hasil batch di Apache Cassandra 5.0 dan *historical sequential event replay* berkecepatan tinggi melalui Apache Kafka 3.8.0 (mode KRaft) -> Spark Structured Streaming -> Cassandra.

> **Catatan Sifat Dataset:** Dataset berasal dari benchmark **sintetis** Kaggle. Seluruh insight dan rekomendasi analitis ditujukan untuk demonstrasi rekayasa data dan analitik akademis, bukan laporan keuangan perusahaan nyata.

---

## 2. Business Objectives & Kerangka Business Intelligence

Pipeline ini dirancang mengikuti kerangka **Business Intelligence** (*Data $\rightarrow$ Informasi $\rightarrow$ Pengetahuan $\rightarrow$ Keputusan*, KPI **SMART**, empat tingkatan analitik **Deskriptif, Diagnostik, Prediktif, Preskriptif**, serta arsitektur **ELT Data Lakehouse**):

1. **Q1 — Profitabilitas Kategori (`Deskriptif & Diagnostik`):** Kategori produk mana yang menghasilkan profit terlapor (*Reported Profit*) tertinggi pada transaksi `Completed` selama periode Februari 2024–Februari 2026, dan apakah keunggulan tersebut didorong oleh volume transaksi atau rata-rata profit per transaksi?
2. **Q2 — Performa Pasar Negara (`Deskriptif & Diagnostik`):** Negara mana yang mencatat *Completed Sales Value*, pangsa pasar, dan rata-rata nilai transaksi tertinggi selama Februari 2024–Februari 2026, serta negara mana yang mencatat *return rate* atau *cancellation rate* di atas rata-rata pasar (`9,99%` retur; `5,02%` batal)?
3. **Q3 — Tren Penjualan Bulanan & Peramalan (`Deskriptif, Diagnostik & Prediktif`):** Bagaimana dinamika penjualan bulanan dan pertumbuhan *month-over-month* (`MoM`) sepanjang 2024–2026, faktor kalender apa yang memengaruhi bulan Februari 2025 serta bulan parsial (`2024-02` & `2026-02`), dan **berapa proyeksi penjualan penuh 3 bulan ke depan (`2026-02` s.d. `2026-04`) menggunakan regresi *daily run rate* terkalibrasi hari kalender**?
4. **Q4 — Retur, Pembatalan & Optimasi Intervensi (`Deskriptif, Diagnostik & Preskriptif`):** Kategori mana yang memiliki *return rate* dan *cancellation rate* melebihi rata-rata keseluruhan (`9,99%` retur; `5,02%` batal), alasan retur apa yang dominan, dan **bagaimana alokasi optimal kuota intervensi QC/pemenuhan pesanan (`15.000` kasus, maks `30%` per kategori) agar penyelamatan profit maksimal**?
5. **Q5 — Weighted Profit Margin (`Deskriptif & Diagnostik`):** Kategori mana yang menghasilkan *weighted profit margin* (`SUM(profit) / SUM(sales)`) terbaik selama 2024–2026, dan mengapa nilainya konsisten lebih tinggi daripada rata-rata margin sederhana per baris?
6. **Q6 — Pemantauan Streaming Real-Time (`Jalur Bonus Kafka–Spark Streaming–Cassandra`):** Bagaimana performa *completed sales* dan *profit* per kategori serta stabilitas tren penjualan per jendela 1 menit pada aliran `120.000` *event* Kafka–Cassandra, dan kategori mana yang mencatat *return rate* melampaui baseline `9,99%`?

- **Cakupan Empat Tingkatan Analitik tanpa Menambah Jumlah Pertanyaan:** **Deskriptif & Diagnostik** (**Q1–Q6**), **Prediktif** (**Q3**: *forecasting* + backtest `MAPE`/`MAE` pada `jobs/bi_analytics.py`), dan **Preskriptif** (**Q4**: model optimasi alokasi intervensi berbasis kendala kapasitas & batas penurunan kategori vs *uniform baseline*).
- **Pola ELT & Model Dimensional Konseptual:** Data mentah CSV (`62` kolom) dimuat terlebih dahulu ke **HDFS Data Lake** (`/user/hadoop/raw/`, *schema-on-read*), lalu ditransformasi oleh **Apache Spark** menjadi lapisan *curated* Parquet (`/user/hadoop/clean/data_bersih`, terpartisi `order_year`) dan **8 output analitik / Data Mart** (`/user/hadoop/output/*` serta tabel `batch_*` Cassandra). Secara konseptual, skema dapat dipetakan menjadi **Star Schema** (`fakta_transaksi` + dimensi `dim_waktu`, `dim_produk`, `dim_geografi`, `dim_status`, dan `dim_pelanggan` non-PII) dengan operasi OLAP **Roll-up** (harian $\rightarrow$ bulanan), **Drill-down** (total $\rightarrow$ kategori/negara/alasan retur), **Slice** (`order_status='Completed'`, `order_year`), **Dice**, dan **Pivot** (tren jendela waktu $\times$ kategori di dashboard).

---

## 3. Dataset

- **Sumber:** [Kaggle — Global E-Commerce Dataset (+1M Records 2024–2026)](https://www.kaggle.com/datasets/akrambelha/global-e-commerce-dataset-1m-records-20242026)
- **Lisensi:** Apache 2.0
- **Panduan Unduh & Penempatan:** Lihat [`data/README.md`](data/README.md) (file mentah tidak disertakan di Git karena berukuran `> 100 MB` dan memuat kolom identitas sintetis).
- **Volume & Periode:** `1.000.123` baris data (tanpa header), `62` kolom mentah, `410.450.731` bytes (`410,45 MB` desimal / `391,44 MiB` biner), periode `2024-02-03` s.d. `2026-02-02` (`25` bulan kalender).
- **Kamus Data & Kualitas:** Dokumentasi 62 kolom tersedia pada [`docs/DATA_DICTIONARY.md`](docs/DATA_DICTIONARY.md) dan hasil profiling pada [`docs/data_quality_report.json`](docs/data_quality_report.json).
- **Pembersihan, PII & Integritas Data:**
  - Tahap cleaning Spark menghapus 2 kolom PII (`customer_id`, `customer_name`) dan menambah 3 kolom turunan waktu (`order_timestamp`, `order_date_only`, `year_month`), menghasilkan **`63` kolom** di Parquet `/user/hadoop/clean/data_bersih` (terpartisi `order_year`).
  - Terdapat `0` duplikat baris penuh; `8.140` `order_id` berulang (`8.193` excess rows) merupakan tabrakan acak generator ID 5-karakter dan dipertahankan sebagai catatan transaksi independen.
  - Analisis memisahkan **All Valid Transactions** (`1.000.123` baris untuk rasio retur/batal/status) dan **Completed Transactions** (`700.232` baris untuk penjualan & profit terlapor).

---

## 4. System Architecture

```mermaid
flowchart LR
    CSV["Dataset CSV Lokal\n(1.000.123 baris | 62 kolom)"] -->|ingest_data.ps1| HDFS["HDFS (NameNode + DataNode)\n/user/hadoop/raw"]
    HDFS -->|Hadoop Streaming| YARN["YARN (RM + NM)\nmapper.py + reducer.py"]
    HDFS -->|PySpark Batch| SPARK["Spark Standalone (Master + Worker)\nanalisis_batch.py"]
    SPARK -->|Clean 63 cols & 8 Outputs| PARQUET["HDFS Parquet\n/clean & /output/*"]
    PARQUET -->|ambil_hasil.py| OUTCSV["CSV Agregasi Lokal\njobs/out_*"]
    OUTCSV --> NB["grafik_visualisasi.ipynb\n& dashboard/app.py"]

    CSV -.->|kafka_producer.py 120k events| KAFKA["Apache Kafka 3.8.0 (KRaft)\nProfile: bonus"]
    KAFKA -.->|streaming.py| SPARK
    SPARK -.->|foreachBatch & batch writer| CAS["Apache Cassandra 5.0\nProfile: bonus"]
```

---

## 5. Technology Stack

| Komponen | Teknologi & Versi | Peran |
|---|---|---|
| Orchestration | Docker & Docker Compose v2 | Isolasi container & jaringan `uas-network` |
| Distributed Storage & Resource | `apache/hadoop:3.4.2` (`docker/hadoop/Dockerfile` + Python 3) | HDFS NameNode/DataNode & YARN ResourceManager/NodeManager |
| Batch & Stream Processing | `spark:3.5.9-python3` | Spark Standalone Master/Worker (DataFrame API, Spark SQL, Structured Streaming) |
| Message Broker *(Bonus)* | `apache/kafka:3.8.0` (KRaft, tanpa ZooKeeper) | Topic `ecommerce_events` (3 partisi) |
| NoSQL Store *(Bonus)* | `cassandra:5.0` | Keyspace `uas_ecommerce` (4 tabel batch + 1 tabel streaming) |
| Connectors *(Bonus)* | `spark-sql-kafka-0-10_2.12:3.5.9`, `spark-cassandra-connector_2.12:3.5.1` | Integrasi Spark <-> Kafka & Cassandra |
| Analysis & Visualization | Python, Pandas, Matplotlib, Jupyter Notebook, Streamlit | Visualisasi 5 pertanyaan bisnis & dashboard interaktif |

---

## 6. Repository Structure

```text
UAS-ABD/
├── .gitignore
├── .gitattributes
├── README.md
├── docker-compose.yml
├── requirements.txt
├── grafik_visualisasi.ipynb
├── config/
│   └── hadoop.env
├── docker/
│   └── hadoop/
│       └── Dockerfile
├── data/
│   └── README.md
├── jobs/
│   ├── analisis_batch.py
│   ├── ambil_hasil.py
│   ├── data_profiling.py
│   ├── verify_parquet.py
│   ├── mapper.py
│   ├── reducer.py
│   ├── run_streaming_mr.sh
│   ├── kafka_producer.py
│   ├── streaming.py
│   └── save_batch_to_cassandra.py
├── cassandra/
│   └── init.cql
├── dashboard/
│   └── app.py
├── scripts/
│   ├── check_environment.ps1
│   ├── start_cluster.ps1
│   ├── ingest_data.ps1
│   ├── run_mapreduce.ps1
│   ├── run_batch.ps1
│   ├── export_results.ps1
│   ├── validate_pipeline.ps1
│   ├── run_all.ps1
│   ├── run_bonus_cassandra.ps1
│   └── run_bonus_streaming.ps1
├── tests/
│   ├── test_data_quality.py
│   ├── test_mapreduce.py
│   ├── test_reconciliation.py
│   └── test_spark_and_streaming.py
└── docs/
    ├── DATA_DICTIONARY.md
    └── data_quality_report.json
```

---

## 7. Prerequisites

- **Docker Desktop / Docker Engine** dengan plugin **Docker Compose v2** (`WSL 2` direkomendasikan di Windows).
- **RAM & Penyimpanan:**
  - **Jalur Wajib (6 container):** RAM host minimal **8 GB** (teruji stabil pada alokasi Docker VM `~3.827 GiB` RAM + `4 GB` swap di `.wslconfig`) dan ruang disk kosong minimal **20 GB**.
  - **Jalur Bonus (Kafka & Cassandra):** Disarankan RAM **16 GB** bila menjalankan seluruh 8 container serentak; pada laptop **8 GB**, gunakan strategi jeda YARN sementara di Bagian 12.
- **Python Lokal:** Kompatibel dengan **Python `3.10` – `3.14`** (untuk profiling, producer Kafka, notebook, dashboard Streamlit, dan test).
- **Kebijakan Eksekusi PowerShell (Windows):** Gunakan `-ExecutionPolicy Bypass` bila kebijakan default sistem adalah `Restricted`.

---

## 8. Installation and Quick Start

```powershell
# 1. Clone repository
git clone https://github.com/Andro-Frosly/UAS-ABD.git
cd UAS-ABD

# 2. Unduh dataset dari Kaggle sesuai data/README.md dan letakkan di:
#    data/ecommerce_dataset_+1m.csv

# 3. Install dependensi Python lokal
pip install -r requirements.txt

# 4. Periksa kesiapan Docker, Compose, dan dataset
powershell -ExecutionPolicy Bypass -File .\scripts\check_environment.ps1

# 5. Jalankan seluruh pipeline wajib otomatis (Build/Start -> Ingest -> MapReduce -> Spark Batch -> Export -> Tests)
powershell -ExecutionPolicy Bypass -File .\scripts\run_all.ps1
```

Atau nyalakan klaster wajib secara manual:

```powershell
docker compose up -d --build
docker compose ps
```

Antarmuka web yang tersedia setelah klaster berjalan:
- **HDFS NameNode UI:** `http://localhost:9870` (`Live Nodes = 1`)
- **YARN ResourceManager UI:** `http://localhost:8088`
- **Spark Master UI:** `http://localhost:8080` & **Spark Worker UI:** `http://localhost:8081`

---

## 9. Hadoop HDFS dan MapReduce

```powershell
# 1. Unggah dataset mentah ke HDFS (/user/hadoop/raw/ecommerce_dataset_+1m.csv)
powershell -ExecutionPolicy Bypass -File .\scripts\ingest_data.ps1

# 2. Jalankan MapReduce Pi dan Hadoop Streaming (mapper.py + reducer.py via run_streaming_mr.sh)
powershell -ExecutionPolicy Bypass -File .\scripts\run_mapreduce.ps1
```

- `jobs/run_streaming_mr.sh` (berformat `LF`) menjalankan Hadoop Streaming pada YARN dengan `mapper.py` (membaca kolom `category` indeks `23` melalui `csv.reader`) dan `reducer.py`, menghasilkan agregasi ke `/user/hadoop/output/mapreduce_category_count`.

---

## 10. Spark Batch Processing

```powershell
# 1. Jalankan pembersihan data & 8 analitik Spark Standalone (DataFrame API + Spark SQL)
powershell -ExecutionPolicy Bypass -File .\scripts\run_batch.ps1

# 2. Verifikasi read-back Parquet bersih (/user/hadoop/clean/data_bersih) & 8 output Parquet HDFS
docker compose exec -T spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --driver-memory 512m --executor-memory 1g --total-executor-cores 2 `
  /opt/jobs/verify_parquet.py

# 3. Ekspor 8 hasil agregasi Parquet dari HDFS menjadi CSV di jobs/out_*
powershell -ExecutionPolicy Bypass -File .\scripts\export_results.ps1
```

Perintah `export_results.ps1` menuliskan `out_ringkasan_eksekutif`, `out_kategori`, `out_negara`, `out_tren`, `out_retur_kategori`, `out_alasan_retur`, `out_margin`, dan `out_status_pesanan` ke folder `jobs/` untuk kebutuhan visualisasi lokal.

---

## 11. Visualization and Dashboard

1. **Jupyter Notebook:** Pastikan `jobs/out_*/*.csv` sudah dibuat oleh `export_results.ps1`, lalu buka dan jalankan [`grafik_visualisasi.ipynb`](grafik_visualisasi.ipynb) untuk menghasilkan grafik Q1–Q5 beserta interpretasinya.
2. **Dashboard Interaktif Streamlit:**
   ```powershell
   streamlit run dashboard/app.py
   ```
   Akses `http://localhost:8501` untuk melihat 6 halaman (`A. Executive Overview` s.d. `F. Streaming Monitoring`).
   - Halaman `A`–`E` membaca langsung 8 output CSV Spark (`jobs/out_*`).
   - Halaman `F. Streaming Monitoring` dilengkapi **auto-refresh real-time** (`@st.fragment(run_every=...)`, default setiap `5` detik) dan memeriksa port `127.0.0.1:9042` untuk membaca tabel `uas_ecommerce.streaming_category_per_minute` secara langsung ketika Cassandra aktif; apabila layanan bonus sedang berhenti, dashboard menampilkan status offline secara eksplisit (atau membaca snapshot CSV lokal di `jobs/out_streaming/` jika diekspor) tanpa membuat KPI dummy.

---

## 12. Bonus Kafka dan Cassandra

Layanan `kafka` dan `cassandra` dipisahkan di `docker-compose.yml` menggunakan `profiles: ["bonus"]` agar tidak menyala secara default. Menjalankan `spark-submit` jalur bonus membutuhkan koneksi internet pada eksekusi pertama untuk mengunduh paket Maven ke `/tmp/.ivy2`.

```powershell
# === Pada laptop 8 GB RAM: jeda YARN (RM/NM) setelah tahap MapReduce selesai ===
docker compose stop resourcemanager nodemanager
docker compose --profile bonus up -d --no-deps cassandra kafka

# (Pada host >= 16 GB RAM, seluruh 8 container dapat dinyalakan sekaligus:)
# powershell -ExecutionPolicy Bypass -File .\scripts\start_cluster.ps1 -WithBonus

# 1. Bonus Cassandra: inisialisasi schema & tulis 4 tabel batch dari HDFS Parquet
powershell -ExecutionPolicy Bypass -File .\scripts\run_bonus_cassandra.ps1

# 2. Bonus Kafka + Structured Streaming: replay 120.000 event JSON Lines -> Cassandra
powershell -ExecutionPolicy Bypass -File .\scripts\run_bonus_streaming.ps1 -EventLimit 120000

# Atau mode LiveDemo (reset state 0 -> 120.000 secara bertahap agar grafik real-time bertambah langsung):
powershell -ExecutionPolicy Bypass -File .\scripts\run_bonus_streaming.ps1 -LiveDemo
```

- **Catatan Replay & Trigger:** `jobs/kafka_producer.py` melakukan *historical sequential replay* dengan timestamp ter-simulasi (interval 5 ms) dan bebas PII agar tumbling window 1 menit serta watermark 5 menit terpicu secara konsisten. Pada mode `-LiveDemo`, producer mengirim `120.000` event secara bertahap (`--throttle-every 5000 --sleep-sec 0.6`) sementara `jobs/streaming.py` memproses micro-batch setiap `2 seconds` (`--trigger-interval`).

### Safe Shutdown & Pemulihan Klaster

```powershell
# Hentikan layanan bonus tanpa menghapus volume & pulihkan 6 service wajib
docker compose --profile bonus stop kafka cassandra
docker compose start resourcemanager nodemanager

# Atau matikan seluruh klaster (data HDFS dalam container akan hilang pada compose down)
docker compose --profile bonus down
```

---

## 13. Results and Key Findings

Hasil terverifikasi pada dataset penuh (`1.000.123` baris):

- **Ringkasan Eksekutif:** `1.000.123` valid records | `700.232` `Completed` (`70,01%`) | `99.879` `Returned` (`9,99%`) | `50.163` `Cancelled` (`5,02%`).
- **Metrik Finansial `Completed`:** Penjualan `$282.594.042,91`, profit terlapor `$112.794.701,62`, *weighted profit margin* `39,91%`. Pemisahan status non-Completed mencegah inflasi nominal penjualan sebesar `$120.691.814,09` dan profit sebesar `$48.152.111,26`.
- **Q1 (Kategori):** **Electronics** memimpin profit (`$39,23 juta`, rata-rata `$279,39`), **3,11x** di atas **Clothing** (`$12,62 juta`).
- **Q2 (Negara):** **Netherlands** mencatat total penjualan tertinggi (`$28,45 juta`, pangsa `10,07%`), sementara **Italy** memiliki rata-rata nilai transaksi tertinggi (`$406,31`); antar 10 negara relatif merata (`9,95%–10,07%`).
- **Q3 (Tren Bulanan):** 23 bulan penuh stabil pada rentang `$10,76M–$12,11M`; `2024-02` (`27/29 hari`) dan `2026-02` (`2/28 hari`, `$658.063,61`) ditandai sebagai `is_partial_month = true`.
- **Q4 & Q5 (Retur & Margin):** *Return rate* tertinggi pada **Sports** (`10,04%`), *cancellation rate* tertinggi pada **Home** (`5,13%`), dan *weighted profit margin* berkisar `39,87%–39,96%`.
- **Validasi MapReduce & Bonus:** MapReduce menghitung tepat `1.000.123` record (`Home 200.589`, `Sports 200.397`, `Electronics 200.019`, `Health 199.574`, `Clothing 199.544`); Cassandra menyimpan 4 tabel batch (`5`, `10`, `25`, `5` baris); Kafka + Structured Streaming memproses `120.000` event menjadi `51` window rows (`sum_events = 120.000`).

---

## 14. Testing

```powershell
# Pastikan data/ecommerce_dataset_+1m.csv tersedia dan export_results.ps1 telah dijalankan
python -m unittest discover -s tests -v
```

- `tests/test_mapreduce.py` & `tests/test_spark_and_streaming.py`: Pengujian unit mapper/reducer, producer Kafka tanpa PII, pembersihan Spark, dan parser streaming (berjalan mandiri).
- `tests/test_data_quality.py` & `tests/test_reconciliation.py`: Validasi kualitas 1.000.123 baris mentah dan rekonsiliasi penuh seluruh 8 CSV hasil Spark (`jobs/out_*`).

---

## 15. Resource Requirements and Troubleshooting

- **Tuning Low-Memory (Host 8 GB RAM / Docker VM `4 GB` + `4 GB` Swap):**
  - `HADOOP_HEAPSIZE_MAX=384m` pada 4 layanan Hadoop dan `SPARK_DAEMON_MEMORY=384m`, `SPARK_WORKER_MEMORY=1536m` pada Spark.
  - YARN NodeManager `2048 MB` (`2 vcores`), container AM/Map/Reduce `512 MB` (`-Xmx384m`), Spark `--driver-memory 512m`.
  - Kafka `KAFKA_HEAP_OPTS="-Xmx384m -Xms256m"`, streaming `spark.sql.shuffle.partitions=8`, serta jeda sementara `resourcemanager` & `nodemanager` saat menjalankan bonus.
- **Data HDFS hilang setelah `docker compose down`:** Jalankan ulang `ingest_data.ps1` setelah klaster dinyalakan kembali (sementara data Cassandra tersimpan persisten pada volume Docker `cassandra_data`).
- **Clean Rerun Streaming (tanpa mencampur state lama):**
  ```powershell
  docker compose exec -T namenode hdfs dfs -rm -r -f /user/hadoop/checkpoint/streaming_ecommerce
  docker compose exec -T cassandra cqlsh -e "TRUNCATE uas_ecommerce.streaming_category_per_minute;"
  ```

---

## 16. References

- Kaggle Dataset: [Global E-Commerce Dataset (+1M Records 2024–2026)](https://www.kaggle.com/datasets/akrambelha/global-e-commerce-dataset-1m-records-20242026)
- [Apache Hadoop 3.4.2 Documentation](https://hadoop.apache.org/docs/r3.4.2/) (HDFS, YARN, Hadoop Streaming)
- [Apache Spark 3.5.9 Documentation](https://spark.apache.org/docs/3.5.9/) (Spark SQL, DataFrames, Structured Streaming)
- [Apache Kafka 3.8.0 Documentation](https://kafka.apache.org/38/documentation.html) (KRaft Mode)
- [Apache Cassandra 5.0 Documentation](https://cassandra.apache.org/doc/5.0/) & [DataStax Spark Cassandra Connector 3.5](https://github.com/datastax/spark-cassandra-connector)
