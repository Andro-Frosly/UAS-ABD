# Dataset Information

Repository ini **tidak** menyertakan file dataset mentah karena ukurannya melebihi batas ukuran file GitHub (`> 100 MB`) serta memuat kolom identitas pelanggan sintetis (`customer_id`, `customer_name`) yang dihapus pada tahap *cleaning* di Apache Spark.

## Detail Dataset

- **Nama Dataset:** Global E-Commerce Dataset (+1M Records 2024–2026)
- **Sumber Kaggle:** https://www.kaggle.com/datasets/akrambelha/global-e-commerce-dataset-1m-records-20242026
- **Nama File Wajib:** `ecommerce_dataset_+1m.csv`
- **Lokasi Penempatan:** `data/ecommerce_dataset_+1m.csv`
- **Jumlah Baris Data:** `1.000.123` baris (tidak termasuk header; total `1.000.124` baris file CSV)
- **Jumlah Kolom:** `62` kolom mentah (`63` kolom bersih setelah penghapusan 2 kolom PII dan penambahan 3 kolom turunan waktu di Parquet)
- **Ukuran File:** `410.450.731` bytes (`410,45 MB` desimal / `391,44 MiB` biner)
- **Cakupan Periode:** `2024-02-03` s.d. `2026-02-02`
- **Sifat Data:** Dataset benchmark **sintetis** untuk keperluan analisis akademis.
- **Lisensi:** Belum dicantumkan di sini — harap periksa halaman dataset Kaggle resmi sebelum penggunaan atau publikasi turunan.

## Cara Mengunduh dan Menyiapkan

1. Unduh dataset dari tautan Kaggle di atas.
2. Ekstrak (jika terkompresi) dan simpan tepat di:
   ```text
   data/ecommerce_dataset_+1m.csv
   ```
3. *(Opsional)* Verifikasi integritas skema dan ukuran file secara lokal:
   ```powershell
   python jobs/data_profiling.py
   ```
