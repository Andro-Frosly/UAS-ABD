# Kamus Data — Global E-Commerce Dataset (+1M Records)

- **File:** `data/ecommerce_dataset_+1m.csv`
- **Jumlah Baris Data (tanpa header):** `1,000,123`
- **Ukuran Mentah:** `410,450,731` bytes (`410.45 MB` desimal / `391.44 MiB` biner)
- **Jumlah Kolom:** `62`
- **Periode Data:** `2024-02-03 04:31:57.621140` s.d. `2026-02-02 16:03:01.727725`
- **Sifat Data:** Synthetic benchmark dataset (Kaggle Global E-Commerce Dataset +1M Records 2024-2026)

## Daftar Lengkap 62 Kolom

| Indeks | Nama Kolom | Tipe | Null | PII | Contoh Nilai | Deskripsi |
|---:|---|---|---:|:---:|---|---|
| 0 | `order_id` | `string` | 0 | Tidak | `ORD-XAJI0` | Identifier pesanan alfanumerik (terdapat tabrakan acak pada 8.140 ID) |
| 1 | `order_date` | `timestamp` | 0 | Tidak | `2024-10-14 11:20:05.496679` | Waktu transaksi presisi mikrodetik (YYYY-MM-DD HH:MM:SS.ffffff) |
| 2 | `order_year` | `int` | 0 | Tidak | `2024` | Tahun transaksi (2024–2026) |
| 3 | `order_month` | `int` | 0 | Tidak | `10` | Bulan transaksi (1–12) |
| 4 | `order_day` | `int` | 0 | Tidak | `14` | Hari dalam bulan (1–31) |
| 5 | `order_hour` | `int` | 0 | Tidak | `11` | Jam transaksi (0–23) |
| 6 | `order_minute` | `int` | 0 | Tidak | `20` | Menit transaksi (0–59) |
| 7 | `order_second` | `int` | 0 | Tidak | `5` | Detik transaksi (0–59) |
| 8 | `is_weekend` | `string` | 0 | Tidak | `No` | Indikator akhir pekan (Yes/No) |
| 9 | `order_status` | `string` | 0 | Tidak | `Completed` | Status pesanan (Completed, Returned, Pending, Cancelled, Processing) |
| 10 | `return_reason` | `string` | 900,244 | Tidak | `Not As Described` | Alasan retur (hanya terisi pada status Returned; 5 kategori) |
| 11 | `customer_id` | `string` | 0 | Ya (Dihapus) | `[REDACTED_PII]` | Identifier pelanggan (PII - dihapus pada lapisan clean/output) |
| 12 | `customer_name` | `string` | 0 | Ya (Dihapus) | `[REDACTED_PII]` | Nama pelanggan sintetis (PII - dihapus pada lapisan clean/output) |
| 13 | `gender` | `string` | 0 | Tidak | `Male` | Jenis kelamin pelanggan (Male/Female/dll) |
| 14 | `age` | `int` | 0 | Tidak | `53` | Usia pelanggan |
| 15 | `customer_segment` | `string` | 0 | Tidak | `Regular` | Segmen pelanggan (Regular, VIP, dll) |
| 16 | `country` | `string` | 0 | Tidak | `Netherlands` | Negara asal pelanggan (10 negara) |
| 17 | `city` | `string` | 0 | Tidak | `Utrecht` | Kota asal pelanggan |
| 18 | `customer_loyalty_score` | `double` | 0 | Tidak | `22.0` | Skor loyalitas pelanggan |
| 19 | `total_orders_by_customer` | `int` | 0 | Tidak | `38` | Jumlah kumulatif pesanan pelanggan |
| 20 | `account_creation_date` | `date` | 0 | Tidak | `2022-04-23` | Tanggal pembuatan akun pelanggan |
| 21 | `product_id` | `string` | 0 | Tidak | `PRD-1FPK` | Identifier produk |
| 22 | `product_name` | `string` | 0 | Tidak | `Coffee Maker Automatic` | Nama produk |
| 23 | `category` | `string` | 0 | Tidak | `Home` | Kategori utama produk (5 kategori) |
| 24 | `sub_category` | `string` | 0 | Tidak | `Kitchen` | Sub-kategori produk |
| 25 | `brand` | `string` | 0 | Tidak | `Nike` | Merek produk |
| 26 | `product_rating_avg` | `double` | 0 | Tidak | `3.2` | Rata-rata rating produk |
| 27 | `product_reviews_count` | `int` | 0 | Tidak | `3112` | Jumlah ulasan produk |
| 28 | `stock_quantity` | `int` | 0 | Tidak | `99` | Jumlah stok produk |
| 29 | `unit_price_usd` | `double` | 0 | Tidak | `120.51` | Harga satuan produk dalam USD |
| 30 | `quantity` | `int` | 0 | Tidak | `3` | Jumlah unit dibeli per catatan transaksi (1–5) |
| 31 | `discount_percent` | `int` | 0 | Tidak | `10` | Persentase diskon (%) |
| 32 | `discount_amount_usd` | `double` | 0 | Tidak | `36.15` | Nominal diskon dalam USD |
| 33 | `total_price_usd` | `double` | 0 | Tidak | `325.38` | Total nilai transaksi setelah diskon (unit_price_usd * quantity - discount_amount_usd) |
| 34 | `cost_usd` | `double` | 0 | Tidak | `232.14` | Biaya pokok transaksi dalam USD |
| 35 | `profit_usd` | `double` | 0 | Tidak | `93.24` | Profit terlapor transaksi dalam USD (total_price_usd - cost_usd) |
| 36 | `tax_usd` | `double` | 0 | Tidak | `28.14` | Pajak transaksi dalam USD |
| 37 | `currency` | `string` | 0 | Tidak | `USD` | Mata uang transaksi (USD) |
| 38 | `payment_method` | `string` | 0 | Tidak | `Apple Pay` | Metode pembayaran |
| 39 | `payment_status` | `string` | 0 | Tidak | `Paid` | Status pembayaran (Paid, Pending, Failed) |
| 40 | `installment_plan` | `string` | 0 | Tidak | `No` | Indikator cicilan (Yes/No) |
| 41 | `shipping_method` | `string` | 0 | Tidak | `Economy` | Metode pengiriman |
| 42 | `shipping_cost_usd` | `double` | 0 | Tidak | `1.97` | Biaya pengiriman dalam USD |
| 43 | `delivery_days` | `int` | 0 | Tidak | `5` | Durasi pengiriman (hari) |
| 44 | `shipping_country` | `string` | 0 | Tidak | `Netherlands` | Negara tujuan pengiriman |
| 45 | `warehouse_location` | `string` | 0 | Tidak | `UK` | Lokasi gudang pengiriman |
| 46 | `delivery_status` | `string` | 0 | Tidak | `In Transit` | Status pengiriman |
| 47 | `rating` | `int` | 0 | Tidak | `3` | Rating transaksi (1–5) |
| 48 | `review_sentiment` | `string` | 0 | Tidak | `Neutral` | Sentimen ulasan (Positive, Neutral, Negative) |
| 49 | `customer_feedback` | `string` | 199,617 | Tidak | `Good value for money` | Teks umpan balik pelanggan (8 template sintetis, bebas PII) |
| 50 | `coupon_used` | `string` | 0 | Tidak | `Yes` | Indikator penggunaan kupon (Yes/No) |
| 51 | `coupon_code` | `string` | 500,083 | Tidak | `CPN-ZBI` | Kode kupon (null jika tidak memakai kupon) |
| 52 | `campaign_source` | `string` | 0 | Tidak | `Email` | Sumber kampanye pemasaran |
| 53 | `device_type` | `string` | 0 | Tidak | `Mobile` | Jenis perangkat (Mobile, Desktop, Tablet) |
| 54 | `traffic_source` | `string` | 0 | Tidak | `Search` | Sumber trafik |
| 55 | `session_duration_minutes` | `double` | 0 | Tidak | `52.1` | Durasi sesi belanja (menit) |
| 56 | `pages_visited` | `int` | 0 | Tidak | `13` | Jumlah halaman dikunjungi |
| 57 | `abandoned_cart_before` | `string` | 0 | Tidak | `No` | Indikator riwayat abandoned cart (Yes/No) |
| 58 | `fraud_risk_score` | `double` | 0 | Tidak | `45.3` | Skor risiko penipuan |
| 59 | `profit_margin_percent` | `double` | 0 | Tidak | `28.66` | Persentase margin profit per baris ((profit_usd / total_price_usd) * 100) |
| 60 | `order_priority` | `string` | 0 | Tidak | `Medium` | Prioritas pesanan (Low, Medium, High) |
| 61 | `support_ticket_created` | `string` | 0 | Tidak | `Yes` | Indikator pembuatan tiket dukungan (Yes/No) |
