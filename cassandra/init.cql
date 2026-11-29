-- Inisialisasi Keyspace dan Tabel Cassandra untuk UAS Analisis Big Data
-- Replication Factor = 1 untuk klaster pembelajaran single-node.

CREATE KEYSPACE IF NOT EXISTS uas_ecommerce
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- 1. Ringkasan Profitabilitas per Kategori (Batch)
-- Query pattern: ambil seluruh 5 kategori atau lookup satu kategori spesifik.
CREATE TABLE IF NOT EXISTS uas_ecommerce.batch_category_profitability (
    category text PRIMARY KEY,
    completed_transaction_count bigint,
    completed_sales_usd double,
    reported_profit_usd double,
    avg_profit_usd double,
    weighted_profit_margin_pct double,
    updated_at timestamp
);

-- 2. Ringkasan Performa Pasar per Negara (Batch)
-- Query pattern: lookup performa transaksi & return/cancellation rate per negara.
CREATE TABLE IF NOT EXISTS uas_ecommerce.batch_country_performance (
    country text PRIMARY KEY,
    total_valid_records bigint,
    completed_transaction_count bigint,
    returned_records bigint,
    cancelled_records bigint,
    completed_sales_usd double,
    avg_completed_transaction_value_usd double,
    reported_profit_usd double,
    return_rate_pct double,
    cancellation_rate_pct double,
    sales_share_pct double,
    updated_at timestamp
);

-- 3. Tren Penjualan Bulanan (Batch)
-- Query pattern: ambil deret waktu bulanan per tahun terurut kronologis.
-- Partition key: order_year (mencegah unbounded partition jangka panjang); Clustering key: year_month ASC.
CREATE TABLE IF NOT EXISTS uas_ecommerce.batch_monthly_sales_trend (
    order_year int,
    year_month text,
    completed_transaction_count bigint,
    completed_sales_usd double,
    reported_profit_usd double,
    active_days int,
    days_in_month int,
    is_partial_month boolean,
    period_coverage text,
    mom_sales_growth_pct double,
    updated_at timestamp,
    PRIMARY KEY ((order_year), year_month)
) WITH CLUSTERING ORDER BY (year_month ASC);

-- 4. Ringkasan Status Pesanan (Batch)
CREATE TABLE IF NOT EXISTS uas_ecommerce.batch_order_status_summary (
    order_status text PRIMARY KEY,
    record_count bigint,
    record_share_pct double,
    nominal_sales_value_usd double,
    nominal_profit_value_usd double,
    updated_at timestamp
);

-- 5. Ringkasan Streaming per Menit dan Kategori (Kafka + Spark Structured Streaming)
-- Query pattern: ambil agregasi terbaru per kategori terurut waktu menurun.
-- Upsert idempoten pada kombinasi (category, window_start).
CREATE TABLE IF NOT EXISTS uas_ecommerce.streaming_category_per_minute (
    category text,
    window_start timestamp,
    window_end timestamp,
    total_events bigint,
    completed_events bigint,
    returned_events bigint,
    cancelled_events bigint,
    completed_sales_usd double,
    completed_profit_usd double,
    updated_at timestamp,
    PRIMARY KEY ((category), window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);
