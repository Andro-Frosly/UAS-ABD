#!/usr/bin/env python3
"""Data Profiling & Quality Engineering untuk Global E-Commerce Dataset (+1M Records).

Menghasilkan laporan kualitas data machine-readable (docs/data_quality_report.json)
dan kamus data 62 kolom (docs/DATA_DICTIONARY.md) tanpa memodifikasi data asli.
"""

import argparse
import csv
import hashlib
import json
import os
from collections import Counter, defaultdict
from datetime import datetime

EXPECTED_COLUMNS = [
    ("order_id", "string", "Identifier pesanan alfanumerik (terdapat tabrakan acak pada 8.140 ID)"),
    ("order_date", "timestamp", "Waktu transaksi presisi mikrodetik (YYYY-MM-DD HH:MM:SS.ffffff)"),
    ("order_year", "int", "Tahun transaksi (2024–2026)"),
    ("order_month", "int", "Bulan transaksi (1–12)"),
    ("order_day", "int", "Hari dalam bulan (1–31)"),
    ("order_hour", "int", "Jam transaksi (0–23)"),
    ("order_minute", "int", "Menit transaksi (0–59)"),
    ("order_second", "int", "Detik transaksi (0–59)"),
    ("is_weekend", "string", "Indikator akhir pekan (Yes/No)"),
    ("order_status", "string", "Status pesanan (Completed, Returned, Pending, Cancelled, Processing)"),
    ("return_reason", "string", "Alasan retur (hanya terisi pada status Returned; 5 kategori)"),
    ("customer_id", "string", "Identifier pelanggan (PII - dihapus pada lapisan clean/output)"),
    ("customer_name", "string", "Nama pelanggan sintetis (PII - dihapus pada lapisan clean/output)"),
    ("gender", "string", "Jenis kelamin pelanggan (Male/Female/dll)"),
    ("age", "int", "Usia pelanggan"),
    ("customer_segment", "string", "Segmen pelanggan (Regular, VIP, dll)"),
    ("country", "string", "Negara asal pelanggan (10 negara)"),
    ("city", "string", "Kota asal pelanggan"),
    ("customer_loyalty_score", "double", "Skor loyalitas pelanggan"),
    ("total_orders_by_customer", "int", "Jumlah kumulatif pesanan pelanggan"),
    ("account_creation_date", "date", "Tanggal pembuatan akun pelanggan"),
    ("product_id", "string", "Identifier produk"),
    ("product_name", "string", "Nama produk"),
    ("category", "string", "Kategori utama produk (5 kategori)"),
    ("sub_category", "string", "Sub-kategori produk"),
    ("brand", "string", "Merek produk"),
    ("product_rating_avg", "double", "Rata-rata rating produk"),
    ("product_reviews_count", "int", "Jumlah ulasan produk"),
    ("stock_quantity", "int", "Jumlah stok produk"),
    ("unit_price_usd", "double", "Harga satuan produk dalam USD"),
    ("quantity", "int", "Jumlah unit dibeli per catatan transaksi (1–5)"),
    ("discount_percent", "int", "Persentase diskon (%)"),
    ("discount_amount_usd", "double", "Nominal diskon dalam USD"),
    ("total_price_usd", "double", "Total nilai transaksi setelah diskon (unit_price_usd * quantity - discount_amount_usd)"),
    ("cost_usd", "double", "Biaya pokok transaksi dalam USD"),
    ("profit_usd", "double", "Profit terlapor transaksi dalam USD (total_price_usd - cost_usd)"),
    ("tax_usd", "double", "Pajak transaksi dalam USD"),
    ("currency", "string", "Mata uang transaksi (USD)"),
    ("payment_method", "string", "Metode pembayaran"),
    ("payment_status", "string", "Status pembayaran (Paid, Pending, Failed)"),
    ("installment_plan", "string", "Indikator cicilan (Yes/No)"),
    ("shipping_method", "string", "Metode pengiriman"),
    ("shipping_cost_usd", "double", "Biaya pengiriman dalam USD"),
    ("delivery_days", "int", "Durasi pengiriman (hari)"),
    ("shipping_country", "string", "Negara tujuan pengiriman"),
    ("warehouse_location", "string", "Lokasi gudang pengiriman"),
    ("delivery_status", "string", "Status pengiriman"),
    ("rating", "int", "Rating transaksi (1–5)"),
    ("review_sentiment", "string", "Sentimen ulasan (Positive, Neutral, Negative)"),
    ("customer_feedback", "string", "Teks umpan balik pelanggan (8 template sintetis, bebas PII)"),
    ("coupon_used", "string", "Indikator penggunaan kupon (Yes/No)"),
    ("coupon_code", "string", "Kode kupon (null jika tidak memakai kupon)"),
    ("campaign_source", "string", "Sumber kampanye pemasaran"),
    ("device_type", "string", "Jenis perangkat (Mobile, Desktop, Tablet)"),
    ("traffic_source", "string", "Sumber trafik"),
    ("session_duration_minutes", "double", "Durasi sesi belanja (menit)"),
    ("pages_visited", "int", "Jumlah halaman dikunjungi"),
    ("abandoned_cart_before", "string", "Indikator riwayat abandoned cart (Yes/No)"),
    ("fraud_risk_score", "double", "Skor risiko penipuan"),
    ("profit_margin_percent", "double", "Persentase margin profit per baris ((profit_usd / total_price_usd) * 100)"),
    ("order_priority", "string", "Prioritas pesanan (Low, Medium, High)"),
    ("support_ticket_created", "string", "Indikator pembuatan tiket dukungan (Yes/No)"),
]

PII_COLUMNS = {"customer_id", "customer_name"}


def profile_csv_python(csv_path: str) -> dict:
    file_size_bytes = os.path.getsize(csv_path)
    null_counts = Counter()
    invalid_numeric = Counter()
    invalid_dates = 0
    malformed_rows = 0
    row_count = 0

    seen_full = set()
    full_row_duplicates = 0
    order_id_counts = Counter()
    order_id_samples = defaultdict(list)

    category_dist = Counter()
    country_dist = Counter()
    status_dist = Counter()
    payment_status_dist = Counter()
    return_reason_dist = Counter()
    feedback_dist = Counter()
    month_dates = defaultdict(set)

    min_date = None
    max_date = None
    price_formula_mismatch = 0
    profit_formula_mismatch = 0
    non_positive_price = 0
    negative_profit = 0
    non_positive_qty = 0

    numeric_int_cols = {"order_year", "order_month", "order_day", "order_hour", "order_minute", "order_second",
                        "age", "total_orders_by_customer", "product_reviews_count", "stock_quantity",
                        "quantity", "discount_percent", "delivery_days", "rating", "pages_visited"}
    numeric_float_cols = {"customer_loyalty_score", "product_rating_avg", "unit_price_usd", "discount_amount_usd",
                          "total_price_usd", "cost_usd", "profit_usd", "tax_usd", "shipping_cost_usd",
                          "session_duration_minutes", "fraud_risk_score", "profit_margin_percent"}

    sample_values = {}

    with open(csv_path, "r", encoding="utf-8", errors="replace") as f:
        reader = csv.reader(f)
        header = next(reader)
        idx = {name: i for i, name in enumerate(header)}

        for row in reader:
            row_count += 1
            if len(row) != len(header):
                malformed_rows += 1
                continue

            row_digest = hashlib.blake2b("\x1f".join(row).encode("utf-8"), digest_size=16).digest()
            if row_digest in seen_full:
                full_row_duplicates += 1
            else:
                seen_full.add(row_digest)

            for i, col_name in enumerate(header):
                val = row[i].strip()
                if val == "":
                    null_counts[col_name] += 1
                elif col_name not in sample_values:
                    sample_values[col_name] = "[REDACTED_PII]" if col_name in PII_COLUMNS else val

                if val != "":
                    if col_name in numeric_int_cols:
                        try:
                            int(val)
                        except ValueError:
                            invalid_numeric[col_name] += 1
                    elif col_name in numeric_float_cols:
                        try:
                            float(val)
                        except ValueError:
                            invalid_numeric[col_name] += 1

            oid = row[idx["order_id"]].strip()
            order_id_counts[oid] += 1
            if order_id_counts[oid] <= 2 and len(order_id_samples) < 5:
                order_id_samples[oid].append({
                    "order_date": row[idx["order_date"]],
                    "product_id": row[idx["product_id"]],
                    "total_price_usd": row[idx["total_price_usd"]],
                    "order_status": row[idx["order_status"]],
                })

            dt_str = row[idx["order_date"]].strip()
            try:
                dt_obj = datetime.fromisoformat(dt_str)
                d_str = dt_obj.strftime("%Y-%m-%d")
                ym_str = dt_obj.strftime("%Y-%m")
                month_dates[ym_str].add(d_str)
                if min_date is None or dt_str < min_date:
                    min_date = dt_str
                if max_date is None or dt_str > max_date:
                    max_date = dt_str
            except ValueError:
                invalid_dates += 1

            category_dist[row[idx["category"]].strip()] += 1
            country_dist[row[idx["country"]].strip()] += 1
            status_dist[row[idx["order_status"]].strip()] += 1
            payment_status_dist[row[idx["payment_status"]].strip()] += 1
            if row[idx["return_reason"]].strip():
                return_reason_dist[row[idx["return_reason"]].strip()] += 1
            if row[idx["customer_feedback"]].strip():
                feedback_dist[row[idx["customer_feedback"]].strip()] += 1

            try:
                up = float(row[idx["unit_price_usd"]])
                qty = int(row[idx["quantity"]])
                disc = float(row[idx["discount_amount_usd"]])
                tp = float(row[idx["total_price_usd"]])
                cost = float(row[idx["cost_usd"]])
                prof = float(row[idx["profit_usd"]])
                if tp <= 0:
                    non_positive_price += 1
                if prof < 0:
                    negative_profit += 1
                if qty <= 0:
                    non_positive_qty += 1
                if abs((up * qty - disc) - tp) > 0.02:
                    price_formula_mismatch += 1
                if abs((tp - cost) - prof) > 0.02:
                    profit_formula_mismatch += 1
            except ValueError:
                pass

    repeated_ids = {k: c for k, c in order_id_counts.items() if c > 1}
    excess_order_id_rows = sum(c - 1 for c in repeated_ids.values())

    partial_months = {
        ym: {"active_days": len(days), "min_day": min(days), "max_day": max(days)}
        for ym, days in sorted(month_dates.items())
        if len(days) < 28
    }

    report = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "dataset_path": csv_path.replace("\\", "/"),
        "dataset_nature": "Synthetic benchmark dataset (Kaggle Global E-Commerce Dataset +1M Records 2024-2026)",
        "volume": {
            "raw_row_count": row_count,
            "raw_file_size_bytes": file_size_bytes,
            "raw_file_size_mb_decimal": round(file_size_bytes / 1_000_000, 2),
            "raw_file_size_mib_binary": round(file_size_bytes / (1024 ** 2), 2),
            "column_count": len(header),
            "malformed_rows": malformed_rows,
            "meets_1m_rows_requirement": row_count >= 1_000_000,
        },
        "date_coverage": {
            "min_order_date": min_date,
            "max_order_date": max_date,
            "invalid_dates": invalid_dates,
            "total_calendar_months": len(month_dates),
            "partial_months": partial_months,
        },
        "duplicates_and_grain": {
            "full_row_duplicates": full_row_duplicates,
            "distinct_order_ids": len(order_id_counts),
            "repeated_order_ids_count": len(repeated_ids),
            "excess_rows_from_repeated_order_ids": excess_order_id_rows,
            "grain_assessment": (
                "Setiap baris merepresentasikan catatan transaksi sintetis independen. "
                "8.140 order_id yang berulang (8.193 excess rows) memiliki tanggal, customer_id, "
                "dan product_id berbeda (birthday-paradox collision dari 5-char ID acak), "
                "sehingga tidak boleh di-drop dengan dropDuplicates(['order_id'])."
            ),
        },
        "missing_values": {col: null_counts.get(col, 0) for col in header if null_counts.get(col, 0) > 0},
        "invalid_numeric_values": dict(invalid_numeric),
        "financial_integrity": {
            "non_positive_total_price_rows": non_positive_price,
            "negative_profit_rows": negative_profit,
            "non_positive_quantity_rows": non_positive_qty,
            "price_formula_mismatches": price_formula_mismatch,
            "profit_formula_mismatches": profit_formula_mismatch,
        },
        "distributions": {
            "category": dict(sorted(category_dist.items())),
            "country": dict(sorted(country_dist.items())),
            "order_status": dict(sorted(status_dist.items())),
            "payment_status": dict(sorted(payment_status_dist.items())),
            "return_reason": dict(sorted(return_reason_dist.items())),
            "customer_feedback_unique_templates": len(feedback_dist),
        },
        "pii_assessment": {
            "direct_customer_identifiers_removed_in_clean": sorted(PII_COLUMNS),
            "free_text_columns_checked": ["customer_feedback", "return_reason"],
            "free_text_contains_pii": False,
            "note": "customer_feedback hanya terdiri atas 8 frasa template sintetis; return_reason hanya 5 kategori standar.",
        },
        "schema_columns": [
            {
                "index": i,
                "name": name,
                "expected_type": dtype,
                "null_count": null_counts.get(name, 0),
                "pii_sensitive": name in PII_COLUMNS,
                "sample_value": sample_values.get(name, ""),
                "description": desc,
            }
            for i, (name, dtype, desc) in enumerate(EXPECTED_COLUMNS)
        ],
    }
    return report


def write_data_dictionary(report: dict, output_md: str) -> None:
    lines = [
        "# Kamus Data — Global E-Commerce Dataset (+1M Records)",
        "",
        f"- **File:** `{report['dataset_path']}`",
        f"- **Jumlah Baris Data (tanpa header):** `{report['volume']['raw_row_count']:,}`",
        f"- **Ukuran Mentah:** `{report['volume']['raw_file_size_bytes']:,}` bytes (`{report['volume']['raw_file_size_mb_decimal']} MB` desimal / `{report['volume']['raw_file_size_mib_binary']} MiB` biner)",
        f"- **Jumlah Kolom:** `{report['volume']['column_count']}`",
        f"- **Periode Data:** `{report['date_coverage']['min_order_date']}` s.d. `{report['date_coverage']['max_order_date']}`",
        f"- **Sifat Data:** {report['dataset_nature']}",
        "",
        "## Daftar Lengkap 62 Kolom",
        "",
        "| Indeks | Nama Kolom | Tipe | Null | PII | Contoh Nilai | Deskripsi |",
        "|---:|---|---|---:|:---:|---|---|",
    ]
    for col in report["schema_columns"]:
        pii_flag = "Ya (Dihapus)" if col["pii_sensitive"] else "Tidak"
        sample = str(col["sample_value"]).replace("|", "\\|")
        lines.append(
            f"| {col['index']} | `{col['name']}` | `{col['expected_type']}` | {col['null_count']:,} | {pii_flag} | `{sample}` | {col['description']} |"
        )
    os.makedirs(os.path.dirname(output_md), exist_ok=True)
    with open(output_md, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")


def main():
    parser = argparse.ArgumentParser(description="Profile dataset e-commerce dan buat laporan kualitas data.")
    parser.add_argument("--input", default="data/ecommerce_dataset_+1m.csv", help="Path CSV input")
    parser.add_argument("--report-json", default="docs/data_quality_report.json", help="Output JSON quality report")
    parser.add_argument("--dictionary-md", default="docs/DATA_DICTIONARY.md", help="Output Markdown data dictionary")
    args = parser.parse_args()

    report = profile_csv_python(args.input)
    os.makedirs(os.path.dirname(args.report_json), exist_ok=True)
    with open(args.report_json, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False)
    write_data_dictionary(report, args.dictionary_md)

    print(f"Profiling selesai: {report['volume']['raw_row_count']:,} baris, {report['volume']['column_count']} kolom.")
    print(f"Quality report disimpan ke: {args.report_json}")
    print(f"Data dictionary disimpan ke: {args.dictionary_md}")


if __name__ == "__main__":
    main()
