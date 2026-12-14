#!/usr/bin/env python3
"""Producer JSON Lines untuk Replay Historis Event E-Commerce ke Apache Kafka.

Catatan Metodologis:
- Menggunakan baris asli dari data/ecommerce_dataset_+1m.csv (bukan penggandaan data kecil).
- Tidak menyertakan PII (customer_id, customer_name).
- event_id dibuat deterministik dari nomor urut baris + order_id agar unik walau ada tabrakan order_id.
- Replay historis: event_time menggunakan timestamp asli atau dipetakan ke waktu simulasi berurutan
  dengan dokumentasi eksplisit (tidak mengklaim sebagai live traffic perusahaan nyata).
"""

import argparse
import csv
import json
import sys
import time
from datetime import datetime, timedelta


def build_event(row: dict, row_num: int, replay_base: datetime = None, step_ms: int = 2) -> dict:
    """Mengubah satu baris CSV menjadi event JSON Lines (>= 4 field + timestamp, bebas PII)."""
    if replay_base is not None:
        # Pemetaan deterministik bertahap untuk simulasi aliran waktu nyata pada watermark 5 menit
        event_dt = replay_base + timedelta(milliseconds=row_num * step_ms)
        event_time = event_dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    else:
        raw_dt = row["order_date"].strip().replace(" ", "T")
        event_time = raw_dt if raw_dt.endswith("Z") else f"{raw_dt}Z"

    return {
        "event_id": f"{row_num:07d}-{row['order_id'].strip()}",
        "event_time": event_time,
        "category": row["category"].strip(),
        "country": row["country"].strip(),
        "order_status": row["order_status"].strip(),
        "transaction_value": round(float(row["total_price_usd"]), 2),
        "profit_value": round(float(row["profit_usd"]), 2),
    }


def generate_events(csv_path: str, limit: int, replay_mode: str, step_ms: int):
    """Menghasilkan stream dict event dari CSV asli."""
    replay_base = datetime(2026, 1, 1, 0, 0, 0) if replay_mode == "sequential" else None
    sent = 0
    with open(csv_path, "r", encoding="utf-8", errors="replace") as f:
        reader = csv.DictReader(f)
        for row_num, row in enumerate(reader, start=1):
            if sent >= limit:
                break
            yield build_event(row, row_num, replay_base=replay_base, step_ms=step_ms)
            sent += 1


def main():
    parser = argparse.ArgumentParser(description="Generate >=100.000 JSON Lines events dari dataset e-commerce.")
    parser.add_argument("--input", default="data/ecommerce_dataset_+1m.csv", help="Path CSV dataset asli")
    parser.add_argument("--limit", type=int, default=120000, help="Jumlah event dikirim (minimal 100.000)")
    parser.add_argument(
        "--replay-mode",
        choices=["original", "sequential"],
        default="sequential",
        help="original: pakai order_date asli; sequential: replay bertahap berurutan agar window & watermark berjalan terprediksi",
    )
    parser.add_argument("--step-ms", type=int, default=5, help="Jeda milidetik antar event pada mode sequential")
    parser.add_argument("--out-file", default=None, help="Jika diisi, tulis JSON Lines ke file alih-alih stdout")
    parser.add_argument("--throttle-every", type=int, default=0, help="Opsional jeda berkala setiap N event (untuk simulasi aliran bertahap)")
    parser.add_argument("--sleep-sec", type=float, default=0.05, help="Durasi jeda dalam detik setiap --throttle-every event (default: 0.05s)")
    parser.add_argument("--initial-delay", type=float, default=0.0, help="Jeda awal dalam detik sebelum mulai mengirim event (berguna saat menunggu Spark siap)")
    args = parser.parse_args()

    if args.limit < 100000:
        print("[WARN] Ketentuan bonus Kafka mensyaratkan minimal 100.000 event.", file=sys.stderr)

    if args.initial_delay > 0:
        time.sleep(args.initial_delay)

    count = 0
    first_ts = None
    last_ts = None
    t0 = time.time()

    out_handle = open(args.out_file, "w", encoding="utf-8") if args.out_file else sys.stdout
    try:
        for ev in generate_events(args.input, args.limit, args.replay_mode, args.step_ms):
            if first_ts is None:
                first_ts = ev["event_time"]
            last_ts = ev["event_time"]
            out_handle.write(json.dumps(ev, ensure_ascii=False) + "\n")
            count += 1
            if args.throttle_every > 0 and count % args.throttle_every == 0:
                out_handle.flush()
                if args.sleep_sec > 0:
                    time.sleep(args.sleep_sec)
        out_handle.flush()
    finally:
        if args.out_file:
            out_handle.close()

    elapsed = round(time.time() - t0, 2)
    print(
        f"[producer] emitted={count} replay_mode={args.replay_mode} "
        f"first_ts={first_ts} last_ts={last_ts} elapsed_sec={elapsed}",
        file=sys.stderr,
    )


if __name__ == "__main__":
    main()
