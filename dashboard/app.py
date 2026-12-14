"""Dashboard Interaktif Global E-Commerce Big Data Analytics.

Membaca hasil agregasi nyata dari output Spark CSV (jobs/out_*) tanpa dummy KPI.
"""

import glob
import os
import sys
from datetime import datetime
import pandas as pd
import streamlit as st

st.set_page_config(page_title="Global E-Commerce Big Data Dashboard", layout="wide")

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
JOBS_DIR = os.path.join(BASE_DIR, "jobs")
if JOBS_DIR not in sys.path:
    sys.path.insert(0, JOBS_DIR)

from bi_analytics import forecast_monthly_sales, optimize_intervention_allocation


def load_spark_csv(folder_name: str):
    pattern = os.path.join(JOBS_DIR, folder_name, "*.csv")
    files = sorted(glob.glob(pattern))
    if not files:
        return None, None
    path = files[0]
    mtime = datetime.fromtimestamp(os.path.getmtime(path)).strftime("%Y-%m-%d %H:%M:%S")
    return pd.read_csv(path), mtime


st.title("Global E-Commerce Big Data Analytics Dashboard")
st.caption(
    "Sumber data: Output agregasi Apache Spark dari Kaggle Global E-Commerce Dataset (+1M Records, 2024–2026). "
    "Catatan: Dataset bersifat sintetis untuk demonstrasi analitis akademis."
)

df_exec, ts_exec = load_spark_csv("out_ringkasan_eksekutif")
df_cat, _ = load_spark_csv("out_kategori")
df_cnt, _ = load_spark_csv("out_negara")
df_trn, _ = load_spark_csv("out_tren")
df_ret_cat, _ = load_spark_csv("out_retur_kategori")
df_ret_rsn, _ = load_spark_csv("out_alasan_retur")
df_margin, _ = load_spark_csv("out_margin")
df_status, _ = load_spark_csv("out_status_pesanan")

if df_exec is None or df_exec.empty:
    st.error("Output Spark belum ditemukan di folder jobs/out_*. Jalankan pipeline batch Spark terlebih dahulu.")
    st.stop()

st.sidebar.header("Navigasi Halaman")
page = st.sidebar.radio(
    "Pilih Tampilan",
    [
        "A. Executive Overview",
        "B. Category Performance",
        "C. Country Performance",
        "D. Sales Trends",
        "E. Order Status & Returns",
        "F. Streaming Monitoring",
    ],
)
st.sidebar.info(f"Data freshness (CSV terakhir): {ts_exec}")

row = df_exec.iloc[0]

if page == "A. Executive Overview":
    st.subheader("Ringkasan Eksekutif (Rekonsiliasi All Valid vs Completed)")
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total Valid Records", f"{int(row['total_valid_records']):,}")
    c2.metric("Completed Transactions", f"{int(row['completed_transactions']):,}")
    c3.metric("Completed Sales Value", f"${row['completed_sales_usd']:,.2f}")
    c4.metric("Reported Profit (Completed)", f"${row['completed_profit_usd']:,.2f}")

    c5, c6, c7, c8 = st.columns(4)
    c5.metric("Weighted Profit Margin", f"{row['weighted_profit_margin_pct']:.2f}%")
    c6.metric("Overall Return Rate", f"{row['overall_return_rate_pct']:.2f}%")
    c7.metric("Overall Cancellation Rate", f"{row['overall_cancellation_rate_pct']:.2f}%")
    c8.metric("Excluded Non-Completed Sales", f"${row['excluded_non_completed_sales_usd']:,.2f}")

    st.info(
        f"Dampak Pemisahan Status: Jika seluruh status non-Completed ikut dijumlahkan, nominal penjualan "
        f"akan menggelembung sebesar USD {row['excluded_non_completed_sales_usd']:,.2f} dan profit sebesar "
        f"USD {row['excluded_non_completed_profit_usd']:,.2f}."
    )

elif page == "B. Category Performance":
    st.subheader("Performa & Profitabilitas Kategori Produk (Completed Transactions)")
    if df_cat is None or df_margin is None:
        st.warning("Data kategori atau margin belum tersedia.")
    else:
        st.dataframe(df_cat, use_container_width=True)
        col1, col2 = st.columns(2)
        with col1:
            st.markdown("**Reported Profit per Kategori (USD)**")
            st.bar_chart(df_cat.set_index("category")["reported_profit_usd"])
        with col2:
            st.markdown("**Weighted Profit Margin (%) per Kategori**")
            st.bar_chart(df_margin.set_index("category")["weighted_profit_margin_pct"])

elif page == "C. Country Performance":
    st.subheader("Performa Pasar per Negara")
    if df_cnt is None:
        st.warning("Data negara belum tersedia.")
    else:
        st.dataframe(df_cnt, use_container_width=True)
        col1, col2 = st.columns(2)
        with col1:
            st.markdown("**Completed Sales Value per Negara (USD)**")
            st.bar_chart(df_cnt.set_index("country")["completed_sales_usd"])
        with col2:
            st.markdown("**Average Transaction Value (USD) — Completed**")
            st.bar_chart(df_cnt.set_index("country")["avg_completed_transaction_value_usd"])

elif page == "D. Sales Trends":
    st.subheader("Tren Penjualan & Proyeksi Bulanan (Q3 — Deskriptif, Diagnostik & Prediktif)")
    if df_trn is None:
        st.warning("Data tren bulanan belum tersedia.")
    else:
        hide_partial = st.checkbox("Sembunyikan bulan parsial (2024-02 & 2026-02)", value=False)
        df_plot = df_trn[~df_trn["is_partial_month"]] if hide_partial else df_trn
        st.line_chart(df_plot.set_index("year_month")[["completed_sales_usd", "reported_profit_usd"]])
        st.warning(
            "Catatan Periode Parsial: 2024-02 hanya mencakup 27 hari (mulai 3 Feb 2024) dan "
            "2026-02 hanya mencakup 2 hari (1–2 Feb 2026), sehingga tidak merepresentasikan penurunan penjualan penuh."
        )
        st.dataframe(df_trn, use_container_width=True)

        st.markdown("---")
        st.markdown("**Proyeksi Penjualan Penuh Ke Depan (Tingkatan 3 — Prediktif)**")
        horizon = st.slider("Horizon proyeksi bulan penuh (bulan)", min_value=1, max_value=6, value=3)
        fc_res = forecast_monthly_sales(df_trn, horizon=horizon, holdout_months=3)
        fc_df = fc_res["forecast_df"]

        m1, m2, m3 = st.columns(3)
        m1.metric("Backtest MAPE (3 Bulan Terakhir)", f"{fc_res['mape_pct']:.2f}%")
        m2.metric("Backtest MAE", f"${fc_res['mae_usd']:,.2f}")
        m3.metric(f"Proyeksi {fc_df.iloc[0]['year_month']} (Penuh)", f"${fc_df.iloc[0]['forecast_sales_usd']:,.2f}")

        hist_chart = (
            df_trn[~df_trn["is_partial_month"]][["year_month", "completed_sales_usd"]]
            .rename(columns={"completed_sales_usd": "Aktual (Bulan Penuh)"})
        )
        pred_chart = fc_df[["year_month", "forecast_sales_usd"]].rename(
            columns={"forecast_sales_usd": "Proyeksi (Kalibrasi Hari Kalender)"}
        )
        combined = pd.concat([hist_chart, pred_chart], ignore_index=True).set_index("year_month")
        st.line_chart(combined)
        st.dataframe(fc_df, use_container_width=True)

elif page == "E. Order Status & Returns":
    st.subheader("Distribusi Status, Risiko & Optimasi Intervensi (Q4 — Deskriptif, Diagnostik & Preskriptif)")
    if df_status is not None:
        st.markdown("**Distribusi Status Pesanan (All Valid Transactions)**")
        st.dataframe(df_status, use_container_width=True)
    if df_ret_cat is not None:
        st.markdown("**Return & Cancellation Rate per Kategori vs Benchmark Keseluruhan**")
        ret_bench = float(row["overall_return_rate_pct"])
        can_bench = float(row["overall_cancellation_rate_pct"])
        df_ret_view = df_ret_cat.copy()
        df_ret_view["di_atas_benchmark_retur"] = df_ret_view["return_rate_pct"] > ret_bench
        df_ret_view["di_atas_benchmark_batal"] = df_ret_view["cancellation_rate_pct"] > can_bench
        st.caption(f"Benchmark portofolio — Return Rate keseluruhan: {ret_bench:.2f}% | Cancellation Rate keseluruhan: {can_bench:.2f}%")
        st.dataframe(df_ret_view, use_container_width=True)

        st.markdown("---")
        st.markdown("**Optimasi Alokasi Intervensi QC & Pemenuhan Pesanan (Tingkatan 4 — Preskriptif)**")
        p1, p2 = st.columns(2)
        cap_cases = p1.slider("Kuota kapasitas intervensi (kasus retur + batal)", 5000, 40000, 15000, step=1000)
        max_red = p2.slider("Batas realistis penurunan per kategori (%)", 10, 50, 30, step=5)
        opt_res = optimize_intervention_allocation(df_ret_cat, total_capacity=cap_cases, max_reduction_pct=float(max_red))
        alloc_df = opt_res["allocation_df"]

        k1, k2, k3 = st.columns(3)
        k1.metric("Potensi Profit Terselamatkan (Optimal)", f"${opt_res['optimal_profit_saved_usd']:,.2f}")
        k2.metric("Baseline Alokasi Merata", f"${opt_res['uniform_profit_saved_usd']:,.2f}")
        k3.metric("Uplift Keuntungan Model Preskriptif", f"+${opt_res['uplift_usd']:,.2f}", f"+{opt_res['uplift_pct']:.1f}%")

        st.bar_chart(
            alloc_df.set_index("category")[["expected_profit_saved_usd", "uniform_profit_saved_usd"]].rename(
                columns={"expected_profit_saved_usd": "Optimal (USD)", "uniform_profit_saved_usd": "Merata (USD)"}
            )
        )
        st.dataframe(alloc_df, use_container_width=True)
    if df_ret_rsn is not None:
        st.markdown("**Distribusi Alasan Retur (Status: Returned)**")
        st.bar_chart(df_ret_rsn.set_index("return_reason")["returned_records"])

elif page == "F. Streaming Monitoring":
    st.subheader("Monitoring Spark Structured Streaming & Cassandra (Real-Time)")
    st.caption(
        "**Pertanyaan Bisnis Streaming (Q6 — Real-Time BI):** Bagaimana performa *completed sales* & *profit* "
        "per kategori, stabilitas tren penjualan per jendela 1 menit, serta kategori mana yang *return rate*-nya "
        "melampaui baseline portofolio?"
    )

    def query_live_cassandra():
        import json
        import socket
        import subprocess
        try:
            with socket.create_connection(("127.0.0.1", 9042), timeout=1.0):
                pass
        except OSError:
            return False, None

        try:
            from cassandra.cluster import Cluster
            cluster = Cluster(["127.0.0.1"], port=9042, connect_timeout=1.5)
            session = cluster.connect("uas_ecommerce")
            rows = session.execute(
                "SELECT category, window_start, window_end, total_events, completed_events, "
                "returned_events, cancelled_events, completed_sales_usd, completed_profit_usd "
                "FROM streaming_category_per_minute"
            )
            data = [dict(r._asdict()) for r in rows]
            cluster.shutdown()
            if data:
                df_live = pd.DataFrame(data).sort_values(["window_start", "category"], ascending=[False, True])
                return True, df_live
            return True, pd.DataFrame()
        except Exception:
            pass

        try:
            import shutil
            docker_exe = shutil.which("docker")
            if not docker_exe:
                candidate = os.path.join(
                    os.environ.get("LOCALAPPDATA", ""),
                    "Programs", "DockerDesktop", "resources", "bin", "docker.exe",
                )
                if os.path.isfile(candidate):
                    docker_exe = candidate
            if docker_exe:
                res = subprocess.run(
                    [
                        docker_exe, "compose", "exec", "-T", "cassandra", "cqlsh", "-e",
                        "SELECT json category, window_start, window_end, total_events, completed_events, "
                        "returned_events, cancelled_events, completed_sales_usd, completed_profit_usd "
                        "FROM uas_ecommerce.streaming_category_per_minute;",
                    ],
                    cwd=BASE_DIR,
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                if res.returncode == 0:
                    records = []
                    for line in res.stdout.splitlines():
                        s = line.strip()
                        if s.startswith("{") and s.endswith("}"):
                            records.append(json.loads(s))
                    if records:
                        df_live = pd.DataFrame(records).sort_values(["window_start", "category"], ascending=[False, True])
                        return True, df_live
                    return True, pd.DataFrame()
        except Exception:
            pass
        return False, None

    ctrl1, ctrl2, ctrl3 = st.columns([2, 2, 1])
    auto_refresh = ctrl1.checkbox("Auto-refresh real-time", value=True)
    refresh_sec = ctrl2.selectbox("Interval polling (detik)", [3, 5, 10], index=1, disabled=not auto_refresh)
    ctrl3.button("Refresh Sekarang")

    def render_streaming_panel():
        checked_at = datetime.now().strftime("%H:%M:%S")
        live_connected, df_live = query_live_cassandra()
        stream_csv = sorted(glob.glob(os.path.join(JOBS_DIR, "out_streaming", "*.csv")))

        if live_connected and df_live is not None and not df_live.empty:
            st.success(
                f"STATUS LIVE CASSANDRA: TERHUBUNG (localhost:9042 -> uas_ecommerce.streaming_category_per_minute) "
                f"| Terakhir diperiksa: {checked_at}"
            )
            df_show = df_live
            source_label = "Live Cassandra Query"
        elif live_connected and df_live is not None and df_live.empty:
            st.info(
                f"STATUS LIVE CASSANDRA: TERHUBUNG, menunggu micro-batch pertama masuk ke tabel "
                f"`streaming_category_per_minute`... | Terakhir diperiksa: {checked_at}"
            )
            df_show = None
            source_label = "Live Cassandra Query (Menunggu Data)"
        elif stream_csv:
            st.warning(
                f"STATUS LIVE LAYANAN BONUS (KAFKA & CASSANDRA): STOPPED / OFFLINE (Mode Hemat RAM 6 Container Wajib) "
                f"| Terakhir diperiksa: {checked_at}. Tabel di bawah adalah **SNAPSHOT DATA HISTORIS TERSIMPAN** hasil eksekusi streaming sebelumnya."
            )
            df_show = pd.read_csv(stream_csv[0])
            source_label = f"Stored Historical Snapshot ({os.path.basename(stream_csv[0])})"
        else:
            st.info(
                f"STATUS LIVE LAYANAN BONUS: STOPPED / OFFLINE | Terakhir diperiksa: {checked_at}. "
                "Jalankan `scripts/run_bonus_streaming.ps1 -LiveDemo` saat profile bonus aktif untuk melihat aliran real-time."
            )
            df_show = None
            source_label = None

        if df_show is not None and not df_show.empty:
            c1, c2, c3, c4 = st.columns(4)
            c1.metric("Window Rows", f"{len(df_show):,}")
            c2.metric("Total Stream Events", f"{int(df_show['total_events'].sum()):,}")
            c3.metric("Completed Events", f"{int(df_show['completed_events'].sum()):,}")
            c4.metric("Completed Sales (Stream)", f"${df_show['completed_sales_usd'].sum():,.2f}")
            st.caption(f"Sumber Tampilan: {source_label} | Mode Replay Historis Terjadwal (Event-Time Watermark 5m, Tumbling Window 1m)")

            cat_sum = (
                df_show.groupby("category", as_index=False)[
                    ["total_events", "returned_events", "cancelled_events", "completed_sales_usd", "completed_profit_usd"]
                ]
                .sum()
                .sort_values("completed_sales_usd", ascending=False)
            )
            cat_sum["return_rate_pct"] = (cat_sum["returned_events"] / cat_sum["total_events"] * 100).round(2)
            cat_sum["cancellation_rate_pct"] = (cat_sum["cancelled_events"] / cat_sum["total_events"] * 100).round(2)
            alert_cats = cat_sum[cat_sum["return_rate_pct"] > float(row["overall_return_rate_pct"])]["category"].tolist()
            if alert_cats:
                st.caption(
                    f"Monitoring KPI Operasional — Kategori dengan return rate streaming di atas baseline "
                    f"{row['overall_return_rate_pct']:.2f}%: {', '.join(alert_cats)}."
                )

            df_win = df_show.copy()
            df_win["window_label"] = pd.to_datetime(df_win["window_start"], utc=True).dt.strftime("%H:%M")
            win_pivot = (
                df_win.pivot_table(index="window_label", columns="category", values="completed_sales_usd", aggfunc="sum")
                .sort_index()
            )

            col1, col2 = st.columns(2)
            with col1:
                st.markdown("**1. Completed Sales & Profit Streaming per Kategori (USD)**")
                st.bar_chart(cat_sum.set_index("category")[["completed_sales_usd", "completed_profit_usd"]])
            with col2:
                st.markdown("**2. Tren Completed Sales per Jendela 1 Menit (USD)**")
                st.line_chart(win_pivot)
                st.caption("Menampilkan jendela 00:00–00:10 UTC (jendela 00:10 berisi 1 event batas akhir pada kategori Clothing).")
            st.dataframe(df_show, use_container_width=True)

    if auto_refresh:
        st.fragment(run_every=refresh_sec)(render_streaming_panel)()
    else:
        render_streaming_panel()
