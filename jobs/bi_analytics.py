"""Helper analitik lanjutan (Tingkatan 3 Prediktif & Tingkatan 4 Preskriptif).

Digunakan bersama oleh `grafik_visualisasi.ipynb` dan `dashboard/app.py`
untuk memperkaya Q3 (peramalan penjualan bulanan) dan Q4 (optimasi alokasi
intervensi retur/pembatalan) tanpa mengubah 8 output Parquet/CSV inti.
"""

from __future__ import annotations

import calendar
import numpy as np
import pandas as pd


def _next_year_months(last_full_ym: str, horizon: int) -> list[tuple[str, int]]:
    year, month = map(int, last_full_ym.split("-"))
    out: list[tuple[str, int]] = []
    for _ in range(horizon):
        month += 1
        if month > 12:
            month = 1
            year += 1
        days = calendar.monthrange(year, month)[1]
        out.append((f"{year:04d}-{month:02d}", days))
    return out


def forecast_monthly_sales(
    df_trend: pd.DataFrame,
    horizon: int = 3,
    holdout_months: int = 3,
) -> dict[str, object]:
    """Meramal penjualan penuh ke depan dengan regresi tren *daily run rate* terkalibrasi hari kalender."""
    full = (
        df_trend[~df_trend["is_partial_month"].astype(bool)]
        .sort_values("year_month")
        .reset_index(drop=True)
        .copy()
    )
    if len(full) < holdout_months + 2:
        raise ValueError("Minimal dibutuhkan holdout_months + 2 bulan penuh untuk backtest dan peramalan.")

    full["t"] = np.arange(len(full), dtype=float)
    full["daily_rate_usd"] = full["completed_sales_usd"].astype(float) / full["active_days"].astype(float)

    train = full.iloc[:-holdout_months]
    test = full.iloc[-holdout_months:].copy()
    slope_bt, intercept_bt = np.polyfit(train["t"], train["daily_rate_usd"], 1)
    test["predicted_sales_usd"] = (slope_bt * test["t"] + intercept_bt) * test["days_in_month"].astype(float)
    test["abs_error_usd"] = (test["completed_sales_usd"] - test["predicted_sales_usd"]).abs()
    test["pct_error"] = test["abs_error_usd"] / test["completed_sales_usd"] * 100.0

    slope, intercept = np.polyfit(full["t"], full["daily_rate_usd"], 1)
    future_periods = _next_year_months(str(full["year_month"].iloc[-1]), horizon)
    future_rows = []
    start_t = float(len(full))
    for i, (ym, days) in enumerate(future_periods):
        daily_hat = float(slope * (start_t + i) + intercept)
        future_rows.append(
            {
                "year_month": ym,
                "days_in_month": days,
                "predicted_daily_rate_usd": round(daily_hat, 2),
                "forecast_sales_usd": round(daily_hat * days, 2),
            }
        )

    return {
        "backtest_df": test[["year_month", "days_in_month", "completed_sales_usd", "predicted_sales_usd", "pct_error"]],
        "forecast_df": pd.DataFrame(future_rows),
        "mape_pct": float(test["pct_error"].mean()),
        "mae_usd": float(test["abs_error_usd"].mean()),
        "daily_slope_usd": float(slope),
        "daily_intercept_usd": float(intercept),
    }


def optimize_intervention_allocation(
    df_ret_cat: pd.DataFrame,
    total_capacity: int = 15000,
    max_reduction_pct: float = 30.0,
) -> dict[str, object]:
    """Menentukan alokasi optimal kuota penanganan retur+batal untuk memaksimalkan pemulihan profit."""
    if total_capacity < 0 or not (0.0 < max_reduction_pct <= 100.0):
        raise ValueError("total_capacity harus >= 0 dan max_reduction_pct pada rentang (0, 100].")

    df = df_ret_cat.copy()
    df["failed_cases"] = df["returned_records"].astype(int) + df["cancelled_records"].astype(int)
    non_completed = (df["total_eligible_records"].astype(int) - df["completed_records"].astype(int)).clip(lower=1)
    df["profit_per_case_usd"] = df["non_completed_profit_value_usd"].astype(float) / non_completed
    df["max_target_cases"] = (df["failed_cases"] * (max_reduction_pct / 100.0)).round().astype(int)
    df = df.sort_values("profit_per_case_usd", ascending=False).reset_index(drop=True)

    remaining = int(total_capacity)
    optimal_alloc: list[int] = []
    for _, r in df.iterrows():
        take = min(remaining, int(r["max_target_cases"]))
        optimal_alloc.append(take)
        remaining -= take

    df["recommended_cases"] = optimal_alloc
    effective_total = int(df["recommended_cases"].sum())
    df["reduction_pct_of_failed"] = (df["recommended_cases"] / df["failed_cases"].clip(lower=1) * 100.0).round(2)
    df["expected_profit_saved_usd"] = (df["recommended_cases"] * df["profit_per_case_usd"]).round(2)

    total_failed = int(df["failed_cases"].sum())
    share = (effective_total / total_failed) if total_failed > 0 else 0.0
    df["uniform_cases"] = (df["failed_cases"] * share).round().astype(int)
    df["uniform_profit_saved_usd"] = (df["uniform_cases"] * df["profit_per_case_usd"]).round(2)

    df["priority_rank"] = np.arange(1, len(df) + 1)
    df["priority_tier"] = np.where(
        df["recommended_cases"] >= df["max_target_cases"],
        "Prioritas Utama (Penuh)",
        np.where(df["recommended_cases"] > 0, "Prioritas Sekunder (Sisa Kuota)", "Dipantau Rutin"),
    )

    opt_total = float(df["expected_profit_saved_usd"].sum())
    uni_total = float(df["uniform_profit_saved_usd"].sum())
    uplift_usd = opt_total - uni_total
    uplift_pct = (uplift_usd / uni_total * 100.0) if uni_total > 0 else 0.0

    return {
        "allocation_df": df[
            [
                "priority_rank",
                "category",
                "failed_cases",
                "profit_per_case_usd",
                "recommended_cases",
                "reduction_pct_of_failed",
                "expected_profit_saved_usd",
                "uniform_cases",
                "uniform_profit_saved_usd",
                "priority_tier",
            ]
        ],
        "total_capacity_used": effective_total,
        "optimal_profit_saved_usd": opt_total,
        "uniform_profit_saved_usd": uni_total,
        "uplift_usd": uplift_usd,
        "uplift_pct": uplift_pct,
    }
