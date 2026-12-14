import glob
import os
import sys
import unittest
import pandas as pd

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT_DIR, "jobs"))
from bi_analytics import forecast_monthly_sales, optimize_intervention_allocation


class TestBIAnalytics(unittest.TestCase):
    def test_forecast_monthly_sales_backtest_and_horizon(self):
        path = sorted(glob.glob(os.path.join(ROOT_DIR, "jobs", "out_tren", "*.csv")))[0]
        df_trn = pd.read_csv(path)
        res = forecast_monthly_sales(df_trn, horizon=3, holdout_months=3)

        self.assertEqual(len(res["forecast_df"]), 3)
        self.assertEqual(res["forecast_df"]["year_month"].tolist(), ["2026-02", "2026-03", "2026-04"])
        self.assertLess(res["mape_pct"], 5.0)
        self.assertTrue((res["forecast_df"]["forecast_sales_usd"] > 9_000_000).all())

    def test_optimize_intervention_allocation_beats_uniform_baseline(self):
        path = sorted(glob.glob(os.path.join(ROOT_DIR, "jobs", "out_retur_kategori", "*.csv")))[0]
        df_ret = pd.read_csv(path)
        res = optimize_intervention_allocation(df_ret, total_capacity=15000, max_reduction_pct=30.0)

        alloc = res["allocation_df"]
        self.assertEqual(res["total_capacity_used"], 15000)
        self.assertEqual(alloc.iloc[0]["category"], "Electronics")
        self.assertGreater(res["optimal_profit_saved_usd"], res["uniform_profit_saved_usd"])
        self.assertGreater(res["uplift_pct"], 25.0)


if __name__ == "__main__":
    unittest.main()
