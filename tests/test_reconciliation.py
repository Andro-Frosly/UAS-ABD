import csv
import glob
import os
import unittest
from collections import defaultdict

import pandas as pd

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
RAW_CSV = os.path.join(BASE_DIR, "data", "ecommerce_dataset_+1m.csv")
JOBS_DIR = os.path.join(BASE_DIR, "jobs")


def load_csv(folder):
    files = sorted(glob.glob(os.path.join(JOBS_DIR, folder, "*.csv")))
    assert files, f"Tidak ada CSV di {folder}"
    return pd.read_csv(files[0])


class TestSparkReconciliation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cat_completed_profit = defaultdict(float)
        cls.cat_completed_sales = defaultdict(float)
        cls.cat_completed_cnt = defaultdict(int)
        cls.country_completed_sales = defaultdict(float)
        cls.country_all_cnt = defaultdict(int)
        cls.status_cnt = defaultdict(int)
        cls.status_sales = defaultdict(float)
        cls.month_completed_sales = defaultdict(float)

        with open(RAW_CSV, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                st = row["order_status"]
                cat = row["category"]
                cnt = row["country"]
                ym = row["order_date"][:7]
                tp = float(row["total_price_usd"])
                pr = float(row["profit_usd"])

                cls.status_cnt[st] += 1
                cls.status_sales[st] += tp
                cls.country_all_cnt[cnt] += 1

                if st == "Completed":
                    cls.cat_completed_profit[cat] += pr
                    cls.cat_completed_sales[cat] += tp
                    cls.cat_completed_cnt[cat] += 1
                    cls.country_completed_sales[cnt] += tp
                    cls.month_completed_sales[ym] += tp

    def test_executive_summary_reconciles(self):
        df = load_csv("out_ringkasan_eksekutif")
        row = df.iloc[0]
        self.assertEqual(int(row["total_valid_records"]), sum(self.status_cnt.values()))
        self.assertEqual(int(row["completed_transactions"]), self.status_cnt["Completed"])
        self.assertAlmostEqual(float(row["completed_sales_usd"]), sum(self.cat_completed_sales.values()), delta=0.05)
        self.assertAlmostEqual(float(row["completed_profit_usd"]), sum(self.cat_completed_profit.values()), delta=0.05)
        self.assertAlmostEqual(float(row["all_valid_sales_usd"]), sum(self.status_sales.values()), delta=0.05)

    def test_category_profitability_reconciles(self):
        df = load_csv("out_kategori")
        self.assertEqual(len(df), 5)
        for _, r in df.iterrows():
            c = r["category"]
            self.assertEqual(int(r["completed_transaction_count"]), self.cat_completed_cnt[c])
            self.assertAlmostEqual(float(r["completed_sales_usd"]), self.cat_completed_sales[c], delta=0.05)
            self.assertAlmostEqual(float(r["reported_profit_usd"]), self.cat_completed_profit[c], delta=0.05)

    def test_country_performance_reconciles(self):
        df = load_csv("out_negara")
        self.assertEqual(len(df), 10)
        for _, r in df.iterrows():
            c = r["country"]
            self.assertEqual(int(r["total_valid_records"]), self.country_all_cnt[c])
            self.assertAlmostEqual(float(r["completed_sales_usd"]), self.country_completed_sales[c], delta=0.05)

    def test_monthly_trend_reconciles_and_flags_partial(self):
        df = load_csv("out_tren")
        self.assertEqual(len(df), 25)
        for _, r in df.iterrows():
            ym = r["year_month"]
            self.assertAlmostEqual(float(r["completed_sales_usd"]), self.month_completed_sales[ym], delta=0.05)
            if ym in ("2024-02", "2026-02"):
                self.assertTrue(bool(r["is_partial_month"]))
                self.assertTrue(pd.isna(r["mom_sales_growth_pct"]))
            else:
                self.assertFalse(bool(r["is_partial_month"]))


if __name__ == "__main__":
    unittest.main(verbosity=2)
