import json
import os
import sys
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "jobs")))


class TestDataQualityReport(unittest.TestCase):
    REPORT_PATH = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "docs", "data_quality_report.json")
    )

    @classmethod
    def setUpClass(cls):
        with open(cls.REPORT_PATH, "r", encoding="utf-8") as f:
            cls.report = json.load(f)

    def test_volume_and_schema(self):
        vol = self.report["volume"]
        self.assertGreaterEqual(vol["raw_row_count"], 1_000_000)
        self.assertEqual(vol["raw_row_count"], 1_000_123)
        self.assertEqual(vol["column_count"], 62)
        self.assertEqual(vol["malformed_rows"], 0)
        self.assertTrue(vol["meets_1m_rows_requirement"])

    def test_duplicates_and_grain_preserved(self):
        dup = self.report["duplicates_and_grain"]
        self.assertEqual(dup["full_row_duplicates"], 0)
        self.assertEqual(dup["distinct_order_ids"], 991_930)
        self.assertEqual(dup["repeated_order_ids_count"], 8_140)
        self.assertEqual(dup["excess_rows_from_repeated_order_ids"], 8_193)

    def test_financial_integrity(self):
        fin = self.report["financial_integrity"]
        self.assertEqual(fin["non_positive_total_price_rows"], 0)
        self.assertEqual(fin["negative_profit_rows"], 0)
        self.assertEqual(fin["price_formula_mismatches"], 0)
        self.assertEqual(fin["profit_formula_mismatches"], 0)

    def test_order_status_sums_to_total(self):
        statuses = self.report["distributions"]["order_status"]
        self.assertEqual(sum(statuses.values()), 1_000_123)
        self.assertEqual(statuses["Completed"], 700_232)

    def test_partial_months_detected(self):
        pm = self.report["date_coverage"]["partial_months"]
        self.assertIn("2024-02", pm)
        self.assertIn("2026-02", pm)
        self.assertEqual(pm["2026-02"]["active_days"], 2)

    def test_pii_assessment(self):
        pii = self.report["pii_assessment"]
        self.assertFalse(pii["free_text_contains_pii"])
        self.assertIn("customer_name", pii["direct_customer_identifiers_removed_in_clean"])
        self.assertIn("customer_id", pii["direct_customer_identifiers_removed_in_clean"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
