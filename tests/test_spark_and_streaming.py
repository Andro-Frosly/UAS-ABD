import csv
import io
import json
import os
import sys
import unittest
from datetime import datetime

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark.sql import SparkSession

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "jobs")))
import analisis_batch
import kafka_producer
import streaming


class TestKafkaProducerAndStreaming(unittest.TestCase):
    def test_kafka_producer_builds_valid_no_pii_event(self):
        sample_row = {
            "order_id": "ORD-XAJI0",
            "order_date": "2024-10-14 11:20:05.496679",
            "category": "Home",
            "country": "Netherlands",
            "order_status": "Completed",
            "total_price_usd": "325.38",
            "profit_usd": "93.24",
            "customer_name": "Drew Warren",
            "customer_id": "CUS-6DPBH",
        }
        ev = kafka_producer.build_event(sample_row, row_num=1, replay_base=datetime(2026, 1, 1, 0, 0, 0), step_ms=5)
        self.assertEqual(ev["event_id"], "0000001-ORD-XAJI0")
        self.assertEqual(ev["event_time"], "2026-01-01T00:00:00.005Z")
        self.assertEqual(ev["category"], "Home")
        self.assertEqual(ev["transaction_value"], 325.38)
        self.assertNotIn("customer_name", ev)
        self.assertNotIn("customer_id", ev)
        self.assertGreaterEqual(len(ev), 5)


class TestSparkLogic(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("UAS-UnitTests")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_clean_removes_pii_and_invalid_rows(self):
        schema = analisis_batch.build_ecommerce_schema()
        base = [None] * 62
        row_valid = list(base)
        row_valid[0] = "ORD-1"
        row_valid[1] = "2024-05-10 10:00:00"
        row_valid[2] = 2024
        row_valid[9] = "Completed"
        row_valid[11] = "CUS-1"
        row_valid[12] = "Alice"
        row_valid[16] = " Italy "
        row_valid[23] = " Electronics "
        row_valid[30] = 1
        row_valid[33] = 100.0
        row_valid[34] = 60.0
        row_valid[35] = 40.0

        row_other_customer = list(row_valid)
        row_other_customer[11] = "CUS-2"
        row_other_customer[12] = "Bob"

        row_invalid_price = list(row_valid)
        row_invalid_price[0] = "ORD-2"
        row_invalid_price[33] = -5.0

        df = self.spark.createDataFrame(
            [tuple(row_valid), tuple(row_valid), tuple(row_other_customer), tuple(row_invalid_price)],
            schema=schema,
        )
        cleaned = analisis_batch.clean_and_protect_data(df)
        rows = cleaned.collect()
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["category"], "Electronics")
        self.assertEqual(rows[0]["country"], "Italy")
        self.assertNotIn("customer_id", cleaned.columns)
        self.assertNotIn("customer_name", cleaned.columns)

    def test_streaming_parse_filters_invalid_json_events(self):
        valid_json = json.dumps({
            "event_id": "0000001-ORD-1",
            "event_time": "2026-01-01T00:00:05.000Z",
            "category": "Electronics",
            "country": "Italy",
            "order_status": "Completed",
            "transaction_value": 250.0,
            "profit_value": 100.0,
        })
        invalid_json = "{broken_json"
        negative_val = json.dumps({
            "event_id": "0000002-ORD-2",
            "event_time": "2026-01-01T00:00:10.000Z",
            "category": "Home",
            "country": "Spain",
            "order_status": "Completed",
            "transaction_value": -10.0,
            "profit_value": 5.0,
        })
        raw_df = self.spark.createDataFrame([(valid_json,), (invalid_json,), (negative_val,)], ["value"])
        valid_df = streaming.parse_and_validate_events(raw_df)
        self.assertEqual(valid_df.count(), 1)
        self.assertEqual(valid_df.collect()[0]["category"], "Electronics")


if __name__ == "__main__":
    unittest.main(verbosity=2)
