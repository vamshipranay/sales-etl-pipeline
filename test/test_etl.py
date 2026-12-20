import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))
from etl import clean_sales, run  # noqa: E402


class EtlTests(unittest.TestCase):
    def test_cleaning_validation_and_deduplication(self):
        raw = pd.DataFrame([
            ["1", "2026-01-01", " ontario ", "Mouse", "2", "$10.00", "10", "Consumer", "completed"],
            ["1", "2026-01-01", "Ontario", "Mouse", "2", "10.00", "10", "Consumer", "Completed"],
            ["2", "bad-date", "Quebec", "Hub", "1", "20", "0", "Business", "Completed"],
            ["3", "2026-01-02", "Alberta", "Hub", "-1", "20", "0", "Business", "Completed"],
        ], columns=["order_id", "order_date", "region", "product", "quantity",
                    "unit_price", "discount_pct", "customer_segment", "status"])
        clean, rejected = clean_sales(raw)
        self.assertEqual(len(clean), 1)
        self.assertEqual(clean.iloc[0]["region"], "Ontario")
        self.assertEqual(clean.iloc[0]["net_revenue"], 18.0)
        self.assertEqual(len(rejected), 3)
        self.assertTrue(rejected["rejection_reason"].str.contains("duplicate").any())

    def test_pipeline_writes_database_and_outputs(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            clean, rejected = run(
                PROJECT_ROOT / "data" / "raw_sales.csv",
                tmp_path / "sales.db",
                tmp_path / "output",
            )
            self.assertGreater(len(clean), 20)
            self.assertGreaterEqual(len(rejected), 4)
            with sqlite3.connect(tmp_path / "sales.db") as conn:
                count = conn.execute("SELECT COUNT(*) FROM clean_sales").fetchone()[0]
            self.assertEqual(count, len(clean))
            self.assertTrue((tmp_path / "output" / "report.md").exists())
            self.assertTrue((tmp_path / "output" / "summary_by_region.csv").exists())


if __name__ == "__main__":
    unittest.main()
