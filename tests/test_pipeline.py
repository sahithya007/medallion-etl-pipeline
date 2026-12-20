"""Unit tests for the silver cleaning and gold aggregation logic.

Run from the project root:
    python3 -m unittest discover -s tests -v
"""

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import silver
import gold
import data_quality

FIXTURE = [
    {"order_id": "1", "order_date": "2026-09-01", "customer": "CityMart",
     "product": "Wireless Mouse", "region": "North", "quantity": "2",
     "unit_price": "100.00"},
    {"order_id": "2", "order_date": "03/09/2026", "customer": "DigiWorld",
     "product": "USB-C Hub", "region": " south ", "quantity": "1",
     "unit_price": "200.00"},
    {"order_id": "1", "order_date": "2026-09-01", "customer": "CityMart",
     "product": "Wireless Mouse", "region": "North", "quantity": "2",
     "unit_price": "100.00"},  # duplicate order_id -> dropped
    {"order_id": "3", "order_date": "2026-13-40", "customer": "InstaBuy",
     "product": "Webcam HD", "region": "East", "quantity": "1",
     "unit_price": "50.00"},  # impossible date -> dropped
    {"order_id": "4", "order_date": "2026-09-05", "customer": "",
     "product": "Webcam HD", "region": "East", "quantity": "1",
     "unit_price": "50.00"},  # missing customer -> dropped
    {"order_id": "5", "order_date": "2026-09-06", "customer": "FreshKart",
     "product": "Wireless Mouse", "region": "North", "quantity": "-3",
     "unit_price": "100.00"},  # negative quantity -> dropped
    {"order_id": "6", "order_date": "2026-10-02", "customer": "HomeNeeds",
     "product": "Wireless Mouse", "region": "North", "quantity": "3",
     "unit_price": "100.00"},
]


class TestSilverCleaning(unittest.TestCase):
    def setUp(self):
        self.cleaned, self.stats = silver.clean_rows(FIXTURE)

    def test_only_valid_rows_survive(self):
        self.assertEqual(len(self.cleaned), 3)
        self.assertEqual([r["order_id"] for r in self.cleaned], ["1", "2", "6"])

    def test_drop_reasons_counted(self):
        self.assertEqual(self.stats["duplicates"], 1)
        self.assertEqual(self.stats["bad_date"], 1)
        self.assertEqual(self.stats["missing_field"], 1)
        self.assertEqual(self.stats["bad_numbers"], 1)

    def test_date_standardised_to_iso(self):
        row2 = next(r for r in self.cleaned if r["order_id"] == "2")
        self.assertEqual(row2["order_date"], "2026-09-03")

    def test_region_trimmed_and_titled(self):
        row2 = next(r for r in self.cleaned if r["order_id"] == "2")
        self.assertEqual(row2["region"], "South")

    def test_types_cast_and_total_computed(self):
        row1 = self.cleaned[0]
        self.assertIsInstance(row1["quantity"], int)
        self.assertIsInstance(row1["unit_price"], float)
        self.assertEqual(row1["total_amount"], 200.00)


class TestGoldAggregates(unittest.TestCase):
    def setUp(self):
        cleaned, _ = silver.clean_rows(FIXTURE)
        self.agg = gold.build_aggregates(cleaned)

    def test_revenue_by_region(self):
        by_region = {r[0]: r[2] for r in self.agg["gold_revenue_by_region"]}
        self.assertEqual(by_region["North"], 500.00)
        self.assertEqual(by_region["South"], 200.00)

    def test_revenue_by_month(self):
        by_month = {r[0]: r[2] for r in self.agg["gold_revenue_by_month"]}
        self.assertEqual(by_month["2026-09"], 400.00)
        self.assertEqual(by_month["2026-10"], 300.00)

    def test_top_products_sorted_by_revenue(self):
        top = self.agg["gold_top_products"]
        self.assertEqual(top[0][0], "Wireless Mouse")
        self.assertEqual(top[0][2], 500.00)


class TestDataQuality(unittest.TestCase):
    def test_clean_data_passes_all_checks(self):
        cleaned, _ = silver.clean_rows(FIXTURE)
        results = data_quality.run_checks(cleaned)
        self.assertTrue(all(r["status"] == "PASS" for r in results))

    def test_dirty_data_fails_checks(self):
        dirty = [{"order_id": "1", "order_date": "not-a-date", "customer": "",
                  "product": "X", "region": "Moon", "quantity": -1,
                  "unit_price": -5.0, "total_amount": -5.0},
                 {"order_id": "1", "order_date": "2026-09-01", "customer": "A",
                  "product": "X", "region": "North", "quantity": 1,
                  "unit_price": 5.0, "total_amount": 5.0}]
        results = {r["check"]: r["status"] for r in data_quality.run_checks(dirty)}
        self.assertIn("FAIL", results.values())


if __name__ == "__main__":
    unittest.main()
