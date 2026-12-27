import unittest
import pandas as pd
from dashboard.utils import to_dataframe, duplicate_measurement_mask, monitoring_metrics, check_data_quality

def record(timestamp, sensor="CAP_001", latency=None):
    return dict(sensor_id=sensor, timestamp=timestamp, pm2_5=10, pm10=20,
                is_anomaly=False, latency_ms=latency)

class TestKAN23(unittest.TestCase):
    def test_mixed_dates(self):
        df = to_dataframe([record(t) for t in [
            "2026-12-27T13:10:02.123456", "2026-12-27T13:10:02",
            "2026-12-27T13:10:01"]])
        self.assertEqual(df.timestamp.notna().sum(), 3)
        self.assertEqual(check_data_quality(df)["missing_values"], 0)
        self.assertEqual(duplicate_measurement_mask(df).sum(), 0)
        self.assertEqual(str(df.timestamp.dt.tz), "UTC")

    def test_duplicates_and_invalid_keys(self):
        df = to_dataframe([record("2026-12-27T13:10:02"),
                           record("2026-12-27T14:10:02+01:00"),
                           record("2026-12-27T13:10:02", "CAP_002"),
                           record("invalid"), record("invalid"),
                           record("2026-12-27T13:10:02", None)])
        self.assertEqual(duplicate_measurement_mask(df).sum(), 1)
        self.assertEqual(df.timestamp.isna().sum(), 2)
        self.assertEqual(check_data_quality(df)["missing_values"], 3)

    def test_latency(self):
        df = to_dataframe([record("2026-12-27T13:10:02", latency=v)
                           for v in [10, 20, None, -1, float("inf")]])
        m = monitoring_metrics(df, "2026-12-27T13:10:03Z")
        self.assertEqual(m["mean_ms"], 15)
        self.assertEqual(m["p95_ms"], 19.5)
        self.assertEqual(m["coverage_pct"], 40)
        self.assertEqual(m["valid_count"], 2)

    def test_freshness(self):
        df = to_dataframe([record("2026-12-27T13:10:02")])
        self.assertEqual(monitoring_metrics(df, "2026-12-27T13:10:01Z")["freshness_state"], "future")
        self.assertEqual(monitoring_metrics(df, "2026-12-27T13:12:03Z")["freshness_state"], "stale")
        self.assertEqual(monitoring_metrics(df, "2026-12-27T13:12:02Z")["freshness_state"], "fresh")

    def test_empty_and_missing_latency(self):
        m = monitoring_metrics(to_dataframe([]))
        self.assertIsNone(m["coverage_pct"])
        self.assertIsNone(m["mean_ms"])
        self.assertIsNone(m["p95_ms"])
        m = monitoring_metrics(to_dataframe([record("2026-12-27T13:10:02")]))
        self.assertEqual(m["coverage_pct"], 0)
        self.assertIsNone(m["mean_ms"])
        self.assertIsNone(m["p95_ms"])

class TestCompletude(unittest.TestCase):
    def test_champs_et_mesures(self):
        a = record("2026-12-27T12:00:00Z")
        b = dict(record("2026-12-27T12:01:00Z"), is_anomaly=None)
        for rows, expected in [([], (None, None)), ([a], (100, 100)), ([a, b], (90, 50))]:
            q = check_data_quality(to_dataframe(rows))
            self.assertEqual((q["completeness"], q["complete_records_pct"]), expected)

if __name__ == "__main__":
    unittest.main()
