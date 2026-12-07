import sys
from datetime import datetime
from pathlib import Path
import unittest

ROOT_DIR = Path(__file__).resolve().parents[1]
DAGS_DIR = ROOT_DIR / "airflow" / "dags"
if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))

from air_quality_daily_aggregation import aggregate_rows


class TestAirQualityAggregation(unittest.TestCase):
    def test_aggregate_rows_multiple_sensors_and_anomalies(self):
        rows = [
            {"timestamp": datetime(2026, 12, 1, 8, 0), "sensor_id": "S1", "pm2_5": 12.0, "pm10": 24.0, "is_anomaly": False},
            {"timestamp": datetime(2026, 12, 1, 14, 0), "sensor_id": "S1", "pm2_5": 18.0, "pm10": 36.0, "is_anomaly": True},
            {"timestamp": datetime(2026, 12, 1, 9, 0), "sensor_id": "S2", "pm2_5": 10.0, "pm10": 20.0, "is_anomaly": False},
        ]
        result = aggregate_rows(rows)
        self.assertEqual(len(result), 2)
        self.assertAlmostEqual(result[0]["avg_pm2_5"], 15.0)
        self.assertAlmostEqual(result[0]["avg_pm10"], 30.0)
        self.assertEqual(result[0]["anomaly_count"], 1)
        self.assertEqual(result[0]["source_rows"], 2)
        self.assertAlmostEqual(result[1]["avg_pm2_5"], 10.0)
        self.assertAlmostEqual(result[1]["avg_pm10"], 20.0)
        self.assertEqual(result[1]["anomaly_count"], 0)
        self.assertEqual(result[1]["source_rows"], 1)

    def test_aggregate_rows_empty_input(self):
        self.assertEqual(aggregate_rows([]), [])


if __name__ == "__main__":
    unittest.main()
