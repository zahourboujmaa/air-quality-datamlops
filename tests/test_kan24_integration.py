"""Controlled responses: no real PostgreSQL, MLflow or Airflow traffic."""
import os
import sys
import types
import unittest
from datetime import datetime, timezone, timedelta
from unittest.mock import Mock, patch
from fastapi import FastAPI
from fastapi.testclient import TestClient
from api.monitoring_kan24 import router
from kan24_metrics import aligned_predictions, dag_stats, fetch_dag_runs

T = datetime(2026, 12, 27, 12, tzinfo=timezone.utc)
H = timedelta(hours=1)

class TestRoutes(unittest.TestCase):
    def setUp(self):
        app = FastAPI()
        app.include_router(router)
        self.client = TestClient(app)

    def test_overlap(self):
        response = self.client.get("/monitoring/kan24?days=3&reference_lag=1")
        self.assertEqual(response.status_code,400)

    def test_database_down(self):
        api_main=types.ModuleType("api.main")
        api_main.get_db_connection=Mock(side_effect=RuntimeError("secret connection"))
        with patch.dict(sys.modules, {"api.main":api_main}):
            response=self.client.get("/monitoring/kan24")
        self.assertEqual(response.status_code,503)
        self.assertNotIn("secret connection",response.text)

    def test_model_disabled_and_alias_missing(self):
        with patch.dict(os.environ, {"KAN22_ACTIF":"0"}):
            self.assertFalse(self.client.get("/monitoring/kan24/model").json()["available"])
        fake=types.ModuleType("mlflow.tracking")
        fake.MlflowClient=Mock()
        fake.MlflowClient.return_value.get_model_version_by_alias.side_effect=LookupError
        with patch.dict(sys.modules, {"mlflow.tracking":fake}), patch.dict(os.environ, {
                "KAN22_ACTIF":"1","KAN22_URI":"http://test.invalid","KAN22_MODELE":"pm25-h1"}):
            response=self.client.get("/monitoring/kan24/model")
        self.assertEqual(response.status_code,200)
        self.assertFalse(response.json()["available"])

class TestData(unittest.TestCase):
    def test_missing_observation_and_version_change(self):
        def forecast(sensor, version, value):
            return dict(sensor_id=sensor, model_name="pm25-h1", model_version=version,
                        timestamp=T.isoformat(), processing_time=(T+timedelta(seconds=1)).isoformat(),
                        timestamp_h1=T.isoformat(), predicted_pm25_h1=value)
        rows,n=aligned_predictions([forecast("A","1",12),forecast("A","2",18),forecast("B","1",10)],
                                   {("A",T):(10,20,5)},T,T+H)
        self.assertEqual(n,3)
        self.assertEqual([r["model_version"] for r in rows],["1","2"])
        self.assertEqual([r["absolute_error"] for r in rows],[2,8])

    def test_pagination(self):
        first=Mock(); first.json.return_value={"dag_runs":[{"dag_run_id":"a"}],"total_entries":2}
        second=Mock(); second.json.return_value={"dag_runs":[{"dag_run_id":"b"}],"total_entries":2}
        get=Mock(side_effect=[first,second])
        rows=fetch_dag_runs(get,"http://test.invalid",T,T+H,limit=1)
        self.assertEqual([r["dag_run_id"] for r in rows],["a","b"])
        self.assertEqual([c.kwargs["params"]["offset"] for c in get.call_args_list],[0,1])

    def test_airflow_unavailable_and_no_finished(self):
        get=Mock(side_effect=RuntimeError("unavailable"))
        with self.assertRaises(RuntimeError): fetch_dag_runs(get,"http://test.invalid",T,T+H)
        stats=dag_stats([dict(start_date=T.isoformat(),state="running")],T,T+H)
        self.assertIsNone(stats["success_rate"])
        self.assertIsNone(stats["mean_duration_s"])

if __name__ == "__main__":
    unittest.main()
