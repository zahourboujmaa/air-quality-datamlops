from datetime import datetime, timedelta, timezone
import unittest
from kan24_metrics import aligned_predictions, hour_features, drift_stats, dag_stats, FEATURES
T = datetime(2026,12,27,12,tzinfo=timezone.utc)
H = timedelta(hours=1)

class TestKAN24(unittest.TestCase):
    def test_alignment(self):
        def p(offset, value, version="3", target=T, late=False):
            event=T+timedelta(minutes=offset)
            return dict(sensor_id="CAP_001",timestamp=event.isoformat(),
                        processing_time=(T+H if late else event+timedelta(seconds=1)).isoformat(),
                        timestamp_h1=target.isoformat(),predicted_pm25_h1=value,
                        model_name="pm25-h1",model_version=version)
        rows, n=aligned_predictions([p(10,12),p(1,8),p(11,100,late=True),
                                      p(2,9,"4"),p(3,7,target=T+H)],
                                      {("CAP_001",T):(10,20,15)},T,T+H)
        self.assertEqual(n,2)
        self.assertEqual([r["absolute_error"] for r in rows],[2,1])
        self.assertEqual(rows[0]["observations"],15)
    def test_cloture_traitement(self):
        p = dict(sensor_id="A", timestamp=T, timestamp_h1=T, model_name="m",
                 model_version="1", predicted_pm25_h1=7)
        dernier = T + H - timedelta(microseconds=1)
        for instant, attendu in [(T-H, 0), (dernier, 1), (T+H, 0)]:
            lignes, n = aligned_predictions([dict(p, processing_time=instant)],
                                            {("A", T): (9, 10, 1)}, T, T+H)
            self.assertEqual((n, len(lignes)), (attendu, attendu))
            if n:
                self.assertEqual(lignes[0]["processed_at"], instant.isoformat())
                self.assertNotIn("issued_at", lignes[0])

    def test_features_gap(self):
        rows=hour_features({("A",T):(10,20,1),("A",T-H):(8,17,1),
                            ("B",T):(9,19,1)},T,T+H)
        self.assertEqual(len(rows),1)
        self.assertEqual(rows[0]["pm2_5_diff1"],2)
    def test_drift(self):
        ref=[dict.fromkeys(FEATURES,i) for i in range(10)]
        cur=[dict.fromkeys(FEATURES,i+10) for i in range(10)]
        self.assertGreater(drift_stats(cur,ref)[0]["score"],1)
        self.assertIsNone(drift_stats(cur,[])[0]["score"])
    def test_airflow(self):
        s=T.isoformat(); e=(T+timedelta(seconds=10)).isoformat()
        out=dag_stats([dict(start_date=s,end_date=e,state="success"),
                       dict(start_date=s,end_date=e,state="failed"),
                       dict(start_date=s,state="running")],T,T+H)
        self.assertEqual(out["success_rate"],50)
        self.assertEqual(out["mean_duration_s"],10)
        self.assertIsNone(dag_stats([],T,T+H)["success_rate"])
if __name__=="__main__":
    unittest.main()
