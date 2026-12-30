import unittest
from datetime import datetime, timezone
from unittest.mock import Mock, patch
from kan16 import H, VARIABLES
from kan22 import Service, Indisponible
from kan24_metrics import aligned_predictions
from strict_h1 import NAME, CONTRACT, train


class StrictH1(unittest.TestCase):
    def setUp(self):
        self.t = datetime(2026,12,31,23,tzinfo=timezone.utc)
        self.rows = [("A", self.t-i*H, 10+i, 20+i) for i in (1,2)]
        self.reg = Mock(nom=NAME)
        self.reg.version.return_value = "1"
        self.model = self.reg.charger.return_value
        self.model.hour_contract_ = CONTRACT
        self.model.feature_names_in_ = VARIABLES
        self.model.predict.return_value = [11.]
        self.s = Service(self.reg)

    @patch("kan22.datetime")
    def test_clock_and_features(self, clock):
        clock.now.return_value = self.t+H/2
        r = self.s.prevoir(self.rows+[("A",self.t,900,900)], "A", self.t)
        self.assertEqual(self.model.predict.call_args.args[0].pm2_5.iloc[0],11.)
        self.assertEqual(r["timestamp_h1"],"2027-01-01T00:00:00+00:00")
        clock.now.return_value = self.t+H
        with self.assertRaises(Indisponible):
            self.s.prevoir(self.rows,"A",self.t)

    def test_contract(self):
        self.model.hour_contract_ = None
        with self.assertRaises(Indisponible):
            self.s.prevoir(self.rows,"A",self.t)

    def test_monitoring(self):
        t = self.t
        p = dict(timestamp=t, timestamp_h1=t+H, sensor_id="A", model_version="1",
                 model_name=NAME, forecast_contract=CONTRACT, predicted_pm25_h1=11)
        for issued, processed, count in [(t,t+H/2,1),(t,t+H,0),(t+H,t+H,0),(t-H,t,0)]:
            pairs,n=aligned_predictions([dict(p, issued_at=issued, processing_time=processed)],
                                        {("A",t+H):(10,20,3)},t,t+2*H)
            self.assertEqual((n,len(pairs)),(count,count))

    def test_temporal_split(self):
        model,scores,test=train()
        self.assertTrue((test.target == test.cutoff+H).all())
        self.assertTrue((test.source == test.cutoff-H).all())
        self.assertEqual(len(test),99)
        self.assertLess(scores["mae_validation"],scores["mae_validation_persistance"])
