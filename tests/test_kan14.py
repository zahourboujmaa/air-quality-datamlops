import json
import unittest
from spark.stream_kan14 import normalize, process


def sample(**changes):
    event = dict(sensor_id="CAP_001", timestamp="2026-12-26T13:00:00+01:00",
                 location=dict(lat=30.4278, lon=-9.5981),
                 measurements=dict(pm2_5=18, pm10=35))
    event.update(changes)
    return json.dumps(event).encode()


class Contract(unittest.TestCase):
    def test_utc(self):
        self.assertEqual(normalize(sample())["timestamp"], "2026-12-26T12:00:00+00:00")

    def test_optional(self):
        self.assertIsNone(normalize(sample())["measurements"]["humidity"])

    def test_invalid(self):
        for raw in [None, b"not json", b"[]", b"{}", b"\xff", sample(sensor_id="X"),
                    sample(timestamp="2026-12-26T13:00:00"), sample(location=None)]:
            with self.subTest(raw=raw):
                self.assertEqual(process(None, None, raw), "invalid")

    def test_numbers(self):
        for v in [None, True, "8", -1, float("inf"), float("nan")]:
            with self.assertRaises(ValueError):
                normalize(sample(measurements=dict(pm2_5=v,pm10=10)))

    def test_missing(self):
        with self.assertRaises(ValueError):
            normalize(sample(measurements=dict(pm10=2)))

    def test_spikes(self):
        for a,b,flag in [(75,150,False),(75.1,10,True),(1,151,True),(0,0,False)]:
            self.assertEqual(normalize(sample(measurements=dict(pm2_5=a,pm10=b)))["is_anomaly"],flag)

    def test_humidity(self):
        with self.assertRaises(ValueError):
            normalize(sample(measurements=dict(pm2_5=1,pm10=3,humidity=101)))

class Recovery(unittest.TestCase):
    def test_replay(self):
        from unittest.mock import MagicMock
        db, pub = MagicMock(), MagicMock()
        fetch = db.cursor.return_value.__enter__.return_value.fetchone
        v = (30.4278,-9.5981,18,35,None,None,None,None)
        item = (normalize(sample()),)
        fetch.side_effect = [("CAP_001",),item, None,v,item, None,v,None, None,(1,)*8]
        pub.send.return_value.get.side_effect = [TimeoutError(),None]
        with self.assertRaises(TimeoutError):
            process(db,pub,sample())
        self.assertEqual(process(db,pub,sample()),"ok")
        self.assertEqual(process(db,pub,sample()),"duplicate")
        self.assertEqual(process(db,pub,sample()),"conflict")
        self.assertEqual(pub.send.call_count,2)
