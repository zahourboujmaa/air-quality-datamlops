"""Tests du contrat JSON commun aux capteurs, au traitement et à la visualisation."""
import unittest
from verifier_kan13 import exemple, encoder, flux
from dashboard.utils import PM25_THRESHOLD, PM10_THRESHOLD


class Contrat(unittest.TestCase):
    def test_exemple(self):
        m = exemple()
        r = flux.normalize(encoder(m))
        for k in m:
            self.assertEqual(r[k], m[k])
        self.assertFalse(r["is_anomaly"])

    def test_utc(self):
        m = exemple()
        m["timestamp"] = "2026-12-26T13:00:00+01:00"
        self.assertEqual(flux.normalize(encoder(m))["timestamp"], exemple()["timestamp"])

    def test_identite(self):
        for k, v in [("sensor_id", "CAP_999"), ("timestamp", "2026-12-26T12:00:00")]:
            with self.subTest(k=k), self.assertRaises(ValueError):
                flux.normalize(encoder(dict(exemple(), **{k: v})))

    def test_limites(self):
        for k, v in [("lat", 91), ("lon", -181), ("humidity", 101), ("humidity", 2.5),
                     ("pm2_5", True), ("pm10", -1), ("no2", -5), ("o3", "12")]:
            m = exemple()
            m["location" if k in ("lat", "lon") else "measurements"][k] = v
            with self.subTest(k=k, v=v), self.assertRaises(ValueError):
                flux.normalize(encoder(m))

    def test_particules_obligatoires(self):
        for k in ("pm2_5", "pm10"):
            m = exemple()
            del m["measurements"][k]
            with self.subTest(k=k), self.assertRaises(ValueError):
                flux.normalize(encoder(m))

    def test_secondaires(self):
        m = exemple()
        m["measurements"] = dict(pm2_5=0, pm10=0, temperature=-2)
        r = flux.normalize(encoder(m))["measurements"]
        self.assertEqual(r["temperature"], -2)
        for k in ("no2", "o3", "humidity"):
            self.assertIsNone(r[k])

    def test_seuils(self):
        self.assertEqual((PM25_THRESHOLD, PM10_THRESHOLD), (75, 150))
        for a, b, attendu in [(75, 150, False), (75.1, 110, True), (20, 151, True)]:
            m = exemple()
            m["measurements"].update(pm2_5=a, pm10=b)
            self.assertEqual(flux.normalize(encoder(m))["is_anomaly"], attendu)
