import unittest
import pandas as pd
import kan15
from kan16 import VARIABLES, H, heure, predicteur
from unittest.mock import Mock
from sklearn.linear_model import LinearRegression
from mlflow_app.prepare_dataset import prepare_features
from mlflow_app.train import split_dataset


class Integration(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lignes = [(r[0], r[1], r[4], r[5]) for r in kan15.generate()]
        mesures = pd.DataFrame(cls.lignes, columns=["sensor_id", "timestamp", "pm2_5", "pm10"])
        cls.d = prepare_features(mesures, heure("2026-12-08T00:00:00Z"))

    def test_frontieres(self):
        a, b, c = split_dataset(self.d)
        self.assertEqual((len(a), len(b), len(c)), (294, 96, 102))
        self.assertLess(a.timestamp_h1.max(), b.timestamp.min())
        self.assertLess(b.timestamp_h1.max(), c.timestamp.min())
        self.assertTrue((self.d.timestamp_h1 == self.d.timestamp + H).all())

    def test_modele(self):
        a, _, c = split_dataset(self.d)
        modele = LinearRegression().fit(a[VARIABLES], a.pm2_5_h1)
        premier = c.iloc[0]
        cur = Mock()
        cur.fetchall.return_value = [r for r in self.lignes if r[0] == premier.sensor_id]
        obtenu = predicteur(modele)(cur, premier.sensor_id, premier.timestamp_h1)
        self.assertAlmostEqual(obtenu, modele.predict(c.iloc[:1][VARIABLES])[0])
