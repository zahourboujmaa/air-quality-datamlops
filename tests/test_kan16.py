import unittest
from unittest.mock import Mock
from kan16 import H, VARIABLES, entrainement, heure, inference, predicteur

T = heure("2026-12-07T00:00:00Z")
L = [("A", T-H, 12, 15), ("A", T, 8, 18), ("A", "2026-12-07T01:30:00+01:00", 10, 20),
     ("A", T+H, 90, 100), ("B", T, 500, 900)]


class TestHoraires(unittest.TestCase):
    def test_minuit_utc_et_ordre(self):
        x = inference(L, "A", T+H)
        self.assertEqual(list(x), ["pm2_5", "pm10", "pm2_5_lag1", "pm10_lag1",
                                   "pm2_5_diff1", "pm10_diff1", "hour", "dayofweek"])
        self.assertEqual(x.iloc[0].tolist(), [9, 19, 12, 15, -3, 4, 0, 0])

    def test_trou(self):
        lignes = [L[0], L[3]]
        self.assertIsNone(inference(lignes, "A", T+2*H))
        self.assertTrue(entrainement(lignes, T+2*H).empty)

    def test_heure_ouverte(self):
        self.assertTrue(entrainement(L, T+1.99*H).empty)
        self.assertIsNone(inference(L, "A", T+0.5*H))

    def test_parite(self):
        d = entrainement(reversed(L), T+2*H)
        self.assertEqual(d.pm2_5_h1.tolist(), [90])
        self.assertTrue(d[VARIABLES].equals(inference(L, "A", T+1.5*H)))

    def test_capteur_isole(self):
        self.assertIsNone(inference(L, "B", T+H))

    def test_valeurs_invalides(self):
        for v in (None, float("nan"), float("inf"), -2):
            self.assertIsNone(inference([L[0], ("A", T, v, 7)], "A", T+H))

    def test_modele_ancien(self):
        with self.assertRaises(ValueError):
            predicteur(Mock(feature_names_in_=VARIABLES[:4]))

    def test_adaptateur(self):
        m = Mock(feature_names_in_=VARIABLES)
        m.predict.return_value = [21.]
        c = Mock()
        c.fetchall.return_value = L[:3]
        self.assertEqual(predicteur(m)(c, "A", T+1.5*H), 21.)
        self.assertEqual(c.execute.call_args.args[1], ("A", (T-H).replace(tzinfo=None),
                                                        (T+H).replace(tzinfo=None)))
