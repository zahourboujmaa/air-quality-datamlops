from unittest import TestCase
import kan15
from kan16 import entrainement, heure, VARIABLES, H
from kan20 import calculer
from mlflow_app.train import split_dataset


class Candidat(TestCase):
    @classmethod
    def setUpClass(cls):
        lignes = [(r[0], r[1], r[4], r[5]) for r in kan15.generate()]
        cls.d = entrainement(lignes, heure("2026-12-08T00:00:00Z"))

    def test_candidat(self):
        m, x, y, p, scores = calculer(self.d, split_dataset)
        self.assertEqual(list(m.feature_names_in_), VARIABLES)
        self.assertEqual(x.shape, (102, 8))
        self.assertEqual(len(y), 102)
        self.assertEqual(len(p["dataset_sha256"]), 64)
        self.assertEqual(len(scores), 5)

    def test_fuite(self):
        def mauvais(d):
            return d.iloc[:294], d.iloc[291:387], d.iloc[-102:]
        with self.assertRaisesRegex(ValueError, "Chevauchement"):
            calculer(self.d, mauvais)

    def test_cible(self):
        with self.assertRaisesRegex(ValueError, "Horizon"):
            calculer(self.d.assign(timestamp_h1=self.d.timestamp+2*H), split_dataset)

    def test_doublon(self):
        with self.assertRaisesRegex(ValueError, "Doublon"):
            calculer(self.d.iloc[[0, 0]], split_dataset)
