"""Tests KAN-21 indépendants du scheduler et du registre."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow/dags"))
from kan21_validation import evaluer, signature_valide
from kan16 import CIBLE, VARIABLES


class Contrat(unittest.TestCase):
    def test_signature_mlflow(self):
        s = Mock()
        s.inputs.to_dict.return_value = [{"name": v, "type": "double"} for v in VARIABLES]
        s.outputs.to_dict.return_value = [{"name": CIBLE, "type": "double"}]
        self.assertTrue(signature_valide(s))
        self.assertFalse(signature_valide(None))
        for sortie in ([], [{"type": "double", "name": "pm10_h1"}],
                       [{"type": "tensor", "tensor-spec": {"shape": (-1, 2), "dtype": "float64"}}]):
            s.outputs.to_dict.return_value = sortie
            self.assertFalse(signature_valide(s))
        s.outputs.to_dict.return_value = [{"type": "float"}]
        s.inputs.to_dict.return_value[0]["type"] = "string"
        self.assertFalse(signature_valide(s))


class Protection(unittest.TestCase):
    def setUp(self):
        self.reg = Mock(nom="controle", alias="champion")
        self.client = self.reg.client
        self.client.get_registered_model.return_value.aliases = {"candidat": "2"}
        self.client.get_model_version.return_value = Mock(status="READY", run_id="exemple")
        fin = datetime(2026, 12, 10, tzinfo=timezone.utc)
        self.demande = dict(fin=fin.isoformat(),
                            lignes=[("CAP_001", fin - timedelta(hours=26-i), i, 2*i)
                                    for i in range(26)])
        self.run = self.client.get_run.return_value
        self.run.info.status = "FINISHED"
        self.run.info.end_time = (fin - timedelta(days=2)).timestamp()*1000
        self.run.data.tags = {}
        self.run.data.params = dict(simulation="false", target=CIBLE, horizon_hours="1",
                                    variables=",".join(VARIABLES), candidat="foret")
        self.run.data.metrics = {"mae_validation_foret": 0.2, "mae_test_candidat": 0.0}

    def tearDown(self):
        self.client.set_registered_model_alias.assert_not_called()

    def test_validation_absente_ou_non_finie_meme_avec_score_de_test(self):
        for valeur in (None, float("nan"), float("inf"), -1):
            self.run.data.metrics["mae_validation_foret"] = valeur
            self.assertEqual(evaluer(self.reg, self.demande, True)["decision"],
                             "métrique absente ou invalide")

    def test_heure_manquante(self):
        self.demande["lignes"].pop(10)
        self.assertEqual(evaluer(self.reg, self.demande, True)["decision"],
                         "fenêtre de validation incomplète")

    def test_derive_alias(self):
        self.client.get_registered_model.side_effect = [
            Mock(aliases={"candidat": "2"}), Mock(aliases={"candidat": "3"})]
        modele = Mock(feature_names_in_=VARIABLES)
        modele.predict.side_effect = lambda x: np.asarray(x.pm2_5) + 1
        with patch("kan21_validation.charger", return_value=modele):
            with self.assertRaisesRegex(RuntimeError, "Registre modifié"):
                evaluer(self.reg, self.demande, True)

    def test_prevision_non_finie(self):
        modele = Mock(feature_names_in_=VARIABLES)
        modele.predict.return_value = np.full(24, np.nan)
        with patch("kan21_validation.charger", return_value=modele):
            self.assertEqual(evaluer(self.reg, self.demande, True)["decision"],
                             "prédictions incompatibles")
