"""Tests des alertes sans installation Airflow ni envoi réseau."""
from datetime import datetime, timezone
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow/dags"))
from air_quality_batch import alerte


class TestNotifications(unittest.TestCase):
    def setUp(self):
        self.send = Mock()
        self.c = {"ti": SimpleNamespace(dag_id="air_quality_alert_test", task_id="echec_controle",
                                        run_id="essai<17>", log_url="http://localhost:8080/log"),
                  "exception": RuntimeError("ne-jamais-publier-ce-texte"),
                  "params": {"panne": True}}

    def declencher(self, destination):
        with patch.dict(sys.modules, {"airflow.utils.email": SimpleNamespace(send_email=self.send)}), \
             patch.dict("os.environ", {"AIR_QUALITY_ALERT_TO": destination}):
            alerte(self.c)

    def test_message_sans_donnee_privee(self):
        self.declencher("controle@example.invalid")
        self.send.assert_called_once()
        adresse, sujet, message = self.send.call_args.args
        self.assertEqual(adresse, "controle@example.invalid")
        self.assertIn("air_quality_alert_test", sujet)
        self.assertIn("echec_controle", sujet)
        self.assertIn("essai&lt;17&gt;", message)
        self.assertNotIn("ne-jamais", message)
        self.assertIn("RuntimeError — échec volontaire", message)
        date = message.split("Date UTC : ")[1].split("<br>")[0]
        self.assertEqual(datetime.fromisoformat(date).tzinfo, timezone.utc)

    def test_panne_desactivee(self):
        self.c["params"]["panne"] = False
        self.declencher("controle@example.invalid")
        self.assertNotIn("volontaire", self.send.call_args.args[2])

    def test_absence_de_destinataire(self):
        with self.assertLogs(level="ERROR") as logs:
            self.declencher("  ")
        self.assertIn("AIR_QUALITY_ALERT_TO", logs.output[0])
        self.send.assert_not_called()
