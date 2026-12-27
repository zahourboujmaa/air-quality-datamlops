"""Régressions exécutables dans Jenkins sans ordonnanceur ni service externe."""
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow/dags"))
from air_quality_daily_aggregation import aggregate_rows
from air_quality_batch import etat, fenetre, plage
from kan21_validation import evaluer

T = datetime(2026, 1, 2, tzinfo=timezone.utc)


class Fenetres(unittest.TestCase):
    def test_periodes(self):
        self.assertEqual(plage("2026-01-01", "2026-01-02", T)[1], T.date())
        for fin in ["2026-01-01", "2026-01-03", "2025-12-31"]:
            with self.assertRaises(ValueError):
                plage("2026-01-01", fin, T)

    def test_intervalle(self):
        with self.assertRaises(ValueError):
            fenetre(dict(data_interval_start=T, data_interval_end=T+timedelta(hours=2)))

    def test_pics_et_utc(self):
        t = T.astimezone(timezone(timedelta(hours=-1)))
        lignes = [dict(sensor_id="A", timestamp=t, pm2_5=p, pm10=q)
                  for p, q in [(5, 14), (6, 12)]]
        r, = aggregate_rows(lignes)
        self.assertEqual((r["summary_date"], r["peak_pm2_5"], r["peak_pm10"], r["source_rows"]),
                         (T.date(), 6, 14, 2))

    def test_attente(self):
        for traitement, publication in [(0, True), (1, False), (0, False)]:
            cur = Mock()
            cur.fetchone.side_effect = [(3, traitement), (publication,)]
            self.assertEqual(etat(cur, T, T+timedelta(days=1)), (3, not (traitement or publication)))


class Validation(unittest.TestCase):
    def setUp(self):
        self.reg = Mock(nom="pm25", alias="champion")
        self.reg.client.get_registered_model.return_value.aliases = {"champion": "1"}

    def tearDown(self):
        self.reg.client.set_registered_model_alias.assert_not_called()

    def test_absence(self):
        self.assertEqual(evaluer(self.reg, {}, True)["decision"], "aucun candidat")

    def test_rejeu(self):
        self.assertEqual(evaluer(self.reg, dict(version=1), True)["decision"], "déjà actif")

    def test_attente(self):
        self.reg.client.get_model_version.return_value.status = "PENDING_REGISTRATION"
        r = evaluer(self.reg, dict(version=2, fin=T.isoformat()), True)
        self.assertEqual(r["decision"], "version non prête")

    def test_simulation(self):
        self.reg.nom = "pm25-h1-kan20-simulation"
        self.reg.client.get_model_version.return_value.status = "READY"
        self.reg.client.get_run.return_value.info.status = "FINISHED"
        r = evaluer(self.reg, dict(version=2, fin=T.isoformat()), True)
        self.assertIn("simulation", r["decision"])
