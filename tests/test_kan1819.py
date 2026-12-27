"""Contrôles rapides sans service externe ni installation d'Airflow."""
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import sys
from unittest import TestCase
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow/dags"))
import air_quality_batch as batch
from air_quality_daily_aggregation import aggregate_rows

JOUR = date(2025, 1, 1)


class Cloture(TestCase):
    def test_mauvais_offsets(self):
        for fins, commits in [({}, {}), ({0: 11}, {}), ({0: 11}, {0: 10}),
                              ({0: 11}, {0: None}), ({0: 11}, {0: 12, 1: 0})]:
            cur = Mock()
            with self.subTest(fins=fins, commits=commits), self.assertRaises(ValueError):
                batch.confirmer_kafka(cur, JOUR, fins, commits)
            cur.execute.assert_not_called()

    def test_confirmation_modifiee(self):
        for signal, ok in [(None, False), ((2, "import"), False), ((3, "kafka"), True)]:
            cur = Mock()
            cur.fetchone.side_effect = [(3, 0), (False,), signal]
            with patch.object(batch, "marge_ecoulee", return_value=True):
                self.assertEqual(batch.etat_jour(cur, JOUR), (3, ok))

    def test_heures_naives(self):
        d = datetime(2026, 12, 2)
        with self.assertRaises(ValueError):
            batch.fenetre(dict(data_interval_start=d, data_interval_end=d + batch.JOUR))

    def test_minuit_utc(self):
        d = datetime(2026, 12, 2, 1, tzinfo=timezone(timedelta(hours=1)))
        self.assertEqual(batch.fenetre(dict(data_interval_start=d, data_interval_end=d + batch.JOUR)),
                         (date(2026, 12, 2), date(2026, 12, 3)))

    def test_particules_obligatoires(self):
        for champ in ("pm2_5", "pm10"):
            for valeur in (None, True, "5", -1, float("inf"), float("nan")):
                mesure = dict(sensor_id="CAP_001", timestamp=JOUR, pm2_5=1, pm10=2)
                mesure[champ] = valeur
                with self.subTest(champ=champ, valeur=valeur), self.assertRaises(ValueError):
                    aggregate_rows([mesure])
