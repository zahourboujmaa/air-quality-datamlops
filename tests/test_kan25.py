import unittest
from unittest.mock import MagicMock, patch
from spark.stream_kan14 import setup
import verifier_kan25 as v


class Demarrage(unittest.TestCase):
    def requetes(self, temporaire):
        db = MagicMock()
        setup(db, temporary=temporaire)
        c = db.cursor.return_value.__enter__.return_value
        return [appel.args[0] for appel in c.execute.call_args_list]

    def test_ordre(self):
        sql = self.requetes(False)
        self.assertIn("CREATE TABLE IF NOT EXISTS air_quality_measurements", sql[0])
        self.assertIn("kan14_outbox", sql[-1])
        self.assertIn("kan14_sensor_time", sql[-1])

    def test_temporaire(self):
        sql = self.requetes(True)
        self.assertIn("SET search_path TO pg_temp", sql)
        self.assertNotIn("CREATE TABLE IF NOT EXISTS air_quality_measurements", " ".join(sql))

    def test_refus_base_existante(self):
        db = MagicMock()
        db.cursor.return_value.__enter__.return_value.fetchone.return_value = ("air_quality_measurements", None)
        with self.assertRaises(RuntimeError), patch.object(v, "setup") as init:
            v.verifier_base(db)
        init.assert_not_called()
