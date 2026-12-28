"""Contrôles de reprise sans Docker ni registre partagé."""
from io import BytesIO, StringIO
from contextlib import redirect_stdout
from unittest import TestCase
from unittest.mock import patch
import json

from scripts.verify_demo import verify


def event(sec, version):
    return dict(observed_utc=f"1970-01-01T00:00:{sec:02}+00:00", event_key=str(sec),
                model="pm25-simulation-demo", version=version, latency_ms=10,
                forecast=0, target_utc="1970-01-01T00:00:00+00:00", anomaly=True)


def response(*events):
    return BytesIO(json.dumps({"events": events}).encode())


class Recovery(TestCase):
    def run_check(self, responses, *args):
        output = StringIO()
        with patch("scripts.verify_demo.urlopen", side_effect=responses),                 patch("scripts.verify_demo.sleep"), redirect_stdout(output):
            verify(*args)
        return output.getvalue()

    def test_latest_version(self):
        output = self.run_check([response(event(5, "1")),
                                 response(event(7, "2"), event(5, "1"))], [], None, True)
        self.assertEqual(output, "2\n")

    def test_recovery_same_version(self):
        output = self.run_check([response(event(8, "1")),
                                 response(event(25, "2"), event(14, "2"), event(8, "1"))],
                                [10, 22], "2")
        self.assertIn("PASS reprise 14", output)

    def test_changed_version(self):
        with self.assertRaisesRegex(RuntimeError, "Modèle changé"):
            self.run_check([response(event(14, "3"))], [10, 22], "2")

    def test_no_event_during_stop(self):
        with patch("scripts.verify_demo.monotonic", side_effect=[0, 1, 2, 121]):
            with self.assertRaisesRegex(RuntimeError, "incomplet"):
                self.run_check([response(event(8, "2")), response(event(24, "2"))],
                               [10, 22], "2")
