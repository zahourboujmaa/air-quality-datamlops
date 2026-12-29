"""Cas hors réseau pour la collecte des preuves sur sept jours."""
import csv
import tempfile
import unittest
from pathlib import Path

from controle_kan24 import Response
from scripts.kan24_export_7j import DAGS, connection, export, terminal, window

END = "2026-12-29T16:59:00+00:00"
A, B = window(END)
ENV = {"KAN24_AIRFLOW_URL": "http://127.0.0.1:8080"}


def run(uid, state="success", start="2026-12-22T16:59:00Z", end="2026-12-22T16:59:03Z"):
    return dict(dag_run_id=uid, state=state, start_date=start, end_date=end)


class ExportSevenDays(unittest.TestCase):
    def test_edges(self):
        rows, summary = terminal(DAGS[0], [run("a"), run("b", start=END, end=END),
            run("c", end="2026-12-29T17:00:00Z"), run("d", "running", end=None)], A, B)
        self.assertEqual((len(rows), summary[3:]), (1, (3, 1, 1, 100.0, 3.0)))

    def test_failure_and_zero_duration(self):
        rows, summary = terminal(DAGS[1], [run("a"), run("b", "failed", end=A.isoformat())], A, B)
        self.assertEqual((len(rows), summary[3:]), (2, (2, 2, 1, 50.0, 1.5)))

    def test_empty_is_not_zero_percent(self):
        self.assertEqual(terminal(DAGS[3], [], A, B)[1][-2:], (None, None))

    def test_duplicate_and_naive_date(self):
        with self.assertRaises(ValueError):
            terminal(DAGS[2], [run("a"), run("a")], A, B)
        with self.assertRaises(ValueError):
            window("2026-12-29T16:59:00")

    def test_untrusted_input(self):
        for value in ("", "http://example.invalid", "https://user@example.invalid", "https://example.invalid/?x=1"):
            with self.assertRaises(ValueError):
                connection({"KAN24_AIRFLOW_URL": value})

    def test_no_private_fields_and_no_overwrite(self):
        calls = []
        def read(url, **kwargs):
            calls.append(url)
            return Response({"dag_runs": [run("non_diffusable")], "total_entries": 1})
        with tempfile.TemporaryDirectory() as path:
            out = Path(path) / "bilan"
            self.assertEqual(export(out, END, ENV, read), 4)
            self.assertEqual(len(set(calls)), 4)
            text = (out / "termines.csv").read_text(encoding="utf-8-sig")
            self.assertNotIn("non_diffusable", text)
            self.assertEqual([r["dag"] for r in csv.DictReader(text.splitlines())], list(DAGS))
            with self.assertRaises(FileExistsError):
                export(out, END, ENV, read)
