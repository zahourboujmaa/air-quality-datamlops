"""Recette du producteur de modèles, registre local jetable uniquement."""
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]


class Cycle(unittest.TestCase):
    def test_provenance(self):
        from mlflow_app.train import publication
        with patch.dict(os.environ, {}, clear=True):
            self.assertFalse(publication())
            os.environ.update(KAN30_SOURCE="verified-real", POSTGRES_DB="air_quality_kan15_test",
                              KAN22_MODELE="pm25", KAN22_URI="file:///unused")
            with self.assertRaises(ValueError):
                publication()
            os.environ.update(POSTGRES_DB="observations", KAN22_ALIAS="candidat")
            with self.assertRaises(ValueError):
                publication()

    def test_route_interdite(self):
        from api.main import app
        from fastapi.testclient import TestClient
        with patch.dict(os.environ, RETRAIN_TOKEN="local-only"), patch("api.main.subprocess.run") as run:
            self.assertEqual(TestClient(app).post("/retrain").status_code, 403)
            run.assert_not_called()

    def test_ancien_format_refuse(self):
        from api.main import app
        from fastapi.testclient import TestClient
        with patch.dict(os.environ, KAN22_ACTIF="1"):
            data = dict(pm2_5=20, pm10=30, pm2_5_lag1=18, pm10_lag1=28)
            self.assertEqual(TestClient(app).post("/predict", json=data).status_code, 410)

    def test_cycle_isole(self):
        with TemporaryDirectory() as tmp:
            uri = Path(tmp).as_uri()
            env = {k: os.environ[k] for k in ("PATH", "HOME", "SYSTEMROOT") if k in os.environ}
            env.update(KAN22_URI=uri, MLFLOW_TRACKING_URI=uri, MLFLOW_REGISTRY_URI=uri,
                       KAN22_MODELE="audit", POSTGRES_DB="audit", KAN22_ALIAS="champion",
                       PYTHONPATH=os.pathsep.join(map(str, (ROOT, ROOT/"airflow/dags"))))
            subprocess.run([sys.executable, __file__], env=env, cwd=ROOT, check=True, timeout=180)


if __name__ == "__main__":
    if not os.environ["KAN22_URI"].startswith("file:") or os.environ["KAN22_MODELE"] != "audit":
        raise SystemExit("Lancer par unittest")
    from kan21_validation import evaluer
    from kan22 import Registre
    from mlflow_app import train
    from kan16 import entrainement, VARIABLES
    t = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    rows = [("CAP_001", t + timedelta(hours=h), 20+10*(h%2), 40+10*(h%2)) for h in range(-60, 27)]
    frame = entrainement(rows, t)
    r = Registre()
    with patch.object(train, "build_dataset", return_value=frame):
        assert not train.main()["publication"]
        assert not r.client.search_registered_models()
        # Émuler la déclaration opérateur uniquement dans ce processus jetable.
        os.environ["KAN30_SOURCE"] = "verified-real"
        result = train.main()
    assert result["publication"]
    assert list(r.charger(result["version"]).feature_names_in_) == VARIABLES
    demande = dict(fin=(t+timedelta(hours=26)).isoformat(), lignes=rows)
    rapport = evaluer(r, demande, False)
    assert rapport["decision"] == "admissible sans écriture", rapport
    assert rapport["version_active"] is None
    assert evaluer(r, demande, True)["decision"] == "promu"
    assert evaluer(r, demande, True)["decision"] == "déjà actif"
