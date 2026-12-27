"""Créer des modèles synthétiques dans un registre de test local neuf, sans réseau."""
from pathlib import Path
import sys
import os
import json
import tempfile
from datetime import datetime, timezone, timedelta

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
from sklearn.linear_model import LinearRegression

racine = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(racine), str(racine / "airflow/dags")]
from kan16 import VARIABLES
from kan22 import Registre
from kan21_validation import evaluer


def preparer(dossier):
    uri = Path(dossier).resolve().as_uri()
    nom = "controle-kan21-ephemere"
    os.environ.update(KAN22_URI=uri, KAN22_MODELE=nom, KAN22_ALIAS="champion")
    mlflow.set_tracking_uri(uri)
    mlflow.set_registry_uri(uri)
    mlflow.set_experiment("Controle_ephemere")
    registre = Registre()
    client = registre.client
    client.create_registered_model(nom)
    # Métadonnées fictives des scénarios, exclusivement dans ce registre temporaire.
    for i, ecart in enumerate((0.5, 3, 0, 0, 0), start=1):
        colonnes = VARIABLES if i != 4 else VARIABLES[::-1]
        x = pd.DataFrame(np.eye(8), columns=colonnes)
        modele = LinearRegression(fit_intercept=False).fit(x, x.pm2_5)
        modele.intercept_ = 1 + ecart
        with mlflow.start_run() as run:
            mlflow.log_params(dict(simulation=i == 5, horizon_hours=1, variables=",".join(VARIABLES)))
            mlflow.sklearn.log_model(modele, "model", pip_requirements=[])
            identifiant = run.info.run_id
            source = mlflow.get_artifact_uri("model")
        client.create_model_version(nom, source, identifiant)
    client.set_registered_model_alias(nom, "champion", "1")
    client.set_registered_model_alias(nom, "candidat", "3")
    fin = datetime.now(timezone.utc).replace(minute=0,second=0,microsecond=0)+timedelta(hours=28)
    lignes = [["A",(fin-timedelta(hours=26-i)).isoformat(),i+1,i+10] for i in range(26)]
    return registre, dict(fin=fin.isoformat(), lignes=lignes)


if __name__ == "__main__":
    if not __debug__ or os.getenv("MLFLOW_RUN_ID"):
        raise SystemExit("Utiliser un processus de test indépendant")
    with tempfile.TemporaryDirectory() as dossier:
        registre, demande = preparer(dossier)
        for version, ecrire, motif, active in [
            (2, True, "refusé", "1"), (4, True, "variables incompatibles", "1"),
            (5, True, "simulation ou provenance non confirmée", "1"),
            (3, False, "admissible sans écriture", "1"),
            (None, True, "promu", "3"), (3, True, "déjà actif", "3")]:
            res = evaluer(registre, dict(demande, version=version), ecrire)
            print(json.dumps(res, ensure_ascii=False))
            assert res["decision"] == motif and registre.version() == active
