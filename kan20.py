"""Entraîner et versionner un candidat de simulation sans promotion."""
import argparse
from getpass import getpass
from hashlib import sha256
import os
from pathlib import Path
import subprocess

import numpy as np
from sklearn.ensemble import RandomForestRegressor
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error

from kan16 import VARIABLES, CIBLE, H

URI = "http://127.0.0.1:5001"
BASE = "air_quality_kan15_test"
NOM = "pm25-h1-kan20-simulation"


def calculer(d, decouper):
    if d.duplicated(["timestamp", "sensor_id"]).any():
        raise ValueError("Doublon dans les données")
    if not (d.timestamp_h1 == d.timestamp + H).all():
        raise ValueError("Horizon incorrect")
    if not np.isfinite(d[VARIABLES + [CIBLE]].to_numpy(dtype=float)).all():
        raise ValueError("Valeur manquante ou non finie")
    a, v, t = decouper(d)
    if (len(d), len(a), len(v), len(t)) != (498, 294, 96, 102):
        raise ValueError("Jeu KAN-15 ou découpage inattendu")
    if not (a.timestamp_h1.max() < v.timestamp.min() and v.timestamp_h1.max() < t.timestamp.min()):
        raise ValueError("Chevauchement temporel")
    candidats = {"regression": LinearRegression(),
                  "foret": RandomForestRegressor(n_estimators=100, random_state=42)}
    validation = {"persistance": mean_absolute_error(v[CIBLE], v.pm2_5)}
    for nom, modele in candidats.items():
        modele.fit(a[VARIABLES], a[CIBLE])
        validation[nom] = mean_absolute_error(v[CIBLE], modele.predict(v[VARIABLES]))
    choix = min(validation, key=validation.get)
    nom = min(candidats, key=validation.get)
    modele = candidats[nom]
    x = t[VARIABLES]
    predictions = modele.predict(x)
    scores = {f"mae_validation_{k}": float(val) for k, val in validation.items()}
    scores.update(mae_test_candidat=float(mean_absolute_error(t[CIBLE], predictions)),
                  mae_test_persistance=float(mean_absolute_error(t[CIBLE], t.pm2_5)))
    csv = d.sort_values(["timestamp", "sensor_id"]).to_csv(index=False, lineterminator="\n")
    params = dict(source=BASE, simulation=True, horizon_hours=1, variables=",".join(VARIABLES),
                  dataset_sha256=sha256(csv.encode()).hexdigest(), lignes=len(d),
                  methode_selectionnee=choix, candidat=nom, lignes_exclues=6)
    for cle, bloc in (("train", a), ("validation", v), ("test", t)):
        params[cle + "_lignes"] = len(bloc)
        params[cle + "_debut"] = bloc.timestamp.min().isoformat()
        params[cle + "_fin_cible"] = bloc.timestamp_h1.max().isoformat()
    return modele, x, predictions, params, scores


def publier(modele, x, predictions, params, scores):
    import mlflow
    import mlflow.sklearn
    from mlflow.models import infer_signature
    from mlflow.tracking import MlflowClient

    mlflow.set_tracking_uri(URI)
    mlflow.set_registry_uri(URI)
    mlflow.set_experiment("KAN20_Simulation")
    client = MlflowClient(tracking_uri=URI, registry_uri=URI)
    signature = infer_signature(x, predictions)
    with mlflow.start_run(run_name="Candidat horaire de simulation") as run:
        identifiant = run.info.run_id
        print("Run MLflow", identifiant, flush=True)
        mlflow.log_params(params)
        mlflow.log_params({"modele_" + k: str(v) for k, v in modele.get_params().items()})
        mlflow.log_metrics(scores)
        mlflow.sklearn.log_model(modele, "model", signature=signature, input_example=x.head(3))
        source = f"runs:/{identifiant}/model"
        np.testing.assert_allclose(mlflow.sklearn.load_model(source).predict(x), predictions)
        version = mlflow.register_model(source, NOM, await_registration_for=60)
        print("Version créée", NOM, version.version, flush=True)
        uri = f"models:/{NOM}/{version.version}"
        fiche = client.get_model_version(NOM, version.version)
        if fiche.run_id != identifiant or fiche.status != "READY":
            raise RuntimeError("Version indisponible ou run différent")
        recharge = mlflow.pyfunc.load_model(uri)
        if recharge.metadata.get_input_schema().input_names() != VARIABLES:
            raise RuntimeError("Signature incompatible")
        np.testing.assert_allclose(recharge.predict(x), predictions, rtol=1e-9, atol=1e-8)
        mlflow.log_metric("previsions_conformes", len(x))
        mlflow.set_tag("usage", "simulation uniquement")
    print("PASS KAN-20 |", uri, "| 102/102 | aucune promotion")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--enregistrer-test", action="store_true")
    args = parser.parse_args()
    if os.getenv("MLFLOW_RUN_ID"):
        raise SystemExit("Fermer le run MLflow hérité avant le contrôle.")
    os.environ.update(POSTGRES_DB=BASE, POSTGRES_HOST="127.0.0.1", POSTGRES_PORT="5432",
                      POSTGRES_USER="admin", PGOPTIONS="-c default_transaction_read_only=on")
    os.environ["POSTGRES_PASSWORD"] = getpass("Mot de passe PostgreSQL : ")
    from mlflow_app.train import build_dataset, split_dataset
    try:
        d = build_dataset()
    finally:
        os.environ.pop("POSTGRES_PASSWORD", None)
    modele, x, predictions, params, scores = calculer(d, split_dataset)
    params["commit_parent"] = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], text=True).strip()
    params["script_sha256"] = sha256(Path(__file__).read_bytes()).hexdigest()
    print("Méthode sélectionnée", params["methode_selectionnee"])
    for cle, score in scores.items():
        print(cle, round(score, 4))
    if args.enregistrer_test:
        publier(modele, x, predictions, params, scores)
    else:
        print("Contrôle terminé sans écriture MLflow.")


if __name__ == "__main__":
    main()
