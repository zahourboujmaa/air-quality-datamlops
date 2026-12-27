"""Vérifier le pipeline de test sans écrire dans le registre du projet."""
from getpass import getpass
from pathlib import Path
from tempfile import TemporaryDirectory
from contextlib import closing
from math import isclose
import os


def verifier():
    with TemporaryDirectory(prefix="kan16-validation-") as dossier:
        uri = (Path(dossier) / "mlruns").as_uri()
        for cle in list(os.environ):
            if cle.startswith("MLFLOW_"):
                del os.environ[cle]
        os.environ.update(POSTGRES_DB="air_quality_kan15_test", POSTGRES_HOST="127.0.0.1",
                          POSTGRES_PORT="5432", POSTGRES_USER="admin",
                          PGOPTIONS="-c default_transaction_read_only=on",
                          MLFLOW_TRACKING_URI=uri, MLFLOW_REGISTRY_URI=uri)
        os.environ["POSTGRES_PASSWORD"] = getpass("Mot de passe PostgreSQL : ")
        import joblib
        import mlflow
        import psycopg2
        from kan16 import predicteur, VARIABLES
        from mlflow_app import train

        donnees = train.build_dataset()
        a, b, test = train.split_dataset(donnees)
        if (len(donnees), len(a), len(b), len(test)) != (498, 294, 96, 102):
            raise ValueError("Découpage temporel inattendu")
        train.main()
        client = mlflow.tracking.MlflowClient(tracking_uri=uri, registry_uri=uri)
        exp = client.get_experiment_by_name("KAN16_Simulation")
        runs = client.search_runs([exp.experiment_id])
        if len(runs) != 1 or runs[0].info.status != "FINISHED" or client.search_registered_models():
            raise ValueError("Suivi MLflow inattendu")
        fichier = client.download_artifacts(runs[0].info.run_id, "model/best_forecast_model.pkl")
        modele = joblib.load(fichier)
        predire = predicteur(modele)
        attendu = modele.predict(test[VARIABLES])
        with closing(psycopg2.connect(host="127.0.0.1", port=5432, user="admin",
                                       dbname="air_quality_kan15_test", connect_timeout=5,
                                       password=os.environ["POSTGRES_PASSWORD"])) as db:
            with db.cursor() as cur:
                for r, valeur in zip(test.itertuples(index=False), attendu, strict=True):
                    sortie = predire(cur, r.sensor_id, r.timestamp_h1.to_pydatetime())
                    if sortie is None or not isclose(sortie, valeur, abs_tol=1e-8):
                        raise ValueError(f"Écart de prévision pour {r.sensor_id} à {r.timestamp}")
        print("PASS KAN-16 | 294/96/102 | 102 prévisions conformes | MLflow temporaire")


if __name__ == "__main__":
    verifier()
