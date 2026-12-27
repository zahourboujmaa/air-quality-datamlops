"""Test de bascule dans un registre SQLite jetable, sans accès au serveur du projet."""
from pathlib import Path
import os
import tempfile
from unittest.mock import Mock


def verifier():
    with tempfile.TemporaryDirectory(prefix="controle22-") as tmp:
        for cle in list(os.environ):
            if cle.startswith("MLFLOW_"):
                del os.environ[cle]
        uri = "sqlite:///" + str(Path(tmp) / "registre.db")
        os.environ.update(MLFLOW_TRACKING_URI=uri, MLFLOW_REGISTRY_URI=uri,
                          KAN22_URI=uri, KAN22_MODELE="essai-kan22", KAN22_ALIAS="champion")
        import mlflow.sklearn
        from mlflow.tracking import MlflowClient
        from sklearn.linear_model import LinearRegression
        from api_kan22 import app
        from fastapi.testclient import TestClient
        from kan22 import Service, Registre, consommation
        from kan16 import inference

        client = MlflowClient(tracking_uri=uri, registry_uri=uri)
        exp = client.create_experiment("Bascule", artifact_location=Path(tmp).as_uri()+"/artefacts")
        moteur = Service(Registre())
        nom = moteur.registre.nom
        instant = "2026-12-07T01:12:00Z"
        mesures = [dict(timestamp="2026-12-06T23:05:00Z", pm2_5=12., pm10=18.),
                   dict(timestamp="2026-12-07T00:05:00Z", pm2_5=17., pm10=22.)]
        lignes = [("CAP_001", m["timestamp"], m["pm2_5"], m["pm10"]) for m in mesures]
        curseur = Mock()
        curseur.fetchall.return_value = lignes
        x = inference(lignes, "CAP_001", instant)
        with TestClient(app) as http:
            def requete():
                return http.post("/predictions/h1", json=dict(sensor_id="CAP_001", instant=instant, mesures=mesures))
            if requete().status_code != 503:
                raise RuntimeError("Absence de champion mal gérée")
            for valeur in (15., 26.):
                modele = LinearRegression().fit(x, [valeur])
                with mlflow.start_run(experiment_id=exp) as run:
                    mlflow.sklearn.log_model(modele, "model", pip_requirements=["scikit-learn"])
                    v = mlflow.register_model(f"runs:/{run.info.run_id}/model", nom)
                client.set_registered_model_alias(nom, "champion", v.version)
                rep = requete()
                sortie = consommation(curseur, "CAP_001", instant, moteur)
                if rep.status_code != 200 or not sortie or rep.json() != sortie:
                    raise ValueError("Écart API et consommateur")
                if sortie["model_version"] != str(v.version) or sortie["predicted_pm25_h1"] != valeur:
                    raise ValueError("Version ou prévision incorrecte")
                print(sortie)
            client.delete_registered_model_alias(nom, "champion")
            if requete().status_code != 503 or consommation(curseur, "CAP_001", instant, moteur) is not None:
                raise ValueError("Ancienne version réutilisée")
        print("PASS KAN-22 | registre temporaire | 1 -> 2 | parité | retrait du champion")


if __name__ == "__main__":
    verifier()
