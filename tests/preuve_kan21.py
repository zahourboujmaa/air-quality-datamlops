"""Recette isolée Airflow → MLflow → API et consommateur. Voir KAN21.md."""
from contextlib import closing
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import Mock
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "airflow/dags")]
BASE = "mlflow_local"


def parcours_dag(fin):
    """Sous-processus dans le venv Airflow avec métadonnées et registre jetables."""
    from airflow.models.dagbag import DagBag
    from airflow.providers.fab.auth_manager import models as fab_models  # Métadonnées FAB
    from airflow.utils.state import DagRunState

    bag = DagBag(str(ROOT / "airflow/dags"), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    dag = bag.dags["air_quality_model_approval"]
    controles = [
        ("égalité persistance", 10, "refusé", None),
        ("premier déploiement", 1, "promu", "1"),
        ("erreur plus élevée", 2, "refusé", "1"),
        ("signature inversée", 4, "variables incompatibles", "1"),
        ("simulation", 5, "simulation ou provenance non confirmée", "1"),
        ("MAE absente", 6, "métrique absente ou invalide", "1"),
        ("égalité champion", 7, "refusé", "1"),
        ("cible PM10", 8, "contrat incompatible", "1"),
        ("horizon H+2", 9, "contrat incompatible", "1"),
        ("lecture seule", 3, "admissible sans écriture", "1"),
        ("alias candidat", None, "promu", "3"),
        ("rejeu", 3, "déjà actif", "3"),
    ]
    avant, resultats = None, []
    for i, (cas, version, verdict, apres) in enumerate(controles):
        os.environ["KAN21_PROMOUVOIR"] = "0" if cas == "lecture seule" else "1"
        run = dag.test(execution_date=fin+timedelta(seconds=i),
                       run_conf={"candidate_version": version})
        assert run.state == DagRunState.SUCCESS, cas
        r = run.get_task_instance("approve_model").xcom_pull(task_ids="approve_model")
        assert (r["version_avant"], r["decision"], r["version_active"]) == (avant, verdict, apres), r
        assert r["candidat"] == str(version or 3) and r["run_airflow"] == run.run_id
        assert r["alias"] == "champion" and r["run_candidat"]
        if "effectif" in r:
            assert r["effectif"] == 24 and r["fin_exclue"] == fin.isoformat()
        resultats.append(dict(cas=cas, **r))
        avant = apres
    with (Path(os.environ["AIRFLOW_HOME"]) / "bilan.json").open("x") as f:
        json.dump(resultats, f, ensure_ascii=False)


def verifier_kan22(db, fin):
    """Appel de la route réelle et du traitement KAN-14. Seul le transport Kafka est simulé."""
    from fastapi.testclient import TestClient
    from api.main import app
    from kan22 import Registre, Service, consommation, service
    from spark.stream_kan14 import process

    capteur = "CAP_001"
    instant = (fin + timedelta(minutes=5)).isoformat()
    mesures = [dict(timestamp=(fin-timedelta(hours=2-i)).isoformat(), pm2_5=25.+i, pm10=34.+i)
               for i in range(2)]
    # Sans lifespan : ne pas lancer la migration de l'API sur sa connexion habituelle.
    http = TestClient(app)
    try:
        rep = http.post("/predictions/h1", json=dict(sensor_id=capteur, instant=instant, mesures=mesures))
        assert rep.status_code == 200, rep.text
        api = rep.json()
    finally:
        http.close()
    moteur = Service(Registre())
    produit = Mock()
    message = dict(sensor_id=capteur, timestamp=instant, location=dict(lat=30., lon=-9.),
                   measurements=dict(pm2_5=27., pm10=36.))
    resultat = process(db, produit, json.dumps(message).encode(),
                       predict=lambda cur, sid, ts: consommation(cur, sid, ts, moteur))
    assert resultat == "ok" and produit.send.call_count == 1
    envoi = json.loads(produit.send.call_args.kwargs["value"])
    sortie = {k: envoi[k] for k in api}
    assert sortie == api and moteur.registre.alias == service().registre.alias == "champion"
    assert api["timestamp_h1"] == fin.isoformat() and api["model_version"] == "3"
    assert api["predicted_pm25_h1"] == 27.0
    return dict(api=api, consommateur=sortie, alias="champion", kafka="transport simulé")


def recette(dossier):
    """Utiliser une base neuve sur la boucle locale et un registre de fichiers temporaire."""
    import psycopg2
    from controle_registre import preparer
    from spark.stream_kan14 import setup

    port, user = int(os.getenv("PGPORT", "5432")), os.environ["PGUSER"]
    host = "127.0.0.1"
    registre_local = dossier / "registre"
    registre_local.mkdir()
    os.environ.update(KAN22_ACTIF="1", AIR_QUALITY_PROJECT_ROOT=str(ROOT),
                      AIRFLOW_HOME=str(dossier / "airflow"), AIRFLOW__CORE__LOAD_EXAMPLES="False",
                      AIRFLOW__CORE__DAGS_FOLDER=str(ROOT / "airflow/dags"),
                      AIRFLOW_CONN_AIR_QUALITY=f"postgresql://{quote(user, safe='')}@{host}:{port}/{BASE}",
                      AIRFLOW__SMTP__SMTP_HOST=host, AIRFLOW__SMTP__SMTP_PORT="18025",
                      AIR_QUALITY_ALERT_TO="controle@example.invalid",
                      KAN21_ACTIF="1", KAN21_PYTHON=sys.executable,
                      MLFLOW_TRACKING_URI=registre_local.as_uri(), MLFLOW_REGISTRY_URI=registre_local.as_uri())
    with closing(psycopg2.connect(host=host, port=port, user=user, dbname=BASE)) as db:
        with db, db.cursor() as cur:
            cur.execute("SELECT count(*) FROM pg_tables WHERE schemaname = 'public'")
            assert cur.fetchone() == (0,), "Utiliser une base de contrôle vide"
        setup(db)
        registre, jeu = preparer(registre_local, premier=True)
        with db, db.cursor() as cur:
            cur.executemany("""INSERT INTO air_quality_measurements(sensor_id,timestamp,pm2_5,pm10)
                               VALUES (%s,%s,%s,%s)""", jeu["lignes"])
        py = os.environ["KAN21_AIRFLOW_PYTHON"]
        subprocess.run([py, "-m", "airflow", "db", "migrate"], cwd=ROOT, check=True)
        fin = datetime.fromisoformat(jeu["fin"])
        subprocess.run([py, __file__, "--dag", jeu["fin"]], cwd=ROOT, check=True)
        runs = json.loads((dossier / "airflow" / "bilan.json").read_text())
        for r in runs:
            version = registre.client.get_model_version(registre.nom, r["candidat"])
            assert version.run_id == r["run_candidat"]
        assert registre.version() == "3"
        parite = verifier_kan22(db, fin)
        return dict(contexte="Registre temporaire, heures et modèles synthétiques", runs=runs, kan22=parite)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Lancer sans optimisation")
    if len(sys.argv) == 3 and sys.argv[1] == "--dag":
        if not os.environ["KAN22_URI"].startswith("file:") or os.environ["KAN22_MODELE"] != "controle-kan21-ephemere":
            raise SystemExit("Registre temporaire requis")
        parcours_dag(datetime.fromisoformat(sys.argv[2]))
    elif len(sys.argv) == 2:
        for cle in list(os.environ):
            if cle.startswith(("MLFLOW_", "AIRFLOW_")):
                del os.environ[cle]
        with TemporaryDirectory(prefix="recette-kan21-") as tmp:
            rapport = recette(Path(tmp))
        with open(sys.argv[1], "x", encoding="utf-8") as fichier:
            json.dump(rapport, fichier, ensure_ascii=False, indent=2, allow_nan=False)
        print("PASS KAN-21 | 12 parcours Airflow | alias champion | API = consommateur")
    else:
        raise SystemExit("Usage : python tests/preuve_kan21.py rapport_kan21.json")
