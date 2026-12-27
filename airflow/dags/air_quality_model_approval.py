"""KAN-21 — surveillance de l'alias candidat dans un environnement ML séparé."""
from datetime import datetime, timedelta, timezone
from contextlib import closing
import json
import logging
import os
from pathlib import Path
import subprocess

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from air_quality_batch import alerte, connexion


def valider(**ctx):
    if os.getenv("KAN21_ACTIF") != "1":
        return {"decision": "désactivé"}
    racine = Path(os.environ["AIR_QUALITY_PROJECT_ROOT"]).resolve()
    fin = ctx["data_interval_end"].astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
    debut = fin - timedelta(hours=24)
    with closing(connexion()) as db, db.cursor() as cur:
        cur.execute("""SELECT sensor_id,timestamp,pm2_5,pm10 FROM public.air_quality_measurements
                       WHERE timestamp >= %s AND timestamp < %s ORDER BY timestamp,sensor_id""",
                    (debut-timedelta(hours=2), fin))
        demande = dict(version=ctx["params"]["candidate_version"], fin=fin, lignes=cur.fetchall())
    programme = Path(__file__).with_name("kan21_validation.py")
    resultat = subprocess.run([os.environ["KAN21_PYTHON"], str(programme)],
                              input=json.dumps(demande, default=str), text=True, cwd=racine,
                              stdout=subprocess.PIPE, timeout=600, check=True)
    rapport = json.loads(resultat.stdout.splitlines()[-1])
    rapport["run_airflow"] = ctx["run_id"]
    logging.info("KAN-21 %s", json.dumps(rapport, ensure_ascii=False))
    return rapport


with DAG("air_quality_model_approval", schedule="*/15 * * * *", catchup=False,
         start_date=datetime(2024, 1, 1, tzinfo=timezone.utc), max_active_runs=1,
         params={"candidate_version": Param(None, type=["null", "integer"], minimum=1)},
         default_args=dict(retries=0, on_failure_callback=alerte)) as dag:
    PythonOperator(task_id="approve_model", python_callable=valider)
