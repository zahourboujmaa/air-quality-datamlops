"""Rattrapage manuel et contrôle isolé des alertes."""
from datetime import datetime, timedelta, timezone
from contextlib import closing
import logging
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from air_quality_batch import alerte, connexion, rattraper


def echec_controle(**ctx):
    """Un DAG manuel, sans écriture ni injection de panne dans les traitements."""
    panne = ctx["params"]["panne"]
    journal = logging.getLogger("airflow.task")
    journal.info("KAN-17 run=%s tentative=%s panne=%s", ctx["run_id"], ctx["ti"].try_number, panne)
    if panne:
        raise RuntimeError("Échec volontaire de vérification KAN-17")
    with closing(connexion()) as db, db.cursor() as cur:
        cur.execute("SET TRANSACTION READ ONLY")
        cur.execute("SELECT EXISTS(SELECT 1 FROM public.air_quality_measurements)")
        disponible = cur.fetchone()[0]
    journal.info("KAN-17 lecture PostgreSQL réussie, données présentes=%s", disponible)
    return {"lecture": "ok", "donnees_presentes": disponible}


options = dict(schedule=None, catchup=False, max_active_runs=1,
               start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
               default_args=dict(on_failure_callback=alerte, retries=0))

with DAG("air_quality_backfill", params={
        "debut": Param(type="string", format="date"),
        "fin_exclue": Param(type="string", format="date")}, **options) as backfill:
    PythonOperator(task_id="recalculer", python_callable=rattraper)

with DAG("air_quality_alert_test", params={"panne": Param(False, type="boolean")},
         **options) as alerte_test:
    PythonOperator(task_id="echec_controle", python_callable=echec_controle,
                   retries=1, retry_delay=timedelta(seconds=5))
