"""Rattrapage manuel et contrôle isolé des alertes."""
from datetime import datetime, timezone
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from air_quality_batch import alerte, rattraper


def echec_controle():
    raise RuntimeError("Échec volontaire de vérification KAN-17")


options = dict(schedule=None, catchup=False, max_active_runs=1,
               start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
               default_args=dict(on_failure_callback=alerte, retries=0))

with DAG("air_quality_backfill", params={
        "debut": Param(type="string", format="date"),
        "fin_exclue": Param(type="string", format="date")}, **options) as backfill:
    PythonOperator(task_id="recalculer", python_callable=rattraper)

with DAG("air_quality_alert_test", **options) as alerte_test:
    PythonOperator(task_id="echec_controle", python_callable=echec_controle)
