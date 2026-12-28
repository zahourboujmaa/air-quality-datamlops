"""Agrégation quotidienne et tests de calcul indépendants du planificateur."""
from datetime import datetime, timedelta, timezone
import os
from math import isfinite
from importlib.util import find_spec


def aggregate_rows(rows):
    grouped = {}
    for row in rows:
        ts = row['timestamp']
        if isinstance(ts, datetime) and ts.tzinfo:
            ts = ts.astimezone(timezone.utc)
        day = ts.date() if hasattr(ts, 'date') else ts
        key = (day, row['sensor_id'])
        bucket = grouped.setdefault(key, {'pm2_5': [], 'pm10': [], 'anomalies': 0, 'source_rows': 0})
        for champ in ('pm2_5', 'pm10'):
            valeur = row.get(champ)
            if type(valeur) not in (int, float) or not isfinite(valeur) or valeur < 0:
                raise ValueError(f"Particule obligatoire absente ou invalide : {champ}")
            bucket[champ].append(float(valeur))
        if row.get('is_anomaly'):
            bucket['anomalies'] += 1
        bucket['source_rows'] += 1
    results = []
    for (summary_date, sensor_id), b in sorted(grouped.items()):
        avg_pm2_5 = sum(b['pm2_5']) / len(b['pm2_5'])
        avg_pm10 = sum(b['pm10']) / len(b['pm10'])
        results.append({
            'summary_date': summary_date,
            'sensor_id': sensor_id,
            'avg_pm2_5': avg_pm2_5,
            'avg_pm10': avg_pm10,
            'peak_pm2_5': max(b['pm2_5']),
            'peak_pm10': max(b['pm10']),
            'anomaly_count': b['anomalies'],
            'source_rows': b['source_rows'],
        })
    return results


# Sans le paquet Apache Airflow, seuls les calculs purs restent importables.
if find_spec("airflow") is not None and find_spec("airflow").origin:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
    from airflow.sensors.python import PythonSensor
    from air_quality_batch import alerte, nouvelles, terminee, verifier, quotidien

    with DAG("air_quality_daily_aggregation", schedule="@daily", catchup=False,
             start_date=datetime(2024, 1, 1, tzinfo=timezone.utc), max_active_runs=1,
             default_args=dict(on_failure_callback=alerte, retries=1,
                               retry_delay=timedelta(minutes=2))) as dag:
        options = dict(mode="reschedule", poke_interval=60,
                       timeout=int(os.getenv("AIR_QUALITY_TIMEOUT", "3600")), retries=0)
        donnees = PythonSensor(task_id="attendre_mesures", python_callable=nouvelles, **options)
        fin = PythonSensor(task_id="attendre_traitement", python_callable=terminee, **options)
        controle = PythonOperator(task_id="check_measurements", python_callable=verifier)
        calcul = PythonOperator(task_id="aggregate_air_quality", python_callable=quotidien)
        donnees >> fin >> controle >> calcul
