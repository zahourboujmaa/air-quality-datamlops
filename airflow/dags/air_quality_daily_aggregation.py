from datetime import datetime, timedelta
import os
import psycopg2

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:
    class DAG:
        def __init__(self, *args, **kwargs):
            self.dag_id = kwargs.get('dag_id', 'dag')
        def __enter__(self):
            return self
        def __exit__(self, exc_type, exc_val, exc_tb):
            return False

    class PythonOperator:
        def __init__(self, *args, **kwargs):
            self.task_id = kwargs.get('task_id', 'task')
            self.python_callable = kwargs.get('python_callable')
        def __rshift__(self, other):
            return other

DB_CONFIG = {
    'host': os.getenv('POSTGRES_HOST', 'localhost'),
    'port': int(os.getenv('POSTGRES_PORT', '5432')),
    'dbname': os.getenv('POSTGRES_DB', 'air_quality_db'),
    'user': os.getenv('POSTGRES_USER', 'admin'),
    'password': os.getenv('POSTGRES_PASSWORD', 'adminpassword'),
}

def aggregate_rows(rows):
    grouped = {}
    for row in rows:
        ts = row['timestamp']
        day = ts.date() if hasattr(ts, 'date') else ts
        key = (day, row['sensor_id'])
        bucket = grouped.setdefault(key, {'pm2_5': [], 'pm10': [], 'anomalies': 0, 'source_rows': 0})
        bucket['pm2_5'].append(float(row['pm2_5']))
        bucket['pm10'].append(float(row['pm10']))
        if row.get('is_anomaly'):
            bucket['anomalies'] += 1
        bucket['source_rows'] += 1
    results = []
    for (summary_date, sensor_id), b in sorted(grouped.items()):
        avg_pm2_5 = sum(b['pm2_5']) / len(b['pm2_5']) if b['pm2_5'] else 0.0
        avg_pm10 = sum(b['pm10']) / len(b['pm10']) if b['pm10'] else 0.0
        results.append({
            'summary_date': summary_date,
            'sensor_id': sensor_id,
            'avg_pm2_5': avg_pm2_5,
            'avg_pm10': avg_pm10,
            'anomaly_count': b['anomalies'],
            'source_rows': b['source_rows'],
        })
    return results

def check_measurements(**context):
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            cur.execute('SELECT COUNT(*) FROM air_quality_measurements;')
            total = cur.fetchone()[0]
            if total == 0:
                raise ValueError('No rows found in air_quality_measurements.')
            context['ti'].xcom_push(key='total_rows', value=total)
    finally:
        conn.close()

def aggregate_air_quality(**context):
    total_rows = context['ti'].xcom_pull(key='total_rows', task_ids='check_measurements')
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            cur.execute('''
                CREATE TABLE IF NOT EXISTS air_quality_daily_summary (
                    summary_date DATE,
                    sensor_id VARCHAR(50),
                    avg_pm2_5 DOUBLE PRECISION,
                    avg_pm10 DOUBLE PRECISION,
                    anomaly_count INTEGER,
                    source_rows INTEGER,
                    PRIMARY KEY (summary_date, sensor_id)
                );
            ''')
            cur.execute('''
                INSERT INTO air_quality_daily_summary (
                    summary_date, sensor_id, avg_pm2_5, avg_pm10, anomaly_count, source_rows
                )
                SELECT
                    DATE(timestamp) AS summary_date,
                    sensor_id,
                    AVG(pm2_5) AS avg_pm2_5,
                    AVG(pm10) AS avg_pm10,
                    SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) AS anomaly_count,
                    %s AS source_rows
                FROM air_quality_measurements
                GROUP BY DATE(timestamp), sensor_id
                ON CONFLICT (summary_date, sensor_id) DO UPDATE SET
                    avg_pm2_5 = EXCLUDED.avg_pm2_5,
                    avg_pm10 = EXCLUDED.avg_pm10,
                    anomaly_count = EXCLUDED.anomaly_count,
                    source_rows = EXCLUDED.source_rows;
            ''', (total_rows,))
            conn.commit()
    finally:
        conn.close()

default_args = {
    'owner': 'member_2_airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

with DAG(
    dag_id='air_quality_daily_aggregation',
    default_args=default_args,
    description='Daily batch aggregation of air quality measurements from PostgreSQL',
    schedule='@daily',
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=['phase-2', 'airflow', 'air-quality'],
) as dag:
    t_check = PythonOperator(task_id='check_measurements', python_callable=check_measurements)
    t_aggregate = PythonOperator(task_id='aggregate_air_quality', python_callable=aggregate_air_quality)
    t_check >> t_aggregate
