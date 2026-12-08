import json
from datetime import timedelta
import joblib
import pandas as pd
import psycopg2
import mlflow
from mlflow.tracking import MlflowClient
from kafka import KafkaConsumer, KafkaProducer

# 1. الاتصال بقاعدة بيانات PostgreSQL
conn = psycopg2.connect(
    host="localhost",
    database="air_quality_db",
    user="admin",
    password="adminpassword",
    port="5432"
)
conn.autocommit = True
cur = conn.cursor()

# 2. إنشاء جدول القياسات وإضافة عمود Prevision H+1 تلقائياً
cur.execute("""
CREATE TABLE IF NOT EXISTS air_quality_measurements (
    id SERIAL PRIMARY KEY,
    sensor_id VARCHAR(20),
    timestamp TIMESTAMP,
    lat FLOAT,
    lon FLOAT,
    pm2_5 FLOAT,
    pm10 FLOAT,
    no2 FLOAT,
    o3 FLOAT,
    temperature FLOAT,
    humidity INT,
    is_anomaly BOOLEAN,
    predicted_pm25_h1 FLOAT
);
""")
cur.execute("""
ALTER TABLE air_quality_measurements 
ADD COLUMN IF NOT EXISTS predicted_pm25_h1 FLOAT;
""")

# 3. تحميل آخر موديل توقع (H+1) من MLflow
mlflow.set_tracking_uri("http://localhost:5000")
forecast_model = None

def load_model():
    global forecast_model
    try:
        client = MlflowClient()
        exp = client.get_experiment_by_name("Air_Quality_Forecasting")
        if exp:
            runs = client.search_runs(
                experiment_ids=[exp.experiment_id],
                filter_string="status = 'FINISHED' AND params.horizon_hours = '1'",
                order_by=["start_time DESC"],
                max_results=1
            )
            if runs:
                run_id = runs[0].info.run_id
                local_path = client.download_artifacts(run_id, "model/best_forecast_model.pkl")
                forecast_model = joblib.load(local_path)
                print(f"Modele de prevision charge depuis MLflow (run : {run_id[:8]}).")
    except Exception as e:
        forecast_model = None

load_model()
if forecast_model is None:
    print("Modele indisponible dans MLflow. Les previsions restent vides.")

def predict_hour(sensor_id, timestamp):
    # Les timestamps PostgreSQL sont stockés sans fuseau, en UTC.
    target_hour = pd.to_datetime(timestamp, utc=True).floor("h").tz_localize(None)
    previous_hour = target_hour - timedelta(hours=1)
    lag_hour = previous_hour - timedelta(hours=1)
    cur.execute(
        """
        SELECT date_trunc('hour', timestamp), AVG(pm2_5), AVG(pm10)
        FROM air_quality_measurements
        WHERE sensor_id = %s AND timestamp >= %s AND timestamp < %s
        GROUP BY 1
        ORDER BY 1;
        """,
        (sensor_id, lag_hour.to_pydatetime(), target_hour.to_pydatetime()),
    )
    rows = cur.fetchall()
    if len(rows) != 2:
        return None
    _, pm25_lag, pm10_lag = rows[0]
    _, pm25, pm10 = rows[1]
    if None in (pm25_lag, pm10_lag, pm25, pm10):
        return None

    features = pd.DataFrame([{
        "pm2_5": pm25,
        "pm10": pm10,
        "pm2_5_lag1": pm25_lag,
        "pm10_lag1": pm10_lag,
    }])
    return round(float(forecast_model.predict(features)[0]), 2)


msg_count = 0

consumer = KafkaConsumer(
    'raw_data',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='latest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Consumer ETL pret. En attente de mesures Kafka...")

for message in consumer:
    record = message.value
    msg_count += 1

    if forecast_model is None and msg_count % 20 == 0:
        load_model()

    sensor_id = record["sensor_id"]
    m = record.get("measurements", {})
    pm2_5 = float(m.get("pm2_5", 0))
    pm10 = float(m.get("pm10", 0))

    if pm2_5 < 0 or pm10 < 0:
        continue

    is_anomaly = bool(pm2_5 > 75.0 or pm10 > 150.0)
    predicted_h1 = None

    if forecast_model is not None:
        try:
            predicted_h1 = predict_hour(sensor_id, record["timestamp"])
        except Exception as exc:
            print(f"Prevision indisponible pour {sensor_id}: {exc}")

    record["predicted_pm25_h1"] = predicted_h1

    cur.execute("""
        INSERT INTO air_quality_measurements 
        (sensor_id, timestamp, lat, lon, pm2_5, pm10, no2, o3, temperature, humidity, is_anomaly, predicted_pm25_h1)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """, (
        sensor_id, record["timestamp"],
        record["location"]["lat"], record["location"]["lon"],
        pm2_5, pm10, m["no2"], m["o3"], m["temperature"], m["humidity"],
        is_anomaly, predicted_h1
    ))

    producer.send('processed_data', value=record)
    if is_anomaly:
        producer.send('anomalies', value=record)
        print(f"[ALERTE ANOMALIE] {sensor_id} -> PM2.5={pm2_5} | Prevision H+1={predicted_h1}")
    else:
        print(f"[MESURE ENREGISTREE] {sensor_id} -> PM2.5={pm2_5} | Prevision H+1={predicted_h1}")
