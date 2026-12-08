import os
import subprocess
from typing import Optional
import psycopg2
from psycopg2.extras import RealDictCursor
from fastapi import FastAPI, HTTPException, Query

app = FastAPI(
    title="Air Quality MLOps API",
    description="API de consultation des mesures, anomalies et prévisions PM2.5 (H+1)",
    version="1.0.0"
)

def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        database=os.getenv("POSTGRES_DB", "air_quality_db"),
        user=os.getenv("POSTGRES_USER", "admin"),
        password=os.getenv("POSTGRES_PASSWORD", "adminpassword"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        cursor_factory=RealDictCursor
    )

@app.get("/")
def root():
    return {"status": "online", "service": "Air Quality MLOps API"}

@app.get("/measurements")
def get_measurements(
    sensor_id: Optional[str] = Query(None, description="Filtrer par capteur (ex: CAP_001)"),
    limit: int = Query(20, ge=1, le=500)
):
    conn = get_db_connection()
    cur = conn.cursor()
    if sensor_id:
        cur.execute("""
            SELECT * FROM air_quality_measurements
            WHERE sensor_id = %s
            ORDER BY timestamp DESC LIMIT %s;
        """, (sensor_id, limit))
    else:
        cur.execute("""
            SELECT * FROM air_quality_measurements
            ORDER BY timestamp DESC LIMIT %s;
        """, (limit,))
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return {"count": len(rows), "data": rows}

@app.get("/predictions/latest")
def get_latest_predictions():
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("""
        SELECT DISTINCT ON (sensor_id)
            sensor_id, timestamp, pm2_5, pm10, predicted_pm25_h1, is_anomaly
        FROM air_quality_measurements
        ORDER BY sensor_id, timestamp DESC;
    """)
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return {"sensors": rows}

@app.get("/anomalies")
def get_anomalies(limit: int = Query(20, ge=1, le=200)):
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("""
        SELECT * FROM air_quality_measurements
        WHERE is_anomaly = TRUE
        ORDER BY timestamp DESC LIMIT %s;
    """, (limit,))
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return {"count": len(rows), "anomalies": rows}

@app.post("/retrain")
def trigger_retrain():
    try:
        result = subprocess.run(
            ["python", "mlflow_app/train.py"],
            capture_output=True,
            text=True,
            check=True
        )
        return {
            "status": "success",
            "message": "Modèle réentraîné et enregistré dans MLflow.",
            "logs": result.stdout
        }
    except subprocess.CalledProcessError as e:
        raise HTTPException(status_code=500, detail=f"Erreur lors de l'entraînement: {e.stderr}")