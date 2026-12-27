import math
import os
from contextlib import asynccontextmanager, closing
import sys
import subprocess
from tempfile import TemporaryDirectory
from typing import Optional
import psycopg2
from psycopg2.extras import RealDictCursor
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

# Force UTF-8 encoding on Windows to prevent UnicodeEncodeError during /retrain
os.environ["PYTHONUTF8"] = "1"
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")

DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "air_quality_db"),
    "user": os.getenv("POSTGRES_USER", "admin"),
    "password": os.getenv("POSTGRES_PASSWORD", "adminpassword"),
}


def get_db_connection():
    return psycopg2.connect(**DB_CONFIG, cursor_factory=RealDictCursor)


@asynccontextmanager
async def lifespan(app):
    with closing(get_db_connection()) as conn, conn:
        with conn.cursor() as cursor:
            cursor.execute("""
                ALTER TABLE IF EXISTS air_quality_measurements
                ADD COLUMN IF NOT EXISTS predicted_pm25_h1 DOUBLE PRECISION,
                ADD COLUMN IF NOT EXISTS ingestion_time TIMESTAMPTZ,
                ADD COLUMN IF NOT EXISTS processing_time TIMESTAMPTZ,
                ADD COLUMN IF NOT EXISTS latency_ms DOUBLE PRECISION
            """)
    yield


app = FastAPI(
    title="Air Quality MLOps API",
    description="API de consultation des mesures, anomalies et prévisions PM2.5 (H+1)",
    version="1.0.0",
    lifespan=lifespan,
)

import os as configuration_kan22
if configuration_kan22.getenv("KAN22_ACTIF") == "1":
    from api_kan22 import routeur
    app.include_router(routeur)


@app.get("/")
def root():
    return {
        "status": "online",
        "service": "Air Quality MLOps API",
        "endpoints": [
            "/measurements",
            "/predictions/latest",
            "/predict",
            "/anomalies",
            "/retrain",
        ],
    }


@app.get("/measurements")
def get_measurements(
    sensor_id: Optional[str] = Query(None, description="Filtrer par capteur (ex: CAP_001)"),
    limit: int = Query(20, ge=1, le=200),
):
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        if sensor_id:
            cur.execute(
                """
                SELECT sensor_id, timestamp, pm2_5, pm10, predicted_pm25_h1, is_anomaly, ingestion_time, processing_time, latency_ms
                FROM air_quality_measurements
                WHERE sensor_id = %s
                ORDER BY timestamp DESC
                LIMIT %s;
                """,
                (sensor_id, limit),
            )
        else:
            cur.execute(
                """
                SELECT sensor_id, timestamp, pm2_5, pm10, predicted_pm25_h1, is_anomaly, ingestion_time, processing_time, latency_ms
                FROM air_quality_measurements
                ORDER BY timestamp DESC
                LIMIT %s;
                """,
                (limit,),
            )
        rows = cur.fetchall()
        cur.close()
        conn.close()
        return {"count": len(rows), "measurements": rows}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Erreur base de données: {str(e)}")


@app.get("/predictions/latest")
def get_latest_predictions():
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute(
            """
            SELECT DISTINCT ON (sensor_id)
                sensor_id,
                timestamp,
                pm2_5,
                pm10,
                predicted_pm25_h1,
                is_anomaly, ingestion_time, processing_time, latency_ms
            FROM air_quality_measurements
            ORDER BY sensor_id, timestamp DESC;
            """
        )
        rows = cur.fetchall()
        cur.close()
        conn.close()
        return {"sensors": rows}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Erreur lors de la récupération des prévisions: {str(e)}")


@app.get("/anomalies")
def get_anomalies(limit: int = Query(20, ge=1, le=200)):
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute(
            """
            SELECT sensor_id, timestamp, pm2_5, pm10, predicted_pm25_h1, is_anomaly
            FROM air_quality_measurements
            WHERE is_anomaly = TRUE
            ORDER BY timestamp DESC
            LIMIT %s;
            """,
            (limit,),
        )
        rows = cur.fetchall()
        cur.close()
        conn.close()
        return {"count": len(rows), "anomalies": rows}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Erreur lors de la récupération des anomalies: {str(e)}")


class ForecastInput(BaseModel):
    pm2_5: float = Field(ge=0, allow_inf_nan=False)
    pm10: float = Field(ge=0, allow_inf_nan=False)
    pm2_5_lag1: float = Field(ge=0, allow_inf_nan=False)
    pm10_lag1: float = Field(ge=0, allow_inf_nan=False)


@app.post("/predict")
def predict_forecast(measurements: ForecastInput):
    import joblib
    import mlflow
    import pandas as pd
    from mlflow.tracking import MlflowClient

    model_name = os.getenv("MLFLOW_MODEL_NAME", "pm25-h1")
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000"))
    client = MlflowClient()

    try:
        version = client.get_model_version_by_alias(model_name, "champion")
        if version.status != "READY":
            raise ValueError("La version active du modèle n'est pas prête.")
        with TemporaryDirectory() as directory:
            artifact = client.download_artifacts(
                version.run_id, "model/best_forecast_model.pkl", dst_path=directory
            )
            model = joblib.load(artifact)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Modèle actif indisponible.") from exc

    features = pd.DataFrame([{
        "pm2_5": measurements.pm2_5,
        "pm10": measurements.pm10,
        "pm2_5_lag1": measurements.pm2_5_lag1,
        "pm10_lag1": measurements.pm10_lag1,
    }])
    prediction = float(model.predict(features)[0])
    if not math.isfinite(prediction):
        raise HTTPException(status_code=500, detail="Prévision PM2.5 invalide.")
    return {
        "predicted_pm25_h1": prediction,
        "model_name": version.name,
        "model_version": version.version,
    }


@app.post("/retrain")
def trigger_retrain():
    try:
        env = os.environ.copy()
        env["PYTHONUTF8"] = "1"
        result = subprocess.run(
            [sys.executable, "mlflow_app/train.py"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            env=env,
            check=True,
        )
        return {
            "status": "success",
            "message": "Réentraînement terminé et nouveau modèle enregistré dans MLflow.",
            "logs": result.stdout.strip().splitlines()[-10:],
        }
    except subprocess.CalledProcessError as e:
        error_msg = e.stderr or e.stdout or str(e)
        raise HTTPException(status_code=500, detail=f"Erreur lors de l'entraînement: {error_msg}")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Erreur inattendue: {str(e)}")

# KAN-24 monitoring routes
from api.monitoring_kan24 import router as kan24_router
app.include_router(kan24_router)
