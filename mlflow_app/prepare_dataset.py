import os
import sys
import pandas as pd
from sqlalchemy import create_engine

# تثبيت ترميز UTF-8 لتفادي أخطاء الطباعة في Windows
os.environ["PYTHONUTF8"] = "1"
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")

DB_USER = os.getenv("POSTGRES_USER", "admin")
DB_PASS = os.getenv("POSTGRES_PASSWORD", "adminpassword")
DB_HOST = os.getenv("POSTGRES_HOST", "localhost")
DB_PORT = os.getenv("POSTGRES_PORT", "5432")
DB_NAME = os.getenv("POSTGRES_DB", "air_quality_db")

DATABASE_URL = f"postgresql+psycopg2://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"


def create_features(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    # تجميع القياسات حسب الدقيقة (بدلاً من الساعة)
    df["timestamp"] = df["timestamp"].dt.floor("min")

    df = (
        df.groupby(["sensor_id", "timestamp"], as_index=False)
        .agg({"pm2_5": "mean", "pm10": "mean"})
        .sort_values(["sensor_id", "timestamp"])
    )

    # إنشاء المتغيرات الزمنية (Lag features) والهدف (الخطوة الزمنية المقبلة)
    df["pm2_5_lag1"] = df.groupby("sensor_id")["pm2_5"].shift(1)
    df["pm2_5_lag2"] = df.groupby("sensor_id")["pm2_5"].shift(2)
    df["pm10_lag1"] = df.groupby("sensor_id")["pm10"].shift(1)
    df["target_pm25_next"] = df.groupby("sensor_id")["pm2_5"].shift(-1)

    df = df.dropna().reset_index(drop=True)
    return df


def build_dataset(csv_path: str = "data/air_quality_fallback.csv") -> pd.DataFrame:
    try:
        engine = create_engine(DATABASE_URL)
        query = """
            SELECT sensor_id, timestamp, pm2_5, pm10
            FROM air_quality_measurements
            ORDER BY timestamp ASC;
        """
        df_pg = pd.read_sql(query, engine)
        dataset_pg = create_features(df_pg)

        # اشتراط 15 دقيقة مختلفة على الأقل للتدريب من قاعدة البيانات
        if dataset_pg["timestamp"].nunique() < 15:
            raise ValueError(
                f"Seulement {dataset_pg['timestamp'].nunique()} minute(s) disponible(s) dans PostgreSQL (15 requises)"
            )

        print(f"Dataset construit depuis PostgreSQL : {len(dataset_pg)} lignes ({dataset_pg['timestamp'].nunique()} minutes).")
        return dataset_pg

    except Exception as e:
        print(f"[INFO] {e} -> Bascule vers le fichier CSV de secours : {csv_path}")
        if not os.path.exists(csv_path):
            raise FileNotFoundError(f"Fichier CSV introuvable : {csv_path}")
        df_csv = pd.read_csv(csv_path)
        dataset_csv = create_features(df_csv)
        print(f"Dataset construit depuis CSV : {len(dataset_csv)} lignes.")
        return dataset_csv


if __name__ == "__main__":
    data = build_dataset()
    print(data.head())