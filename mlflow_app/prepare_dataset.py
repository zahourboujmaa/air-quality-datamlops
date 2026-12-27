import os
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from kan16 import entrainement
import pandas as pd
import psycopg2

os.environ["PYTHONUTF8"] = "1"
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")


def load_from_postgres() -> pd.DataFrame:
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        database=os.getenv("POSTGRES_DB", "air_quality_db"),
        user=os.getenv("POSTGRES_USER", "admin"),
        password=os.getenv("POSTGRES_PASSWORD") or os.getenv("PGPASSWORD"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
    )
    query = """
        SELECT sensor_id, timestamp, pm2_5, pm10
        FROM air_quality_measurements
        WHERE timestamp < date_trunc('hour', CURRENT_TIMESTAMP AT TIME ZONE 'UTC')
        ORDER BY timestamp ASC;
    """
    try:
        with conn.cursor() as cursor:
            cursor.execute(query)
            return pd.DataFrame(
                cursor.fetchall(),
                columns=[col.name for col in cursor.description],
            )
    finally:
        conn.close()


def prepare_features(mesures: pd.DataFrame, instant=None) -> pd.DataFrame:
    colonnes = ["sensor_id", "timestamp", "pm2_5", "pm10"]
    lignes = mesures[colonnes].itertuples(index=False, name=None)
    return entrainement(lignes, pd.Timestamp.now(tz="UTC") if instant is None else instant)


def build_dataset() -> pd.DataFrame:
    dataset = prepare_features(load_from_postgres())
    heures = dataset["timestamp"].nunique()
    if heures < 10:
        raise ValueError(
            f"PostgreSQL : {heures} heure(s) exploitable(s) pour H+1, 10 requises."
        )
    print(f"Dataset PostgreSQL : {len(dataset)} lignes, {heures} heures exploitables.")
    return dataset


if __name__ == "__main__":
    dataset = build_dataset()
    print("Nombre de lignes pretes :", len(dataset))
    colonnes = [
        "sensor_id",
        "timestamp",
        "hour",
        "dayofweek",
        "pm2_5_lag1",
        "pm2_5",
        "pm2_5_diff1",
        "pm2_5_h1",
    ]
    print(dataset[colonnes].head().to_string(index=False))