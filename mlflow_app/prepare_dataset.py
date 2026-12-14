import os
import sys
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
        password=os.getenv("POSTGRES_PASSWORD", "adminpassword"),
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


def prepare_features(mesures: pd.DataFrame) -> pd.DataFrame:
    mesures = mesures.copy()
    mesures["timestamp"] = pd.to_datetime(mesures["timestamp"], utc=True, format="mixed")
    mesures["timestamp"] = mesures["timestamp"].dt.floor("h")
    mesures = (
        mesures.groupby(["sensor_id", "timestamp"], as_index=False)[["pm2_5", "pm10"]]
        .mean()
    )

    pas = pd.Timedelta(hours=1)

    cibles = mesures[["sensor_id", "timestamp", "pm2_5"]].rename(
        columns={
            "timestamp": "timestamp_h1",
            "pm2_5": "pm2_5_h1",
        }
    )

    precedentes = mesures[["sensor_id", "timestamp", "pm2_5", "pm10"]].rename(
        columns={
            "pm2_5": "pm2_5_lag1",
            "pm10": "pm10_lag1",
        }
    )
    precedentes["timestamp"] = precedentes["timestamp"] + pas

    mesures["timestamp_h1"] = mesures["timestamp"] + pas
    dataset = mesures.merge(precedentes, on=["sensor_id", "timestamp"], validate="one_to_one")
    dataset = dataset.merge(cibles, on=["sensor_id", "timestamp_h1"], validate="one_to_one")

    dataset["pm2_5_diff1"] = dataset["pm2_5"] - dataset["pm2_5_lag1"]
    dataset["pm10_diff1"] = dataset["pm10"] - dataset["pm10_lag1"]
    dataset["hour"] = dataset["timestamp"].dt.hour
    dataset["dayofweek"] = dataset["timestamp"].dt.dayofweek

    return dataset.sort_values(["timestamp", "sensor_id"]).reset_index(drop=True)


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