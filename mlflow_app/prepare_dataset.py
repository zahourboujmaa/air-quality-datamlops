import os
import sys
import pandas as pd
import psycopg2

# تثبيت ترميز UTF-8 لتفادي أخطاء الطباعة في Windows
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
        ORDER BY timestamp ASC;
    """
    try:
        with conn.cursor() as cursor:
            cursor.execute(query)
            return pd.DataFrame(cursor.fetchall(), columns=[col.name for col in cursor.description])
    finally:
        conn.close()


def prepare_features(mesures: pd.DataFrame, freq: str = "min") -> pd.DataFrame:
    mesures = mesures.copy()
    mesures["timestamp"] = pd.to_datetime(mesures["timestamp"], utc=True, format="mixed")
    mesures["timestamp"] = mesures["timestamp"].dt.floor(freq)
    mesures = mesures.groupby(["sensor_id", "timestamp"], as_index=False)[["pm2_5", "pm10"]].mean()

    pas = pd.Timedelta(minutes=1) if freq == "min" else pd.Timedelta(hours=1)

    cibles = mesures[["sensor_id", "timestamp", "pm2_5"]].rename(columns={
        "timestamp": "timestamp_h1",
        "pm2_5": "pm2_5_h1",
    })

    precedentes = mesures[["sensor_id", "timestamp", "pm2_5", "pm10"]].rename(columns={
        "pm2_5": "pm2_5_lag1",
        "pm10": "pm10_lag1",
    })
    precedentes["timestamp"] = precedentes["timestamp"] + pas

    mesures["timestamp_h1"] = mesures["timestamp"] + pas
    dataset = mesures.merge(precedentes, on=["sensor_id", "timestamp"], validate="one_to_one")
    dataset = dataset.merge(cibles, on=["sensor_id", "timestamp_h1"], validate="one_to_one")

    return dataset.sort_values(["timestamp", "sensor_id"]).reset_index(drop=True)


def build_dataset(csv_path: str = "historique_simule.csv") -> pd.DataFrame:
    try:
        mesures_pg = load_from_postgres()
        dataset_pg = prepare_features(mesures_pg, freq="min")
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
        mesures_csv = pd.read_csv(csv_path)
        dataset_csv = prepare_features(mesures_csv, freq="h")
        print(f"Dataset construit depuis CSV : {len(dataset_csv)} lignes.")
        return dataset_csv


if __name__ == "__main__":
    dataset = build_dataset("historique_simule.csv")
    print("Nombre de lignes pretes :", len(dataset))
    colonnes = ["sensor_id", "timestamp", "pm2_5_lag1", "pm2_5", "pm2_5_h1"]
    print(dataset[colonnes].head().to_string(index=False))