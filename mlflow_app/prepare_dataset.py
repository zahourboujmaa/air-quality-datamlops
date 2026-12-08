import os
import pandas as pd
import psycopg2

def load_from_postgres():
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        database=os.getenv("POSTGRES_DB", "air_quality_db"),
        user=os.getenv("POSTGRES_USER", "admin"),
        password=os.getenv("POSTGRES_PASSWORD", "adminpassword"),
        port=os.getenv("POSTGRES_PORT", "5432")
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
            return pd.DataFrame(cursor.fetchall(), columns=[col.name for col in cursor.description])
    finally:
        conn.close()

def prepare_features(mesures):
    mesures = mesures.copy()
    mesures["timestamp"] = pd.to_datetime(mesures["timestamp"], utc=True, format="mixed")
    mesures["timestamp"] = mesures["timestamp"].dt.floor("h")
    mesures = mesures.groupby(["sensor_id", "timestamp"], as_index=False)[["pm2_5", "pm10"]].mean()

    une_heure = pd.Timedelta(hours=1)

    cibles = mesures[["sensor_id", "timestamp", "pm2_5"]].rename(columns={
        "timestamp": "timestamp_h1",
        "pm2_5": "pm2_5_h1",
    })

    precedentes = mesures[["sensor_id", "timestamp", "pm2_5", "pm10"]].rename(
        columns={"pm2_5": "pm2_5_lag1", "pm10": "pm10_lag1"}
    )
    precedentes["timestamp"] = precedentes["timestamp"] + une_heure

    mesures["timestamp_h1"] = mesures["timestamp"] + une_heure
    dataset = mesures.merge(precedentes, on=["sensor_id", "timestamp"], validate="one_to_one")
    dataset = dataset.merge(cibles, on=["sensor_id", "timestamp_h1"], validate="one_to_one")

    return dataset.sort_values(["timestamp", "sensor_id"]).reset_index(drop=True)

def build_dataset(csv_path="historique_simule.csv"):
    try:
        mesures_pg = load_from_postgres()
        dataset_pg = prepare_features(mesures_pg)
        if dataset_pg["timestamp"].nunique() < 10:
            raise ValueError(f"Seulement {dataset_pg['timestamp'].nunique()} heure(s) disponible(s) dans PostgreSQL (10 requises)")
        print(f"Dataset construit depuis PostgreSQL : {len(dataset_pg)} lignes.")
        return dataset_pg
    except Exception as e:
        print(f"[INFO] {e} -> Bascule vers le fichier CSV de secours : {csv_path}")
        mesures_csv = pd.read_csv(csv_path)
        return prepare_features(mesures_csv)


if __name__ == "__main__":
    dataset = build_dataset("historique_simule.csv")
    print("Nombre de lignes pretes :", len(dataset))
    colonnes = ["sensor_id", "timestamp", "pm2_5_lag1", "pm2_5", "pm2_5_h1"]
    print(dataset[colonnes].head().to_string(index=False))
