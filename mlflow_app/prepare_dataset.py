import pandas as pd


def build_dataset(csv_path):
    mesures = pd.read_csv(csv_path)
    mesures["timestamp"] = pd.to_datetime(mesures["timestamp"], utc=True)

    une_heure = pd.Timedelta(hours=1)

    cibles = mesures[["sensor_id", "timestamp", "pm2_5"]].rename(columns={
        "timestamp": "timestamp_h1",
        "pm2_5": "pm2_5_h1",
    })

    precedentes = mesures[["sensor_id", "timestamp", "pm2_5", "pm10"]].rename(
        columns={"pm2_5": "pm2_5_lag1", "pm10": "pm10_lag1"}
    )
    # Une mesure de 00:00 devient la valeur precedente pour 01:00.
    precedentes["timestamp"] = precedentes["timestamp"] + une_heure

    mesures["timestamp_h1"] = mesures["timestamp"] + une_heure
    dataset = mesures.merge(precedentes, on=["sensor_id", "timestamp"], validate="one_to_one")
    dataset = dataset.merge(cibles, on=["sensor_id", "timestamp_h1"], validate="one_to_one")

    return dataset.sort_values(["timestamp", "sensor_id"]).reset_index(drop=True)


if __name__ == "__main__":
    dataset = build_dataset("historique_simule.csv")
    print("Nombre de lignes pretes :", len(dataset))
    colonnes = ["timestamp", "pm2_5_lag1", "pm2_5", "pm2_5_h1"]
    exemple = dataset.loc[dataset["sensor_id"] == "CAP_001", colonnes]
    print(exemple.head().to_string(index=False))
