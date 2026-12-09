
import pandas as pd


# Seuils de detection utilises dans le projet
PM25_THRESHOLD = 75
PM10_THRESHOLD = 150


COLUMNS = [
    "sensor_id",
    "timestamp",
    "pm2_5",
    "pm10",
    "predicted_pm25_h1",
    "is_anomaly"
]


def to_dataframe(records):
    """Convertit les donnees JSON en DataFrame."""

    df = pd.DataFrame(records).reindex(columns=COLUMNS)

    df["timestamp"] = pd.to_datetime(
        df["timestamp"],
        errors="coerce"
    )

    numeric_columns = [
        "pm2_5",
        "pm10",
        "predicted_pm25_h1"
    ]

    for column in numeric_columns:
        df[column] = pd.to_numeric(
            df[column],
            errors="coerce"
        )

    df["is_anomaly"] = df["is_anomaly"].astype("boolean")

    return df.sort_values(
        "timestamp"
    ).reset_index(drop=True)


def compute_kpis(df):
    """Calcule les indicateurs du Dashboard."""

    total = len(df)
    anomalies = int(df["is_anomaly"].sum())
    known_flags = int(df["is_anomaly"].count())

    return {
        "total_measurements": total,

        "sensor_count": int(
            df["sensor_id"].nunique()
        ),

        "avg_pm25": round(
            df["pm2_5"].mean(), 2
        ),

        "avg_pm10": round(
            df["pm10"].mean(), 2
        ),

        "max_pm25": df["pm2_5"].max(),

        "max_pm10": df["pm10"].max(),

        "anomaly_count": anomalies,

        "anomaly_rate": round(
            anomalies / known_flags * 100, 2
        ) if known_flags else None,

        "available_predictions": int(
            df["predicted_pm25_h1"].notna().sum()
        )
    }


def get_sensor_summary(df):
    """Calcule les statistiques par capteur."""

    return df.groupby("sensor_id").agg(
        measurements=("sensor_id", "size"),
        avg_pm25=("pm2_5", "mean"),
        avg_pm10=("pm10", "mean"),
        max_pm25=("pm2_5", "max"),
        max_pm10=("pm10", "max"),
        anomalies=("is_anomaly", "sum")
    ).round(2).reset_index()


def check_data_quality(df):
    """Controle la qualite des donnees."""

    total = len(df)

    required_columns = [
        "sensor_id",
        "timestamp",
        "pm2_5",
        "pm10",
        "is_anomaly"
    ]

    missing_values = int(
        df[required_columns].isna().sum().sum()
    )

    duplicates = int(
        df.duplicated(
            subset=["sensor_id", "timestamp"]
        ).sum()
    )

    negative_values = int(
        (
            (df["pm2_5"] < 0) |
            (df["pm10"] < 0)
        ).sum()
    )

    inconsistent_values = int(
        (df["pm2_5"] > df["pm10"]).sum()
    )

    missing_predictions = int(
        df["predicted_pm25_h1"].isna().sum()
    )

    completeness = (
        1 - missing_values /
        (total * len(required_columns))
    ) * 100 if total else None

    return {
        "total_records": total,
        "missing_values": missing_values,
        "duplicates": duplicates,
        "negative_values": negative_values,
        "inconsistent_values": inconsistent_values,
        "missing_predictions": missing_predictions,
        "completeness": (
            round(completeness, 2)
            if completeness is not None else None
        )
    }
