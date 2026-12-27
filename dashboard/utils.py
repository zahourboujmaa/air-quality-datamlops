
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
    "is_anomaly",
    "ingestion_time",
    "processing_time",
    "latency_ms"
]


def to_dataframe(records):
    """Convertit les donnees JSON en DataFrame."""

    df = pd.DataFrame(records).reindex(columns=COLUMNS)

    for column in ("timestamp", "ingestion_time", "processing_time"):
        df[column] = parse_utc(df[column])

    numeric_columns = [
        "pm2_5",
        "pm10",
        "predicted_pm25_h1",
        "latency_ms"
    ]

    for column in numeric_columns:
        df[column] = pd.to_numeric(
            df[column],
            errors="coerce"
        )

    df["is_anomaly"] = df["is_anomaly"].astype("boolean")

    return df.sort_values("timestamp", kind="stable").reset_index(drop=True)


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


def required_missing(df):
    """Indique les champs obligatoires manquants pour chaque mesure."""
    return df[["sensor_id", "timestamp", "pm2_5", "pm10", "is_anomaly"]].isna()


def check_data_quality(df):
    """Contrôle la qualité des données."""
    total = len(df)
    missing = required_missing(df)
    missing_values = int(missing.sum().sum())

    duplicates = int(
        duplicate_measurement_mask(df).sum()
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
        missing.size
    ) * 100 if total else None

    return {
        "total_records": total,
        "missing_values": missing_values,
        "complete_records_pct": round(100 * (~missing.any(axis=1)).mean(), 2) if total else None,
        "duplicates": duplicates,
        "negative_values": negative_values,
        "inconsistent_values": inconsistent_values,
        "missing_predictions": missing_predictions,
        "completeness": (
            round(completeness, 2)
            if completeness is not None else None
        )
    }

def parse_utc(values):
    """Accepte les timestamps ISO mixtes; les dates naïves sont en UTC (KAN-14)."""
    return pd.to_datetime(values, format="mixed", errors="coerce", utc=True)


def duplicate_measurement_mask(df):
    """Seules les clés valides peuvent former un doublon; garder la première."""
    keys = pd.DataFrame({"sensor_id": df["sensor_id"], "timestamp": parse_utc(df["timestamp"])})
    valid = keys["sensor_id"].notna() & keys["sensor_id"].astype("string").str.strip().ne("").fillna(False) & keys["timestamp"].notna()
    return valid & keys.duplicated(subset=["sensor_id", "timestamp"], keep="first")


def valid_latencies(df):
    raw = df.get("latency_ms", pd.Series(index=df.index, dtype=float))
    values = pd.to_numeric(raw, errors="coerce")
    return values[values.notna() & (values >= 0) & (values < float("inf"))]


def monitoring_metrics(df, now=None, threshold=120):
    """Indicateurs calculés sans Streamlit, sur la fenêtre sélectionnée."""
    latest = parse_utc(df["timestamp"]).max()
    now = pd.Timestamp.now(tz="UTC") if now is None else pd.Timestamp(now)
    now = now.tz_localize("UTC") if now.tzinfo is None else now.tz_convert("UTC")
    freshness = (now - latest).total_seconds() if pd.notna(latest) else None
    latencies = valid_latencies(df)
    state = ("unavailable" if freshness is None else "future" if freshness < 0
             else "stale" if freshness > threshold else "fresh")
    return dict(latest=latest, freshness_s=freshness, freshness_state=state,
                mean_ms=float(latencies.mean()) if len(latencies) else None,
                p95_ms=float(latencies.quantile(.95, interpolation="linear")) if len(latencies) else None,
                coverage_pct=100 * len(latencies) / len(df) if len(df) else None,
                valid_count=len(latencies), total=len(df))
