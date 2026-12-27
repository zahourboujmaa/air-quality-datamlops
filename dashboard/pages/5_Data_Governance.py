
import os
from datetime import datetime

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go

# Configuration de la connexion MLflow
os.environ["MLFLOW_HTTP_REQUEST_TIMEOUT"] = "3"
os.environ["MLFLOW_HTTP_REQUEST_MAX_RETRIES"] = "0"

from mlflow.tracking import MlflowClient
from streamlit_autorefresh import st_autorefresh

from api_client import get_measurements, get_api_status
from utils import to_dataframe


# ==========================================
# CONFIGURATION
# ==========================================

st.set_page_config(
    page_title="Data Governance",
    page_icon="🛡️",
    layout="wide"
)

MLFLOW_URI = os.getenv(
    "MLFLOW_TRACKING_URI",
    "http://localhost:5000"
)

EXPERIMENT_NAME = "Air_Quality_Forecasting"


# ==========================================
# SIDEBAR
# ==========================================

st.sidebar.header("Configuration Governance")

limit = st.sidebar.slider(
    "Nombre de mesures à contrôler",
    min_value=20,
    max_value=200,
    value=200,
    step=20
)

auto_refresh = st.sidebar.checkbox(
    "Actualisation automatique",
    value=True
)

interval = st.sidebar.selectbox(
    "Intervalle d'actualisation",
    [5, 10, 15, 30, 60],
    index=2,
    format_func=lambda x: f"{x} secondes"
)

if auto_refresh:
    st_autorefresh(
        interval=interval * 1000,
        key="governance_refresh"
    )

st.sidebar.button("Actualiser maintenant")


# ==========================================
# TITRE
# ==========================================

st.title("🛡️ Data Governance Center")

st.caption(
    "Qualité, traçabilité, documentation "
    "et gouvernance des données"
)

st.caption(
    f"Dernière actualisation : "
    f"{datetime.now().strftime('%H:%M:%S')}"
)


# ==========================================
# RECUPERATION DES DONNEES
# ==========================================

try:
    api_status = get_api_status()
    df = pd.DataFrame(get_measurements(limit))

except Exception as e:
    st.error(f"Erreur de connexion à l'API : {e}")
    st.stop()

if df.empty:
    st.warning("Aucune donnée disponible.")
    st.stop()

if api_status.get("status") == "online":
    st.success("API connectée — Service opérationnel")

required_columns = [
    "sensor_id",
    "timestamp",
    "pm2_5",
    "pm10",
    "is_anomaly"
]

expected_columns = required_columns + [
    "predicted_pm25_h1"
]

for column in expected_columns:
    if column not in df.columns:
        df[column] = None

for column in [
    "pm2_5",
    "pm10",
    "predicted_pm25_h1"
]:
    df[column] = pd.to_numeric(
        df[column],
        errors="coerce"
    )

df["timestamp"] = pd.to_datetime(
    df["timestamp"],
    errors="coerce", utc=True
)

sensors = sorted(
    df["sensor_id"].dropna().unique().tolist()
)

selected_sensors = st.multiselect(
    "Capteurs à contrôler",
    sensors,
    default=sensors
)

# Conserver les identifiants manquants lorsque
# tous les capteurs sont sélectionnés.
if set(selected_sensors) != set(sensors):
    df = df[
        df["sensor_id"].isin(selected_sensors)
    ].copy()

if df.empty:
    st.warning("Aucune mesure pour cette sélection.")
    st.stop()

total = len(df)

st.caption(
    f"Périmètre du contrôle : {total} mesures "
    "récentes récupérées via FastAPI."
)


# ==========================================
# CONTROLES DE QUALITE
# ==========================================

missing_mask = df[
    required_columns
].isna().any(axis=1)

duplicate_mask = df.duplicated(
    subset=["sensor_id", "timestamp"],
    keep="first"
)

negative_mask = (
    (df["pm2_5"] < 0)
    | (df["pm10"] < 0)
)

inconsistent_mask = (
    df["pm2_5"] > df["pm10"]
)

missing_prediction_mask = (
    df["predicted_pm25_h1"].isna()
)

missing_records = int(missing_mask.sum())
duplicates = int(duplicate_mask.sum())
negative_values = int(negative_mask.sum())
inconsistent_values = int(inconsistent_mask.sum())

missing_predictions = int(
    missing_prediction_mask.sum()
)

available_predictions = (
    total - missing_predictions
)

completeness = (
    1 - missing_records / total
) * 100

uniqueness = (
    1 - duplicates / total
) * 100

# Les mesures manquantes ne sont pas
# considérées comme valides ou cohérentes.

pollutants_available = df[
    ["pm2_5", "pm10"]
].notna().all(axis=1)

validity = (
    (pollutants_available & ~negative_mask).sum()
    / total * 100
)

consistency = (
    (pollutants_available & ~inconsistent_mask).sum()
    / total * 100
)

prediction_coverage = (
    available_predictions / total * 100
)

quality_score = (
    completeness
    + uniqueness
    + validity
    + consistency
) / 4


# ==========================================
# INDICATEURS GLOBAUX
# ==========================================

st.subheader("Indicateurs de gouvernance")

c1, c2, c3, c4 = st.columns(4)

c1.metric(
    "Mesures contrôlées",
    total
)

c2.metric(
    "Data Quality Score",
    f"{quality_score:.1f} %"
)

c3.metric(
    "Complétude",
    f"{completeness:.1f} %"
)

c4.metric(
    "Couverture ML",
    f"{prediction_coverage:.1f} %"
)

if quality_score >= 95:
    st.success(
        "Niveau de qualité élevé selon "
        "les règles internes du projet."
    )

elif quality_score >= 80:
    st.warning(
        "Qualité acceptable — Des corrections "
        "restent nécessaires."
    )

else:
    st.error(
        "Qualité insuffisante selon "
        "les règles internes du projet."
    )

st.caption(
    "Score interne : moyenne à poids égaux "
    "de la complétude, de l'unicité, "
    "de la validité et de la cohérence."
)

st.divider()


# ==========================================
# DATA QUALITY SCORE
# ==========================================

st.subheader("🎯 Data Quality Score")

left, right = st.columns([1, 1])

with left:

    gauge = go.Figure(
        go.Indicator(
            mode="gauge+number",
            value=quality_score,
            number={"suffix": "%"},
            title={"text": "Qualité globale"},
            gauge={
                "axis": {"range": [0, 100]},
                "bar": {"color": "#38BDF8"},
                "steps": [
                    {
                        "range": [0, 80],
                        "color": "#7F1D1D"
                    },
                    {
                        "range": [80, 95],
                        "color": "#854D0E"
                    },
                    {
                        "range": [95, 100],
                        "color": "#14532D"
                    }
                ]
            }
        )
    )

    gauge.update_layout(
        template="plotly_dark",
        height=350,
        margin=dict(l=30, r=30, t=60, b=30)
    )

    st.plotly_chart(
        gauge,
        use_container_width=True
    )

quality_df = pd.DataFrame({
    "Dimension": [
        "Complétude",
        "Unicité",
        "Validité",
        "Cohérence"
    ],
    "Score": [
        completeness,
        uniqueness,
        validity,
        consistency
    ]
})

with right:

    fig = px.bar(
        quality_df,
        x="Score",
        y="Dimension",
        orientation="h",
        text_auto=".1f",
        template="plotly_dark",
        color="Score",
        color_continuous_scale=[
            "#EF4444",
            "#F59E0B",
            "#22C55E"
        ],
        range_color=[0, 100]
    )

    fig.update_layout(
        height=350,
        xaxis_range=[0, 105],
        xaxis_title="Score (%)",
        yaxis_title="",
        coloraxis_showscale=False
    )

    st.plotly_chart(
        fig,
        use_container_width=True
    )

st.divider()


# ==========================================
# RAPPORT DES CONTROLES
# ==========================================

st.subheader("🔍 Résultats des contrôles")

checks = pd.DataFrame({
    "Contrôle": [
        "Mesures incomplètes",
        "Doublons",
        "Valeurs négatives",
        "Incohérences PM2.5 / PM10",
        "Prévisions manquantes"
    ],
    "Nombre": [
        missing_records,
        duplicates,
        negative_values,
        inconsistent_values,
        missing_predictions
    ]
})

checks["Taux (%)"] = (
    checks["Nombre"] / total * 100
).round(2)

checks["Statut"] = checks["Nombre"].apply(
    lambda x: "Conforme" if x == 0
    else "À examiner"
)

st.dataframe(
    checks,
    use_container_width=True,
    hide_index=True
)

fig_checks = px.bar(
    checks,
    x="Contrôle",
    y="Nombre",
    text_auto=True,
    template="plotly_dark",
    color="Nombre",
    color_continuous_scale=[
        "#38BDF8",
        "#EF4444"
    ]
)

fig_checks.update_layout(
    coloraxis_showscale=False,
    xaxis_title="",
    yaxis_title="Nombre de mesures"
)

st.plotly_chart(
    fig_checks,
    use_container_width=True
)

st.caption(
    "Une même mesure peut présenter plusieurs "
    "problèmes de qualité. Les contrôles ne sont "
    "donc pas mutuellement exclusifs."
)

st.divider()


# ==========================================
# QUALITE PAR CAPTEUR
# ==========================================

st.subheader("📡 Qualité des données par capteur")

sensor_quality = []

for sensor, group in df.groupby("sensor_id"):

    n = len(group)

    complete = (
        ~group[required_columns]
        .isna().any(axis=1)
    ).mean() * 100

    unique = (
        ~group.duplicated(
            subset=["sensor_id", "timestamp"]
        )
    ).mean() * 100

    present = group[
        ["pm2_5", "pm10"]
    ].notna().all(axis=1)

    valid = (
        present
        & (group["pm2_5"] >= 0)
        & (group["pm10"] >= 0)
    ).mean() * 100

    coherent = (
        present
        & (group["pm2_5"] <= group["pm10"])
    ).mean() * 100

    score = (
        complete + unique + valid + coherent
    ) / 4

    sensor_quality.append({
        "Capteur": sensor,
        "Mesures": n,
        "Complétude (%)": round(complete, 2),
        "Unicité (%)": round(unique, 2),
        "Validité (%)": round(valid, 2),
        "Cohérence (%)": round(coherent, 2),
        "Score global (%)": round(score, 2)
    })

sensor_quality_df = pd.DataFrame(
    sensor_quality
)

if not sensor_quality_df.empty:

    st.dataframe(
        sensor_quality_df,
        use_container_width=True,
        hide_index=True
    )

    fig_sensor = px.bar(
        sensor_quality_df,
        x="Capteur",
        y="Score global (%)",
        color="Capteur",
        text_auto=".1f",
        template="plotly_dark"
    )

    fig_sensor.update_layout(
        yaxis_range=[0, 105],
        showlegend=False
    )

    st.plotly_chart(
        fig_sensor,
        use_container_width=True
    )

st.divider()


# ==========================================
# DATA FRESHNESS & LATENCY - KAN-23
# ==========================================

st.subheader("Fraîcheur et latence des données")
timestamps = pd.to_datetime(df["timestamp"], errors="coerce", utc=True)
latest_timestamp = timestamps.max()
now_utc = pd.Timestamp.now(tz="UTC")
freshness = (now_utc - latest_timestamp).total_seconds() if pd.notna(latest_timestamp) else None

raw_latency = df.get("latency_ms", pd.Series(index=df.index, dtype=float))
latencies = pd.to_numeric(raw_latency, errors="coerce")
latencies = latencies[latencies.notna() & (latencies >= 0) & (latencies < float("inf"))]

c1, c2, c3, c4 = st.columns(4)
c1.metric("Fraîcheur", f"{freshness:.1f} s" if freshness is not None and freshness >= 0 else "N/D")
c2.metric("Latence ETL moyenne", f"{latencies.mean():.2f} ms" if len(latencies) else "N/D")
c3.metric("Latence ETL P95", f"{latencies.quantile(.95):.2f} ms" if len(latencies) else "N/D")
c4.metric("Couverture latence", f"{100 * len(latencies) / len(df):.1f} %")

if pd.notna(latest_timestamp):
    st.caption(f"Dernière mesure : {latest_timestamp} (UTC)")
if freshness is not None and freshness < 0:
    st.warning("Horodatage futur : vérifier les horloges.")
elif freshness is not None and freshness > 120:
    st.warning("Dernière mesure ancienne de plus de 120 s.")

if len(latencies):
    latency_df = df.loc[latencies.index].copy()
    latency_df["latency_ms"] = latencies
    latency_df["timestamp"] = timestamps.loc[latencies.index]
    latency_df = latency_df.dropna(subset=["timestamp"])
    if not latency_df.empty:
        fig_latency = px.line(
            latency_df.sort_values("timestamp"),
            x="timestamp", y="latency_ms", color="sensor_id",
            markers=True, template="plotly_dark",
            title="Évolution de la latence ETL",
            labels={"timestamp": "Date UTC", "latency_ms": "Latence (ms)"}
        )
        st.plotly_chart(fig_latency, use_container_width=True)
else:
    st.info("Aucune latence mesurée dans cette fenêtre. Les anciennes mesures peuvent être NULL.")

st.caption("Source : PostgreSQL / FastAPI / KAN-14. Latence : génération de la mesure → fin du calcul ETL (avant commit SQL et publication Kafka). La fraîcheur utilise UTC, conformément à KAN-14. P95 et couverture portent sur les mesures sélectionnées.")
st.caption("Seuil indicatif de fraîcheur : 120 secondes. Les latences absentes ou invalides ne sont pas remplacées par zéro.")
st.divider()


# ==========================================
# DATA LINEAGE
# ==========================================

st.subheader("🔗 Data Lineage")

st.caption(
    "Architecture logique du pipeline "
    "DataOps & MLOps"
)

st.graphviz_chart("""
digraph DataLineage {

    rankdir=TB;

    graph [
        bgcolor="transparent",
        pad=0.4,
        nodesep=0.5,
        ranksep=0.5
    ];

    node [
        shape=box,
        style="rounded,filled",
        color="#38BDF8",
        fillcolor="#172337",
        fontcolor="white",
        fontname="Arial",
        margin=0.2
    ];

    edge [
        color="#94A3B8",
        fontcolor="#CBD5E1",
        fontname="Arial"
    ];

    IoT [label="IoT Producer\\nCapteurs simules"];
    Kafka [label="Apache Kafka\\nTopic raw_data"];
    ETL [label="Consumer ETL\\nNettoyage et anomalies"];
    DB [label="PostgreSQL\\nStockage des mesures"];
    API [label="FastAPI\\nServices REST"];
    Dashboard [label="Streamlit\\nDashboard et Governance"];

    Training [label="Entrainement ML"];
    MLflow [label="MLflow\\nMetriques et artefacts"];
    CSV [label="Historique CSV"];

    Processed [label="Topic processed_data"];
    Anomalies [label="Topic anomalies"];

    IoT -> Kafka;
    Kafka -> ETL;
    ETL -> DB;
    ETL -> Processed;
    ETL -> Anomalies;
    DB -> API;
    API -> Dashboard;

    DB -> Training;
    CSV -> Training;
    Training -> MLflow;
    MLflow -> ETL [label="Modele"];
    MLflow -> Dashboard [label="Metriques"];
}
""")

st.caption(
    "Le diagramme décrit l'architecture logique. "
    "Il ne constitue pas un outil de traçabilité "
    "automatique au niveau de chaque enregistrement."
)

st.divider()


# ==========================================
# DATA DICTIONARY
# ==========================================

st.subheader("📚 Data Dictionary")

dictionary = pd.DataFrame([
    {
        "Variable": "sensor_id",
        "Type logique": "String",
        "Description": "Identifiant du capteur",
        "Unité": "-",
        "Obligatoire": "Oui"
    },
    {
        "Variable": "timestamp",
        "Type logique": "Datetime",
        "Description": "Date de la mesure",
        "Unité": "-",
        "Obligatoire": "Oui"
    },
    {
        "Variable": "pm2_5",
        "Type logique": "Float",
        "Description": "Concentration PM2.5",
        "Unité": "µg/m³",
        "Obligatoire": "Oui"
    },
    {
        "Variable": "pm10",
        "Type logique": "Float",
        "Description": "Concentration PM10",
        "Unité": "µg/m³",
        "Obligatoire": "Oui"
    },
    {
        "Variable": "is_anomaly",
        "Type logique": "Boolean",
        "Description": "Anomalie selon les seuils du projet",
        "Unité": "-",
        "Obligatoire": "Oui"
    },
    {
        "Variable": "predicted_pm25_h1",
        "Type logique": "Float nullable",
        "Description": "Prévision PM2.5 du modèle",
        "Unité": "µg/m³",
        "Obligatoire": "Non"
    }
])

st.dataframe(
    dictionary,
    use_container_width=True,
    hide_index=True
)

st.caption(
    "Dictionnaire limité aux variables "
    "actuellement exposées par FastAPI."
)

st.divider()


# ==========================================
# MODEL GOVERNANCE
# ==========================================

st.subheader("🧠 Model Governance")


@st.cache_data(ttl=30)
def get_model_governance():

    client = MlflowClient(
        tracking_uri=MLFLOW_URI
    )

    experiment = client.get_experiment_by_name(
        EXPERIMENT_NAME
    )

    if experiment is None:
        return None

    runs = client.search_runs(
        experiment_ids=[
            experiment.experiment_id
        ],
        filter_string="attributes.status = 'FINISHED'",
        order_by=["attributes.start_time DESC"],
        max_results=1
    )

    if not runs:
        return None

    run = runs[0]

    return {
        "run_id": run.info.run_id,
        "experiment_id": experiment.experiment_id,
        "status": run.info.status,
        "params": dict(run.data.params),
        "metrics": dict(run.data.metrics)
    }


try:

    model = get_model_governance()

    if model is None:

        st.warning(
            "Aucun entraînement MLflow disponible."
        )

    else:

        st.success(
            "Métadonnées MLflow disponibles"
        )

        params = model["params"]
        metrics = model["metrics"]

        c1, c2 = st.columns(2)

        c1.metric(
            "Méthode sélectionnée",
            params.get("selected_method", "N/A")
        )

        c2.metric(
            "Modèle sauvegardé",
            params.get("registered_ml_model", "N/A")
        )

        metadata = pd.DataFrame({
            "Propriété": [
                "Expérience",
                "Run ID",
                "Statut",
                "MAE Test",
                "MAE Persistance"
            ],
            "Valeur": [
                EXPERIMENT_NAME,
                model["run_id"],
                model["status"],
                str(metrics.get("mae_test", "N/A")),
                str(metrics.get(
                    "mae_reference_persistance",
                    "N/A"
                ))
            ]
        })

        st.dataframe(
            metadata,
            use_container_width=True,
            hide_index=True
        )

        run_url = (
            f"{MLFLOW_URI}/#/experiments/"
            f"{model['experiment_id']}/runs/"
            f"{model['run_id']}"
        )

        st.link_button(
            "Consulter la traçabilité MLflow",
            run_url
        )

        st.caption(
            "Métadonnées du dernier run terminé. "
            "Le modèle réellement chargé par "
            "le Consumer reste à identifier."
        )

except Exception as e:

    st.warning(
        "⚠️ MLflow est temporairement indisponible. "
        "Les métadonnées du modèle ne sont pas accessibles. "
        "Les contrôles de qualité des données "
        "restent opérationnels."
    )

    with st.expander("Détails techniques de l'erreur"):
        st.code(str(e), language="text")

st.divider()


# ==========================================
# LIMITES ET RECOMMANDATIONS
# ==========================================

st.subheader("⚠️ Risques et recommandations")

risks = pd.DataFrame([
    {
        "Risque": "Données simulées",
        "Impact": "Représentativité limitée",
        "Recommandation": "Valider sur des données réelles"
    },
    {
        "Risque": "PM2.5 supérieure à PM10",
        "Impact": "Incohérence physique potentielle",
        "Recommandation": "Contrôler la génération des mesures"
    },
    {
        "Risque": "Fréquences temporelles différentes",
        "Impact": "Horizon H+1 non garanti",
        "Recommandation": "Aligner entraînement et inférence"
    },
    {
        "Risque": "Version du modèle actif non exposée",
        "Impact": "Traçabilité ML partielle",
        "Recommandation": "Enregistrer le Run ID avec les prévisions"
    },
    {
        "Risque": "Fenêtre API limitée à 200 mesures",
        "Impact": "Contrôle partiel du dataset",
        "Recommandation": "Prévoir pagination et agrégations"
    },
    {
        "Risque": "Fuseau horaire non confirmé",
        "Impact": "Latence potentiellement incorrecte",
        "Recommandation": "Standardiser les timestamps en UTC"
    }
])

st.dataframe(
    risks,
    use_container_width=True,
    hide_index=True
)

st.divider()


# ==========================================
# EXPORT DES RAPPORTS
# ==========================================

st.subheader("📥 Export des rapports de qualité")

report = checks.copy()

report["Mesures contrôlées"] = total

report["Score global (%)"] = round(
    quality_score, 2
)

report["Date du contrôle"] = (
    datetime.now().isoformat()
)

problem_mask = (
    missing_mask
    | duplicate_mask
    | negative_mask
    | inconsistent_mask
)

problem_records = df[problem_mask].copy()

problem_records["Valeur manquante"] = missing_mask
problem_records["Doublon"] = duplicate_mask
problem_records["Valeur négative"] = negative_mask
problem_records["Incohérence"] = inconsistent_mask

c1, c2, c3 = st.columns(3)

with c1:

    st.download_button(
        "Rapport de qualité CSV",
        report.to_csv(index=False).encode("utf-8-sig"),
        file_name="data_quality_report.csv",
        mime="text/csv"
    )

with c2:

    st.download_button(
        "Mesures non conformes CSV",
        problem_records.to_csv(
            index=False
        ).encode("utf-8-sig"),
        file_name="non_conforming_records.csv",
        mime="text/csv"
    )

with c3:

    st.download_button(
        "Data Dictionary CSV",
        dictionary.to_csv(
            index=False
        ).encode("utf-8-sig"),
        file_name="data_dictionary.csv",
        mime="text/csv"
    )

with st.expander("Consulter les mesures non conformes"):

    if problem_records.empty:

        st.success(
            "Aucune mesure non conforme "
            "selon les contrôles appliqués."
        )

    else:

        st.dataframe(
            problem_records,
            use_container_width=True,
            hide_index=True
        )

st.divider()

st.caption(
    "Air Quality Intelligence | "
    "DataOps & MLOps | Data Governance"
)
