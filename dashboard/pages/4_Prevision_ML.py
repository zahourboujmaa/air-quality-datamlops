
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

from api_client import get_measurements, get_latest_predictions
from utils import to_dataframe


# ==========================================
# CONFIGURATION
# ==========================================

st.set_page_config(
    page_title="Prévisions Machine Learning",
    page_icon="🧠",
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

st.sidebar.header("Configuration ML")

limit = st.sidebar.slider(
    "Nombre de mesures à analyser",
    min_value=20,
    max_value=200,
    value=200,
    step=20
)

auto_refresh = st.sidebar.checkbox(
    "Actualisation automatique",
    value=True
)

refresh_interval = st.sidebar.selectbox(
    "Intervalle d'actualisation",
    [5, 10, 15, 30, 60],
    index=1,
    format_func=lambda x: f"{x} secondes"
)

if auto_refresh:
    st_autorefresh(
        interval=refresh_interval * 1000,
        key="ml_refresh"
    )

st.sidebar.button("Actualiser maintenant")

st.sidebar.markdown("---")

st.sidebar.link_button(
    "Ouvrir MLflow",
    MLFLOW_URI
)


# ==========================================
# TITRE
# ==========================================

st.title("🧠 Prévisions Machine Learning")

st.caption(
    "Suivi des prévisions PM2.5, "
    "évaluation des modèles et intégration MLflow"
)

st.caption(
    f"Dernière actualisation : "
    f"{datetime.now().strftime('%H:%M:%S')}"
)


# ==========================================
# RECUPERATION DES DONNEES
# ==========================================

try:
    df = to_dataframe(get_measurements(limit))

    latest = to_dataframe(
        get_latest_predictions()
    )

except Exception as e:
    st.error(f"Erreur de connexion à l'API : {e}")
    st.stop()

if df.empty:
    st.warning("Aucune mesure disponible.")
    st.stop()

df["predicted_pm25_h1"] = pd.to_numeric(
    df["predicted_pm25_h1"],
    errors="coerce"
)

predictions = df.dropna(
    subset=["predicted_pm25_h1"]
).copy()


# ==========================================
# INDICATEURS CLES
# ==========================================

st.subheader("Indicateurs Machine Learning")

total = len(df)
available = len(predictions)
missing = total - available

coverage = (
    available / total * 100
    if total > 0 else 0
)

c1, c2, c3, c4 = st.columns(4)

c1.metric("Mesures analysées", total)

c2.metric("Prévisions disponibles", available)

c3.metric("Prévisions manquantes", missing)

c4.metric("Couverture", f"{coverage:.1f} %")

st.progress(coverage / 100)

if available > 0:
    st.success(
        "Des prévisions Machine Learning "
        "sont disponibles."
    )
else:
    st.warning(
        "Aucune prévision disponible. "
        "Vérifiez le modèle et le Consumer ETL."
    )

st.divider()


# ==========================================
# DERNIERES PREVISIONS PAR CAPTEUR
# ==========================================

st.subheader("Dernières prévisions par capteur")

if not latest.empty:

    latest = latest.sort_values("sensor_id")

    columns = st.columns(
        min(len(latest), 3)
    )

    for i, (_, row) in enumerate(latest.iterrows()):

        with columns[i % len(columns)]:

            with st.container(border=True):

                st.markdown(
                    f"### 📡 {row['sensor_id']}"
                )

                actual = row["pm2_5"]
                predicted = row["predicted_pm25_h1"]

                st.metric(
                    "PM2.5 actuelle (µg/m³)",
                    f"{actual:.2f}"
                )

                if pd.notna(predicted):

                    difference = predicted - actual

                    st.metric(
                        "PM2.5 prévue (µg/m³)",
                        f"{predicted:.2f}",
                        delta=f"{difference:+.2f} µg/m³",
                        delta_color="off"
                    )

                    if difference > 0:
                        st.warning(
                            "Hausse prévue par le modèle"
                        )

                    elif difference < 0:
                        st.success(
                            "Baisse prévue par le modèle"
                        )

                    else:
                        st.info("Valeur stable prévue")

                else:
                    st.metric(
                        "PM2.5 prévue",
                        "Indisponible"
                    )

                st.caption(
                    f"Mesure : {row['timestamp']}"
                )

else:
    st.info("Aucun capteur disponible.")

st.divider()


# ==========================================
# EVOLUTION DES PREVISIONS
# ==========================================

st.subheader("Évolution des mesures et prévisions")

sensors = sorted(
    df["sensor_id"].dropna().unique().tolist()
)

selected_sensor = st.selectbox(
    "Sélectionner un capteur",
    sensors
)

sensor_df = df[
    df["sensor_id"] == selected_sensor
].sort_values("timestamp")

fig = go.Figure()

fig.add_trace(
    go.Scatter(
        x=sensor_df["timestamp"],
        y=sensor_df["pm2_5"],
        mode="lines+markers",
        name="PM2.5 mesurée",
        line=dict(
            color="#38BDF8",
            width=2
        )
    )
)

fig.add_trace(
    go.Scatter(
        x=sensor_df["timestamp"],
        y=sensor_df["predicted_pm25_h1"],
        mode="lines+markers",
        name="Prévision émise",
        connectgaps=False,
        line=dict(
            color="#F59E0B",
            width=2,
            dash="dash"
        )
    )
)

fig.add_hline(
    y=75,
    line_dash="dot",
    line_color="#EF4444",
    annotation_text="Seuil d'anomalie du projet"
)

fig.update_layout(
    template="plotly_dark",
    height=450,
    xaxis_title="Date d'émission",
    yaxis_title="PM2.5 (µg/m³)",
    hovermode="x unified",
    legend=dict(orientation="h")
)

st.plotly_chart(
    fig,
    use_container_width=True
)

st.caption(
    "Les prévisions sont affichées à leur date "
    "d'émission. Cette comparaison ne constitue "
    "pas une mesure de l'erreur de prévision."
)

st.divider()


# ==========================================
# COMPARAISON PAR CAPTEUR
# ==========================================

st.subheader("Comparaison des dernières valeurs")

if not latest.empty:

    comparison = latest[
        [
            "sensor_id",
            "pm2_5",
            "predicted_pm25_h1"
        ]
    ].copy()

    comparison = comparison.rename(
        columns={
            "pm2_5": "PM2.5 mesurée",
            "predicted_pm25_h1": "PM2.5 prévue"
        }
    )

    fig_comparison = px.bar(
        comparison,
        x="sensor_id",
        y=[
            "PM2.5 mesurée",
            "PM2.5 prévue"
        ],
        barmode="group",
        template="plotly_dark",
        color_discrete_sequence=[
            "#38BDF8",
            "#F59E0B"
        ],
        labels={
            "sensor_id": "Capteur",
            "value": "PM2.5 (µg/m³)",
            "variable": "Type de valeur"
        }
    )

    st.plotly_chart(
        fig_comparison,
        use_container_width=True
    )

st.divider()


# ==========================================
# INTEGRATION MLFLOW
# ==========================================

st.subheader("🔬 Suivi des performances MLflow")


@st.cache_data(ttl=30)
def load_mlflow_results():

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

    results = load_mlflow_results()

    if results is None:

        st.warning(
            "Aucun entraînement terminé "
            "n'est disponible dans MLflow."
        )

    else:

        metrics = results["metrics"]
        params = results["params"]

        st.success(
            "Connexion à MLflow opérationnelle"
        )

        st.caption(
            "Résultats du dernier entraînement terminé. "
            "Ils ne prouvent pas que ce run est celui "
            "actuellement chargé par le Consumer."
        )

        selected_model = params.get(
            "selected_method",
            "Non disponible"
        )

        saved_model = params.get(
            "registered_ml_model",
            "Non disponible"
        )

        mae_test = metrics.get("mae_test")

        mae_reference = metrics.get(
            "mae_reference_persistance"
        )

        improvement = None

        if (
            mae_test is not None
            and mae_reference is not None
            and mae_reference > 0
        ):
            improvement = (
                (mae_reference - mae_test)
                / mae_reference * 100
            )

        c1, c2 = st.columns(2)

        c1.metric(
            "Méthode sélectionnée",
            selected_model
        )

        c2.metric(
            "Modèle sauvegardé",
            saved_model
        )

        c3, c4, c5 = st.columns(3)

        c3.metric(
            "MAE Test",
            f"{mae_test:.3f}"
            if mae_test is not None else "N/A"
        )

        c4.metric(
            "MAE Persistance",
            f"{mae_reference:.3f}"
            if mae_reference is not None else "N/A"
        )

        c5.metric(
            "Amélioration",
            f"{improvement:.2f} %"
            if improvement is not None else "N/A"
        )

        st.markdown(
            "#### Comparaison des modèles en validation"
        )

        metric_names = {
            "val_mae_persistance": "Persistance",
            "val_mae_regression_lineaire":
                "Régression linéaire",
            "val_mae_random_forest": "Random Forest"
        }

        model_scores = []

        for key, name in metric_names.items():

            if key in metrics:

                model_scores.append({
                    "Modèle": name,
                    "MAE": metrics[key]
                })

        scores_df = pd.DataFrame(model_scores)

        if not scores_df.empty:

            scores_df = scores_df.sort_values("MAE")

            fig_scores = px.bar(
                scores_df,
                x="Modèle",
                y="MAE",
                color="Modèle",
                text_auto=".3f",
                template="plotly_dark",
                color_discrete_sequence=[
                    "#22C55E",
                    "#38BDF8",
                    "#F59E0B"
                ]
            )

            fig_scores.update_layout(
                showlegend=False,
                yaxis_title="MAE (µg/m³)"
            )

            st.plotly_chart(
                fig_scores,
                use_container_width=True
            )

            st.caption(
                "Une MAE plus faible indique "
                "une meilleure performance."
            )

            st.dataframe(
                scores_df,
                use_container_width=True,
                hide_index=True
            )

        st.markdown("#### Traçabilité du modèle")

        st.write(
            "Expérience :", EXPERIMENT_NAME
        )

        st.write(
            "Run ID :", results["run_id"]
        )

        st.write(
            "Statut :", results["status"]
        )

        run_url = (
            f"{MLFLOW_URI}/#/experiments/"
            f"{results['experiment_id']}/runs/"
            f"{results['run_id']}"
        )

        st.link_button(
            "Consulter le Run dans MLflow",
            run_url
        )

except Exception as e:

    st.warning(
        "⚠️ MLflow est temporairement indisponible. "
        "Les données et les prévisions enregistrées "
        "restent accessibles."
    )

    with st.expander("Détails techniques de l'erreur"):
        st.code(str(e), language="text")
st.divider()


# ==========================================
# HISTORIQUE ET EXPORT
# ==========================================

st.subheader("Historique des prévisions disponibles")

if not predictions.empty:

    export_df = predictions[
        [
            "sensor_id",
            "timestamp",
            "pm2_5",
            "pm10",
            "predicted_pm25_h1",
            "is_anomaly"
        ]
    ].sort_values(
        "timestamp",
        ascending=False
    )

    st.dataframe(
        export_df,
        use_container_width=True,
        hide_index=True
    )

    csv = export_df.to_csv(
        index=False
    ).encode("utf-8-sig")

    st.download_button(
        label="📥 Télécharger les prévisions CSV",
        data=csv,
        file_name="air_quality_predictions.csv",
        mime="text/csv"
    )

else:

    st.info(
        "Aucune prévision à exporter."
    )

st.divider()


# ==========================================
# DATA GOVERNANCE
# ==========================================

with st.expander("ℹ️ Limites et gouvernance du modèle"):

    st.markdown("""
    - Les données proviennent de capteurs simulés.
    - Les modèles sont évalués avec la MAE.
    - Le dernier entraînement connu utilise des
      données agrégées par minute.
    - Le Consumer utilise des mesures brutes.
    - L'horizon réel de prévision doit être validé
      avant de qualifier les résultats de H+1.
    - Les prévisions manquantes ne sont pas
      remplacées artificiellement par zéro.
    - Les métriques MLflow correspondent au dernier
      entraînement terminé, pas nécessairement au
      modèle actuellement chargé en production.
    - Les résultats ne constituent pas des alertes
      sanitaires officielles.
    """)

st.caption(
    "Air Quality Intelligence | "
    "DataOps & MLOps | Prévisions ML"
)
