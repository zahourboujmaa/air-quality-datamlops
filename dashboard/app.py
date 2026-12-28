import os

import streamlit as st
import pandas as pd
import plotly.express as px

from api_client import (
    get_api_status,
    get_measurements,
    APIError
)

from utils import (
    to_dataframe,
    compute_kpis,
    get_sensor_summary,
    check_data_quality,
    PM25_THRESHOLD,
    PM10_THRESHOLD
)


# ==================================================
# CONFIGURATION DE LA PAGE
# ==================================================

st.set_page_config(
    page_title="Air Quality Intelligence",
    page_icon="🌍",
    layout="wide",
    initial_sidebar_state="expanded"
)


# ==================================================
# EN-TETE
# ==================================================

st.title("🌍 Air Quality Intelligence")
if os.getenv("KAN30_DEMO") == "1":
    st.info("Simulation • données synthétiques • ouvrez Trace pour suivre le flux.")

st.caption(
    "Plateforme de monitoring de la qualité de l'air "
    "| DataOps & MLOps"
)


# ==================================================
# SIDEBAR
# ==================================================

st.sidebar.title("Air Quality MLOps")

st.sidebar.caption(
    "Dashboard & Data Governance"
)

st.sidebar.divider()

st.sidebar.subheader("Filtres")

limit = st.sidebar.slider(
    "Nombre de mesures",
    min_value=20,
    max_value=200,
    value=200,
    step=20
)

auto_refresh = st.sidebar.checkbox(
    "Actualisation automatique",
    value=True
)

st.sidebar.button("Actualiser maintenant")

st.sidebar.divider()

st.sidebar.caption(
    "Source : FastAPI / PostgreSQL"
)


# ==================================================
# FONCTIONS UTILITAIRES
# ==================================================

def format_value(value, suffix=""):

    if pd.isna(value):
        return "N/D"

    return f"{value:.2f}{suffix}"


# ==================================================
# DASHBOARD PRINCIPAL
# ==================================================

@st.fragment(
    run_every=5 if auto_refresh else None
)
def display_dashboard():

    # ----------------------------------------------
    # Connexion API
    # ----------------------------------------------

    try:

        status = get_api_status()

        if status.get("status") == "online":

            st.success(
                "API connectée — Service opérationnel"
            )

        else:

            st.warning("Statut API inhabituel")

        records = get_measurements(limit=limit)

        df = to_dataframe(records)

    except APIError as error:

        st.error(str(error))

        return

    if df.empty:

        st.warning("Aucune mesure disponible.")

        return

    # ----------------------------------------------
    # Filtrage par capteur
    # ----------------------------------------------

    sensors = sorted(
        df["sensor_id"].dropna().unique().tolist()
    )

    selected_sensor = st.selectbox(
        "Sélectionner un capteur",
        ["Tous les capteurs"] + sensors
    )

    if selected_sensor != "Tous les capteurs":

        df = df[
            df["sensor_id"] == selected_sensor
        ].copy()

    kpis = compute_kpis(df)

    quality = check_data_quality(df)

    st.caption(
        f"Analyse des mesures récentes : {len(df)} lignes"
    )

    # ----------------------------------------------
    # Indicateurs clés
    # ----------------------------------------------

    st.subheader("Indicateurs clés")

    c1, c2, c3, c4, c5 = st.columns(5)

    c1.metric(
        "Capteurs",
        kpis["sensor_count"]
    )

    c2.metric(
        "Mesures",
        kpis["total_measurements"]
    )

    c3.metric(
        "PM2.5 moyenne (µg/m³)",
        format_value(kpis["avg_pm25"])
    )

    c4.metric(
        "PM10 moyenne (µg/m³)",
        format_value(kpis["avg_pm10"])
    )

    c5.metric(
        "Taux d'anomalies",
        format_value(kpis["anomaly_rate"], " %")
    )

    st.divider()

    # ----------------------------------------------
    # Evolution des concentrations
    # ----------------------------------------------

    st.subheader("Évolution des concentrations")

    col1, col2 = st.columns(2)

    with col1:

        fig_pm25 = px.line(
            df,
            x="timestamp",
            y="pm2_5",
            color="sensor_id",
            title="Évolution PM2.5",
            labels={
                "timestamp": "Date et heure",
                "pm2_5": "PM2.5 (µg/m³)",
                "sensor_id": "Capteur"
            }
        )

        fig_pm25.add_hline(
            y=PM25_THRESHOLD,
            line_dash="dash",
            line_color="#EF4444",
            annotation_text="Seuil du projet"
        )

        st.plotly_chart(
            fig_pm25,
            use_container_width=True
        )

    with col2:

        fig_pm10 = px.line(
            df,
            x="timestamp",
            y="pm10",
            color="sensor_id",
            title="Évolution PM10",
            labels={
                "timestamp": "Date et heure",
                "pm10": "PM10 (µg/m³)",
                "sensor_id": "Capteur"
            }
        )

        fig_pm10.add_hline(
            y=PM10_THRESHOLD,
            line_dash="dash",
            line_color="#EF4444",
            annotation_text="Seuil du projet"
        )

        st.plotly_chart(
            fig_pm10,
            use_container_width=True
        )

    # ----------------------------------------------
    # Comparaison des capteurs
    # ----------------------------------------------

    st.subheader("Comparaison des capteurs")

    summary = get_sensor_summary(df)

    fig_comparison = px.bar(
        summary,
        x="sensor_id",
        y=["avg_pm25", "avg_pm10"],
        barmode="group",
        color_discrete_sequence=[
            "#38BDF8",
            "#818CF8"
        ],
        labels={
            "sensor_id": "Capteur",
            "value": "Concentration (µg/m³)",
            "variable": "Polluant"
        }
    )

    st.plotly_chart(
        fig_comparison,
        use_container_width=True
    )

    st.divider()

    # ----------------------------------------------
    # Data Governance
    # ----------------------------------------------

    st.subheader("Qualité des données")

    q1, q2, q3, q4 = st.columns(4)

    q1.metric(
        "Champs obligatoires renseignés",
        format_value(quality["completeness"], " %")
    )
    st.caption("Mesures complètes (5 champs sur 5) — " + format_value(quality["complete_records_pct"], " %"))

    q2.metric(
        "Doublons",
        quality["duplicates"]
    )

    q3.metric(
        "Incohérences potentielles",
        quality["inconsistent_values"]
    )

    q4.metric(
        "Prévisions manquantes",
        quality["missing_predictions"]
    )

    if quality["missing_predictions"] > 0:

        st.warning(
            "Certaines prévisions ML ne sont "
            "pas encore disponibles."
        )

    # ----------------------------------------------
    # Dernières mesures
    # ----------------------------------------------

    st.subheader("Dernières mesures")

    st.dataframe(
        df.sort_values(
            "timestamp",
            ascending=False
        ).head(20),
        use_container_width=True,
        hide_index=True
    )

    st.caption(
        "Données issues de capteurs IoT simulés."
    )


# ==================================================
# EXECUTION DU DASHBOARD
# ==================================================

display_dashboard()
