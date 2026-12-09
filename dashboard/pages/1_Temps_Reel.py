
import streamlit as st
import pandas as pd
import plotly.express as px
from datetime import datetime

from api_client import (
    get_measurements,
    get_latest_predictions,
    APIError
)

from utils import (
    to_dataframe,
    PM25_THRESHOLD,
    PM10_THRESHOLD
)


st.set_page_config(
    page_title="Monitoring Temps Réel",
    page_icon="📡",
    layout="wide"
)

st.title("📡 Monitoring en temps réel")

st.caption(
    "Surveillance continue des capteurs IoT simulés"
)

st.sidebar.header("Configuration")

refresh_interval = st.sidebar.selectbox(
    "Intervalle d'actualisation",
    [2, 5, 10, 30],
    index=0,
    format_func=lambda x: f"{x} secondes"
)

auto_refresh = st.sidebar.checkbox(
    "Actualisation automatique",
    value=True
)

limit = st.sidebar.slider(
    "Fenêtre de visualisation",
    min_value=20,
    max_value=200,
    value=100,
    step=20
)

st.sidebar.button("Actualiser maintenant")


def format_value(value):
    if pd.isna(value):
        return "N/D"
    return f"{value:.2f}"


@st.fragment(
    run_every=refresh_interval
    if auto_refresh else None
)
def live_monitoring():

    try:
        latest = to_dataframe(
            get_latest_predictions()
        )

        df = to_dataframe(
            get_measurements(limit=limit)
        )

    except APIError as error:
        st.error(str(error))
        return

    if latest.empty or df.empty:
        st.warning("Aucune donnée disponible.")
        return

    st.success("Connexion API opérationnelle")

    st.caption(
        "Dernière actualisation : "
        + datetime.now().strftime("%H:%M:%S")
    )

    st.subheader("Dernières mesures par capteur")

    latest = latest.sort_values("sensor_id")

    columns = st.columns(len(latest))

    for col, (_, sensor) in zip(
        columns, latest.iterrows()
    ):

        with col:

            with st.container(border=True):

                st.markdown(
                    f"### 📡 {sensor['sensor_id']}"
                )

                st.metric(
                    "PM2.5 (µg/m³)",
                    format_value(sensor["pm2_5"])
                )

                st.metric(
                    "PM10 (µg/m³)",
                    format_value(sensor["pm10"])
                )

                if pd.isna(sensor["is_anomaly"]):
                    st.warning("Statut inconnu")

                elif sensor["is_anomaly"]:
                    st.error("Anomalie détectée")

                else:
                    st.success("Sans anomalie signalée")

                st.caption(
                    f"Mesure : {sensor['timestamp']}"
                )

    st.divider()

    st.subheader("Évolution en temps réel")

    sensors = sorted(
        df["sensor_id"].dropna().unique().tolist()
    )

    selected_sensors = st.multiselect(
        "Capteurs à afficher",
        options=sensors,
        default=sensors
    )

    df = df[
        df["sensor_id"].isin(selected_sensors)
    ].copy()

    if df.empty:
        st.info("Sélectionnez au moins un capteur.")
        return

    tab1, tab2 = st.tabs(
        ["PM2.5", "PM10"]
    )

    with tab1:

        fig_pm25 = px.line(
            df,
            x="timestamp",
            y="pm2_5",
            color="sensor_id",
            markers=True,
            labels={
                "timestamp": "Date et heure",
                "pm2_5": "PM2.5 (µg/m³)",
                "sensor_id": "Capteur"
            },
            color_discrete_sequence=[
                "#38BDF8",
                "#818CF8",
                "#2DD4BF"
            ]
        )

        fig_pm25.add_hline(
            y=PM25_THRESHOLD,
            line_dash="dash",
            line_color="#EF4444",
            annotation_text="Seuil du projet"
        )

        fig_pm25.update_layout(height=400)

        st.plotly_chart(
            fig_pm25,
            use_container_width=True
        )

    with tab2:

        fig_pm10 = px.line(
            df,
            x="timestamp",
            y="pm10",
            color="sensor_id",
            markers=True,
            labels={
                "timestamp": "Date et heure",
                "pm10": "PM10 (µg/m³)",
                "sensor_id": "Capteur"
            },
            color_discrete_sequence=[
                "#38BDF8",
                "#818CF8",
                "#2DD4BF"
            ]
        )

        fig_pm10.add_hline(
            y=PM10_THRESHOLD,
            line_dash="dash",
            line_color="#EF4444",
            annotation_text="Seuil du projet"
        )

        fig_pm10.update_layout(height=400)

        st.plotly_chart(
            fig_pm10,
            use_container_width=True
        )

    st.divider()

    st.subheader("Flux des dernières mesures")

    st.dataframe(
        df.sort_values(
            "timestamp",
            ascending=False
        ).head(15),
        hide_index=True,
        use_container_width=True
    )


live_monitoring()
