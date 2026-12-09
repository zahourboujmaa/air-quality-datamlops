
import streamlit as st
import pandas as pd
import plotly.express as px

from api_client import (
    get_measurements,
    APIError
)

from utils import (
    to_dataframe,
    compute_kpis,
    get_sensor_summary,
    PM25_THRESHOLD,
    PM10_THRESHOLD
)


# ==================================================
# CONFIGURATION
# ==================================================

st.set_page_config(
    page_title="Analyse Historique",
    page_icon="📊",
    layout="wide"
)

st.title("📊 Analyse historique")

st.caption(
    "Exploration et analyse statistique "
    "des données de qualité de l'air"
)


# ==================================================
# SIDEBAR
# ==================================================

st.sidebar.header("Filtres d'analyse")

limit = st.sidebar.slider(
    "Nombre de mesures",
    min_value=20,
    max_value=200,
    value=200,
    step=20
)

st.sidebar.button("Actualiser les données")


# ==================================================
# RECUPERATION DES DONNEES
# ==================================================

try:

    df = to_dataframe(
        get_measurements(limit=limit)
    )

except APIError as error:

    st.error(str(error))
    st.stop()


if df.empty:

    st.warning("Aucune donnée disponible.")
    st.stop()


# ==================================================
# FILTRAGE
# ==================================================

sensors = sorted(
    df["sensor_id"].dropna().unique().tolist()
)

selected_sensors = st.sidebar.multiselect(
    "Capteurs",
    options=sensors,
    default=sensors
)

df = df[
    df["sensor_id"].isin(selected_sensors)
].copy()

df = df.dropna(subset=["timestamp"])

if df.empty:

    st.warning("Aucune mesure pour cette sélection.")
    st.stop()


min_date = df["timestamp"].min().date()
max_date = df["timestamp"].max().date()

date_range = st.sidebar.date_input(
    "Période d'analyse",
    value=(min_date, max_date),
    min_value=min_date,
    max_value=max_date
)

if len(date_range) == 2:

    start_date, end_date = date_range

    df = df[
        (df["timestamp"].dt.date >= start_date)
        &
        (df["timestamp"].dt.date <= end_date)
    ].copy()

else:

    st.info("Sélectionnez une période complète.")
    st.stop()


if df.empty:

    st.warning("Aucune donnée pour cette période.")
    st.stop()


# ==================================================
# INDICATEURS CLES
# ==================================================

def format_value(value):

    if pd.isna(value):
        return "N/D"

    return f"{value:.2f}"


kpis = compute_kpis(df)

st.subheader("Indicateurs historiques")

c1, c2, c3, c4 = st.columns(4)

c1.metric(
    "Mesures analysées",
    kpis["total_measurements"]
)

c2.metric(
    "PM2.5 moyenne (µg/m³)",
    format_value(kpis["avg_pm25"])
)

c3.metric(
    "PM10 moyenne (µg/m³)",
    format_value(kpis["avg_pm10"])
)

c4.metric(
    "Taux d'anomalies",
    format_value(kpis["anomaly_rate"]) + " %"
    if kpis["anomaly_rate"] is not None
    else "N/D"
)

st.caption(
    f"Période disponible : "
    f"{df['timestamp'].min()} — "
    f"{df['timestamp'].max()}"
)

st.divider()


# ==================================================
# EVOLUTION HISTORIQUE
# ==================================================

st.subheader("Évolution historique")

pollutant = st.radio(
    "Polluant à analyser",
    ["PM2.5", "PM10"],
    horizontal=True
)

column = (
    "pm2_5"
    if pollutant == "PM2.5"
    else "pm10"
)

threshold = (
    PM25_THRESHOLD
    if pollutant == "PM2.5"
    else PM10_THRESHOLD
)

fig_history = px.line(
    df,
    x="timestamp",
    y=column,
    color="sensor_id",
    markers=True,
    labels={
        "timestamp": "Date et heure",
        column: f"{pollutant} (µg/m³)",
        "sensor_id": "Capteur"
    },
    color_discrete_sequence=[
        "#38BDF8",
        "#818CF8",
        "#2DD4BF"
    ]
)

fig_history.add_hline(
    y=threshold,
    line_dash="dash",
    line_color="#EF4444",
    annotation_text="Seuil du projet"
)

fig_history.update_layout(height=420)

st.plotly_chart(
    fig_history,
    use_container_width=True
)


# ==================================================
# STATISTIQUES PAR CAPTEUR
# ==================================================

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

st.dataframe(
    summary,
    hide_index=True,
    use_container_width=True
)

st.divider()


# ==================================================
# ANALYSE STATISTIQUE
# ==================================================

st.subheader("Analyse statistique")

col1, col2 = st.columns(2)

with col1:

    fig_histogram = px.histogram(
        df,
        x=column,
        color="sensor_id",
        nbins=25,
        title=f"Distribution de {pollutant}",
        opacity=0.75,
        barmode="overlay",
        labels={
            column: f"{pollutant} (µg/m³)",
            "sensor_id": "Capteur"
        }
    )

    st.plotly_chart(
        fig_histogram,
        use_container_width=True
    )

with col2:

    fig_box = px.box(
        df,
        x="sensor_id",
        y=column,
        color="sensor_id",
        title=f"Dispersion de {pollutant}",
        labels={
            "sensor_id": "Capteur",
            column: f"{pollutant} (µg/m³)"
        }
    )

    st.plotly_chart(
        fig_box,
        use_container_width=True
    )


# ==================================================
# CORRELATION
# ==================================================

st.subheader("Corrélation PM2.5 et PM10")

correlation = df["pm2_5"].corr(
    df["pm10"]
)

st.metric(
    "Coefficient de corrélation de Pearson",
    format_value(correlation)
)

fig_scatter = px.scatter(
    df,
    x="pm2_5",
    y="pm10",
    color="sensor_id",
    hover_data=["timestamp"],
    labels={
        "pm2_5": "PM2.5 (µg/m³)",
        "pm10": "PM10 (µg/m³)",
        "sensor_id": "Capteur"
    },
    title="Relation entre les concentrations"
)

st.plotly_chart(
    fig_scatter,
    use_container_width=True
)

st.divider()


# ==================================================
# STATISTIQUES DESCRIPTIVES
# ==================================================

st.subheader("Statistiques descriptives")

statistics = df[
    ["pm2_5", "pm10"]
].describe().round(2)

st.dataframe(
    statistics,
    use_container_width=True
)


# ==================================================
# DONNEES HISTORIQUES
# ==================================================

st.subheader("Données historiques")

st.dataframe(
    df.sort_values(
        "timestamp",
        ascending=False
    ),
    hide_index=True,
    use_container_width=True
)


# ==================================================
# EXPORT CSV
# ==================================================

st.subheader("Exportation des données")

csv_data = df.to_csv(
    index=False
).encode("utf-8-sig")

st.download_button(
    label="📥 Télécharger les données CSV",
    data=csv_data,
    file_name="air_quality_history.csv",
    mime="text/csv"
)

st.caption(
    "Source : FastAPI / PostgreSQL — "
    "Données IoT simulées. "
    "Analyse limitée aux 200 dernières mesures."
)
