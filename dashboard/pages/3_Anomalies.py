
import streamlit as st
import pandas as pd
import plotly.express as px

from datetime import datetime

from api_client import (
    get_measurements,
    get_anomalies,
    APIError
)

from utils import (
    to_dataframe,
    compute_kpis,
    PM25_THRESHOLD,
    PM10_THRESHOLD
)


# ==================================================
# CONFIGURATION
# ==================================================

st.set_page_config(
    page_title="Monitoring des anomalies",
    page_icon="🚨",
    layout="wide"
)

st.title("🚨 Monitoring des anomalies")

st.caption(
    "Détection, analyse et suivi des anomalies "
    "de qualité de l'air"
)


# ==================================================
# SIDEBAR
# ==================================================

st.sidebar.header("Configuration")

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
    [5, 10, 30, 60],
    format_func=lambda x: f"{x} secondes"
)

st.sidebar.button("Actualiser maintenant")

st.sidebar.divider()

st.sidebar.subheader("Seuils du projet")

st.sidebar.info(
    f"PM2.5 > {PM25_THRESHOLD} µg/m³\n\n"
    f"PM10 > {PM10_THRESHOLD} µg/m³"
)


# ==================================================
# DASHBOARD DES ANOMALIES
# ==================================================

@st.fragment(
    run_every=refresh_interval
    if auto_refresh else None
)
def display_anomalies():

    # ----------------------------------------------
    # Recuperation des donnees
    # ----------------------------------------------

    try:

        df = to_dataframe(
            get_measurements(limit=limit)
        )

        recent_anomalies = to_dataframe(
            get_anomalies(200)
        )

    except APIError as error:

        st.error(str(error))
        return

    if df.empty:

        st.warning("Aucune mesure disponible.")
        return

    st.caption(
        "Dernière actualisation : "
        + datetime.now().strftime("%H:%M:%S")
    )

    # ----------------------------------------------
    # Filtrage par capteur
    # ----------------------------------------------

    sensors = sorted(
        df["sensor_id"].dropna().unique().tolist()
    )

    selected_sensors = st.multiselect(
        "Capteurs à analyser",
        options=sensors,
        default=sensors
    )

    df = df[
        df["sensor_id"].isin(selected_sensors)
    ].copy()

    recent_anomalies = recent_anomalies[
        recent_anomalies["sensor_id"].isin(
            selected_sensors
        )
    ].copy()

    if df.empty:

        st.info("Sélectionnez au moins un capteur.")
        return

    anomalies = df[
        df["is_anomaly"].fillna(False)
    ].copy()

    kpis = compute_kpis(df)

    normal_count = int(
        df["is_anomaly"].eq(False).sum()
    )

    unknown_count = int(
        df["is_anomaly"].isna().sum()
    )

    # ----------------------------------------------
    # Indicateurs cles
    # ----------------------------------------------

    st.subheader("Indicateurs de surveillance")

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Mesures analysées",
        len(df)
    )

    c2.metric(
        "Anomalies détectées",
        len(anomalies)
    )

    c3.metric(
        "Sans anomalie",
        normal_count
    )

    rate = kpis["anomaly_rate"]

    c4.metric(
        "Taux d'anomalies",
        f"{rate:.2f} %"
        if rate is not None else "N/D"
    )

    if not anomalies.empty:

        st.warning(
            f"{len(anomalies)} anomalie(s) "
            "détectée(s) dans la fenêtre analysée."
        )

    else:

        st.info(
            "Aucune anomalie signalée "
            "dans la fenêtre analysée."
        )

    if unknown_count:

        st.warning(
            f"{unknown_count} mesure(s) "
            "avec un statut inconnu."
        )

    st.divider()

    # ----------------------------------------------
    # Seuils de detection
    # ----------------------------------------------

    st.subheader("Seuils de détection")

    t1, t2 = st.columns(2)

    t1.metric(
        "Seuil PM2.5 (µg/m³)",
        PM25_THRESHOLD
    )

    t2.metric(
        "Seuil PM10 (µg/m³)",
        PM10_THRESHOLD
    )

    st.caption(
        "Seuils configurés dans le projet ETL. "
        "Ils ne constituent pas des normes "
        "sanitaires officielles."
    )

    # ----------------------------------------------
    # Classification des mesures
    # ----------------------------------------------

    st.subheader("Répartition des mesures")

    distribution = pd.DataFrame({
        "Statut": [
            "Sans anomalie",
            "Anomalie",
            "Inconnu"
        ],
        "Nombre": [
            normal_count,
            len(anomalies),
            unknown_count
        ]
    })

    col1, col2 = st.columns(2)

    with col1:

        fig_pie = px.pie(
            distribution,
            names="Statut",
            values="Nombre",
            hole=0.55,
            title="Classification des mesures",
            color="Statut",
            color_discrete_map={
                "Sans anomalie": "#22C55E",
                "Anomalie": "#EF4444",
                "Inconnu": "#94A3B8"
            }
        )

        st.plotly_chart(
            fig_pie,
            use_container_width=True
        )

    with col2:

        sensor_anomalies = df.groupby(
            "sensor_id"
        ).agg(
            total=("sensor_id", "size"),
            anomalies=("is_anomaly", "sum"),
            known=("is_anomaly", "count")
        ).reset_index()

        sensor_anomalies["taux"] = (
            sensor_anomalies["anomalies"]
            / sensor_anomalies["known"].replace(0, float("nan"))
            * 100
        ).round(2)

        fig_bar = px.bar(
            sensor_anomalies,
            x="sensor_id",
            y="anomalies",
            title="Anomalies par capteur",
            text="anomalies",
            color_discrete_sequence=["#F59E0B"],
            labels={
                "sensor_id": "Capteur",
                "anomalies": "Nombre d'anomalies"
            }
        )

        st.plotly_chart(
            fig_bar,
            use_container_width=True
        )

    st.dataframe(
        sensor_anomalies,
        hide_index=True,
        use_container_width=True
    )

    st.divider()

    # ----------------------------------------------
    # Visualisation temporelle
    # ----------------------------------------------

    st.subheader("Évolution des anomalies")

    df["statut"] = (
        df["is_anomaly"]
        .map({
            True: "Anomalie",
            False: "Sans anomalie"
        })
        .fillna("Inconnu")
    )

    pollutant = st.radio(
        "Polluant",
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

    fig_timeline = px.scatter(
        df,
        x="timestamp",
        y=column,
        color="statut",
        symbol="sensor_id",
        hover_data=["sensor_id"],
        color_discrete_map={
            "Sans anomalie": "#22C55E",
            "Anomalie": "#EF4444",
            "Inconnu": "#94A3B8"
        },
        labels={
            "timestamp": "Date et heure",
            column: f"{pollutant} (µg/m³)",
            "statut": "Statut",
            "sensor_id": "Capteur"
        }
    )

    fig_timeline.add_hline(
        y=threshold,
        line_dash="dash",
        line_color="#F59E0B",
        annotation_text="Seuil du projet"
    )

    fig_timeline.update_layout(height=450)

    st.plotly_chart(
        fig_timeline,
        use_container_width=True
    )

    st.caption(
        "Une mesure peut être signalée comme anomalie "
        "à cause du dépassement de l'autre polluant."
    )

    st.divider()

    # ----------------------------------------------
    # Analyse des causes
    # ----------------------------------------------

    st.subheader("Analyse des dépassements")

    def anomaly_reason(row):

        if pd.isna(row["pm2_5"]) or pd.isna(row["pm10"]):
            return "Données insuffisantes"

        pm25 = row["pm2_5"] > PM25_THRESHOLD
        pm10 = row["pm10"] > PM10_THRESHOLD

        if pm25 and pm10:
            return "PM2.5 et PM10"

        if pm25:
            return "PM2.5 uniquement"

        if pm10:
            return "PM10 uniquement"

        return "Cause à vérifier"

    anomalies["cause"] = anomalies.apply(
        anomaly_reason,
        axis=1
    ) if not anomalies.empty else pd.Series(
        dtype="object"
    )

    if not anomalies.empty:

        causes = (
            anomalies["cause"]
            .value_counts()
            .rename_axis("Cause")
            .reset_index(name="Nombre")
        )

        fig_causes = px.bar(
            causes,
            x="Cause",
            y="Nombre",
            text="Nombre",
            color_discrete_sequence=["#EF4444"]
        )

        st.plotly_chart(
            fig_causes,
            use_container_width=True
        )

    else:

        st.info("Aucun dépassement à analyser.")

    st.divider()

    # ----------------------------------------------
    # Historique des anomalies
    # ----------------------------------------------

    st.subheader("Dernières anomalies enregistrées")

    st.caption(
        "Résultats de l'endpoint /anomalies, "
        "indépendants de la fenêtre analysée ci-dessus."
    )

    if not recent_anomalies.empty:

        recent_anomalies["cause"] = (
            recent_anomalies.apply(
                anomaly_reason,
                axis=1
            )
        )

        recent_anomalies = (
            recent_anomalies.sort_values(
                "timestamp",
                ascending=False
            )
        )

        st.dataframe(
            recent_anomalies[
                [
                    "sensor_id",
                    "timestamp",
                    "pm2_5",
                    "pm10",
                    "cause"
                ]
            ],
            hide_index=True,
            use_container_width=True
        )

        st.download_button(
            label="📥 Exporter les anomalies CSV",
            data=recent_anomalies.to_csv(
                index=False
            ).encode("utf-8-sig"),
            file_name="air_quality_anomalies.csv",
            mime="text/csv"
        )

    else:

        st.info("Aucune anomalie disponible.")

    st.caption(
        "Source : FastAPI / PostgreSQL / Pipeline ETL"
    )


# ==================================================
# EXECUTION
# ==================================================

display_anomalies()
