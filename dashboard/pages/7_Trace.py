"""Lecture des confirmations ETL et de la version utilisée pour chaque prévision."""
import os
import pandas as pd
import streamlit as st
from api_client import APIError, _get

st.set_page_config(page_title="Parcours des mesures", layout="wide")
st.title("Parcours des mesures")
if os.getenv("KAN30_DEMO") == "1":
    st.info("Simulation • données synthétiques • registre isolé")
st.caption("Publications confirmées · 30 dernières mesures · heures UTC · mise à jour toutes les 3 s")


@st.fragment(run_every=3)
def suivi():
    try:
        rows = _get("/trace/events")["events"]
    except APIError as exc:
        st.error(str(exc))
        return
    if not rows:
        st.info("En attente de la première publication.")
        return
    last = rows[0]
    cols = st.columns(4)
    cols[0].metric("PM2.5 mesurée (µg/m³)", f"{last['pm25']:.1f}")
    y = last["forecast"]
    cols[1].metric("Prévision H+1 (µg/m³)", "N/D" if y is None else f"{y:.1f}")
    cols[2].metric("Alertes dans la fenêtre", sum(bool(r["anomaly"]) for r in rows))
    delay = last["latency_ms"]
    cols[3].metric("Latence ETL (ms)", "N/D" if delay is None else f"{delay:.1f}")
    st.text(last["event_key"])
    st.caption(f"Modèle {last['model'] or 'N/D'} · version {last['version'] or 'N/D'} · cible {last['target_utc'] or 'N/D'}")
    alert = next((row for row in rows if row["anomaly"]), None)
    if alert:
        st.warning("Dernière anomalie · " + alert["event_key"])
    st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
    st.download_button("Exporter la fenêtre CSV", pd.DataFrame(rows).to_csv(index=False),
                       "trace_utc.csv", "text/csv")


suivi()
