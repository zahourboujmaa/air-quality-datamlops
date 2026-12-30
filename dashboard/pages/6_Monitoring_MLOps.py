"""KAN-24: monitoring ML et DataOps."""
import os
import sys
from pathlib import Path
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

import pandas as pd
import plotly.express as px
import requests
import streamlit as st

from api_client import API_BASE_URL
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from kan24_metrics import dag_stats, fetch_dag_runs

st.set_page_config(page_title="Monitoring MLOps", page_icon="📊", layout="wide")
st.title("📊 Monitoring ML & DataOps")
st.caption("KAN-24 • Prévisions horaires, dérive des variables et exécutions Airflow")

days = st.sidebar.selectbox("Fenêtre ML (jours)", [1, 2, 3, 7], index=1)
lag = st.sidebar.number_input("Décalage référence historique (jours)", min_value=days, max_value=90, value=max(days,21))
air_days = st.sidebar.selectbox("Fenêtre Airflow (jours)", [7, 1, 30])
auto = st.sidebar.checkbox("Actualisation automatique (60 s)", value=True)
st.sidebar.button("Actualiser maintenant", on_click=st.cache_data.clear)


@st.cache_data(ttl=45)
def api(path, params=None):
    r = requests.get(API_BASE_URL + "/monitoring/kan24" + path, params=params, timeout=20)
    r.raise_for_status()
    return r.json()


@st.cache_data(ttl=45)
def airflow(days):
    base = os.getenv("KAN24_AIRFLOW_URL", "").rstrip("/")
    if not base:
        return [], "KAN24_AIRFLOW_URL non configurée. Renseigner l'adresse de l'API Airflow 2."
    user = os.getenv("KAN24_AIRFLOW_USER")
    password = os.getenv("KAN24_AIRFLOW_PASSWORD")
    auth = (user,password) if user and password else None
    token = os.getenv("KAN24_AIRFLOW_TOKEN")
    headers = {"Authorization": "Bearer "+token} if token else {}
    ids = os.getenv("KAN24_DAG_IDS", "air_quality_alert_test,air_quality_daily_aggregation,air_quality_model_approval,air_quality_backfill")
    now = datetime.now(timezone.utc)
    since = now-timedelta(days=days)
    rows = []
    for dag_id in dict.fromkeys(x.strip() for x in ids.split(",") if x.strip()):
        try:
            runs = fetch_dag_runs(requests.get, base+"/api/v1/dags/"+quote(dag_id,safe="")+"/dagRuns",
                                  since, now, auth=auth, headers=headers)
            stats = dag_stats(runs,since,now)
            rows.append({"DAG":dag_id,"Exécutions":stats["total"],"Terminées":stats["done"],
                         "Réussies":stats["successful"],"Succès (%)":stats["success_rate"],
                         "Durée moyenne (s)":stats["mean_duration_s"],"État":"OK"})
        except Exception as exc:
            status = getattr(getattr(exc,"response",None),"status_code",None)
            rows.append({"DAG":dag_id,"État":f"Indisponible ({status or type(exc).__name__})"})
    for row in rows:
        row["Début fenêtre UTC"] = since.isoformat()
        row["Fin fenêtre UTC"] = now.isoformat()
    return rows, f"Exécutions démarrées entre {since.isoformat()} et {now.isoformat()}."


@st.fragment(run_every=60 if auto else None)
def display():
    st.caption("Dernière actualisation UTC : "+datetime.now(timezone.utc).strftime("%H:%M:%S"))
    st.subheader("Modèle champion — registre MLflow")
    try:
        model = api("/model")
        if model.get("available"):
            if model.get("simulation"):
                st.info("Champion de simulation isolé. La cible est la prochaine heure UTC. Les scores en ligne nécessitent une heure cible terminée.")
            a,b,c = st.columns(3)
            a.metric("Modèle",model["model_name"])
            b.metric("Version de l'alias",model["model_version"])
            c.metric("Alias",model["alias"])
            st.caption("Version de registre configurée dans FastAPI. La version réellement observée dans le Consumer apparaît ci-dessous.")
            st.code(model["run_id"],language="text")
            if model.get("metrics"):
                st.write("MAE hors ligne du run MLflow (µg/m³)",model["metrics"])
        else:
            st.warning(model.get("reason","Version non prête."))
    except Exception as exc:
        st.warning("Informations du registre indisponibles : "+type(exc).__name__)
    st.divider()
    st.subheader("Prévisions H+1 et observations")
    try:
        data = api("", {"days":days,"reference_lag":lag})
    except Exception as exc:
        data = None
        st.error("API monitoring indisponible : "+type(exc).__name__)
    if data:
        st.caption(f"Heures cibles closes UTC : {data['start']} → {data['end']} (fin exclue).")
        pairs = pd.DataFrame(data["pairs"])
        if pairs.empty:
            st.info("Aucune paire prévision/observation exploitable. Activer un champion validé dans le flux et attendre la clôture d'une heure cible.")
            st.caption(f"Prévisions horaires éligibles, avant appariement : {data['eligible_processed']}. Outbox présente : {data['outbox_available']}.")
        else:
            pairs["Modèle / version"] = pairs["model_name"]+" / v"+pairs["model_version"]
            options = sorted(pairs["Modèle / version"].unique())
            chosen = st.selectbox("Modèle réellement observé",options)
            selection = pairs[pairs["Modèle / version"]==chosen].copy()
            sensors = sorted(selection["sensor_id"].unique())
            sensor = st.selectbox("Capteur",["Tous"]+sensors)
            if sensor != "Tous":
                selection = selection[selection["sensor_id"]==sensor]
            a,b,c=st.columns(3)
            a.metric("MAE observée",f"{selection.absolute_error.mean():.2f} µg/m³")
            b.metric("Couples capteur / heure",len(selection))
            c.metric("Dernière version appariée par heure de traitement",str(pairs.sort_values("processed_at").iloc[-1]["Modèle / version"]))
            selection["timestamp_h1"] = pd.to_datetime(selection["timestamp_h1"],utc=True)
            plot = selection.melt(id_vars=["timestamp_h1","sensor_id"],value_vars=["predicted","observed"],
                                 var_name="Série",value_name="PM2.5 (µg/m³)")
            plot["Série"]=plot["Série"].map({"predicted":"Prévision","observed":"Observation"})
            fig = px.line(plot.sort_values("timestamp_h1"),x="timestamp_h1",y="PM2.5 (µg/m³)",
                          color="Série",facet_row="sensor_id",markers=True,template="plotly_dark")
            st.plotly_chart(fig,use_container_width=True)
            st.dataframe(selection,hide_index=True,use_container_width=True)
            st.download_button("Exporter les prévisions alignées",selection.to_csv(index=False).encode("utf-8-sig"),"kan24_mae.csv","text/csv")
        st.caption("Première prévision traitée avant la clôture par capteur, heure cible, modèle et version, parmi les envois confirmés. Heure de publication Kafka inconnue. Observation : moyenne PM2.5 des paires valides de cette heure (KAN-16). Aucune imputation.")
        st.divider()
        st.subheader("Dérive des données")
        st.caption(f"Référence historique UTC : {data['reference_start']} → {data['reference_end']} (fin exclue).")
        drift=pd.DataFrame(data["drift"])
        st.dataframe(drift,hide_index=True,use_container_width=True)
        valid=drift.dropna(subset=["score"])
        if not valid.empty:
            fig=px.bar(valid,x="variable",y="score",color="statut",template="plotly_dark",
                       labels={"score":"Écart de moyenne normalisé"})
            fig.add_hline(y=1,line_dash="dash",annotation_text="Seuil indicatif")
            st.plotly_chart(fig,use_container_width=True)
        else:
            st.info("Dérive non calculable : minimum 10 vecteurs horaires par période et variance de référence non nulle. Ajuster la référence si nécessaire.")
        st.caption("Écart absolu des moyennes / écart-type de référence. Seuil indicatif : 1. Mesure de dérive de moyenne, pas un test statistique de distribution. Référence historique explicite, pas nécessairement le jeu d'entraînement.")
        export_drift = drift.assign(debut_utc=data["start"], fin_utc=data["end"], reference_debut_utc=data["reference_start"], reference_fin_utc=data["reference_end"])
        st.download_button("Exporter le rapport de dérive",export_drift.to_csv(index=False).encode("utf-8-sig"),"kan24_drift.csv","text/csv")
    st.divider()
    st.subheader("Monitoring des DAGs Airflow")
    rows, note = airflow(air_days)
    st.caption(note)
    if rows:
        st.dataframe(pd.DataFrame(rows),hide_index=True,use_container_width=True)
        st.download_button("Exporter le rapport Airflow",pd.DataFrame(rows).to_csv(index=False).encode("utf-8-sig"),"kan24_airflow.csv","text/csv")
    else:
        st.info("Aucun résultat Airflow disponible.")
    st.caption("Taux de succès = succès / exécutions terminées (success ou failed). Durée moyenne = fin - début des exécutions terminées. N/D si aucune exécution terminée.")
display()
