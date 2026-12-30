"""Export agrégé et détail anonyme des quatre DAGs sur sept jours. Lecture seule.

Depuis la racine : python -m scripts.kan24_export_7j --help
"""
import argparse
import csv
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit

from controle_kan24 import get
from kan24_metrics import dag_stats, fetch_dag_runs, utc

DAGS = ("air_quality_alert_test", "air_quality_daily_aggregation",
        "air_quality_backfill", "air_quality_model_approval")
FIELDS = ("dag", "debut_utc", "fin_utc", "etat", "duree_s")
SUMMARY = ("dag", "fenetre_debut_utc", "fenetre_fin_utc", "demarrees",
           "terminees", "reussies", "taux_pct", "duree_moyenne_s")


def window(text):
    end = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if end.tzinfo is None:
        raise ValueError("Préciser le fuseau de la borne de fin")
    end = end.astimezone(timezone.utc)
    return end - timedelta(days=7), end


def terminal(dag, runs, start, end):
    """Même convention que le dashboard, sans publier les identifiants."""
    if dag not in DAGS:
        raise ValueError("DAG inattendu")
    ids = set()
    for run in runs:
        key = run.get("dag_run_id")
        if not key or key in ids:
            raise ValueError("Run absent ou dupliqué, revoir la pagination")
        ids.add(key)
    stats = dag_stats(runs, start, end)
    rows = []
    for run in stats["runs"]:
        duration = run["duration_s"]
        if duration is None:
            continue
        begin = utc(run["start_date"])
        finish = begin + timedelta(seconds=duration)
        rows.append((dag, begin.isoformat(), finish.isoformat(), run["state"], duration))
    summary = (dag, start.isoformat(), end.isoformat(), stats["total"], stats["done"],
               stats["successful"], stats["success_rate"], stats["mean_duration_s"])
    return sorted(rows), summary


def connection(env):
    base = env.get("KAN24_AIRFLOW_URL", "").strip().rstrip("/")
    u = urlsplit(base)
    if not u.hostname or u.username is not None or u.query or u.fragment:
        raise ValueError("Adresse du service absente ou invalide")
    if u.scheme != "https" and not (
        u.scheme == "http" and u.hostname in ("localhost", "127.0.0.1", "::1")
    ):
        raise ValueError("Utiliser HTTPS, sauf en boucle locale")
    token = env.get("KAN24_AIRFLOW_TOKEN")
    user, pwd = env.get("KAN24_AIRFLOW_USER"), env.get("KAN24_AIRFLOW_PASSWORD")
    if token:
        return base, None, {"Authorization": "Bearer " + token}
    if bool(user) != bool(pwd):
        raise ValueError("Authentification incomplète")
    return base, (user, pwd) if user else None, {}


def export(out, end_iso, env, request=get):
    start, end = window(end_iso)
    base, auth, headers = connection(env)
    rows, summary = [], []
    for dag in DAGS:
        url = f"{base}/api/v1/dags/{dag}/dagRuns"
        runs = fetch_dag_runs(request, url, start, end, auth=auth, headers=headers)
        subset, report = terminal(dag, runs, start, end)
        rows.extend(subset)
        summary.append(report)
    # Ne créer les fichiers qu'après les quatre lectures complètes.
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    for name, columns, data in (("termines.csv", FIELDS, rows),
                                ("indicateurs.csv", SUMMARY, summary)):
        with (out / name).open("x", encoding="utf-8-sig", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(columns)
            writer.writerows(data)
    return len(rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fin", required=True, help="Borne ISO 8601 exacte, fuseau obligatoire")
    parser.add_argument("--sortie", required=True, type=Path, help="Dossier neuf")
    args = parser.parse_args()
    try:
        n = export(args.sortie, args.fin, os.environ)
    except FileExistsError:
        parser.error("Le dossier de sortie existe déjà")
    except Exception as error:
        parser.error(f"Contrôle interrompu ({type(error).__name__}). Vérifier la borne, le service et les droits de lecture.")
    print(f"{n} exécutions terminées. Vérifier les bornes et les quatre lignes avant partage.")
