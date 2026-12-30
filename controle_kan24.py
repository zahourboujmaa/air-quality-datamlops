"""KAN-24 : collecte en lecture seule. Depuis la racine du dépôt.
Aucun POST, aucune promotion, aucune écriture DB. Ne publie jamais les secrets.
"""
import argparse
import csv
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import mean
from urllib.parse import quote

import base64
from urllib.request import Request, urlopen, build_opener, HTTPRedirectHandler
from urllib.parse import urlencode

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None

class Response:
    def __init__(self, data):
        self.data = data
    def raise_for_status(self):
        pass
    def json(self):
        return self.data

def get(url, params=None, auth=None, headers=None, timeout=20):
    if params:
        url += "?" + urlencode(params)
    hdr = dict(headers or {})
    if auth:
        hdr["Authorization"] = "Basic " + base64.b64encode(":".join(auth).encode()).decode()
    with build_opener(NoRedirect()).open(Request(url, headers=hdr), timeout=timeout) as r:
        return Response(json.load(r))
from kan24_metrics import dag_stats, fetch_dag_runs

def output_csv(path, rows):
    if not rows:
        return
    with path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(dict.fromkeys(k for r in rows for k in r)))
        writer.writeheader()
        writer.writerows(rows)

def collect(api, days, lag, air_days, out):
    now = datetime.now(timezone.utc)
    report = {"collected_utc": now.isoformat(), "scope": "lecture seule, aucune promotion",
              "errors": {}, "champion": None, "ml": None, "airflow": []}
    def read(path, params=None):
        try:
            r = get(api.rstrip("/") + path, params=params, timeout=20)
            r.raise_for_status()
            return r.json()
        except Exception as exc:
            status = getattr(getattr(exc, "response", None), "status_code", None)
            report["errors"][path] = status or getattr(exc,"code",None) or type(exc).__name__
            return None
    champion = read("/monitoring/kan24/model")
    report["champion"] = champion
    data = read("/monitoring/kan24", {"days": days, "reference_lag": lag})
    if data is not None:
        pairs, drift = data.get("pairs", []), data.get("drift", [])
        grouped = {}
        for row in pairs:
            key = (row["model_name"], row["model_version"])
            grouped.setdefault(key, []).append(row["absolute_error"])
        count = data.get("eligible_processed")
        report["ml"] = {k: data.get(k) for k in ("start","end","reference_start","reference_end",
                       "outbox_available","eligible_processed")}
        report["ml"].update(pairs=len(pairs), coverage_pct=100*len(pairs)/count if count else None,
            mae_by_version=[{"model_name":k[0],"model_version":k[1],"n":len(v),"mae":mean(v)}
                            for k,v in sorted(grouped.items())],
            drift_available=sum(r.get("score") is not None for r in drift))
        output_csv(out/"kan24_paires.csv", pairs)
        output_csv(out/"kan24_derive.csv", [
            dict(row, debut_utc=data["start"], fin_utc=data["end"],
                 reference_debut_utc=data["reference_start"], reference_fin_utc=data["reference_end"])
            for row in drift
        ])
    base = os.getenv("KAN24_AIRFLOW_URL", "").rstrip("/")
    since = now - timedelta(days=air_days)
    report["airflow_window"] = {"start": since.isoformat(),"end":now.isoformat()}
    if not base:
        report["errors"]["airflow"] = "KAN24_AIRFLOW_URL non configuree"
    else:
        user, password = os.getenv("KAN24_AIRFLOW_USER"),os.getenv("KAN24_AIRFLOW_PASSWORD")
        token = os.getenv("KAN24_AIRFLOW_TOKEN")
        auth = (user,password) if user and password and not token else None
        headers = {"Authorization":"Bearer "+token} if token else {}
        ids = os.getenv("KAN24_DAG_IDS","air_quality_alert_test,air_quality_daily_aggregation,air_quality_model_approval,air_quality_backfill")
        for dag in dict.fromkeys(d.strip() for d in ids.split(",") if d.strip()):
            try:
                runs = fetch_dag_runs(get,base+"/api/v1/dags/"+quote(dag,safe="")+"/dagRuns",
                                      since,now, auth=auth, headers=headers)
                stats = dag_stats(runs,since,now)
                selected = stats.pop("runs")
                report["airflow"].append({"dag":dag, **stats})
                # No raw response, credentials, run configuration or connection strings.
                output_csv(out/("airflow_"+quote(dag,safe="")+".csv"),selected)
            except Exception as exc:
                status = getattr(getattr(exc,"response",None),"status_code",None)
                report["airflow"].append({"dag":dag,"error":status or getattr(exc,"code",None) or type(exc).__name__})
    output_csv(out/"kan24_airflow.csv", [
        dict(row, debut_utc=since.isoformat(), fin_utc=now.isoformat())
        for row in report["airflow"]
    ])
    (out/"rapport_kan24.json").write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding="utf-8")
    return report

if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--api", default="http://127.0.0.1:18001")
    p.add_argument("--days", type=int, default=2, choices=range(1,8))
    p.add_argument("--reference-lag",type=int,default=21)
    p.add_argument("--air-days", type=int,default=7,choices=(1,7,30))
    args = p.parse_args()
    if not args.days <= args.reference_lag <= 90:
        p.error("reference-lag doit etre compris entre days et 90")
    out = Path("preuves_kan24")/datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    out.mkdir(parents=True,exist_ok=False)
    print(json.dumps(collect(args.api,args.days,args.reference_lag,args.air_days,out),ensure_ascii=False,indent=2))
    print("Preuves :",out)
