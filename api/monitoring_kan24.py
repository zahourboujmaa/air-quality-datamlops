"""Read-only monitoring routes for KAN-24."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import os

from fastapi import APIRouter, HTTPException, Query
from kan24_metrics import floor_hour, utc, aligned_predictions, hour_features, drift_stats

router = APIRouter(prefix="/monitoring/kan24", tags=["KAN-24"])


def read_hourly(cur, start, end):
    # SQL averages exactly the valid PM2.5/PM10 pairs retained by KAN-16.
    cur.execute("""
        SELECT sensor_id, date_trunc('hour', timestamp) AS hour,
               AVG(pm2_5) AS pm, AVG(pm10) AS pm10, COUNT(*) AS n
        FROM air_quality_measurements
        WHERE timestamp >= %s AND timestamp < %s
          AND pm2_5 >= 0 AND pm2_5 < 'Infinity'::float8
          AND pm10 >= 0 AND pm10 < 'Infinity'::float8
        GROUP BY sensor_id, date_trunc('hour', timestamp)
    """, (start.replace(tzinfo=None), end.replace(tzinfo=None)))
    return {(r["sensor_id"], utc(r["hour"])): (float(r["pm"]),float(r["pm10"]),int(r["n"]))
            for r in cur.fetchall()}


@router.get("")
def monitoring(days: int = Query(2, ge=1, le=7),
               reference_lag: int = Query(21, ge=1, le=90)):
    if reference_lag < days:
        raise HTTPException(400, "La référence ne doit pas chevaucher la période actuelle.")
    from api.main import get_db_connection
    end = floor_hour(datetime.now(timezone.utc))
    start = end - timedelta(days=days)
    ref_end = end - timedelta(days=reference_lag)
    ref_start = ref_end - timedelta(days=days)
    try:
        with closing(get_db_connection()) as conn:
            conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
            with conn, conn.cursor() as cur:
                cur.execute("SET LOCAL timezone TO 'UTC'")
                cur.execute("SET LOCAL statement_timeout TO '7000ms'")
                actual = read_hourly(cur, start-timedelta(hours=1), end)
                reference = read_hourly(cur, ref_start-timedelta(hours=1), ref_end)
                cur.execute("SELECT to_regclass('public.kan14_outbox') AS available")
                outbox = cur.fetchone()["available"] is not None
                payloads = []
                if outbox:
                    # KAN-22 puts these fields in the KAN-14 outbox; do not infer them from legacy values.
                    cur.execute("""
                        SELECT payload FROM public.kan14_outbox
                        WHERE sent = TRUE AND payload ? 'timestamp_h1'
                          AND payload ? 'model_version' AND payload ? 'model_name'
                          AND (payload->>'timestamp_h1')::timestamptz >= %s
                          AND (payload->>'timestamp_h1')::timestamptz < %s
                    """, (start, end))
                    payloads = [r["payload"] for r in cur.fetchall()]
        pairs, processed = aligned_predictions(payloads, actual, start, end)
        current_features = hour_features(actual,start,end)
        reference_features = hour_features(reference,ref_start,ref_end)
        return dict(start=start, end=end, reference_start=ref_start, reference_end=ref_end,
                    outbox_available=outbox, eligible_processed=processed, pairs=pairs,
                    drift=drift_stats(current_features, reference_features))
    except Exception as exc:
        # Do not expose connection strings or passwords.
        raise HTTPException(503, "Monitoring PostgreSQL indisponible : " + type(exc).__name__) from exc


@router.get("/model")
def model():
    shared = os.getenv("KAN22_ACTIF") == "1"
    # No implicit connection to the KAN-20 simulation registry.
    if not shared:
        return dict(shared_enabled=False, available=False,
                    reason="KAN22_ACTIF n'est pas activé dans FastAPI.")
    uri, name = os.getenv("KAN22_URI"), os.getenv("KAN22_MODELE")
    alias = os.getenv("KAN22_ALIAS", "champion")
    if not uri or not name:
        return dict(shared_enabled=True, available=False,
                    reason="KAN22_URI et KAN22_MODELE explicites requis (pas de défaut de simulation).")
    demo = (name == "pm25-h1-strict-simulation" and os.getenv("KAN30_DEMO") == "1"
            and uri.startswith("file:///") and alias == "champion")
    if "simulation" in name.lower() and not demo:
        return dict(shared_enabled=True, available=False,
                    reason="Modèle de simulation exclu du monitoring du champion de production.")
    try:
        from mlflow.tracking import MlflowClient
        client = MlflowClient(tracking_uri=uri, registry_uri=uri)
        v = client.get_model_version_by_alias(name, alias)
        run = client.get_run(v.run_id)
        if demo and (run.data.params.get("simulation", "").lower() != "true"
                     or run.data.params.get("contract") != "closed_hour_plus_two_v1"):
            raise ValueError("Contrat de simulation absent")
        metrics = {k: run.data.metrics[k] for k in ("mae_test", "mae_test_candidat",
                   "mae_reference_persistance","mae_test_persistance") if k in run.data.metrics}
        return dict(shared_enabled=True, available=v.status == "READY", model_name=name,
                    model_version=str(v.version), alias=alias, run_id=v.run_id, status=v.status,
                    metrics=metrics, simulation=demo)
    except Exception as exc:
        return dict(shared_enabled=True, available=False, reason="Registre indisponible : "+type(exc).__name__)
