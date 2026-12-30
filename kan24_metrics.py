"""KAN-24: fonctions de monitoring pures, sans accès aux services."""
from datetime import datetime, timedelta, timezone
from math import isfinite
from statistics import mean, pstdev

UTC = timezone.utc
HOUR = timedelta(hours=1)
FEATURES = ("pm2_5", "pm10", "pm2_5_lag1", "pm10_lag1",
            "pm2_5_diff1", "pm10_diff1", "hour", "dayofweek")


def utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def floor_hour(value):
    return utc(value).replace(minute=0, second=0, microsecond=0)


def hour_features(hourly, start, end):
    """Same eight variables and consecutive closed hours as KAN-16."""
    rows = []
    for (sensor, t), (pm, pm10, count) in sorted(hourly.items()):
        prev = hourly.get((sensor, t-HOUR))
        if not start <= t < end or prev is None:
            continue
        a, b = prev[:2]
        rows.append(dict(zip(FEATURES, (pm, pm10, a, b, pm-a, pm10-b,
                                        t.hour, t.weekday()))))
    return rows


def aligned_predictions(payloads, hourly, start, end):
    """Première prévision traitée par capteur, heure cible, modèle et version.
    La clôture porte sur la fin du traitement ETL, avant la publication Kafka.
    """
    first = {}
    for p in payloads:
        try:
            target = utc(p["timestamp_h1"])
            event = utc(p["timestamp"])
            processed = utc(p["processing_time"])
            yhat = float(p["predicted_pm25_h1"])
            sensor, name, version = [str(p[k]) for k in ("sensor_id", "model_name", "model_version")]
            if any(p[k] is None or not str(p[k]).strip() for k in ("sensor_id","model_name","model_version")):
                continue
            if name == "pm25-h1-strict-simulation":
                issued = utc(p["issued_at"])
                valid = (p["forecast_contract"] == "closed_hour_plus_two_v1"
                         and target == floor_hour(event)+HOUR and event <= issued <= processed < target)
            else:
                valid = ("forecast_contract" not in p and target == floor_hour(event)
                         and event <= processed < target+HOUR)
            if not (start <= target < end and target == floor_hour(target)
                    and valid
                    and isfinite(yhat)):
                continue
            key = sensor, target, name, version
            if key not in first or processed < first[key][0]:
                first[key] = processed, yhat
        except (KeyError, ValueError, TypeError, AttributeError, OverflowError):
            continue
    matched = []
    for (sensor, target, name, version), (processed, pred) in sorted(first.items()):
        obs = hourly.get((sensor, target))
        if obs is None:
            continue
        actual, _, count = obs
        matched.append(dict(sensor_id=sensor, timestamp_h1=target.isoformat(),
                            processed_at=processed.isoformat(), model_name=name, model_version=version,
                            predicted=pred, observed=actual, observations=count,
                            absolute_error=abs(pred-actual)))
    return matched, len(first)


def drift_stats(current, reference, min_samples=10):
    """Absolute shift of mean in historical-reference standard deviations."""
    out = []
    for f in FEATURES:
        a, b = [r[f] for r in current], [r[f] for r in reference]
        ma, mb = mean(a) if a else None, mean(b) if b else None
        sd = pstdev(b) if len(b) >= 2 else None
        score = abs(ma-mb)/sd if len(a) >= min_samples and len(b) >= min_samples and sd else None
        state = ("N/D" if score is None else "À examiner" if score >= 1 else "Stable (< 1 écart-type)")
        out.append(dict(variable=f, moyenne_actuelle=ma, moyenne_reference=mb,
                        ecart_type_reference=sd, score=score, statut=state,
                        n_actuel=len(a), n_reference=len(b)))
    return out


def dag_stats(runs, start, end):
    selected = []
    for run in runs:
        try:
            s = utc(run["start_date"])
            if not start <= s < end:
                continue
            e = utc(run["end_date"]) if run.get("end_date") else None
            state = run.get("state", "unknown")
            duration = (e-s).total_seconds() if e and s <= e <= end and state in ("success","failed") else None
            selected.append(dict(dag_run_id=run.get("dag_run_id"), state=state,
                                 start_date=s.isoformat(), duration_s=duration))
        except (ValueError, TypeError, AttributeError, KeyError):
            continue
    # Only runs terminal as of the cutoff enter the denominator.
    done = [x for x in selected if x["duration_s"] is not None]
    successful = sum(x["state"] == "success" for x in done)
    return dict(total=len(selected), done=len(done), successful=successful,
                success_rate=100*successful/len(done) if done else None,
                mean_duration_s=mean(x["duration_s"] for x in done) if done else None,
                runs=selected)

def fetch_dag_runs(get, url, since, now, auth=None, headers=None, limit=100, max_runs=5000):
    """Read the complete requested window using an injectable HTTP client."""
    runs = []
    offset = 0
    while True:
        response = get(url, params={"limit":limit, "offset":offset,
                   "start_date_gte":since.isoformat(), "start_date_lte":now.isoformat()},
                   auth=auth, headers=headers or {}, timeout=5)
        response.raise_for_status()
        data = response.json()
        page = data["dag_runs"]
        total = int(data["total_entries"])
        if not isinstance(page, list) or total < 0:
            raise ValueError("Réponse Airflow invalide")
        if not page and offset < total:
            raise ValueError("Pagination Airflow incomplète")
        runs.extend(page)
        offset += len(page)
        if offset >= total:
            return runs
        if offset >= max_runs:
            raise ValueError("Fenêtre trop grande")
