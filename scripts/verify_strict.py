"""Compare the actual sent outbox rows with FastAPI on the same closed hours."""
from contextlib import closing
from datetime import datetime, timezone
import math
import time

import requests
from kan16 import H, heure
from spark.stream_kan14 import connect
from strict_h1 import NAME, CONTRACT

URL = "http://127.0.0.1:8000"


def check(cur):
    m = requests.get(URL+"/monitoring/kan24/model", timeout=8).json()
    if not (m.get("available") and m.get("simulation") and m["model_name"] == NAME and m["alias"] == "champion"):
        raise RuntimeError("Champion de simulation non confirmé")
    t = datetime.now(timezone.utc)
    start = heure(t)
    cur.execute("""SELECT DISTINCT ON (payload->>'sensor_id') payload FROM kan14_outbox
        WHERE sent AND payload->>'model_name'=%s AND payload->>'model_version'=%s
        AND (payload->>'timestamp_h1')::timestamptz=%s
        ORDER BY payload->>'sensor_id', (payload->>'processing_time')::timestamptz DESC""",
                (NAME, str(m["model_version"]), start+H))
    rows = [r[0] for r in cur.fetchall()]
    if {r["sensor_id"] for r in rows} != {"CAP_001", "CAP_002", "CAP_003"}:
        return False
    for p in rows:
        sid = p["sensor_id"]
        cur.execute("""SELECT timestamp, pm2_5, pm10 FROM air_quality_measurements
            WHERE sensor_id=%s AND timestamp >= %s AND timestamp < %s
            AND pm2_5 IS NOT NULL AND pm10 IS NOT NULL ORDER BY timestamp""",
                    (sid, (start-2*H).replace(tzinfo=None), start.replace(tzinfo=None)))
        measures = [dict(timestamp=a.replace(tzinfo=timezone.utc).isoformat(), pm2_5=b, pm10=c)
                    for a,b,c in cur.fetchall()]
        reply = requests.post(URL+"/predictions/h1", timeout=30,
                              json=dict(sensor_id=sid, instant=p["timestamp"], mesures=measures))
        reply.raise_for_status()
        a = reply.json()
        event, issued, processed, target = map(datetime.fromisoformat,
            (p["timestamp"], p["issued_at"], p["processing_time"], p["timestamp_h1"]))
        if not (start <= event <= issued <= processed < target == start+H
                and datetime.fromisoformat(a["issued_at"]) < target
                and p["forecast_contract"] == a["forecast_contract"] == CONTRACT
                and all(a[k] == p[k] for k in ("sensor_id","model_name","model_version","timestamp_h1"))
                and math.isclose(a["predicted_pm25_h1"], p["predicted_pm25_h1"], abs_tol=1e-9)):
            raise RuntimeError("Divergence API/ETL ou émission tardive")
        print(sid, NAME, m["model_version"], "calcul UTC", issued, "cible", target, a["predicted_pm25_h1"])
    return True


if __name__ == "__main__":
    with closing(connect()) as db:
        db.set_session(readonly=True, autocommit=True)
        with db.cursor() as cur:
            for _ in range(60):
                try:
                    if check(cur):
                        print("PASS simulation | champion commun | trois stations | avant début de cible")
                        break
                except requests.ConnectionError:
                    pass
                time.sleep(3)
            else:
                raise SystemExit("Flux incomplet après attente")
