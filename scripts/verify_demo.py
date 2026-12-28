"""Contrôle HTTP de la progression et du rattrapage pendant un arrêt."""
from datetime import datetime
from time import sleep, monotonic
from urllib.request import urlopen
import json
import sys


def verify(bounds):
    first = None
    deadline = monotonic() + 120
    while monotonic() < deadline:
        with urlopen("http://127.0.0.1:8000/trace/events", timeout=5) as response:
            rows = json.load(response)["events"]
        keys = [r["event_key"] for r in rows]
        if len(set(keys)) != len(keys):
            raise RuntimeError("Clé répétée dans la fenêtre")
        if keys and first is None:
            first = keys[0]
        for r in rows:
            observed = datetime.fromisoformat(r["observed_utc"]).timestamp()
            if bounds and not bounds[0] < observed < bounds[1]:
                continue
            if (keys[0] != first and r["forecast"] is not None and r["target_utc"]
                    and r["version"] and r["model"] == "pm25-simulation-demo"
                    and r["latency_ms"] is not None and any(a["anomaly"] for a in rows)):
                print("PASS", "reprise" if bounds else "flux", r["event_key"],
                      "H+1", r["target_utc"], "version", r["version"])
                return
        sleep(1)
    raise RuntimeError("Contrôle incomplet après 120 secondes")


if __name__ == "__main__":
    verify(list(map(int, sys.argv[1:])))
