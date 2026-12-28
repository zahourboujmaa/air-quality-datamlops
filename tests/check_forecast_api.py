"""Vérifie la réponse HTTP de l'API sur un registre MLflow de test."""

import argparse
from urllib.parse import urlsplit
import json
import math
from urllib.error import HTTPError
from urllib.request import Request, urlopen


def predict(url, measurements):
    request = Request(
        url,
        data=json.dumps(measurements).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urlopen(request, timeout=30) as response:
        return json.load(response)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:18000/predictions/h1")
    parser.add_argument("--model", required=True)
    parser.add_argument("--version", required=True)
    args = parser.parse_args()

    measurements = {"pm2_5": 18, "pm10": 29, "pm2_5_lag1": 17, "pm10_lag1": 28}
    path = urlsplit(args.url).path.rstrip("/")
    if path == "/predictions/h1":
        measurements = {
            "sensor_id": "CAP_001", "instant": "2026-01-01T12:15:00Z",
            "mesures": [
                {"timestamp": "2026-01-01T10:15:00Z", "pm2_5": 17, "pm10": 28},
                {"timestamp": "2026-01-01T11:15:00Z", "pm2_5": 18, "pm10": 29},
            ],
        }
    elif path != "/predict":
        parser.error("Utiliser /predictions/h1 ou explicitement --url http://127.0.0.1:8001/predict")
    result = predict(args.url, measurements)
    if path == "/predictions/h1" and (result.get("sensor_id") != "CAP_001"
            or result.get("timestamp_h1") != "2026-01-01T12:00:00+00:00"):
        raise SystemExit("Capteur ou cible H+1 incorrects")
    prediction = result["predicted_pm25_h1"]
    if not isinstance(prediction, (int, float)) or not math.isfinite(prediction):
        raise SystemExit(f"Prévision invalide : {prediction!r}")
    if (result["model_name"], str(result["model_version"])) != (args.model, args.version):
        raise SystemExit(f"Modèle ou version inattendus : {result!r}")

    if path == "/predictions/h1":
        measurements["mesures"][0].pop("pm10")
    else:
        measurements.pop("pm10_lag1")
    try:
        predict(args.url, measurements)
    except HTTPError as exc:
        if exc.code != 422:
            raise
    else:
        raise SystemExit("Une mesure incomplète aurait dû donner HTTP 422.")

    print(f"Contrôles réussis : {args.model} v{args.version}, prévision {prediction:.3f}, HTTP 422.")


if __name__ == "__main__":
    main()
