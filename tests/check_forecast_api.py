"""Vérifie la réponse HTTP de l'API sur un registre MLflow de test."""

import argparse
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
    parser.add_argument("--url", default="http://127.0.0.1:8001/predict")
    parser.add_argument("--model", required=True)
    parser.add_argument("--version", required=True)
    args = parser.parse_args()

    measurements = {"pm2_5": 18, "pm10": 29, "pm2_5_lag1": 17, "pm10_lag1": 28}
    result = predict(args.url, measurements)
    prediction = result["predicted_pm25_h1"]
    if not isinstance(prediction, (int, float)) or not math.isfinite(prediction):
        raise SystemExit(f"Prévision invalide : {prediction!r}")
    if (result["model_name"], str(result["model_version"])) != (args.model, args.version):
        raise SystemExit(f"Modèle ou version inattendus : {result!r}")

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
