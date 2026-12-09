
import os
import requests


API_BASE_URL = os.getenv(
    "AIR_QUALITY_API_URL",
    "http://127.0.0.1:8000"
).rstrip("/")

TIMEOUT = 10


class APIError(Exception):
    """Erreur de communication avec FastAPI."""
    pass


def _get(endpoint, params=None):
    """Effectue une requête GET vers FastAPI."""

    try:
        response = requests.get(
            f"{API_BASE_URL}{endpoint}",
            params=params,
            timeout=TIMEOUT
        )

        response.raise_for_status()
        return response.json()

    except requests.exceptions.Timeout as exc:
        raise APIError(
            "Le serveur API ne répond pas à temps."
        ) from exc

    except requests.exceptions.ConnectionError as exc:
        raise APIError(
            "Impossible de se connecter à FastAPI."
        ) from exc

    except requests.exceptions.RequestException as exc:
        raise APIError(
            f"Erreur de communication : {exc}"
        ) from exc

    except ValueError as exc:
        raise APIError(
            "Réponse JSON invalide."
        ) from exc


def get_api_status():
    """Vérifie la disponibilité de l'API."""
    return _get("/")


def get_measurements(limit=200, sensor_id=None):
    """Récupère les mesures des capteurs."""

    params = {
        "limit": max(1, min(int(limit), 200))
    }

    if sensor_id:
        params["sensor_id"] = sensor_id

    data = _get("/measurements", params=params)

    return data.get("measurements", [])


def get_anomalies(limit=200):
    """Récupère les anomalies détectées."""

    params = {
        "limit": max(1, min(int(limit), 200))
    }

    data = _get("/anomalies", params=params)

    return data.get("anomalies", [])


def get_latest_predictions():
    """Récupère les dernières prévisions par capteur."""

    data = _get("/predictions/latest")

    return data.get("sensors", [])
