"""Prévision horaire commune à FastAPI et au consommateur KAN-14."""
from datetime import timezone
from functools import lru_cache
from math import isfinite
import logging
import os
from threading import Lock

from kan16 import H, VARIABLES, heure, inference


class Indisponible(Exception):
    """Aucune prévision fiable pour cette requête."""


class Registre:
    def __init__(self):
        import mlflow.sklearn
        from mlflow.tracking import MlflowClient
        uri = os.getenv("KAN22_URI", "http://127.0.0.1:5001")
        self.nom = os.getenv("KAN22_MODELE", "pm25-h1-kan20-simulation")
        self.alias = os.getenv("KAN22_ALIAS", "champion")
        self.client = MlflowClient(tracking_uri=uri, registry_uri=uri)
        self.mlflow = mlflow

    def version(self):
        fiche = self.client.get_model_version_by_alias(self.nom, self.alias)
        if fiche.status != "READY":
            raise Indisponible("Version non prête")
        return str(fiche.version)

    def charger(self, version):
        import tempfile
        with tempfile.TemporaryDirectory() as dossier:
            fiche = self.client.get_model_version(self.nom, version)
            chemin = self.client.download_artifacts(fiche.run_id, "model", dossier)
            return self.mlflow.sklearn.load_model(chemin)


class Service:
    def __init__(self, registre):
        self.registre = registre
        self.cache = (None, None)
        self.verrou = Lock()

    def prevoir(self, lignes, capteur, instant):
        x = inference(lignes, capteur, instant)
        if x is None:
            raise ValueError("Deux heures UTC closes consécutives sont requises")
        try:
            with self.verrou:
                version = self.registre.version()
                if version != self.cache[0]:
                    modele = self.registre.charger(version)
                    if list(getattr(modele, "feature_names_in_", [])) != VARIABLES:
                        raise Indisponible("Variables incompatibles")
                    self.cache = version, modele
                modele = self.cache[1]
            valeur = float(modele.predict(x)[0])
            if not isfinite(valeur):
                raise Indisponible("Résultat non fini")
        except Indisponible:
            raise
        except Exception as erreur:
            logging.warning("Champion indisponible (%s)", type(erreur).__name__)
            raise Indisponible("Champion absent ou inaccessible") from erreur
        return dict(sensor_id=capteur, predicted_pm25_h1=valeur, model_name=self.registre.nom,
                    model_version=version, timestamp_h1=heure(instant).isoformat())


@lru_cache(maxsize=1)
def service():
    return Service(Registre())


def consommation(curseur, capteur, instant, moteur=None):
    fin = heure(instant).astimezone(timezone.utc).replace(tzinfo=None)
    curseur.execute("""SELECT sensor_id, timestamp, pm2_5, pm10
                       FROM public.air_quality_measurements
                       WHERE sensor_id=%s AND timestamp >= %s AND timestamp < %s""",
                    (capteur, fin-2*H, fin))
    lignes = curseur.fetchall()
    try:
        return (moteur or service()).prevoir(lignes, capteur, instant)
    except (Indisponible, ValueError) as erreur:
        logging.info("Prévision omise pour %s (%s)", capteur, erreur)
        return None
