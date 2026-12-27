"""Variables horaires communes. Les dates PostgreSQL sans fuseau représentent UTC."""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from math import fsum, isfinite

import pandas as pd

H = timedelta(hours=1)
VARIABLES = ["pm2_5", "pm10", "pm2_5_lag1", "pm10_lag1",
             "pm2_5_diff1", "pm10_diff1", "hour", "dayofweek"]
CIBLE = "pm2_5_h1"


def heure(date):
    if isinstance(date, str):
        date = datetime.fromisoformat(date)
    if date.tzinfo is None:
        date = date.replace(tzinfo=timezone.utc)
    return date.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)


def moyennes(lignes, instant):
    """Entrées sous forme de tuples (capteur, date, pm2_5, pm10)."""
    limite = heure(instant)
    groupes = defaultdict(list)
    for capteur, date, pm, poussiere in lignes:
        t = heure(date)
        if t >= limite or pm is None or poussiere is None:
            continue
        paire = float(pm), float(poussiere)
        if all(isfinite(v) and v >= 0 for v in paire):
            groupes[capteur, t].append(paire)
    return {cle: tuple(fsum(col) / len(paires) for col in zip(*paires))
            for cle, paires in groupes.items()}


def variables(table, capteur, t):
    actuel = table.get((capteur, t))
    precedent = table.get((capteur, t-H))
    if actuel is None or precedent is None:
        return None
    a, b = actuel
    x, y = precedent
    return [a, b, x, y, a-x, b-y, t.hour, t.weekday()]


def entrainement(lignes, instant):
    table = moyennes(lignes, instant)
    exemples = []
    for capteur, t in sorted(table, key=lambda cle: (cle[1], cle[0])):
        vecteur = variables(table, capteur, t)
        cible = table.get((capteur, t+H))
        if vecteur is not None and cible is not None:
            exemples.append([capteur, t, *vecteur, cible[0]])
    cadre = pd.DataFrame(exemples, columns=["sensor_id", "timestamp", *VARIABLES, CIBLE])
    cadre["timestamp"] = pd.to_datetime(cadre["timestamp"], utc=True)
    cadre["timestamp_h1"] = cadre["timestamp"] + H
    return cadre


def inference(lignes, capteur, instant):
    t = heure(instant) - H
    vecteur = variables(moyennes(lignes, instant), capteur, t)
    if vecteur is None:
        return None
    return pd.DataFrame([vecteur], columns=VARIABLES)


def predicteur(modele):
    """Adaptateur pour le paramètre predict de spark.stream_kan14.process."""
    if list(getattr(modele, "feature_names_in_", ())) != VARIABLES:
        raise ValueError("Modèle incompatible avec les huit variables horaires")

    def predire(curseur, capteur, instant):
        fin = heure(instant).replace(tzinfo=None)
        curseur.execute("""
            SELECT sensor_id, timestamp, pm2_5, pm10
            FROM public.air_quality_measurements
            WHERE sensor_id = %s AND timestamp >= %s AND timestamp < %s
        """, (capteur, fin-2*H, fin))
        x = inference(curseur.fetchall(), capteur, instant)
        if x is None:
            return None
        valeur = float(modele.predict(x)[0])
        return valeur if isfinite(valeur) else None

    return predire
