"""Vérification du contrat sur les tables temporaires de la session PostgreSQL."""
from contextlib import closing
from datetime import datetime, timezone
from getpass import getpass
import json
import os
from pathlib import Path
from unittest.mock import Mock, patch

from spark import stream_kan14 as flux

EXEMPLE = Path(__file__).resolve().parent / "contrats" / "mesure_v1.json"


def exemple():
    return json.loads(EXEMPLE.read_text(encoding="utf-8"))


def encoder(mesure):
    return json.dumps(mesure, allow_nan=False).encode("utf-8")


def exiger(ok, message):
    if not ok:
        raise RuntimeError(message)


def verifier(db):
    from psycopg2.extras import RealDictCursor
    from fastapi.testclient import TestClient
    from api import main
    from dashboard import api_client, utils
    from kan16 import entrainement, inference, VARIABLES, CIBLE

    flux.setup(db, temporary=True)
    with db, db.cursor() as c:
        for nom in ("air_quality_measurements", "kan14_outbox"):
            c.execute("SELECT to_regclass(%s) = to_regclass(%s)", (nom, "pg_temp." + nom))
            exiger(c.fetchone()[0] is True, "Table temporaire non confirmée")
    producteur = Mock()

    def envoyer(m, resultat):
        etat = flux.process(db, producteur, encoder(m))
        exiger(etat == resultat, f"Résultat {etat}, attendu {resultat}")

    envoyer(exemple(), "ok")
    copie = exemple()
    copie["timestamp"] = "2026-12-26T13:00:00+01:00"
    envoyer(copie, "duplicate")
    copie["measurements"]["pm10"] = 99
    envoyer(copie, "conflict")
    del copie["measurements"]["pm2_5"]
    envoyer(copie, "invalid")
    for heure, pm, etat in [(11, 10, "ok"), (13, 80, "anomaly")]:
        m = exemple()
        m["timestamp"] = f"2026-12-26T{heure}:00:00Z"
        m["measurements"] = {"pm2_5": pm, "pm10": 100}
        envoyer(m, etat)
    topics = [a.args[0] for a in producteur.send.call_args_list]
    exiger(topics == ["processed_data"] * 3 + ["anomalies"], "Publications simulées incorrectes")
    with db, db.cursor() as c:
        c.execute("SELECT sensor_id,timestamp,pm2_5,pm10 FROM air_quality_measurements ORDER BY timestamp")
        lignes = c.fetchall()
        exiger(len(lignes) == 3 and lignes[1][2:] == (18.25, 32.1), "Mesure altérée")
        c.execute("SELECT count(*) FROM kan14_outbox WHERE sent")
        exiger(c.fetchone()[0] == 3, "Publications manquantes")
        c.execute("SELECT count(*) FILTER (WHERE no2 IS NULL), count(*) FILTER (WHERE o3 IS NULL), "
                  "count(*) FILTER (WHERE temperature IS NULL), count(*) FILTER (WHERE humidity IS NULL) "
                  "FROM air_quality_measurements")
        exiger(c.fetchone() == (2, 2, 2, 2), "Valeurs manquantes modifiées")
    print("ETL | 3 mesures | 1 doublon ignoré | 1 conflit | 1 rejet | 2 absences par variable secondaire")
    t = datetime(2026, 12, 26, 13, tzinfo=timezone.utc)
    cadre = entrainement(lignes, t.replace(hour=14))
    x = inference(lignes, "CAP_001", t)
    exiger(len(cadre) == 1 and cadre.iloc[0][CIBLE] == 80 and cadre.iloc[0].timestamp_h1 == t,
           "Cible horaire incorrecte")
    exiger(x is not None and x[VARIABLES].values.tolist() == cadre[VARIABLES].values.tolist()
           and x.iloc[0]["pm2_5"] == 18.25, "Divergence entre apprentissage et inférence")
    print("ML | 8 variables identiques | heure source 12 h UTC | cible observée à 13 h UTC = 80")

    # Utiliser la même session sans fermer les tables temporaires à la fin de la route.
    session = Mock()
    session.cursor.side_effect = lambda: db.cursor(cursor_factory=RealDictCursor)
    client = TestClient(main.app)
    with closing(client), patch.object(main, "get_db_connection", return_value=session), patch.object(
        api_client.requests, "get", side_effect=lambda url, params=None, timeout=None: client.get(url, params=params)
    ):
        mesures = api_client.get_measurements(limit=10, sensor_id="CAP_001")
    df = utils.to_dataframe(mesures)
    kpi = utils.compute_kpis(df)
    exiger(kpi["total_measurements"] == 3 and kpi["anomaly_count"] == 1 and
           kpi["available_predictions"] == 0 and df.iloc[1]["pm2_5"] == 18.25,
           "Indicateurs du tableau de bord incorrects")
    print("API /measurements | client du dashboard | 3 mesures | 1 anomalie | 0 prévision inventée")


if __name__ == "__main__":
    if not os.getenv("PGPASSWORD") and not os.getenv("PGPASSFILE"):
        os.environ["PGPASSWORD"] = getpass("Mot de passe PostgreSQL : ")
    with closing(flux.connect()) as connexion:
        verifier(connexion)
    print("PASS KAN-13 | session fermée | Kafka simulé | FastAPI en mémoire | interface non testée")
