"""Démarrage de l'API principale et contrôle depuis le conteneur Streamlit."""
from contextlib import closing
import argparse
import json
import os
import time
from urllib.request import urlopen


def initialiser():
    from psycopg2 import OperationalError
    from spark.stream_kan14 import connect, setup

    for tentative in range(15):
        try:
            db = connect()
            break
        except OperationalError:
            if tentative == 14:
                raise
            time.sleep(2)
    with closing(db):
        with db, db.cursor() as cur:
            cur.execute("SELECT to_regclass('public.air_quality_measurements')")
            vide = cur.fetchone()[0] is None
        if vide:
            setup(db)


def verifier():
    api = os.environ["AIR_QUALITY_API_URL"].rstrip("/")
    with urlopen(api + "/measurements?limit=1", timeout=6) as reponse:
        data = json.load(reponse)
    if not isinstance(data.get("measurements"), list) or data.get("count") != len(data["measurements"]):
        raise ValueError("Réponse /measurements invalide")
    with urlopen("http://127.0.0.1:8501/_stcore/health", timeout=6) as reponse:
        if reponse.read().strip() != b"ok":
            raise RuntimeError("Streamlit indisponible")
    print("PASS KAN-11 | Streamlit OK | API /measurements OK | lignes lues", data["count"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    if parser.parse_args().check:
        verifier()
    else:
        import uvicorn
        initialiser()
        uvicorn.run("api.main:app", host="0.0.0.0", port=8000)
