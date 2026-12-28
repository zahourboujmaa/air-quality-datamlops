"""Vérifier Compose et tester PostgreSQL sur une instance éphémère isolée."""
from contextlib import closing
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import sys
import time
from unittest.mock import Mock

from spark.stream_kan14 import setup, process


def exiger(ok, message):
    if not ok:
        raise RuntimeError(message)


def docker(*args, env=None, delai=90):
    prefixe = ["docker.exe", "--context", "desktop-linux"] if shutil.which("docker.exe") else ["docker"]
    return subprocess.run(prefixe + list(args), env=env, text=True, stdout=subprocess.PIPE,
                          check=True, timeout=delai).stdout.strip()


def compose():
    docker("compose", "config", "--quiet")
    services = json.loads(docker("compose", "config", "--format", "json"))["services"]
    dashboard = services.get("streamlit", {})
    exiger("api" in services and dashboard.get("environment", {}).get(
        "AIR_QUALITY_API_URL") == "http://api:8000", "KAN-11 : liaison API absente")
    exiger(any(str(port.get("target")) == "8501" and port.get("published")
               for port in dashboard.get("ports", [])), "KAN-11 : port Streamlit absent")
    print("Compose valide | services", ", ".join(services))
    print("KAN-11 | configuration validée | contrôle HTTP séparé")


def verifier_base(db):
    with db, db.cursor() as c:
        c.execute("SELECT to_regclass('public.air_quality_measurements'), to_regclass('public.kan14_outbox')")
        exiger(c.fetchone() == (None, None), "La base de test doit être vide")
    setup(db)
    producteur = Mock()
    evenement = json.dumps(dict(sensor_id="CAP_001", timestamp=datetime.now(timezone.utc).isoformat(),
                                 location=dict(lat=30.4278, lon=-9.5981),
                                 measurements=dict(pm2_5=19, pm10=24))).encode()
    exiger(process(db, producteur, evenement) == "ok", "Échec du premier traitement")
    setup(db)
    exiger(process(db, producteur, evenement) == "duplicate", "Relecture incorrecte")
    exiger(producteur.send.call_count == 1, "Nombre de publications simulées incorrect")
    with db, db.cursor() as c:
        c.execute("""SELECT COUNT(*), COUNT(processing_time),
                  (SELECT count(*) FROM kan14_outbox WHERE sent)
                  FROM air_quality_measurements""")
        exiger(c.fetchone() == (1, 1, 1), "Effectifs inattendus")


def demarrage():
    import psycopg2
    nom = "kan25_" + secrets.token_hex(8)
    mot = secrets.token_hex(24)
    env = dict(os.environ, POSTGRES_PASSWORD=mot)
    if shutil.which("docker.exe"):
        env["WSLENV"] = "POSTGRES_PASSWORD/w" + (":" + env["WSLENV"] if env.get("WSLENV") else "")
    ident = docker("create", "--name", nom, "--label", "controle.kan25="+nom,
                   "--tmpfs", "/var/lib/postgresql/data", "-e", "POSTGRES_DB="+nom,
                   "-e", "POSTGRES_PASSWORD", "-p", "127.0.0.1::5432", "postgres:15",
                   env=env, delai=240)
    exiger(re.fullmatch("[a-f0-9]{64}", ident), "Identifiant Docker inattendu")
    try:
        docker("start", ident)
        adresse = docker("port", ident, "5432/tcp")
        exiger(re.fullmatch(r"127\.0\.0\.1:[0-9]+", adresse), "Port de test non local")
        port = int(adresse.split(":")[1])
        exiger(port != 5432, "Port réservé à la base du projet")
        limite = time.monotonic()+60
        while True:
            try:
                db = psycopg2.connect(host="127.0.0.1", port=port, user="postgres",
                                      dbname=nom, password=mot, connect_timeout=2)
                break
            except psycopg2.OperationalError:
                if time.monotonic() >= limite:
                    raise RuntimeError("PostgreSQL de test inaccessible après 60 secondes") from None
                time.sleep(1)
        with closing(db):
            verifier_base(db)
            from verifier_kan13 import verifier
            verifier(db)
            print("PASS KAN-13 | Contrat intermodules validé")
    finally:
        docker("rm", "-fv", ident)
    print("PASS KAN-25 | base vide | 2 initialisations | 1 mesure | 1 doublon ignoré | instance supprimée")


if __name__ == "__main__":
    compose()
    if "--compose-seul" not in sys.argv:
        demarrage()
