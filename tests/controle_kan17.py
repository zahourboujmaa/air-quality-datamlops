"""Recette locale KAN-17 avec un vrai ordonnanceur, HTTP /health et SMTP de boucle locale."""
from contextlib import closing, ExitStack
from datetime import datetime, timezone
from email import message_from_bytes, policy
from html import unescape
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from urllib.parse import urlparse
from urllib.request import build_opener, ProxyHandler

import psycopg2
from aiosmtpd.controller import Controller

ROOT = Path(__file__).resolve().parents[1]
DAG = "air_quality_alert_test"
TACHE = "echec_controle"
LOCAL = "127.0.0.1"


class Boite:
    def __init__(self):
        self.messages = []

    async def handle_DATA(self, server, session, envelope):
        msg = message_from_bytes(envelope.content, policy=policy.default)
        corps = unescape(msg.get_body().get_content()).split("Journal :")[0].replace("<br>", "\n")
        self.messages.append(corps.strip())
        return "250 OK"


def attendre(condition, detail, secondes=120):
    fin = monotonic() + secondes
    while monotonic() < fin:
        resultat = condition()
        if resultat:
            return resultat
        sleep(1)
    raise TimeoutError(detail)


def arreter(proc):
    if proc.poll() is None:
        os.killpg(proc.pid, signal.SIGTERM)
        try:
            proc.wait(10)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()


def verifier(sortie):
    if not __debug__:
        raise RuntimeError("Lancer sans -O")
    uri = os.environ["AIRFLOW_CONN_AIR_QUALITY"]
    cfg = urlparse(uri)
    if (cfg.scheme not in ("postgresql", "postgres") or cfg.hostname != LOCAL or
            cfg.path != "/kan17_controle" or cfg.query or cfg.fragment):
        raise ValueError("Utiliser une base locale de test kan17_controle avec schéma KAN-25")
    with closing(psycopg2.connect(uri, connect_timeout=5)) as db, db.cursor() as cur:
        cur.execute("SELECT current_database(), current_setting('server_version'), "
                    "EXISTS(SELECT 1 FROM public.air_quality_measurements)")
        base, version, donnees = cur.fetchone()
        assert base == "kan17_controle" and donnees, "Insérer au moins une mesure de test"
    sortie.mkdir(exist_ok=False, parents=True)
    exe = str(Path(sys.executable).parent / "airflow")
    url = "http://127.0.0.1:18080"
    heure = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    with TemporaryDirectory() as tmp, ExitStack() as pile:
        env = {k:v for k,v in os.environ.items() if k in (
            "PATH", "HOME", "LANG", "LC_ALL", "PGPASSFILE", "VIRTUAL_ENV", "LD_LIBRARY_PATH")}
        env.update(AIRFLOW_HOME=tmp, AIRFLOW__CORE__LOAD_EXAMPLES="False",
                   AIRFLOW__CORE__DAGS_FOLDER=str(ROOT / "airflow/dags"),
                   AIRFLOW__DATABASE__LOAD_DEFAULT_CONNECTIONS="False",
                   AIRFLOW__WEBSERVER__BASE_URL=url, AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION="True",
                   AIRFLOW__SMTP__SMTP_HOST=LOCAL, AIRFLOW__SMTP__SMTP_PORT="18025",
                   AIRFLOW__SMTP__SMTP_STARTTLS="False", AIRFLOW__SMTP__SMTP_SSL="False",
                   AIRFLOW__SMTP__SMTP_MAIL_FROM="airflow@example.invalid",
                   AIR_QUALITY_ALERT_TO="controle@example.invalid", AIRFLOW_CONN_AIR_QUALITY=uri,
                   AIRFLOW__LOGGING__COLORED_CONSOLE_LOG="False", AIRFLOW__SCHEDULER__DAG_DIR_LIST_INTERVAL="5",
                   AIRFLOW__SCHEDULER__SCHEDULER_HEARTBEAT_SEC="1", AIRFLOW__CORE__EXECUTOR="SequentialExecutor",
                   AIRFLOW__SCHEDULER__PARSING_PROCESSES="1", AIRFLOW__LOGGING__WORKER_LOG_SERVER_PORT="18793")
        def cli(*args):
            return subprocess.check_output([exe,*args], cwd=tmp, env=env, text=True, timeout=120)
        def service(nom, *args):
            journal = pile.enter_context((sortie / (nom + ".log")).open("w"))
            proc = subprocess.Popen([exe,nom,*args], cwd=tmp, env=env,
                                    start_new_session=True, stdout=journal, stderr=subprocess.STDOUT)
            pile.callback(arreter,proc)
            return proc
        def requete(sql, *args):
            with closing(sqlite3.connect(str(Path(tmp)/"airflow.db"))) as meta:
                return meta.execute(sql, args).fetchall()
        http = build_opener(ProxyHandler({}))
        def sante():
            for service_actif in (web, ordonnanceur):
                if service_actif.poll() is not None:
                    raise RuntimeError("Service arrêté. Voir le journal local.")
            try:
                with http.open(url+"/health",timeout=4) as rep:
                    r = json.load(rep)
                if all(r[k]["status"] == "healthy" for k in ("metadatabase","scheduler")):
                    return {k:r[k]["status"] for k in ("metadatabase","scheduler")}
            except (OSError, ValueError):
                return None

        cli("db","migrate")
        boite = Boite()
        smtp = Controller(boite, hostname=LOCAL, port=18025)
        smtp.start()
        pile.callback(smtp.stop)
        ordonnanceur = service("scheduler")
        web = service("webserver","-H",LOCAL,"-p","18080","-w","1")
        etat = attendre(sante, "Le scheduler ou le serveur web n'est pas prêt")
        dags = attendre(lambda: [r[0] for r in requete("SELECT dag_id FROM serialized_dag ORDER BY dag_id")]
                        if requete("SELECT count(*) FROM serialized_dag")[0][0] >= 4 else None,
                        "Quatre DAGs attendus")
        assert DAG in dags and "air_quality_daily_aggregation" in dags
        assert not requete("SELECT filename FROM import_error")
        print("Services", etat, "DAGs", dags, "0 erreur d'import", flush=True)
        cli("dags","unpause",DAG)
        bilan = dict(airflow=cli("version").strip().splitlines()[-1], postgresql=version,
                     sante=etat, dags=dags, erreurs_import=0, dag=DAG, tache=TACHE, runs=[])
        for panne, resultat in [(True,"failed"), (False,"success")]:
            ident = "kan17_" + ("panne_" if panne else "retour_") + heure
            cli("dags","trigger",DAG,"--run-id",ident,"--conf",json.dumps(dict(panne=panne)))
            def termine():
                return requete("""SELECT state,start_date,end_date FROM dag_run
                    WHERE dag_id=? AND run_id=? AND state IN ('success','failed')""",DAG,ident)
            (statut,debut,fin), = attendre(termine, f"Pas de résultat pour {ident}")
            dossier = Path(tmp)/"logs"/("dag_id="+DAG)/("run_id="+ident)/("task_id="+TACHE)
            essais = sorted(dossier.glob("attempt=*.log"))
            extraits = []
            for essai in essais:
                extraits.extend(l for l in essai.read_text().splitlines() if any(x in l for x in (
                    "KAN-17 run=", "RuntimeError: Échec volontaire", "Marking task as ",
                    "KAN-17 lecture PostgreSQL", "Sent an alert email")))
            (sortie/(ident+".log")).write_text("\n".join(extraits)+"\n", encoding="utf-8")
            trace = dict(run_id=ident, panne=panne, state=statut, attempts=len(essais),
                         debut_utc=debut, fin_utc=fin, alertes_cumulees=len(boite.messages))
            print(trace,flush=True)
            assert statut == resultat and len(essais) == (2 if panne else 1)
            assert any(ident in l for l in extraits)
            if panne:
                mail, = attendre(lambda: boite.messages,"SMTP local sans message",10)
                assert all(x in mail for x in (DAG,TACHE,ident,"Date UTC","RuntimeError","échec volontaire","+00:00"))
                (sortie/"smtp.txt").write_text(mail+"\n",encoding="utf-8")
                assert any("UP_FOR_RETRY" in l for l in extraits)
            else:
                assert any("données présentes=True" in l for l in extraits)
            assert len(boite.messages) == 1
            bilan["runs"].append(trace)
        (sortie/"resultat.json").write_text(json.dumps(bilan, ensure_ascii=False,indent=2)+"\n")
        print("PASS KAN-17 | une alerte SMTP locale après deux tentatives | retour au succès")


if __name__ == "__main__":
    verifier(Path(sys.argv[1]).resolve())
