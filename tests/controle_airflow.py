"""Intégration locale, exclusivement sur une base de test dédiée et vide."""
import os
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
from contextlib import closing
from email import message_from_bytes, policy
from threading import Event
from unittest.mock import patch

from aiosmtpd.controller import Controller
from airflow.models.dagbag import DagBag
from airflow.providers.fab.auth_manager import models as fab_models  # Métadonnées des exécutions rejouées
from airflow.exceptions import AirflowSensorTimeout
from airflow.utils.state import DagRunState

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "airflow" / "dags"))
import air_quality_batch as batch


class Reception:
    def __init__(self):
        self.recu = Event()

    async def handle_DATA(self, server, session, envelope):
        self.mail = message_from_bytes(envelope.content, policy=policy.default)
        self.recu.set()
        return "250 OK"


def tester_promotion(bag):
    import json
    import subprocess
    import tempfile
    # Les deux processus utilisent le même registre éphémère, jamais le registre du projet.
    with tempfile.TemporaryDirectory() as tmp:
        python_ml = os.environ["KAN21_TEST_PYTHON"]
        env = dict(KAN21_ACTIF="1", KAN21_PROMOUVOIR="1", KAN21_PYTHON=python_ml,
                   AIR_QUALITY_PROJECT_ROOT=str(ROOT), KAN22_MODELE="controle-kan21-ephemere",
                   KAN22_ALIAS="champion", KAN22_URI=Path(tmp).as_uri())
        with patch.dict(os.environ, env):
            script = ("import sys,json; sys.path.insert(0,'tests'); "
                      "from controle_registre import preparer; "
                      "print(json.dumps(preparer(sys.argv[1])[1]))")
            sortie = subprocess.check_output([python_ml, "-c", script, tmp], cwd=ROOT, text=True)
            jeu = json.loads(sortie.splitlines()[-1])
            with closing(batch.connexion()) as db, db, db.cursor() as cur:
                cur.executemany("""INSERT INTO air_quality_measurements
                    (sensor_id,timestamp,pm2_5,pm10) VALUES (%s,%s,%s,%s)""", jeu["lignes"])
            dag = bag.dags["air_quality_model_approval"]
            fin = datetime.fromisoformat(jeu["fin"])
            for i, (version, decision, active) in enumerate([
                    (2, "refusé", "1"), (4, "variables incompatibles", "1"),
                    (None, "promu", "3")]):
                run = dag.test(execution_date=fin+timedelta(minutes=15*i),
                               run_conf={"candidate_version": version})
                assert run.state == DagRunState.SUCCESS
                bilan = run.get_task_instance("approve_model").xcom_pull(task_ids="approve_model")
                print("Validation via Airflow", bilan)
                assert bilan["decision"] == decision and bilan["version_active"] == active


def tester():
    if not __debug__:
        raise RuntimeError("Exécuter sans -O")
    from airflow.configuration import conf
    assert conf.get("smtp", "smtp_host") == "127.0.0.1"
    assert conf.get("smtp", "smtp_port") == "18025"
    assert conf.get("email", "email_backend") == "airflow.utils.email.send_email_smtp"
    assert os.environ["AIR_QUALITY_ALERT_TO"] == "controle@example.invalid"
    bag = DagBag(str(ROOT / "airflow" / "dags"), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    print("DAGs chargés", sorted(bag.dags))
    jour = bag.dags["air_quality_daily_aggregation"]
    reprise = bag.dags["air_quality_backfill"]
    instant = datetime(2025, 1, 2, tzinfo=timezone.utc)
    with closing(batch.connexion()) as db, db.cursor() as cur:
        assert db.info.host in ("127.0.0.1", "localhost") and db.info.dbname == "kan19_controle"
        cur.execute("SELECT to_regclass('public.air_quality_measurements'), to_regclass('public.air_quality_daily_summary'), to_regclass('public.kan14_outbox')")
        assert cur.fetchone() == (None, None, None), "Utiliser une base de test vierge"
        for nom in ("kan25_init.sql", "kan14.sql"):
            cur.execute((ROOT / "spark" / nom).read_text())
        cur.execute((ROOT / "airflow/sql/kan18_cloture.sql").read_text())
        cur.execute("""INSERT INTO air_quality_measurements
            (sensor_id,timestamp,pm2_5,pm10,is_anomaly) VALUES
            ('A','2025-01-01',1,2,false),('A','2025-01-02',10,20,false),
            ('A','2025-01-02 23:59:59',20,40,true),('B','2025-01-02',6,8,false),
            ('C','2025-01-03',7,9,false)""")
        cur.execute("""INSERT INTO kan14_outbox VALUES
            ('x','{"timestamp":"2025-01-02T00:00:00Z"}',false),
            ('y','{"timestamp":"2025-01-03T00:00:00Z"}',false)""")
        db.commit()
        ctx = dict(data_interval_start=instant, data_interval_end=instant+batch.JOUR)
        assert batch.nouvelles(**ctx) and not batch.terminee(**ctx)
        cur.execute("UPDATE kan14_outbox SET sent=true WHERE event_key='x'")
        db.commit()
        assert not batch.terminee(**ctx), "La vidange de l’outbox seule ne clôture pas la journée"
        batch.confirmer_import(cur, instant.date()-batch.JOUR, 1, "essai-2025-01-01")
        batch.confirmer_import(cur, instant.date(), 3, "essai-2025-01-02")
        db.commit()
        assert batch.terminee(**ctx)
        for nom in ("attendre_mesures", "attendre_traitement"):
            capteur = jour.get_task(nom).prepare_for_execution()
            capteur.mode = "poke"
            capteur.timeout = 0
            capteur.poke_interval = 0
            with patch.object(capteur, "poke", return_value=False):
                try:
                    capteur.execute({})
                except AirflowSensorTimeout:
                    print("Délai maximal vérifié", nom)
                else:
                    raise AssertionError("Délai maximal ignoré")
        assert jour.test(execution_date=instant+batch.JOUR).state == DagRunState.SUCCESS
        def lire():
            cur.execute("""SELECT summary_date::text,sensor_id,avg_pm2_5,avg_pm10,
                           peak_pm2_5,peak_pm10,anomaly_count,source_rows
                           FROM air_quality_daily_summary ORDER BY 1,2""")
            valeurs = cur.fetchall()
            db.commit()
            return valeurs
        lignes = [('2025-01-02','A',15,30,20,40,1,2),('2025-01-02','B',6,8,6,8,0,1)]
        assert lire() == lignes, lire()
        cur.execute("""INSERT INTO air_quality_daily_summary(summary_date,sensor_id,source_rows)
                       VALUES ('2025-01-03','C',777)""")
        db.commit()
        for i in (1, 2):
            run = reprise.test(execution_date=instant+i*batch.JOUR, run_conf={
                "debut":"2025-01-01", "fin_exclue":"2025-01-03"})
            assert run.state == DagRunState.SUCCESS
            resultat = lire()
            assert resultat == [('2025-01-01','A',1,2,1,2,0,1)] + lignes + [
                ('2025-01-03','C',None,None,None,None,None,777)], resultat
            print("Passage", i, resultat)
    if os.getenv("KAN21_TEST_PYTHON"):
        tester_promotion(bag)
    boite = Reception()
    serveur = Controller(boite, hostname="127.0.0.1", port=18025)
    serveur.start()
    try:
        test = bag.dags["air_quality_alert_test"]
        # Le scheduler réel et ses deux tentatives sont contrôlés séparément.
        test.get_task("echec_controle").retries = 0
        echec = test.test(execution_date=instant, run_conf={"panne": True})
        assert echec.state == DagRunState.FAILED
        assert boite.recu.wait(5), "Courriel non reçu"
        corps = boite.mail.get_body().get_content()
        assert all(s in corps for s in ("air_quality_alert_test","echec_controle","Date UTC","RuntimeError"))
        assert echec.run_id in corps
        print("SMTP local reçu", boite.mail["Subject"], corps.split("Journal")[0])
        succes = test.test(execution_date=instant+batch.JOUR, run_conf={"panne": False})
        assert succes.state == DagRunState.SUCCESS
        print("Retour au succès", succes.run_id)
    finally:
        serveur.stop()


if __name__ == "__main__":
    tester()
