"""Validation isolée KAN-18 et KAN-19. Voir KAN18_19.md pour les prérequis."""
import argparse
from contextlib import closing
import csv
from datetime import date, datetime, timezone
import json
from pathlib import Path
import sys
from unittest.mock import patch

from airflow.models.dagbag import DagBag
from airflow.providers.fab.auth_manager import models as fab_models  # Métadonnées Airflow 2.10
from airflow.utils.state import DagRunState, TaskInstanceState

ROOT = Path(__file__).resolve().parents[1]
DAGS = ROOT / "airflow/dags"
SQL = ROOT / "airflow/sql"
sys.path.insert(0, str(DAGS))
import air_quality_batch as batch

UTC = timezone.utc
J = batch.JOUR
T = datetime(2026, 12, 1, tzinfo=UTC)
BORNES = dict(debut="2026-12-02", fin_exclue="2026-12-05")


def initialiser(cur):
    if cur.connection.info.host not in ("127.0.0.1", "localhost") or cur.connection.info.dbname != "kan19_controle":
        raise RuntimeError("Utiliser exclusivement kan19_controle sur un serveur de test local")
    cur.execute("SELECT count(*) FROM pg_tables WHERE schemaname='public'")
    if cur.fetchone()[0]:
        raise RuntimeError("La base de contrôle doit être vide")
    for fichier in (ROOT / "spark/kan25_init.sql", ROOT / "spark/kan14.sql", SQL / "kan18_cloture.sql"):
        cur.execute(fichier.read_text())


def exporter(cur, chemin, requete, params=None):
    cur.execute(requete, params)
    lignes = cur.fetchall()
    with chemin.open("x", encoding="utf-8", newline="") as f:
        sortie = csv.writer(f, lineterminator="\n")
        sortie.writerow([c.name for c in cur.description])
        sortie.writerows(lignes)
    return lignes


def refus(action, erreur=ValueError):
    try:
        action()
    except erreur as exc:
        print("Refus attendu", type(exc).__name__, str(exc))
        return
    raise AssertionError("Une opération non valide a abouti")


def verifier_delai(dag, nom, fin, journal):
    # Exécuter réellement le DAG. Seuls le mode et le délai de la sonde testée changent.
    sensor = dag.get_task(nom)
    with patch.object(sensor, "mode", "poke"), patch.object(sensor, "timeout", 0):
        run = dag.test(execution_date=fin)
    etats = {t.task_id: t.state for t in run.get_task_instances()}
    assert run.state == DagRunState.FAILED and etats[nom] == TaskInstanceState.FAILED
    assert etats["aggregate_air_quality"] == TaskInstanceState.UPSTREAM_FAILED
    journal["delais"].append(dict(run_id=run.run_id, sonde=nom, delai_s=0, etats=etats))
    print("Délai contrôlé", nom, run.run_id, etats)


def executer(dossier):
    if not __debug__:
        raise RuntimeError("Exécuter sans -O")
    bag = DagBag(str(DAGS), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    jour, reprise = (bag.dags[n] for n in ("air_quality_daily_aggregation", "air_quality_backfill"))
    # La messagerie est testée séparément. Ne rien envoyer, même si la recette échoue.
    for dag in (jour, reprise):
        for t in dag.tasks:
            t.on_failure_callback = None
    dossier.mkdir(exist_ok=False, parents=True)
    journal = {"runs": [], "sondes": [], "delais": []}
    for nom in ("attendre_mesures", "attendre_traitement"):
        capteur = jour.get_task(nom)
        config = dict(nom=nom, mode=capteur.mode, intervalle_s=capteur.poke_interval,
                      delai_s=capteur.timeout, tentatives=capteur.retries + 1)
        journal["sondes"].append(config)
        print("Configuration", config)

    def lancer(dag, instant, params, tache):
        run = dag.test(execution_date=instant, run_conf=params)
        assert run.state == DagRunState.SUCCESS, run.state
        bilan = run.get_task_instance(tache).xcom_pull(task_ids=tache)
        resultat = dict(dag=dag.dag_id, run_id=run.run_id, parametres=params,
                        etat=str(run.state), bilan=bilan)
        journal["runs"].append(resultat)
        print("Exécution", resultat)
        return bilan

    with closing(batch.connexion()) as db, db.cursor() as cur:
        initialiser(cur)
        ajouter = """INSERT INTO air_quality_measurements
            (sensor_id,timestamp,pm2_5,pm10,is_anomaly) VALUES (%s,%s,%s,%s,%s)"""
        for valeur in (None, -1.0, float("inf"), float("nan")):
            cur.execute("SAVEPOINT donnee_invalide")
            cur.execute(ajouter, ("CAP_003", "2026-11-23 12:00", valeur, 15, False))
            refus(lambda: batch.confirmer_import(cur, date(2026, 11, 23), 1, "invalide"))
            cur.execute("ROLLBACK TO donnee_invalide")
        print("KAN-13 | PM2.5 NULL, négatif, infini ou NaN bloqué avant la clôture")
        cur.execute(ajouter, ("CAP_001", "2026-12-05 00:00", 10, 15, False))
        db.commit()
        ctx = dict(data_interval_start=T, data_interval_end=T+J)
        assert not batch.nouvelles(**ctx)
        verifier_delai(jour, "attendre_mesures", T-J, journal)
        cur.execute(ajouter, ("CAP_001", "2026-12-01 00:00", 12, 20, False))
        db.commit()
        assert batch.nouvelles(**ctx) and not batch.terminee(**ctx)
        cur.execute(ajouter, ("CAP_003", "2026-11-30 10:00", 9, 19, False))
        db.commit()
        verifier_delai(jour, "attendre_traitement", T, journal)
        cur.execute("SELECT to_regclass('public.air_quality_daily_summary')")
        assert cur.fetchone()[0] is None
        print("Autre jour ignoré, signal absent, aucune synthèse prématurée")
        batch.confirmer_import(cur, T.date(), 1, "lot-initial")
        db.commit()
        assert batch.terminee(**ctx)
        cur.execute(ajouter, ("CAP_001", "2026-12-01 23:59:59.999999", 85, 120, True))
        db.commit()
        assert not batch.terminee(**ctx)
        print("Arrivée tardive, clôture périmée tant que le lot reste à confirmer")
        cur.execute("""INSERT INTO kan14_outbox VALUES
            ('jour','{"timestamp":"2026-12-01T10:00:00Z"}', false),
            ('voisin','{"timestamp":"2026-12-06T00:00:00Z"}', false)""")
        refus(lambda: batch.confirmer_import(cur, T.date(), 2, "lot-incomplet"))
        cur.execute("UPDATE kan14_outbox SET sent=true WHERE event_key='jour'")
        batch.confirmer_import(cur, T.date(), 2, "lot-corrige")
        batch.confirmer_import(cur, (T+4*J).date(), 1, "voisin")
        db.commit()
        assert batch.terminee(**ctx)
        for fin in (T+J, T+5*J):
            lancer(jour, fin, {}, "aggregate_air_quality")
        rapprocher = (SQL / "kan18_rapprochement.sql").read_text()
        quotidien = exporter(cur, dossier / "quotidien.csv", rapprocher,
                             dict(debut=T.date(), fin_exclue=(T+J).date()))
        assert len(quotidien) == 1 and quotidien[0][-1] and quotidien[0][2] == 2
        # Trois jours avec deux valeurs par capteur, y compris les deux extrémités.
        for d in range(2, 5):
            for n in range(1, 4):
                capteur = f"CAP_{n:03d}"
                valeur = 10*d+n
                cur.execute(ajouter, (capteur, f"2026-12-{d:02d} 00:00", valeur, valeur+8, False))
                pic = 80 if n == 2 else valeur+5
                cur.execute(ajouter, (capteur, f"2026-12-{d:02d} 23:59:59.999999", pic, pic+20, pic > 75))
        batch.confirmer_import(cur, date(2026, 12, 2), 6, "historique-02")
        batch.confirmer_import(cur, date(2026, 12, 4), 6, "historique-04")
        db.commit()
        debut, fin = date(2026, 12, 2), date(2026, 12, 5)
        refus(lambda: batch.agreger(db, debut, fin))
        selection = """SELECT summary_date,sensor_id,source_rows,avg_pm2_5,peak_pm2_5,
                              avg_pm10,peak_pm10,anomaly_count FROM air_quality_daily_summary"""
        periode = "(summary_date >= %(debut)s AND summary_date < %(fin_exclue)s)"
        voisins = selection + " WHERE NOT " + periode + " ORDER BY 1,2"
        extrait = selection + " WHERE " + periode + " ORDER BY 1,2"
        cur.execute(extrait, BORNES)
        assert cur.fetchall() == [], "Écriture partielle pendant le refus"
        avant = exporter(cur, dossier / "voisins_avant.csv", voisins, BORNES)
        assert len(avant) == 2
        batch.confirmer_import(cur, date(2026, 12, 3), 6, "historique-03")
        db.commit()
        for i in (1, 2):
            bilan = lancer(reprise, T+(6+i)*J, BORNES, "recalculer")
            assert bilan["modifications"] == (9 if i == 1 else 0)
            lignes = exporter(cur, dossier / f"passage_{i}.csv", extrait, BORNES)
            assert len(lignes) == 9 and all(r[2] == 2 for r in lignes)
            assert exporter(cur, dossier / f"voisins_{i}.csv", voisins, BORNES) == avant
            comparatif = exporter(cur, dossier / f"comparatif_{i}.csv", rapprocher, BORNES)
            assert len(comparatif) == 9 and all(ligne[-1] for ligne in comparatif)
            db.commit()
        assert (dossier / "passage_1.csv").read_bytes() == (dossier / "passage_2.csv").read_bytes()
        assert not exporter(cur, dossier / "doublons.csv", (SQL / "kan19_doublons.sql").read_text())
        cur.execute("UPDATE kan14_outbox SET sent=true WHERE event_key='voisin'")
        batch.confirmer_import(cur, date(2026, 12, 6), 0, "import-vide")
        db.commit()
        refus(lambda: batch.agreger(db, fin+J, fin+2*J))
        mixte = batch.agreger(db, fin, fin+2*J)
        assert mixte["jours_vides"] == ["2026-12-06"] and mixte["modifications"] == 0
        for a, b in ((debut, debut), (fin, debut)):
            refus(lambda: batch.agreger(db, a, b))
        journal.update(syntheses=9, mesures=18, doublons=0, voisins_stables=len(avant),
                       ecarts=0, jour_vide_confirme=mixte["jours_vides"])
        (dossier / "runs.json").write_text(json.dumps(journal, ensure_ascii=False, indent=2)+"\n")
        print("PASS KAN-18/19 | 18 mesures | 9 synthèses | 0 écart | 0 doublon | 2 voisins stables")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sortie", type=Path, help="Dossier à créer pour les traces de recette")
    executer(parser.parse_args().sortie)
