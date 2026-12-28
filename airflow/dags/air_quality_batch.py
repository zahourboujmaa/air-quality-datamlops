"""Traitement PostgreSQL commun au DAG quotidien et au rattrapage."""
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from html import escape
import logging
import os

UTC = timezone.utc
JOUR = timedelta(days=1)


def connexion():
    import psycopg2
    from airflow.hooks.base import BaseHook
    cfg = BaseHook.get_connection("air_quality")
    return psycopg2.connect(host=cfg.host, port=cfg.port or 5432, dbname=cfg.schema,
                            user=cfg.login, password=cfg.password, connect_timeout=10,
                            options="-c timezone=UTC -c statement_timeout=120000")


def alerte(context):
    from airflow.utils.email import send_email
    ti = context["ti"]
    erreur = context.get("exception")
    sujet = f"Échec Airflow | {ti.dag_id} | {ti.task_id}"
    # Ne pas transférer le texte brut des exceptions (identifiants, URI).
    diagnostic = type(erreur).__name__
    if ti.dag_id == "air_quality_alert_test" and context.get("params", {}).get("panne") is True:
        diagnostic += " — échec volontaire de vérification"
    details = [sujet, f"Exécution : {ti.run_id}", f"Date UTC : {datetime.now(UTC).isoformat()}",
               f"Erreur : {diagnostic}", f"Journal : {ti.log_url}"]
    destinataire = os.environ.get("AIR_QUALITY_ALERT_TO", "").strip()
    if not destinataire:
        logging.error("Alerte non envoyée pour %s. Configurer AIR_QUALITY_ALERT_TO.", ti.run_id)
        return
    send_email(destinataire, sujet,
               "<br>".join(escape(x) for x in details))


def plage(debut, fin, maintenant=None):
    a, b = date.fromisoformat(debut), date.fromisoformat(fin)
    if not a < b <= (maintenant or datetime.now(UTC)).date():
        raise ValueError("Période UTC vide, inversée ou non close")
    return a, b


def fenetre(ctx):
    bornes = [ctx[k] for k in ("data_interval_start", "data_interval_end")]
    if any(d.utcoffset() is None for d in bornes):
        raise ValueError("L'intervalle Airflow doit porter un fuseau")
    a, b = (d.astimezone(UTC) for d in bornes)
    if a.time() != datetime.min.time() or b - a != JOUR:
        raise ValueError("Une journée UTC complète est requise")
    return a.date(), b.date()


def marge_ecoulee(jour):
    marge = timedelta(seconds=max(0, int(os.getenv("AIR_QUALITY_GRACE", "300"))))
    return datetime.now(UTC) >= datetime.combine(jour + JOUR, datetime.min.time(), UTC) + marge


def etat(cur, a, b):
    """Vérifier l'écriture et l'outbox sans en déduire la fin du flux Kafka."""
    cur.execute("""
        SELECT COUNT(*), COUNT(*) FILTER (
            WHERE (ingestion_time IS NOT NULL AND processing_time IS NULL)
               OR pm2_5 IS NULL OR pm10 IS NULL OR pm2_5 < 0 OR pm10 < 0
               OR pm2_5 >= 'Infinity'::float8 OR pm10 >= 'Infinity'::float8)
        FROM public.air_quality_measurements
        WHERE timestamp >= %s AND timestamp < %s
    """, (a, b))
    total, en_attente = cur.fetchone()
    cur.execute("""
        SELECT EXISTS (SELECT 1 FROM public.kan14_outbox
            WHERE NOT sent AND (payload->>'timestamp')::timestamptz >= %s
                           AND (payload->>'timestamp')::timestamptz < %s)
    """, (a, b))
    publication_en_attente = cur.fetchone()[0]
    return total, not (en_attente or publication_en_attente)


def _confirmer(cur, jour, effectif, reference, offsets=None):
    from psycopg2.extras import Json
    if not marge_ecoulee(jour):
        raise ValueError("Journée UTC non close ou marge non écoulée")
    total, pret = etat(cur, jour, jour + JOUR)
    if not pret or total != effectif:
        raise ValueError("Volume, particules ou état ETL non conformes")
    cur.execute("""
        INSERT INTO public.kan18_cloture (jour, effectif, origine, reference, offsets)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (jour) DO UPDATE SET
            effectif=excluded.effectif, origine=excluded.origine, reference=excluded.reference,
            offsets=excluded.offsets, confirme_le=clock_timestamp()
    """, (jour, total, "kafka" if offsets else "import", reference, Json(offsets) if offsets else None))


def confirmer_import(cur, jour, effectif, reference):
    """Manifeste d'un import historique terminé, jamais d'un flux en cours."""
    cur.execute("""SELECT EXISTS (SELECT 1 FROM public.air_quality_measurements
                   WHERE timestamp >= %s AND timestamp < %s AND ingestion_time IS NOT NULL)""",
                (jour, jour + JOUR))
    if cur.fetchone()[0]:
        raise ValueError("Des mesures Kafka exigent une confirmation par offsets")
    _confirmer(cur, jour, effectif, reference)


def confirmer_kafka(cur, jour, fins, commits):
    """Les offsets Kafka et les commits désignent le prochain message à lire."""
    if not fins or set(fins) != set(commits):
        raise ValueError("Ensemble de partitions incomplet ou modifié")
    offsets = {}
    for partition, fin in fins.items():
        commit = commits[partition]
        if type(fin) is not int or fin < 0 or type(commit) is not int or commit < fin:
            raise ValueError("Offset de fin non confirmé sur chaque partition")
        offsets[str(partition)] = {"fin": fin, "commit": commit}
    cur.execute("""SELECT count(*) FROM public.air_quality_measurements
                   WHERE timestamp >= %s AND timestamp < %s""", (jour, jour + JOUR))
    _confirmer(cur, jour, cur.fetchone()[0], "raw_data/air_quality_etl_group", offsets)


def etat_jour(cur, jour):
    total, pret = etat(cur, jour, jour + JOUR)
    cur.execute("SELECT effectif, origine FROM public.kan18_cloture WHERE jour = %s", (jour,))
    signal = cur.fetchone()
    pret = pret and marge_ecoulee(jour) and signal is not None and signal[0] == total
    logging.info("Clôture UTC jour=%s mesures=%s signal=%s prêt=%s", jour, total,
                 signal if signal else "absent", pret)
    return total, pret


def nouvelles(**ctx):
    bornes = fenetre(ctx)
    with closing(connexion()) as db, db.cursor() as cur:
        cur.execute("""SELECT EXISTS (SELECT 1 FROM public.air_quality_measurements
                       WHERE timestamp >= %s AND timestamp < %s)""", bornes)
        trouve = cur.fetchone()[0]
        logging.info("Présence UTC jour=%s mesures_disponibles=%s", bornes[0], trouve)
        return trouve


def terminee(**ctx):
    with closing(connexion()) as db, db.cursor() as cur:
        total, pret = etat_jour(cur, fenetre(ctx)[0])
        return total > 0 and pret


def verifier(**ctx):
    with closing(connexion()) as db, db.cursor() as cur:
        total, pret = etat_jour(cur, fenetre(ctx)[0])
        if not total or not pret:
            raise ValueError("Fenêtre vide ou encore en traitement")
        ctx["ti"].xcom_push(key="total_rows", value=total)


def agreger(db, a, b, attendu=None):
    """Une seule transaction. Toute journée non confirmée annule la période."""
    plage(a.isoformat(), b.isoformat())
    with db, db.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        cur.execute("SET LOCAL TIME ZONE 'UTC'")
        cur.execute("SELECT pg_advisory_xact_lock(171819)")
        cur.execute("""CREATE TABLE IF NOT EXISTS public.air_quality_daily_summary (
            summary_date date, sensor_id varchar(50), avg_pm2_5 double precision,
            avg_pm10 double precision, anomaly_count integer, source_rows integer,
            PRIMARY KEY(summary_date, sensor_id))""")
        cur.execute("""ALTER TABLE public.air_quality_daily_summary
            ADD COLUMN IF NOT EXISTS peak_pm2_5 double precision,
            ADD COLUMN IF NOT EXISTS peak_pm10 double precision""")
        total, vides = 0, []
        jour = a
        while jour < b:
            nombre, pret = etat_jour(cur, jour)
            if not pret:
                raise ValueError(f"Clôture absente, périmée ou traitement incomplet le {jour}")
            if not nombre:
                vides.append(str(jour))
            total += nombre
            jour += JOUR
        if not total or (attendu is not None and total != attendu):
            raise ValueError("Fenêtre vide ou modifiée")
        # Une source purgée ne doit pas conduire à certifier d'anciens agrégats.
        cur.execute("""SELECT EXISTS (
            SELECT 1 FROM public.air_quality_daily_summary s
            WHERE s.summary_date >= %s AND s.summary_date < %s AND NOT EXISTS (
                SELECT 1 FROM public.air_quality_measurements m
                WHERE m.sensor_id=s.sensor_id AND m.timestamp >= s.summary_date
                  AND m.timestamp < s.summary_date + 1))""", (a, b))
        if cur.fetchone()[0]:
            raise ValueError("Synthèse sans groupe source, vérifier une éventuelle purge")
        cur.execute("""
            INSERT INTO public.air_quality_daily_summary AS s
            (summary_date,sensor_id,avg_pm2_5,avg_pm10,peak_pm2_5,peak_pm10,anomaly_count,source_rows)
            SELECT timestamp::date,sensor_id,avg(pm2_5),avg(pm10),max(pm2_5),max(pm10),
                   count(*) FILTER (WHERE is_anomaly),count(*)
            FROM public.air_quality_measurements
            WHERE timestamp >= %s AND timestamp < %s
            GROUP BY timestamp::date,sensor_id
            ON CONFLICT (summary_date,sensor_id) DO UPDATE SET
                avg_pm2_5=excluded.avg_pm2_5, avg_pm10=excluded.avg_pm10,
                peak_pm2_5=excluded.peak_pm2_5, peak_pm10=excluded.peak_pm10,
                anomaly_count=excluded.anomaly_count, source_rows=excluded.source_rows
            WHERE (s.avg_pm2_5,s.avg_pm10,s.peak_pm2_5,s.peak_pm10,s.anomaly_count,s.source_rows)
                IS DISTINCT FROM (excluded.avg_pm2_5,excluded.avg_pm10,excluded.peak_pm2_5,
                                  excluded.peak_pm10,excluded.anomaly_count,excluded.source_rows)
        """, (a, b))
        resultat = dict(debut=str(a), fin_exclue=str(b), mesures=total, modifications=cur.rowcount,
                        jours_vides=vides)
        logging.info("Agrégation UTC %s", resultat)
        return resultat


def quotidien(**ctx):
    attendu = ctx["ti"].xcom_pull(task_ids="check_measurements", key="total_rows")
    with closing(connexion()) as db:
        return agreger(db, *fenetre(ctx), attendu=int(attendu))


def rattraper(**ctx):
    p = ctx["params"]
    bornes = plage(p["debut"], p["fin_exclue"])
    with closing(connexion()) as db:
        return agreger(db, *bornes)
