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
    if ti.dag_id == "air_quality_alert_test":
        diagnostic += " — échec volontaire de vérification"
    details = [sujet, f"Exécution : {ti.run_id}", f"Date UTC : {datetime.now(UTC).isoformat()}",
               f"Erreur : {diagnostic}", f"Journal : {ti.log_url}"]
    send_email(os.environ["AIR_QUALITY_ALERT_TO"], sujet,
               "<br>".join(escape(x) for x in details))


def plage(debut, fin, maintenant=None):
    a, b = date.fromisoformat(debut), date.fromisoformat(fin)
    if not a < b <= (maintenant or datetime.now(UTC)).date():
        raise ValueError("Période UTC vide, inversée ou non close")
    return a, b


def fenetre(ctx):
    a, b = (ctx[k].astimezone(UTC) for k in ("data_interval_start", "data_interval_end"))
    if a.time() != datetime.min.time() or b - a != JOUR:
        raise ValueError("Une journée UTC complète est requise")
    return a.date(), b.date()


def etat(cur, a, b):
    cur.execute("""
        SELECT COUNT(*), COUNT(*) FILTER (
            WHERE ingestion_time IS NOT NULL AND processing_time IS NULL)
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


def nouvelles(**ctx):
    with closing(connexion()) as db, db.cursor() as cur:
        cur.execute("""SELECT EXISTS (SELECT 1 FROM public.air_quality_measurements
                       WHERE timestamp >= %s AND timestamp < %s)""", fenetre(ctx))
        return cur.fetchone()[0]


def terminee(**ctx):
    a, b = fenetre(ctx)
    marge = timedelta(seconds=max(0, int(os.getenv("AIR_QUALITY_GRACE", "300"))))
    if datetime.now(UTC) < datetime.combine(b, datetime.min.time(), UTC) + marge:
        return False
    with closing(connexion()) as db, db.cursor() as cur:
        total, pret = etat(cur, a, b)
        return total > 0 and pret


def verifier(**ctx):
    with closing(connexion()) as db, db.cursor() as cur:
        total, pret = etat(cur, *fenetre(ctx))
        if not total or not pret:
            raise ValueError("Fenêtre vide ou encore en traitement")
        ctx["ti"].xcom_push(key="total_rows", value=total)


def agreger(db, a, b, attendu=None):
    """Transaction unique, bornes UTC [a,b[. Les données sources restent intactes."""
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
        total, pret = etat(cur, a, b)
        if not pret or not total or (attendu is not None and total != attendu):
            raise ValueError("Fenêtre vide, modifiée ou non finalisée")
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
        resultat = dict(debut=str(a), fin_exclue=str(b), mesures=total, modifications=cur.rowcount)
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
