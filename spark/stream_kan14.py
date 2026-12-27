"""Consumer KAN-14. Execute from project root with python -m spark.stream_kan14."""
import json
import logging
import math
import os
from datetime import datetime, timezone
from pathlib import Path

UTC = timezone.utc
BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
MEASURES = ("pm2_5", "pm10", "no2", "o3", "temperature", "humidity")


def now():
    return datetime.now(UTC)


def number(value, low=None, high=None):
    if type(value) not in (int, float) or not math.isfinite(value):
        raise ValueError("nombre invalide")
    if (low is not None and value < low) or (high is not None and value > high):
        raise ValueError("hors plage")
    return float(value)


def normalize(raw):
    data = json.loads(raw.decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError("objet attendu")
    sid = data["sensor_id"]
    if sid not in ("CAP_001", "CAP_002", "CAP_003"):
        raise ValueError("capteur inconnu")
    event = datetime.fromisoformat(data["timestamp"])
    if event.tzinfo is None:
        raise ValueError("fuseau absent")
    event = event.astimezone(UTC)
    pos, m = data["location"], data["measurements"]
    if not isinstance(pos, dict) or not isinstance(m, dict):
        raise ValueError("structure invalide")
    lat = number(pos["lat"], -90, 90)
    lon = number(pos["lon"], -180, 180)
    out = {}
    for key in MEASURES:
        v = m.get(key)
        if v is None and key not in MEASURES[:2]:
            out[key] = None
        elif key == "humidity":
            if type(v) is not int:
                raise ValueError("humidité entière attendue")
            number(v, 0, 100)
            out[key] = v
        else:
            out[key] = number(v, None if key == "temperature" else 0)
    return dict(sensor_id=sid, timestamp=event.isoformat(),
                location=dict(lat=lat, lon=lon), measurements=out,
                status=data.get("status", "active"),
                is_anomaly=out["pm2_5"] > 75 or out["pm10"] > 150)


def connect():
    import psycopg2
    return psycopg2.connect(host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"), dbname=os.getenv("POSTGRES_DB", "air_quality_db"),
        user=os.getenv("POSTGRES_USER", "admin"), connect_timeout=5,
        options="-c timezone=UTC -c lock_timeout=5000")


def setup(db, temporary=False):
    # Temporary relations shadow the permanent ones. Fail closed on setup errors.
    with db, db.cursor() as c:
        if temporary:
            c.execute("CREATE TEMP TABLE air_quality_measurements (sensor_id varchar(20), timestamp timestamp, lat float8, lon float8, pm2_5 float8, pm10 float8, no2 float8, o3 float8, temperature float8, humidity int, is_anomaly boolean, predicted_pm25_h1 float8)")
            c.execute("CREATE TEMP TABLE kan14_outbox (event_key text PRIMARY KEY, payload jsonb NOT NULL, sent boolean NOT NULL DEFAULT false)")
            c.execute("SET search_path TO pg_temp")
        if not temporary:
            c.execute(Path(__file__).with_name("kan25_init.sql").read_text(encoding="utf-8"))
        sql = Path(__file__).with_name("kan14.sql").read_text()
        c.execute(sql.split("CREATE TABLE IF")[0] if temporary else sql)


def process(db, producer, raw, prefix="", predict=None):
    received = now()
    try:
        rec = normalize(raw)
    except (ValueError, TypeError, KeyError, AttributeError, OverflowError, RecursionError) as error:
        logging.warning("Rejet de mesure : %s", type(error).__name__)
        return "invalid"
    sid = rec["sensor_id"]
    event = datetime.fromisoformat(rec["timestamp"])
    stamp = event.replace(tzinfo=None)
    key = sid + "|" + rec["timestamp"]
    values = (rec["location"]["lat"], rec["location"]["lon"],
              *(rec["measurements"][k] for k in MEASURES))
    with db, db.cursor() as c:
        c.execute("""INSERT INTO air_quality_measurements
          (sensor_id,timestamp,lat,lon,pm2_5,pm10,no2,o3,temperature,humidity,is_anomaly,ingestion_time)
          VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
          ON CONFLICT (sensor_id,timestamp) DO NOTHING RETURNING sensor_id""",
          (sid, stamp, *values, rec["is_anomaly"], received))
        inserted = c.fetchone()
        if inserted:
            forecast = predict(c, sid, stamp) if predict else None
            if isinstance(forecast, dict):
                rec.update(forecast)
                forecast = forecast["predicted_pm25_h1"]
            finished = now()
            delay = (finished-event).total_seconds()*1000
            rec.update(ingestion_time=received.isoformat(), processing_time=finished.isoformat(),
                       latency_ms=round(delay, 3) if delay >= 0 else None,
                       predicted_pm25_h1=forecast)
            c.execute("""UPDATE air_quality_measurements SET processing_time=%s,latency_ms=%s,
              predicted_pm25_h1=%s WHERE sensor_id=%s AND timestamp=%s""",
              (finished, rec["latency_ms"], forecast, sid, stamp))
            c.execute("INSERT INTO kan14_outbox(event_key,payload) VALUES(%s,%s)",
                      (key, json.dumps(rec, allow_nan=False)))
        else:
            c.execute("""SELECT lat,lon,pm2_5,pm10,no2,o3,temperature,humidity
                         FROM air_quality_measurements WHERE sensor_id=%s AND timestamp=%s""",
                      (sid, stamp))
            if c.fetchone() != values:
                logging.warning("Conflit de mesure %s", key)
                return "conflict"
    # Replaying after a failed publication resumes the pending outbox row.
    with db, db.cursor() as c:
        c.execute("SELECT payload FROM kan14_outbox WHERE event_key=%s AND NOT sent FOR UPDATE", (key,))
        item = c.fetchone()
        if not item:
            return "duplicate"
        payload = item[0]
        topics = ["processed_data"] + (["anomalies"] if payload["is_anomaly"] else [])
        for topic in topics:
            producer.send(prefix+topic, key=key.encode(), value=json.dumps(payload).encode()).get(timeout=15)
        c.execute("UPDATE kan14_outbox SET sent=true WHERE event_key=%s", (key,))
    return "anomaly" if payload["is_anomaly"] else "ok"


def main():
    from kafka import KafkaConsumer, KafkaProducer
    import sys
    logging.basicConfig(level=logging.INFO)
    if "--apply" not in sys.argv:
        raise SystemExit("Lire KAN14.md avant de lancer avec --apply.")
    prediction = None
    chemin = os.getenv("KAN16_MODELE_LOCAL")
    if os.getenv("KAN22_ACTIF") == "1":
        from kan22 import consommation
        prediction = consommation
    elif chemin:
        import joblib
        from kan16 import predicteur
        prediction = predicteur(joblib.load(chemin))
    db = connect()
    setup(db)
    consumer = KafkaConsumer("raw_data", bootstrap_servers=BROKER,
        group_id="air_quality_etl_group", enable_auto_commit=False, auto_offset_reset="earliest")
    producer = KafkaProducer(bootstrap_servers=BROKER, acks="all")
    try:
        for msg in consumer:
            result = process(db, producer, msg.value, predict=prediction)
            consumer.commit()
            print(msg.partition, msg.offset, result, flush=True)
    finally:
        consumer.close()
        producer.close()
        db.close()


if __name__ == "__main__":
    main()
