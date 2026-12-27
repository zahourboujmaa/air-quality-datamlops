"""Isolated integration test. Requires a disposable topic prefix on a local broker."""
from datetime import timedelta
import json
import uuid
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic
from spark.stream_kan14 import BROKER, connect, now, process, setup

def verify(ok, detail):
    if not ok:
        raise RuntimeError(detail)

def read(topic, expected):
    c = KafkaConsumer(bootstrap_servers=BROKER, group_id=None,
                      enable_auto_commit=False, consumer_timeout_ms=12000)
    try:
        tp = TopicPartition(topic, 0)
        c.assign([tp])
        c.seek(tp, 0)
        count = c.end_offsets([tp])[tp]
        verify(count == expected, f"{topic}: {count} au lieu de {expected}")
        rows = []
        for m in c:
            rows.append(m.value)
            if len(rows) == expected:
                break
        verify(len(rows) == expected, "lecture incomplète")
        return rows
    finally:
        c.close()

def main():
    db = connect()
    setup(db, temporary=True)
    prefix = "kan14_" + uuid.uuid4().hex[:16] + "_"
    names = [prefix+t for t in ("raw_data","processed_data","anomalies")]
    admin = KafkaAdminClient(bootstrap_servers=BROKER)
    p = KafkaProducer(bootstrap_servers=BROKER, acks="all")
    created = False
    try:
        admin.create_topics([NewTopic(t, 1, 1, topic_configs={"retention.ms":"3600000"}) for t in names])
        created = True
        start = now()-timedelta(seconds=4)
        def event(i, pm):
            return json.dumps(dict(sensor_id="CAP_001",timestamp=(start+timedelta(seconds=i)).isoformat(),
                location=dict(lat=30.4278, lon=-9.5981),measurements=dict(pm2_5=pm,pm10=27))).encode()
        messages = [event(0,17), event(0,17), event(0,21), b"{", event(1,95), event(2,12)]
        for raw in messages:
            p.send(names[0],value=raw).get(timeout=15)
        results = [process(db,p,raw,prefix) for raw in read(names[0],6)]
        print("Résultats", results)
        verify(results == ["ok","duplicate","conflict","invalid","anomaly","ok"],results)
        processed = [json.loads(x) for x in read(names[1],3)]
        alerts = [json.loads(x) for x in read(names[2],1)]
        verify(alerts == [processed[1]] and alerts[0]["is_anomaly"], "alerte incorrecte")
        with db, db.cursor() as cur:
            cur.execute("""SELECT count(*), count(latency_ms), count(*) FILTER(WHERE is_anomaly),
              count(*) FILTER(WHERE ingestion_time <= processing_time AND latency_ms >= 0)
              FROM pg_temp.air_quality_measurements""")
            stats = cur.fetchone()
            verify(stats == (3,3,1,3),stats)
        print("PASS KAN-14 | 6 entrées | 3 lignes temporaires | 3 sorties | 1 alerte")
    finally:
        db.close()
        p.close()
        try:
            if created:
                admin.delete_topics(names)
        finally:
            admin.close()

if __name__ == "__main__":
    main()
