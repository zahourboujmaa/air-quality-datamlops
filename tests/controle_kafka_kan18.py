"""Test facultatif avec un cluster KRaft éphémère créé par tests/kafka_kan18.sh."""
from contextlib import closing
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from controle_kan1819 import initialiser, refus, batch
from scripts.cloture_kan18 import relever_offsets
from spark.stream_kan14 import process


def verifier():
    adresse = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    if not __debug__ or not adresse.startswith("127.0.0.1:") or not os.environ.get("KAN18_CLUSTER_TEST"):
        raise RuntimeError("Utiliser uniquement le lanceur de test isolé")
    instant = datetime(2026, 12, 2, tzinfo=timezone.utc)
    ctx = dict(data_interval_start=instant, data_interval_end=instant+batch.JOUR)
    with closing(batch.connexion()) as db, db.cursor() as cur:
        initialiser(cur)
        db.commit()
        with closing(KafkaAdminClient(bootstrap_servers=adresse)) as admin:
            assert admin.describe_cluster()["cluster_id"] == os.environ["KAN18_CLUSTER_TEST"]
            assert not admin.list_topics()
            admin.create_topics([NewTopic(topic, 2, 1) for topic in ("raw_data", "processed_data")])
        with closing(KafkaProducer(bootstrap_servers=adresse, acks="all")) as producteur, closing(
                KafkaConsumer("raw_data", bootstrap_servers=adresse, enable_auto_commit=False,
                              group_id="air_quality_etl_group", auto_offset_reset="earliest",
                              consumer_timeout_ms=18000)) as etl:
            for i in range(2):
                evenement = dict(sensor_id=f"CAP_00{i+1}", timestamp=instant.isoformat(),
                                 location=dict(lat=30, lon=-9), measurements=dict(pm2_5=10+i, pm10=20+i))
                producteur.send("raw_data", value=json.dumps(evenement).encode(), partition=i).get(timeout=10)
            recus = 0
            for msg in etl:
                assert process(db, producteur, msg.value) == "ok"
                assert not batch.terminee(**ctx)
                etl.commit()
                recus += 1
                if recus == 1:
                    refus(lambda: relever_offsets(0), TimeoutError)
                    print("Une partition confirmée seulement, clôture bloquée")
                else:
                    break
            assert recus == 2 and not batch.terminee(**ctx)
            fins, commits = relever_offsets(10)
            assert fins == commits == {0: 1, 1: 1}
            batch.confirmer_kafka(cur, instant.date(), fins, commits)
            db.commit()
            assert batch.terminee(**ctx)
            refus(lambda: batch.confirmer_import(cur, instant.date(), 2, "import-fictif"))
            cur.execute("SELECT count(*) FROM public.kan14_outbox WHERE sent")
            assert cur.fetchone()[0] == 2
            db.commit()
            bilan = batch.agreger(db, instant.date(), instant.date()+batch.JOUR)
            assert bilan["mesures"] == 2 and bilan["modifications"] == 2
            print("PASS Kafka KAN-18 | 2 partitions | 2 écritures et publications confirmées | 2 synthèses")


if __name__ == "__main__":
    verifier()
