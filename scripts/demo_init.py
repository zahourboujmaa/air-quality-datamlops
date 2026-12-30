"""Jeu synthétique et modèle de démonstration hors registre partagé."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from spark.stream_kan14 import connect, setup, BROKER
from strict_h1 import NAME, publish
from kan22 import Registre


def main():
    uri = os.environ["KAN22_URI"]
    strict = os.getenv("KAN22_MODELE") == NAME
    if (os.getenv("KAN30_DEMO") != "1" or os.getenv("POSTGRES_DB") != "air_demo"
            or os.getenv("KAN22_MODELE") not in (NAME, "pm25-simulation-demo")
            or os.getenv("KAN22_ALIAS") != ("champion" if strict else "demo") or uri != os.getenv("MLFLOW_TRACKING_URI")
            or not uri.startswith("file:///") or os.getenv("KAN30_SOURCE")):
        raise RuntimeError("Utiliser exclusivement l'environnement de démonstration")
    with closing(KafkaAdminClient(bootstrap_servers=BROKER)) as admin:
        for topic in ("raw_data", "processed_data", "anomalies"):
            try:
                admin.create_topics([NewTopic(topic, 1, 1)])
            except TopicAlreadyExistsError:
                pass
    fin = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0, tzinfo=None)
    with closing(connect()) as db:
        setup(db)
        with db, db.cursor() as cur:
            cur.execute(Path("airflow/sql/kan18_cloture.sql").read_text())
            for h in range(168, 0, -1):
                t = fin - timedelta(hours=h)
                for i in range(1, 4):
                    pm = 12 + 3*i + (15 if t.hour in (7, 8, 17, 18) else 0) + t.hour % 5
                    cur.execute("""INSERT INTO air_quality_measurements
                        (sensor_id,timestamp,pm2_5,pm10,is_anomaly)
                        SELECT %s,%s,%s,%s,false WHERE NOT EXISTS
                        (SELECT 1 FROM air_quality_measurements WHERE sensor_id=%s
                         AND timestamp >= %s AND timestamp < %s)
                        ON CONFLICT DO NOTHING""",
                        (f"CAP_{i:03}", t, pm, pm*1.4, f"CAP_{i:03}", t, t+timedelta(hours=1)))
    if strict:
        report, _ = publish("/registry")
        print("Simulation stricte", report)
        return
    from mlflow_app import train
    r = Registre()
    run = train.main()
    version = train.mlflow.register_model(f"runs:/{run['run_id']}/model", r.nom)
    r.charger(version.version)
    r.client.set_registered_model_alias(r.nom, "demo", version.version)
    print("Simulation uniquement", r.nom, version.version)


if __name__ == "__main__":
    main()
