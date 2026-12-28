"""Attester une fenêtre UTC depuis le groupe KAN-14 ou un import historique fini."""
import argparse
from contextlib import closing
from datetime import date
import os
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow/dags"))
import air_quality_batch as batch


def attendre_offsets(lecteur, delai):
    """Figer une seule fois les fins pour ne pas poursuivre les messages de demain."""
    from kafka import TopicPartition
    partitions = [TopicPartition("raw_data", p) for p in sorted(lecteur.partitions_for_topic("raw_data"))]
    if not partitions:
        raise ValueError("Topic raw_data absent ou inaccessible")
    limites = lecteur.end_offsets(partitions, timeout_ms=10000)
    fins = {p.partition: limites[p] for p in partitions}
    expiration = time.monotonic() + delai
    while True:
        commits = {p.partition: lecteur.committed(p, timeout_ms=10000) for p in partitions}
        print(f"raw_data | fins={fins} commits={commits}", flush=True)
        if all(commits[p] is not None and commits[p] >= fin for p, fin in fins.items()):
            if lecteur.partitions_for_topic("raw_data") != set(fins):
                raise ValueError("Partitions modifiées, reprendre la clôture")
            return fins, commits
        reste = expiration - time.monotonic()
        if reste <= 0:
            raise TimeoutError("Groupe KAN-14 en retard ou sans offset confirmé")
        time.sleep(min(5, reste))


def relever_offsets(delai):
    from kafka import KafkaConsumer
    # Sans abonnement, affectation ni poll, ce lecteur ne consomme aucun message.
    lecteur = KafkaConsumer(bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                            group_id="air_quality_etl_group", enable_auto_commit=False,
                            allow_auto_create_topics=False)
    try:
        return attendre_offsets(lecteur, delai)
    finally:
        lecteur.close(autocommit=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jour", type=date.fromisoformat)
    choix = parser.add_mutually_exclusive_group(required=True)
    choix.add_argument("--kafka", action="store_true")
    choix.add_argument("--import-ref", help="Identifiant du lot historique terminé")
    parser.add_argument("--attendu", type=int, help="Nombre de mesures du manifeste pour ce jour")
    parser.add_argument("--attente", type=int, default=300, help="Attente Kafka en secondes")
    args = parser.parse_args()
    if (args.attendu is None) != args.kafka or args.attente < 0:
        parser.error("--attendu accompagne uniquement --import-ref. L'attente est positive ou nulle.")
    if not batch.marge_ecoulee(args.jour):
        parser.error("Attendre la fin UTC du jour et la marge configurée")
    if args.kafka:
        fins, commits = relever_offsets(args.attente)
    with closing(batch.connexion()) as db, db, db.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        if args.kafka:
            batch.confirmer_kafka(cur, args.jour, fins, commits)
        else:
            batch.confirmer_import(cur, args.jour, args.attendu, args.import_ref)
    print(f"Clôture confirmée le {args.jour} UTC")


if __name__ == "__main__":
    main()
