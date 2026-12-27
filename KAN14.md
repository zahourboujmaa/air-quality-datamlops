# KAN-14 | Contrôle du flux de mesures

Branche fix/KAN-14-streaming-reliability, base 634d82b. Extraction à la racine du dépôt. Le test fonctionne avec le producteur et le consommateur habituels arrêtés. Ne pas lancer les deux consommateurs simultanément sur le même groupe.

## Validation dans WSL

Depuis la racine du dépôt, activer la venv air-quality-ml puis lancer

    python -m unittest discover -s tests -p test_kan14.py -v
    read -rsp "Mot de passe PostgreSQL : " PGPASSWORD
    echo
    PGPASSWORD="$PGPASSWORD" python check_kan14.py
    unset PGPASSWORD

Le rôle doit pouvoir créer des tables temporaires. Par défaut, localhost, port 5432, base air_quality_db, rôle admin. Les variables POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB et POSTGRES_USER permettent de les modifier. KAFKA_BOOTSTRAP_SERVERS vaut localhost:9092 par défaut.

Le contrôle crée trois topics locaux avec un préfixe aléatoire kan14_, puis demande la suppression de ces seuls topics. Les données SQL de test sont temporaires. Aucun événement ne vise les trois topics habituels. Un échec de nettoyage Kafka peut laisser ces topics de test. Le scénario envoie six messages dont une répétition, un conflit, un JSON invalide, un pic et une dernière mesure normale. Trois lignes et une alerte sont attendues. Les horodatages de test sont artificiellement décalés. Ne pas reporter ces latences comme mesures de performance.

## Exécution sur le flux réel après validation uniquement

Le point d’entrée alternatif est python -m spark.stream_kan14 --apply avec PGPASSWORD disponible. Il requiert la table existante. Il applique spark/kan14.sql dans une transaction sur la base choisie. Il ajoute trois colonnes, un index unique et une table de suivi des publications. Les lignes historiques demeurent sans latence calculée. Un doublon existant peut bloquer la création de l’index. Ne pas supprimer les anciennes données pour contourner une erreur.

La nouvelle entrée couvre l’ingestion et les alertes. Les nouvelles prévisions restent NULL en attendant le raccordement du champion horaire (KAN-16 et KAN-22). Le consumer original reste disponible. Les anciens timestamps sans fuseau sont supposés UTC. Les nouveaux événements sont convertis en UTC avant écriture. La latence mesure le temps entre génération et fin du calcul ETL avant validation SQL et envoi Kafka. Une valeur négative donne NULL. La mesure exclut le rafraîchissement Streamlit.

Le dédoublonnage en base utilise le capteur et l’instant UTC. La comparaison porte sur les coordonnées et les mesures. Le rejet d’un message invalide ou divergent est journalisé. Le stockage de la mesure et de la publication en attente est atomique. Après un échec d’envoi, relancer le processus avec le même groupe pour rejouer le message. La livraison Kafka est au moins une fois. Une interruption après publication et avant confirmation SQL peut dupliquer une sortie. Les consommateurs aval peuvent dédupliquer par clé. Prévoir une politique de purge des publications confirmées pour un déploiement prolongé.

## Après réussite

    git add -- spark/stream_kan14.py spark/kan14.sql tests/test_kan14.py check_kan14.py KAN14.md
    git diff --cached --stat
    git commit -m "KAN-14 Fiabiliser le flux Kafka et mesurer la latence ETL"
    git push -u origin fix/KAN-14-streaming-reliability

Joindre les résultats réels à la PR. Valider séparément le démarrage du consumer, la reprise après arrêt et le parcours du message dans le dashboard avant de remplacer le service habituel.
