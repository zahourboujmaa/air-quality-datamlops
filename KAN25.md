# KAN-25 — Démarrage à vide et intégration continue

## Préparation du dépôt

Depuis la racine de la branche feature/KAN-25-demarrage-ci, appliquer une fois
`python installer_kan25.py` avant le commit. Après fusion, les modifications du README
et du consommateur font partie du dépôt et cette étape est inutile.

Sous WSL, utiliser Python 3.12 et le virtualenv air-quality-ml. Installer les dépendances
du projet et requirements-kan22.txt, puis vérifier avec python -m pip check.
Garder les dépendances Airflow dans leur environnement distinct.

## Services et contrôle isolé

Vérifier que Docker Desktop est lancé. Sous WSL la commande docker.exe --context
desktop-linux cible le moteur Windows. Sur un agent Linux le script appelle docker.
Depuis la racine, exécuter les commandes suivantes.

    python verifier_kan25.py --compose-seul
    python -m unittest discover -s tests -p "test_kan25.py" -v
    python check_kan16.py
    python verifier_kan25.py

Le dernier contrôle vérifie la configuration Compose et lance uniquement un conteneur
PostgreSQL 15 dédié, avec port local dynamique, données en mémoire et mot de passe
aléatoire. Le premier lancement peut télécharger l’image. L’agent doit joindre le moteur
local via 127.0.0.1. Le test refuse le port 5432 et les tables déjà présentes. Il initialise
le schéma, insère une mesure, répète l’initialisation et rejoue la mesure. Kafka est simulé.
La suppression finale vise uniquement l’identifiant créé par ce test. Ne pas utiliser
docker compose down -v. Ce contrôle ne démarre pas la pile complète.

Pour une installation neuve sur un hôte dédié, valider docker compose config --services,
puis docker compose up -d et docker compose ps. Vérifier les ports configurés avant démarrage.
Confirmer PostgreSQL, ZooKeeper, Kafka et MLflow, puis vérifier avec KAN-11 la disponibilité
de Streamlit sur le port 8501. Les noms et ports effectifs dépendent du Compose du dépôt.
Sur le poste déjà utilisé, conserver les services en place. Utiliser une connexion libpq
ou les variables protégées du projet pour le consommateur, sans secrets dans Git.

## Historique, entraînement et activation

Dans l’environnement de simulation WSL, utiliser python kan15.py --import-test uniquement
avec le conteneur postgres_air du projet. L’import cible air_quality_kan15_test et doit
produire 6 048 lignes sans ajout au second passage. Contrôler les 498 exemples avec
python check_kan16.py --postgres. Le backfill quotidien KAN-19 reste à vérifier séparément.

Utiliser python kan20.py pour évaluer le candidat sans le publier. Réserver
python kan20.py --enregistrer-test à la création délibérée d’une version sur le registre
de test du port 5001. La publication ne promeut pas le candidat.

Après validation de KAN-21, régler KAN22_URI, KAN22_MODELE, KAN22_ALIAS et KAN22_ACTIF=1
de manière identique dans les deux processus. Vérifier la version autorisée et les huit
entrées. Dans un environnement dédié, lancer python -m uvicorn api.main:app et
python -m spark.stream_kan14 --apply dans deux terminaux, puis python producer/producer.py
pour le flux simulé. Ne pas utiliser le modèle de simulation pour le flux de production.
La démonstration complète et la reprise relèvent de KAN-26.

## Jenkins

Configurer un job Pipeline depuis le dépôt sur la branche publiée avec Script Path
Jenkinsfile.kan25. Agent Linux de confiance avec Python 3.12, venv, Git, accès aux
dépendances et moteur Docker local avec Compose v2. Limiter ce job aux branches revues.
Le fichier complémentaire laisse le Jenkinsfile existant intact. Si un job existe déjà,
rapprocher ses étapes de ces contrôles avant de choisir le point d’entrée définitif.

Joindre au ticket le SHA du commit, le numéro du build, le statut de chaque étape, les
résultats de parité et de démarrage, puis les preuves de coordination KAN-11 et KAN-19.
Ne pas publier le contenu de .env ou la configuration Compose résolue.
