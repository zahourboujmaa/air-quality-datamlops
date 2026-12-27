# Airflow — exploitation et recette

Les quatre DAGs se chargent depuis le dépôt. La base des métadonnées Airflow est distincte de la base des mesures. Le projet cible Airflow 2.10.5 sous Python 3.12. Conserver MLflow 2.11.3 dans le venv ML séparé de KAN-22, pour éviter le conflit SQLAlchemy.

## KAN-17 · Démarrage WSL

Depuis la racine du dépôt, dans un terminal WSL dédié, avec PostgreSQL disponible et le consommateur KAN-14 initialisé via KAN-25 :

```bash
export AIR_QUALITY_PROJECT_ROOT="$PWD"
export AIRFLOW_HOME="$HOME/air-quality-airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export KAN21_PYTHON="$HOME/venvs/air-quality-ml/bin/python"
python3.12 -m venv "$HOME/venvs/airflow-qualite"
source "$HOME/venvs/airflow-qualite/bin/activate"
python -m pip install 'apache-airflow==2.10.5' 'connexion<3' 'pendulum<4' 'setuptools<81' psycopg2-binary aiosmtpd
airflow db migrate
airflow dags list-import-errors
airflow dags list
```

Définir dans le gestionnaire de secrets du worker la connexion Airflow `air_quality` ou la variable `AIRFLOW_CONN_AIR_QUALITY` au format URI PostgreSQL (hôte, port, base, utilisateur et mot de passe encodés). Le compte doit lire les mesures et l'outbox et gérer la table de synthèse. Configurer `AIR_QUALITY_ALERT_TO` ainsi que le serveur SMTP Airflow (hôte, port, expéditeur, authentification et TLS du fournisseur). Garder les secrets hors du dépôt. Les variables doivent être présentes avant le démarrage et sur chaque worker.

Pour une installation locale neuve, lancer `airflow standalone` dans ce terminal. Pour une installation existante, utiliser le scheduler et le webserver habituels. Activer le DAG quotidien dans l'interface. Les deux DAGs manuels restent sans planification. Le test volontaire se déclenche uniquement sur un environnement de test par `airflow dags trigger air_quality_alert_test`. Son échec est attendu. Vérifier dans le courriel le DAG, la tâche, la date UTC, le type d'erreur et le lien du journal. Aucun texte brut d'exception n'est envoyé.

## KAN-18 · Journée UTC

Chaque run quotidien traite exclusivement son intervalle UTC [début, fin[. Les deux PythonSensor libèrent le worker entre sondages (60 s). Le premier attend au moins une mesure dans la journée. Le second attend la clôture, une marge de 300 s et l'absence de traitement ou d'envoi en attente pour cette fenêtre. Les lignes historiques sans ingestion_time sont considérées comme importées. Les autres jours n'empêchent pas la clôture. Le délai par sensor est de 3600 s. Régler AIR_QUALITY_GRACE et AIR_QUALITY_TIMEOUT en secondes. Cette règle ne garantit pas l'absence d'arrivées tardives. Relancer un backfill pour celles-ci.

Le contrôle transmet l'effectif via XCom. L'agrégation revérifie cet effectif, compte les lignes par jour et capteur et écrit en transaction. Les colonnes peak_pm2_5 et peak_pm10 sont ajoutées à la table existante. Les moyennes et pics ignorent les valeurs SQL NULL. Le contrôle indépendant ci-dessous doit correspondre à la synthèse.

```sql
SET TIME ZONE 'UTC';
SELECT timestamp::date, sensor_id, avg(pm2_5), avg(pm10), max(pm2_5), max(pm10),
       count(*) FILTER (WHERE is_anomaly), count(*)
FROM air_quality_measurements
WHERE timestamp >= DATE '2025-01-02' AND timestamp < DATE '2025-01-03'
GROUP BY 1,2 ORDER BY 1,2;
```

## KAN-19 · Reprise

Exemple sur les données de recette, à adapter aux jours réellement disponibles :

```bash
airflow dags trigger air_quality_backfill --conf '{"debut":"2025-01-01","fin_exclue":"2025-01-03"}'
```

Rejouer la même commande après la fin du premier run. Comparer les lignes ordonnées de air_quality_daily_summary avant et après. À sources constantes le second passage écrit zéro ligne. Seuls les groupes présents sont insérés ou actualisés. Aucune suppression automatique si les données sources sont purgées. Les intervalles inversés, ouverts ou entièrement vides sont rejetés.

## KAN-21 · Validation H+1

Le scheduler sonde toutes les 15 minutes si KAN21_ACTIF=1. Définir KAN22_URI, KAN22_MODELE et KAN22_ALIAS comme dans FastAPI et le consommateur. Utiliser exclusivement un registre de confiance et des artefacts contrôlés. L'alias candidat est le signal de disponibilité, distinct du champion. Il doit être positionné par le producteur d'un modèle réel validable. KAN-20 crée une simulation et ne déclenche aucune promotion réelle. Pour une vérification ponctuelle, fournir candidate_version entier à l'exécution manuelle. Le modèle doit être READY, le run FINISHED, le répertoire model lisible via KAN-22, les paramètres simulation=false, horizon_hours=1 et variables conformes à KAN-16.

La fenêtre impose 24 heures cibles UTC distinctes postérieures aux runs, tous capteurs confondus. Les deux heures sources supplémentaires alimentent les retards. Le candidat doit battre strictement la persistance et, s'il existe, le champion sur les mêmes observations. Par défaut seule la décision est journalisée. KAN21_PROMOUVOIR=1 autorise la mise à jour de l'alias après validation. Réserver ce droit à un seul processus. La relecture des alias détecte les changements concurrents sans garantir une transaction distribuée. Conserver le numéro précédent pour un retour manuel. Aucune promotion n'est nécessaire pour exécuter la recette.

## Recette isolée

Ne jamais réutiliser la base ni les métadonnées de l'équipe pour ces essais. Préparer une base PostgreSQL locale **vide** nommée kan19_controle sur un serveur dédié. Renseigner sa propre connexion AIRFLOW_CONN_AIR_QUALITY dans ce shell de test, avec hôte 127.0.0.1 ou localhost. Utiliser un nouveau schéma vide dans une nouvelle base pour chaque reprise de la recette. Le script refuse les tables existantes. Il ne supprime aucune base. Exécuter depuis la racine avec le venv Airflow et les variables de chemin ci-dessus.

```bash
export AIRFLOW_HOME="$(mktemp -d)"
export AIRFLOW__SMTP__SMTP_HOST=127.0.0.1 AIRFLOW__SMTP__SMTP_PORT=18025
export AIRFLOW__SMTP__SMTP_STARTTLS=False AIRFLOW__SMTP__SMTP_SSL=False
export AIRFLOW__SMTP__SMTP_MAIL_FROM=airflow@example.invalid AIR_QUALITY_ALERT_TO=controle@example.invalid
export KAN21_TEST_PYTHON="$KAN21_PYTHON"
airflow db migrate
"$KAN21_PYTHON" tests/controle_registre.py
python tests/controle_airflow.py
"$KAN21_PYTHON" -m unittest discover -s tests -v
"$KAN21_PYTHON" check_kan16.py
```

La recette utilise DAG.test, un récepteur SMTP local, PostgreSQL et un registre MLflow temporaire. Les horodatages des jeux sont synthétiques, y compris les heures futures utilisées pour simuler une fenêtre après entraînement. Le test de délai force un sondage négatif et un délai nul. Le journal de l'échec volontaire est normal. Voir [les résultats isolés](PREUVES_AIRFLOW.md). Restent à vérifier sur la cible le scheduler permanent, la messagerie de l'équipe, le registre réel et Jenkins.
