# Airflow · exploitation et validation

Quatre DAGs couvrent la [PR 24](https://github.com/zahourboujmaa/air-quality-datamlops/pull/24) et ses compléments locaux. Les décisions de promotion sont désactivées par défaut. La métabase Airflow est séparée de la base des mesures.

| Ticket | DAG | Lancement |
|---|---|---|
| [KAN-17](https://air-quality.atlassian.net/browse/KAN-17) | `air_quality_alert_test` | Manuel, panne désactivée par défaut |
| [KAN-18](https://air-quality.atlassian.net/browse/KAN-18) | `air_quality_daily_aggregation` | Chaque jour à minuit UTC, attente d’un signal explicite |
| [KAN-19](https://air-quality.atlassian.net/browse/KAN-19) | `air_quality_backfill` | Manuel, dates obligatoires |
| [KAN-21](https://air-quality.atlassian.net/browse/KAN-21) | `air_quality_model_approval` | Toutes les 15 minutes si activé, ou sur demande |

## Préparer les deux environnements sous Linux ou WSL

Depuis la racine, contrôler `pwd`, `which python`, `echo "$VIRTUAL_ENV"` et `echo "$AIRFLOW_HOME"`. En WSL, si le virtualenv `air-quality-airflow` existe déjà, vérifier son chemin et sa version avant de le réutiliser. Les commandes ci-dessous proposent des dossiers neufs pour une installation isolée. Conserver les métadonnées des autres installations.

```bash
python3.12 -m venv "$HOME/venvs/air-quality-ml"
export KAN21_PYTHON="$HOME/venvs/air-quality-ml/bin/python"
"$KAN21_PYTHON" -m pip install -r requirements-kan22.txt 'numpy<2' 'pandas>=2,<3' \
  'scikit-learn>=1.5,<1.7' 'fastapi==0.115.14' 'httpx>=0.27,<0.29' 'pydantic>=2,<3' \
  'setuptools<81' psycopg2-binary 'kafka-python==3.0.13'
"$KAN21_PYTHON" -m pip check
python3.12 -m venv "$HOME/venvs/airflow-qualite"
source "$HOME/venvs/airflow-qualite/bin/activate"
python -m pip install -r requirements-airflow.txt
python -m pip check
airflow version
```

Les deux venv séparent SQLAlchemy 1.4 pour Airflow et 2.0 pour MLflow. Python 3.12, Airflow 2.10.5 et MLflow 2.11.3 ont été utilisés pour la recette. Un chemin `KAN21_PYTHON` absolu garantit que le worker lance le bon interpréteur.

## Rejouer la recette isolée

Depuis le venv Airflow, fournir les utilitaires PostgreSQL locaux, notamment `initdb`, `pg_ctl`, `createdb` et `psql`, ainsi que Graphviz (`dot`) et OpenSSL sur le PATH. Utiliser un compte Linux non root et un dossier de sortie neuf. Les ports locaux 55437, 18025, 18080 et 18793 doivent être libres. Pour inclure Kafka, vérifier Java 21, les ports 19092 et 19093 et définir `KAFKA_HOME` vers la distribution Apache Kafka 3.9.1. Le contrôle Kafka est explicitement signalé comme omis sans cette variable.

```bash
export PATH="$(pg_config --bindir):$PATH"
# Adapter ce chemin si Kafka est installé ailleurs
export KAFKA_HOME="$HOME/kafka_2.13-3.9.1"
bash tests/recette_airflow.sh "$HOME/recette-air-$(date -u +%Y%m%dT%H%M%SZ)"
```

Le [lanceur](tests/recette_airflow.sh) crée et arrête son propre cluster temporaire PostgreSQL, utilise des métadonnées SQLite neuves et un registre MLflow éphémère. Le script lance les tests du dépôt, les contrôles KAN-13 et KAN-16, un scheduler et un serveur web pour KAN-17, puis les contrôles du [lot quotidien et du backfill](KAN18_19.md) et de la [promotion](KAN21.md). Les données de test sont synthétiques. Les ports SMTP et HTTP sont liés à la boucle locale. Examiner les journaux avant diffusion, en particulier les URL, noms de machines et chemins.

## Démarrage d’une installation de test persistante

Dans chaque terminal du projet, activer le venv Airflow et exporter les variables suivantes, ainsi que le chemin du Python ML.

```bash
export AIR_QUALITY_PROJECT_ROOT="$PWD"
export AIRFLOW_HOME="$HOME/air-quality-airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export KAN21_PYTHON="$HOME/venvs/air-quality-ml/bin/python"
export KAN21_ACTIF=0 KAN21_PROMOUVOIR=0
```

Configurer la connexion PostgreSQL Airflow `air_quality` avec le gestionnaire de secrets du worker ou `AIRFLOW_CONN_AIR_QUALITY`. Exemple uniquement local avec authentification libpq par `PGPASSFILE` protégé et sans mot de passe dans la commande.

```bash
export AIRFLOW_CONN_AIR_QUALITY='postgresql://aq@127.0.0.1:5432/air_quality_test'
export AIRFLOW__SMTP__SMTP_HOST=127.0.0.1 AIRFLOW__SMTP__SMTP_PORT=18025
export AIRFLOW__SMTP__SMTP_STARTTLS=False AIRFLOW__SMTP__SMTP_SSL=False
export AIRFLOW__SMTP__SMTP_MAIL_FROM=airflow@example.invalid
export AIR_QUALITY_ALERT_TO=controle@example.invalid
```

Cet exemple désactive TLS exclusivement sur la boucle locale. Lancer un récepteur de test local dans un terminal dédié avec `python -m aiosmtpd -n -l 127.0.0.1:18025`. Pour la messagerie d’équipe, choisir le destinataire avec Ahmed, utiliser le chiffrement du fournisseur et une connexion SMTP protégée. Ne pas verser les identifiants dans Git.

Pour les mesures, initialiser KAN-25 et KAN-14 puis [la table de clôture](airflow/sql/kan18_cloture.sql) sur la bonne base. Sur des **métadonnées de test neuves**, initialiser Airflow et créer le premier compte local via l’invite interactive.

```bash
airflow db migrate
airflow users create --username controle --firstname Air --lastname Test --role Admin --email controle@example.invalid
airflow dags list-import-errors
airflow dags list
airflow dags show air_quality_daily_aggregation --save graphe.png
```

Dans deux terminaux distincts configurés comme ci-dessus, lancer `airflow scheduler` puis `airflow webserver -H 127.0.0.1 -p 8080`. Vérifier [la santé des services](http://127.0.0.1:8080/health) et la présence des quatre DAGs. Activer le quotidien après installation du signal de clôture. Pour un déploiement partagé, utiliser une métabase et un exécuteur adaptés au service de l’équipe.

## Injection de panne et retour au succès

Sur l’installation de test, activer uniquement le DAG manuel à contrôler. Attendre la fin du premier run avant de lancer le second.

```bash
airflow dags unpause air_quality_alert_test
airflow dags trigger air_quality_alert_test --conf '{"panne":true}'
airflow dags list-runs -d air_quality_alert_test
# Après le passage à failed et la réception d’une seule alerte
airflow dags trigger air_quality_alert_test --conf '{"panne":false}'
airflow dags list-runs -d air_quality_alert_test
```

La première tentative échoue puis une seconde est autorisée après cinq secondes. La notification finale contient le DAG, la tâche, l’identifiant du run, la date UTC et une cause contrôlée. Le texte arbitraire des exceptions reste dans le journal. Sans destinataire, une erreur de configuration est consignée. Le retour nominal exécute une lecture PostgreSQL en transaction de lecture seule. Vérifier `donnees_presentes=True` sur une base alimentée. Le [test avec scheduler](tests/controle_kan17.py) contrôle ces étapes et le nombre de messages.

Les délais, les commandes Kafka, le protocole d’import et la requête de rapprochement figurent dans [KAN18_19.md](KAN18_19.md). Les conditions de promotion, les paramètres de modèle et le contrôle d’alias sont dans [KAN21.md](KAN21.md). Consulter [la synthèse des contrôles](PREUVES_AIRFLOW.md) avant toute revue.
