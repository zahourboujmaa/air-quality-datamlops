# Vérification de bout en bout de la prévision PM2.5 H+1

Le scénario entraîne un modèle sur des mesures PostgreSQL synthétiques, le
fait approuver par Airflow et vérifie que FastAPI utilise la version approuvée.

## Préparer les services de test

Démarrer PostgreSQL avec `docker compose up -d postgres`. Depuis PowerShell, dans
le dossier du projet, créer la base de test si elle n'existe pas, puis injecter les mesures.

```powershell
docker exec postgres_air createdb -U admin air_quality_test
Get-Content -Raw tests/sql/seed_air_quality_test.sql | docker exec -i postgres_air psql -U admin -d air_quality_test -v ON_ERROR_STOP=1
```

Utiliser un serveur MLflow de test joignable depuis WSL sur le port 5001,
avec SQLite et un stockage d'artefacts servi par MLflow. S'il n'existe pas encore :

```powershell
docker run -d --name mlflow_registry_test -p 127.0.0.1:5001:5000 ghcr.io/mlflow/mlflow:v2.11.3 mlflow server --host 0.0.0.0 --port 5000 --backend-store-uri sqlite:////tmp/mlflow-test.db --serve-artifacts --artifacts-destination /tmp/mlflow-test-artifacts
```

## Entraîner et approuver

Dans Ubuntu/WSL, depuis la racine du dépôt, utiliser un environnement Python
avec les dépendances ML du projet et MLflow 2.11.3. Utiliser un environnement
Airflow 2.10.5 avec les mêmes dépendances ML, notamment la même version de
scikit-learn et `setuptools<81` pour la compatibilité avec MLflow 2.11.3.

Choisir un nom de modèle neuf dans le registre de test pour obtenir une version 1.

```bash
export POSTGRES_DB=air_quality_test
export MLFLOW_TRACKING_URI=http://localhost:5001
export MLFLOW_MODEL_NAME="pm25-h1-e2e-$(date -u +%Y%m%d%H%M%S)"
echo "$MLFLOW_MODEL_NAME"
python mlflow_app/train.py
```

Activer l'environnement Airflow dans le même terminal, puis exécuter :

```bash
export AIRFLOW_HOME="$HOME/airflow-air-quality-test"
airflow db migrate
airflow dags test -S "$PWD/airflow/dags/air_quality_model_approval.py" -c '{"candidate_version":1}' air_quality_model_approval
```

Vérifier `state=success` et le message d'activation de la version 1. Le modèle
doit battre la persistance sur le lot de validation de ce scénario.

## Servir et contrôler la prévision

Réactiver l'environnement ML dans le même terminal et démarrer FastAPI.

```bash
python -m uvicorn api.main:app --host 127.0.0.1 --port 8001
```

Dans un second terminal Ubuntu/WSL depuis la racine du dépôt, remplacer
`NOM_AFFICHE` par le nom affiché lors de l'entraînement.

```bash
python3 tests/check_forecast_api.py --model NOM_AFFICHE --version 1
```

Le contrôle attend une prévision finie, le bon nom, la bonne version et une
réponse HTTP 422 pour une requête incomplète. Les scores des données
synthétiques servent à vérifier le fonctionnement du pipeline.
