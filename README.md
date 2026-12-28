# 🌍 Air Quality Data & MLOps Pipeline

Plateforme complète d'ingestion en temps réel, de détection d'anomalies et de prévision de la qualité de l'air (**PM2.5 à H+1**) basée sur **Apache Kafka, PostgreSQL, MLflow, FastAPI, Streamlit et Jenkins**.

---

## 🏗️ Architecture du Projet

Le système suit une architecture orientée événements (Event-Driven) couplée à un cycle de vie MLOps complet :

1. **Ingestion Temps Réel (`producer/producer.py`)** : Simule des capteurs IoT environnementaux (`CAP_001`, `CAP_002`, `CAP_003`) et publie les mesures (PM2.5, PM10, NO2, O3, Température, Humidité, GPS) vers le topic Kafka `raw_data`.
2. **Traitement ETL & Inférence (`spark/consumer_etl.py`)** :
   - Consomme les messages depuis `raw_data` et filtre les valeurs aberrantes.
   - Détecte automatiquement les pics de pollution (`is_anomaly` si `PM2.5 > 75.0` ou `PM10 > 150.0`).
   - Charge dynamiquement le dernier modèle de prévision depuis **MLflow** pour prédire le niveau de **PM2.5 à H+1** (`predicted_pm25_h1`) en utilisant l'historique récent du capteur (`lag1`).
   - Stocke les données enrichies dans **PostgreSQL** (`air_quality_measurements`) et route les flux vers les topics `processed_data` et `anomalies`.
3. **Orchestration & Qualité (`airflow/`)** :
   - DAG quotidien d'agrégation et de suivi des métriques (`air_quality_daily_aggregation.py`).
   - DAG de validation et d'approbation automatique des modèles avant mise en production (`air_quality_model_approval.py`).
4. **Entraînement & Tracking MLOps (`mlflow_app/`)** :
   - `prepare_dataset.py` : Extrait les mesures depuis PostgreSQL et construit les variables horaires et la cible H+1 par capteur (nécessite au moins 10 heures exploitables).
   - `train.py` : Évalue et compare trois approches (*Persistance*, *Régression Linéaire*, *Random Forest*) via la métrique **MAE**, puis enregistre le meilleur modèle dans le **MLflow Model Registry** (`pm25-h1`).
5. **API REST (`api/main.py`)** : Expose les mesures, les dernières prévisions par capteur, les alertes d'anomalies et permet de déclencher le réentraînement du modèle à la demande (`POST /retrain`) via **FastAPI**.
6. **Visualisation & Gouvernance (`dashboard/app.py`)** : Interface **Streamlit** multi-pages permettant le suivi en temps réel, l'analyse historique, la détection d'anomalies, les prévisions H+1 et le contrôle de la qualité des données (complétude, doublons, incohérences).
7. **Intégration Continue (`Jenkins`)** : Automatise l'exécution des tests unitaires et la validation de l'infrastructure Docker à chaque mise à jour de la branche `main`.

---

## 📂 Structure du Répertoire

```text
air-quality-datamlops/
├── airflow/                 # Orchestration et DAGs de réentraînement planifié
├── api/
│   └── main.py              # Service REST FastAPI (mesures, prévisions, anomalies, retrain)
├── dashboard/
│   └── app.py               # Interface de visualisation et gouvernance (Streamlit)
├── mlflow_app/
│   ├── prepare_dataset.py   # Construction du dataset supervisé (PostgreSQL)
│   └── train.py             # Entraînement, sélection de modèle et logging MLflow
├── producer/
│   └── producer.py          # Producteur Kafka des données de capteurs IoT
├── spark/
│   └── consumer_etl.py      # Consommateur ETL, inférence MLflow et stockage PostgreSQL
├── tests/                   # Suite de tests unitaires automatisés (unittest)
├── Dockerfile.jenkins       # Image Jenkins personnalisée (Python 3, Docker CLI, Compose v2)
├── Jenkinsfile              # Définition du pipeline CI/CD déclaratif
├── docker-compose.yml       # Infrastructure (Kafka, Zookeeper, PostgreSQL, MLflow, Jenkins)
└── requirements.txt         # Dépendances Python du projet
```

---

## 🚀 Installation & Guide d'Exécution

### 1. Environnement Python et Infrastructure Docker
```bash
git clone https://github.com/zahourboujmaa/air-quality-datamlops.git
cd air-quality-datamlops
python -m venv .venv
source .venv/Scripts/activate   # Windows (Git Bash)
pip install -r requirements.txt
docker compose up -d
```

### 2. Entraînement du Modèle (MLflow)
```bash
python mlflow_app/prepare_dataset.py
python mlflow_app/train.py
```

### 3. Flux et dashboard principal (KAN-11)

Compose démarre FastAPI et Streamlit. Ne pas les relancer sur les mêmes ports.
Pour alimenter la base principale, démarrer un seul consommateur puis un seul producteur
dans deux terminaux séparés, après lecture de [KAN14.md](KAN14.md) et configuration
de PGPASSWORD dans le terminal du consommateur.

- Consumer ETL : `python -m spark.stream_kan14 --apply`
- Producer IoT : `python -m producer.producer`

Voir [la recette et les ports alternatifs](RECETTE_EQUIPE.md) avant de démarrer si la démo
isolée est active. Les volumes et les données de la démo sont indépendants.

### 4. Interfaces Web
- **Dashboard Streamlit :** `http://localhost:8501`
- **Documentation API (Swagger) :** `http://localhost:8000/docs`
- **MLflow UI :** `http://localhost:5000`
- **Jenkins CI/CD :** `http://localhost:8081`

---

## 🔄 CI/CD & Workflow Git (Jenkins)

Ce projet intègre un pipeline d'Intégration Continue avec **Jenkins** exécuté dans Docker (`Dockerfile.jenkins`), couplé à une règle de protection de branche sur GitHub (`Protect main`).

### 1. Pipeline CI Automatisé
- **Environnement Persistant (`Dockerfile.jenkins`)** : Construit une image Jenkins préconfigurée avec Python 3, les dépendances du projet (`requirements.txt`), Docker CLI et Docker Compose v2.
- **Déclenchement Automatique** : Jenkins surveille la branche `main` toutes les 2 minutes (`H/2 * * * *`) via **Poll SCM**.
- **Étapes du Pipeline (`Jenkinsfile`)** : À chaque merge sur `main`, Jenkins récupère le code, exécute les tests unitaires (`unittest`) et valide la syntaxe du fichier `docker-compose.yml`.

### 2. Règles de Contribution Git (Protection de `main`)
Les push directs sur `main` sont bloqués. Tous les membres de l'équipe suivent ce workflow :
1. Créer une branche dédiée : `git checkout -b feature/nom-de-la-fonctionnalite`
2. Commiter et pousser les modifications : `git push origin feature/nom-de-la-fonctionnalite`
3. Ouvrir une **Pull Request (PR)** vers `main` sur GitHub et attendre la revue et l'approbation du mainteneur avant le merge.

---

## 👥 Équipe du Projet (Master Temps Aménagé — IA Embarquée 2025/2026)
- **Phase 1 (Ingestion & Streaming ETL) :** Zahour Boujamaa
- **Phase 2 (Orchestration Airflow & Tests) :** Khabbane Abdeljbar
- **Phase 3 (MLOps, MLflow & FastAPI) :** Babana Ahmed
- **Phase 4 (Dashboard Streamlit & Gouvernance) :** Rigati Mohammed
- **Encadrante :** Prof. Yasmine Laamari

<!-- KAN25 -->
## Démarrage et vérification KAN-25

Consulter [la procédure détaillée](KAN25.md). Sur une machine de test équipée de Docker,
utiliser un environnement Python dédié avec les dépendances du projet et
`python -m pip install -r requirements-kan22.txt`. Exécuter ensuite
`python verifier_kan25.py` pour vérifier Compose et le démarrage PostgreSQL isolé.
Le pipeline complémentaire est défini dans [Jenkinsfile.kan25](Jenkinsfile.kan25).

## Airflow et validation des modèles

Suivre [le démarrage Linux et WSL](AIRFLOW.md) pour KAN-17. Le DAG manuel
`air_quality_alert_test` lit PostgreSQL par défaut. Sur une instance de test,
`{"panne":true}` déclenche deux tentatives et une alerte SMTP finale.
Relancer avec `{"panne":false}` pour vérifier le retour au succès.

Le [calcul journalier et le backfill](KAN18_19.md) attendent une clôture explicite
par jour UTC. Installer la migration après KAN-14 avant de les activer.
La [décision MLflow](KAN21.md) reste désactivée par défaut. Les contrôles KAN-22
utilisent un alias temporaire. Voir [les résultats de recette](PREUVES_AIRFLOW.md).

## Démonstration isolée et intégration H+1

Depuis WSL, lancer `bash scripts/demo.sh up`, puis `bash scripts/demo.sh check`
après le démarrage de l’API. Ouvrir [Parcours des mesures](http://localhost:8501/Trace).
Voir [le guide de recette](RECETTE_H1.md) pour le test de panne, les limites,
la provenance et les critères avant fusion. Le fichier Compose historique reste indépendant.
