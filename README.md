# 🌍 Air Quality DataOps & MLOps Pipeline

Système complet de collecte, traitement en temps réel, agrégation quotidienne, prédiction par Machine Learning et visualisation de la qualité de l'air (PM2.5 & PM10) pour trois villes marocaines (**Agadir**, **Casablanca**, **Rabat**).

---

## 🏗️ Architecture & Pipeline

1. **Ingestion & Streaming (Temps réel) :**
   - **Producer (`producer/producer.py`) :** Simule les relevés de 3 capteurs (`CAP_001`, `CAP_002`, `CAP_003`) toutes les 2 secondes vers **Apache Kafka** (topic `raw_data`), incluant 10 % d'anomalies simulées.
   - **Consumer (`spark/consumer_etl.py`) :** Consomme le flux Kafka, nettoie les données, détecte les anomalies (`PM2.5 > 75` ou `PM10 > 150`), publie vers `processed_data` / `anomalies` et insère dans **PostgreSQL**.
2. **Orchestration & Traitement Batch :**
   - **Apache Airflow (`airflow/dags/air_quality_daily_aggregation.py`) :** DAG quotidien (`@daily`) qui vérifie les mesures et calcule les moyennes journalières ainsi que le nombre d'anomalies dans la table `air_quality_daily_summary`.
3. **Machine Learning & API (En cours — Branche `feature/ml-api`) :**
   - **MLflow (`mlflow_app/`) :** Entraînement et suivi des modèles de prédiction `PM2.5`.
   - **FastAPI (`api/`) :** Exposition des prédictions via une API REST.
4. **Visualisation (À venir — Branche `feature/dashboard`) :**
   - **Dashboard (`dashboard/`) :** Interface interactive pour le suivi en temps réel et les alertes.

---

## 📂 Structure du Projet

```text
air-quality-datamlops/
├── airflow/
│   └── dags/
│       └── air_quality_daily_aggregation.py   # DAG d'agrégation quotidienne
├── api/                                       # API FastAPI (Phase 3)
├── dashboard/                                 # Tableau de bord Streamlit (Phase 4)
├── mlflow_app/                                # Scripts d'entraînement MLflow (Phase 3)
├── producer/
│   └── producer.py                            # Simulateur des capteurs IoT vers Kafka
├── spark/
│   └── consumer_etl.py                        # Traitement streaming et stockage PostgreSQL
├── tests/
│   └── test_air_quality_aggregation.py        # Tests unitaires (unittest)
├── docker-compose.yml                         # Infrastructure (Zookeeper, Kafka, Postgres, MLflow)
├── requirements.txt                           # Dépendances Python
└── README.md