# 🌍 Air Quality Data & MLOps Pipeline

Plateforme complète d'ingestion en temps réel, de détection d'anomalies et de prévision de la qualité de l'air (**PM2.5 à H+1**) basée sur **Apache Kafka, PostgreSQL, MLflow et FastAPI**.

---

## 🏗️ Architecture du Projet

Le système suit une architecture orientée événements (Event-Driven) couplée à un cycle de vie MLOps complet :

1. **Ingestion Temps Réel (`producer/producer.py`)** : Simule des capteurs IoT environnementaux et publie les mesures (PM2.5, PM10, NO2, O3, Température, Humidité, GPS) vers le topic Kafka `raw_data`.
2. **Traitement ETL & Inférence (`spark/consumer_etl.py`)** :
   - Consomme les messages depuis `raw_data` et filtre les valeurs aberrantes.
   - Détecte automatiquement les pics de pollution (`is_anomaly` si `PM2.5 > 75.0` ou `PM10 > 150.0`).
   - Charge dynamiquement le dernier modèle de prévision depuis **MLflow** pour prédire le niveau de **PM2.5 à H+1** (`predicted_pm25_h1`) en utilisant l'historique récent du capteur (`lag1`).
   - Stocke les données enrichies dans **PostgreSQL** (`air_quality_measurements`) et route les flux vers les topics `processed_data` et `anomalies`.
3. **Entraînement & Tracking MLOps (`mlflow_app/`)** :
   - `prepare_dataset.py` : Extrait les séries temporelles depuis PostgreSQL (avec bascule automatique sur `historique_simule.csv` lors de l'initialisation) et génère les variables décalées (`lag1`) et cibles (`H+1`).
   - `train.py` : Évalue et compare trois approches (*Persistance*, *Régression Linéaire*, *Random Forest*) via la métrique **MAE**, puis enregistre le meilleur modèle dans **MLflow**.
4. **API REST (`api/main.py`)** : Expose les mesures, les dernières prévisions par capteur, les alertes d'anomalies et permet de déclencher le réentraînement du modèle à la demande via **FastAPI**.

---

## 📂 Structure du Répertoire

```text
air-quality-datamlops/
├── airflow/                 # Orchestration et DAGs de réentraînement planifié
├── api/
│   └── main.py              # Service REST FastAPI (mesures, prévisions, anomalies, retrain)
├── dashboard/               # Interface de visualisation des données
├── mlflow_app/
│   ├── prepare_dataset.py   # Construction du dataset supervisé (PostgreSQL / CSV)
│   └── train.py             # Entraînement, sélection de modèle et logging MLflow
├── producer/
│   └── producer.py          # Producteur Kafka des données de capteurs
├── spark/
│   └── consumer_etl.py      # Consommateur ETL, inférence MLflow et stockage PostgreSQL
├── docker-compose.yml       # Infrastructure (Kafka, Zookeeper, PostgreSQL, MLflow)
├── historique_simule.csv    # Jeu de données historique de secours (cold-start)
└── requirements.txt         # Dépendances Python du projet