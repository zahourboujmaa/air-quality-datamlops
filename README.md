# 🌍 Air Quality Data & MLOps Pipeline

Plateforme complète d'ingestion en temps réel, de détection d'anomalies et de prévision de la qualité de l'air (**PM2.5 à H+1**) basée sur **Apache Kafka, PostgreSQL, MLflow, FastAPI et Jenkins**.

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
   - `prepare_dataset.py` : Extrait les mesures depuis PostgreSQL et construit les variables horaires et la cible H+1 par capteur. L'entraînement demande au moins dix heures exploitables après préparation.
   - `train.py` : Évalue et compare trois approches (*Persistance*, *Régression Linéaire*, *Random Forest*) via la métrique **MAE**, puis enregistre le meilleur modèle dans **MLflow**.
4. **API REST (`api/main.py`)** : Expose les mesures, les dernières prévisions par capteur, les alertes d'anomalies et permet de déclencher le réentraînement du modèle à la demande via **FastAPI**.
5. **Intégration Continue (`Jenkins`)** : Automatise l'exécution des tests unitaires et la validation de l'infrastructure Docker à chaque mise à jour de la branche `main`.

---

## 📂 Structure du Répertoire

```text
air-quality-datamlops/
├── airflow/                 # Orchestration et DAGs de réentraînement planifié
├── api/
│   └── main.py              # Service REST FastAPI (mesures, prévisions, anomalies, retrain)
├── dashboard/               # Interface de visualisation des données (Streamlit)
├── mlflow_app/
│   ├── prepare_dataset.py   # Construction du dataset supervisé (PostgreSQL / CSV)
│   └── train.py             # Entraînement, sélection de modèle et logging MLflow
├── producer/
│   └── producer.py          # Producteur Kafka des données de capteurs
├── spark/
│   └── consumer_etl.py      # Consommateur ETL, inférence MLflow et stockage PostgreSQL
├── tests/                   # Suite de tests unitaires automatisés (unittest)
├── Dockerfile.jenkins       # Image Jenkins personnalisée (Python 3, Docker CLI, Compose v2)
├── Jenkinsfile              # Définition du pipeline CI/CD déclaratif
├── docker-compose.yml       # Infrastructure (Kafka, Zookeeper, PostgreSQL, MLflow, Jenkins)
└── requirements.txt         # Dépendances Python du projet
```

---

## 🔄 CI/CD & Workflow Git (Jenkins)

Ce projet intègre un pipeline d'Intégration Continue avec **Jenkins** exécuté dans Docker (`Dockerfile.jenkins`), couplé à une règle de protection de branche sur GitHub (`Protect main`).

### 1. Pipeline CI Automatisé
* **Environnement Persistant (`Dockerfile.jenkins`)** : Construit une image Jenkins préconfigurée avec Python 3, les dépendances du projet (`requirements.txt`), Docker CLI et Docker Compose v2.
* **Déclenchement Automatique** : Jenkins surveille la branche `main` toutes les 2 minutes (`H/2 * * * *`) via **Poll SCM**.
* **Étapes du Pipeline (`Jenkinsfile`)** : À chaque merge sur `main`, Jenkins récupère le code, exécute les tests unitaires (`unittest`) et valide la syntaxe du fichier `docker-compose.yml`.
* **Accès à l'interface** : Une fois les conteneurs démarrés (`docker compose up -d --build`), Jenkins est accessible sur `http://localhost:8081`.

### 2. Règles de Contribution Git (Protection de `main`)
Les push directs sur `main` sont bloqués. Tous les membres de l'équipe doivent suivre ce workflow :
1. Créer une branche dédiée : `git checkout -b feature/nom-de-la-fonctionnalite`
2. Commiter et pousser les modifications : `git push origin feature/nom-de-la-fonctionnalite`
3. Ouvrir une **Pull Request (PR)** vers `main` sur GitHub et attendre la revue et l'approbation du mainteneur avant le merge.