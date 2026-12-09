# Air Quality Intelligence — Dashboard & Data Governance

## 1. Présentation

Air Quality Intelligence est une interface interactive de
monitoring, d'analyse et de gouvernance des données de
qualité de l'air.

Ce module constitue la quatrième phase du projet
Air Quality DataOps & MLOps.

Il exploite les données collectées par les capteurs IoT
simulés, traitées par le pipeline Kafka et stockées dans
PostgreSQL.

Le Dashboard communique avec FastAPI pour accéder aux
mesures et aux prévisions, et avec MLflow pour consulter
les performances et les métadonnées des modèles.

## 2. Objectifs

- Visualiser les mesures de qualité de l'air.
- Suivre les concentrations de PM2.5 et PM10.
- Analyser les évolutions temporelles.
- Identifier les anomalies de pollution.
- Consulter les prévisions Machine Learning.
- Comparer les performances des modèles.
- Contrôler la qualité des données.
- Améliorer la traçabilité des modèles.
- Exporter les données et les rapports de qualité.

## 3. Technologies utilisées

| Technologie | Rôle |
|---|---|
| Python | Développement du Dashboard |
| Streamlit | Interface web interactive |
| Plotly | Visualisations interactives |
| Pandas | Manipulation et analyse des données |
| Requests | Communication avec FastAPI |
| MLflow | Suivi des expériences Machine Learning |
| Graphviz | Visualisation de l'architecture |
| Streamlit Autorefresh | Actualisation automatique |
| FastAPI | Exposition des données via API REST |
| PostgreSQL | Stockage des mesures |
| Apache Kafka | Gestion des flux de données |
| Docker | Exécution des services techniques |

## 4. Architecture

Le Dashboard s'intègre dans l'architecture globale
du projet selon le flux suivant :

```mermaid
flowchart TD
    A[Capteurs IoT simulés] --> B[Apache Kafka]
    B --> C[Consumer ETL]
    C --> D[PostgreSQL]
    C --> E[Topic processed_data]
    C --> F[Topic anomalies]
    D --> G[FastAPI]
    D --> H[Entraînement ML]
    I[Historique CSV] --> H
    H --> J[MLflow]
    J --> C
    G --> K[Dashboard Streamlit]
    J --> K
```

Le Dashboard constitue la couche de visualisation
et de gouvernance du système.

Il récupère les mesures via FastAPI et les métadonnées
des expériences Machine Learning via MLflow.

## 5. Structure du module

```text
dashboard/
├── .streamlit/
│   └── config.toml
├── app.py
├── api_client.py
├── utils.py
├── requirements.txt
├── README.md
└── pages/
    ├── 1_Temps_Reel.py
    ├── 2_Analyse_Historique.py
    ├── 3_Anomalies.py
    ├── 4_Prevision_ML.py
    └── 5_Data_Governance.py
```

### Description des fichiers

- `app.py` : page principale et indicateurs globaux.
- `api_client.py` : communication avec FastAPI.
- `utils.py` : fonctions utilitaires et préparation
  des données.
- `pages/` : pages fonctionnelles du Dashboard.
- `.streamlit/config.toml` : configuration de
  l'interface Streamlit.
- `requirements.txt` : dépendances du module.

## 6. Installation et démarrage

### 6.1. Prérequis

- Python 3.11 recommandé.
- Git.
- Docker Desktop.
- Docker Compose.
- Services Kafka, PostgreSQL et MLflow.
- API FastAPI opérationnelle.

### 6.2. Cloner le projet

```bash
git clone https://github.com/zahourboujmaa/air-quality-datamlops.git
cd air-quality-datamlops
```

### 6.3. Créer un environnement virtuel

Sous Windows PowerShell :

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 6.4. Installer les dépendances

Depuis la racine du projet :

```bash
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
python -m pip install -r dashboard/requirements.txt
python -m pip check
```

### 6.5. Démarrer les services Docker

```bash
docker compose up -d
docker compose ps
```

### 6.6. Démarrer FastAPI

Dans un terminal dédié, depuis la racine du projet :

```bash
python -m uvicorn api.main:app --host 127.0.0.1 --port 8000
```

Documentation interactive de l'API :

http://localhost:8000/docs

### 6.7. Démarrer le pipeline de données

Dans deux terminaux distincts, avec l'environnement
virtuel activé :

```bash
python spark/consumer_etl.py
```

```bash
python producer/producer.py
```

Pour générer un modèle si aucun modèle exploitable
n'est disponible, suivre la procédure d'entraînement
du module MLOps :

```bash
python mlflow_app/train.py
```

### 6.8. Démarrer le Dashboard

Depuis la racine du projet :

```bash
cd dashboard
python -m streamlit run app.py
```

Accéder à l'application :

http://127.0.0.1:8501

### 6.9. Services accessibles

| Service | Adresse |
|---|---|
| Dashboard | http://localhost:8501 |
| FastAPI | http://localhost:8000 |
| Swagger UI | http://localhost:8000/docs |
| MLflow | http://localhost:5000 |
| PostgreSQL | localhost:5432 |
| Kafka | localhost:9092 |

## 7. Fonctionnalités du Dashboard

### 7.1. Vue d'ensemble

La page principale fournit une synthèse des données
environnementales disponibles.

Principaux indicateurs :

- Nombre de capteurs.
- Nombre de mesures analysées.
- Concentration moyenne de PM2.5.
- Concentration moyenne de PM10.
- Taux d'anomalies.
- État de connexion à FastAPI.

### 7.2. Monitoring en temps réel

Cette page permet de suivre les mesures récentes
des capteurs.

Fonctionnalités :

- Actualisation automatique.
- Sélection des capteurs.
- Visualisation des concentrations de polluants.
- Suivi des dernières mesures.

### 7.3. Analyse historique

Cette page permet d'étudier les évolutions temporelles
des mesures disponibles.

Fonctionnalités :

- Analyse des tendances.
- Comparaison des capteurs.
- Visualisation des séries temporelles.
- Analyse des concentrations de PM2.5 et PM10.

L'analyse est limitée aux données accessibles via
l'API actuelle.

### 7.4. Détection des anomalies

Cette page permet de visualiser les événements de
pollution identifiés par le pipeline ETL.

Les règles de détection du projet sont :

- PM2.5 > 75 µg/m³.
- PM10 > 150 µg/m³.

Ces seuils constituent des règles opérationnelles
du projet et ne doivent pas être interprétés comme
des seuils réglementaires universels.

### 7.5. Prévisions Machine Learning

Cette page présente :

- Le nombre de prévisions disponibles.
- Le nombre de prévisions manquantes.
- Le taux de couverture des prévisions.
- Les dernières prévisions par capteur.
- La comparaison des mesures et des prévisions.
- Les performances enregistrées dans MLflow.
- L'historique des prévisions disponibles.

Les résultats MLflow correspondent au dernier
entraînement terminé et ne garantissent pas que
ce modèle est actuellement chargé par le Consumer.

### 7.6. Data Governance

Cette page est consacrée au contrôle de la qualité
des données et à la gouvernance des modèles.

Elle comprend :

- Les indicateurs de qualité des données.
- Le Data Quality Score.
- Les contrôles de conformité.
- Le dictionnaire des données.
- Le diagramme de Data Lineage.
- La gouvernance des modèles Machine Learning.
- Les risques et recommandations.
- L'export des rapports de qualité.

## 8. Data Quality Management

La qualité des données est évaluée selon quatre
dimensions principales.

### 8.1. Complétude

Évalue la présence des informations nécessaires
dans les données analysées.

### 8.2. Unicité

Évalue l'absence de doublons selon les règles
d'identification retenues.

### 8.3. Validité

Vérifie le respect des formats, des types et
des contraintes définies.

### 8.4. Cohérence

Vérifie la compatibilité logique et physique
des mesures.

Par exemple, une concentration PM2.5 supérieure
à PM10 peut révéler une incohérence potentielle
dans les données simulées.

### 8.5. Data Quality Score

Le score global est calculé à partir de la moyenne
à poids égaux des quatre dimensions :

DQS = (Complétude + Unicité + Validité + Cohérence) / 4

Chaque dimension est exprimée en pourcentage.

Ce score constitue un indicateur interne au projet,
et non une certification officielle de qualité.

### 8.6. Résultat observé

Lors d'un test portant sur 200 mesures :

| Dimension | Résultat |
|---|---:|
| Complétude | 100 % |
| Unicité | 100 % |
| Validité | 100 % |
| Cohérence | 76,5 % |
| Data Quality Score | 94,1 % |

Ces valeurs correspondent à un instant donné
et évoluent avec les nouvelles données.

## 9. Data Lineage

Le Data Lineage représente la circulation logique
des données entre les composants du système :

1. Génération des mesures par les capteurs simulés.
2. Transmission des données via Kafka.
3. Nettoyage et enrichissement par le Consumer ETL.
4. Stockage dans PostgreSQL.
5. Exploitation pour l'entraînement Machine Learning.
6. Enregistrement des expériences dans MLflow.
7. Exposition des données via FastAPI.
8. Visualisation et gouvernance dans Streamlit.

Le diagramme représente l'architecture logique.
Il ne constitue pas un mécanisme de traçabilité
automatique au niveau de chaque enregistrement.

## 10. Model Governance

MLflow permet de consulter les métadonnées du dernier
entraînement terminé :

- Nom de l'expérience.
- Identifiant du Run.
- Statut de l'entraînement.
- Méthode sélectionnée.
- Modèle sauvegardé.
- Métriques de performance.
- Lien vers l'expérience MLflow.

Nom de l'expérience :

`Air_Quality_Forecasting`

## 11. Résultats Machine Learning

Lors de l'entraînement du 8 décembre 2026,
trois méthodes ont été comparées.

### Résultats en validation

| Modèle | MAE (µg/m³) |
|---|---:|
| Persistance | 10,071 |
| Régression linéaire | 7,639 |
| Random Forest | 8,382 |

La régression linéaire a été sélectionnée car
elle présente la plus faible MAE en validation.

### Résultats sur le jeu de test

| Indicateur | Résultat |
|---|---:|
| Modèle sélectionné | Régression linéaire |
| MAE du modèle | 10,301 µg/m³ |
| MAE de la persistance | 11,629 µg/m³ |
| Amélioration relative | 11,42 % |

L'amélioration est calculée comme suit :

Amélioration (%) =
(MAE Persistance - MAE Modèle) / MAE Persistance × 100

Ces résultats proviennent d'un entraînement réalisé
sur des données simulées. Ils ne constituent pas
une validation sur des données environnementales réelles.

## 12. API REST

Le Dashboard exploite les endpoints suivants :

| Méthode | Endpoint | Fonction |
|---|---|---|
| GET | `/` | État de l'API |
| GET | `/measurements` | Récupération des mesures |
| GET | `/predictions/latest` | Dernières prévisions |
| GET | `/anomalies` | Récupération des anomalies |

L'API permet également de déclencher un
réentraînement via `POST /retrain`.

Cet endpoint appartient au module API/MLOps.

## 13. Export des données

Le module propose des fonctionnalités d'export CSV,
notamment :

- Rapport de qualité des données.
- Mesures non conformes.
- Dictionnaire des données.

Ces exports facilitent l'analyse externe,
la documentation et le suivi des problèmes de qualité.

## 14. Résilience et gestion des erreurs

Le Dashboard intègre une gestion des indisponibilités
des services externes.

### Indisponibilité de FastAPI

Un message d'erreur est affiché lorsque l'API
n'est pas accessible.

Les fonctionnalités dépendantes des mesures ne
peuvent pas être alimentées tant que la connexion
n'est pas rétablie.

### Indisponibilité de MLflow

En cas d'arrêt de MLflow :

- Un avertissement explicite est affiché.
- Les détails techniques sont accessibles séparément.
- Les mesures et les prévisions déjà enregistrées
  restent consultables si FastAPI est disponible.
- Les contrôles de qualité restent opérationnels.
- Les métadonnées MLflow sont temporairement
  indisponibles.

Le rétablissement de MLflow permet de retrouver
les informations relatives aux expériences.

## 15. Tests réalisés

| Test | Résultat |
|---|---|
| Installation des dépendances | Réussi |
| Vérification des dépendances avec pip check | Réussi |
| Compilation des fichiers Python | Réussi |
| Démarrage du Dashboard | Réussi |
| Connexion à FastAPI | Réussi |
| Récupération des mesures | Réussi |
| Affichage des prévisions ML | Réussi |
| Connexion à MLflow | Réussi |
| Récupération des métriques MLflow | Réussi |
| Calcul du Data Quality Score | Réussi |
| Affichage du Data Lineage | Réussi |
| Gestion de l'arrêt de FastAPI | Réussi |
| Gestion de l'arrêt de MLflow | Réussi |
| Rétablissement de la connexion MLflow | Réussi |

Les tests réalisés sont principalement des tests
fonctionnels et d'intégration manuels.

### Vérification syntaxique

Depuis la racine du projet :

```bash
python -m compileall dashboard
```

### Vérification des dépendances

```bash
python -m pip check
```

### Vérification de MLflow

Sous PowerShell :

```powershell
Invoke-WebRequest -Uri http://localhost:5000/health -UseBasicParsing
```

## 16. Limites et recommandations

| Limite | Recommandation |
|---|---|
| Données simulées | Valider sur des données réelles |
| Incohérences PM2.5 / PM10 | Améliorer la génération et les contrôles |
| Fréquences temporelles différentes | Aligner entraînement et inférence |
| Horizon H+1 non entièrement garanti | Vérifier la définition temporelle des cibles |
| Version du modèle actif non exposée | Associer le Run ID aux prévisions |
| API limitée à 200 mesures | Ajouter pagination et agrégations |
| Fuseau horaire non confirmé | Standardiser les timestamps en UTC |
| Versions client et serveur MLflow différentes | Valider et harmoniser les versions |
| Tests principalement manuels | Ajouter des tests automatisés |

## 17. Perspectives d'amélioration

- Intégration de données environnementales réelles.
- Mise en place de tests automatisés.
- Monitoring de la dérive des données.
- Monitoring de la dérive des performances ML.
- Versionnement des modèles utilisés en inférence.
- Extension des fonctionnalités de Data Lineage.
- Amélioration de la profondeur historique.
- Mise en place d'un système d'alertes.
- Conteneurisation du Dashboard.
- Intégration dans un pipeline CI/CD.

## 18. Contribution au projet

Phase 4 — Dashboard, Visualization & Data Governance.

Cette phase assure la restitution des données,
le suivi des prévisions Machine Learning,
la visualisation des anomalies et le contrôle
de la qualité des données.

Elle complète les composants d'ingestion,
de traitement, de stockage et de Machine Learning
développés dans les autres phases du projet.

---

Air Quality Intelligence | DataOps & MLOps