# KAN-24 — Monitoring ML et DataOps

## Installation
Depuis la racine du dépôt sur la branche KAN-24, installer les dépendances
dans un environnement Python dédié :
```
python -m pip install -r requirements.txt
python -m pip install -r dashboard/requirements.txt
python -m pip install httpx
python -m unittest discover -s tests -p "test_kan24*.py" -v
```
Les fichiers de monitoring sont déjà versionnés : aucun installateur supplémentaire.
Relancer uniquement les services absents : `python -m uvicorn api.main:app --port 8000`
et `python -m streamlit run dashboard/app.py --server.port 8501`.
Les tests de routes et de pagination utilisent des réponses contrôlées ; ils ne prouvent
pas l'accès au champion ou à Airflow réel.

## Sources et définitions
- PostgreSQL : lecture seule, UTC, snapshot cohérent, aucune migration. Les mesures sont agrégées par capteur et heure en conservant les paires finies et positives ou nulles selon KAN-16.
- KAN-14/KAN-22 : prévisions avec envoi confirmé dans kan14_outbox (sent=true), heure cible et modèle/version explicites. Le champ processed_at correspond à processing_time en fin de traitement ETL. La date de publication Kafka est inconnue. eligible_processed compte les prévisions retenues avant appariement. Premier traitement valide avant la clôture par capteur, heure cible et version. Les heures cibles ouvertes, les valeurs historiques sans métadonnées, les prévisions traitées à partir de la clôture et les cibles sans observation sont exclues. Si l'outbox a été purgée, la couverture est partielle. La MAE observée utilise les paires appariées et non la MAE du dernier entraînement.
- MLflow : alias configuré explicitement dans FastAPI (KAN22_ACTIF=1, KAN22_URI, KAN22_MODELE, KAN22_ALIAS). Le modèle de simulation par défaut n'est pas utilisé comme champion de production. Le registre et les versions observées dans les événements sont présentés séparément. Les mêmes paramètres validés doivent être utilisés par le Consumer. Aucune promotion automatique.
- Dérive : huit variables KAN-16 de deux heures closes consécutives. Référence historique de durée identique, décalage sélectionnable, sans chevauchement. Minimum 10 vecteurs par période et écart-type de référence non nul pour score = |moyenne actuelle - moyenne référence| / écart-type référence. Seuil indicatif 1, pas un test statistique. Référence historique, non nécessairement les données d'entraînement : documenter les dates et choix. Les périodes manquantes donnent N/D.
- Airflow 2 : API REST v1 de lecture. Configurer KAN24_AIRFLOW_URL (adresse webserver de confiance, sans /api/v1), KAN24_AIRFLOW_USER et KAN24_AIRFLOW_PASSWORD si Basic Auth est activée, ou KAN24_AIRFLOW_TOKEN selon configuration. Ne pas committer les secrets. KAN24_DAG_IDS (liste séparée par virgules) permet de préciser les DAGs réellement déployés, y compris le backfill KAN-19. Les DAGS absents restent indisponibles. Taux de succès et durée moyenne calculés sur les runs démarrés dans la période sélectionnée et terminés avant le cutoff, states success/failed. Airflow 3 nécessite adaptation de l'API/authentification.

## Vérification réelle avant fermeture
1. Vérifier l'alias du champion avec l'équipe après validation KAN-21. Ne pas promouvoir le candidat de simulation KAN-20.
2. Confirmer les mêmes paramètres KAN-22 côté API et Consumer, puis laisser passer au moins deux heures closes consécutives pour inférence et attendre la clôture de la cible. Vérifier les prévisions alignées et l'effectif ; exporter le CSV.
3. Sélectionner une période de référence suffisamment renseignée (et expliciter qu'il s'agit d'une référence historique), vérifier et exporter la dérive.
4. Vérifier Airflow API et les DAGs réels, notamment KAN-19, comparer les durées et taux à l'interface Airflow.
5. Joindre résultats et captures Jira et demander relecture. Aucun score ne doit être simulé ou remplacé par zéro.
