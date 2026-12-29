# KAN-27 — Registre des contributions et planning

Relevé Jira du 28/12/2026. Les assignations ne sont pas une preuve d’auteur ; les dates de clôture Jira ne sont pas des dates de travail. Le Gantt Excel existant conserve ses périodes proposées (à confirmer).

| Ticket | Intitulé | Assigné Jira | Statut | Clôture Jira |
|---|---|---|---|---|
| [KAN-1](https://air-quality.atlassian.net/browse/KAN-1) | Déploiement infrastructure Docker Compose (Kafka, Zookeeper, PostgreSQL, MLflow) | Zahourboujmaa | Terminé | — |
| [KAN-2](https://air-quality.atlassian.net/browse/KAN-2) | Simulation des capteurs IoT et publication Kafka (producer/producer.py) | Zahourboujmaa | Terminé | 2026-12-11 |
| [KAN-3](https://air-quality.atlassian.net/browse/KAN-3) | Pipeline Streaming Consumer ETL et détection d'anomalies (spark/consumer_etl.py) | Zahourboujmaa | Terminé | 2026-12-11 |
| [KAN-4](https://air-quality.atlassian.net/browse/KAN-4) | Conception du DAG quotidien Apache Airflow (airflow/dags/air_quality_daily_aggregation.py) | ABDELJABBAR KHABBANE | Terminé | 2026-12-11 |
| [KAN-5](https://air-quality.atlassian.net/browse/KAN-5) | Écriture de la suite de tests unitaires (tests/test_air_quality_aggregation.py) | ABDELJABBAR KHABBANE | Terminé | 2026-12-11 |
| [KAN-6](https://air-quality.atlassian.net/browse/KAN-6) | Ingénierie des variables temporelles H+1 (mlflow_app/prepare_dataset.py) | Babana | Terminé | 2026-12-11 |
| [KAN-7](https://air-quality.atlassian.net/browse/KAN-7) | Entraînement, évaluation et registre des modèles sous MLflow (mlflow_app/train.py) | Babana | Terminé | 2026-12-11 |
| [KAN-8](https://air-quality.atlassian.net/browse/KAN-8) | Développement de l'API REST FastAPI et réentraînement POST /retrain (api/main.py) | Babana | Terminé | 2026-12-11 |
| [KAN-9](https://air-quality.atlassian.net/browse/KAN-9) | Développement du Dashboard interactif Streamlit multi-pages (dashboard/app.py) | Rigati mohamed | Terminé | 2026-12-11 |
| [KAN-10](https://air-quality.atlassian.net/browse/KAN-10) | Implémentation des indicateurs de gouvernance et qualité des données | Rigati mohamed | Terminé | 2026-12-11 |
| [KAN-11](https://air-quality.atlassian.net/browse/KAN-11) | Intégration Docker du Dashboard Streamlit (docker-compose.yml) | Zahourboujmaa | En revue | — |
| [KAN-12](https://air-quality.atlassian.net/browse/KAN-12) | Finalisation DataOps & MLOps — Qualité de l’air et prévision PM2.5 à H+1 | Babana | En cours | — |
| [KAN-13](https://air-quality.atlassian.net/browse/KAN-13) | [T01] Valider le contrat des mesures et la version de départ | Babana | En revue | — |
| [KAN-14](https://air-quality.atlassian.net/browse/KAN-14) | [T02] Fiabiliser Kafka et mesurer la latence du flux | Babana | Terminé | 2026-12-27 |
| [KAN-15](https://air-quality.atlassian.net/browse/KAN-15) | [T03] Préparer un historique de test reproductible | Babana | Terminé | 2026-12-27 |
| [KAN-16](https://air-quality.atlassian.net/browse/KAN-16) | [T04] Unifier les huit variables horaires de prévision H+1 | Babana | Terminé | 2026-12-27 |
| [KAN-17](https://air-quality.atlassian.net/browse/KAN-17) | [T05] Configurer Airflow et tester les alertes sur échec | ABDELJABBAR KHABBANE | Terminé | 2026-12-28 |
| [KAN-18](https://air-quality.atlassian.net/browse/KAN-18) | [T06] Ajouter les deux sensors au DAG quotidien | ABDELJABBAR KHABBANE | Terminé | 2026-12-28 |
| [KAN-19](https://air-quality.atlassian.net/browse/KAN-19) | [T07] Créer un DAG de backfill et vérifier son idempotence | ABDELJABBAR KHABBANE | Terminé | 2026-12-28 |
| [KAN-20](https://air-quality.atlassian.net/browse/KAN-20) | [T08] Réentraîner et versionner le candidat à huit variables | Babana | Terminé | 2026-12-27 |
| [KAN-21](https://air-quality.atlassian.net/browse/KAN-21) | [T09] Valider la promotion du candidat MLflow avec Airflow | ABDELJABBAR KHABBANE | Terminé | 2026-12-28 |
| [KAN-22](https://air-quality.atlassian.net/browse/KAN-22) | [T10] Aligner FastAPI et le consumer sur le même champion | Babana | Terminé | 2026-12-27 |
| [KAN-23](https://air-quality.atlassian.net/browse/KAN-23) | [T11] Vérifier le rafraîchissement et afficher la latence | Rigati mohamed | En cours | — |
| [KAN-24](https://air-quality.atlassian.net/browse/KAN-24) | [T12] Suivre les performances ML et DataOps dans Streamlit | Rigati mohamed | En cours | — |
| [KAN-25](https://air-quality.atlassian.net/browse/KAN-25) | [T13] Tester le démarrage sur base vide et compléter Jenkins | Babana | Terminé | 2026-12-27 |
| [KAN-26](https://air-quality.atlassian.net/browse/KAN-26) | [T14] Valider la chaîne complète en fonctionnement automatique | Babana | En revue | — |
| [KAN-27](https://air-quality.atlassian.net/browse/KAN-27) | [T15] Documenter la répartition et préparer le Gantt | Rigati mohamed | En cours | — |
| [KAN-28](https://air-quality.atlassian.net/browse/KAN-28) | [T16] Coordonner le rapport technique collaboratif | Rigati mohamed | En cours | — |
| [KAN-29](https://air-quality.atlassian.net/browse/KAN-29) | [T17] Préparer la soutenance et enregistrer la vidéo de secours | Rigati mohamed | En cours | — |
| [KAN-30](https://air-quality.atlassian.net/browse/KAN-30) | Unifier /retrain, le candidat MLflow et la validation Airflow H+1 | Babana | Terminé | 2026-12-28 |

## Preuves et dépendances
- KAN-23 : PR #20 fusionnée le 27/12, 6 tests réussis ; démonstration continue à confirmer.
- KAN-24 : PR #21 fusionnée le 27/12, 11 tests réussis ; recette des services partagés à réaliser.
- KAN-17/18/19/21 : terminés le 28/12, PR #24 fusionnée et PR #25 intégrée.
- KAN-30 : PR #26 fusionnée le 28/12 ; KAN-11/26 en revue. Recette publiée par son auteur : 90 tests et 498/498 cas de parité.
- KAN-27/28/29 : registre, rapport et scénario à valider.

## Prévu/réel et visa
Les dates proposées du Gantt ne sont pas des échéances Jira. Les dates réelles sont à compléter par chaque membre ; aucun retard réel ne peut être déduit des dates de création/clôture seules.

| Membre | Phase README | Dates réelles et validation |
|---|---|---|
| Zahour Boujamaa | Ingestion et ETL | À confirmer |
| Khabbane Abdeljbar | Airflow et tests | À confirmer |
| Babana Ahmed | MLOps/API | À confirmer |
| Rigati Mohammed | Dashboard/gouvernance | À confirmer |

Source : https://github.com/zahourboujmaa/air-quality-datamlops/pulls et tickets Jira.
