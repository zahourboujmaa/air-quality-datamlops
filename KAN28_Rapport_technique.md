# Air Quality — DataOps & MLOps
**Rapport technique collaboratif | Groupe 4 | Master Temps Aménagé — IA Embarquée 2025/2026**

Zahour Boujamaa · Khabbane Abdeljbar · Babana Ahmed · Rigati Mohammed  
Encadrante : Prof. Yasmine Laamari  
Version de travail : 28 décembre 2026 — main `b10966e8aab5ac5a6abf7ca40f575612c008b42d`  
**Document à relire et valider par les quatre membres avant dépôt unique par le chef d'équipe.**

## Sommaire
1. Contexte et objectifs
2. Architecture et choix techniques
3. Ingestion, qualité et stockage
4. Orchestration et DataOps
5. Prévision et cycle MLOps
6. Tableau de bord et gouvernance
7. Validation et résultats
8. Organisation, limites et perspectives
9. Références et annexes

## Liste des figures
- Figure 1. Architecture logique du flux DataOps et MLOps (ci-dessous).
- Figure 2. Cycle de décision et de promotion du modèle (ci-dessous).
- Figure 3. Captures du dashboard (à insérer depuis KAN-23/24 et RECETTE_H1, avec date et environnement).

## 1. Contexte et objectifs
Le projet vise à fournir une plateforme de collecte continue et de prévision horaire de la concentration en particules fines PM2.5. Les données de trois capteurs IoT simulés permettent de reproduire des mesures normales et des pics de pollution. Le système doit conserver les mesures, détecter les anomalies, prédire la concentration à l'heure cible suivante, suivre la qualité des données et fournir une interface exploitable pour la surveillance. Les seuils du projet sont des règles de démonstration et ne constituent pas un avis sanitaire. La preuve de faisabilité sur données simulées n'établit pas la validité sur des mesures environnementales réelles.

## 2. Architecture et choix techniques
Kafka découple le producteur de l'ETL et permet la reprise du flux. PostgreSQL conserve les observations enrichies et les données nécessaires au calcul horaire. Airflow orchestre les agrégations, le backfill et la décision de promotion. MLflow journalise les expériences et versionne les modèles. FastAPI expose les résultats, Streamlit les présente et Jenkins contrôle les évolutions de code. Docker Compose assure la reproductibilité des services.

```mermaid
flowchart LR
  A[Capteurs simulés] --> B[Kafka raw_data]
  B --> C[ETL et inférence]
  C --> D[(PostgreSQL)]
  C --> E[Kafka processed_data et anomalies]
  D --> F[Airflow agrégation et backfill]
  D --> G[Préparation et entraînement]
  G --> H[MLflow registre]
  F --> H
  H --> C
  H --> I[FastAPI]
  D --> I
  I --> J[Streamlit]
```
*Figure 1 — Chemin logique des messages, des données persistées et du modèle. Source : dépôt du projet et README.*

## 3. Ingestion, qualité et stockage — Zahour Boujamaa
Le producteur simule CAP_001, CAP_002 et CAP_003. Le contrat de mesure contient identifiant de capteur, timestamp UTC, PM2.5, PM10 et autres paramètres environnementaux. KAN-14 fiabilise l'écriture et les publications confirmées via outbox ; la reprise doit être démontrée sur un intervalle observable. Les seuils d'alerte utilisés dans le projet sont PM2.5 > 75 ou PM10 > 150 µg/m³. Les contrôles doivent distinguer données manquantes, valeurs non finies, négatives et doublons. Ne pas supprimer de données historiques sans procédure validée.

## 4. Airflow et DataOps — Khabbane Abdeljbar
Le DAG quotidien agrège les mesures sur des fenêtres UTC closes. Les deux sensors vérifient les conditions nécessaires avant traitement ; le backfill permet de rejouer une période sans multiplication des lignes. Le DAG de validation du modèle est désactivé par défaut tant que l'environnement n'est pas validé. Les tests d'échec et de reprise ainsi que les agrégats sont détaillés dans AIRFLOW.md, KAN18_19.md et PREUVES_AIRFLOW.md. La PR #25, intégrée via #24, décrit une recette isolée ; les résultats doivent être distingués des exécutions du serveur partagé.

## 5. Prévision et cycle MLOps — Babana Ahmed
Le dataset utilise huit variables horaires cohérentes (KAN-16) ; la cible H+1 est reliée à l'heure de prédiction et au capteur. La persistance sert de référence et les méthodes candidates sont évaluées avec une séparation temporelle évitant la fuite de données. La MAE est la moyenne des erreurs absolues en µg/m³. La décision KAN-21 exige la validation avant promotion ; FastAPI et le Consumer suivent ensuite le même alias et la même version. La PR #26 unifie le réentraînement et sécurise les accès : /retrain exige un jeton, /predictions/h1 est préféré à l'ancien /predict en mode KAN-22. Le registre temporaire de démonstration n'est pas un registre de production.

```mermaid
flowchart TD
 A[Historique horaire] --> B[Préparation KAN-16]
 B --> C[Entraînement et comparaison]
 C --> D[Candidat MLflow]
 D --> E{Validation Airflow KAN-21}
 E -->|Accepté| F[Champion]
 E -->|Refusé| G[Conserver champion précédent]
 F --> H[FastAPI et Consumer]
 H --> I[Monitoring KAN-24]
```
*Figure 2 — Entraînement, validation, déploiement et suivi. Aucune promotion du registre partagé n'est supposée.*

## 6. Dashboard et gouvernance — Rigati Mohammed
Le dashboard comprend les vues temps réel, historique, anomalies, prévision ML, gouvernance et monitoring MLOps. KAN-23 affiche la fraîcheur (écart UTC entre maintenant et la dernière mesure), latence ETL moyenne et P95, ainsi que la couverture des mesures valides. La latence est celle de la génération à la fin du calcul ETL avant commit et publication, non un délai complet capteur-écran. Les anciennes valeurs NULL restent inconnues. La complétude et les doublons se rapportent à la fenêtre analysée ; les rapports qualité sont exportables.

KAN-24 rapproche les prévisions avec observations sur le même capteur et heure cible close. La MAE observée est calculée sur les paires éligibles, distincte de la MAE d'entraînement. La dérive est un score standardisé par écart-type de référence sur deux fenêtres non chevauchantes, avec support minimal et données absentes signalées N/D. Les métadonnées de l'alias du registre et les versions réellement observées sont séparées. Les runs Airflow terminés permettent de calculer durée moyenne et taux de succès sur la période choisie. La provenance et les restrictions figurent dans KAN23.md et KAN24.md.

## 7. Validation et résultats
| Contrôle | Résultat | Nature de la preuve |
|---|---|---|
| KAN-23 | 6/6 tests | Rejoués sur main le 28/12 |
| KAN-24 | 11/11 tests | Rejoués ; services externes contrôlés |
| Capture dashboard 27/12 | fraîcheur 2,3 s ; moyenne 13,89 ms ; P95 27,58 ms ; couverture 16 % | Ancienne capture locale |
| Anomalies 27/12 | 19 sur 200 (9,50 %) | Fenêtre de la capture locale |
| Recette PR #26 | 90 tests, 498/498 cas de parité, reprise Kafka/PostgreSQL, rafraîchissement Chromium | Résultats publiés par l'auteur dans RECETTE_H1.md ; données synthétiques, pas de revalidation indépendante |
| Modèle champion partagé, MAE réelle et Airflow réel | À confirmer | Recette à réaliser sur environnement autorisé |

Commandes : `python -m unittest discover -s tests -p "test_kan2[34]*.py" -v`. Pour la démo isolée, suivre RECETTE_H1.md : WSL, Docker Desktop Linux, `bash scripts/demo.sh up`, `check`, `recovery`, `down`. La démo ne démarre ni Airflow ni MLflow partagé. Consigner SHA, date, environnement, observation et capture de chaque contrôle ; ne jamais inventer une métrique absente.

## 8. Organisation, limites et perspectives
Les responsabilités par phase suivent le README et Jira ; les contributions effectives et dates réellement travaillées restent à confirmer individuellement. KAN-27 tient le registre et le planning prévu/réel. KAN-29 décrit une soutenance de 25 minutes et une vidéo de secours à enregistrer en conditions réelles. Les limites majeures restent la représentativité des capteurs synthétiques, la disponibilité de plusieurs heures closes pour l'évaluation, la couverture de l'outbox et l'accès au registre partagé. Prochaines étapes : confirmer provenance et champion, mesurer les performances sur données réelles, prouver la recette sans clic et valider les exécutions Airflow. La version finale doit intégrer les figures réelles, légendes numérotées, mise en page justifiée et sommaire paginé.

## 9. Références et annexes
- [Dépôt GitHub](https://github.com/zahourboujmaa/air-quality-datamlops)
- [KAN-23 PR #20](https://github.com/zahourboujmaa/air-quality-datamlops/pull/20), [KAN-24 PR #21](https://github.com/zahourboujmaa/air-quality-datamlops/pull/21)
- [Airflow PR #24](https://github.com/zahourboujmaa/air-quality-datamlops/pull/24), [recette PR #26](https://github.com/zahourboujmaa/air-quality-datamlops/pull/26)
- Jira : KAN-9/10, KAN-13 à KAN-30 ; guides KAN23.md, KAN24.md, RECETTE_H1.md.
- Annexe : Preuves_KAN23_KAN24_2026-12-28.txt et registre KAN-27.

### Visa de relecture (à renseigner par chaque membre)
| Membre | Périmètre | Validation / date |
|---|---|---|
| Zahour Boujamaa | Ingestion, architecture | À confirmer |
| Khabbane Abdeljbar | Airflow / DataOps | À confirmer |
| Babana Ahmed | MLOps / API / recette | À confirmer |
| Rigati Mohammed | Dashboard / gouvernance / coordination | À confirmer |
