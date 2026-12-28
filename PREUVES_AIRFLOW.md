# Recette Airflow du 27 décembre 2026

Point de départ de la revue · [PR #24](https://github.com/zahourboujmaa/air-quality-datamlops/pull/24) au commit [16bc39a](https://github.com/zahourboujmaa/air-quality-datamlops/commit/16bc39af7b5bea84e5e9b53344a2bccb969e4512), construit sur `main` à `53dbab4`. Les résultats ci-dessous concernent la version complétée en local. Ce document remplace le premier relevé de la branche, toujours consultable dans l’historique Git.

## Périmètre

Le [lanceur de contrôle](tests/recette_airflow.sh) a utilisé Python 3.12.16, Airflow 2.10.5, PostgreSQL 16.2, Kafka 3.9.1 et MLflow 2.11.3. Le test n’a modifié aucun service partagé. La base du Compose est en version 15. Les scénarios utilisent des données synthétiques et des heures logiques. Le temps de calcul ne se déduit pas du décalage avec ces dates.

- 86 tests de dépôt réussis, contre 73 dans la branche de départ.
- KAN-13, trois mesures stockées, un doublon ignoré, un conflit, un rejet et deux valeurs absentes par variable secondaire. Le dashboard reçoit trois mesures, une anomalie et aucune prédiction inventée. Transport Kafka simulé dans ce contrôle.
- KAN-16, parité des huit variables sur 498 exemples sur 498.
- Quatre DAGs importés sans erreur. Serveur web et scheduler démarrés. Métabase et scheduler sains au contrôle HTTP.

## KAN-17 · Panne puis reprise sur l’ordonnanceur local

| Run du DAG air_quality_alert_test | Tentatives | État | Nombre de messages cumulés |
|---|---:|---|---:|
| kan17_panne_20261227T200516Z | 2 | failed | 1 |
| kan17_retour_20261227T200516Z | 1 | success | 1 |

Le récepteur SMTP local a enregistré un seul message, émis le 27 décembre 2026 à 20 h 05 min 35 s UTC. Le DAG, la tâche echec_controle, la cause volontaire et le run correspondent à la trace. La reprise lit PostgreSQL et confirme la présence de données. [Scénario du scheduler](tests/controle_kan17.py).

## KAN-18 · Clôture de la fenêtre

Un autre jour ne débloque pas la première sonde. Une donnée de la journée sans signal ne débloque pas la seconde. Les deux expirations contrôlées ont laissé l’agrégation en état upstream_failed. Chaque test réduit temporairement le délai à zéro. Les valeurs d’exploitation restent 60 s entre sondages et 3 600 s au maximum pour chacun. La marge est de 300 s. Une mesure tardive invalide la première confirmation.

Un [courtier Kafka local](tests/kafka_kan18.sh) a servi deux partitions. La première confirmation seule a bloqué la clôture. Après confirmation des deux, les deux écritures SQL, les deux publications et les deux synthèses sont vérifiées. Le [rapprochement](airflow/sql/kan18_rapprochement.sql) du 1er décembre donne pour CAP_001 deux observations, une anomalie, une moyenne et un maximum PM2.5 de 48,5 et 85, puis PM10 de 70 et 120 µg/m³.

## KAN-19 · Stabilité du backfill

Période UTC du 2 décembre inclus au 5 exclu. Les deux [runs de contrôle](tests/controle_kan1819.py) lisent chacun les mêmes 18 mesures.

| Run | Lignes de synthèse | Modifications | Écarts SQL |
|---|---:|---:|---:|
| manual__2026-12-08T00:00:00+00:00 | 9 | 9 | 0 |
| manual__2026-12-09T00:00:00+00:00 | 9 | 0 | 0 |

Les exports triés sont identiques octet par octet. La [requête anti-doublons](airflow/sql/kan19_doublons.sql) ne renvoie aucune ligne. Les deux voisins du 1er et du 5 sont inchangés. Un lot non confirmé est refusé sans écriture partielle. Le 6, vide et confirmé, est signalé au sein d’une période mixte.

## KAN-21 · Décision et relecture du champion

Douze parcours [Airflow et MLflow](tests/preuve_kan21.py) sur le registre temporaire controle-kan21-ephemere. La persistance vaut 1 µg/m³. Le premier modèle v1 obtient 0,5. L’égalité, la signature inversée, la simulation, la MAE manquante, la mauvaise cible et le mauvais horizon ne provoquent aucune écriture. La v2 obtient 3 et reste refusée. La v3 obtient 0 sur le jeu construit pour le test. Elle devient champion après autorisation puis reste active au rejeu.

Run MLflow v1 · `91817bc7125b4cd99d425f97240b06c3`
Run MLflow v3 · `a9c8db397eef44b09aa230e47f851147`

L’API en mémoire et le consommateur PostgreSQL lisent le même alias champion, la version 3 et la valeur 27 µg/m³ pour le 29 décembre 2026 à 00 h UTC, heure simulée. Le transport Kafka de ce contrôle précis est simulé. Le modèle KAN-20 v1 de l’équipe reste intact.

## Revue restante

Confirmer avec Ahmed le canal SMTP, la production du signal de clôture, la règle de gain et le registre cible. Faire relire les synthèses par Mohamed. Contrôler le build Jenkins, la base PostgreSQL 15 et les services déployés avant la clôture Jira. [Démarrage et reproduction](AIRFLOW.md).
