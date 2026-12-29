# Relecture Airflow et intégration continue du 29 décembre 2026

Abdeljabbar KHABBANE · projet Air Quality · [révision examinée 3423d52](https://github.com/zahourboujmaa/air-quality-datamlops/commit/3423d52e9adda0efde1f9dac80144c84746af525).

Les résultats locaux sont favorables. La validation du service commun et la décision de clôture restent à l’équipe et à Ahmed BABANA. Les avis détaillés et les références des pièces internes restent dans les tickets Jira.

## KAN-24 · Contrôle des quatre DAGs

**Banc isolé du 29 décembre.** Les quatre DAGs du dépôt ont été lancés chacun une fois par `dag.test()` sous Airflow 2.10.5. Le banc utilise PostgreSQL 16.2, un registre MLflow 2.11.3 temporaire et 288 mesures synthétiques. Aucune mesure de temps d’attente du scheduler de production n’en est déduite.

Le [CSV sans identifiants de runs](KAN24_banc_local.csv) permet de refaire le calcul fin moins début. Le tableau Streamlit a été exécuté avec AppTest. Le collecteur a relu l’API REST locale avec les mêmes bornes UTC que le tableau, du 22 au 29 décembre 2026 à 21 h 56 min 07,713741 s. Les deux lectures ont été confrontées aux horodatages de la métabase.

| DAG | Succès / terminées | Métabase (s) | API Airflow (s) | Streamlit (s) |
| --- | ---: | ---: | ---: | ---: |
| air_quality_alert_test | 1 / 1 | 0,129209 | 0,129209 | 0,129209 |
| air_quality_daily_aggregation | 1 / 1 | 0,381941 | 0,381941 | 0,381941 |
| air_quality_backfill | 1 / 1 | 0,051555 | 0,051555 | 0,051555 |
| air_quality_model_approval | 1 / 1 | 2,876878 | 2,876878 | 2,876878 |

Chaque taux de 100 % repose sur une seule exécution. Le contrôle du modèle s’est terminé avec « aucun candidat ». L’écriture était désactivée, et la relecture du registre a confirmé l’absence de version et d’alias. Le calcul quotidien a écrit trois synthèses pour 72 mesures. La reprise historique en a écrit neuf pour 216 mesures. Cette expérience est indépendante du relevé Streamlit de 16 h 59 cité dans KAN-12.

### Refaire la collecte sur le service de confiance

1. Sur la machine autorisée, configurer `KAN24_AIRFLOW_URL` avec la racine du serveur Airflow 2 de confiance. L’adresse de boucle locale est propre au poste qui héberge le service. Le script refuse HTTP hors boucle locale et reprend les variables d’authentification du [guide KAN-24](../../KAN24.md). Conserver les secrets et les réponses brutes sur ce poste.
2. Pour la page Streamlit, définir `KAN24_DAG_IDS` avec les quatre identifiants ci-dessus séparés par des virgules. La valeur par défaut de la révision examinée omet le DAG d’alerte. Sélectionner sept jours. Conserver les bornes exactes de la requête, car l’interface affiche seulement la minute.
3. Depuis la racine, remplacer la borne de cet exemple local par celle du relevé à contrôler et choisir un dossier neuf.

```bash
python -m scripts.kan24_export_7j --fin 2026-12-29T21:56:07.713741Z --sortie collecte_7j
python -m unittest discover -s tests -p 'test_kan24*.py' -v
```

[Le script de lecture](../../scripts/kan24_export_7j.py) exporte les quatre indicateurs par DAG dans `indicateurs.csv` et les seuls runs terminés dans `termines.csv`. Le début est inclus et la fin exclue pour les démarrages. Seuls les états success et failed avec une date de fin au plus tard à la borne haute entrent dans la durée moyenne et le dénominateur. Un taux vide signifie qu’aucune exécution n’était terminée. Les identifiants, adresses, configurations et journaux sont exclus des deux fichiers.

**Réserves ML.** Pour vérifier la MAE, regrouper par nom et version du modèle, capteur et heure cible UTC. Sélectionner la première prévision admissible, recalculer son erreur absolue face à la moyenne observée, puis faire la moyenne des erreurs du groupe. Séparer les modèles de simulation du champion partagé. Pour la dérive, comparer les mêmes fenêtres dans les deux outils, avec au moins dix vecteurs par fenêtre et un écart-type de référence non nul. Les mesures d’équipe restent à rapprocher des exports détaillés.

## KAN-13 · Avis favorable sur le contrat v1 avec réserves

Le [JSON de référence](../../contrats/mesure_v1.json) décrit CAP_001 le 26 décembre à 12 h UTC. 13 h à UTC+1 doit produire la même clé. Les concentrations PM2.5 et PM10 valent 18,25 et 32,1 µg/m³. Toutes deux doivent être finies et non négatives. La clé associe le capteur à l’instant ramené en UTC. Une répétition identique est ignorée, une valeur différente à clé identique crée un conflit. Les absences secondaires restent NULL.

Sur PostgreSQL isolé avec Kafka simulé et FastAPI en mémoire, le contrôle donne trois lignes, un doublon ignoré, un conflit et un rejet attendus, deux NULL par champ secondaire, une anomalie et aucune prévision inventée. Le dashboard applique les seuils stricts PM2.5 > 75 ou PM10 > 150. Côté ML, les heures closes consécutives du même capteur donnent huit entrées. Leur parité est vérifiée sur 498 exemples. Le relevé historique de KAN13.md précède l’ajout de Streamlit au Compose principal. Garder les avis individuels séparés du contrôle technique.

## KAN-27 · Contributions d’Abdeljabbar au Gantt v3

| Tickets et lignes Contributions | Contribution | Traces datées et preuve |
| --- | --- | --- |
| KAN-4 et KAN-5 · 11 et 12 | DAG quotidien puis tests des agrégats | [PR nº 1](https://github.com/zahourboujmaa/air-quality-datamlops/pull/1). Traces UTC des 6 et 7 décembre, tests le 7. Les deux jours UTC correspondent au 7 au Maroc pour les commits concernés. |
| KAN-17 et KAN-18 · 23 et 24 | Alerte unique, reprise, attente des mesures et confirmation des partitions | Compléments du 27 décembre, [PR nº 25](https://github.com/zahourboujmaa/air-quality-datamlops/pull/25). |
| KAN-19 et KAN-21 · 25 et 27 | Rejeu sans doublon, décisions MLflow et contrôle de l’alias | Même intervention du 27. Intégration des quatre compléments le 28 par la [PR nº 24](https://github.com/zahourboujmaa/air-quality-datamlops/pull/24) dans main à 4762336. |
| KAN-13, KAN-24, KAN-27, KAN-28, KAN-29 | Relecture, contrôle, planning et préparation de l’oral | Intervention du 29 décembre, en cours de revue. |

Le travail vérifiable des compléments du 27 commence et finit le 27. Ne pas extrapoler les périodes personnelles complètes à partir des seuls commits ou des dates de clôture. Remplacer la note obsolète Gantt!B30 par un renvoi au relevé Jira daté. Distinguer les dates proposées, les dates réelles confirmées et les intégrations.

## KAN-28 · Corrections du rapport technique v3

- Page 2, les cinq entrées du sommaire mènent aux pages 2 à 6. Les deux figures sont légendées aux pages 3 et 4. Repaginer après intégration de l’addendum. Uniformiser le nom Abdeljabbar KHABBANE.
- Page 3, figure 1, distinguer FastAPI qui lit les mesures en base et la publication Kafka suivie par l’outbox. L’addendum du 28 documente 30 clés et instants UTC concordants sur 30 avec une latence moyenne de 7,050 ms et un P95 de 21,959 ms sur cet échantillon.
- Page 4, figure 2, ajouter la branche « aucun candidat ou refus → alias inchangé ». Une promotion exige compatibilité, gain strict et autorisation d’écriture. Corriger le retour à la ligne de la flèche KAN-16.
- Page 5, remplacer « première prévision confirmée avant la fermeture » par « Parmi les envois confirmés, on retient la première prévision valide dont le traitement ETL se termine avant la clôture de l’heure cible. L’instant de publication Kafka reste inconnu. »
- Page 6, dater les essais d’origine sur fb35e81 et l’intégration de la PR nº 28 sur 3423d52 séparément. Présenter la simulation du 29 dans un encadré distinct. Distinguer le Jenkinsfile de base du pipeline complémentaire [Jenkinsfile.kan25](../../Jenkinsfile.kan25).

Le build nº 10 de la révision fb35e81 est documenté à 1 min 39 s. Sur 3423d52, 94 tests et 498 contrôles de parité ont réussi localement. Les six [tests supplémentaires de l’export](../../tests/test_kan24_export_7j.py) portent le total local de cette proposition à 100. Un build Jenkins sur la révision à livrer reste à attester.

## KAN-29 · Passage de 09 min à 12 min

Le [texte proposé](KAN29_passage.md) couvre trois minutes, du relais de Boujamaa à celui d’Ahmed. La répétition collective réelle et la lecture hors connexion de la vidéo intégrale restent à consigner.
