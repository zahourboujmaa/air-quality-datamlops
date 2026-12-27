# Recette isolée du 27 décembre 2026

Base Git 53dbab4. Python 3.12, Airflow 2.10.5, PostgreSQL 16.2 local, MLflow 2.11.3. Le Compose du projet utilise PostgreSQL 15. Extraits des exécutions locales, sans données de production. Les scénarios de validation ont des dates logiques simulées. Le run en échec de KAN-17 est volontaire.

## DAGs, PostgreSQL et SMTP

```text
DAGs chargés ['air_quality_alert_test', 'air_quality_backfill', 'air_quality_daily_aggregation', 'air_quality_model_approval']
Délai maximal vérifié attendre_mesures
Délai maximal vérifié attendre_traitement
[2026-12-27T19:38:52.501+0000] {air_quality_batch.py:126} INFO - Agrégation UTC {'debut': '2025-01-02', 'fin_exclue': '2025-01-03', 'mesures': 3, 'modifications': 2}
[2026-12-27T19:38:52.571+0000] {air_quality_batch.py:126} INFO - Agrégation UTC {'debut': '2025-01-01', 'fin_exclue': '2025-01-03', 'mesures': 4, 'modifications': 1}
Passage 1 [('2025-01-01', 'A', 1.0, 2.0, 1.0, 2.0, 0, 1), ('2025-01-02', 'A', 15.0, 30.0, 20.0, 40.0, 1, 2), ('2025-01-02', 'B', 6.0, 8.0, 6.0, 8.0, 0, 1), ('2025-01-03', 'C', None, None, None, None, None, 777)]
[2026-12-27T19:38:52.728+0000] {air_quality_batch.py:126} INFO - Agrégation UTC {'debut': '2025-01-01', 'fin_exclue': '2025-01-03', 'mesures': 4, 'modifications': 0}
Passage 2 [('2025-01-01', 'A', 1.0, 2.0, 1.0, 2.0, 0, 1), ('2025-01-02', 'A', 15.0, 30.0, 20.0, 40.0, 1, 2), ('2025-01-02', 'B', 6.0, 8.0, 6.0, 8.0, 0, 1), ('2025-01-03', 'C', None, None, None, None, None, 777)]
Validation via Airflow {'modele': 'controle-kan21-ephemere', 'version_active': '1', 'candidat': '2', 'effectif': 24, 'debut': '2026-12-27T23:00:00+00:00', 'fin_exclue': '2026-12-28T23:00:00+00:00', 'mae_persistance': 1.0, 'mae_candidat': 3.0, 'mae_champion': 0.5, 'decision': 'refusé'}
Validation via Airflow {'modele': 'controle-kan21-ephemere', 'version_active': '1', 'candidat': '4', 'effectif': 24, 'debut': '2026-12-27T23:00:00+00:00', 'fin_exclue': '2026-12-28T23:00:00+00:00', 'mae_persistance': 1.0, 'decision': 'variables incompatibles'}
Validation via Airflow {'modele': 'controle-kan21-ephemere', 'version_active': '3', 'candidat': '3', 'effectif': 24, 'debut': '2026-12-27T23:00:00+00:00', 'fin_exclue': '2026-12-28T23:00:00+00:00', 'mae_persistance': 1.0, 'mae_candidat': 0.0, 'mae_champion': 0.5, 'decision': 'promu'}
SMTP local reçu Échec Airflow | air_quality_alert_test | echec_controle Échec Airflow | air_quality_alert_test | echec_controle<br>Exécution : manual__2025-01-02T00:00:00+00:00<br>Date UTC : 2026-12-27T19:39:00.668126+00:00<br>Erreur : RuntimeError — échec volontaire de vérification<br>
```

## Registre MLflow temporaire

```text
{"modele": "controle-kan21-ephemere", "version_active": "1", "candidat": "2", "effectif": 24, "debut": "2026-12-27T23:00:00+00:00", "fin_exclue": "2026-12-28T23:00:00+00:00", "mae_persistance": 1.0, "mae_candidat": 3.0, "mae_champion": 0.5, "decision": "refusé"}
{"modele": "controle-kan21-ephemere", "version_active": "1", "candidat": "4", "effectif": 24, "debut": "2026-12-27T23:00:00+00:00", "fin_exclue": "2026-12-28T23:00:00+00:00", "mae_persistance": 1.0, "decision": "variables incompatibles"}
{"modele": "controle-kan21-ephemere", "version_active": "1", "candidat": "5", "decision": "simulation ou provenance non confirmée"}
{"modele": "controle-kan21-ephemere", "version_active": "1", "candidat": "3", "effectif": 24, "debut": "2026-12-27T23:00:00+00:00", "fin_exclue": "2026-12-28T23:00:00+00:00", "mae_persistance": 1.0, "mae_candidat": 0.0, "mae_champion": 0.5, "decision": "admissible sans écriture"}
{"modele": "controle-kan21-ephemere", "version_active": "3", "candidat": "3", "effectif": 24, "debut": "2026-12-27T23:00:00+00:00", "fin_exclue": "2026-12-28T23:00:00+00:00", "mae_persistance": 1.0, "mae_candidat": 0.0, "mae_champion": 0.5, "decision": "promu"}
{"modele": "controle-kan21-ephemere", "version_active": "3", "candidat": "3", "decision": "déjà actif"}
```

## Non-régression

```text
Ran 73 tests in 0.602s

OK
PASS KAN-16 | 498 exemples | 8 variables | 498/498 identiques
```
