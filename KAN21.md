# KAN-21 · Décision de promotion du modèle PM2.5 à H+1

## Règle proposée pour la revue avec Ahmed

Le [DAG](airflow/dags/air_quality_model_approval.py) sonde toutes les 15 minutes l’alias `candidat` si `KAN21_ACTIF=1`. À la demande, `candidate_version` désigne une version précise. L’opérateur `approve_model` exécute la [validation](airflow/dags/kan21_validation.py) dans l’environnement ML. Voir [AIRFLOW.md](AIRFLOW.md) pour les chemins et les connexions. Le programme conserve dans le journal et XCom le run Airflow, les versions avant et après, les identifiants MLflow consultés, le motif et les scores calculables.

- Le candidat et le champion éventuel doivent être prêts, issus de runs terminés avant la période évaluée. Ils déclarent `simulation=false`, `target=pm2_5_h1`, `horizon_hours=1` et `variables` dans l’ordre de [KAN-16](KAN16.md), séparées par des virgules. La signature MLflow doit porter ces huit entrées numériques et une sortie numérique par ligne. Le modèle scikit-learn doit retrouver les mêmes noms. Les artefacts proviennent exclusivement d’un registre de confiance.
- Chaque run fournit une MAE de validation finie et positive ou nulle, `mae_validation_<méthode>` si le paramètre `candidat` nomme la méthode, sinon `mae_validation`. Cette valeur sert à contrôler la présence de la mesure. Les trois scores de décision sont recalculés sur les mêmes exemples. Le jeu de test final reste hors sélection.
- La fenêtre couvre les 24 dernières heures cibles closes en UTC. Deux heures supplémentaires permettent de construire les décalages. Les 24 heures doivent toutes être représentées, tous capteurs confondus. Les observations absentes ne sont pas interpolées. Cette condition ne garantit pas la présence de chaque capteur à chaque heure.
- Premier déploiement si la MAE du candidat est strictement inférieure à celle de la persistance. Ensuite, elle doit également être strictement inférieure à celle du champion. Une égalité conserve l’état courant. Une signature incohérente, une métrique absente ou une prédiction non finie bloque la promotion.
- L’écriture exige `KAN21_PROMOUVOIR=1`. Sans autorisation, la décision reste consultative. L’opérateur vérifie les alias et les identifiants des runs avant de déplacer l’alias, puis relit le résultat. Rejouer le champion actif ne produit aucune écriture. Un seul processus doit détenir le droit de modifier l’alias, car lecture et écriture ne forment pas une transaction atomique. Si la relecture échoue, vérifier le registre avant de relancer.

Le modèle de simulation `pm25-h1-kan20-simulation` est exclu. Son enregistrement v1 sur le port 5001 relève de [KAN-20](KAN20.md). La recette ne le lit ni ne le modifie. Ses identifiants et sa signature d’origine sont à conserver dans le registre de l’équipe.

## Exécution indépendante

Dans le venv ML Python 3.12, utiliser MLflow 2.11.3, NumPy 1.26, pandas 2, scikit-learn, psycopg2-binary, FastAPI, Pydantic 2 et le client de test de [KAN-22](KAN22.md). Conserver Airflow 2.10.5 avec psycopg2-binary dans son venv séparé. Depuis la racine, sur une instance PostgreSQL **jetable** à l’adresse 127.0.0.1, préparer une base vide `mlflow_local`. Renseigner `PGUSER`, `PGPORT` et l’authentification libpq sur le poste de test. Le script initialise des tables dans cette base et ne les supprime pas. Utiliser une base neuve à chaque contrôle.

```bash
export KAN21_AIRFLOW_PYTHON="$HOME/venvs/airflow-qualite/bin/python"
python -m unittest discover -s tests -p 'test_kan21.py' -v
python tests/controle_registre.py
python tests/preuve_kan21.py bilan-kan21.json > parcours-kan21.log 2>&1
```

Choisir un nom JSON inexistant. Le [parcours complet](tests/preuve_kan21.py) crée un dossier de métadonnées Airflow et un registre MLflow temporaires. Il exécute le DAG douze fois via `dag.test` et compare les résultats XCom aux états attendus. Les dates logiques sont placées dans le futur pour simuler des observations postérieures aux runs. Les durées Airflow calculées depuis ces dates ne sont pas exploitables. Les mesures et les dix modèles du [jeu de contrôle](tests/controle_registre.py) sont artificiels. Le paramètre de provenance est lui-même une donnée de test.

| Scénarios de recette | Résultat attendu sur l’alias champion |
| --- | --- |
| v10 à égalité avec la persistance, puis v1 meilleure | Aucun champion, puis v1 |
| v2 moins précise, v4 signature inversée, v5 simulation et v6 sans MAE | v1 conservée |
| v7 à égalité avec v1, v8 cible PM10 et v9 horizon H+2 | v1 conservée |
| v3 en lecture seule, puis v3 détectée par l’alias candidat | v1 conservée, puis v3 |
| Rejeu de v3 | v3 déjà active |

La vérification finale confronte la route FastAPI `POST /predictions/h1` au message de `spark.stream_kan14.process` après la promotion. Les deux services lisent séparément le registre et doivent retrouver le même alias, la même version, le même début d’heure cible et la même valeur. Le consommateur utilise PostgreSQL. Le transport Kafka est simulé et FastAPI tourne en mémoire. La validation sur le flux déployé, l’accord de l’équipe et la bascule d’un modèle réel restent distincts de cette recette.
