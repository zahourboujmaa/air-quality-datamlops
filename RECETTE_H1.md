# Air Quality • Guide de recette H+1

## Démarrer sur Windows avec WSL

Démarrer Docker Desktop en mode Linux. Dans Ubuntu, se placer à la racine du projet sur le disque C.
Prévoir les ports locaux 18000 et 8501 libres et OpenSSL. Utiliser le même compte WSL et le même moteur pour tous les appels.

```bash
bash scripts/demo.sh up
bash scripts/demo.sh logs
bash scripts/demo.sh check
bash scripts/demo.sh recovery
bash scripts/demo.sh down
```

Attendre que l’API soit prête avant le contrôle. Le premier démarrage construit les images.
Le script crée le projet Compose air-quality-demo avec ses propres volumes et garde son mot
de passe sous ~/.config/air-quality-demo/password. Conserver ce fichier tant que le volume existe.
La commande down conserve les données. Ne pas employer le fichier historique pour arrêter cette démo.

1. Ouvrir http://localhost:8501/Trace et http://localhost:18000/trace/events.
2. Repérer la même clé capteur et instant UTC, puis observer le changement automatique toutes les trois secondes.
3. Comparer la mesure, la latence et la dernière anomalie. Exporter la fenêtre CSV de 30 publications confirmées.
4. La cible H+1 suit la dernière heure clôturée. Une mesure à 12 h 45 peut donc afficher la cible de 12 h calculée à partir de 11 h. Ce résultat ne prédit pas 13 h 45.
5. La commande recovery interrompt le consommateur pendant environ 12 secondes. Le producteur continue. Le contrôle recherche une mesure horodatée pendant cet intervalle après reprise, une alerte dans la fenêtre et une prévision versionnée. Cette fenêtre ne prouve pas l’absence de perte sur tout l’historique.

## Modèles et sécurité opérationnelle

Les trois capteurs et les 168 heures initiales sont synthétiques. Seul le registre local de la démo reçoit
pm25-simulation-demo sous l’alias demo. Ne pas utiliser cette MAE pour annoncer une performance terrain.
La démo ne démarre ni Airflow ni le serveur MLflow partagé.

Pour un service KAN22 actif, envoyer les observations horodatées à POST /predictions/h1.
L’ancien POST /predict retourne 410 dans ce mode. Utiliser le schéma de /docs.
POST /retrain nécessite le secret RETRAIN_TOKEN côté serveur et l’en-tête X-Retrain-Token.
Le service de démo le désactive. Exécuter une formation contrôlée depuis un environnement distinct
via python -m mlflow_app.train. Sans déclaration, le run reste une simulation.

Pour autoriser une candidature, un responsable doit vérifier l’origine des observations, les droits du registre
et le découpage temporel avant de définir KAN30_SOURCE=verified-real, POSTGRES_DB, KAN22_MODELE,
KAN22_URI et KAN22_ALIAS=champion. Configurer les accès PostgreSQL hors Git.
La déclaration de provenance repose sur cet opérateur. Le programme relit le modèle, vérifie l’ordre des huit variables
et attribue uniquement candidat. La promotion suit la procédure [KAN-21](KAN21.md).
En cas de refus, conserver le champion et archiver le run, la version et la décision.

## Décision de fusion

Utiliser Jenkinsfile.kan25 sur la branche proposée. Vérifier le SHA, les tests, la parité, le contrôle PostgreSQL,
puis exécuter la recette Docker ci-dessus. Joindre les sorties sans secrets. Rejouer sur main après fusion.
Comparer au build 5 sur 4762336 qui précède cette modification.
Pour annuler, arrêter la démo et revenir sur main. Après fusion, préférer un revert revu en équipe.

## Résultats du 28 décembre 2026

| Essai en environnement isolé | Résultat observé |
|---|---|
| Python 3.12, découverte unittest, pip check | 90 tests réussis, dépendances cohérentes |
| Calcul des huit variables | 498/498 exemples identiques |
| MLflow local | Candidat relu, décision et rejeu contrôlés dans un registre jetable |
| API | Requête sans jeton refusée, requête autorisée simulée réussie sans publication |
| Chromium, page Trace | Passage de CAP_003 à 01:45:00 UTC à CAP_001 à 01:45:22 UTC sans action |
| Kafka 3.9.1 et PostgreSQL 16 | CAP_002 du 28/12 à 01:46:13.145902 UTC récupéré après arrêt, cible 01 h UTC, version 1 |
| Compose 2.32.4 | Syntaxe des deux fichiers validée. Exécution avec Docker et PostgreSQL 15 à confirmer |

Le test de reprise a utilisé le port local 18000 à la place du port interne 8000.
L’extrait vidéo montre la page en direct, le scénario de panne est consigné séparément.
Les services locaux ont été arrêtés. Aucun registre partagé n’a été modifié.
