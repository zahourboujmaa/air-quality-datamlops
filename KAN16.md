# KAN-16 — Variables communes pour la prévision horaire

À 11 h 25 UTC, H désigne le créneau clos de 10 h à 11 h. Le retard correspond à 9 h–10 h et la cible est la moyenne PM2.5 de 11 h–12 h. Les variables calendaires décrivent le début de H en UTC, lundi valant 0. La prévision couvre donc le créneau suivant H, même si celui-ci a déjà commencé.

Le calcul conserve les paires PM2.5 et PM10 finies et positives ou nulles. Une paire valide suffit à représenter une heure. Une heure absente bloque la prévision, sans interpolation. Les deux écarts valent valeur courante moins valeur précédente. La cible ne fait jamais partie des huit variables. Les dates naïves stockées dans le projet sont interprétées en UTC.

## Validation depuis la racine du dépôt

    python -m unittest discover -s tests -p 'test_kan16.py' -v
    python check_kan16.py
    python check_kan16.py --postgres

Le premier contrôle utilise le générateur de KAN-15. Le second lit uniquement air_quality_kan15_test dans une transaction en lecture seule via Docker Desktop. Les deux vérifient les effectifs, les cibles et la parité de chaque vecteur. Aucun modèle en production n’est remplacé.

## Intégration validable

Les variables pm2_5_diff1 et pm10_diff1 conservent les noms utilisés dans train.py.
Le champ timestamp_h1 sert au découpage chronologique et reste hors des huit variables.
La préparation, le consommateur historique et le consommateur KAN-14 utilisent kan16.py.
Lancer python verifier_integration_kan16.py à la racine sous WSL. Le contrôle lit la base
air_quality_kan15_test, exécute le programme d'entraînement dans un répertoire MLflow
temporaire et compare les prédictions sur les 102 lignes de test. Aucun registre distant
ni flux Kafka n'est utilisé. La base de simulation est exclue de l'inscription au registre.

Pour les connexions Python, fournir POSTGRES_PASSWORD ou PGPASSWORD ou configurer libpq.
Le consommateur historique conserve son chargement MLflow. Pour le consommateur KAN-14,
utiliser python -m spark.stream_kan14 --apply avec KAN16_MODELE_LOCAL pointant uniquement
vers un fichier joblib de confiance validé pour le flux direct. Sans ce paramètre, les
prévisions restent désactivées dans KAN-14. Ne pas lancer deux consommateurs en parallèle
dans le même groupe pour ce contrôle. Les modèles simulés ne sont pas déployés.
