# KAN-20 — Candidat horaire de simulation

Depuis la racine du dépôt, avec l’environnement air-quality-ml actif et les services Docker existants, exécuter les tests puis une seule publication.

    python -m unittest discover -s tests -p "test_kan20.py" -v
    python kan20.py --enregistrer-test

Sans option, le script entraîne et évalue sans publier. PostgreSQL est utilisé en lecture seule sur air_quality_kan15_test. Seul le serveur MLflow de test sur 127.0.0.1:5001 est visé. Utiliser ce serveur local de confiance. Chaque publication réussie ajoute une version de pm25-h1-kan20-simulation. Si une erreur survient après la création, relever le numéro de version avant toute nouvelle tentative.

Le découpage existant conserve 294 lignes pour l’apprentissage, 96 pour la validation et 102 pour le test. Les six lignes à la frontière sont exclues pour empêcher le chevauchement des cibles. La méthode de référence prédit la dernière moyenne observée. La validation détermine la meilleure méthode et, indépendamment, le meilleur candidat entraîné. Le test n’intervient pas dans la sélection. Si la persistance gagne, le candidat est conservé pour comparaison uniquement.

Conserver pour Jira le run, la version, les MAE de validation et de test en µg/m³, la signature et le résultat de la relecture. Le script compare les sorties du modèle rechargé via le registre avec ses 102 prédictions en mémoire. Ce contrôle vérifie la reproduction des prédictions. L’erreur sur les observations est mesurée par la MAE. Aucun changement d’alias ou de modèle en service.
