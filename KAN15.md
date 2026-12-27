# KAN-15 — Historique simulé pour la prévision à une heure

Les 7 085 anciennes mesures ne couvrent que 8 ou 9 heures distinctes par capteur. Cette simulation permet de tester la préparation de séries régulières. Elle ne permet pas de conclure à la précision du modèle sur des observations réelles.

## Exécution sous WSL depuis la racine du dépôt

```bash
python -m unittest discover -s tests -p 'test_kan15.py' -v
python kan15.py
python kan15.py --import-test
```

Seule la dernière commande écrit dans PostgreSQL. Elle utilise docker.exe, le contexte desktop-linux et le conteneur postgres_air déjà démarré. Le rôle admin doit pouvoir créer une base via psql dans le conteneur. Le script crée air_quality_kan15_test si nécessaire et refuse une table existante sans sa marque KAN15_SIM_V1. Il ne se connecte pas à air_quality_db. Ne pas rediriger le consommateur Kafka vers cette base de simulation.

## Résultats attendus

Du 1er au 7 décembre 2026 inclus, les dates sans fuseau représentent des heures UTC. La graine 15 reproduit les mêmes variations, pics et effets des heures de pointe. Chaque capteur fournit 12 mesures par heure, soit 2 016 mesures et 168 heures. Le premier import sur une table vide ajoute 6 048 lignes. Le deuxième doit ajouter zéro ligne. Une nouvelle exécution doit ajouter zéro ligne aux deux passages.

Chaque ligne CAP_00x|168|0|166 indique le nombre d’heures couvertes, d’heures manquantes et de triplets consécutifs H−1, H, H+1. Les 498 triplets sont des exemples potentiels avant découpage chronologique. Aucune prédiction n’est calculée ici. La validation SQL et la reprise de l’import nécessitent l’exécution avec PostgreSQL.
