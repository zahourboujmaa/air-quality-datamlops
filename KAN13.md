# KAN-13 — Contrat de mesure v1 proposé

Référence initiale dans Jira : 634d82b. Révision examinée le 27 décembre 2026 : main 0a60b99 (PR 22).
Le fichier [mesure_v1.json](contrats/mesure_v1.json) est un exemple construit à partir
du producteur. Les unités et la clé sont précisées ici pour conserver le format de raw_data.
Le numéro de version concerne le document. Aucun nouveau champ réseau n’est requis.

## JSON UTF-8 sur raw_data

| Champ | Type, unité et comportement |
| --- | --- |
| sensor_id | Chaîne obligatoire, CAP_001 (Agadir), CAP_002 (Casablanca) ou CAP_003 (Rabat). |
| timestamp | Instant ISO 8601 avec fuseau obligatoire. Production en UTC, conversion UTC avant stockage sans fuseau. |
| location.lat et location.lon | Nombres finis en degrés décimaux, respectivement de −90 à 90 et de −180 à 180 inclus. |
| measurements.pm2_5 et measurements.pm10 | Concentrations obligatoires en µg/m³, nombres finis supérieurs ou égaux à zéro. |
| measurements.no2 et measurements.o3 | Même unité et mêmes bornes, facultatifs. |
| measurements.temperature | Nombre fini en °C, négatif autorisé, facultatif. |
| measurements.humidity | Entier de 0 à 100 inclus en %, facultatif. |
| status | Le simulateur émet active. Valeur par défaut active en cas d’absence. Pas de validation stricte du domaine dans KAN-14. |

Les booléens et les chaînes numériques sont refusés pour les mesures numériques.
Une mesure secondaire absente ou nulle reste NULL. Le vérificateur compte les absences
par champ sur son jeu de contrôle. Aucun compteur permanent n’est ajouté.
Une particule obligatoire absente ou invalide provoque un rejet journalisé.
Aucun remplacement par zéro. Un flux de quarantaine persistant n’est pas implémenté.

## Identité, qualité et temps

La clé SQL est (sensor_id, timestamp UTC). La clé des publications sortantes est par exemple
CAP_001|2026-12-26T12:00:00+00:00. Le producteur initial ne fixe pas de clé Kafka.
Une répétition identique après normalisation ne crée aucune ligne supplémentaire.
Une variation des coordonnées ou mesures avec la même clé déclenche un conflit journalisé.
Le champ status ne participe pas à cette comparaison. Une publication en attente peut être rejouée.

Les seuils du simulateur sont stricts : PM2.5 > 75 ou PM10 > 150 déclenche une alerte.
PM2.5 > PM10 signale une incohérence à examiner séparément dans la gouvernance.
La latence ETL se termine à processing_time, avant la confirmation de publication Kafka.
Pour H+1, KAN-16 utilise les deux heures closes consécutives du même capteur.
La cible est la moyenne de PM2.5 à l’heure suivante. Une observation future ne sert pas d’entrée.

## Exécution depuis la racine dans WSL

Utiliser le virtualenv du projet avec ses dépendances et requirements-kan22.txt.
PostgreSQL doit autoriser les tables temporaires. Le script reprend POSTGRES_HOST,
POSTGRES_PORT, POSTGRES_DB et POSTGRES_USER de KAN-14. Le mot de passe est demandé
sans affichage si PGPASSWORD et PGPASSFILE sont absents. Ne pas le publier.

    python -m unittest discover -s tests -p "test_kan13.py" -v
    python verifier_kan13.py
    python -m unittest discover -s tests -v
    python check_kan16.py

Le vérificateur crée uniquement les tables temporaires de la session KAN-14 et vérifie
leur résolution avant insertion. Elles disparaissent à la déconnexion. Deux avertissements
sont attendus pour le conflit et le rejet intentionnels. Les heures des mesures sont fixes.
Ne pas utiliser la latence du jeu de test pour évaluer la performance.

Résultats attendus : trois lignes uniques, un doublon ignoré, un conflit, un rejet,
une anomalie et deux valeurs manquantes pour chacun des quatre champs secondaires.
À 12 h UTC, les huit entrées du jeu d’entraînement et de l’inférence coïncident.
La cible observée à 13 h vaut 80 µg/m³. Le modèle n’est pas invoqué.
Le client du dashboard lit /measurements via FastAPI en mémoire. La publication Kafka est
simulée. Le rendu Streamlit, la reprise et la démonstration automatique relèvent de KAN-26.

## État des modules vérifiés sur la référence

| Ticket | Éléments examinés | Limite du contrôle |
| --- | --- | --- |
| KAN-1 | Historique : Compose validé au build Jenkins 2 (avant intégration de Streamlit). | Aucun redémarrage complet ici. |
| KAN-2 | Format du simulateur dans producer/producer.py. | Exemple construit, sans lecture du broker. |
| KAN-3 | Chemin spark/stream_kan14.py utilisé par le vérificateur. | Le consommateur historique est distinct. |
| KAN-4 et KAN-5 | Agrégat quotidien et tests test_air_quality_aggregation.py. | Aucun DAG planifié exécuté ici. |
| KAN-6 | Variables horaires et cible via kan16.py. | Contrôle déterministe. |
| KAN-7 | Tests de découpage et de sélection du candidat disponibles. | Aucun entraînement ni changement de champion dans ce contrôle. |
| KAN-8 | GET /measurements et filtre capteur sur la session temporaire. | /retrain non appelé. |
| KAN-9 et KAN-10 | Client Python, conversion, seuils et indicateurs. | Confirmer le rendu et les dates mixtes avec KAN-23. |
| KAN-11 | Historique : Streamlit absent du Compose au build 2. | Intégré depuis ; présence actuelle documentée par main caf0313, Jenkins #11 réussi le 30/12 (statut de service partagé à vérifier séparément). |

## Relecture avant clôture

Joindre le SHA testé et les sorties expurgées dans Jira. Recueillir une validation explicite
pour chaque ligne. Préciser le nom, la date, la révision et les éventuelles réserves.

- [ ] ETL et agrégation — identité, UTC, unités, valeurs manquantes et conflits.
- [ ] ML — ordre des huit entrées, heures closes et définition de la cible.
- [ ] Dashboard — clé, seuils, valeurs nulles et interprétation UTC.
- [ ] Relecture proposée à Abdeljabbar KHABBANE. Conserver les avis dans KAN-13.

