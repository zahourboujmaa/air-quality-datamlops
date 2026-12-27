# KAN-23 - Data Governance et monitoring de fraîcheur

## Vérifications
`python -m unittest discover -s tests -p "test_kan23.py" -v`

Pandas 2.0+ : parseur ISO mixte et UTC dès la conversion initiale.
Les horodatages naïfs sont interprétés en UTC conformément à KAN-14.
Les dates invalides restent manquantes; seules les clés (capteur, UTC)
valides peuvent former un doublon, à partir de la deuxième occurrence.
La couverture = latences finies >= 0 / lignes sélectionnées; moyenne et
P95 linéaire sont N/D si aucune mesure valide. Fenêtre vide : N/D.
La latence ETL mesure timestamp -> processing_time, avant commit et
publication Kafka. Fraîcheur = aujourd'hui UTC moins dernière date valide;
horloge future signalée et seuil indicatif 120 secondes.

## Validation réelle
Lancer un seul producteur et un seul consommateur, Kafka, PostgreSQL,
FastAPI puis Streamlit. Activer les rafraîchissements des pages Temps réel,
Anomalies et Governance, montrer sans clic une mesure et une anomalie
du même capteur. Comparer les indicateurs sur la même fenêtre API et
documenter UTC, effectif, couverture, complétude et doublons. Enregistrer
la vidéo et joindre les preuves à Jira. Ne pas substituer des données fictives
aux résultats d'intégration.

Les champs obligatoires sont sensor_id, timestamp, pm2_5, pm10 et is_anomaly. L’accueil distingue les champs renseignés des mesures complètes. Le score de gouvernance utilise les mesures complètes. Si un seul champ manque sur deux mesures, 90 % des champs sont renseignés et 50 % des mesures sont complètes.
