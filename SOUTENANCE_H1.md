# Qualité de l’air • Préparation de la soutenance

## Synthèse technique

Le système estime la concentration horaire de PM2,5 pour l’heure qui suit la dernière heure complète.
Un message Kafka contient une mesure horodatée. Le consommateur contrôle les valeurs,
détecte les conflits et conserve la mesure dans PostgreSQL. La table de publication permet
de retrouver les événements confirmés. FastAPI expose les résultats à Streamlit.

Le traitement en ligne et l’entraînement utilisent huit variables calculées sur le même historique.
Les jeux chronologiques séparent apprentissage, validation et test. Les cibles qui franchissent
une frontière sont exclues. La persistance constitue le point de comparaison.
Un candidat MLflow doit rester lisible par le service de prévision avant la décision Airflow.

Sur le jeu périodique synthétique de la recette, la forêt aléatoire obtient une MAE de 0,136 µg/m³
sur 102 exemples de test contre 4,118 pour la persistance. Le générateur répète des motifs horaires
faciles à apprendre. Une série indépendante de capteurs réels, incluant des épisodes de pollution,
est nécessaire pour estimer l’erreur en exploitation. La parité des variables mesure la cohérence du
calcul et ne donne aucune garantie de précision.

## Planning proposé, jours relatifs à la reprise

| Lot | J1 | J2 | J3 | J4 | Preuve attendue |
|---|---|---|---|---|---|
| KAN-30 et CI | X | X | | | SHA testé et journal Jenkins |
| KAN-11 et KAN-26 | X | X | | | Démarrage propre, trace, export et reprise |
| KAN-13, 23 et 24 | | X | X | | Relecture croisée, métriques et indisponibilité |
| KAN-27 et 28 | X | X | X | | Dates réelles, rapport, graphiques sourcés |
| KAN-29 et 12 | | | X | X | Répétition, vidéo et livraison validée |

## Déroulé proposé • 25 minutes

| Durée | Intervention | Preuve à montrer |
|---|---|---|
| 0–4 min | Boujamaa • question métier, unités et données | Comparer une mesure et son horodatage au contrat |
| 4–10 min | Ahmed • ETL, CI, prévision H+1 | Montrer la même clé dans Trace et JSON, expliquer les 498 cas |
| 10–16 min | Abdeljabbar • orchestration et reprise | Couper le consommateur, suivre le rattrapage, expliquer la décision de promotion |
| 16–22 min | Mohamed • surveillance et limites | Distinguer latence, fraîcheur et dérive. Montrer une anomalie et une métrique absente |
| 22–25 min | Équipe • conclusion | Présenter la MAE, les limites du simulateur et la prochaine validation |

En cas de panne de réseau, présenter la capture comme un enregistrement.
Documenter le SHA livré, la date, les responsables effectifs et les approbations avant dépôt.
