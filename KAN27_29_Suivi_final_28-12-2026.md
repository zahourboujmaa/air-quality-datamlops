# Air Quality — complément de suivi du 28 décembre 2026

Périmètre : groupe 4, main fb35e81. Ce complément actualise le Gantt et le conducteur v3 sans inventer les dates réelles ni les visas.

| Ticket | Preuve acquise | Reste à valider |
|---|---|---|
| KAN-23 | PR #20 intégrée ; 60 nouveaux événements ; vidéo IMG_5591 ; 30/30 clés communes ; moyenne 7,050 ms ; P95 21,959 ms ; couverture 100 % | Ahmed : revue des preuves jointes à Jira |
| KAN-24 | PR #21 intégrée ; 11/11 tests contrôlés ; collecteur en lecture seule | Ahmed : modèle réel validé KAN-21, version et paires ; Abdeljabbar : export Airflow ; dérive avec fenêtres suffisantes |
| KAN-26 | PR #26 intégrée ; avis documentaire déjà fourni | Ahmed : reprise réelle même version, compléter les pièces attendues |
| KAN-27 | Classeur v3 et registre dans PR #28 | Chaque membre : confirmer tâches, dates prévues/réelles et preuves ; Ahmed : revue |
| KAN-28 | Rapport v3 et addendum actualisé | Boujamaa, Abdeljabbar, Ahmed : vérifier leurs sections ; chef : dépôt unique après revue |
| KAN-29 | Conducteur v3 de 25 minutes ; extrait de démonstration KAN-23 vérifié | Slides de présentation collective, répétition réelle de 20–30 min, MP4 intégral hors ligne, visa Ahmed |

## Collecte KAN-24
Depuis la racine (même version que le flux principal) :
```powershell
python -m unittest discover -s tests -p "test_kan24*.py" -v
python controle_kan24.py --api http://127.0.0.1:18001
```
Configurer KAN24_AIRFLOW_URL seulement avec l'adresse de confiance fournie par Abdeljabbar. Si nécessaire renseigner les variables d'authentification dans le terminal local, jamais dans Git, ni dans les captures. Les exports sont dans preuves_kan24. Joindre les résultats anonymisés à Jira. Aucun modèle synthétique ne doit être déclaré réel ou promu comme champion.

## Validation individuelle à recueillir (pas de visa présumé)
- Zahour Boujamaa : ingestion, ETL et reprise ; dates et preuves à confirmer.
- Khabbane Abdeljbar : Airflow, agrégation, qualité et tests ; dates et preuves à confirmer.
- Babana Ahmed : ML, API, KAN-23 et KAN-29 en revue ; dates et preuves à confirmer.
- Mohamed RIGATI : dashboard, gouvernance et finalisation ; dates et preuves à confirmer.

Format de retour : « Je confirme [ticket], [date réelle de début], [date réelle de fin ou en cours], [preuve/PR], [réserves éventuelles]. »

## Démonstration de secours — conducteur v3
Vidéo existante : IMG_5591.mp4 (30,53 s), preuve du rafraîchissement et de l'anomalie KAN-23, pas une vidéo de soutenance complète.
- 0–4 min Mohamed : contexte, objectifs et rôles.
- 4–9 min Boujamaa : flux, Kafka, ETL, outbox et reprise.
- 9–12 min Abdeljabbar : Airflow, étapes, contrôles, Jenkins.
- 12–15 min Ahmed : H+1, 8 variables, MLflow, limites du champion.
- 15–23 min Mohamed et équipe : Trace automatique, rapprochement CSV/API, gouvernance, monitoring ML/Airflow ; N/D si indisponible ; démo isolée clairement synthétique.
- 23–25 min Mohamed : bilan et perspectives.

Avant remise : exécuter le flux réel ou isolé en distinguant les environnements ; vérifier les quatre interventions, chronométrer, tester l'ouverture du MP4 intégral hors ligne, consigner remarques et visa. Aucune répétition collective déclarée réalisée ici.
