# KAN-29 — Conducteur de soutenance (25 min)
28/12/2026 — main fb35e81 — scénario prescrit par Mohamed_RIGATI_Recette_v3.pdf, à valider en équipe.

| Temps | Intervenant | Slides / actions |
|---|---|---|
| 00:00–04:00 | Mohamed RIGATI | Problématique, objectifs, architecture, rôles, état Git/Jira ; préciser capteurs simulés. |
| 04:00–09:00 | Zahour Boujamaa | Kafka, ETL, PostgreSQL, anomalies, outbox, reprise et idempotence ; montrer données et offsets. |
| 09:00–12:00 | Khabbane Abdeljbar | DAGs, agrégation quotidienne, capteurs Airflow, backfill, promotion conditionnelle ; exécutions terminales attestées. |
| 12:00–15:00 | Ahmed BABANA | H+1, huit features, MLflow, version, parité API/consumer, limitations du champion partagé. |
| 15:00–23:00 | Mohamed RIGATI + équipe | Démonstration principale : Trace sans clic, mesure normale puis anomalie, comparaison API/CSV, latence P95 et couverture, gouvernance, MAE/dérive si disponibles, Airflow ; démo isolée explicitement identifiée si nécessaire. |
| 23:00–25:00 | Mohamed RIGATI | Résultats, limites, perspectives et conclusion. |

## Préparation
1. Suivre RECETTE_EQUIPE.md (ports 8502/18001 pour le principal) ; SHA, services, horloge UTC.
2. Exécuter le collecteur recette_v3.py en lecture seule. Ouvrir http://localhost:8502/Trace et http://localhost:18001/trace/events. Filmer 90–120 s sans clic, nouvelle mesure normale puis anomalie. Ensuite exporter CSV et rapprocher les clés/timestamps.
3. Montrer les cinq métriques et contrôles de gouvernance, en distinguant la fenêtre de Trace des 200 mesures.
4. Montrer les résultats KAN24 ou N/D ; aucun alias à promouvoir sans validation KAN21. Attendre clôture de l'heure cible. Airflow : résultats fournis/confirmés par Abdeljbar.
5. Au besoin démonstration isolée : http://localhost:8501/Trace et http://localhost:18000/trace/events, procédure RECETTE_H1.md ; synthétique, pas de preuve du registre ou d'Airflow partagé.
6. Vidéo de secours complète : enregistrer avec horloge visible, masquer secrets, exporter MP4, vérifier lecture hors connexion. Ne pas confondre l'extrait Chromium 22,5 s avec la vidéo complète.
7. Répéter en équipe (20–30 min), noter dates réelles, durée par intervenant, corrections et visa Ahmed. Déposer slides et lien MP4 à Jira.

## État
Conducteur actualisé ; slides finales, vidéo complète, répétition et visa restent à réaliser/attester. Aucun enregistrement ni répétition déclaré effectué.
