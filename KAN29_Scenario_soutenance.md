# KAN-29 — Soutenance et vidéo de secours
Version du 28/12/2026 — proposition à valider par les quatre membres. Base : PR #26 fusionnée, main b10966e8. Durée cible : 25 minutes.
| Temps | Intervenant proposé | Contenu et preuve à présenter |
|---|---|---|
| 00:00–06:00 | Zahour Boujamaa | Problème, architecture, Docker, capteurs, Kafka, ETL, PostgreSQL ; montrer le flux. |
| 06:00–12:00 | Khabbane Abdeljbar | Orchestration Airflow, sensors, agrégations, backfill idempotent, alerte et validation du modèle. Montrer une exécution connue et sa durée. |
| 12:00–18:00 | Babana Ahmed | Prévision H+1, huit variables, baseline et MAE, MLflow, candidat/champion, API et reprise. Distinguer registre démo/partagé. |
| 18:00–24:00 | Rigati Mohammed | Dashboard temps réel, anomalies, latence, complétude, doublons, modèle/version, MAE appariée, dérive, Airflow ; montrer actualisation et export. |
| 24:00–25:00 | Équipe | Conclusion, limites, prochaines étapes. |

## Préparer la démo
- Se placer sur main après synchronisation et vérifier `git log -1 --oneline`. Ne pas écraser un travail local.
- Docker Desktop Linux + WSL : suivre RECETTE_H1.md. Lancer `bash scripts/demo.sh up`, attendre disponibilité puis `bash scripts/demo.sh check`.
- Ouvrir http://localhost:8501/Trace et http://localhost:18000/trace/events. Identifier le même capteur/timestamp UTC. Laisser la vidéo tourner sans clic : filmer une nouvelle mesure puis une anomalie ; garder l'horloge et la fenêtre visibles.
- Comparer la latence et les données de la page de gouvernance ; exporter le CSV. Montrer prédiction avec modèle/version et heure cible close, sans prétendre qu'elle porte sur une minute future.
- Exécuter `bash scripts/demo.sh recovery` dans l'environnement isolé ; documenter la reprise et ses limites. Puis `bash scripts/demo.sh down` (volumes préservés).
- La démo est synthétique et ne contient ni Airflow ni le registre partagé. Pour KAN-24 complet, utiliser une instance Airflow autorisée et un champion validé, puis des paires H+1 closes et une référence historique adéquate. Si indisponible, montrer N/D et expliquer la cause, sans inventer de résultat.

## Vidéo de secours (à enregistrer)
Séquence continue de 3–5 minutes : (1) SHA et services ; (2) flux et anomalie sans clic ; (3) mesures qualité, latence et export ; (4) prévision versionnée et MLflow, avec mention simulation si utilisée ; (5) preuve Airflow réelle si disponible ; (6) reprise et conclusion. Enregistrer l'écran et l'audio, masquer jetons et mots de passe. Export MP4 et vérifier lecture hors connexion sur le PC de soutenance. Conserver dans un espace partagé autorisé, joindre le lien Jira KAN-29 et référencer la preuve KAN-23/24.

## Répétition
Prévoir 25 min et un chronomètre. Chaque membre confirme sa partie ; noter durée prévue et constatée, points bloquants et corrections. Refaire la répétition si elle ne rentre pas dans 20–30 min. Tester la projection et la lecture MP4 sans réseau. 
| Contrôle | État |
|---|---|
| Rôles et conducteur | Proposés, confirmation de l'équipe attendue |
| Répétition 20–30 min | Non attestée |
| Vidéo de secours complète | Non attestée ; RECETTE_H1 mentionne un extrait Chromium, pas la vidéo de soutenance |
| Lecture hors connexion | À vérifier |
| Visa Ahmed BABANA | À obtenir |

Aucun enregistrement ni répétition n'est déclaré réalisé sans fichier ou compte rendu réel.
