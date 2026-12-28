# Recette du dashboard principal et suivi d’intégration

## KAN-11 · Docker Desktop, PowerShell à la racine

Sur la branche à valider, noter la révision. Les ports suivants laissent la démo
isolée sur 8501 et 18000. Sans surcharge, le dashboard principal écoute sur 8501
et FastAPI sur 8000. Les deux publications sont locales.

```powershell
git rev-parse --short HEAD
$env:AIR_DASHBOARD_PORT = "8502"
$env:AIR_API_PORT = "18001"
docker compose config --quiet
docker compose up -d --build --wait api streamlit
docker compose ps postgres api streamlit
docker compose exec -T streamlit python kan11.py --check
```

Si le PostgreSQL du projet tourne déjà et doit rester intact, vérifier son état
puis utiliser successivement `docker compose up -d --no-deps --build --wait api`
et `docker compose up -d --no-deps --build --wait streamlit` à la place du up groupé.
Utiliser une base de développement. L’API initialise la table si elle manque et
applique ses ajouts de colonnes au démarrage. Aucun historique de démo n’est importé.

Ouvrir http://localhost:8502 et http://localhost:18001/measurements?limit=1.
Attendre PASS KAN-11, puis confronter capteur et date UTC sur une fenêtre commune.
Une base vide permet de vérifier la connexion mais ne valide pas le flux. Pour
observer de nouvelles mesures, utiliser le Kafka principal et les deux processus
du README. Joindre à Jira la révision, la sortie du contrôle et une capture datée.
Lancer Jenkins avec Jenkinsfile.kan25 sur la même révision. Ne pas publier les
variables d’environnement. Arrêt ciblé avec `docker compose stop streamlit api`.

L’image Dockerfile.demo est réutilisée pour ses dépendances. Le registre de simulation
n’est pas monté. Pour le suivi ML, démarrer mlflow, puis aligner KAN22_ACTIF,
KAN22_URI, KAN22_MODELE et KAN22_ALIAS sur le consumer (même registre accessible
depuis chaque environnement). Suivre [KAN24.md](KAN24.md) pour Airflow.
Ne pas utiliser localhost pour joindre un autre conteneur. Après un changement
d’environnement, recréer les services concernés.

## KAN-13 · Avis à recueillir

[PR 23](https://github.com/zahourboujmaa/air-quality-datamlops/pull/23) ·
[Contrat](KAN13.md). Vérifier la clé capteur/instant UTC, les unités et absences
(ETL), les huit variables et la cible de l’heure close suivante (ML), les seuils
et valeurs nulles (interface). Chaque relecteur consigne dans Jira son nom, la date,
le SHA, le périmètre, sa décision et ses réserves.

## KAN-26 · Environnement isolé

[PR 26](https://github.com/zahourboujmaa/air-quality-datamlops/pull/26) ·
[Procédure](RECETTE_H1.md). Sur main b10966e, Jenkins 8 a réussi en 1 min 25 s.
Sur la démo synthétique, le contrôle de reprise a conservé la version 4 avant et
après interruption du seul consumer. La mesure CAP_002 du 28/12/2026 à
12:48:09.629254 UTC porte la cible 12:00 UTC, issue de l’heure close précédente.
Cette vérification ne mesure pas la précision du modèle en production.
Joindre au ticket le contrôle de reprise et la vidéo, puis demander la relecture.
