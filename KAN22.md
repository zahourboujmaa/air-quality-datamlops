# KAN-22 — Champion commun

Décompresser à la racine sur feature/KAN-22-champion. Exécuter python installer_kan22.py sur les fichiers propres de main. Le script conserve une copie temporaire et ajoute une route à api/main.py et un adaptateur au consommateur actif spark/stream_kan14.py. Le consommateur historique consumer_etl.py reste hors de ce parcours. Ne pas les démarrer ensemble.

Les tests utilisent FastAPI, Pydantic 2, httpx2, pandas, scikit-learn et MLflow 2.11.3. La commande python verifier_kan22.py crée un registre temporaire et deux modèles artificiels. Le curseur PostgreSQL est simulé. Aucun alias du projet n’est modifié.

Après validation de KAN-21, définir les mêmes variables dans les deux processus. KAN22_ACTIF=1 active le mode partagé. KAN22_URI désigne un serveur MLflow de confiance. KAN22_MODELE et KAN22_ALIAS désignent le modèle et son alias exact. Par défaut, le serveur de test sur 5001, pm25-h1-kan20-simulation et champion sont utilisés. Le chargeur attend le modèle scikit-learn KAN-20 dans le dossier model du run. Ne pas utiliser ce candidat simulé pour le flux de production.

Depuis la racine, lancer python -m uvicorn api.main:app et python -m spark.stream_kan14 --apply uniquement dans un environnement configuré pour l’intégration. La route POST /predictions/h1 reçoit sensor_id, instant et mesures (timestamp avec fuseau, pm2_5 et pm10). Elle renvoie 422 si l’entrée est incorrecte et 503 si le champion est indisponible. L’ETL continue dans ce dernier cas avec une prévision nulle. Les champs model_name, model_version et timestamp_h1 accompagnent les prévisions dans Kafka. Seule la valeur est persistée dans la colonne PostgreSQL existante.

L’alias est relu à chaque prévision possible. Le coût réseau et le temps de chargement lors de la bascule doivent être mesurés sur le flux. Les essais isolés ne prouvent pas la promotion Airflow ni le fonctionnement dans le service déployé.
