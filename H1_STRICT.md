# Prévoir la prochaine heure UTC en simulation

Depuis la racine du dépôt sous WSL avec Docker Desktop et les ports 18000 et 8501 libres, lancer

    bash scripts/strict.sh up

Le projet Compose air-quality-strict possède sa propre base, son broker et un volume MLflow. Il utilise le code de la copie locale. Le premier lancement construit les images. Le contrôle lit les envois confirmés dans PostgreSQL et sollicite FastAPI sur les mêmes mesures pour les trois stations. Une nouvelle exécution de up peut créer une nouvelle version. Pour revoir la parité sans réentraîner, utiliser

    bash scripts/strict.sh check

Ouvrir http://localhost:8501 dans Trace et Monitoring MLOps. L’API expose http://localhost:18000/monitoring/kan24/model et http://localhost:18000/monitoring/kan24?days=2&reference_lag=21 . Les couples apparaissent après clôture de la première heure cible, entre une et deux heures après démarrage continu. Une série commencée à 18 h 18 cible 19 h–20 h. Ne pas attribuer de score en ligne avant 20 h. La MAE compare des moyennes horaires, pas des mesures isolées. La dérive peut rester indisponible faute de référence à 21 jours.

    bash scripts/strict.sh logs
    bash scripts/strict.sh down

La commande down conserve les volumes. La configuration historique et le registre pm25-h1 de production restent indépendants. Ne jamais déclarer les mesures synthétiques comme réelles pour obtenir une promotion KAN-21.

## Contrat temporel et décision

À 18 h 18, les variables résument 16 h et 17 h. Le modèle apprend directement la cible de 19 h à partir de la dernière heure close commençant à 17 h. La distance entre les débuts des agrégats est donc de deux heures. Le temps entre le calcul et le début de cible varie de zéro à une heure. Les données de l’heure en cours et de la cible sont exclues des entrées. L’horodatage issued_at désigne la fin du calcul, pas l’accusé Kafka.

Le générateur KAN-15 produit sept jours simulés. Les blocs bruts successifs de 96, 36 et 36 heures réservent chacun les trois premières heures aux décalages et à la cible. La forêt fixe est admissible si sa MAE de validation bat la persistance. Le test reste descriptif. Le registre local de simulation expose le modèle pm25-h1-strict-simulation sous l’alias champion. Ce modèle ne doit pas remplacer celui du contrat historique.

Le contrôle automatisé compare la version, la station, la valeur, la cible et les heures de calcul. La fenêtre de suivi écarte les traitements terminés à partir du début de cible. Les lignes historiques gardent leur ancien contrat.
