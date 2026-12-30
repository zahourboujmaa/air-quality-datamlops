# Airflow et Jenkins • intervention de 09 min 00 à 12 min 00

Abdeljabbar KHABBANE · 29 décembre 2026 · KAN-29 · main 3423d52

Le [conducteur v3](../../KAN29_Scenario_soutenance_v3.md) réserve trois minutes à cette intervention dans une présentation collective de 25 minutes. Ce minutage reste à vérifier pendant la répétition.

## 09 min 00 – 09 min 40 | Quand peut-on calculer la moyenne ?

*Montrer les quatre étapes du DAG quotidien et les deux mesures de CAP_001.*

« Boujamaa vient de montrer comment les mesures arrivent. Quand peut-on calculer la moyenne du jour ? Dans notre test, un capteur mesure 12 microgrammes par mètre cube, puis 85 juste avant minuit. Un calcul trop tôt donne 12. La moyenne correcte est 48,5. C’est pourquoi Airflow attend d’abord une mesure du jour, puis la confirmation du traitement des deux partitions Kafka. Il contrôle ensuite le volume et calcule les indicateurs. »

## 09 min 40 – 10 min 15 | Comment reprendre après une panne ?

*Afficher les deux compteurs d’écriture du backfill et la trace de l’alerte locale.*

« Pour reprendre trois journées, nous avons traité deux fois les mêmes 18 mesures de trois capteurs. Le premier passage écrit neuf synthèses. Le deuxième ne modifie aucune ligne. Les journées voisines restent intactes. Voilà ce que signifie un recalcul idempotent. Dans un autre test, deux tentatives échouent, mais nous recevons une seule alerte. Une fois la panne désactivée, la tâche réussit. »

## 10 min 15 – 11 min 00 | Pourquoi un succès peut-il laisser le registre inchangé ?

*Afficher le relevé Airflow fourni pour la période de sept jours et la décision de la tâche approve_model. Ne pas afficher d’identifiants.*

« Le 29 décembre, nous avons vérifié les durées de quatre exécutions locales dans Airflow et Streamlit. Elles concordent pour les quatre DAGs, avec un succès par DAG. C’est un petit échantillon. Regardons l’approbation du modèle. Le traitement a réussi et le résultat est “aucun candidat”. Il n’y avait ni version demandée ni alias candidat à évaluer. Le registre de test ne contenait pas de version active et le contrôle a conservé cet état. Il n’a rien écrit dans le registre. Pour remplacer le champion, il faut un modèle compatible, une erreur moyenne strictement meilleure que les références et une autorisation d’écriture. »

## 11 min 00 – 11 min 50 | Que contrôle Jenkins ?

*Montrer les cinq étapes du fichier Jenkinsfile.kan25 puis le journal local avec son SHA. Ne pas présenter le journal local comme une console Jenkins.*

« Le pipeline complémentaire Jenkins identifie la révision, prépare Python 3.12 et vérifie les dépendances. Il exécute les tests, contrôle la parité des huit variables et vérifie la configuration Docker Compose. Il prévoit aussi de démarrer PostgreSQL 15 sur une base vide et de traiter deux fois la même mesure, avec Kafka simulé. Sur la révision 3423d52, les 94 tests ont réussi en local. Ce résultat est distinct de la construction Jenkins numéro 10, qui portait sur une autre révision. Les huit variables concordent pour les 498 exemples. Cela vérifie la cohérence du calcul. Il reste à mesurer la précision sur les données réelles. »

## 11 min 50 – 12 min 00 | Relais

« Ahmed va maintenant expliquer la prévision à une heure et les conditions de sélection du modèle dans MLflow. »

## Repères pour la démonstration

- Démo H+1 isolée sur 8501 et 18000. Elle ne démarre ni le serveur Airflow partagé ni le registre MLflow de l’équipe. Si la démo est utilisée, identifier les captures Airflow séparément.
- Pour une mesure à 12 h 45 UTC, la dernière heure complète a commencé à 11 h. La cible H+1 est l’heure commençant à 12 h UTC.
- Conserver la distinction entre la v3 du registre de test local du 27 et le champion partagé. Un succès Airflow n’établit aucune promotion à lui seul.
- Les horaires ci-dessus sont des objectifs. La répétition collective chronométrée, le contrôle du MP4 intégral hors connexion et le visa d’Ahmed restent à consigner.

| Répétition | À compléter en séance |
|---|---|
| Date, participants et révision | |
| Début et fin du passage d’Abdeljabbar | |
| Durée totale de l’équipe et durée du passage | |
| Captures et MP4 vérifiés hors connexion | |
| Écarts, corrections et avis d’Ahmed | |
