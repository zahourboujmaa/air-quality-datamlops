pipeline {
    agent any

    stages {
        stage('1. Récupération du Code') {
            steps {
                echo 'Téléchargement du projet depuis GitHub...'
                checkout scm
            }
        }

        stage('2. Tests Unitaires') {
            steps {
                echo 'Exécution des tests unitaires...'
                sh 'python3 -m unittest discover -s tests'
            }
        }

        stage('3. Validation Docker') {
            steps {
                echo 'Vérification du fichier docker-compose.yml...'
                sh 'docker compose config -q'
            }
        }
    }
}