#!/usr/bin/env bash
# Contrôle local à lancer depuis le venv Airflow sous Linux ou WSL.
# Toute la base et les métadonnées sont éphémères. Le répertoire des preuves reste disponible.
set -euo pipefail
umask 077
: "${KAN21_PYTHON:?Indiquer le chemin absolu du Python du venv ML}"
[[ "$KAN21_PYTHON" = /* && -x "$KAN21_PYTHON" ]] || exit 2
[[ $# = 1 ]] || { echo "Usage: bash tests/recette_airflow.sh DOSSIER_INEXISTANT"; exit 2; }
sortie="$(realpath -m "$1")"
mkdir "$sortie"
cd "$(dirname "$0")/.."
for outil in airflow initdb psql pg_ctl createdb openssl dot; do command -v "$outil" >/dev/null; done
if [[ "$(id -u)" == "0" ]]; then echo "Utiliser un compte non root"; exit 2; fi
for cle in ${!AIRFLOW_@} ${!KAN22_@} ${!MLFLOW_@} ${!PG@}; do unset "$cle"; done
unset KAN21_ACTIF KAN21_PROMOUVOIR KAN16_MODELE_LOCAL AIR_QUALITY_TIMEOUT AIR_QUALITY_GRACE
dossier="$(mktemp -d)"
export PGHOST=127.0.0.1 PGPORT=55437 PGUSER=aq PGDATABASE=air_quality PGDATA="$dossier/base"
export PGPASSFILE="$dossier/pgpass"
nettoyer() {
    if [[ -s "$PGDATA/postmaster.pid" ]]; then
        pg_ctl -D "$PGDATA" -m fast -w stop || return 1
    fi
    rm -rf -- "$dossier"
}
trap nettoyer EXIT
openssl rand -hex 22 > "$dossier/cle"
printf '%s:%s:*:%s:%s\n' "$PGHOST" "$PGPORT" "$PGUSER" "$(cat "$dossier/cle")" > "$PGPASSFILE"
initdb --auth-host=scram-sha-256 --auth-local=scram-sha-256 -U aq --pwfile="$dossier/cle" \
    --encoding=UTF8 --no-locale >"$dossier/init.log"
pg_ctl -w -l "$dossier/serveur.log" -o "-c unix_socket_directories= -h 127.0.0.1 -p $PGPORT -c timezone=UTC" start
for base in air_quality kan17_controle kan19_controle mlflow_local; do
    createdb --maintenance-db=postgres "$base"
done
export POSTGRES_HOST="$PGHOST" POSTGRES_PORT="$PGPORT" POSTGRES_USER="$PGUSER" POSTGRES_DB="$PGDATABASE"
export AIRFLOW_HOME="$dossier/airflow" AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags" AIR_QUALITY_PROJECT_ROOT="$PWD"
export KAN21_AIRFLOW_PYTHON="$(command -v python)"
export AIRFLOW_CONN_AIR_QUALITY="postgresql://aq@127.0.0.1:$PGPORT/kan17_controle"
export AIRFLOW__SMTP__SMTP_HOST=127.0.0.1 AIRFLOW__SMTP__SMTP_PORT=18025
export AIRFLOW__SMTP__SMTP_STARTTLS=False AIRFLOW__SMTP__SMTP_SSL=False
export AIRFLOW__SMTP__SMTP_MAIL_FROM=airflow@example.invalid AIR_QUALITY_ALERT_TO=controle@example.invalid
"$KAN21_PYTHON" -m unittest discover -s tests -v >"$sortie/tests.log" 2>&1
tail -4 "$sortie/tests.log"
"$KAN21_PYTHON" verifier_kan13.py > "$sortie/kan13.log" 2>&1
"$KAN21_PYTHON" check_kan16.py >> "$sortie/kan13.log"
psql -X -v ON_ERROR_STOP=1 -d kan17_controle -f spark/kan25_init.sql -c \
    "INSERT INTO air_quality_measurements(sensor_id,timestamp,pm2_5,pm10) VALUES ('CAP_001','2026-12-02',15,40)"
python tests/controle_kan17.py "$sortie/kan17" 2>&1 | tee "$sortie/kan17.log"
airflow db migrate >"$sortie/migration.log" 2>&1
airflow dags list-import-errors >"$sortie/imports.log"
airflow dags show air_quality_daily_aggregation --save "$sortie/dag.png"
export AIRFLOW_CONN_AIR_QUALITY="postgresql://aq@127.0.0.1:$PGPORT/kan19_controle"
python tests/controle_kan1819.py "$sortie/kan1819" >"$sortie/kan1819.log" 2>&1
tail -1 "$sortie/kan1819.log"
if [[ -n "${KAFKA_HOME:-}" ]]; then
    # Le script Kafka exige une seconde base vierge. Nouvelle base de ce cluster uniquement.
    psql -X -v ON_ERROR_STOP=1 -d air_quality -c 'ALTER DATABASE kan19_controle RENAME TO kan19_historique'
    createdb kan19_controle
    bash tests/kafka_kan18.sh >"$sortie/kafka.log" 2>&1
    grep '^PASS Kafka' "$sortie/kafka.log"
else
    echo "Kafka facultatif omis. Définir KAFKA_HOME pour le contrôle réel du courtier."
fi
"$KAN21_PYTHON" tests/preuve_kan21.py "$sortie/kan21.json" >"$sortie/kan21.log" 2>&1
tail -1 "$sortie/kan21.log"
echo "Recette terminée. Journaux locaux à relire avant diffusion dans $sortie"
