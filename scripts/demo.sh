#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if docker info >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
    engine=(docker)
else
    engine=(docker.exe --context desktop-linux)
fi
umask 077
directory="$HOME/.config/air-quality-demo"
mkdir -p "$directory"
if [[ ! -s "$directory/password" ]]; then
    openssl rand -hex 24 > "$directory/password"
fi
export DEMO_DB_PASSWORD
DEMO_DB_PASSWORD=$(cat "$directory/password")
export WSLENV="DEMO_DB_PASSWORD${WSLENV:+:$WSLENV}"
dc() { "${engine[@]}" compose -p air-quality-demo -f compose.demo.yml "$@"; }
case "${1:-up}" in
    up) dc config -q; dc up -d --build; dc ps ;;
    check) dc exec -T api python -m scripts.verify_demo ;;
    recovery)
        # Réutiliser le conteneur exact sans redémarrer init ni réentraîner.
        id=$(dc ps -q consumer | tr -d '\r')
        [[ $id =~ ^[0-9a-f]{12,64}$ ]] || { echo "Consommateur unique actif requis"; exit 1; }
        version=$(dc exec -T api python -m scripts.verify_demo --version-only | tr -d '\r')
        [[ $version =~ ^[0-9]+$ ]] || { echo "Version initiale invalide"; exit 1; }
        echo "PASS flux avant arrêt, version $version"
        resume_consumer() { "${engine[@]}" start "$id" >/dev/null; }
        trap resume_consumer EXIT
        "${engine[@]}" stop "$id" >/dev/null
        start=$(date +%s)
        sleep 12
        end=$(date +%s)
        resume_consumer
        trap - EXIT
        dc exec -T api python -m scripts.verify_demo "$start" "$end" --expected "$version" ;;
    logs) dc logs --tail 50 ;;
    down) dc down ;;
    *) echo 'up | check | recovery | logs | down'; exit 2 ;;
esac
