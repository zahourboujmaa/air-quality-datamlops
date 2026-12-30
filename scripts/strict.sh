#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if docker info >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
    engine=(docker)
else
    engine=(docker.exe --context desktop-linux)
fi
umask 077
directory="$HOME/.config/air-quality-strict"
mkdir -p "$directory"
if [[ ! -s "$directory/password" ]]; then
    openssl rand -hex 24 > "$directory/password"
fi
export DEMO_DB_PASSWORD
DEMO_DB_PASSWORD=$(cat "$directory/password")
export WSLENV="DEMO_DB_PASSWORD${WSLENV:+:$WSLENV}"
strict_compose() {
    "${engine[@]}" compose -p air-quality-strict -f compose.demo.yml -f compose.strict.yml "$@"
}
case "${1:-up}" in
    up)
        strict_compose config -q
        strict_compose up -d --build
        strict_compose exec -T api python -m scripts.verify_strict ;;
    check) strict_compose exec -T api python -m scripts.verify_strict ;;
    logs) strict_compose logs --tail 35 ;;
    down) strict_compose down ;;
    *) echo 'up | check | logs | down'; exit 2 ;;
esac
