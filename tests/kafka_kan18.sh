#!/usr/bin/env bash
# Test isolé KRaft avec Kafka 3.9.1. Le serveur et ses journaux restent temporaires.
set -euo pipefail
: "${KAFKA_HOME:?Indiquer le répertoire de Kafka 3.9.1}"
cd "$(dirname "$0")/.."
tmp="$(mktemp -d)"
nettoyer() {
    if [[ -n "${broker:-}" ]]; then
        kill "$broker" 2>/dev/null || true
        wait "$broker" || true
    fi
    rm -rf -- "$tmp"
}
trap nettoyer EXIT
export KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:19092
export LOG_DIR="$tmp/log" KAFKA_HEAP_OPTS="-Xms128m -Xmx384m"
mkdir "$LOG_DIR"
configuration="$tmp/server.properties"
sed -e 's/localhost/127.0.0.1/g' \
    -e 's|://:|://127.0.0.1:|g' -e 's/:9092/:19092/g' -e 's/:9093/:19093/g' \
    -e "s|^log.dirs=.*|log.dirs=$tmp/data|" "$KAFKA_HOME/config/kraft/server.properties" > "$configuration"
printf '\ngroup.initial.rebalance.delay.ms=0\nauto.create.topics.enable=false\n' >> "$configuration"
KAN18_CLUSTER_TEST="$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)"
export KAN18_CLUSTER_TEST
"$KAFKA_HOME/bin/kafka-storage.sh" format -t "$KAN18_CLUSTER_TEST" -c "$configuration"
"$KAFKA_HOME/bin/kafka-server-start.sh" "$configuration" > "$tmp/server.log" 2>&1 &
broker=$!
for ((i=0; i<60; ++i)); do
    if grep -q 'Kafka Server started' "$tmp/server.log"; then
        python tests/controle_kafka_kan18.py
        exit 0
    fi
    sleep 1
    kill -0 "$broker" 2>/dev/null || break
done
tail -20 "$tmp/server.log"
exit 1
