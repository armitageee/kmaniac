#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
COMPOSE=(docker compose -f testdata/simulation/docker-compose.yml)
CONFIG="testdata/simulation/config.simulation.toml"
PASSWORD_FILE="testdata/simulation/scram-password.txt"

ensure_password() {
  if [[ ! -f "$PASSWORD_FILE" ]]; then
    printf 'sim-secret\n' > "$PASSWORD_FILE"
    chmod 600 "$PASSWORD_FILE"
  fi
}

seed_scram() {
  ensure_password
  "${COMPOSE[@]}" exec -T kafka-scram /opt/kafka/bin/kafka-configs.sh \
    --bootstrap-server localhost:9092 \
    --alter \
    --add-config 'SCRAM-SHA-512=[password=sim-secret]' \
    --entity-type users \
    --entity-name simulator
}

up() {
  ensure_password
  "${COMPOSE[@]}" up -d --wait --build
  seed_scram
  go run ./cmd/kmaniac-sim -config "$CONFIG" -mode seed
  cat <<EOF

Simulation is ready.
  TUI:      ./kmaniac --config $CONFIG
  Produce:  ./scripts/simulate.sh produce
  Verify:   ./scripts/simulate.sh verify
  Probe:    ./scripts/simulate.sh probe
EOF
}

usage() {
  cat <<EOF
Usage: ./scripts/simulate.sh <command>

  up       Start plain, SCRAM and Kerberos clusters, create the SCRAM user and seed topics
  seed     Create simulation topics in all clusters
  acls     Create mock ACLs (idempotent; plain cluster has an authorizer, others are skipped)
  produce  Send JSON, plain text, YAML, XML and binary messages (pass -interval/-count/-context)
  verify   Read the first message from every simulation topic in every cluster
  probe    Run kmaniac probe against plain, scram and kerberos
  status   Show container status
  logs     Follow container logs
  down     Stop containers and keep data volumes
  reset    Stop containers and delete simulation volumes and keytabs
EOF
}

command="${1:-help}"
shift || true
case "$command" in
  up) up ;;
  seed) go run ./cmd/kmaniac-sim -config "$CONFIG" -mode seed "$@" ;;
  acls) go run ./cmd/kmaniac-sim -config "$CONFIG" -mode acls "$@" ;;
  produce) go run ./cmd/kmaniac-sim -config "$CONFIG" -mode produce "$@" ;;
  verify) go run ./cmd/kmaniac-sim -config "$CONFIG" -mode verify "$@" ;;
  probe)
    for ctx in plain scram kerberos; do
      go run ./cmd/kmaniac probe -config "$CONFIG" --context "$ctx"
    done
    ;;
  status) "${COMPOSE[@]}" ps ;;
  logs) "${COMPOSE[@]}" logs -f ;;
  down) "${COMPOSE[@]}" down ;;
  reset)
    "${COMPOSE[@]}" down -v --remove-orphans
    rm -rf testdata/simulation/keytabs testdata/simulation/scram-password.txt
    ;;
  *) usage ;;
esac
