#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
COMPOSE=(docker compose -f e2e/gssapi/docker-compose.yml)

cleanup() {
  "${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup
"${COMPOSE[@]}" build kdc
"${COMPOSE[@]}" up -d --wait kdc kafka
"${COMPOSE[@]}" run --rm client
