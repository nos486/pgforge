#!/bin/sh
# Liveness of the Patroni REST API. Informational only: PGForge never restarts
# postgres from a health check; Patroni owns that decision (plan §9.2).
set -eu
HOST="${PATRONI_HOST:-127.0.0.1}"
PORT="${PATRONI_PORT:-8008}"
exec curl -fsk --max-time 4 "https://${HOST}:${PORT}/liveness" >/dev/null
