#!/usr/bin/env bash
# Initialise Superset : connexion gold_pg + dataset + dashboard metier.
set -euo pipefail

python /app/create_dashboard.py || {
    echo "[superset-init] create_dashboard.py a echoue (non bloquant)"
}
echo "[superset-init] termine"
