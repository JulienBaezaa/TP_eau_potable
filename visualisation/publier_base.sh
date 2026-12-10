#!/usr/bin/env bash
# Copie la base produite par le DAG dans visualisation/eau_potable.db,
# l'instantané versionné que Render affiche.
# Usage : ./visualisation/publier_base.sh   puis commit + push du fichier.
set -euo pipefail
cd "$(dirname "$0")/.."

SOURCE=data/eau_potable.db
CIBLE=visualisation/eau_potable.db

if [ ! -f "$SOURCE" ]; then
    echo "Base introuvable : $SOURCE. Lance d'abord le DAG." >&2
    exit 1
fi

# VACUUM INTO : copie cohérente et compactée, même si Airflow écrit en même temps
rm -f "$CIBLE"
python3 -c "import sqlite3, sys; sqlite3.connect(sys.argv[1]).execute('VACUUM INTO ?', (sys.argv[2],))" \
    "$SOURCE" "$CIBLE"

echo "Instantané écrit : $CIBLE ($(du -h "$CIBLE" | cut -f1))"
