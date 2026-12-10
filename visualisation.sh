#!/usr/bin/env bash
# Lance la visualisation Streamlit, depuis n'importe quel dossier.
# Au premier lancement, crée l'environnement .venv et installe Streamlit.
# Usage : ./visualisation.sh   (options Streamlit acceptées, ex. --server.port 8600)
set -euo pipefail
cd "$(dirname "$0")"

if [ ! -x .venv/bin/streamlit ]; then
    echo "Première fois : installation de Streamlit (environ une minute)..."
    python3 -m venv .venv
    .venv/bin/pip install --quiet streamlit pandas altair
fi

exec .venv/bin/streamlit run visualisation/app.py "$@"
