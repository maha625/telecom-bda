
#!/usr/bin/env bash

set -Eeuo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"

echo "=============================================="
echo " TELECOM-BDA - SPRINT 4 - TEST E2E"
echo "=============================================="

if ! command -v docker >/dev/null 2>&1; then
    echo "[ERREUR] Docker n'est pas installé ou inaccessible."
    exit 1
fi

if ! docker compose version >/dev/null 2>&1; then
    echo "[ERREUR] Docker Compose est indisponible."
    exit 1
fi

if [ ! -f "docker-compose.yml" ] && [ ! -f "compose.yml" ]; then
    echo "[ERREUR] Fichier Docker Compose introuvable."
    exit 1
fi

echo "[1/3] Vérification de la configuration Docker..."
docker compose config --quiet

echo "[2/3] Démarrage des services..."
docker compose up -d

echo "[3/3] Vérification du pipeline E2E..."
python integration/verify_pipeline.py

echo "=============================================="
echo " SCENARIO E2E TERMINE AVEC SUCCES"
echo "=============================================="
