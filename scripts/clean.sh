#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
docker compose down -v
rm -rf data/processed data/results jars .venv
mkdir -p data/processed data/results jars
