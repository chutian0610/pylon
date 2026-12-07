#!/usr/bin/env bash
set -euo pipefail

fail() {
  echo "check_env: $*" >&2
  exit 1
}

if ! command -v docker >/dev/null 2>&1; then
  fail "docker not found"
fi
if docker compose version >/dev/null 2>&1; then
  COMPOSE=(docker compose)
elif command -v docker-compose >/dev/null 2>&1; then
  COMPOSE=(docker-compose)
else
  fail "docker compose or docker-compose not found"
fi
if ! "${COMPOSE[@]}" version >/dev/null 2>&1; then
  fail "Docker Compose is not usable"
fi
if [[ ! -x .venv/bin/python ]]; then
  fail ".venv/bin/python not found or not executable"
fi
.venv/bin/python - <<'PY'
from importlib.util import find_spec

for module in ("duckdb", "pyarrow", "pyiceberg"):
    if find_spec(module) is None:
        raise SystemExit(f"missing Python dependency: {module}")
PY
if [[ ! -f .env ]]; then
  fail ".env not found"
fi
if ! grep -q '^PYLON_MINIO_PASSWORD=.\+' .env; then
  fail ".env must define non-empty PYLON_MINIO_PASSWORD"
fi
printf 'Docker Compose, Python dependencies, and required environment are ready.\n'
