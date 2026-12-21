#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

RUFF_VERSION="0.14.6"
PYTHON_DEPENDENCIES_FILE="scripts/python-dependencies.txt"
UV_PYTHON_ARGS=(
  uv
  run
  --no-project
  --with-requirements "${PYTHON_DEPENDENCIES_FILE}"
  python
)

uvx "ruff==${RUFF_VERSION}" check scripts/
uvx "ruff==${RUFF_VERSION}" format --check scripts/
"${UV_PYTHON_ARGS[@]}" scripts/test_duckdb_oracle.py
"${UV_PYTHON_ARGS[@]}" scripts/test_m3_acceptance.py
./scripts/cargo.sh build -p pylon
"${UV_PYTHON_ARGS[@]}" scripts/duckdb_oracle.py --check-capabilities
