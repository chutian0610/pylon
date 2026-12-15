#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

RUFF_VERSION="0.14.6"
DUCKDB_VERSION="2.0.1"
PYARROW_VERSION="26.0.1"
PYICEBERG_VERSION="0.10.0"
UV_PYTHON_ARGS=(
  uv
  run
  --no-project
  --with "duckdb==${DUCKDB_VERSION}"
  --with "pyarrow==${PYARROW_VERSION}"
  --with "pyiceberg==${PYICEBERG_VERSION}"
  python
)

uvx "ruff==${RUFF_VERSION}" check scripts/
uvx "ruff==${RUFF_VERSION}" format --check scripts/
"${UV_PYTHON_ARGS[@]}" scripts/test_duckdb_oracle.py
./scripts/cargo.sh build -p pylon
"${UV_PYTHON_ARGS[@]}" scripts/duckdb_oracle.py --check-capabilities
