#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

RUFF_VERSION="0.14.6"

uvx "ruff==${RUFF_VERSION}" check scripts/
uvx "ruff==${RUFF_VERSION}" format --check scripts/
