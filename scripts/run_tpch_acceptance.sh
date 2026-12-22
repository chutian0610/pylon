#!/usr/bin/env bash
set -euo pipefail

SCALE_FACTOR="${PYLON_TPCH_SCALE_FACTOR:-1}"
KEEP_ENVIRONMENT="${PYLON_TPCH_KEEP_ENV:-0}"

cleanup() {
  if [[ "$KEEP_ENVIRONMENT" != "1" ]]; then
    docker-compose down -v
  fi
}
trap cleanup EXIT

./scripts/check_env.sh
if [[ -f .env ]]; then
  set -a
  source .env
  set +a
fi
export PYLON_MINIO_PASSWORD="${PYLON_MINIO_PASSWORD:-pylon-secret}"
export PYLON_POSTGRES_PASSWORD="${PYLON_POSTGRES_PASSWORD:-postgres}"
export MINIO_PASSWORD="${MINIO_PASSWORD:-$PYLON_MINIO_PASSWORD}"
export PYLON_ICEBERG_REST_URI="${PYLON_ICEBERG_REST_URI:-http://localhost:8181/catalog}"
export PYLON_ICEBERG_REST_WAREHOUSE="${PYLON_ICEBERG_REST_WAREHOUSE:-pylon}"
export PYLON_ICEBERG_S3_ENDPOINT="${PYLON_ICEBERG_S3_ENDPOINT:-http://127.0.0.1:9000}"
export PYLON_ICEBERG_S3_ACCESS_KEY_ID="${PYLON_ICEBERG_S3_ACCESS_KEY_ID:-pylon}"
export PYLON_ICEBERG_S3_SECRET_ACCESS_KEY="${PYLON_ICEBERG_S3_SECRET_ACCESS_KEY:-pylon-secret}"
export PYLON_ICEBERG_S3_REGION="${PYLON_ICEBERG_S3_REGION:-us-east-1}"
export PYLON_MINIO_URL="${PYLON_MINIO_URL:-http://minio:9000}"

docker-compose down -v
docker-compose up -d --wait
. ./scripts/bootstrap_tpch_env.sh
./scripts/cargo.sh build -p pylon
.venv/bin/python scripts/generate_tpch.py --scale-factor "$SCALE_FACTOR"
.venv/bin/python scripts/duckdb_oracle.py --check-capabilities
.venv/bin/python scripts/duckdb_oracle.py
