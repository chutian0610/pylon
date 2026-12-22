#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${PYLON_LAKEKEEPER_URL:-http://localhost:8181}"
MINIO_URL="${PYLON_MINIO_URL:-http://minio:9000}"
MINIO_USER="${PYLON_MINIO_USER:-pylon}"
MINIO_PASSWORD="${MINIO_PASSWORD:-${PYLON_MINIO_PASSWORD:-}}"
MINIO_BUCKET="${PYLON_MINIO_BUCKET:-pylon}"
WAREHOUSE="${PYLON_ICEBERG_WAREHOUSE_NAME:-pylon}"
CLIENT_MINIO_URL="${PYLON_ICEBERG_S3_ENDPOINT:-http://127.0.0.1:9000}"
MINIO_IMAGE="ghcr.io/teableio/minio:RELEASE.2025-04-22T22-12-26Z"

if [[ -z "$MINIO_PASSWORD" ]]; then
  echo "bootstrap_tpch_env: MINIO_PASSWORD or PYLON_MINIO_PASSWORD must be non-empty" >&2
  exit 1
fi

for _ in $(seq 1 30); do
  if curl -fsS "$BASE_URL/health" >/dev/null; then
    break
  fi
  sleep 1
done

curl -fsS "$BASE_URL/health" >/dev/null

if ! curl -fsS "$BASE_URL/management/v1/warehouse" | jq -e \
  --arg warehouse "$WAREHOUSE" '.warehouses[]? | select(.name == $warehouse)' >/dev/null; then
  docker run --rm --network pylon-tpch-acceptance_default \
    -e "MINIO_URL=$MINIO_URL" \
    -e "MINIO_USER=$MINIO_USER" \
    -e "MINIO_PASSWORD=$MINIO_PASSWORD" \
    -e "MINIO_BUCKET=$MINIO_BUCKET" \
    --entrypoint sh \
    "$MINIO_IMAGE" -c 'set -eu; mc alias set local "$MINIO_URL" "$MINIO_USER" "$MINIO_PASSWORD" >/dev/null; mc mb -p "local/$MINIO_BUCKET" >/dev/null'

  curl -sS -X POST "$BASE_URL/management/v1/bootstrap" \
    -H 'content-type: application/json' \
    -d '{"accept-terms-of-use":true,"is-operator":true}' >/dev/null || true
  curl -fsS -X POST "$BASE_URL/management/v1/warehouse" \
    -H 'content-type: application/json' -d "$(jq -n \
      --arg warehouse "$WAREHOUSE" \
      --arg bucket "$MINIO_BUCKET" \
      --arg endpoint "$MINIO_URL" \
      --arg accessKey "$MINIO_USER" \
      --arg secretKey "$MINIO_PASSWORD" \
      '{
        "warehouse-name": $warehouse,
        "storage-profile": {
          "type": "s3",
          "bucket": $bucket,
          "region": "us-east-1",
          "endpoint": $endpoint,
          "path-style-access": true,
          "flavor": "s3-compat",
          "legacy-md5-behavior": true,
          "sts-enabled": false,
          "push-s3-delete-disabled": true,
          "remote-signing-enabled": false
        },
        "storage-credential": {
          "type": "s3",
          "credential-type": "access-key",
          "access-key-id": $accessKey,
          "secret-access-key": $secretKey
        }
      }')" >/dev/null
fi

docker run --rm --network pylon-tpch-acceptance_default \
  -e "MINIO_URL=$MINIO_URL" \
  -e "MINIO_USER=$MINIO_USER" \
  -e "MINIO_PASSWORD=$MINIO_PASSWORD" \
  -e "MINIO_BUCKET=$MINIO_BUCKET" \
  --entrypoint sh \
  "$MINIO_IMAGE" -c 'set -eu; mc alias set local "$MINIO_URL" "$MINIO_USER" "$MINIO_PASSWORD" >/dev/null; mc mb -p "local/$MINIO_BUCKET" >/dev/null'

warehouse_id="$(curl -fsS "$BASE_URL/management/v1/warehouse" | jq -r \
  --arg warehouse "$WAREHOUSE" '.warehouses[]? | select(.name == $warehouse) | .id')"

current_endpoint="$(curl -fsS "$BASE_URL/management/v1/warehouse" | jq -r \
  --arg warehouse "$WAREHOUSE" \
  '.warehouses[]? | select(.name == $warehouse) | ."storage-profile".endpoint')"
current_flavor="$(curl -fsS "$BASE_URL/management/v1/warehouse" | jq -r \
  --arg warehouse "$WAREHOUSE" \
  '.warehouses[]? | select(.name == $warehouse) | ."storage-profile".flavor')"
if [[ "$current_endpoint" != "$MINIO_URL"* || "$current_flavor" != "s3-compat" ]]; then
  curl -fsS -X POST "$BASE_URL/management/v1/warehouse/$warehouse_id/storage" \
    -H 'content-type: application/json' -d "$(jq -n \
      --arg endpoint "$CLIENT_MINIO_URL" \
      --arg bucket "$MINIO_BUCKET" \
      --arg accessKey "$MINIO_USER" \
      --arg secretKey "$MINIO_PASSWORD" \
      --arg serverEndpoint "$MINIO_URL" \
      '{
        "storage-profile": {
          "type": "s3",
          "bucket": $bucket,
          "region": "us-east-1",
          "endpoint": $serverEndpoint,
          "path-style-access": true,
          "flavor": "s3-compat",
          "legacy-md5-behavior": true,
          "sts-enabled": false,
          "push-s3-delete-disabled": true,
          "remote-signing-enabled": false
        },
        "storage-credential": {
          "type": "s3",
          "credential-type": "access-key",
          "access-key-id": $accessKey,
          "secret-access-key": $secretKey
        }
      }')" >/dev/null
fi

catalog_base="$(curl -fsS "$BASE_URL/catalog/v1/config?warehouse=$WAREHOUSE" | jq -r '.overrides.uri')"
if ! curl -fsS "$catalog_base/v1/$warehouse_id/namespaces/pylon" >/dev/null 2>&1; then
  curl -fsS -X POST "$catalog_base/v1/$warehouse_id/namespaces" \
    -H 'content-type: application/json' -d '{"namespace":["pylon"]}' >/dev/null
fi

echo "TPCH environment ready: warehouse=$WAREHOUSE bucket=$MINIO_BUCKET"
