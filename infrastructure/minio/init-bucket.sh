#!/usr/bin/env sh
set -eu

ENDPOINT="${MINIO_ENDPOINT:-http://minio:9000}"
USER="${MINIO_ROOT_USER:-minioadmin}"
PASS="${MINIO_ROOT_PASSWORD:-minioadmin_secret}"
BUCKET="${LAKEHOUSE_BUCKET:-pulsestream-lakehouse}"

echo "Configuring MinIO alias at ${ENDPOINT}..."
until mc alias set pulsestream "${ENDPOINT}" "${USER}" "${PASS}" >/dev/null 2>&1; do
  sleep 2
done

echo "Ensuring bucket '${BUCKET}' exists..."
mc mb --ignore-existing "pulsestream/${BUCKET}"
mc anonymous set download "pulsestream/${BUCKET}" >/dev/null 2>&1 || true

echo "MinIO Lakehouse bucket ready: s3://${BUCKET}"
mc ls "pulsestream/${BUCKET}"

