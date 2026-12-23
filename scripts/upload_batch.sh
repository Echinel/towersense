#!/usr/bin/env bash
set -euo pipefail

BATCH="batch_date=${1:?Usage: upload_batch.sh YYYY-MM-DD}"
S3="s3://towersense-chidiebere-2026"

upload() {  # $1 = local folder, $2 = S3 folder
  [ -d "$1" ] || { echo "Missing folder: $1"; exit 1; }
  aws s3 sync "$1" "$2" --delete --profile towersense \
    --exclude "truth.json" --exclude "*.crc"
}

upload "data/raw/$BATCH" "$S3/bronze/$BATCH"
for table in towers subscribers sessions complaints; do
  upload "data/silver/$table/$BATCH" "$S3/silver/$table/$BATCH"
done
upload "data/quarantine/sessions/$BATCH" "$S3/quarantine/sessions/$BATCH"
for table in complaints_tagged tower_health alerts; do
  upload "data/gold/$table/$BATCH" "$S3/gold/$table/$BATCH"
done