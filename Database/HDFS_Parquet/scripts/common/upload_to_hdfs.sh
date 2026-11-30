#!/usr/bin/env bash
set -euo pipefail

# Upload 13 cleaned GTFS CSV files from WSL to HDFS.
LOCAL_DIR="${LOCAL_DIR:-$HOME/datasets/transjakarta/gtfs_clean/csv}"
HDFS_DIR="${HDFS_DIR:-/user/suryahanjaya/transjakarta/gtfs_clean/csv}"

if [[ ! -d "$LOCAL_DIR" ]]; then
  echo "ERROR: Local dataset directory not found: $LOCAL_DIR" >&2
  exit 1
fi

CSV_COUNT=$(find "$LOCAL_DIR" -maxdepth 1 -type f -name '*.csv' | wc -l)
if [[ "$CSV_COUNT" -ne 13 ]]; then
  echo "ERROR: Expected 13 CSV files, found $CSV_COUNT in $LOCAL_DIR" >&2
  exit 1
fi

hdfs dfs -mkdir -p "$HDFS_DIR"

# Avoid overwriting an existing HDFS dataset accidentally.
if hdfs dfs -test -e "$HDFS_DIR/agency.csv"; then
  echo "ERROR: Dataset already exists at $HDFS_DIR"
  echo "No files were overwritten. Use a new HDFS_DIR or remove the old directory intentionally."
  exit 1
fi

hdfs dfs -put "$LOCAL_DIR"/*.csv "$HDFS_DIR"/
echo "Uploaded CSV files:"
hdfs dfs -ls "$HDFS_DIR"
echo "HDFS count:"
hdfs dfs -count "$HDFS_DIR"
