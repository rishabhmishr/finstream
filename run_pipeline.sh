#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
[ -f .env ] && set -a && source .env && set +a
export ENV_MODE="${ENV_MODE:-local}"
mkdir -p data/raw data/processed data/quarantine
python3 src/01_generate_raw.py
python3 src/02_spark_etl.py
python3 src/03_load_rds.py
if command -v psql >/dev/null 2>&1; then
  export PGPASSWORD="${RDS_PASSWORD:-finstream-dev-password}"
  psql -h "${RDS_HOST:-localhost}" -p "${RDS_PORT:-5432}" -U "${RDS_USER:-finstream}" -d "${RDS_DB:-finstream}" -v ON_ERROR_STOP=1 -f sql/warehouse_and_views.sql
else
  echo "psql not installed; run sql/warehouse_and_views.sql using your SQL client"
fi
