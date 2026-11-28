#!/usr/bin/env bash
# Batch-часть: суточный отчёт по event-time за каждый день, который есть в events (или за дату из $1)
set -euo pipefail
cd "$(dirname "$0")/.."
PSQL="docker compose exec -T pg psql -U postgres -d telemetry -v ON_ERROR_STOP=1"
if [[ -n "${1:-}" ]]; then
  days="$1"
else
  days=$($PSQL -At -c "SELECT DISTINCT (event_time AT TIME ZONE 'UTC')::date FROM events ORDER BY 1")
fi
for d in $days; do
  echo "--- daily_report за $d"
  $PSQL -v day="$d" < sql/01_daily_report.sql
done
