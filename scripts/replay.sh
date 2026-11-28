#!/usr/bin/env bash
# Kappa-пересчёт: стираем checkpoint запроса raw -> Spark перечитывает топик с начала.
# Ожидание: в events НЕ появляется ни одной новой строки (приёмник идемпотентен).
set -euo pipefail
cd "$(dirname "$0")/.."
PSQL="docker compose exec -T pg psql -U postgres -d telemetry -At"

before=$($PSQL -c "SELECT count(*) FROM events")
old_runs=$($PSQL -c "SELECT coalesce(string_agg(DISTINCT quote_literal(run_id), ','), '''''') FROM sink_batches")
echo "events до replay: $before"
docker compose stop spark
rm -rf checkpoints/raw
echo "checkpoint raw удалён -> raw начнёт с earliest offset"
docker compose start spark

total=$(docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 \
        --topic telemetry | awk -F: '{s+=$3} END {print s}')
echo "ждём, пока новый запуск raw перечитает все $total сообщений..."
for i in $(seq 1 100); do
  read_rows=$($PSQL -c "SELECT coalesce(sum(rows_in),0) FROM sink_batches
                        WHERE query='raw' AND run_id NOT IN ($old_runs)")
  [[ "$read_rows" -ge "$total" ]] && break
  sleep 3
done
after=$($PSQL -c "SELECT count(*) FROM events")
echo "events после replay: $after (перечитано сообщений: $read_rows)"
$PSQL -F ' | ' -c "SELECT run_id, count(*) batches, sum(rows_in) rows_in, sum(rows_written) rows_written
                   FROM sink_batches WHERE query='raw' GROUP BY run_id ORDER BY min(written_at)"
