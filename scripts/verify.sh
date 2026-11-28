#!/usr/bin/env bash
# Проверка «без потерь и без задвоений»: приёмник против эталона генератора и против лога Kafka
set -euo pipefail
cd "$(dirname "$0")/.."
PSQL="docker compose exec -T pg psql -U postgres -d telemetry -v ON_ERROR_STOP=1"

echo "=== 0. Эталон генератора (results/producer_summary.json)"
cat results/producer_summary.json; echo

$PSQL -q -c "TRUNCATE truth_daily"
$PSQL -c "\copy truth_daily FROM STDIN WITH (FORMAT csv, HEADER true)" < results/truth_daily.csv

echo "=== 0b. Сообщений в логе Kafka (сумма конечных offset'ов по партициям)"
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic telemetry | tee /dev/stderr \
  | awk -F: '{s+=$3} END {print "total messages in topic:", s}'

$PSQL -f - < sql/02_verify.sql

echo "=== 7. Spark: сколько строк отброшено водяным знаком (results/progress.jsonl)"
python3 - <<'PY'
import json, collections
dropped = collections.Counter(); rows = collections.Counter(); batches = collections.Counter()
for line in open("results/progress.jsonl"):
    p = json.loads(line)
    name = p.get("name")
    batches[name] += 1
    rows[name] += p.get("numInputRows", 0)
    for i, op in enumerate(p.get("stateOperators", [])):
        dropped[(name, i, op.get("operatorName"))] += op.get("numRowsDroppedByWatermark", 0)
for n in sorted(batches):
    print(f"query={n:5} microbatches={batches[n]:4} input_rows={rows[n]}")
for (n, i, op), v in sorted(dropped.items()):
    print(f"query={n:5} state_operator[{i}]={op:28} numRowsDroppedByWatermark={v}")
PY
