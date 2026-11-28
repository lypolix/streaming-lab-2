#!/usr/bin/env bash
# Поднять стек: Kafka + Postgres -> kafka-init (топик telemetry) -> Spark Structured Streaming.
# По сути это `docker compose up -d` + ожидание, пока Spark запустит оба потоковых запроса.
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ -n "$(docker compose ps -q --status running spark)" ]]; then
  # повторный up пересоздал бы kafka-init и вслед за ним перезапустил spark — не нужно
  echo "стек уже запущен, ничего не делаю"
  docker compose ps -a
  exit 0
fi

echo "==> 1/3 сборка образов spark и producer"
docker compose --profile tools build

echo "==> 2/3 docker compose up -d: kafka, pg -> kafka-init (топик) -> spark"
docker compose up -d

echo "==> 3/3 ждём старта запросов raw и live"
for i in $(seq 1 60); do
  docker compose logs spark 2>/dev/null | grep -q "streaming: raw + live" && break
  sleep 3
done
docker compose logs kafka-init | grep -E "Created|PartitionCount" || true
docker compose logs spark | grep -E "started query|streaming:" || true
docker compose ps -a
