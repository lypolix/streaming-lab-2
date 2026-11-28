#!/usr/bin/env bash
# Запустить симулятор IoT-шлюза: 2 часа телеметрии 20 датчиков (23:00 -> 01:00) примерно за 2-2,5 минуты
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose --profile tools run --rm producer
