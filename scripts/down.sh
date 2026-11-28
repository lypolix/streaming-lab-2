#!/usr/bin/env bash
# Остановить стек; --purge — вместе с данными Postgres, checkpoint'ами и логом прогресса
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ "${1:-}" == "--purge" ]]; then
  docker compose --profile tools down -v
  rm -rf checkpoints/* results/progress.jsonl
else
  docker compose --profile tools down
fi
