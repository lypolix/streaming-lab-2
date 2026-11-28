# Практическая №2 — поток событий без потерь (Streaming vs Batch)

**Автор:** Степанова Полина Владимировна, БИВТ-24-СП-1

**Вариант:** 2 — Streaming vs Batch

**Архитектура:** Kappa — IoT-шлюз → Kafka (журнал) → Spark Structured Streaming → PostgreSQL
(`events` без дублей, `live_metrics` для мониторинга, `daily_report` — точный суточный отчёт) → Grafana

Отчёт — [`отчет.md`](отчет.md), схема — [`architecture.drawio`](architecture.drawio) / `architecture.png`,
логи прогона — [`results/`](results).

## Что здесь лежит

| Путь | Назначение |
|---|---|
| `docker-compose.yml` | Kafka (KRaft), одноразовый `kafka-init` (создаёт топик), PostgreSQL 17, Spark 3.5.6, Grafana 11.6; профильный `producer` |
| `producer/` | симулятор 20 датчиков + шлюза: задержки, дубли, порядок вразнобой; пишет эталон `results/truth_daily.csv` |
| `spark/stream_job.py` | два потоковых запроса: `raw` (всё в `events`, дедуп по PK) и `live` (водяной знак 5 мин, окна 1 мин) |
| `spark/Dockerfile` | образ Spark с jar'ами Kafka-коннектора и psycopg2 |
| `sql/00_init.sql` | таблицы приёмника |
| `sql/01_daily_report.sql` | batch: суточный отчёт по event-time, идемпотентный upsert |
| `sql/02_verify.sql` | проверки: дубли, сверка с эталоном, live против отчёта, event-time против processing-time |
| `grafana/` | provisioning: источник данных `telemetry-pg` и дашборд живого мониторинга |
| `scripts/` | `up.sh`, `produce.sh`, `daily_report.sh`, `verify.sh`, `replay.sh`, `down.sh` |

## Как воспроизвести

```bash
./scripts/up.sh             # 1. сборка образов + docker compose up -d (Kafka, Postgres, топик, Spark)
./scripts/produce.sh        # 2. 2 часа телеметрии (23:00 -> 01:00) за ~2,5 минуты
./scripts/daily_report.sh   # 3. batch: суточный отчёт по каждому дню
./scripts/verify.sh         # 4. проверка: без потерь и без дублей
./scripts/replay.sh         # 5. Kappa-пересчёт: перечитать журнал с начала, в events +0 строк
./scripts/down.sh --purge   # остановить и удалить данные
```

Порты на хосте: Grafana — <http://localhost:3000> (без логина, админ `admin`/`admin`), Kafka — `localhost:9092`,
PostgreSQL — `localhost:5433` (`postgres`/`postgres`, БД `telemetry`).
