"""
Симулятор IoT-шлюза: 20 датчиков температуры шлют показания в Kafka.

Поток специально «грязный», как в задаче варианта 2:
  * задержки  — часть событий приходит позже (late), часть сильно позже водяного знака (very late);
  * вразнобой — порядок отправки определяется временем прихода, а не временем события;
  * дубли     — шлюз повторно отправляет уже отправленное событие (ретрай на уровне устройства,
                 его идемпотентный продьюсер Kafka поймать не может — это НОВАЯ отправка).

Время симулированное: 2 часа телеметрии (23:00 -> 01:00, через полночь) проигрываются
со скоростью SPEED симулированных секунд за 1 реальную. Полночь нужна специально —
на ней видно разницу event-time и processing-time для суточного отчёта.

Параллельно пишется «эталон» (results/truth_daily.csv): сколько уникальных событий
и какая сумма температур реально были сгенерированы по каждому датчику за сутки.
Им потом проверяется, что в приёмнике ничего не потеряно и не задвоено.
"""
import csv
import heapq
import json
import os
import random
import time
import uuid
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

BOOTSTRAP = os.getenv("BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("TOPIC", "telemetry")
SENSORS = int(os.getenv("SENSORS", "20"))
STEP_SEC = int(os.getenv("STEP_SEC", "10"))            # датчик шлёт показание раз в 10 с
DURATION_MIN = int(os.getenv("DURATION_MIN", "120"))   # 2 часа телеметрии
SPEED = float(os.getenv("SPEED", "60"))                # 60 сим. секунд за 1 реальную
START = datetime.fromisoformat(os.getenv("START", "2026-11-27T23:00:00+00:00"))
P_DUP = float(os.getenv("P_DUP", "0.05"))              # 5% событий отправляются дважды
P_LATE = float(os.getenv("P_LATE", "0.10"))            # 10% опаздывают на 30 с .. 4 мин
P_VERY_LATE = float(os.getenv("P_VERY_LATE", "0.02"))  # 2% опаздывают на 10 .. 20 мин
SEED = int(os.getenv("SEED", "42"))
OUT = os.getenv("OUT", "/results")

rnd = random.Random(SEED)


def iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def main() -> None:
    # --- 1. генерируем события во времени события (event-time) ---------------
    queue = []          # куча по времени ПРИХОДА на шлюз: (arrival, seq, payload)
    truth = defaultdict(lambda: [0, 0])  # (day, sensor) -> [count, sum_temp_in_cents]
    stats = defaultdict(int)
    seq = 0
    base = {f"sensor-{i:02d}": 18 + rnd.random() * 6 for i in range(1, SENSORS + 1)}

    ticks = DURATION_MIN * 60 // STEP_SEC
    for t in range(ticks):
        for sensor, b in base.items():
            event_time = START + timedelta(seconds=t * STEP_SEC + rnd.uniform(0, STEP_SEC - 1))
            temp = round(b + 2 * rnd.uniform(-1, 1), 2)
            event = {
                "event_id": str(uuid.UUID(int=rnd.getrandbits(128), version=4)),
                "sensor_id": sensor,
                "event_time": iso(event_time),
                "temperature": temp,
            }
            # задержка доставки: обычный сетевой джиттер 0..3 с, либо late, либо very late
            r = rnd.random()
            if r < P_VERY_LATE:
                delay = rnd.uniform(600, 1200)
                stats["very_late"] += 1
            elif r < P_VERY_LATE + P_LATE:
                delay = rnd.uniform(30, 240)
                stats["late"] += 1
            else:
                delay = rnd.uniform(0, 3)
            arrival = event_time + timedelta(seconds=delay)
            heapq.heappush(queue, (arrival, seq, event)); seq += 1
            stats["unique"] += 1

            day = event_time.astimezone(timezone.utc).date().isoformat()
            truth[(day, sensor)][0] += 1
            truth[(day, sensor)][1] += round(temp * 100)

            if rnd.random() < P_DUP:   # повторная отправка того же события шлюзом
                dup_arrival = arrival + timedelta(seconds=rnd.uniform(1, 60))
                heapq.heappush(queue, (dup_arrival, seq, event)); seq += 1
                stats["duplicates"] += 1

    os.makedirs(OUT, exist_ok=True)
    with open(f"{OUT}/truth_daily.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["day", "sensor_id", "events", "sum_temp"])
        for (day, sensor), (cnt, cents) in sorted(truth.items()):
            w.writerow([day, sensor, cnt, f"{cents / 100:.2f}"])

    # --- 2. отдаём в Kafka в порядке ПРИХОДА, в масштабе симулированного времени ---
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "enable.idempotence": True,   # ретраи самого продьюсера не создают дублей в логе
        "acks": "all",                # запись подтверждена — значит не потеряна
        "linger.ms": 20,
        "compression.type": "zstd",
    })
    t0 = time.monotonic()
    sent = 0
    out_of_order = 0
    max_event_seen = START
    while queue:
        arrival, _, event = heapq.heappop(queue)
        lag = (arrival - START).total_seconds() / SPEED - (time.monotonic() - t0)
        if lag > 0:
            time.sleep(lag)
        payload = dict(event, sent_at=iso(arrival))   # sent_at = время отправки шлюзом (processing-time)
        et = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))
        if et < max_event_seen:
            out_of_order += 1
        max_event_seen = max(max_event_seen, et)
        producer.produce(TOPIC, key=event["sensor_id"], value=json.dumps(payload))
        producer.poll(0)
        sent += 1
        if sent % 2000 == 0:
            print(f"sent {sent} messages, sim time {arrival:%H:%M:%S}", flush=True)
    producer.flush(30)

    stats["messages_sent"] = sent
    stats["out_of_order"] = out_of_order
    stats["real_seconds"] = round(time.monotonic() - t0, 1)
    with open(f"{OUT}/producer_summary.json", "w") as f:
        json.dump(stats, f, indent=2)
    print(json.dumps(stats, indent=2), flush=True)


if __name__ == "__main__":
    main()
