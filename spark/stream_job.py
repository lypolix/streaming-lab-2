"""
Kappa: один поток из Kafka, один движок (Spark Structured Streaming), два запроса.

  raw  — сырые события в PostgreSQL `events`. БЕЗ водяного знака и без состояния:
         сюда должно попасть ВСЁ, даже событие, опоздавшее на 20 минут.
         Дубли отсекаются на приёмнике: PRIMARY KEY (event_id) + ON CONFLICT DO NOTHING.
         Из этой таблицы потом считается точный суточный отчёт.

  live — живой мониторинг `live_metrics`: окна по 1 минуте event-time на каждый датчик.
         Водяной знак 5 минут + dropDuplicatesWithinWatermark(event_id).
         Опоздавшие сильнее водяного знака в live не попадут — это осознанный размен
         «быстро и почти точно» на мониторинге; точность обеспечивает отчёт из raw.

Exactly-once = checkpoint (offsets Kafka + состояние) + идемпотентная запись в приёмник:
при падении микробатч переигрывается с тех же offset'ов, а повторная запись ничего не меняет.
"""
import os
import uuid
from contextlib import contextmanager

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.streaming import StreamingQueryListener

BOOTSTRAP = os.getenv("BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("TOPIC", "telemetry")
CKPT = os.getenv("CKPT", "/opt/lab/checkpoints")
RESULTS = os.getenv("RESULTS", "/opt/lab/results")
WATERMARK = os.getenv("WATERMARK", "5 minutes")
TRIGGER = os.getenv("TRIGGER", "5 seconds")
PG = dict(host=os.getenv("PG_HOST", "pg"), dbname="telemetry", user="postgres", password="postgres",
          options="-c TimeZone=UTC")   # Spark отдаёт naive datetime в UTC -> трактуем их как UTC явно
RUN_ID = uuid.uuid4().hex[:8]   # метка запуска: видно, какие батчи были до и после рестарта

spark = (SparkSession.builder.appName("telemetry-kappa")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")


class ProgressToFile(StreamingQueryListener):
    """Пишет прогресс каждого микробатча (в т.ч. numRowsDroppedByWatermark) в results/progress.jsonl."""
    def onQueryStarted(self, event):
        print(f"[{RUN_ID}] started query {event.name} id={event.id}", flush=True)

    def onQueryProgress(self, event):
        with open(f"{RESULTS}/progress.jsonl", "a") as f:
            f.write(event.progress.json.replace("\n", " ") + "\n")

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"[{RUN_ID}] terminated {event.id} exception={event.exception}", flush=True)


spark.streams.addListener(ProgressToFile())

schema = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("sensor_id", T.StringType()),
    T.StructField("event_time", T.TimestampType()),
    T.StructField("temperature", T.DoubleType()),
    T.StructField("sent_at", T.TimestampType()),
])

kafka = (spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", BOOTSTRAP)
         .option("subscribe", TOPIC)
         .option("startingOffsets", "earliest")     # используется, только если нет checkpoint
         .option("maxOffsetsPerTrigger", "5000")
         .option("failOnDataLoss", "true")          # пропавшие offset'ы = ошибка, а не тихая потеря
         .load())

events = (kafka
          .select(F.from_json(F.col("value").cast("string"), schema).alias("e"),
                  F.col("partition").alias("kafka_partition"),
                  F.col("offset").alias("kafka_offset"))
          .select("e.*", "kafka_partition", "kafka_offset")
          .where(F.col("event_id").isNotNull() & F.col("event_time").isNotNull()))



@contextmanager
def pg_tx():
    """Одна транзакция Postgres на микробатч: либо записан весь батч + отметка о нём, либо ничего."""
    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:
            yield cur
    finally:
        conn.close()


def log_batch(cur, query, batch_id, rows_in, rows_written):
    cur.execute("""
        INSERT INTO sink_batches(query, run_id, batch_id, rows_in, rows_written)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (query, run_id, batch_id)
        DO UPDATE SET rows_in = EXCLUDED.rows_in, rows_written = EXCLUDED.rows_written, written_at = now()
    """, (query, RUN_ID, batch_id, rows_in, rows_written))


# ---------- запрос 1: raw -> events (идемпотентный приёмник) ----------
def write_raw(df, batch_id):
    rows = [(r.event_id, r.sensor_id, r.event_time, r.temperature, r.sent_at,
             r.kafka_partition, r.kafka_offset) for r in df.collect()]
    with pg_tx() as cur:
        inserted = 0
        if rows:
            res = execute_values(cur, """
                INSERT INTO events(event_id, sensor_id, event_time, temperature, sent_at,
                                   kafka_partition, kafka_offset)
                VALUES %s
                ON CONFLICT (event_id) DO NOTHING
                RETURNING 1
            """, rows, page_size=1000, fetch=True)
            inserted = len(res)
        log_batch(cur, "raw", batch_id, len(rows), inserted)


# ---------- запрос 2: live -> live_metrics (водяной знак + дедуп + окна) ----------
live = (events
        .withWatermark("event_time", WATERMARK)
        .dropDuplicatesWithinWatermark(["event_id"])
        .groupBy(F.window("event_time", "1 minute"), "sensor_id")
        .agg(F.count("*").alias("events"),
             F.round(F.avg("temperature"), 3).alias("avg_temp"),
             F.min("temperature").alias("min_temp"),
             F.max("temperature").alias("max_temp")))


def write_live(df, batch_id):
    rows = [(r.sensor_id, r.window.start, r.window.end, r.events, r.avg_temp, r.min_temp, r.max_temp)
            for r in df.collect()]
    with pg_tx() as cur:
        if rows:
            # outputMode=update отдаёт ПОЛНОЕ текущее значение окна -> перезапись идемпотентна
            execute_values(cur, """
                INSERT INTO live_metrics(sensor_id, window_start, window_end, events,
                                         avg_temp, min_temp, max_temp)
                VALUES %s
                ON CONFLICT (sensor_id, window_start) DO UPDATE SET
                    events = EXCLUDED.events, avg_temp = EXCLUDED.avg_temp,
                    min_temp = EXCLUDED.min_temp, max_temp = EXCLUDED.max_temp,
                    updated_at = now()
            """, rows, page_size=1000)
        log_batch(cur, "live", batch_id, len(rows), len(rows))


q_raw = (events.writeStream.queryName("raw")
         .foreachBatch(write_raw)
         .option("checkpointLocation", f"{CKPT}/raw")
         .trigger(processingTime=TRIGGER)
         .start())

q_live = (live.writeStream.queryName("live")
          .outputMode("update")
          .foreachBatch(write_live)
          .option("checkpointLocation", f"{CKPT}/live")
          .trigger(processingTime=TRIGGER)
          .start())

print(f"[{RUN_ID}] streaming: raw + live, watermark={WATERMARK}, trigger={TRIGGER}", flush=True)
spark.streams.awaitAnyTermination()
