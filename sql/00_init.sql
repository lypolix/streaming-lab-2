-- Приёмник потока. Ключевое: PRIMARY KEY (event_id) — дубль физически не может лечь второй строкой.

CREATE TABLE events (
    event_id        uuid          PRIMARY KEY,         -- идентификатор события от датчика
    sensor_id       text          NOT NULL,
    event_time      timestamptz   NOT NULL,            -- когда измерено (event-time)
    temperature     numeric(6,2)  NOT NULL,            -- numeric, чтобы суммы сверялись точно
    sent_at         timestamptz   NOT NULL,            -- когда шлюз отправил (processing-time источника)
    kafka_partition int           NOT NULL,
    kafka_offset    bigint        NOT NULL,
    ingested_at     timestamptz   NOT NULL DEFAULT now()  -- когда записал Spark
);
CREATE INDEX events_event_time_idx ON events (event_time);

-- Живой мониторинг: минутные окна event-time, перезаписываются по мере дозревания окна
CREATE TABLE live_metrics (
    sensor_id    text          NOT NULL,
    window_start timestamptz   NOT NULL,
    window_end   timestamptz   NOT NULL,
    events       bigint        NOT NULL,
    avg_temp     numeric(8,3),
    min_temp     numeric(6,2),
    max_temp     numeric(6,2),
    updated_at   timestamptz   NOT NULL DEFAULT now(),
    PRIMARY KEY (sensor_id, window_start)
);

-- Точный суточный отчёт (batch поверх events), пересчитывается идемпотентно
CREATE TABLE daily_report (
    day         date          NOT NULL,
    sensor_id   text          NOT NULL,
    events      bigint        NOT NULL,
    sum_temp    numeric(12,2) NOT NULL,
    avg_temp    numeric(8,3)  NOT NULL,
    min_temp    numeric(6,2)  NOT NULL,
    max_temp    numeric(6,2)  NOT NULL,
    computed_at timestamptz   NOT NULL DEFAULT now(),
    PRIMARY KEY (day, sensor_id)
);

-- Журнал микробатчей: сколько строк пришло и сколько реально записано (разница = отсечённые дубли)
CREATE TABLE sink_batches (
    query        text        NOT NULL,
    run_id       text        NOT NULL,
    batch_id     bigint      NOT NULL,
    rows_in      int         NOT NULL,
    rows_written int         NOT NULL,
    written_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (query, run_id, batch_id)
);

-- Эталон от генератора — только для проверки «ничего не потеряно, ничего не задвоено»
CREATE TABLE truth_daily (
    day       date          NOT NULL,
    sensor_id text          NOT NULL,
    events    bigint        NOT NULL,
    sum_temp  numeric(12,2) NOT NULL,
    PRIMARY KEY (day, sensor_id)
);
