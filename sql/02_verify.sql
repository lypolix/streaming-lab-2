\echo '=== 1. Сколько событий в приёмнике и есть ли дубли'
SELECT count(*)                          AS rows_in_events,
       count(DISTINCT event_id)          AS distinct_event_id,
       count(*) - count(DISTINCT event_id) AS duplicates_in_events
FROM events;

\echo '=== 2. Что делал приёмник raw: пришло из Kafka / записано / отсечено как дубль'
SELECT run_id, count(*) AS batches, sum(rows_in) AS rows_in, sum(rows_written) AS rows_written,
       sum(rows_in) - sum(rows_written) AS rejected_as_duplicate,
       min(written_at) AS first_batch, max(written_at) AS last_batch
FROM sink_batches WHERE query = 'raw' GROUP BY run_id ORDER BY first_batch;

\echo '=== 3. Суточный отчёт против эталона генератора (должно быть 0 расхождений)'
SELECT coalesce(t.day, d.day) AS day,
       sum(t.events)          AS truth_events,
       sum(d.events)          AS report_events,
       sum(t.sum_temp)        AS truth_sum_temp,
       sum(d.sum_temp)        AS report_sum_temp,
       count(*) FILTER (WHERE t.events IS DISTINCT FROM d.events
                           OR t.sum_temp IS DISTINCT FROM d.sum_temp) AS mismatched_sensors
FROM truth_daily t FULL JOIN daily_report d USING (day, sensor_id)
GROUP BY 1 ORDER BY 1;

\echo '=== 4. Живой мониторинг (окна с водяным знаком) против эталона'
SELECT (SELECT sum(events) FROM truth_daily)  AS truth_events,
       (SELECT sum(events) FROM live_metrics) AS live_events,
       (SELECT sum(events) FROM truth_daily) - (SELECT sum(events) FROM live_metrics) AS missing_in_live,
       (SELECT count(*) FROM live_metrics)    AS live_windows;

\echo '=== 4b. Кого именно нет в live: по каждому окну пропавшие против «очень поздних» (> 10 мин)'
WITH e AS (
  SELECT sensor_id, date_trunc('minute', event_time) AS w, count(*) AS n,
         count(*) FILTER (WHERE sent_at - event_time > interval '10 minutes') AS very_late
  FROM events GROUP BY 1, 2)
SELECT sum(e.n - coalesce(l.events, 0))                                   AS missing_in_live,
       sum(e.very_late)                                                   AS very_late_total,
       count(*) FILTER (WHERE e.n - coalesce(l.events, 0) > e.very_late)  AS windows_missing_not_very_late,
       count(*) FILTER (WHERE e.n < coalesce(l.events, 0))                AS windows_overcounted_in_live
FROM e LEFT JOIN live_metrics l ON l.sensor_id = e.sensor_id AND l.window_start = e.w;

\echo '=== 5. Те же события, разложенные по суткам: event-time против processing-time (sent_at)'
SELECT day,
       count(*) FILTER (WHERE kind = 'event_time')      AS by_event_time,
       count(*) FILTER (WHERE kind = 'processing_time') AS by_processing_time
FROM (SELECT (event_time AT TIME ZONE 'UTC')::date AS day, 'event_time' AS kind FROM events
      UNION ALL
      SELECT (sent_at AT TIME ZONE 'UTC')::date, 'processing_time' FROM events) x
GROUP BY day ORDER BY day;

\echo '=== 6. Задержки доставки (sent_at - event_time)'
SELECT width_bucket(extract(epoch FROM sent_at - event_time), ARRAY[0, 5, 30, 300, 600, 1200]) AS bucket,
       CASE width_bucket(extract(epoch FROM sent_at - event_time), ARRAY[0, 5, 30, 300, 600, 1200])
            WHEN 1 THEN '0-5 s (норма)' WHEN 2 THEN '5-30 s' WHEN 3 THEN '30 s - 5 min (late, в водяном знаке)'
            WHEN 4 THEN '5-10 min' WHEN 5 THEN '10-20 min (very late, за водяным знаком)' ELSE '?' END AS delay,
       count(*) AS events
FROM events GROUP BY 1, 2 ORDER BY 1;
