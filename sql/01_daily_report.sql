-- Суточный отчёт за :'day' (UTC) по event-time.
-- Запускается в D+1 после окна допустимого опоздания; повторный запуск (например, когда
-- долетели совсем поздние события) просто перезаписывает строки — результат не задваивается.
INSERT INTO daily_report (day, sensor_id, events, sum_temp, avg_temp, min_temp, max_temp, computed_at)
SELECT :'day'::date,
       sensor_id,
       count(*),
       sum(temperature),
       round(avg(temperature), 3),
       min(temperature),
       max(temperature),
       now()
FROM events
WHERE event_time >= (:'day'::date)::timestamp AT TIME ZONE 'UTC'
  AND event_time <  (:'day'::date + 1)::timestamp AT TIME ZONE 'UTC'
GROUP BY sensor_id
ON CONFLICT (day, sensor_id) DO UPDATE SET
    events = EXCLUDED.events, sum_temp = EXCLUDED.sum_temp, avg_temp = EXCLUDED.avg_temp,
    min_temp = EXCLUDED.min_temp, max_temp = EXCLUDED.max_temp, computed_at = EXCLUDED.computed_at;

SELECT day, count(*) AS sensors, sum(events) AS events, round(avg(avg_temp), 3) AS avg_temp
FROM daily_report WHERE day = :'day'::date GROUP BY day;
