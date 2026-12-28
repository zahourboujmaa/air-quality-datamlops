SELECT summary_date, sensor_id, count(*) AS nombre
FROM public.air_quality_daily_summary
GROUP BY summary_date, sensor_id
HAVING count(*) > 1
ORDER BY summary_date, sensor_id;
