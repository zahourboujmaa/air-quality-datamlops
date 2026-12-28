-- Paramètres psycopg2 : debut et fin_exclue, deux dates UTC. Session en UTC.
WITH attendu AS (
  SELECT timestamp::date AS jour, sensor_id,
         count(*) AS n, avg(pm2_5) AS moy25, max(pm2_5) AS pic25,
         avg(pm10) AS moy10, max(pm10) AS pic10,
         sum(CASE WHEN is_anomaly THEN 1 ELSE 0 END) AS alertes
  FROM public.air_quality_measurements
  WHERE timestamp >= %(debut)s AND timestamp < %(fin_exclue)s
  GROUP BY 1, 2
), observe AS (
  SELECT summary_date AS jour, sensor_id, source_rows, avg_pm2_5,
         peak_pm2_5, avg_pm10, peak_pm10, anomaly_count
  FROM public.air_quality_daily_summary
  WHERE summary_date >= %(debut)s AND summary_date < %(fin_exclue)s
)
SELECT jour, sensor_id, n AS attendu_n, source_rows AS observe_n,
       moy25 AS attendu_moy25, avg_pm2_5 AS observe_moy25,
       pic25 AS attendu_pic25, peak_pm2_5 AS observe_pic25,
       moy10 AS attendu_moy10, avg_pm10 AS observe_moy10,
       pic10 AS attendu_pic10, peak_pm10 AS observe_pic10,
       alertes AS attendu_alertes, anomaly_count AS observe_alertes,
       coalesce(n=source_rows AND abs(moy25-avg_pm2_5)<1e-9 AND pic25=peak_pm2_5
           AND abs(moy10-avg_pm10)<1e-9 AND pic10=peak_pm10 AND alertes=anomaly_count, false) AS conforme
FROM attendu FULL JOIN observe USING (jour, sensor_id)
ORDER BY jour, sensor_id;
