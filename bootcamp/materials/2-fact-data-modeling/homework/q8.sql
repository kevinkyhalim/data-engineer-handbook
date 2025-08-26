-- - An incremental query that loads `host_activity_reduced`
--   - day-by-day
with daily_aggregate AS (
	SELECT
		host,
		DATE(event_time) AS date,
		COUNT(1) as num_site_hits,
		COUNT(DISTINCT(user_id)) as num_site_unique
	FROM events
	WHERE DATE(event_time) = DATE('2023-01-01')
		AND user_id IS NOT NULL
	GROUP BY host, DATE(event_time)
), yesterday_array AS (
	SELECT *
	FROM host_activity_reduced
	WHERE month_start = DATE('2023-01-01') -- needs to be changed in a new month
)
SELECT
	COALESCE(ya.month_start, DATE_TRUNC('month', da.date)) AS month_start,
	COALESCE(da.host, ya.host) as host,
	-- 'site_hits' as metric_name,
	CASE
		WHEN ya.hit_array IS NOT NULL 
			THEN ya.hit_array || ARRAY[COALESCE(da.num_site_hits, 0)]
		WHEN ya.hit_array IS NULL 
			THEN ARRAY_FILL(0, ARRAY[COALESCE(date - DATE(DATE_TRUNC('month', date)),0)]) || ARRAY[COALESCE(da.num_site_hits, 0)]
	END as hit_array,
	CASE
		WHEN ya.unique_visitors IS NOT NULL 
			THEN ya.unique_visitors || ARRAY[COALESCE(da.num_site_unique, 0)]
		WHEN ya.unique_visitors IS NULL 
			THEN ARRAY_FILL(0, ARRAY[COALESCE(date - DATE(DATE_TRUNC('month', date)),0)]) || ARRAY[COALESCE(da.num_site_unique, 0)]
	END as unique_visitors
FROM daily_aggregate da
	FULL OUTER JOIN yesterday_array ya ON
	da.host = ya.host
ON CONFLICT (month_start, host)
DO
	UPDATE SET hit_array = EXCLUDED.hit_array,
			unique_visitors = EXCLUDED.unique_visitors;