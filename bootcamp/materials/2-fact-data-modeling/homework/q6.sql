with yesterday as (
	SELECT
		*
	FROM hosts_cumulated
	WHERE date = DATE('2023-01-30')
),
	today as (
	SELECT
		host,
		DATE(CAST(event_time as TIMESTAMP)) as date_active
	FROM events
	WHERE DATE(CAST(event_time as TIMESTAMP)) = DATE('2023-01-31')
		AND user_id IS NOT NULL
	GROUP BY host, DATE(CAST(event_time as TIMESTAMP))
)
	SELECT
		COALESCE (t.host, y.host) as host,
		CASE WHEN y.host_activity_datelist is NULL
			THEN ARRAY[t.date_active]
			WHEN t.date_active IS NULL THEN y.host_activity_datelist
			ELSE ARRAY[t.date_active] || y.host_activity_datelist
		END as host_activity_datelist,
		COALESCE(t.date_active, y.date + INTERVAL '1 day') as date
	FROM today t
	FULL OUTER JOIN yesterday y
		ON t.host = y.host;