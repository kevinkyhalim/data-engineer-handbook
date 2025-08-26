-- - A cumulative query to generate `device_activity_datelist` from `events`
WITH id_to_browser AS (
	SELECT
		device_id,
		browser_type,
		ROW_NUMBER() OVER (PARTITION BY device_id, browser_type) as row_num
	FROM
		devices
), deduped_id_to_browser AS(
	SELECT * 
	FROM id_to_browser 
	WHERE row_num = 1
),  yesterday as (
	SELECT
		*
	FROM user_devices_cumulated
	WHERE date = DATE('2023-01-30')
), today AS (
	SELECT 
		e.user_id,
		ditb.browser_type,
		DATE(CAST(e.event_time as TIMESTAMP)) as date_active
	FROM events e
	LEFT JOIN deduped_id_to_browser ditb
		ON e.device_id = ditb.device_id
	WHERE DATE(CAST(e.event_time as TIMESTAMP)) = DATE('2023-01-31')
		AND user_id IS NOT NULL
		AND e.device_id IS NOT NULL
	GROUP BY
		e.user_id,
		ditb.browser_type,
		DATE(CAST(e.event_time as TIMESTAMP))
)
	SELECT
		COALESCE (t.user_id, y.user_id) as user_id,
		COALESCE (t.browser_type, y.browser_type) as browser_type,
		CASE WHEN y.device_activity_datelist is NULL
			THEN ARRAY[t.date_active]
			WHEN t.date_active IS NULL THEN y.device_activity_datelist
			ELSE ARRAY[t.date_active] || y.device_activity_datelist 
		END as dates_active,
		COALESCE(t.date_active, y.date + INTERVAL '1 day') as date
	FROM today t
	FULL OUTER JOIN yesterday y
		ON t.user_id = y.user_id AND t.browser_type = y.browser_type;