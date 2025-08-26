CREATE TYPE scd_actors_type AS (
	start_date INTEGER,
	end_date INTEGER,
	quality_class quality_class,
	is_active BOOLEAN
);

WITH last_season_scd AS (
	SELECT * FROM actors_history_scd
	WHERE cur_date = 1980
	AND end_date = 1980
), historical_scd AS(
	SELECT 
		actorid,
		actor,
		start_date,
		end_date,
		quality_class,
		is_active
	FROM actors_history_scd
	WHERE cur_date = 1980 AND end_date < 1980
), this_season_data AS (
	SELECT * FROM actors
	WHERE current_year = 1981
), unchanged_records AS (
	SELECT 
		ts.actorid,
		ts.actor,
		ls.start_date,
		ts.current_year as end_date,
		ts.quality_class,
		ts.is_active
	FROM this_season_data ts 
	JOIN last_season_scd ls
		ON ts.actorid = ls.actorid
	WHERE ts.quality_class = ls.quality_class
		AND ts.is_active = ls.is_active
), changed_records AS(
	SELECT
		ts.actorid,
		ts.actor,
		UNNEST(ARRAY[
			ROW(
				ls.start_date,
				ls.end_date,
				ls.quality_class,
				ls.is_active
			)::scd_actors_type,
			ROW(
				ts.current_year,
				ts.current_year,
				ts.quality_class,
				ts.is_active
			)::scd_actors_type
		]) as records
	FROM this_season_data ts 
	LEFT JOIN last_season_scd ls
		ON ts.actorid = ls.actorid
	WHERE (ts.quality_class <> ls.quality_class
		OR ts.is_active <> ls.is_active)
), unnested_changed_records AS (
	SELECT 
		actorid,
		actor,
		(records::scd_actors_type).start_date,
		(records::scd_actors_type).end_date,
		(records::scd_actors_type).quality_class,
		(records::scd_actors_type).is_active
	FROM changed_records
), new_records AS (
	SELECT 
		ts.actorid,
		ts.actor,
		ts.current_year AS start_date,
		ts.current_year AS end_date,
		ts.quality_class,
		ts.is_active
	FROM this_season_data ts
	LEFT JOIN last_season_scd ls 
		ON ts.actorid = ls.actorid
	WHERE ls.actorid IS NULL
)
	SELECT
		*,
		1981 as cur_date
	FROM
		(SELECT * FROM historical_scd
		UNION ALL
		SELECT * FROM unchanged_records
		UNION ALL
		SELECT * FROM unnested_changed_records
		UNION ALL
		SELECT * FROM new_records) a
	ORDER BY actorid, start_date