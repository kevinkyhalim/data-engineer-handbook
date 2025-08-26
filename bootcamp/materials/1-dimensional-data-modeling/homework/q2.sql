INSERT INTO actors
WITH yesterday AS (
	SELECT * FROM actors
	WHERE current_year = 1980
),
	today AS (
	SELECT actorid, actor, year
	FROM actor_films
	WHERE year = 1981
	GROUP BY actorid, actor, year
),
	film_array AS(
	SELECT
		actorid,
	    year,
	    ARRAY_AGG(ROW(
			film,
			votes,
			rating,
			filmid
			)::films) as films
	FROM actor_films
	GROUP BY actorid, year
),
	avg_film_rating AS (
	SELECT 
		actorid, 
		year, 
		AVG(rating) as avg_rating 
	FROM actor_films
	GROUP BY actorid, year -- notice the no year filter here
)
SELECT
	COALESCE(t.actorid, y.actorid) AS actorid,
	COALESCE(t.actor, y.actor) AS actor,
	CASE
		WHEN y.films is NULL THEN fa.films
		WHEN fa.films IS NOT NULL THEN y.films || fa.films
		ELSE y.films -- return yesterday's value when a player's season is NULL
	END AS films,
	CASE 
		WHEN t.year IS NOT NULL THEN 
			CASE 
				WHEN afr.avg_rating > 8 THEN 'star'
				WHEN afr.avg_rating > 7 THEN 'good'
				WHEN afr.avg_rating > 6 THEN 'average'
				ELSE 'bad'
			END::quality_class
		ELSE y.quality_class
	END as quality_class,
	CASE
		WHEN t.year IS NULL THEN false -- check if the actor is in a film in the latest year
		ELSE true
	END as is_active,
	COALESCE (t.year, y.current_year+1) as current_year
FROM
	today t
FULL OUTER JOIN
	yesterday y
	ON t.actorid = y.actorid
LEFT JOIN
	avg_film_rating afr
	ON t.actorid = afr.actorid AND t.year = afr.year
LEFT JOIN
	film_array fa
	ON t.actorid = fa.actorid AND t.year = fa.year