-- - A query that does state change tracking for `players`
--   - A player entering the league should be `New`
--   - A player leaving the league should be `Retired`
--   - A player staying in the league should be `Continued Playing`
--   - A player that comes out of retirement should be `Returned from Retirement`
--   - A player that stays out of the league should be `Stayed Retired`

CREATE TABLE players_state (
	player_name TEXT,
	first_active_date INTEGER,
	last_active_date INTEGER,
	yearly_active_state TEXT,
	dates_active INTEGER[],
	date INTEGER,
	PRIMARY KEY (player_name, date)
);

INSERT INTO players_state
WITH yesterday AS (
    SELECT * FROM players_state
    WHERE date = 1997
),
     today AS (
         SELECT
            player_name,
            season as today_date,
            COUNT(1)
         FROM player_seasons
         WHERE season = 1998
         AND player_name IS NOT NULL
         GROUP BY player_name, season
     )

         SELECT 
		 		COALESCE(t.player_name, y.player_name)            AS player_name,
                COALESCE(y.first_active_date, t.today_date)       AS first_active_date,
                COALESCE(t.today_date, y.last_active_date)        AS last_active_date,
                CASE
                    WHEN y.player_name IS NULL THEN 'New'
                    WHEN y.last_active_date = t.today_date - 1 THEN 'Continued Playing'
                    WHEN y.last_active_date < t.today_date - 1 THEN 'Returned From Retirement'
                    WHEN t.today_date IS NULL AND y.last_active_date = y.date THEN 'Retired'
                    ELSE 'Stayed Retired'
                END                                           as yearly_active_state,
                COALESCE(y.dates_active,
                         ARRAY []::INTEGER[])
                    || CASE
                           WHEN
                               t.player_name IS NOT NULL
                               THEN ARRAY [t.today_date]
                           ELSE ARRAY []::INTEGER[]
                    END                                           AS date_list,
                COALESCE(t.today_date, y.date + 1) as date
         FROM today t
                  FULL OUTER JOIN yesterday y
                                  ON t.player_name = y.player_name;