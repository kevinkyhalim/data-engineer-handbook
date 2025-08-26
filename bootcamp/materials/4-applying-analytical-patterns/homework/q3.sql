-- - A query that uses window functions on `game_details` to find out the following things:
--   - What is the most games a team has won in a 90 game stretch? 
WITH team_games AS (
    -- Combine home and away games into one row per team-game
    SELECT 
        game_id,
        team_id_home AS team_id,
        home_team_wins AS win,
        game_date_est
    FROM games
    UNION ALL
    SELECT 
        game_id,
        team_id_away AS team_id,
        CASE WHEN home_team_wins = 0 THEN 1 ELSE 0 END AS win, -- Away win is when home team didn't win
        game_date_est
    FROM games
),
rolling_totals AS (
    SELECT
        team_id,
        game_id,
        game_date_est,
        SUM(CASE WHEN win = 1 THEN 1 ELSE 0 END) OVER (
            PARTITION BY team_id
            ORDER BY game_date_est, game_id
            ROWS BETWEEN 89 PRECEDING AND CURRENT ROW
        ) AS wins_last_90_games
    FROM team_games
)
SELECT 
	team_id,
	MAX(wins_last_90_games) as wins_last_90_games
FROM rolling_totals
GROUP BY team_id
ORDER BY MAX(wins_last_90_games) DESC;

--   - How many games in a row did LeBron James score over 10 points a game?

WITH lb_games_record AS(
	SELECT
		player_name,
		gd.game_id,
		game_date_est,
		pts,
		CASE WHEN pts > 10 AND (LAG(pts, 0) OVER (ORDER BY game_date_est) <= 10 OR 
				LAG(pts, 1) OVER (ORDER BY game_date_est) IS NULL)
             THEN 1 
             ELSE 0 
        END AS new_streak	
	FROM game_details gd
	JOIN games g
		on gd.game_id = g.game_id
	WHERE player_name LIKE 'LeBron James'
	ORDER BY game_date_est
),
streak_groups AS (
    SELECT 
        game_date_est,
        pts,
        -- Create a unique identifier for each streak by summing the new_streak flags
        SUM(new_streak) OVER (ORDER BY game_date_est) AS streak_id
    FROM lb_games_record
    WHERE pts > 10  -- Only consider rows above threshold
), streak_sum AS (
SELECT 
    streak_id,
    MIN(game_date_est) AS streak_start,
    MAX(game_date_est) AS streak_end,
    COUNT(*) AS consecutive_days_above_threshold
FROM streak_groups
GROUP BY streak_id
ORDER BY streak_start
)
SELECT max(consecutive_days_above_threshold)
FROM streak_sum;