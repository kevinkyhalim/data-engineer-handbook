-- - A query that uses `GROUPING SETS` to do efficient aggregations of `game_details` data
--   - Aggregate this dataset along the following dimensions
--     - player and team
--       - Answer questions like who scored the most points playing for one team?
--     - player and season
--       - Answer questions like who scored the most points in one season?
--     - team
--       - Answer questions like which team has won the most games?

SELECT
	COALESCE(CAST (player_id AS TEXT),'(overall)') as player_id,
	COALESCE(CAST (team_id AS TEXT),'(overall)') as team_id,
	COALESCE(CAST (season AS TEXT), '(overall)') as season,
	COALESCE(sum(pts),0) AS total_points
FROM game_details gd
LEFT JOIN games g 
	ON gd.game_id = g.game_id
GROUP BY 
	GROUPING SETS(
		(player_id, team_id),
		(player_id, season),
		(team_id)
)
HAVING sum(pts) IS NOT NULL
ORDER BY
	sum(pts) DESC;