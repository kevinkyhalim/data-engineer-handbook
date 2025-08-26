-- Compare results between different hosts (zachwilson.techcreator.io, zachwilson.tech, lulu.techcreator.io)
SELECT 
	host,
	AVG(num_hits) as avg_events_per_user
FROM processed_events_aggregated_hw
WHERE host LIKE '%techcreator%'
GROUP BY
	host
ORDER BY 
	AVG(num_hits) DESC