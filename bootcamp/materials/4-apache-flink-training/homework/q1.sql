-- What is the average number of web events of a session from a user on Tech Creator?
SELECT 
	ip,
	AVG(num_hits) as avg_events
FROM 
	processed_events_aggregated_hw
WHERE 
	host LIKE '%techcreator%'
GROUP BY
	ip
ORDER BY 
	AVG(num_hits) DESC;