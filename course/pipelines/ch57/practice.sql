SELECT partition, count(*) AS slips, count(DISTINCT offset) AS positions
FROM messages GROUP BY partition ORDER BY partition
