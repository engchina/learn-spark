SELECT split_part(value, '|', 1) AS shop,
       sum(cast(split_part(value, '|', 4) AS INT)) AS copies
FROM delivery GROUP BY shop ORDER BY shop
