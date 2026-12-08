SELECT shop, sum(qty) AS copies FROM receipts GROUP BY shop ORDER BY shop
