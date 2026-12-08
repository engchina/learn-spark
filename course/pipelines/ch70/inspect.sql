SELECT shop, count(*) AS orders, sum(qty * price) AS yen
FROM ledger WHERE __END_AT IS NULL GROUP BY shop ORDER BY shop
