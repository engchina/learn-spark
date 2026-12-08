SELECT shop, sum(qty * price) AS yen_at_2 FROM ledger
WHERE __START_AT <= 2 AND (__END_AT IS NULL OR 2 < __END_AT) GROUP BY shop ORDER BY shop
