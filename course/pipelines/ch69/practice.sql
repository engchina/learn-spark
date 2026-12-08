SELECT (SELECT count(*) FROM deliveries) AS messages,
       (SELECT count(*) FROM ledger) AS versions,
       (SELECT sum(qty * price) FROM ledger WHERE __START_AT <= 2 AND (__END_AT IS NULL OR 2 < __END_AT)) AS yen_at_2
