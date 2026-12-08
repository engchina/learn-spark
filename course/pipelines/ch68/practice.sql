SELECT (SELECT sum(qty * price) FROM deliveries) AS raw_yen,
       (SELECT sum(qty * price) FROM ledger) AS current_yen
