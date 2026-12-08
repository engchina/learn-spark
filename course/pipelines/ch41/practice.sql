SELECT shop, sum(qty * price) AS yen FROM ledger GROUP BY shop ORDER BY shop
