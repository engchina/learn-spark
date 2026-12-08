SELECT id, max(rev) AS rev FROM ledger GROUP BY id ORDER BY id
