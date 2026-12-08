SELECT shop, id, qty, __START_AT AS since, __END_AT AS until
FROM ledger ORDER BY shop, id, since
