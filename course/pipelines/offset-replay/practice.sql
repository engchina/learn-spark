SELECT (SELECT count(*) FROM deliveries) AS messages,
       (SELECT count(DISTINCT struct(id, rev)) FROM deliveries) AS events,
       (SELECT sum(qty * price) FROM ledger) AS yen
