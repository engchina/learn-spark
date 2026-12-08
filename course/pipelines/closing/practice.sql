WITH latest AS (
  SELECT id, max_by(struct(qty, price, op), rev) AS m
  FROM deliveries GROUP BY id
)
SELECT (SELECT count(*) FROM deliveries) AS messages,
       (SELECT count(DISTINCT struct(id, rev)) FROM deliveries) AS events,
       (SELECT sum(m.qty * m.price) FROM latest WHERE m.op <> 'VOID') AS kafka_yen,
       (SELECT sum(qty * price) FROM ledger WHERE __END_AT IS NULL) AS ledger_yen
