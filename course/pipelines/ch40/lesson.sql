CREATE TEMPORARY VIEW revisions AS
SELECT id, shop, qty, price, 1 AS rev FROM orders
UNION ALL
SELECT id, shop, 2 AS qty, price, 2 AS rev FROM orders WHERE id = 102;

CREATE TEMPORARY VIEW ranked AS
SELECT *, row_number() OVER (
  PARTITION BY id ORDER BY rev DESC
) AS pos FROM revisions;

CREATE MATERIALIZED VIEW closing AS
SELECT shop, count(*) AS slips, sum(qty * price) AS yen
FROM ranked WHERE pos = 1 GROUP BY shop;
