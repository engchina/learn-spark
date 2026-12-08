CREATE MATERIALIZED VIEW answer AS
SELECT shop, max(yen) AS largest FROM priced GROUP BY shop;
