CREATE MATERIALIZED VIEW answer AS
SELECT shop, count(*) AS slips FROM receipts GROUP BY shop;
