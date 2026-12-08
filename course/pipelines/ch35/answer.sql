CREATE MATERIALIZED VIEW answer AS
SELECT 'Kanda' AS shop, sum(yen) AS yen FROM sales_kanda
UNION ALL
SELECT 'Ueno' AS shop, sum(yen) AS yen FROM sales_ueno;
