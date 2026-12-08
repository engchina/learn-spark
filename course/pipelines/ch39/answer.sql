CREATE MATERIALIZED VIEW answer AS
SELECT sum(copies) AS copies FROM stock;
