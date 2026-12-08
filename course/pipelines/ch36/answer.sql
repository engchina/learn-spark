CREATE MATERIALIZED VIEW answer AS
SELECT count(*) AS slips, sum(qty) AS copies FROM arrivals;
