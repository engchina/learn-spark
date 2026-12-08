CREATE MATERIALIZED VIEW answer AS
SELECT count(*) AS slips, count(DISTINCT id) AS ids FROM merged;
