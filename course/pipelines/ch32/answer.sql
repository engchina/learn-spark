CREATE MATERIALIZED VIEW answer AS
SELECT sum(yen) AS total FROM lines;
