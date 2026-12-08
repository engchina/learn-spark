CREATE MATERIALIZED VIEW answer AS
SELECT (SELECT sum(yen) FROM closing) -
       (SELECT sum(qty * price) FROM orders) AS correction;
