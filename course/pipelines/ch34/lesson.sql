CREATE MATERIALIZED VIEW peak AS
SELECT day, yen FROM daily
WHERE yen = (SELECT max(yen) FROM daily);

CREATE MATERIALIZED VIEW daily AS
SELECT day, sum(qty * price) AS yen FROM orders GROUP BY day;
