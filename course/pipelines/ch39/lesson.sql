CREATE MATERIALIZED VIEW stock AS
SELECT book, sum(qty) AS copies FROM orders GROUP BY book;

CREATE MATERIALIZED VIEW revenue AS
SELECT shop, sum(qty * price) AS yen FROM orders GROUP BY shop;
