CREATE TEMPORARY VIEW inspected AS
SELECT *, qty > 0 AND price > 0 AS valid FROM orders;

CREATE MATERIALIZED VIEW accepted AS
SELECT id, qty * price AS yen FROM inspected WHERE valid;

CREATE MATERIALIZED VIEW rejected AS
SELECT id, qty, price FROM inspected WHERE NOT valid;
