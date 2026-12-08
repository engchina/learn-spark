CREATE MATERIALIZED VIEW answer AS
SELECT (SELECT count(*) FROM accepted) +
       (SELECT count(*) FROM rejected) AS inspected_slips;
