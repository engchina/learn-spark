SELECT (SELECT count(*) FROM billed) AS bills,
       (SELECT sum(yen) FROM billed) AS yen,
       (SELECT count(*) FROM delivery) AS deliveries
