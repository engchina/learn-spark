SELECT (SELECT sum(yen) FROM billed) AS yen,
       (SELECT sum(qty) FROM counter) AS copies
