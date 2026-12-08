SELECT (SELECT sum(qty) FROM counter) AS sold,
       (SELECT sum(qty) FROM delivery) AS exported
