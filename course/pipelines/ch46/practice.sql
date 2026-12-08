SELECT id, sum(qty * price) AS yen FROM current_lines GROUP BY id ORDER BY id
