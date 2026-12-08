CREATE STREAMING TABLE current_lines;
CREATE FLOW settle_lines AS AUTO CDC INTO current_lines
FROM STREAM(changes)
KEYS (id, line)
SEQUENCE BY struct(rev, tick)
COLUMNS (id, line, book, qty, price);
