CREATE STREAMING TABLE history
FLOW AUTO CDC FROM STREAM(changes)
KEYS (id, line) SEQUENCE BY rev
COLUMNS (id, shop, line, qty, price)
STORED AS SCD TYPE 2;
