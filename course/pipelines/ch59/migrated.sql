CREATE STREAMING TABLE balances
FLOW AUTO CDC FROM STREAM(changes)
KEYS (shop, id) SEQUENCE BY rev
COLUMNS (id, shop, line, qty, price)
STORED AS SCD TYPE 1;
