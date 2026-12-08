SELECT id, qty, qty * price AS yen FROM history
WHERE __START_AT <= 2 AND (__END_AT IS NULL OR 2 < __END_AT)
ORDER BY id
