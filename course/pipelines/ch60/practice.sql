SELECT sum(qty * price) AS yen_at_2 FROM history
WHERE __START_AT <= 2 AND (__END_AT IS NULL OR 2 < __END_AT)
