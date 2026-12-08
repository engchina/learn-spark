SELECT count(*) AS active_at_3 FROM history
WHERE __START_AT <= 3 AND (__END_AT IS NULL OR 3 < __END_AT)
