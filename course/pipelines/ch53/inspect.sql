SELECT id, qty, __START_AT AS since, __END_AT AS until
FROM history ORDER BY id, since
