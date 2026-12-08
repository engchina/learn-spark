SELECT id, line, qty, __START_AT AS since, __END_AT AS until
FROM history ORDER BY id, line, since
