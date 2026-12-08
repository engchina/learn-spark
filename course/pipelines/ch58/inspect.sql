SELECT CAST(key AS STRING) AS id,
       get_json_object(CAST(value AS STRING), '$.rev') AS rev,
       get_json_object(CAST(value AS STRING), '$.qty') AS qty
FROM messages ORDER BY id, rev
