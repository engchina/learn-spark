SELECT CAST(key AS STRING) AS id,
       get_json_object(CAST(value AS STRING), '$.shop') AS shop
FROM messages ORDER BY id
