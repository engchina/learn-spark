SELECT sum(cast(get_json_object(cast(value AS STRING), '$.qty') AS INT) *
           cast(get_json_object(cast(value AS STRING), '$.price') AS INT)) AS yen
FROM messages
