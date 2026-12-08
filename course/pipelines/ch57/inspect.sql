SELECT partition, CAST(key AS STRING) AS id, offset FROM messages
ORDER BY partition, offset
