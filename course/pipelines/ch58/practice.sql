WITH decoded AS (
  SELECT CAST(key AS STRING) AS id,
         from_json(CAST(value AS STRING), 'qty INT, price INT, rev INT') AS msg
  FROM messages
), latest AS (
  SELECT id, max_by(msg, msg.rev) AS msg FROM decoded GROUP BY id
)
SELECT sum(msg.qty * msg.price) AS current_yen FROM latest
