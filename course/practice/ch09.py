spark.sql("SELECT sum(qty * price) AS yen FROM slips WHERE qty = 1").show()
