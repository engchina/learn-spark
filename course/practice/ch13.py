named.filter(F.col("title").isNull()).selectExpr("sum(qty * price) AS yen").show()
