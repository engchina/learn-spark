spark.read.parquet(str(dest)).filter("shop = 'Kanda'").selectExpr("sum(qty) AS books").show()
