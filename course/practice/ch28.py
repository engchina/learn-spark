spark.read.parquet(out).selectExpr("count(*) AS slips", "sum(qty) AS books").show()
