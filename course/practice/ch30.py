before = orders.groupBy("shop").agg(F.sum(F.col("qty") * F.col("price")).alias("old"))
report.join(before,"shop").selectExpr("shop","yen - old AS change").orderBy("shop").show()
