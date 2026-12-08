orders.groupBy("shop").agg(F.countDistinct("book").alias("titles")).orderBy("shop").show()
