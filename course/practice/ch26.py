partial.groupBy("shop").agg(F.count("*").alias("buckets"),
    F.sum("count").alias("orders")).orderBy("shop").show()
