sales.agg(F.sum(F.col("yen") + 300).alias("billed")).show()
