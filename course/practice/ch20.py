check = spark.read.csv(str(dest), header=True, schema="shop STRING, yen LONG")
check.agg(F.count("*").alias("shops"), F.sum("yen").alias("yen")).show()
