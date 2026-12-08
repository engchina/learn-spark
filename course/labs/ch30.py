# %% 訂正を一度だけ採用する
base = orders.withColumn("rev", F.lit(1))
fix = base.filter("id = 102").withColumn("qty", F.lit(2)).withColumn("rev", F.lit(2))
w = Window.partitionBy("id").orderBy(F.desc("rev"))
latest = (base.unionByName(fix).withColumn("pos", F.row_number().over(w))
          .filter("pos = 1"))
latest.filter("id = 102").select("id","qty","rev").show()

# %% 店舗別の閉店報告を保存する
sales = latest.withColumn("yen", F.col("qty") * F.col("price"))
report = sales.groupBy("shop").agg(F.count("*").alias("slips"), F.sum("yen").alias("yen"))
dest = str(work / "closing")
report.write.parquet(dest)
spark.read.parquet(dest).orderBy("shop").show()

# %% 異なる経路で全店合計を検算する
expected = orders.selectExpr("sum(qty * price) AS yen").first().yen + 800
actual = spark.read.parquet(dest).selectExpr("sum(yen) AS yen", "sum(slips) AS n").first()
print("expected", expected, "actual", actual.yen, "slips", actual.n)
assert actual.yen == expected and actual.n == 6
