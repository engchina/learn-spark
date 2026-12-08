# %% 売上列を作る
sales = orders.withColumn("yen", F.col("qty") * F.col("price"))
sales.select("id", "yen").orderBy("id").show()

# %% 全店の売上を求める
sales.agg(F.sum("yen").alias("total_yen")).show()

# %% 送料を伝票ごとに加える
sales.filter("id = 101").selectExpr("id", "yen + 300 AS billed").show()
