# %% 店舗ごとに伝票を数える
orders.groupBy("shop").count().orderBy("shop").show()

# %% 冊数と売上を同じ表に出す
totals = orders.groupBy("shop").agg(
    F.sum("qty").alias("books"),
    F.sum(F.col("qty") * F.col("price")).alias("yen"))
totals.orderBy("shop").show()

# %% 二店舗の小計を足す
totals.agg(F.sum("books").alias("books"), F.sum("yen").alias("yen")).show()
