# %% 一日一行の表を作る
daily = orders.groupBy("day").agg(F.sum(F.col("qty") * F.col("price")).alias("yen"))
daily.orderBy("day").show()

# %% 初日から当日までを足す
w = Window.orderBy("day").rowsBetween(Window.unboundedPreceding, Window.currentRow)
daily.withColumn("cumulative", F.sum("yen").over(w)).orderBy("day").show()

# %% 前日との差を読む
prev = F.lag("yen").over(Window.orderBy("day"))
daily.select("day", (F.col("yen") - prev).alias("change")).orderBy("day").show()
