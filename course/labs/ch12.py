# %% 日ごとに件数を出す
orders.groupBy("day").count().orderBy("day").show()

# %% 終了日を含む範囲を作る
period = orders.filter("day >= DATE '2026-04-01' AND day < DATE '2026-04-03'")
period.select("id", "day").orderBy("id").show()

# %% 売上を月単位にまとめる
orders.groupBy(F.trunc("day", "month").alias("month")).agg(
    F.sum(F.col("qty") * F.col("price")).alias("yen")).show()
