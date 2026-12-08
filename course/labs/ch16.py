# %% 縦長の小計を作る
sales = orders.withColumn("yen", F.col("qty") * F.col("price"))
sales.groupBy("day", "shop").sum("yen").orderBy("day", "shop").show()

# %% 二店舗を列にする
wide = sales.groupBy("day").pivot("shop", ["Kanda","Ueno"]).sum("yen")
wide.orderBy("day").show()

# %% 横に足して日別合計を出す
wide.selectExpr("day", "Kanda + Ueno AS total").orderBy("day").show()
